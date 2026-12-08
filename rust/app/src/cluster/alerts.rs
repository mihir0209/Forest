use super::{protocol, Cluster};
use anyhow::{ensure, Result};
use serde_json::{json, Value};
use tokio_postgres::Transaction;

pub(crate) async fn enqueue(
    tx: &Transaction<'_>,
    topic: &str,
    key: &str,
    payload: Value,
) -> Result<()> {
    tx.execute("INSERT INTO outbox(topic,dedup_key,payload_json) VALUES($1,$2,$3::text::jsonb) ON CONFLICT(dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING", &[&topic,&key,&payload.to_string()]).await?;
    Ok(())
}

pub(crate) async fn capture(tx: &Transaction<'_>) -> Result<()> {
    let workers=tx.query("SELECT id,status,coalesce(active_session_id,'never'),disk_free_bytes,runtime_healthy FROM workers WHERE status IN ('stale','offline','unhealthy') OR (status='online' AND (NOT runtime_healthy OR disk_free_bytes<1073741824))", &[]).await?;
    for row in workers {
        let worker: &str = row.get(0);
        let status: &str = row.get(1);
        let session: &str = row.get(2);
        let disk: i64 = row.get(3);
        if matches!(status, "stale" | "offline") {
            enqueue(
                tx,
                "alert.worker_offline",
                &format!("offline:{worker}:{session}"),
                json!({"worker_id":worker,"event":"worker offline"}),
            )
            .await?;
        }
        if status == "unhealthy" || (status == "online" && !row.get::<_, bool>(4)) {
            enqueue(
                tx,
                "alert.gpu",
                &format!("gpu:{worker}:{session}"),
                json!({"worker_id":worker,"event":"worker runtime/GPU unhealthy"}),
            )
            .await?;
        }
        if disk < 1_073_741_824 {
            enqueue(
                tx,
                "alert.disk",
                &format!("disk:{worker}:{session}"),
                json!({"worker_id":worker,"event":"low disk"}),
            )
            .await?;
        }
    }
    for row in tx.query("SELECT id FROM deployments d WHERE status IN ('FAILED','PAUSED','EXPIRED') AND NOT EXISTS(SELECT 1 FROM outbox o WHERE o.dedup_key='deployment-failed:'||d.id) ORDER BY created_at LIMIT 64", &[]).await? {
        let id:&str=row.get(0);enqueue(tx,"alert.deployment",&format!("deployment-failed:{id}"),json!({"deployment_id":id,"event":"deployment failed or paused"})).await?;
    }
    for row in tx.query("SELECT attempt_id,worker_id FROM job_attempts a WHERE status='FAILED' AND (lower(coalesce(error_reason,'')) LIKE '%gpu%' OR lower(coalesce(error_reason,'')) LIKE '%disk%' OR lower(coalesce(error_reason,'')) LIKE '%oom%') AND NOT EXISTS(SELECT 1 FROM outbox o WHERE o.dedup_key='runtime:'||a.attempt_id) ORDER BY ended_at LIMIT 64", &[]).await? {
        let attempt:&str=row.get(0);let worker:&str=row.get(1);enqueue(tx,"alert.runtime",&format!("runtime:{attempt}"),json!({"worker_id":worker,"event":"GPU or disk job failure"})).await?;
    }
    Ok(())
}

impl Cluster {
    pub async fn dispatch_alert_outbox(&self) -> Result<usize> {
        let Some((endpoint, token)) = transport()? else {
            return Ok(0);
        };
        self.dispatch_outbox(&endpoint, token.as_deref()).await
    }

    pub async fn dispatch_outbox_to_fixture(&self, endpoint: &str) -> Result<usize> {
        self.dispatch_outbox(endpoint, None).await
    }

    async fn dispatch_outbox(&self, endpoint: &str, bot_token: Option<&str>) -> Result<usize> {
        validate_transport(endpoint, bot_token)?;
        let client = bot_client()?;
        let mut processed = 0;
        for _ in 0..16 {
            let mut connection = self.pool()?.acquire().await?;
            let tx = connection.client_mut().transaction().await?;
            let row=tx.query_opt("SELECT id,topic,payload_json::text,attempts FROM outbox WHERE dispatched_at IS NULL AND attempts<8 AND available_at<=now() AND (locked_until IS NULL OR locked_until<=now()) AND (topic LIKE 'alert.%' OR topic IN ('telegram.callback','telegram.message')) ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1", &[]).await?;
            let Some(row) = row else {
                tx.commit().await?;
                break;
            };
            let id: i64 = row.get(0);
            let topic: String = row.get(1);
            let payload: Value = serde_json::from_str(row.get(2))?;
            let attempts: i32 = row.get(3);
            let lease = protocol::identifier();
            tx.execute("UPDATE outbox SET attempts=attempts+1,locked_until=now()+interval '30 seconds',last_error=$2 WHERE id=$1", &[&id,&lease]).await?;
            let recipients = if topic.starts_with("alert.") {
                tx.query("SELECT telegram_user_id FROM telegram_admins a JOIN users u ON u.id=a.user_id JOIN user_roles ur ON ur.user_id=u.id JOIN roles r ON r.id=ur.role_id WHERE a.active AND u.status='active' AND r.name='admin' ORDER BY telegram_user_id", &[]).await?.iter().map(|row|row.get::<_,i64>(0)).filter(|actor|super::telegram::env_allows(*actor)).collect::<Vec<_>>()
            } else {
                vec![]
            };
            tx.commit().await?;
            drop(connection);
            let mut delivered = true;
            if topic.starts_with("alert.") && recipients.is_empty() {
                delivered = false;
            }
            let mut calls = Vec::new();
            if topic.starts_with("alert.") {
                for chat in recipients {
                    calls.push((
                        "sendMessage",
                        json!({"chat_id":chat,"text":alert_text(&topic, &payload)}),
                    ));
                }
            } else if topic == "telegram.callback" {
                calls.push(("answerCallbackQuery", payload));
            } else if topic == "telegram.message" {
                calls.push(("sendMessage", payload));
            } else {
                delivered = false;
            }
            for (method, body) in calls {
                if body.to_string().len() > 65_536 {
                    delivered = false;
                    continue;
                }
                let response = client
                    .post(format!("{}/{method}", endpoint.trim_end_matches('/')))
                    .json(&body)
                    .send()
                    .await;
                let okay = match response {
                    Ok(response) if response.status().is_success() => {
                        bounded_response_ok(response).await
                    }
                    _ => false,
                };
                if !okay {
                    delivered = false;
                }
            }
            let connection = self.pool()?.acquire().await?;
            if delivered {
                connection.client().execute("UPDATE outbox SET dispatched_at=now(),locked_until=NULL,last_error=NULL WHERE id=$1 AND last_error=$2", &[&id,&lease]).await?;
            } else {
                let backoff = (1i64 << (attempts + 1).min(10)).min(3600);
                connection.client().execute("UPDATE outbox SET locked_until=NULL,available_at=now()+$3::bigint*interval '1 second',last_error='Telegram delivery failed' WHERE id=$1 AND last_error=$2", &[&id,&lease,&backoff]).await?;
            }
            processed += 1;
        }
        Ok(processed)
    }
}

fn alert_text(topic: &str, payload: &Value) -> String {
    let id = |name: &str| {
        payload[name]
            .as_str()
            .unwrap_or("unknown")
            .chars()
            .filter(|c| !c.is_control())
            .take(128)
            .collect::<String>()
    };
    match topic {
        "alert.worker_offline" => format!(
            "Worker {} is offline or stale. Check its power, network and worker service. Inspect /cluster before retrying work.",
            id("worker_id")
        ),
        "alert.gpu" => format!(
            "Worker {} has an unhealthy runtime or GPU. Check its runtime health and GPU on the worker, then inspect /cluster.",
            id("worker_id")
        ),
        "alert.disk" => format!(
            "Worker {} has less than 1 GiB of free disk space. Free space safely on the worker and check /cluster before deploying models.",
            id("worker_id")
        ),
        "alert.runtime" => format!(
            "A job attempt on worker {} failed with a GPU, memory or disk error. Inspect /cluster/jobs and worker health in /cluster before retrying.",
            id("worker_id")
        ),
        "alert.deployment" => format!(
            "Deployment {} failed, paused or expired. Inspect its targets in Operations: /cluster/deployments and resolve the failure before resuming.",
            id("deployment_id")
        ),
        _ => "Forest alert. Inspect worker health and Operations: /cluster/deployments.".into(),
    }
}

fn validate_transport(endpoint: &str, bot_token: Option<&str>) -> Result<()> {
    let url = url::Url::parse(endpoint)?;
    let valid_fixture = url.scheme() == "http"
        && url
            .host_str()
            .is_some_and(|host| matches!(host, "127.0.0.1" | "[::1]" | "localhost"))
        && url.path().trim_matches('/').is_empty();
    let valid_production = bot_token.is_some_and(|token| {
        url.scheme() == "https"
            && url.host_str() == Some("api.telegram.org")
            && url.path() == format!("/bot{token}")
            && telegram_token_valid(token)
    });
    ensure!(
        (valid_fixture || valid_production)
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "invalid Telegram transport configuration"
    );
    Ok(())
}

fn bot_client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(5))
        .build()?)
}

pub(super) fn transport() -> Result<Option<(String, Option<String>)>> {
    if let Ok(endpoint) = std::env::var("FOREST_TELEGRAM_TEST_URL") {
        validate_transport(&endpoint, None)?;
        return Ok(Some((endpoint, None)));
    }
    let token = std::env::var("TELEGRAM_BOT_TOKEN").unwrap_or_default();
    if token.is_empty() {
        return Ok(None);
    }
    Ok(Some((production_endpoint(&token)?, Some(token))))
}

// The endpoint never comes from a request. Do not propagate reqwest errors:
// they can contain the private token embedded in the Telegram URL.
pub(super) async fn bot_request(method: &str, body: &Value) -> Result<Value> {
    ensure!(
        matches!(
            method,
            "getMe" | "getWebhookInfo" | "setWebhook" | "setMyCommands"
        ),
        "invalid Telegram method"
    );
    let (endpoint, _) =
        transport()?.ok_or_else(|| anyhow::anyhow!("Telegram is not configured"))?;
    let response = bot_client()?
        .post(format!("{}/{method}", endpoint.trim_end_matches('/')))
        .json(body)
        .send()
        .await
        .map_err(|_| anyhow::anyhow!("Telegram API unavailable"))?;
    ensure!(
        response.status().is_success(),
        "Telegram API rejected request"
    );
    let value = bounded_response(response).await?;
    ensure!(
        value["ok"] == true && value.get("result").is_some(),
        "Telegram API rejected request"
    );
    Ok(value["result"].clone())
}

async fn bounded_response_ok(response: reqwest::Response) -> bool {
    bounded_response(response)
        .await
        .is_ok_and(|body| body["ok"] == true)
}

async fn bounded_response(mut response: reqwest::Response) -> Result<Value> {
    ensure!(
        !response
            .content_length()
            .is_some_and(|length| length > 65_536),
        "Telegram response too large"
    );
    let mut bytes = Vec::with_capacity(4096);
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if bytes.len().saturating_add(chunk.len()) <= 65_536 => {
                bytes.extend_from_slice(&chunk)
            }
            Ok(Some(_)) | Err(_) => anyhow::bail!("invalid Telegram response"),
            Ok(None) => {
                return serde_json::from_slice(&bytes)
                    .map_err(|_| anyhow::anyhow!("invalid Telegram response"));
            }
        }
    }
}

fn telegram_token_valid(token: &str) -> bool {
    (16..=256).contains(&token.len())
        && token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b':' | b'_' | b'-'))
        && token.contains(':')
}

fn production_endpoint(token: &str) -> Result<String> {
    ensure!(
        telegram_token_valid(token),
        "invalid Telegram transport configuration"
    );
    Ok(format!("https://api.telegram.org/bot{token}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telegram_alerts_are_readable_and_use_existing_recovery_routes() {
        for (topic, key, id) in [
            ("alert.worker_offline", "worker_id", "PC01"),
            ("alert.gpu", "worker_id", "PC02"),
            ("alert.disk", "worker_id", "PC03"),
            ("alert.runtime", "worker_id", "PC04"),
            ("alert.deployment", "deployment_id", "deployment-actual"),
        ] {
            let text = alert_text(topic, &json!({key:id,"private":"must-not-leak"}));
            assert!(text.contains(id));
            assert!(text.contains("/cluster"));
            assert!(!text.contains("/cluster/workers"));
            if key == "worker_id" {
                assert!(text.contains("/cluster ") || text.contains("/cluster."));
                assert!(std::path::Path::new(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../src/app/cluster/page.js"
                ))
                .is_file());
            }
            assert!(!text.contains("must-not-leak"));
            assert!(!text.starts_with('{'));
            assert!(text.len() < 600);
        }
    }

    #[test]
    fn production_transport_uses_fixed_https_origin_and_validates_private_token_shape() {
        assert_eq!(
            production_endpoint("123456789:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijk").unwrap(),
            "https://api.telegram.org/bot123456789:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijk"
        );
        for token in [
            "",
            "short:token",
            "123456789:has space",
            "https://evil.test",
        ] {
            assert!(production_endpoint(token).is_err());
        }
        let url = url::Url::parse(
            &production_endpoint("123456789:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijk").unwrap(),
        )
        .unwrap();
        assert_eq!(url.scheme(), "https");
        assert_eq!(url.host_str(), Some("api.telegram.org"));
    }
}
