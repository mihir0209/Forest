use super::{
    Cluster, alerts,
    deployments::{DeploymentRequest, LifecycleActor},
    protocol, security, store,
};
use crate::routes::AppState;
use anyhow::{Context, Result, ensure};
use axum::{
    Extension, Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Value, json};
use std::sync::Arc;

pub(super) fn router() -> Router<AppState> {
    Router::new().route("/telegram/webhook", post(webhook))
}

fn envelope(update: &Value) -> Result<(i64, i64, i64, bool)> {
    let update_id = update["update_id"]
        .as_i64()
        .filter(|id| *id >= 0)
        .context("invalid update")?;
    let callback = update.get("callback_query");
    let (sender, message) = if let Some(callback) = callback {
        ensure!(
            callback.get("inline_message_id").is_none(),
            "inline callback unsupported"
        );
        ensure!(
            callback["id"]
                .as_str()
                .is_some_and(|id| !id.is_empty() && id.len() <= 256),
            "invalid callback"
        );
        let message = &callback["message"];
        ensure!(
            message["date"].as_i64().is_some_and(|date| date > 0)
                && message["message_id"].as_i64().is_some_and(|id| id > 0),
            "inaccessible callback unsupported"
        );
        (&callback["from"], message)
    } else {
        (&update["message"]["from"], &update["message"])
    };
    let actor = sender["id"]
        .as_i64()
        .filter(|id| *id > 0)
        .context("numeric actor required")?;
    let chat = message["chat"]["id"]
        .as_i64()
        .filter(|id| *id == actor)
        .context("private chat required")?;
    ensure!(
        message["chat"]["type"] == "private" && sender["is_bot"] != true,
        "private human chat required"
    );
    Ok((update_id, actor, chat, callback.is_some()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_commands_match_the_shared_request_contract() {
        for (command, action) in [
            ("/deploy", "INSTALL_MODEL"),
            ("/switch", "SWITCH_MODEL"),
            ("/delete", "DELETE_MODEL"),
        ] {
            for target in ["PC01", "worker_15", "all"] {
                let request = serde_json::to_value(
                    deployment(&format!("{command} {target} exact 1")).unwrap(),
                )
                .unwrap();
                assert_eq!(request["action"], action);
                assert_eq!(request["all"], target == "all");
                assert_eq!(request["model_id"], "exact");
                assert_eq!(request["version"], "1");
                assert_eq!(
                    request["workers"],
                    if target == "all" {
                        json!([])
                    } else {
                        json!([target])
                    }
                );
            }
        }
        for (command, action) in [
            ("/drain", "DRAIN"),
            ("/resume", "RESUME"),
            ("/restart", "RESTART_AGENT"),
        ] {
            let request =
                serde_json::to_value(deployment(&format!("{command} PC14")).unwrap()).unwrap();
            assert_eq!(request["action"], action);
        }
        for text in [
            "/deploy PC01",
            "/drain _invalid",
            "/resume PC01 extra",
            "/restart @someone",
            "/unknown PC01",
            "/delete PC01 exact 1 extra",
        ] {
            assert!(deployment(text).is_err(), "{text}");
        }
    }
}

pub(super) fn env_allows(actor: i64) -> bool {
    ["TELEGRAM_ADMIN_IDS", "TELEGRAM_ALLOWED_USER_IDS"]
        .into_iter()
        .all(|name| {
            std::env::var(name)
                .ok()
                .filter(|value| !value.trim().is_empty())
                .is_none_or(|list| {
                    let parsed = list
                        .split(',')
                        .map(|id| id.trim().parse::<i64>())
                        .collect::<std::result::Result<Vec<_>, _>>();
                    parsed.is_ok_and(|ids| {
                        !ids.is_empty() && ids.iter().all(|id| *id > 0) && ids.contains(&actor)
                    })
                })
        })
}

async fn webhook(
    State(_state): State<AppState>,
    Extension(cluster): Extension<Arc<Cluster>>,
    headers: HeaderMap,
    Json(update): Json<Value>,
) -> Response {
    let configured = std::env::var("TELEGRAM_WEBHOOK_SECRET").unwrap_or_default();
    let supplied = headers
        .get("x-telegram-bot-api-secret-token")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    if configured.is_empty()
        || configured.len() > 256
        || !configured
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        || !security::constant_eq(configured.as_bytes(), supplied.as_bytes())
    {
        return super::api::failure(StatusCode::UNAUTHORIZED, "invalid webhook secret");
    }
    let (id, actor, chat, _) = match envelope(&update) {
        Ok(value) => value,
        Err(_) => {
            return super::api::failure(
                StatusCode::FORBIDDEN,
                "private numeric Telegram actor required",
            );
        }
    };
    if !env_allows(actor) {
        return super::api::failure(StatusCode::FORBIDDEN, "Telegram actor not allowed");
    }
    let result=async{
        let mut connection=cluster.pool()?.acquire().await?;let tx=connection.client_mut().transaction().await?;
        ensure!(tx.query_opt("SELECT a.telegram_user_id FROM telegram_admins a JOIN users u ON u.id=a.user_id JOIN user_roles ur ON ur.user_id=u.id JOIN roles r ON r.id=ur.role_id WHERE a.telegram_user_id=$1 AND a.active AND u.status='active' AND r.name IN ('admin','operator')", &[&actor]).await?.is_some(),"Telegram actor not allowed");
        let inserted=tx.execute("INSERT INTO telegram_updates(update_id,actor_id,chat_id,state,payload_json) VALUES($1,$2,$3,'pending',$4::text::jsonb) ON CONFLICT DO NOTHING", &[&id,&actor,&chat,&update.to_string()]).await?;
        if inserted==0 {
            let row=tx.query_one("SELECT actor_id,chat_id,payload_json::text,state FROM telegram_updates WHERE update_id=$1", &[&id]).await?;
            ensure!(row.get::<_,i64>(0)==actor&&row.get::<_,i64>(1)==chat&&serde_json::from_str::<Value>(row.get(2))?==update,"update ID collision");
            if row.get::<_,&str>(3)=="completed"{tx.commit().await?;return Ok::<_,anyhow::Error>(());}
        }
        tx.commit().await?;drop(connection);
        cluster.process_telegram_update(id).await
    }.await;
    match result {
        Ok(()) => Json(json!({"ok":true})).into_response(),
        Err(error) if error.to_string().contains("unavailable") => {
            super::api::failure(StatusCode::SERVICE_UNAVAILABLE, "Telegram command pending")
        }
        Err(_) => super::api::failure(StatusCode::FORBIDDEN, "Telegram command denied"),
    }
}

fn deployment(text: &str) -> Result<DeploymentRequest> {
    let parts: Vec<_> = text.split_whitespace().collect();
    ensure!((2..=4).contains(&parts.len()), "invalid command");
    let action = match parts[0] {
        "/deploy" => "INSTALL_MODEL",
        "/switch" => "SWITCH_MODEL",
        "/delete" => "DELETE_MODEL",
        "/drain" => "DRAIN",
        "/resume" => "RESUME",
        "/restart" => "RESTART_AGENT",
        _ => anyhow::bail!("unknown command"),
    };
    let model = matches!(parts[0], "/deploy" | "/switch" | "/delete");
    ensure!(
        parts.len() == if model { 4 } else { 2 },
        "invalid arguments"
    );
    let all = parts[1] == "all";
    if !all {
        crate::worker::config::validate_worker_id(parts[1])?;
    }
    Ok(serde_json::from_value(
        json!({"action":action,"workers":if all{Vec::<String>::new()}else{vec![parts[1].to_owned()]},"all":all,"model_id":if model{Some(parts[2])}else{None},"version":if model{Some(parts[3])}else{None}}),
    )?)
}

impl Cluster {
    pub(crate) async fn recover_telegram_updates(&self) -> Result<()> {
        let connection = self.pool()?.acquire().await?;
        let ids=connection.client().query("SELECT update_id FROM telegram_updates WHERE state='pending' ORDER BY received_at LIMIT 16", &[]).await?.iter().map(|row|row.get::<_,i64>(0)).collect::<Vec<_>>();
        drop(connection);
        for id in ids {
            let _ = self.process_telegram_update(id).await;
        }
        Ok(())
    }

    async fn process_telegram_update(&self, id: i64) -> Result<()> {
        let mut connection = self.pool()?.acquire().await?;
        let tx = connection.client_mut().transaction().await?;
        let row=tx.query_opt("SELECT actor_id,chat_id,payload_json::text FROM telegram_updates WHERE update_id=$1 AND state='pending' FOR UPDATE SKIP LOCKED", &[&id]).await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(());
        };
        let actor: i64 = row.get(0);
        let chat: i64 = row.get(1);
        let update: Value = serde_json::from_str(row.get(2))?;
        let binding=tx.query_opt("SELECT a.user_id,a.session_hash,(SELECT r.name FROM user_roles ur JOIN roles r ON r.id=ur.role_id WHERE ur.user_id=u.id ORDER BY CASE r.name WHEN 'admin' THEN 0 WHEN 'operator' THEN 1 ELSE 2 END LIMIT 1) FROM telegram_admins a JOIN users u ON u.id=a.user_id WHERE a.telegram_user_id=$1 AND a.active AND u.status='active'", &[&actor]).await?;
        let authorized = binding.as_ref().is_some_and(|row| {
            row.get::<_, Option<String>>(2)
                .is_some_and(|role| matches!(role.as_str(), "admin" | "operator"))
        }) && env_allows(actor);
        if !authorized {
            tx.execute("INSERT INTO audit_log(actor_json,target,action,outcome,correlation_id) VALUES(jsonb_build_object('telegram_user_id',$1::bigint),$2,'telegram.command','denied',$3)", &[&actor,&format!("telegram:{id}"),&protocol::identifier()]).await?;
            tx.execute("UPDATE telegram_updates SET state='completed',completed_at=now() WHERE update_id=$1", &[&id]).await?;
            tx.commit().await?;
            anyhow::bail!("Telegram identity revoked");
        }
        let binding = binding.context("Telegram identity revoked")?;
        let user: String = binding.get(0);
        let session: Option<String> = binding.get(1);
        let role: Option<String> = binding.get(2);
        ensure!(
            role.as_deref()
                .is_some_and(|role| matches!(role, "admin" | "operator")),
            "Telegram role denied"
        );
        let result = if let Some(callback) = update.get("callback_query") {
            self.telegram_callback(&tx, id, actor, chat, &user, callback)
                .await
        } else {
            self.telegram_message(
                &tx,
                id,
                actor,
                chat,
                &user,
                session.as_deref(),
                update["message"]["text"].as_str().unwrap_or_default(),
            )
            .await
        };
        if let Err(error) = &result {
            if error.to_string().contains("unavailable") {
                return Err(anyhow::anyhow!("cluster unavailable"));
            }
            tx.execute("INSERT INTO audit_log(actor_user_id,actor_json,target,action,outcome,correlation_id) VALUES($1,jsonb_build_object('id',$1::text,'telegram_user_id',$2::bigint),$3,'telegram.command','denied',$4)", &[&user,&actor,&format!("telegram:{id}"),&protocol::identifier()]).await?;
            if let Some(callback) = update.get("callback_query") {
                alerts::enqueue(&tx,"telegram.callback",&format!("telegram-ack:{id}"),json!({"callback_query_id":callback["id"],"text":"Command denied","show_alert":true})).await?;
            } else {
                alerts::enqueue(&tx,"telegram.message",&format!("telegram-error:{id}"),json!({"chat_id":chat,"text":"Command denied. Check role, fresh dashboard MFA authorization and command arguments."})).await?;
            }
        }
        tx.execute(
            "UPDATE telegram_updates SET state='completed',completed_at=now() WHERE update_id=$1",
            &[&id],
        )
        .await?;
        tx.commit().await?;
        result
    }

    async fn telegram_message(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        id: i64,
        telegram: i64,
        chat: i64,
        user: &str,
        session: Option<&str>,
        text: &str,
    ) -> Result<()> {
        ensure!(text.len() <= 1024, "command too large");
        let parts: Vec<_> = text.split_whitespace().collect();
        let result = match parts.as_slice() {
            ["/start"] | ["/help"] => Some(json!({"help":"Forest cluster: /status, /nodes, /node WORKER, /models, /jobs. Changes require your own fresh dashboard MFA authorization and single-use confirmation. Access is managed by your administrator in Cluster > Security > Telegram."})),
            ["/status"] => Some(json!({"ready":self.is_ready()})),
            ["/nodes"] => Some(json!({"workers":self.workers(None).await?})),
            ["/node", worker] => {
                crate::worker::config::validate_worker_id(worker)?;
                Some(json!({"workers":self.workers(Some(worker)).await?}))
            }
            ["/models"] => Some(json!({"models":self.manifests().await?})),
            ["/jobs"] => Some(json!({"jobs":self.jobs(user).await?})),
            _ => None,
        };
        if let Some(result) = result {
            let text = result.to_string();
            let bounded: String = text.chars().take(3500).collect();
            alerts::enqueue(
                tx,
                "telegram.message",
                &format!("telegram-read:{id}"),
                json!({"chat_id":chat,"text":bounded}),
            )
            .await?;
            store::audit(tx, user, &format!("telegram:{id}"), "telegram.read").await?;
            return Ok(());
        }
        let request = deployment(text)?;
        let session =
            session.context("authorize Telegram from a freshly verified dashboard session")?;
        let principal = security::session_principal(self.pool()?, user, session)?;
        let actor = LifecycleActor::from_principal(&principal)?;
        let confirmation = self.confirm_deployment(&actor, &request).await?;
        let mut request = request;
        request.confirmation = Some(confirmation);
        let nonce = protocol::identifier();
        let hash = protocol::token_hash(&nonce);
        tx.execute("INSERT INTO telegram_nonces(nonce_hash,telegram_user_id,chat_id,action,payload_json,expires_at,session_hash) VALUES($1,$2,$3,'deployment',$4::text::jsonb,now()+interval '2 minutes',$5)", &[&hash,&telegram,&chat,&serde_json::to_string(&request)?,&session]).await?;
        alerts::enqueue(tx,"telegram.message",&format!("telegram-confirm:{id}"),json!({"chat_id":chat,"text":"Confirm the requested fleet operation (expires in two minutes)","reply_markup":{"inline_keyboard":[[{"text":"Confirm","callback_data":format!("f:{nonce}")}]]}})).await?;
        store::audit(
            tx,
            user,
            &format!("telegram:{id}"),
            "telegram.confirm.issue",
        )
        .await?;
        Ok(())
    }

    async fn telegram_callback(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        id: i64,
        telegram: i64,
        chat: i64,
        user: &str,
        callback: &Value,
    ) -> Result<()> {
        let data = callback["data"]
            .as_str()
            .filter(|data| data.len() <= 64)
            .context("invalid callback")?;
        let nonce = data
            .strip_prefix("f:")
            .filter(|nonce| nonce.len() == 48 && nonce.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .context("invalid callback")?;
        let hash = protocol::token_hash(nonce);
        let row=tx.query_opt("SELECT n.payload_json::text,n.session_hash,n.expires_at>now(),n.consumed_at IS NULL FROM telegram_nonces n JOIN telegram_admins a ON a.telegram_user_id=n.telegram_user_id WHERE n.nonce_hash=$1 AND n.telegram_user_id=$2 AND n.chat_id=$3 AND a.user_id=$4 AND a.active AND n.action='deployment' FOR UPDATE OF n", &[&hash,&telegram,&chat,&user]).await?.context("unknown callback")?;
        ensure!(row.get::<_, bool>(3), "callback already used");
        let source = format!("telegram:{hash}");
        let completed = tx
            .query_opt("SELECT id FROM deployments WHERE source_key=$1", &[&source])
            .await?;
        if completed.is_none() {
            ensure!(row.get::<_, bool>(2), "callback expired");
            let session: Option<String> = row.get(1);
            let session = session.context("MFA session required")?;
            let principal = security::session_principal(self.pool()?, user, &session)?;
            let actor = LifecycleActor::from_principal(&principal)?;
            let request: DeploymentRequest = serde_json::from_str(row.get(0))?;
            self.create_deployment_once(&actor, request, Some(&source))
                .await?;
        }
        tx.execute(
            "UPDATE telegram_nonces SET consumed_at=now() WHERE nonce_hash=$1",
            &[&hash],
        )
        .await?;
        alerts::enqueue(
            tx,
            "telegram.callback",
            &format!("telegram-ack:{id}"),
            json!({"callback_query_id":callback["id"],"text":"Operation accepted"}),
        )
        .await?;
        store::audit(tx, user, &source, "telegram.execute").await?;
        Ok(())
    }
}
