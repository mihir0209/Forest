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
    fn human_lists_are_bounded_paginated_and_project_only_summary_fields() {
        for route in ["nodes", "models", "jobs"] {
            let records = (0..13).map(|i|json!({"id":format!("actual-{i}"),"model_id":format!("model-{i}"),"version":"1","model_version":"1","status":"offline","workload":"text","runtime":"llama.cpp","manifest_json":{"secret":"never-show"},"request_json":{"prompt":"private prompt"}})).collect::<Vec<_>>();
            let view = ReadView::parse(&format!("r:{route}:0")).unwrap();
            let (text, menu) = list_reply(&view, &records);
            assert!(text.contains("page 1/4"));
            assert!(text.contains(if route == "models" {
                "model-0"
            } else {
                "actual-0"
            }));
            assert!(!text.contains("never-show"));
            assert!(!text.contains("private prompt"));
            assert!(!text.contains(if route == "models" {
                "model-4"
            } else {
                "actual-4"
            }));
            assert!(text.chars().count() < 3500);
            assert!(menu.to_string().contains(&format!("r:{route}:1")));
            let last = ReadView::parse(&format!("r:{route}:999999")).unwrap();
            assert!(list_reply(&last, &records).0.contains("page 4/4"));
            assert!(list_reply(&view, &[]).0.contains("No "));
        }
    }

    #[test]
    fn telegram_worker_projection_distinguishes_current_and_last_reported_health() {
        let mut worker = json!({"id":"PC01","status":"online","runtime_healthy":true,
            "vram_free_mb":4096,"vram_total_mb":8192,"disk_free_bytes":123456789,
            "last_heartbeat_at":"2026-12-08T09:00:00Z"});
        let online = record_line("nodes", &worker);
        assert!(online.contains("runtime healthy"));
        assert!(online.contains("VRAM free/total: 4096/8192 MiB; disk free: 123456789 bytes"));
        assert!(!online.contains("last reported"));
        for status in ["disconnected", "offline"] {
            worker["status"] = json!(status);
            worker["runtime_healthy"] = json!(false);
            let offline = record_line("node", &worker);
            assert!(offline.contains("runtime health unavailable"));
            assert!(!offline.contains("runtime not healthy"));
            assert!(offline.contains("Last reported VRAM free/total: 4096/8192 MiB; last reported disk free: 123456789 bytes"));
            assert!(offline.contains("Last heartbeat: 2026-12-08T09:00:00Z"));
        }
        worker["last_heartbeat_at"] = Value::Null;
        assert!(record_line("node", &worker).contains("Last heartbeat: unknown"));
        worker["status"] = json!("online");
        assert!(record_line("node", &worker).contains("runtime not healthy"));
    }

    #[test]
    fn telegram_worker_guidance_uses_existing_fleet_route() {
        assert!(
            std::path::Path::new(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../src/app/cluster/page.js"
            ))
            .is_file()
        );
        let view = ReadView::parse("r:nodes:0").unwrap();
        for records in [vec![], vec![json!({"id":"PC01","status":"offline"})]] {
            let text = list_reply(&view, &records).0;
            assert!(text.contains("/cluster ") || text.contains("/cluster."));
            assert!(!text.contains("/cluster/workers"));
        }
    }

    #[test]
    fn menu_namespace_is_strict_and_never_accepts_mutations_or_nonce_tokens() {
        for data in [
            "r:status:0",
            "r:help:0",
            "r:nodes:1",
            "r:models:2",
            "r:jobs:0",
            "r:node:PC01",
        ] {
            assert!(ReadView::parse(data).is_ok(), "{data}");
        }
        for data in [
            "r:deploy:0",
            "r:node:../PC01",
            "r:status:1",
            "r:jobs:-1",
            "r:jobs:9999999",
            "r:nodes:0:extra",
            "r:node:",
            "f:abc",
            "c:abc",
        ] {
            assert!(ReadView::parse(data).is_err(), "{data}");
        }
        for row in main_menu() {
            for button in row.as_array().unwrap() {
                let data = button["callback_data"].as_str().unwrap();
                assert!(data.len() <= 64);
                assert!(ReadView::parse(data).is_ok());
            }
        }
        assert_eq!(
            command_text("/status@forest_fixture_bot").unwrap(),
            "/status"
        );
        assert_eq!(
            command_text("/drain@forest_fixture_bot PC01").unwrap(),
            "/drain PC01"
        );
        assert!(command_text("/status@bad!").is_err());
        let text = confirmation_text(&deployment("/deploy PC01 actual-model 7").unwrap());
        for expected in ["Install model", "PC01", "actual-model @ 7", "two minutes"] {
            assert!(text.contains(expected));
        }
        let commands = slash_commands();
        for command in commands.as_array().unwrap() {
            assert!(command["description"].as_str().unwrap().len() <= 256);
        }
        assert!(
            denial(&anyhow::anyhow!("fresh MFA required")).contains("/cluster/security#telegram")
        );
    }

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

fn recovery() -> &'static str {
    if matches!(security::auth_mode(), Ok(security::AuthMode::Password)) {
        "Open /cluster/security#telegram in your dashboard, sign in, authorize your own Telegram ID, then send the command again."
    } else {
        "Open /cluster/security#telegram in your dashboard, verify MFA, authorize your own Telegram ID, then send the command again."
    }
}
const HELP: &str = "Forest cluster
/status — master readiness
/nodes — workers
/node WORKER — one worker (example: /node PC01)
/models — registered models
/jobs — your visible recent jobs

Operations:
/deploy WORKER|all MODEL VERSION
/switch WORKER|all MODEL VERSION
/delete WORKER|all MODEL VERSION
/drain WORKER|all
/resume WORKER|all
/restart WORKER|all
Example: /deploy PC01 my-model 1
Changes need current dashboard authorization and a single-use confirmation. The default MFA mode also requires a verified authenticator. Operations: /cluster/deployments. Telegram access: /cluster/security#telegram.";

pub(super) fn slash_commands() -> Value {
    json!([
        {"command":"start","description":"Open the Forest menu"},
        {"command":"help","description":"Command syntax and access help"},
        {"command":"status","description":"Check master readiness"},
        {"command":"nodes","description":"List workers and health"},
        {"command":"node","description":"Inspect a worker: /node PC01"},
        {"command":"models","description":"List registered models"},
        {"command":"jobs","description":"List your visible recent jobs"},
        {"command":"deploy","description":"Install: /deploy PC01 MODEL VERSION"},
        {"command":"switch","description":"Switch: /switch PC01 MODEL VERSION"},
        {"command":"delete","description":"Delete: /delete PC01 MODEL VERSION"},
        {"command":"drain","description":"Drain a worker: /drain PC01"},
        {"command":"resume","description":"Resume a worker: /resume PC01"},
        {"command":"restart","description":"Restart an agent: /restart PC01"}
    ])
}

fn command_text(text: &str) -> Result<String> {
    ensure!(text.len() <= 1024, "command too large");
    let mut parts = text.split_whitespace();
    let command = parts.next().context("invalid command")?;
    let command = if let Some((command, bot)) = command.split_once('@') {
        ensure!(
            (5..=64).contains(&bot.len())
                && bot.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
            "invalid command"
        );
        command
    } else {
        command
    };
    Ok(std::iter::once(command)
        .chain(parts)
        .collect::<Vec<_>>()
        .join(" "))
}

#[derive(Debug, PartialEq)]
struct ReadView {
    route: String,
    page: usize,
    worker: Option<String>,
}
impl ReadView {
    fn parse(data: &str) -> Result<Self> {
        ensure!(data.len() <= 64, "invalid menu");
        let parts: Vec<_> = data.split(':').collect();
        ensure!(parts.len() == 3 && parts[0] == "r", "invalid menu");
        let route = parts[1];
        ensure!(
            ["status", "nodes", "node", "models", "jobs", "help"].contains(&route),
            "invalid menu"
        );
        let (page, worker) = if route == "node" {
            crate::worker::config::validate_worker_id(parts[2])?;
            (0, Some(parts[2].to_owned()))
        } else {
            ensure!(
                !parts[2].is_empty()
                    && parts[2].len() <= 6
                    && parts[2].bytes().all(|b| b.is_ascii_digit()),
                "invalid menu"
            );
            let page = parts[2].parse()?;
            ensure!(
                matches!(route, "nodes" | "models" | "jobs") || page == 0,
                "invalid menu"
            );
            (page, None)
        };
        Ok(Self {
            route: route.to_owned(),
            page,
            worker,
        })
    }
    fn command(text: &str) -> Option<Self> {
        let parts: Vec<_> = text.split_whitespace().collect();
        let route = match parts.as_slice() {
            ["/start"] | ["/help"] => "help",
            ["/status"] => "status",
            ["/nodes"] => "nodes",
            ["/models"] => "models",
            ["/jobs"] => "jobs",
            ["/node", _] => "node",
            _ => return None,
        };
        Some(Self {
            route: route.into(),
            page: 0,
            worker: (route == "node").then(|| parts[1].to_owned()),
        })
    }
    fn data(&self, page: usize) -> String {
        format!(
            "r:{}:{}",
            self.route,
            self.worker
                .as_deref()
                .map(str::to_owned)
                .unwrap_or_else(|| page.to_string())
        )
    }
}

// Plain text only: explicitly project public operational fields, never payloads or manifests.
fn field(record: &Value, name: &str) -> String {
    record[name]
        .as_str()
        .unwrap_or("unknown")
        .chars()
        .filter(|c| !c.is_control())
        .take(128)
        .collect()
}
fn record_line(route: &str, record: &Value) -> String {
    match route {
        "nodes" | "node" => {
            let online = record["status"] == "online";
            let summary = format!(
                "{} — {}{}; runtime {}\n{}VRAM free/total: {}/{} MiB; {}disk free: {} bytes",
                field(record, "id"),
                field(record, "status"),
                if record["drained"] == true {
                    "; drained"
                } else {
                    ""
                },
                if !online {
                    "health unavailable (worker not connected)"
                } else if record["runtime_healthy"] == true {
                    "healthy"
                } else {
                    "not healthy"
                },
                if online { "" } else { "Last reported " },
                record["vram_free_mb"]
                    .as_i64()
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "unknown".into()),
                record["vram_total_mb"]
                    .as_i64()
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "unknown".into()),
                if online { "" } else { "last reported " },
                record["disk_free_bytes"]
                    .as_i64()
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "unknown".into())
            );
            if online {
                summary
            } else {
                format!(
                    "{summary}\nLast heartbeat: {}",
                    field(record, "last_heartbeat_at")
                )
            }
        }
        "models" => format!(
            "{} @ {} — {} / {}{}",
            field(record, "model_id"),
            field(record, "version"),
            field(record, "workload"),
            field(record, "runtime"),
            if record["deprecated"] == true {
                "; deprecated"
            } else {
                ""
            }
        ),
        "jobs" => format!(
            "{} — {}\n{} @ {} ({})",
            field(record, "id"),
            field(record, "status"),
            field(record, "model_id"),
            field(record, "model_version"),
            field(record, "workload")
        ),
        _ => unreachable!(),
    }
}
fn main_menu() -> Vec<Value> {
    vec![
        json!([{"text":"Status","callback_data":"r:status:0"},{"text":"Workers","callback_data":"r:nodes:0"}]),
        json!([{"text":"Models","callback_data":"r:models:0"},{"text":"Jobs","callback_data":"r:jobs:0"}]),
        json!([{"text":"Help / main menu","callback_data":"r:help:0"}]),
    ]
}
fn list_reply(view: &ReadView, records: &[Value]) -> (String, Value) {
    let pages = records.len().div_ceil(4).max(1);
    let page = view.page.min(pages - 1);
    let title = match view.route.as_str() {
        "nodes" => "Workers",
        "node" => "Worker",
        "models" => "Registered models",
        "jobs" => "Recent jobs (up to 100 visible)",
        _ => unreachable!(),
    };
    let mut text = format!("{title} — page {}/{}", page + 1, pages);
    if records.is_empty() {
        text.push_str(match view.route.as_str() {
            "nodes" => "\nNo workers enrolled. Open /cluster to enroll a worker.",
            "node" => "\nWorker not found. Use /nodes to see actual worker IDs.",
            "models" => "\nNo models registered. Open /cluster/models to register a signed model.",
            _ => "\nNo jobs visible to your account.",
        });
    } else {
        for record in records.iter().skip(page * 4).take(4) {
            text.push_str("\n\n");
            text.push_str(&record_line(&view.route, record));
        }
        if matches!(view.route.as_str(), "nodes" | "node") {
            text.push_str("\n\nOffline/unhealthy? Check the worker connection and runtime in /cluster. Use /node WORKER for one worker.");
        }
    }
    let mut keyboard = main_menu();
    let mut navigation = Vec::new();
    if page > 0 {
        navigation.push(json!({"text":"Previous","callback_data":view.data(page-1)}));
    }
    navigation.push(json!({"text":"Refresh","callback_data":view.data(page)}));
    if page + 1 < pages {
        navigation.push(json!({"text":"Next","callback_data":view.data(page+1)}));
    }
    if view.route == "node" {
        navigation.push(json!({"text":"Back to workers","callback_data":"r:nodes:0"}));
    }
    // A maximal 64-byte worker ID remains usable by slash command, without emitting an oversized callback.
    navigation.retain(|button| {
        button["callback_data"]
            .as_str()
            .is_some_and(|data| data.len() <= 64)
    });
    keyboard.push(json!(navigation));
    (text, json!({"inline_keyboard":keyboard}))
}
fn confirmation_text(request: &DeploymentRequest) -> String {
    let action = match serde_json::to_value(request)
        .ok()
        .and_then(|value| value["action"].as_str().map(str::to_owned))
        .as_deref()
    {
        Some("INSTALL_MODEL") => "Install model",
        Some("SWITCH_MODEL") => "Switch model",
        Some("DELETE_MODEL") => "Delete model",
        Some("DRAIN") => "Drain workers",
        Some("RESUME") => "Resume workers",
        Some("RESTART_AGENT") => "Restart worker agent",
        _ => "Fleet operation",
    };
    let targets = if request.all {
        "all enrolled workers".to_owned()
    } else {
        request.workers.join(", ")
    };
    let model = request
        .model_id
        .as_ref()
        .map(|model| {
            format!(
                "\nModel: {model} @ {}",
                request.version.as_deref().unwrap_or("unknown")
            )
        })
        .unwrap_or_default();
    format!(
        "{action}\nTargets: {targets}{model}\nConfirm or cancel within two minutes. Operations: /cluster/deployments."
    )
}

fn denial(error: &anyhow::Error) -> String {
    let recovery = recovery();
    let reason = error.to_string();
    if reason.contains("already used") {
        return "This confirmation was already used. Check Operations at /cluster/deployments before issuing another command.".into();
    }
    if reason.contains("expired") {
        return format!("Confirmation expired. {recovery}");
    }
    if reason.contains("callback") || reason.contains("menu") {
        return "Invalid or unavailable button. Send /help to open a new menu.".into();
    }
    if reason.contains("command") || reason.contains("arguments") || reason.contains("Worker ID") {
        return format!("Unknown command or invalid arguments.\n{HELP}");
    }
    format!("Operation denied. Check your role and fresh authorization. {recovery}")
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
                alerts::enqueue(&tx,"telegram.callback",&format!("telegram-ack:{id}"),json!({"callback_query_id":callback["id"],"text":denial(error).chars().take(200).collect::<String>(),"show_alert":true})).await?;
                alerts::enqueue(
                    &tx,
                    "telegram.message",
                    &format!("telegram-error:{id}"),
                    json!({"chat_id":chat,"text":denial(error)}),
                )
                .await?;
            } else {
                alerts::enqueue(
                    &tx,
                    "telegram.message",
                    &format!("telegram-error:{id}"),
                    json!({"chat_id":chat,"text":denial(error)}),
                )
                .await?;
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
        let text = command_text(text)?;
        if let Some(view) = ReadView::command(&text) {
            self.telegram_read(tx, id, chat, user, &view).await?;
            return Ok(());
        }
        let request = deployment(&text)?;
        let session = session.context("authorize Telegram from a current dashboard session")?;
        let principal = security::session_principal(self.pool()?, user, session)?;
        let actor = LifecycleActor::from_principal(&principal)?;
        let confirmation = self.confirm_deployment(&actor, &request).await?;
        let mut request = request;
        request.confirmation = Some(confirmation);
        let nonce = protocol::identifier();
        let hash = protocol::token_hash(&nonce);
        tx.execute("INSERT INTO telegram_nonces(nonce_hash,telegram_user_id,chat_id,action,payload_json,expires_at,session_hash) VALUES($1,$2,$3,'deployment',$4::text::jsonb,now()+interval '2 minutes',$5)", &[&hash,&telegram,&chat,&serde_json::to_string(&request)?,&session]).await?;
        alerts::enqueue(tx,"telegram.message",&format!("telegram-confirm:{id}"),json!({"chat_id":chat,"text":confirmation_text(&request),"reply_markup":{"inline_keyboard":[[{"text":"Confirm","callback_data":format!("f:{nonce}")},{"text":"Cancel","callback_data":format!("c:{nonce}")}]]}})).await?;
        store::audit(
            tx,
            user,
            &format!("telegram:{id}"),
            "telegram.confirm.issue",
        )
        .await?;
        Ok(())
    }

    async fn telegram_read(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        id: i64,
        chat: i64,
        user: &str,
        view: &ReadView,
    ) -> Result<()> {
        let (text, markup) = match view.route.as_str() {
            "help" => (HELP.to_owned(), json!({"inline_keyboard":main_menu()})),
            "status" => {
                let workers = self.workers(None).await?;
                let online = workers.iter().filter(|w| w["status"] == "online").count();
                (
                    format!(
                        "Forest master: {}\nWorkers: {} enrolled; {} online; {} in other states.\nUse Workers to inspect connections and runtime health. Operations: /cluster/deployments.",
                        if self.is_ready() {
                            "ready"
                        } else {
                            "not ready — check database and scheduler"
                        },
                        workers.len(),
                        online,
                        workers.len() - online
                    ),
                    json!({"inline_keyboard": ([main_menu(),vec![json!([{"text":"Refresh","callback_data":"r:status:0"}])]].concat())}),
                )
            }
            "nodes" => list_reply(view, &self.workers(None).await?),
            "node" => {
                let worker = view.worker.as_deref().context("invalid menu")?;
                crate::worker::config::validate_worker_id(worker)?;
                list_reply(view, &self.workers(Some(worker)).await?)
            }
            "models" => list_reply(view, &self.manifests().await?),
            "jobs" => list_reply(view, &self.jobs(user).await?),
            _ => anyhow::bail!("invalid menu"),
        };
        alerts::enqueue(
            tx,
            "telegram.message",
            &format!("telegram-read:{id}"),
            json!({"chat_id":chat,"text":text,"reply_markup":markup}),
        )
        .await?;
        store::audit(tx, user, &format!("telegram:{id}"), "telegram.read").await?;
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
        if data.starts_with("r:") {
            let view = ReadView::parse(data)?;
            self.telegram_read(tx, id, chat, user, &view).await?;
            alerts::enqueue(
                tx,
                "telegram.callback",
                &format!("telegram-ack:{id}"),
                json!({"callback_query_id":callback["id"],"text":"Updated"}),
            )
            .await?;
            return Ok(());
        }
        let cancel = data.starts_with("c:");
        let nonce = data
            .strip_prefix(if cancel { "c:" } else { "f:" })
            .filter(|nonce| nonce.len() == 48 && nonce.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .context("invalid callback")?;
        let hash = protocol::token_hash(nonce);
        let row=tx.query_opt("SELECT n.payload_json::text,n.session_hash,n.expires_at>now(),n.consumed_at IS NULL FROM telegram_nonces n JOIN telegram_admins a ON a.telegram_user_id=n.telegram_user_id WHERE n.nonce_hash=$1 AND n.telegram_user_id=$2 AND n.chat_id=$3 AND a.user_id=$4 AND a.active AND n.action='deployment' FOR UPDATE OF n", &[&hash,&telegram,&chat,&user]).await?.context("unknown callback")?;
        ensure!(row.get::<_, bool>(3), "callback already used");
        if cancel {
            ensure!(
                tx.query_opt(
                    "SELECT id FROM deployments WHERE source_key=$1",
                    &[&format!("telegram:{hash}")]
                )
                .await?
                .is_none(),
                "callback already used"
            );
            ensure!(row.get::<_, bool>(2), "callback expired");
            tx.execute(
                "UPDATE telegram_nonces SET consumed_at=now() WHERE nonce_hash=$1",
                &[&hash],
            )
            .await?;
            alerts::enqueue(
                tx,
                "telegram.callback",
                &format!("telegram-ack:{id}"),
                json!({"callback_query_id":callback["id"],"text":"Operation cancelled"}),
            )
            .await?;
            alerts::enqueue(tx,"telegram.message",&format!("telegram-cancel:{id}"),json!({"chat_id":chat,"text":"Cancelled. No deployment was created by this cancellation. Send /help to open the menu."})).await?;
            store::audit(tx, user, &format!("telegram:{hash}"), "telegram.cancel").await?;
            return Ok(());
        }
        let source = format!("telegram:{hash}");
        let completed = tx
            .query_opt("SELECT id FROM deployments WHERE source_key=$1", &[&source])
            .await?;
        let deployment_id = if let Some(row) = completed {
            row.get::<_, String>(0)
        } else {
            ensure!(row.get::<_, bool>(2), "callback expired");
            let session: Option<String> = row.get(1);
            let session = session.context("persisted user session required")?;
            let principal = security::session_principal(self.pool()?, user, &session)?;
            let actor = LifecycleActor::from_principal(&principal)?;
            let request: DeploymentRequest = serde_json::from_str(row.get(0))?;
            let deployment = self
                .create_deployment_once(&actor, request, Some(&source))
                .await?;
            deployment["id"]
                .as_str()
                .context("deployment receipt unavailable")?
                .to_owned()
        };
        alerts::enqueue(tx,"telegram.message",&format!("telegram-receipt:{id}"),json!({"chat_id":chat,"text":format!("Operation accepted. Deployment: {deployment_id}\nTrack it in Operations: /cluster/deployments (find this deployment ID)."),"reply_markup":{"inline_keyboard":main_menu()}})).await?;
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
