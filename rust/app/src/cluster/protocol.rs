use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const MAX_FRAME_BYTES: usize = 262_144;
pub const HEARTBEAT_SECONDS: u64 = 5;
pub const STALE_SECONDS: i64 = 20;

pub(crate) fn has_output(token: &Value) -> bool {
    let nonempty = |value: &Value| value.as_str().is_some_and(|text| !text.is_empty());
    nonempty(token)
        || token["choices"].as_array().is_some_and(|choices| {
            choices.iter().any(|choice| {
                let delta = &choice["delta"];
                nonempty(&delta["content"])
                    || nonempty(&delta["reasoning_content"])
                    || delta["tool_calls"].as_array().is_some_and(|calls| {
                        calls.iter().any(|call| {
                            nonempty(&call["id"])
                                || nonempty(&call["function"]["name"])
                                || nonempty(&call["function"]["arguments"])
                        })
                    })
            })
        })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Frame {
    pub v: u32,
    #[serde(rename = "type")]
    pub kind: String,
    pub session_id: String,
    pub ts: String,
    #[serde(flatten)]
    pub data: Value,
}

impl Frame {
    pub fn decode_master(text: &str) -> Result<Self> {
        ensure!(text.len() <= MAX_FRAME_BYTES, "frame too large");
        let frame: Self = serde_json::from_str(text)?;
        ensure!(frame.v == 1, "unsupported protocol version");
        ensure!(
            !frame.session_id.is_empty() && frame.session_id.len() <= 128,
            "invalid session"
        );
        chrono::DateTime::parse_from_rfc3339(&frame.ts)?;
        match frame.kind.as_str() {
            "AUTH_OK" | "JOB_ASSIGN" | "JOB_CANCEL" | "LEASE_RENEW" | "MODEL_OPERATION"
            | "DRAIN" | "RESUME" | "RECONCILE" => (),
            _ => bail!("unknown master frame type"),
        }
        Ok(frame)
    }

    pub fn decode(text: &str) -> Result<Self> {
        ensure!(text.len() <= MAX_FRAME_BYTES, "frame too large");
        let frame: Self = serde_json::from_str(text)?;
        ensure!(frame.v == 1, "unsupported protocol version");
        ensure!(frame.session_id.len() <= 128, "invalid session");
        chrono::DateTime::parse_from_rfc3339(&frame.ts)?;
        match frame.kind.as_str() {
            "AUTH" | "REGISTER" | "HEARTBEAT" | "JOB_ACCEPT" | "JOB_REJECT" | "TOKEN_BATCH"
            | "JOB_PROGRESS" | "JOB_COMPLETE" | "JOB_FAILED" | "OP_PROGRESS" | "OP_RESULT" => (),
            _ => bail!("unknown worker frame type"),
        }
        Ok(frame)
    }

    pub fn field(&self, name: &str) -> Result<&str> {
        self.data[name]
            .as_str()
            .filter(|text| !text.is_empty() && text.len() <= 128)
            .ok_or_else(|| anyhow::anyhow!("invalid {name}"))
    }
}

pub fn envelope(kind: &str, session: &str, data: Value) -> Value {
    let mut frame = data.as_object().cloned().unwrap_or_default();
    frame.insert("v".into(), json!(1));
    frame.insert("type".into(), json!(kind));
    frame.insert("session_id".into(), json!(session));
    frame.insert("ts".into(), json!(chrono::Utc::now().to_rfc3339()));
    Value::Object(frame)
}

pub fn identifier() -> String {
    use ring::rand::SecureRandom;
    let mut bytes = [0; 24];
    ring::rand::SystemRandom::new()
        .fill(&mut bytes)
        .expect("OS random source unavailable");
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn token_hash(token: &str) -> String {
    ring::digest::digest(&ring::digest::SHA256, token.as_bytes())
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
