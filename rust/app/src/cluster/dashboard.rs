use super::{Cluster, store::row_json};
use anyhow::{Result, ensure};
use serde_json::{Value, json};

pub(super) fn identity<'a>(data: &'a Value, key: &str) -> Result<Option<&'a str>> {
    data.get(key)
        .map(|value| {
            value
                .as_str()
                .filter(|text| {
                    !text.is_empty() && text.len() <= 256 && !text.chars().any(char::is_control)
                })
                .ok_or_else(|| anyhow::anyhow!("invalid worker {key}"))
        })
        .transpose()
}

pub(super) fn telemetry(data: &Value) -> Result<Option<Value>> {
    let Some(value) = data.get("telemetry") else {
        return Ok(None);
    };
    ensure!(
        value.is_object() && value.to_string().len() <= 32768,
        "invalid telemetry"
    );
    let mut result = json!({});
    for name in ["disk_free_bytes", "ram_total_bytes", "ram_available_bytes"] {
        if let Some(number) = value.get(name).filter(|number| !number.is_null()) {
            ensure!(
                number
                    .as_u64()
                    .is_some_and(|number| number <= i64::MAX as u64),
                "invalid telemetry metric"
            );
            result[name] = number.clone();
        }
    }
    if let Some(gpus) = value.get("gpus").filter(|gpus| !gpus.is_null()) {
        let gpus = gpus
            .as_array()
            .filter(|gpus| gpus.len() <= 64)
            .ok_or_else(|| anyhow::anyhow!("invalid GPU telemetry"))?;
        let mut checked = Vec::new();
        for gpu in gpus {
            let mut output = json!({});
            for name in ["name", "driver_version"] {
                output[name] = json!(
                    identity(gpu, name)?.ok_or_else(|| anyhow::anyhow!("missing GPU identity"))?
                );
            }
            for (name, maximum) in [
                ("memory_total_mb", 1_048_576),
                ("memory_used_mb", 1_048_576),
                ("memory_free_mb", 1_048_576),
                ("utilization_percent", 100),
                ("temperature_c", 200),
            ] {
                if let Some(number) = gpu.get(name).filter(|number| !number.is_null()) {
                    ensure!(
                        number.as_u64().is_some_and(|number| number <= maximum),
                        "invalid GPU metric"
                    );
                    output[name] = number.clone();
                }
            }
            if let Some(total) = output["memory_total_mb"].as_u64() {
                ensure!(
                    ["memory_used_mb", "memory_free_mb"]
                        .iter()
                        .all(|key| output[key].as_u64().is_none_or(|value| value <= total)),
                    "inconsistent GPU memory"
                );
            }
            checked.push(output);
        }
        result["gpus"] = json!(checked);
    }
    ensure!(
        result["ram_available_bytes"]
            .as_u64()
            .zip(result["ram_total_bytes"].as_u64())
            .is_none_or(|(free, total)| free <= total),
        "inconsistent RAM telemetry"
    );
    Ok(Some(result))
}

pub(super) fn timing(data: &Value) -> Result<()> {
    let Some(value) = data.get("timing") else {
        return Ok(());
    };
    let object = value
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("invalid worker timing"))?;
    for (key, value) in object {
        ensure!(
            [
                "load_ms",
                "inference_ms",
                "first_token_ms",
                "generation_ms",
                "completion_tokens"
            ]
            .contains(&key.as_str()),
            "unknown worker timing"
        );
        ensure!(
            value.as_u64().is_some_and(|number| number
                <= if key == "completion_tokens" {
                    1_048_576
                } else {
                    3_600_000
                }),
            "invalid worker timing duration"
        );
    }
    ensure!(
        value["first_token_ms"]
            .as_u64()
            .zip(value["inference_ms"].as_u64())
            .is_none_or(|(first, total)| first <= total),
        "inconsistent worker first token timing"
    );
    ensure!(
        value["generation_ms"]
            .as_u64()
            .zip(value["inference_ms"].as_u64())
            .is_none_or(|(generation, total)| generation <= total),
        "inconsistent worker generation timing"
    );
    if let Some(tokens) = value["completion_tokens"].as_u64() {
        ensure!(
            data["result"]["usage"]["completion_tokens"].as_u64() == Some(tokens),
            "worker timing token usage mismatch"
        );
    }
    Ok(())
}

impl Cluster {
    pub(super) async fn job_attempts(&self, job: &str) -> Result<Vec<Value>> {
        let connection = self.pool()?.acquire().await?;
        let rows = connection.client().query(
            "SELECT (to_jsonb(a)||jsonb_build_object(
                'queue_ms',CASE WHEN e.reserved_at IS NOT NULL THEN GREATEST(0,EXTRACT(EPOCH FROM(e.reserved_at-COALESCE(e.queued_at,j.created_at)))*1000)::bigint END,
                'ttft_ms',CASE WHEN e.first_token_at IS NOT NULL AND e.reserved_at IS NOT NULL THEN GREATEST(0,EXTRACT(EPOCH FROM(e.first_token_at-e.reserved_at))*1000)::bigint END,
                'worker_timing',e.timing))::text
            FROM job_attempts a JOIN jobs j ON j.id=a.job_id LEFT JOIN LATERAL (
                SELECT min(created_at) FILTER(WHERE payload_json->>'status'='RESERVED' AND payload_json->>'attempt_id'=a.attempt_id) AS reserved_at,
                    min(created_at) FILTER(WHERE event_type='token' AND attempt_id=a.attempt_id AND payload_json->>'_observed_text'='true') AS first_token_at,
                    (SELECT max(q.created_at) FROM job_events q WHERE q.job_id=j.id AND (q.event_type='reset' OR q.payload_json->>'status'='QUEUED')
                        AND q.id<(SELECT min(r.id) FROM job_events r WHERE r.job_id=j.id AND r.payload_json->>'status'='RESERVED' AND r.payload_json->>'attempt_id'=a.attempt_id)) AS queued_at,
                    (SELECT c.payload_json->'timing' FROM job_events c WHERE c.attempt_id=a.attempt_id AND c.event_type='complete' ORDER BY c.id DESC LIMIT 1) AS timing
                FROM job_events WHERE job_id=j.id
            ) e ON true WHERE a.job_id=$1 ORDER BY a.attempt_no",
            &[&job],
        ).await?;
        let mut attempts = rows.iter().map(row_json).collect::<Result<Vec<_>>>()?;
        for attempt in &mut attempts {
            let metrics = &attempt["worker_timing"];
            attempt["tps"] = metrics["completion_tokens"]
                .as_u64()
                .zip(metrics["inference_ms"].as_u64())
                .filter(|(_, duration)| *duration > 0)
                .map(|(tokens, duration)| json!(tokens as f64 * 1000.0 / duration as f64))
                .unwrap_or(Value::Null);
        }
        Ok(attempts)
    }
}
