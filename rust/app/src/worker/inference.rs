use super::{OffloadEvidence, SupervisedChild};
use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc;

pub async fn embedding(
    client: &reqwest::Client,
    port: u16,
    input: &Value,
    child: &mut Option<SupervisedChild>,
    evidence: &Arc<Mutex<OffloadEvidence>>,
) -> Result<Value> {
    crate::cluster::embeddings::request(input)?;
    let started = std::time::Instant::now();
    let operation = async {
        let response = client
            .post(format!("http://127.0.0.1:{port}/v1/embeddings"))
            .json(input)
            .send()
            .await?;
        ensure!(
            response.status().is_success(),
            "Runtime rejected embedding request"
        );
        ensure!(
            response
                .headers()
                .get("content-type")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value
                    .split(';')
                    .next()
                    .is_some_and(|value| value.trim() == "application/json")),
            "Runtime did not return embedding JSON"
        );
        let value = super::bounded_json(response, crate::cluster::embeddings::RESULT_LIMIT).await?;
        crate::cluster::embeddings::result(
            &value,
            input,
            input["model"].as_str().context("Verified model missing")?,
        )
    };
    tokio::pin!(operation);
    let mut timer = tokio::time::interval(Duration::from_millis(30));
    let mut result = loop {
        tokio::select! {
            biased;
            _ = timer.tick() => {
                ensure!(matches!(child.as_mut().context("Runtime missing")?.child_mut().try_wait(), Ok(None)), "Runtime crashed during embedding");
                ensure!(!evidence.lock().unwrap_or_else(|poison| poison.into_inner()).fault, "Runtime GPU/disk/log fault");
            }
            result = &mut operation => break result?,
        }
    };
    result["_forest_timing"] = json!({"inference_ms": super::super::timing::elapsed(started)});
    Ok(result)
}

pub async fn stream(
    client: &reqwest::Client,
    port: u16,
    mut input: Value,
    output: &mpsc::Sender<Value>,
    child: &mut Option<SupervisedChild>,
    evidence: &Arc<Mutex<OffloadEvidence>>,
) -> Result<Value> {
    let started = std::time::Instant::now();
    let mut timing = super::super::timing::InferenceTiming::default();
    let request = input
        .as_object_mut()
        .context("Text input must be a chat request object")?;
    ensure!(
        request.get("messages").is_some_and(Value::is_array),
        "Text input requires messages"
    );
    ensure!(
        !request.contains_key("n") || request["n"] == 1,
        "Only one completion is supported"
    );
    let max_tokens = request
        .get("max_tokens")
        .or_else(|| request.get("max_completion_tokens"))
        .map(|value| {
            value
                .as_u64()
                .filter(|value| (1..=32768).contains(value))
                .context("Invalid max_tokens")
        })
        .transpose()?
        .unwrap_or(2048);
    request.insert("max_tokens".into(), json!(max_tokens));
    request.remove("max_completion_tokens");
    request.insert("stream".into(), json!(true));
    request.insert("stream_options".into(), json!({"include_usage":true}));
    let response = client
        .post(format!("http://127.0.0.1:{port}/v1/chat/completions"))
        .json(&input)
        .send()
        .await?;
    ensure!(
        response.status().is_success(),
        "Runtime rejected inference request"
    );
    ensure!(
        response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/event-stream")),
        "Runtime did not return SSE"
    );
    let mut bytes = response.bytes_stream();
    let mut decoder = super::super::sse::SseDecoder::default();
    let mut batch = Vec::new();
    let mut batch_bytes = 0usize;
    let mut total_bytes = 0usize;
    let mut chunks = 0u64;
    let mut result = Completion::default();
    let mut flush = tokio::time::interval(Duration::from_millis(30));
    flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = flush.tick() => {
                ensure!(matches!(child.as_mut().context("Runtime missing")?.child_mut().try_wait(), Ok(None)), "Runtime crashed during inference");
                ensure!(!evidence.lock().unwrap_or_else(|poison| poison.into_inner()).fault, "Runtime GPU/disk/log fault");
                if !batch.is_empty() { output.send(json!({"tokens":std::mem::take(&mut batch)})).await.context("Output receiver closed")?; batch_bytes = 0; }
            }
            chunk = bytes.next() => {
                let Some(chunk) = chunk else { break };
                let chunk = chunk?;
                total_bytes += chunk.len();
                ensure!(total_bytes <= 2_097_152, "Runtime output exceeded byte cap");
                for event in decoder.push(&chunk)? {
                    ensure!(event.get("error").is_none(), "Runtime emitted stream error");
                    if event["choices"].as_array().is_some_and(|choices| !choices.is_empty()) { chunks += 1; }
                    ensure!(chunks <= max_tokens + 2, "Runtime exceeded completion cap");
                    ensure!(event["usage"]["completion_tokens"].as_u64().is_none_or(|count| count <= max_tokens), "Runtime exceeded max_tokens");
                    result.add(&event)?;
                    timing.observe(&event, started.elapsed());
                    let length = serde_json::to_vec(&event)?.len();
                    if !batch.is_empty() && batch_bytes + length > 131072 {
                        output.send(json!({"tokens":std::mem::take(&mut batch)})).await.context("Output receiver closed")?;
                        batch_bytes = 0;
                    }
                    batch_bytes += length;
                    batch.push(event);
                    if batch.len() >= 16 {
                        output.send(json!({"tokens":std::mem::take(&mut batch)})).await.context("Output receiver closed")?;
                        batch_bytes = 0;
                    }
                }
                if decoder.done() { break; }
            }
        }
    }
    decoder.finish()?;
    if !batch.is_empty() {
        output
            .send(json!({"tokens":batch}))
            .await
            .context("Output receiver closed")?;
    }
    let mut completion = result.finish()?;
    completion["_forest_timing"] = timing.finish(started.elapsed(), &completion["usage"]);
    Ok(completion)
}

#[derive(Default)]
pub(super) struct Completion {
    id: Option<String>,
    model: Option<String>,
    content: String,
    reasoning: String,
    tool_calls: std::collections::BTreeMap<u64, Value>,
    finish_reason: Option<Value>,
    usage: Option<Value>,
}

impl Completion {
    pub(super) fn add(&mut self, event: &Value) -> Result<()> {
        if let Some(id) = event["id"].as_str() {
            self.id = Some(id.into());
        }
        if let Some(model) = event["model"].as_str() {
            self.model = Some(model.into());
        }
        if event.get("usage").is_some_and(Value::is_object) {
            self.usage = Some(event["usage"].clone());
        }
        if let Some(choices) = event["choices"].as_array() {
            ensure!(choices.len() <= 1, "Runtime returned multiple choices");
            for choice in choices {
                ensure!(
                    choice["index"].as_u64() == Some(0),
                    "Runtime returned wrong choice index"
                );
                let delta = &choice["delta"];
                if let Some(content) = delta["content"].as_str() {
                    self.content.push_str(content);
                }
                if let Some(reasoning) = delta["reasoning_content"].as_str() {
                    self.reasoning.push_str(reasoning);
                }
                if let Some(calls) = delta["tool_calls"].as_array() {
                    for call in calls {
                        let index = call["index"]
                            .as_u64()
                            .filter(|index| *index < 64)
                            .context("Invalid tool call index")?;
                        let target = self.tool_calls.entry(index).or_insert_with(|| json!({"id":"","type":"function","function":{"name":"","arguments":""}}));
                        for field in ["id", "type"] {
                            if call[field].is_string() {
                                target[field] = call[field].clone();
                            }
                        }
                        for field in ["name", "arguments"] {
                            if let Some(fragment) = call["function"][field].as_str() {
                                let existing = target["function"][field]
                                    .as_str()
                                    .unwrap_or_default()
                                    .to_owned();
                                target["function"][field] = json!(existing + fragment);
                            }
                        }
                    }
                }
                if !choice["finish_reason"].is_null() {
                    self.finish_reason = Some(choice["finish_reason"].clone());
                }
            }
        }
        ensure!(
            serde_json::to_vec(&self.value())?.len() <= 196608,
            "Completion result exceeded frame budget"
        );
        Ok(())
    }

    fn value(&self) -> Value {
        let mut message = json!({"role":"assistant","content":self.content});
        if !self.reasoning.is_empty() {
            message["reasoning_content"] = json!(self.reasoning);
        }
        if !self.tool_calls.is_empty() {
            message["tool_calls"] = json!(self.tool_calls.values().collect::<Vec<_>>());
        }
        json!({"id":self.id,"object":"chat.completion","model":self.model,"choices":[{"index":0,"message":message,"finish_reason":self.finish_reason}],"usage":self.usage})
    }

    pub(super) fn finish(self) -> Result<Value> {
        ensure!(
            self.finish_reason.is_some(),
            "Runtime completion missing finish_reason"
        );
        Ok(self.value())
    }
}
