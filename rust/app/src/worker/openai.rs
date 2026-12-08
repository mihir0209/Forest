use super::super::endpoint_config::EndpointProfile;
use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::mpsc;

#[cfg(test)]
#[path = "openai_tls_tests.rs"]
mod tls_tests;

#[path = "openai_multimodal.rs"]
mod multimodal;

fn client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(10))
}

#[derive(Clone)]
pub(super) struct EndpointRuntime {
    pub profile: EndpointProfile,
    client: reqwest::Client,
}

impl EndpointRuntime {
    pub fn new(root: &std::path::Path, profile: EndpointProfile) -> Result<Self> {
        profile.validate()?;
        let credential = super::super::secrets::load_token(&root.join(&profile.credential_file))
            .map_err(|_| anyhow::anyhow!("Endpoint credential unavailable or not private"))?;
        ensure!(
            !credential.is_empty()
                && credential.len() <= 8192
                && !credential.iter().any(u8::is_ascii_control),
            "Invalid endpoint credential"
        );
        let text = std::str::from_utf8(&credential)
            .map_err(|_| anyhow::anyhow!("Invalid endpoint credential"))?;
        let authorization = zeroize::Zeroizing::new(format!("Bearer {text}"));
        let mut authorization = reqwest::header::HeaderValue::from_str(&authorization)
            .map_err(|_| anyhow::anyhow!("Invalid endpoint credential"))?;
        authorization.set_sensitive(true);
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(reqwest::header::AUTHORIZATION, authorization);
        let client = client_builder().default_headers(headers).build()?;
        Ok(Self { profile, client })
    }

    fn url(&self, path: &str) -> String {
        format!("{}/{path}", self.profile.base_url.trim_end_matches('/'))
    }

    pub async fn probe(&self) -> Result<()> {
        self.profile.validate()?;
        let response = self
            .client
            .get(self.url("models"))
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Endpoint model probe transport failed"))?;
        ensure!(
            response.status().is_success() && json_content(&response),
            "Endpoint model probe failed"
        );
        let value = super::bounded_json(response, 4_194_304)
            .await
            .map_err(|_| anyhow::anyhow!("Endpoint model list invalid or oversized"))?;
        let models = value["data"]
            .as_array()
            .filter(|models| models.len() <= 32_768)
            .context("Endpoint model list malformed")?;
        ensure!(
            models
                .iter()
                .all(|model| model["id"].as_str().is_some_and(|id| !id.is_empty()
                    && id.len() <= 256
                    && !id
                        .chars()
                        .any(|character| character.is_control() || character.is_whitespace()))),
            "Endpoint model list malformed"
        );
        ensure!(
            self.profile.model_discovery
                == crate::worker::endpoint_config::ModelDiscovery::Declared
                || models
                    .iter()
                    .any(|model| model["id"].as_str() == Some(&self.profile.upstream_model)),
            "Endpoint does not list the exact requested model"
        );
        Ok(())
    }

    pub async fn execute(&self, mut input: Value, output: &mpsc::Sender<Value>) -> Result<Value> {
        ensure!(
            self.profile.supports("text"),
            "Endpoint chat capability unavailable"
        );
        let request = input
            .as_object_mut()
            .context("Endpoint requires a chat request object")?;
        ensure!(
            serde_json::to_vec(request)?.len() <= 196608,
            "Endpoint request too large"
        );
        ensure!(
            request
                .get("messages")
                .and_then(Value::as_array)
                .is_some_and(|messages| !messages.is_empty()),
            "Endpoint chat requires messages"
        );
        let allowed = [
            "model",
            "messages",
            "max_tokens",
            "max_completion_tokens",
            "stream",
            "stream_options",
            "temperature",
            "top_p",
            "stop",
            "tools",
            "tool_choice",
            "parallel_tool_calls",
            "response_format",
            "seed",
            "frequency_penalty",
            "presence_penalty",
            "logit_bias",
            "logprobs",
            "top_logprobs",
            "user",
            "n",
            "reasoning_effort",
            "metadata",
        ];
        ensure!(
            request.keys().all(|key| allowed.contains(&key.as_str())),
            "Unsupported endpoint chat option; destination, credentials and headers are locally controlled"
        );
        ensure!(
            request.get("n").is_none_or(|value| value == 1),
            "Endpoint supports one completion"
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
        let streaming = request
            .get("stream")
            .map(|value| value.as_bool().context("Invalid stream flag"))
            .transpose()?
            .unwrap_or(false);
        ensure!(
            !streaming
                || self
                    .profile
                    .capabilities
                    .iter()
                    .any(|value| value == "chat-stream"),
            "Endpoint streaming capability unavailable"
        );
        request.insert("model".into(), json!(self.profile.upstream_model));
        request.insert("stream".into(), json!(streaming));
        request.insert("max_tokens".into(), json!(max_tokens));
        request.remove("max_completion_tokens");
        if streaming {
            request.insert("stream_options".into(), json!({"include_usage":true}));
        } else {
            request.remove("stream_options");
        }
        let started = std::time::Instant::now();
        let response = self
            .client
            .post(self.url("chat/completions"))
            .json(&input)
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Endpoint inference transport failed"))?;
        if !response.status().is_success() {
            return Err(rejected(response).await);
        }
        let cluster_model = format!("cluster/{}@{}", self.profile.model_id, self.profile.version);
        if !streaming {
            ensure!(
                json_content(&response),
                "Endpoint did not return completion JSON"
            );
            let mut value = super::bounded_json(response, 196608)
                .await
                .map_err(|_| anyhow::anyhow!("Endpoint completion invalid or oversized"))?;
            self.identity(&value)?;
            ensure!(
                value["object"] == "chat.completion"
                    && value["choices"]
                        .as_array()
                        .is_some_and(|choices| choices.len() == 1)
                    && value["choices"][0]["index"] == 0
                    && value["choices"][0]["message"]["role"] == "assistant"
                    && value["choices"][0]["finish_reason"]
                        .as_str()
                        .is_some_and(|reason| !reason.is_empty()),
                "Endpoint completion malformed"
            );
            ensure!(
                value["usage"]["completion_tokens"]
                    .as_u64()
                    .is_none_or(|tokens| tokens <= max_tokens),
                "Endpoint exceeded max_tokens"
            );
            value["model"] = json!(cluster_model);
            value["_forest_timing"] =
                json!({"inference_ms": super::super::timing::elapsed(started)});
            return Ok(value);
        }
        ensure!(
            response
                .headers()
                .get("content-type")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.split(';').next() == Some("text/event-stream")),
            "Endpoint did not return SSE"
        );
        let mut bytes = response.bytes_stream();
        let mut decoder = super::super::sse::SseDecoder::default();
        let mut completion = super::inference::Completion::default();
        let mut timing = super::super::timing::InferenceTiming::default();
        let mut total = 0usize;
        let mut chunks = 0u64;
        let mut identity_seen = false;
        let mut batch = Vec::new();
        let mut batch_bytes = 0usize;
        let mut flush = tokio::time::interval(Duration::from_millis(30));
        flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = flush.tick() => {
                    if !batch.is_empty() { output.send(json!({"tokens":std::mem::take(&mut batch)})).await.context("Output receiver closed")?; batch_bytes = 0; }
                }
                chunk = bytes.next() => {
                    let Some(chunk) = chunk else { break };
                    let chunk = chunk.map_err(|_| anyhow::anyhow!("Endpoint stream transport failed"))?;
                    total += chunk.len();
                    ensure!(total <= 2_097_152, "Endpoint stream output exceeded byte cap");
                    for mut event in decoder.push(&chunk).map_err(|_| anyhow::anyhow!("Endpoint SSE invalid or oversized"))? {
                        ensure!(event.is_object(), "Endpoint SSE event must be an object");
                        ensure!(event.get("error").is_none(), "Endpoint emitted stream error");
                        if event.get("model").is_some() { self.identity(&event)?; identity_seen = true; }
                        ensure!(identity_seen, "Endpoint stream identity missing");
                        if event["choices"].as_array().is_some_and(|choices| !choices.is_empty()) { chunks += 1; }
                        ensure!(chunks <= max_tokens + 2 && event["usage"]["completion_tokens"].as_u64().is_none_or(|tokens| tokens <= max_tokens), "Endpoint exceeded completion cap");
                        event["model"] = json!(cluster_model);
                        completion.add(&event)?;
                        timing.observe(&event, started.elapsed());
                        let length = serde_json::to_vec(&event)?.len();
                        if !batch.is_empty() && batch_bytes + length > 131072 { output.send(json!({"tokens":std::mem::take(&mut batch)})).await.context("Output receiver closed")?; batch_bytes = 0; }
                        batch_bytes += length;
                        batch.push(event);
                        if batch.len() >= 16 { output.send(json!({"tokens":std::mem::take(&mut batch)})).await.context("Output receiver closed")?; batch_bytes = 0; }
                    }
                    if decoder.done() { break; }
                }
            }
        }
        decoder.finish()?;
        ensure!(identity_seen, "Endpoint stream identity missing");
        let mut result = completion.finish()?;
        if !batch.is_empty() {
            output
                .send(json!({"tokens":batch}))
                .await
                .context("Output receiver closed")?;
        }
        result["_forest_timing"] = timing.finish(started.elapsed(), &result["usage"]);
        Ok(result)
    }

    fn identity(&self, value: &Value) -> Result<()> {
        ensure!(
            value["model"].as_str().is_some_and(|model| self
                .profile
                .expected_models()
                .iter()
                .any(|expected| expected == model)),
            "Endpoint returned an unapproved response model identity"
        );
        Ok(())
    }
}

fn json_content(response: &reqwest::Response) -> bool {
    response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|mime| mime.trim() == "application/json")
        })
}

async fn rejected(response: reqwest::Response) -> anyhow::Error {
    let status = response.status().as_u16();
    let body = super::bounded_json(response, 65536).await.ok();
    let code = body
        .as_ref()
        .and_then(|body| body["error"]["code"].as_str())
        .filter(|code| {
            [
                "model_not_found",
                "invalid_api_key",
                "insufficient_quota",
                "rate_limit_exceeded",
            ]
            .contains(code)
        })
        .unwrap_or("upstream_rejected");
    anyhow::anyhow!("Endpoint rejected inference (HTTP {status}, {code})")
}
