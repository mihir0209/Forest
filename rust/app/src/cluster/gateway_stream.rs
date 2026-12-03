use crate::responses::{
    ResponsesConversionContext, ResponsesStreamState, translate_chat_chunk_to_responses_events,
};
use axum::response::sse::Event;
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Clone)]
pub(super) enum Format {
    Chat,
    Messages,
    Responses(ResponsesConversionContext),
    Image,
}

impl Format {
    pub(super) fn result(&self, value: Value) -> Result<Value, String> {
        match self {
            Self::Chat => Ok(value),
            Self::Image => {
                let image: crate::media::images::ImageGenerationResponse =
                    serde_json::from_value(value)
                        .map_err(|error| format!("invalid worker image result: {error}"))?;
                if image.data.is_empty()
                    || image.data.iter().any(|item| {
                        item.b64_json.is_some()
                            || item.url.as_deref().is_none_or(|url| {
                                !url.starts_with("https://") && !url.starts_with('/')
                            })
                    })
                {
                    return Err("worker image result requires media references".into());
                }
                serde_json::to_value(image).map_err(|error| error.to_string())
            }
            Self::Messages => {
                let chat = serde_json::from_value(value)
                    .map_err(|error| format!("invalid worker completion: {error}"))?;
                serde_json::to_value(crate::translator::openai_to_claude_response(&chat))
                    .map_err(|error| error.to_string())
            }
            Self::Responses(context) => serde_json::to_value(
                crate::responses::chat_json_to_responses_response(&value, context, 0)?,
            )
            .map_err(|error| error.to_string()),
        }
    }
}

pub(super) struct Adapter {
    format: Format,
    model: String,
    responses: ResponsesStreamState,
    messages: Messages,
    finish: Option<Value>,
    usage: Option<Value>,
    done: bool,
}

impl Adapter {
    pub(super) fn new(format: Format, model: &str) -> Self {
        let names = match &format {
            Format::Responses(context) => context.custom_tool_names.clone(),
            _ => Default::default(),
        };
        Self {
            format,
            model: model.into(),
            responses: ResponsesStreamState::new(model, names),
            messages: Default::default(),
            finish: None,
            usage: None,
            done: false,
        }
    }

    fn chunk(&mut self, mut chunk: Value) -> Vec<Event> {
        if self.done {
            return Vec::new();
        }
        if !chunk.is_object() || !chunk["choices"].is_array() {
            return self.failure("invalid_worker_chunk");
        }
        chunk["model"] = json!(self.model);
        match &self.format {
            Format::Chat => vec![Event::default().data(chunk.to_string())],
            Format::Responses(_) => {
                translate_chat_chunk_to_responses_events(Some(&chunk), &mut self.responses)
                    .into_iter()
                    .map(|event| {
                        Event::default()
                            .event(event.event)
                            .data(event.data.to_string())
                    })
                    .collect()
            }
            Format::Messages => self.messages.chunk(&chunk),
            Format::Image => Vec::new(),
        }
    }

    pub(super) fn durable(&mut self, kind: &str, payload: &Value) -> Vec<Event> {
        if kind == "reset" {
            let mut output = self.failure("attempt_interrupted");
            output.push(event(
                "reset",
                json!({"type":"reset","reason":"attempt_interrupted","discard_partial":true}),
            ));
            let names = match &self.format {
                Format::Responses(context) => context.custom_tool_names.clone(),
                _ => Default::default(),
            };
            self.responses = ResponsesStreamState::new(&self.model, names);
            self.messages = Default::default();
            self.finish = None;
            self.usage = None;
            self.done = false;
            return output;
        }
        if self.done {
            return Vec::new();
        }
        if kind == "error" || payload["status"] == "FAILED" || payload["status"] == "CANCELLED" {
            return self.failure(if payload["status"] == "CANCELLED" {
                "job_cancelled"
            } else {
                "job_failed"
            });
        }
        let mut output = Vec::new();
        if kind == "token" {
            if let Some(tokens) = payload["tokens"].as_array() {
                for token in tokens {
                    let mut chunk = token.clone();
                    if let Some(usage) = chunk.get("usage").filter(|usage| usage.is_object()) {
                        self.usage = Some(usage.clone());
                    }
                    if chunk
                        .pointer("/choices/0/finish_reason")
                        .is_some_and(|reason| !reason.is_null())
                    {
                        let mut finish = chunk.clone();
                        finish["choices"][0]["delta"] = json!({});
                        self.finish = Some(finish);
                        chunk["choices"][0]["finish_reason"] = Value::Null;
                    }
                    output.extend(self.chunk(chunk));
                }
            }
        } else if kind == "complete" {
            let result = &payload["result"];
            let usage = result
                .get("usage")
                .filter(|usage| usage.is_object())
                .cloned()
                .or_else(|| self.usage.clone());
            let mut finish = self.finish.take().unwrap_or_else(|| json!({"id":result["id"],"object":"chat.completion.chunk","created":result["created"],"choices":[{"index":0,"delta":{},"finish_reason":result.pointer("/choices/0/finish_reason").cloned().unwrap_or(json!("stop"))}]}));
            if let Some(usage) = usage {
                finish["usage"] = usage;
            }
            output.extend(self.chunk(finish));
            match self.format {
                Format::Chat => output.push(Event::default().data("[DONE]")),
                Format::Responses(_) => output.extend(
                    translate_chat_chunk_to_responses_events(None, &mut self.responses)
                        .into_iter()
                        .map(|event| {
                            Event::default()
                                .event(event.event)
                                .data(event.data.to_string())
                        }),
                ),
                _ => (),
            }
            self.done = true;
        }
        output
    }

    pub(super) fn failure(&mut self, code: &str) -> Vec<Event> {
        if self.done {
            return Vec::new();
        }
        self.done = true;
        let error = json!({"code":code,"message":code,"type":"cluster_error"});
        match self.format {
            Format::Responses(_) => vec![event(
                "response.failed",
                json!({"type":"response.failed","response":{"id":self.responses.response_id,"object":"response","status":"failed","error":error}}),
            )],
            Format::Messages => vec![event("error", json!({"type":"error","error":error}))],
            _ => vec![event("error", json!({"error":error}))],
        }
    }
}

fn event(name: &str, value: Value) -> Event {
    Event::default().event(name).data(value.to_string())
}

#[derive(Default)]
struct Messages {
    started: bool,
    text: Option<usize>,
    tools: BTreeMap<u64, usize>,
    next: usize,
}

impl Messages {
    fn chunk(&mut self, chunk: &Value) -> Vec<Event> {
        let mut output = Vec::new();
        if !self.started {
            self.started = true;
            output.push(event("message_start", json!({"type":"message_start","message":{"id":format!("msg_{}",chunk["id"].as_str().unwrap_or("forest")),"type":"message","role":"assistant","model":chunk["model"],"content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":chunk.pointer("/usage/prompt_tokens").and_then(Value::as_u64).unwrap_or(0),"output_tokens":0}}})));
        }
        let choice = &chunk["choices"][0];
        let delta = &choice["delta"];
        if let Some(text) = delta["content"].as_str().filter(|text| !text.is_empty()) {
            let index = match self.text {
                Some(index) => index,
                None => {
                    let index = self.next;
                    self.next += 1;
                    self.text = Some(index);
                    output.push(event("content_block_start", json!({"type":"content_block_start","index":index,"content_block":{"type":"text","text":""}})));
                    index
                }
            };
            output.push(event("content_block_delta", json!({"type":"content_block_delta","index":index,"delta":{"type":"text_delta","text":text}})));
        }
        if let Some(tools) = delta["tool_calls"].as_array() {
            for tool in tools {
                let tool_index = tool["index"].as_u64().unwrap_or(0);
                let index = match self.tools.get(&tool_index) {
                    Some(index) => *index,
                    None => {
                        let index = self.next;
                        self.next += 1;
                        self.tools.insert(tool_index, index);
                        output.push(event("content_block_start", json!({"type":"content_block_start","index":index,"content_block":{"type":"tool_use","id":tool["id"],"name":tool["function"]["name"],"input":{}}})));
                        index
                    }
                };
                if let Some(arguments) = tool["function"]["arguments"]
                    .as_str()
                    .filter(|arguments| !arguments.is_empty())
                {
                    output.push(event("content_block_delta", json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":arguments}})));
                }
            }
        }
        if let Some(reason) = choice["finish_reason"].as_str() {
            for index in 0..self.next {
                output.push(event(
                    "content_block_stop",
                    json!({"type":"content_block_stop","index":index}),
                ));
            }
            let stop = match reason {
                "tool_calls" => "tool_use",
                "length" => "max_tokens",
                "stop" => "end_turn",
                other => other,
            };
            output.push(event("message_delta", json!({"type":"message_delta","delta":{"stop_reason":stop,"stop_sequence":null},"usage":{"input_tokens":chunk.pointer("/usage/prompt_tokens").and_then(Value::as_u64).unwrap_or(0),"output_tokens":chunk.pointer("/usage/completion_tokens").and_then(Value::as_u64).unwrap_or(0)}})));
            output.push(event("message_stop", json!({"type":"message_stop"})));
        }
        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::{IntoResponse, Sse};
    use std::convert::Infallible;

    #[test]
    fn malformed_worker_chunk_emits_failure_instead_of_panicking_or_completing() {
        let mut adapter = Adapter::new(Format::Chat, "cluster/exact@1");
        assert_eq!(
            adapter
                .durable("token", &json!({"tokens":["malformed"]}))
                .len(),
            1
        );
        assert!(
            adapter
                .durable("complete", &json!({"result":{}}))
                .is_empty()
        );
    }

    #[tokio::test]
    async fn final_delta_is_delivered_once_and_finish_waits_for_durable_completion() {
        let mut adapter = Adapter::new(Format::Chat, "cluster/exact@1");
        let events=adapter.durable("token",&json!({"tokens":[{"id":"completion","choices":[{"index":0,"delta":{"content":"tail"},"finish_reason":"stop"}]}]}));
        let early = Sse::new(futures_util::stream::iter(
            events.into_iter().map(Ok::<_, Infallible>),
        ))
        .into_response();
        let early = String::from_utf8(
            axum::body::to_bytes(early.into_body(), 65536)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(early.contains("tail"));
        assert!(!early.contains("[DONE]"));
        assert!(!early.contains("\"finish_reason\":\"stop\""));
        let events = adapter.durable(
            "complete",
            &json!({"result":{"id":"completion","usage":{"total_tokens":3}}}),
        );
        let done = Sse::new(futures_util::stream::iter(
            events.into_iter().map(Ok::<_, Infallible>),
        ))
        .into_response();
        let done = String::from_utf8(
            axum::body::to_bytes(done.into_body(), 65536)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(
            !done.contains("tail"),
            "final content must not replay with finish: {done}"
        );
        assert!(done.contains("\"finish_reason\":\"stop\""));
        assert!(done.contains("[DONE]"));
        assert!(done.contains("\"total_tokens\":3"));
    }
}
