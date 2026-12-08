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
    Gemini,
    Embedding,
}

impl Format {
    pub(super) fn result(&self, value: Value) -> Result<Value, String> {
        match self {
            Self::Chat | Self::Embedding => Ok(value),
            Self::Gemini => {
                if !value["choices"].as_array().is_some_and(|choices| {
                    choices.len() == 1
                        && choices[0]["message"].is_object()
                        && choices[0]["finish_reason"].is_string()
                }) {
                    return Err("invalid worker Gemini completion".into());
                }
                if let Some(tools) = value["choices"][0]["message"].get("tool_calls") {
                    let tools = tools.as_array().ok_or("invalid worker Gemini tool calls")?;
                    for tool in tools {
                        let arguments = tool["function"]["arguments"]
                            .as_str()
                            .ok_or("invalid worker Gemini tool arguments")?;
                        let arguments: Value = serde_json::from_str(arguments)
                            .map_err(|_| "invalid worker Gemini tool arguments")?;
                        if !arguments.is_object() {
                            return Err("invalid worker Gemini tool arguments".into());
                        }
                    }
                }
                serde_json::to_value(crate::v1beta::openai_json_to_gemini(
                    &value,
                    value["model"].as_str().unwrap_or_default(),
                ))
                .map_err(|error| error.to_string())
            }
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
    gemini_tools: BTreeMap<u64, Value>,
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
            gemini_tools: Default::default(),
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
            Format::Gemini => self.gemini_chunk(&chunk),
            Format::Image | Format::Embedding => Vec::new(),
        }
    }

    fn gemini_chunk(&mut self, chunk: &Value) -> Vec<Event> {
        let choice = &chunk["choices"][0];
        let mut message = choice["delta"].clone();
        if !message.is_object() {
            message = json!({});
        }
        if let Some(tools) = message.get("tool_calls").and_then(Value::as_array) {
            for tool in tools {
                let Some(index) = tool["index"].as_u64().filter(|index| *index < 64) else {
                    return self.failure("invalid_tool_index");
                };
                let target = self
                    .gemini_tools
                    .entry(index)
                    .or_insert_with(|| json!({"function":{"name":"","arguments":""}}));
                for field in ["name", "arguments"] {
                    if let Some(fragment) = tool["function"][field].as_str() {
                        target["function"][field] = json!(
                            target["function"][field]
                                .as_str()
                                .unwrap_or_default()
                                .to_owned()
                                + fragment
                        );
                    }
                }
            }
        }
        message.as_object_mut().unwrap().remove("tool_calls");
        if self
            .gemini_tools
            .values()
            .map(|value| value.to_string().len())
            .sum::<usize>()
            > 196_608
        {
            return self.failure("tool_result_too_large");
        }
        let finished = choice["finish_reason"].is_string();
        if finished && !self.gemini_tools.is_empty() {
            if self.gemini_tools.values().any(|tool| {
                serde_json::from_str::<Value>(
                    tool["function"]["arguments"].as_str().unwrap_or_default(),
                )
                .is_err()
            }) {
                return self.failure("invalid_tool_arguments");
            }
            message["tool_calls"] = json!(self.gemini_tools.values().collect::<Vec<_>>());
        }
        if !finished
            && message["content"].as_str().is_none_or(str::is_empty)
            && message["reasoning_content"]
                .as_str()
                .is_none_or(str::is_empty)
        {
            return Vec::new();
        }
        let completion = json!({"model":self.model,"choices":[{"message":message,"finish_reason":choice["finish_reason"]}],"usage":chunk["usage"]});
        let mut value = serde_json::to_value(crate::v1beta::openai_json_to_gemini(
            &completion,
            &self.model,
        ))
        .unwrap();
        if !finished {
            value["candidates"][0]
                .as_object_mut()
                .unwrap()
                .remove("finishReason");
        }
        if !chunk["usage"].is_object() {
            value.as_object_mut().unwrap().remove("usageMetadata");
        }
        vec![Event::default().data(value.to_string())]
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
            self.gemini_tools.clear();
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
            if matches!(self.format, Format::Gemini) && self.format.result(result.clone()).is_err()
            {
                return self.failure("invalid_worker_completion");
            }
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
            Format::Gemini => vec![event(
                "error",
                json!({"error":{"code":502,"status":"UNAVAILABLE","message":code}}),
            )],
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
    fn gemini_nonstream_tool_arguments_reject_malformed_or_nonobject_values() {
        for arguments in [
            json!("{"),
            json!("[]"),
            json!("null"),
            json!("42"),
            json!("\"text\""),
            json!({}),
            Value::Null,
        ] {
            let completion = json!({"choices":[{"message":{"tool_calls":[{"function":{"name":"grow","arguments":arguments}}]},"finish_reason":"tool_calls"}]});
            assert!(Format::Gemini.result(completion).is_err(), "{arguments}");
        }
        let completion = json!({"choices":[{"message":{"tool_calls":[{"function":{"name":"grow","arguments":"{}"}}]},"finish_reason":"tool_calls"}]});
        assert_eq!(
            Format::Gemini.result(completion).unwrap()["candidates"][0]["content"]["parts"][0]["functionCall"],
            json!({"name":"grow","args":{}})
        );
    }

    #[tokio::test]
    async fn gemini_failure_and_reset_never_emit_successful_finish_or_partial_tools() {
        let mut adapter = Adapter::new(Format::Gemini, "cluster/exact@1");
        assert!(adapter.durable("token",&json!({"tokens":[{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"grow","arguments":"{"}}]},"finish_reason":null}]}]})).is_empty());
        let events = adapter.durable("error", &json!({"status":"FAILED"}));
        let response = Sse::new(futures_util::stream::iter(
            events.into_iter().map(Ok::<_, Infallible>),
        ))
        .into_response();
        let text = String::from_utf8(
            axum::body::to_bytes(response.into_body(), 65536)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(
            text.contains("job_failed") && text.contains("UNAVAILABLE"),
            "{text}"
        );
        assert!(!text.contains("finishReason") && !text.contains("grow"));
        assert!(
            adapter
                .durable("complete", &json!({"result":{}}))
                .is_empty()
        );
        assert!(!adapter.durable("reset", &json!({})).is_empty());
        assert!(adapter.gemini_tools.is_empty());
    }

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
