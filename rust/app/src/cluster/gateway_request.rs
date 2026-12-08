use super::{api, gateway_stream::Format};
use crate::{db::ApiKey, routes::AppState};
use axum::{
    http::{HeaderMap, StatusCode, header},
    response::Response,
};
use serde_json::{Value, json};

pub(super) fn endpoint(path: &str) -> Option<&'static str> {
    match path.strip_prefix("/api").unwrap_or(path) {
        "/chat/completions" | "/v1/chat/completions" | "/dashboard/chat/completions" => {
            Some("/v1/chat/completions")
        }
        "/messages" | "/v1/messages" => Some("/v1/messages"),
        "/v1/responses" => Some("/v1/responses"),
        "/v1/responses/compact" => Some("/v1/responses/compact"),
        "/audio/speech" | "/v1/audio/speech" => Some("/v1/audio/speech"),
        "/embeddings" | "/v1/embeddings" => Some("/v1/embeddings"),
        "/images/generations" | "/v1/images/generations" => Some("/v1/images/generations"),
        "/videos/generations" | "/v1/videos/generations" => Some("/v1/videos/generations"),
        "/videos/edits" | "/v1/videos/edits" => Some("/v1/videos/edits"),
        "/videos/extensions" | "/v1/videos/extensions" => Some("/v1/videos/extensions"),
        path if path.starts_with("/v1beta/models/") => Some("/v1beta/models"),
        _ => None,
    }
}

pub(crate) fn identity(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, Option<ApiKey>), Response> {
    if let Some(raw) = crate::auth::extract_api_key(headers) {
        if state.db.get_api_key_by_key(&raw).ok().flatten().is_some() {
            let key = crate::routes::authenticate(headers, &state.db)?;
            let actor = key
                .owner_ref
                .as_ref()
                .filter(|owner| !owner.is_empty())
                .map(|owner| format!("owner:{owner}"))
                .unwrap_or_else(|| format!("api-key:{}", key.id));
            return Ok((actor, Some(key)));
        }
    }
    if state.db.pg_backend().is_some() {
        return super::security::authenticate(state, headers).map(|actor| (actor.id, None));
    }
    api::admin(state, headers).map(|actor| (actor, None))
}

pub(super) fn boundary(headers: &HeaderMap, mutation: bool) -> Result<(), Response> {
    if let Some(origin) = headers.get(header::ORIGIN) {
        if !super::security::allowed_origin(headers, origin.to_str().unwrap_or_default()) {
            return Err(api::failure(
                StatusCode::FORBIDDEN,
                "cross-origin cluster request forbidden",
            ));
        }
    } else if mutation && headers.contains_key(header::COOKIE) {
        return Err(api::failure(
            StatusCode::FORBIDDEN,
            "cookie mutation requires same-origin Origin",
        ));
    }
    Ok(())
}

fn matches(list: &str, value: &str) -> bool {
    list.split(',').map(str::trim).any(|pattern| {
        pattern == "*"
            || pattern == value
            || pattern
                .strip_suffix("/*")
                .is_some_and(|prefix| value.starts_with(&format!("{prefix}/")))
    })
}

pub(crate) fn policy(
    state: &AppState,
    key: &ApiKey,
    model: &str,
    endpoint: &str,
) -> Result<(), Response> {
    let alias = endpoint.strip_prefix("/v1/").unwrap_or(endpoint);
    let allowed = |list: &str, value: &str| list.trim().is_empty() || matches(list, value);
    let mut model_key = key.clone();
    model_key.force_model.clear();
    let permitted = state.db.check_model_allowed(&model_key, model).is_ok()
        && (key.force_model.trim().is_empty() || key.force_model == model)
        && allowed(&key.allowed_providers, "cluster")
        && !matches(&key.blocked_providers, "cluster")
        && (key.force_provider.trim().is_empty() || key.force_provider == "cluster")
        && (allowed(&key.allowed_endpoints, endpoint)
            || matches(&key.allowed_endpoints, alias)
            || matches(&key.allowed_endpoints, &format!("/api{endpoint}")))
        && !matches(&key.blocked_endpoints, endpoint)
        && !matches(&key.blocked_endpoints, alias)
        && !matches(&key.blocked_endpoints, &format!("/api{endpoint}"));
    if !permitted {
        return Err(api::failure(
            StatusCode::FORBIDDEN,
            "cluster model, provider or endpoint forbidden",
        ));
    }
    Ok(())
}

pub(super) fn normalize(
    endpoint: &str,
    mut raw: Value,
    runtime: &str,
) -> Result<(Value, Format, &'static str, bool), String> {
    let streaming = raw["stream"].as_bool().unwrap_or(false);
    let (mut input, format, workload) = match endpoint {
        "/v1/audio/speech" => {
            speech_request(&raw).map_err(|error| error.to_string())?;
            (raw, Format::Embedding, "audio")
        }
        "/v1/embeddings" => {
            super::embeddings::request(&raw).map_err(|error| error.to_string())?;
            (raw, Format::Embedding, "embedding")
        }
        "/v1beta/models" => {
            let req: crate::v1beta::GeminiGenerateContentRequest =
                serde_json::from_value(raw.clone()).map_err(|error| error.to_string())?;
            if req.contents.is_empty()
                || raw
                    .pointer("/generationConfig/candidateCount")
                    .is_some_and(|count| count != 1)
            {
                return Err("Gemini requires contents and one candidate".into());
            }
            let input = crate::v1beta::gemini_request_to_openai_json(
                &req,
                raw["model"].as_str().unwrap_or_default(),
                streaming,
            );
            if input["messages"].as_array().is_none_or(Vec::is_empty) {
                return Err("Gemini requires nonempty content".into());
            }
            (input, Format::Gemini, "text")
        }
        "/v1/messages" => {
            let req: crate::translator::ClaudeMessageRequest =
                serde_json::from_value(raw).map_err(|error| error.to_string())?;
            (
                serde_json::to_value(crate::translator::claude_to_openai_request(&req)).unwrap(),
                Format::Messages,
                "text",
            )
        }
        "/v1/responses" | "/v1/responses/compact" => {
            crate::responses::normalize_responses_request(&mut raw);
            let mut req = serde_json::from_value(raw).map_err(|error| error.to_string())?;
            if endpoint.ends_with("/compact") {
                crate::responses::compact_responses_request(&mut req);
            }
            let (chat, context) = crate::responses::responses_to_chat_request(&req)?;
            (
                serde_json::to_value(chat).unwrap(),
                Format::Responses(context),
                "text",
            )
        }
        "/v1/images/generations" => {
            if streaming {
                return Err("image streaming is not supported".into());
            }
            let req: crate::media::images::ImageGenerationRequest =
                serde_json::from_value(raw).map_err(|error| error.to_string())?;
            if req.prompt.trim().is_empty() {
                return Err("prompt required".into());
            }
            if req
                .response_format
                .as_deref()
                .is_some_and(|format| format != "url")
            {
                return Err("cluster images require JSON media references".into());
            }
            (serde_json::to_value(req).unwrap(), Format::Image, "image")
        }
        endpoint if endpoint.starts_with("/v1/videos/") => {
            if streaming {
                return Err("video jobs use asynchronous polling".into());
            }
            if endpoint.ends_with("generations") {
                let req: crate::media::videos::VideoGenerationRequest =
                    serde_json::from_value(raw.clone()).map_err(|error| error.to_string())?;
                if req.prompt.trim().is_empty() {
                    return Err("prompt required".into());
                }
            } else if endpoint.ends_with("edits") {
                let req: crate::media::videos::VideoEditRequest =
                    serde_json::from_value(raw.clone()).map_err(|error| error.to_string())?;
                if req.video.is_none()
                    && req.video_url.is_none()
                    && req.image.is_none()
                    && req
                        .prompt
                        .as_deref()
                        .is_none_or(|prompt| prompt.trim().is_empty())
                {
                    return Err("video edit requires prompt, video or image".into());
                }
            } else {
                let req: crate::media::videos::VideoExtensionRequest =
                    serde_json::from_value(raw.clone()).map_err(|error| error.to_string())?;
                if req.video.is_none()
                    && req.video_id.is_none()
                    && req.video_url.is_none()
                    && req
                        .prompt
                        .as_deref()
                        .is_none_or(|prompt| prompt.trim().is_empty())
                {
                    return Err("video extension requires source video or prompt".into());
                }
            }
            raw["operation"] = json!(endpoint.rsplit('/').next().unwrap());
            (raw, Format::Image, "video")
        }
        _ => {
            let req: crate::translator::ChatCompletionRequest =
                serde_json::from_value(raw).map_err(|error| error.to_string())?;
            (serde_json::to_value(req).unwrap(), Format::Chat, "text")
        }
    };
    if workload == "text" {
        let max = input
            .get("max_tokens")
            .filter(|value| !value.is_null())
            .or_else(|| {
                input
                    .get("max_completion_tokens")
                    .filter(|value| !value.is_null())
            })
            .cloned()
            .unwrap_or(json!(2048));
        if !max.as_u64().is_some_and(|max| (1..=32768).contains(&max)) {
            return Err("max_tokens must be between 1 and 32768".into());
        }
        if input["n"].as_u64().is_some_and(|count| count != 1) {
            return Err("only one completion supported".into());
        }
        input["max_tokens"] = max;
        input
            .as_object_mut()
            .unwrap()
            .remove("max_completion_tokens");
        // Native llama always emits token events internally; endpoint profiles
        // separately declare whether the caller may request upstream SSE.
        input["stream"] = json!(runtime != "openai-compatible" || streaming);
    }
    Ok((input, format, workload, streaming))
}

pub(crate) fn speech_request(
    raw: &Value,
) -> anyhow::Result<crate::media::audio::AudioSpeechRequest> {
    use anyhow::ensure;
    ensure!(
        raw.as_object()
            .is_some_and(|object| object.keys().all(|key| [
                "model",
                "input",
                "voice",
                "response_format",
                "speed"
            ]
            .contains(&key.as_str()))),
        "Unsupported speech option"
    );
    let request: crate::media::audio::AudioSpeechRequest = serde_json::from_value(raw.clone())?;
    ensure!(
        !request.input.trim().is_empty() && request.input.len() <= 16384,
        "Speech input must contain 1 to 16384 bytes"
    );
    ensure!(
        request.voice.as_ref().is_none_or(|voice| !voice.is_empty()
            && voice.len() <= 128
            && !voice.chars().any(char::is_control)),
        "Invalid speech voice"
    );
    ensure!(
        request
            .response_format
            .as_deref()
            .is_none_or(|format| ["mp3", "wav", "flac", "aac", "opus", "ogg"].contains(&format)),
        "Unsupported speech output format"
    );
    ensure!(
        request
            .speed
            .is_none_or(|speed| speed.is_finite() && (0.25..=4.0).contains(&speed)),
        "Speech speed outside allowed range"
    );
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_translators_preserve_nonstream_endpoint_capability() {
        for (endpoint, raw) in [
            (
                "/v1/chat/completions",
                json!({"model":"cluster/api@1","messages":[{"role":"user","content":"hello"}],"stream":false}),
            ),
            (
                "/v1/messages",
                json!({"model":"cluster/api@1","max_tokens":8,"messages":[{"role":"user","content":"hello"}],"stream":false}),
            ),
            (
                "/v1/responses",
                json!({"model":"cluster/api@1","input":"hello","stream":false}),
            ),
        ] {
            let (input, _, workload, streaming) =
                normalize(endpoint, raw.clone(), "openai-compatible").unwrap();
            assert!(!streaming);
            assert_eq!(workload, "text");
            assert_eq!(input["stream"], false, "{endpoint}");
            assert!(
                input["messages"]
                    .as_array()
                    .is_some_and(|messages| !messages.is_empty())
            );
            let (native, _, _, streaming) = normalize(endpoint, raw, "llama.cpp").unwrap();
            assert!(!streaming);
            assert_eq!(native["stream"], true, "{endpoint}");
        }
    }

    #[test]
    fn compact_gateway_reuses_existing_compaction_before_chat_translation() {
        let input: Vec<Value> = (0..24)
            .map(|index| json!({"role":"user","content":format!("message {index}")}))
            .collect();
        let raw = json!({"model":"cluster/exact@1","input":input});
        let (normal, _, _, _) = normalize("/v1/responses", raw.clone(), "llama.cpp").unwrap();
        let (compact, _, _, _) = normalize("/v1/responses/compact", raw, "llama.cpp").unwrap();
        assert!(
            compact["messages"].as_array().unwrap().len()
                < normal["messages"].as_array().unwrap().len()
        );
        assert!(
            compact
                .to_string()
                .contains("Compacted earlier conversation")
        );
    }
}
