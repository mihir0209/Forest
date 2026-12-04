use serde_json::{Value, json};
use std::time::{Duration, Instant};

pub(super) fn millis(duration: Duration) -> Option<u64> {
    u64::try_from(duration.as_millis())
        .ok()
        .filter(|value| *value <= 3_600_000)
}

pub(super) fn elapsed(start: Instant) -> Option<u64> {
    millis(start.elapsed())
}

#[derive(Default)]
pub(super) struct InferenceTiming {
    first: Option<Duration>,
    last: Option<Duration>,
}

impl InferenceTiming {
    pub(super) fn observe(&mut self, event: &Value, elapsed: Duration) {
        if event["choices"].as_array().is_some_and(|choices| {
            choices.iter().any(|choice| {
                ["content", "reasoning_content"].iter().any(|key| {
                    choice["delta"][key]
                        .as_str()
                        .is_some_and(|text| !text.is_empty())
                }) || choice["delta"]["tool_calls"]
                    .as_array()
                    .is_some_and(|calls| !calls.is_empty())
            })
        }) {
            self.first.get_or_insert(elapsed);
            self.last = Some(elapsed);
        }
    }

    pub(super) fn finish(&self, duration: Duration, usage: &Value) -> Value {
        let mut value = json!({});
        if let Some(duration) = millis(duration) {
            value["inference_ms"] = json!(duration);
        }
        if let Some(first) = self.first.and_then(millis) {
            value["first_token_ms"] = json!(first);
        }
        if let Some(generation) = self
            .first
            .zip(self.last)
            .and_then(|(first, last)| last.checked_sub(first))
            .and_then(millis)
        {
            value["generation_ms"] = json!(generation);
        }
        if let Some(tokens) = usage["completion_tokens"]
            .as_u64()
            .filter(|tokens| *tokens <= 1_048_576)
        {
            value["completion_tokens"] = json!(tokens);
        }
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duration_metrics_use_content_boundaries_and_actual_usage_not_chunk_count() {
        let mut timing = InferenceTiming::default();
        timing.observe(
            &json!({"choices":[{"delta":{"role":"assistant"}}]}),
            Duration::from_millis(5),
        );
        timing.observe(
            &json!({"choices":[{"delta":{"content":"one two three"}}]}),
            Duration::from_millis(40),
        );
        timing.observe(
            &json!({"choices":[{"delta":{"content":" four"}}]}),
            Duration::from_millis(70),
        );
        let measured = timing.finish(Duration::from_millis(100), &json!({"completion_tokens":9}));
        assert_eq!(
            measured,
            json!({"inference_ms":100,"first_token_ms":40,"generation_ms":30,"completion_tokens":9})
        );
        assert!(
            timing
                .finish(Duration::from_millis(100), &Value::Null)
                .get("completion_tokens")
                .is_none()
        );
        assert_eq!(
            InferenceTiming::default().finish(Duration::from_millis(50), &Value::Null),
            json!({"inference_ms":50})
        );
        assert_eq!(millis(Duration::from_secs(3601)), None);
    }
}
