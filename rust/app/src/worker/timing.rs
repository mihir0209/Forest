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
        if crate::cluster::protocol::has_output(event) {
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
    fn empty_tool_fragments_do_not_start_or_extend_output_timing() {
        let empty = |call: Value| json!({"choices":[{"index":0,"delta":{"tool_calls":[call]}}]});
        let index_only = empty(json!({"index":0}));
        let empty_arguments = empty(json!({"index":0,"function":{"arguments":""}}));
        let empty_identity = empty(
            json!({"index":0,"id":"","type":"function","function":{"name":"","arguments":""}}),
        );
        let mut timing = InferenceTiming::default();
        for event in [&index_only, &empty_arguments, &empty_identity] {
            timing.observe(event, Duration::from_millis(10));
        }
        assert_eq!(
            timing.finish(Duration::from_millis(20), &Value::Null),
            json!({"inference_ms":20})
        );
        timing.observe(
            &empty(json!({"index":0,"function":{"arguments":"{"}})),
            Duration::from_millis(40),
        );
        for event in [&index_only, &empty_arguments, &empty_identity] {
            timing.observe(event, Duration::from_millis(60));
        }
        assert_eq!(
            timing.finish(Duration::from_millis(65), &Value::Null),
            json!({"inference_ms":65,"first_token_ms":40,"generation_ms":0})
        );
        timing.observe(
            &empty(json!({"index":0,"function":{"arguments":"}"}})),
            Duration::from_millis(70),
        );
        for event in [&index_only, &empty_arguments, &empty_identity] {
            timing.observe(event, Duration::from_millis(90));
        }
        assert_eq!(
            timing.finish(Duration::from_millis(100), &Value::Null),
            json!({"inference_ms":100,"first_token_ms":40,"generation_ms":30})
        );
        for call in [
            json!({"index":0,"id":"call-1"}),
            json!({"index":0,"function":{"name":"grow"}}),
        ] {
            let mut timing = InferenceTiming::default();
            timing.observe(&empty(call), Duration::from_millis(40));
            assert_eq!(
                timing.finish(Duration::from_millis(50), &Value::Null)["first_token_ms"],
                40
            );
        }
    }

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
