use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

pub(crate) const RESULT_LIMIT: usize = 196_608;

pub(crate) fn request(input: &Value) -> Result<usize> {
    let object = input
        .as_object()
        .context("Embedding request must be an object")?;
    ensure!(
        object.keys().all(
            |key| ["model", "input", "encoding_format", "dimensions", "user"]
                .contains(&key.as_str())
        ),
        "Unsupported embedding option"
    );
    ensure!(
        input.to_string().len() <= 65_536,
        "Embedding input exceeded byte cap"
    );
    ensure!(
        input
            .get("encoding_format")
            .is_none_or(|value| value == "float"),
        "Only float embeddings are supported"
    );
    ensure!(
        input.get("dimensions").is_none_or(|value| value
            .as_u64()
            .is_some_and(|size| (1..=4096).contains(&size))),
        "Invalid embedding dimensions"
    );
    ensure!(
        input
            .get("user")
            .is_none_or(|value| value.as_str().is_some_and(|user| user.len() <= 128)),
        "Invalid embedding user"
    );
    let valid_text = |value: &Value| {
        value
            .as_str()
            .is_some_and(|text| !text.trim().is_empty() && text.len() <= 32_768)
    };
    let valid_tokens = |value: &Value| {
        value.as_array().is_some_and(|tokens| {
            !tokens.is_empty()
                && tokens.len() <= 8192
                && tokens
                    .iter()
                    .all(|token| token.as_u64().is_some_and(|token| token <= i32::MAX as u64))
        })
    };
    let value = &input["input"];
    let count = if valid_text(value) || valid_tokens(value) {
        1
    } else {
        let values = value.as_array().context("Invalid embedding input")?;
        ensure!(
            !values.is_empty()
                && values.len() <= 32
                && (values.iter().all(valid_text) || values.iter().all(valid_tokens)),
            "Invalid embedding batch"
        );
        values.len()
    };
    ensure!(
        input["dimensions"]
            .as_u64()
            .is_none_or(|size| size * count as u64 <= 8192),
        "Embedding batch dimensions exceeded cap"
    );
    Ok(count)
}

pub(crate) fn result(value: &Value, input: &Value, model: &str) -> Result<Value> {
    let count = request(input)?;
    ensure!(
        value.to_string().len() <= RESULT_LIMIT
            && value["object"] == "list"
            && value["model"] == model,
        "Invalid embedding result identity or size"
    );
    let data = value["data"].as_array().context("Embedding data missing")?;
    ensure!(data.len() == count, "Embedding result count mismatch");
    let mut dimensions = None;
    let mut total = 0;
    let mut clean = Vec::new();
    for (index, item) in data.iter().enumerate() {
        ensure!(
            item["object"] == "embedding" && item["index"].as_u64() == Some(index as u64),
            "Invalid embedding index"
        );
        let vector = item["embedding"]
            .as_array()
            .context("Embedding vector missing")?;
        ensure!(
            !vector.is_empty()
                && vector.len() <= 4096
                && vector
                    .iter()
                    .all(|number| number.as_f64().is_some_and(f64::is_finite)),
            "Invalid embedding vector"
        );
        ensure!(
            dimensions.is_none_or(|size| vector.len() == size)
                && input["dimensions"]
                    .as_u64()
                    .is_none_or(|size| size == vector.len() as u64),
            "Embedding dimension mismatch"
        );
        dimensions = Some(vector.len());
        total += vector.len();
        ensure!(total <= 8192, "Embedding result dimensions exceeded cap");
        clean.push(json!({"object":"embedding","index":index,"embedding":vector}));
    }
    let prompt = value["usage"]["prompt_tokens"]
        .as_u64()
        .filter(|tokens| *tokens <= 1_000_000_000)
        .context("Invalid embedding usage")?;
    let total = value["usage"]["total_tokens"]
        .as_u64()
        .filter(|tokens| *tokens == prompt)
        .context("Invalid embedding total usage")?;
    Ok(
        json!({"object":"list","model":model,"data":clean,"usage":{"prompt_tokens":prompt,"total_tokens":total}}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedding_inputs_accept_text_or_token_sequences_with_bounded_dimensions() {
        for (input, count) in [
            (json!("tree"), 1),
            (json!(["tree", "forest"]), 2),
            (json!([1, 2]), 1),
            (json!([[1, 2], [3]]), 2),
        ] {
            assert_eq!(request(&json!({"input":input})).unwrap(), count);
        }
        for input in [
            json!([]),
            json!([[]]),
            json!([1, -1]),
            json!([1, 1.5]),
            json!(["tree", 1]),
            json!(null),
            json!("  "),
            json!(vec![1; 8193]),
            json!(vec!["tree"; 33]),
        ] {
            assert!(request(&json!({"input":input})).is_err());
        }
        assert!(request(&json!({"input":["tree","forest","pine"],"dimensions":4096})).is_err());
        assert!(request(&json!({"input":"tree","dimensions":3,"encoding_format":"float"})).is_ok());
    }
}
