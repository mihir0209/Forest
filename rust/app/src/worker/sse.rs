use anyhow::{Result, ensure};
use serde_json::Value;

#[derive(Default)]
pub struct SseDecoder {
    buffer: Vec<u8>,
    data: Vec<String>,
    data_bytes: usize,
    done: bool,
}

impl SseDecoder {
    pub fn done(&self) -> bool {
        self.done
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Value>> {
        ensure!(
            !self.done || bytes.iter().all(u8::is_ascii_whitespace),
            "Data after SSE completion"
        );
        let mut events = Vec::new();
        for byte in bytes {
            if *byte == b'\n' {
                let line = std::mem::take(&mut self.buffer);
                let text = std::str::from_utf8(&line)?.trim_end_matches('\r');
                if text.is_empty() {
                    if !self.data.is_empty() {
                        let data = self.data.join("\n");
                        self.data.clear();
                        self.data_bytes = 0;
                        if data == "[DONE]" {
                            self.done = true;
                        } else {
                            ensure!(!self.done, "Data after SSE completion");
                            events.push(serde_json::from_str(&data)?);
                        }
                    }
                } else if let Some(data) = text.strip_prefix("data:") {
                    let data = data.strip_prefix(' ').unwrap_or(data);
                    self.data_bytes += data.len() + 1;
                    ensure!(
                        self.data_bytes <= crate::cluster::protocol::MAX_FRAME_BYTES / 2,
                        "SSE event exceeds bound"
                    );
                    self.data.push(data.to_owned());
                }
            } else {
                self.buffer.push(*byte);
                ensure!(
                    self.buffer.len() <= crate::cluster::protocol::MAX_FRAME_BYTES / 2,
                    "SSE line exceeds bound"
                );
            }
        }
        Ok(events)
    }

    pub fn finish(&self) -> Result<()> {
        ensure!(
            self.done && self.data.is_empty() && self.buffer.iter().all(u8::is_ascii_whitespace),
            "Truncated SSE stream"
        );
        Ok(())
    }
}
