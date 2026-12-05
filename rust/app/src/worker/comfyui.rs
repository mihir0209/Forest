use super::{
    config::{ApprovedWorkflow, ComfyUiConfig, WorkerConfig},
    process::SupervisedChild,
    runtime::{bounded_json, verify_file},
};
use crate::media::validation::valid_magic;
use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    io::Write,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};
use tokio_util::sync::CancellationToken;

#[path = "comfyui_inventory.rs"]
mod inventory;
#[path = "media_upload.rs"]
mod upload;
pub use inventory::verified_workflows;
use inventory::verify_runtime_tree;
pub use upload::upload_artifacts;

const MAX_OUTPUT_BYTES: u64 = 2 * 1024 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct Artifact {
    pub path: PathBuf,
    pub format: String,
    pub bytes: u64,
    pub sha256: String,
    pub index: u32,
}

#[derive(Clone)]
pub(super) struct ExecutionScope {
    cancel: CancellationToken,
    lease: Option<watch::Receiver<Instant>>,
    deadline: Instant,
}

impl ExecutionScope {
    pub(super) fn new(
        cancel: CancellationToken,
        lease: watch::Receiver<Instant>,
        deadline: Instant,
    ) -> Self {
        Self {
            cancel,
            lease: Some(lease),
            deadline,
        }
    }

    pub(super) fn unleased(cancel: CancellationToken) -> Self {
        Self {
            cancel,
            lease: None,
            deadline: Instant::now() + Duration::from_secs(300),
        }
    }

    pub(super) fn check(&self) -> Result<()> {
        ensure!(!self.cancel.is_cancelled(), "ComfyUI execution cancelled");
        ensure!(Instant::now() < self.deadline, "ComfyUI deadline expired");
        if let Some(lease) = &self.lease {
            ensure!(
                lease.has_changed().is_ok() && Instant::now() < *lease.borrow(),
                "ComfyUI lease expired"
            );
        }
        Ok(())
    }

    async fn stopped(&self) {
        if let Some(mut lease) = self.lease.clone() {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => (),
                _ = super::runtime::lease_expired(&mut lease, self.deadline) => (),
            }
        } else {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => (),
                _ = tokio::time::sleep_until(self.deadline) => (),
            }
        }
    }
}

pub struct ComfyRuntime {
    root: PathBuf,
    config: ComfyUiConfig,
    port: u16,
    child: Option<SupervisedChild>,
    client: reqwest::Client,
    evidence: std::sync::Arc<std::sync::Mutex<super::runtime::OffloadEvidence>>,
    log_tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl ComfyRuntime {
    pub fn new(worker: &WorkerConfig, config: ComfyUiConfig) -> Result<Self> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(60))
            .build()?;
        Ok(Self {
            root: worker.root.clone(),
            config,
            port: worker.runtime_templates.comfyui_port,
            child: None,
            client,
            evidence: Default::default(),
            log_tasks: Vec::new(),
        })
    }

    pub fn healthy(&mut self) -> bool {
        !self
            .evidence
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .fault
            && self
                .child
                .as_mut()
                .is_some_and(|child| matches!(child.child_mut().try_wait(), Ok(None)))
    }

    pub(super) async fn ensure_running(&mut self, scope: &ExecutionScope) -> Result<()> {
        scope.check()?;
        if self.healthy() && self.probe().await.is_ok() {
            scope.check()?;
            return Ok(());
        }
        self.stop().await;
        let root = self.root.clone();
        let config = self.config.clone();
        let verification = tokio::task::spawn_blocking(move || {
            verify_runtime_tree(&root, &config)?;
            for (relative, digest) in [
                (
                    "runtimes/ComfyUI/python_embeded/python.exe",
                    config.python_sha256.as_str(),
                ),
                ("runtimes/ComfyUI/main.py", config.main_sha256.as_str()),
                (
                    "runtimes/ComfyUI/extra_model_paths.yaml",
                    config.extra_paths_sha256.as_str(),
                ),
            ] {
                verify_file(&root, Path::new(relative), digest, true)?;
            }
            Ok::<_, anyhow::Error>(())
        });
        tokio::select! {
            biased;
            _ = scope.stopped() => anyhow::bail!("ComfyUI startup verification cancelled or expired"),
            result = verification => result??,
        }
        scope.check()?;
        let mut command = tokio::process::Command::new(
            self.root.join("runtimes/ComfyUI/python_embeded/python.exe"),
        );
        command
            .current_dir(self.root.join("runtimes/ComfyUI"))
            .args(["-E", "-s", "-B", "main.py"])
            .args(["--listen", "127.0.0.1", "--port"])
            .arg(self.port.to_string())
            .args([
                "--preview-method",
                "none",
                "--disable-all-custom-nodes",
                "--gpu-only",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = SupervisedChild::spawn(&mut command)?;
        self.evidence = Default::default();
        self.log_tasks.push(super::runtime::logs::capture(
            child
                .child_mut()
                .stdout
                .take()
                .context("ComfyUI stdout missing")?,
            self.root.join("logs/comfyui-stdout.log"),
            self.evidence.clone(),
        ));
        self.log_tasks.push(super::runtime::logs::capture(
            child
                .child_mut()
                .stderr
                .take()
                .context("ComfyUI stderr missing")?,
            self.root.join("logs/comfyui-stderr.log"),
            self.evidence.clone(),
        ));
        self.child = Some(child);
        let result = tokio::time::timeout(Duration::from_secs(120), async {
            loop {
                ensure!(self.healthy(), "ComfyUI exited during startup");
                if self.probe().await.is_ok() {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        })
        .await;
        if let Err(error) = result {
            self.stop().await;
            return Err(anyhow::anyhow!("ComfyUI readiness timed out: {error}"));
        }
        if let Err(error) = result? {
            self.stop().await;
            return Err(error);
        }
        Ok(())
    }

    async fn probe(&mut self) -> Result<()> {
        let response = self
            .client
            .get(format!("http://127.0.0.1:{}/system_stats", self.port))
            .timeout(Duration::from_secs(2))
            .send()
            .await?;
        ensure!(
            response.status().is_success(),
            "ComfyUI health probe failed"
        );
        let stats = bounded_json(response, 262_144).await?;
        ensure!(
            stats["devices"].as_array().is_some_and(|devices| devices
                .iter()
                .any(|device| device["type"] == "cuda"
                    && device["vram_total"].as_u64().is_some_and(|size| size > 0))),
            "ComfyUI CUDA device proof unavailable; CPU fallback forbidden"
        );
        Ok(())
    }

    pub(super) async fn execute(
        &mut self,
        workflow: &ApprovedWorkflow,
        input: &Value,
        job: &str,
        attempt: &str,
        output: mpsc::Sender<Value>,
        scope: ExecutionScope,
    ) -> Result<Vec<Artifact>> {
        let operation = async {
            scope.check()?;
            let root = self.root.clone();
            let approved = workflow.clone();
            tokio::task::spawn_blocking(move || {
                verify_file(&root, &approved.template, &approved.template_sha256, true)?;
                verify_file(
                    &root,
                    &approved.checkpoint,
                    &approved.checkpoint_sha256,
                    true,
                )
            })
            .await??;
            scope.check()?;
            self.ensure_running(&scope).await?;
            self.execute_inner(workflow, input, job, attempt, output, &scope)
                .await
        };
        let execution = tokio::select! {
            biased;
            _ = scope.stopped() => Err(anyhow::anyhow!("ComfyUI verification or execution cancelled or expired")),
            result = operation => result,
        };
        if execution.is_err() {
            self.interrupt().await;
            self.stop().await;
        }
        execution
    }

    async fn execute_inner(
        &mut self,
        workflow: &ApprovedWorkflow,
        input: &Value,
        job: &str,
        attempt: &str,
        output: mpsc::Sender<Value>,
        scope: &ExecutionScope,
    ) -> Result<Vec<Artifact>> {
        scope.check()?;
        ensure!(
            safe_identity(job) && safe_identity(attempt),
            "Unsafe job output path"
        );
        let prompt = input["prompt"].as_str().context("Media prompt missing")?;
        let prompt = sanitize_prompt(prompt)?;
        let mut graph = read_json(&self.root.join(&workflow.template), 1_048_576)?;
        inject(&mut graph, &workflow.prompt_node, "text", json!(prompt))?;
        let seed = match input.get("seed") {
            Some(value) => value.as_u64().context("Seed must be an unsigned integer")?,
            None => random_seed(),
        };
        ensure!(seed <= u32::MAX as u64, "Seed outside supported range");
        inject(
            &mut graph,
            &workflow.seed_node,
            &workflow.seed_input,
            json!(seed),
        )?;
        let steps = match input.get("steps") {
            Some(value) => value
                .as_u64()
                .context("Steps must be an unsigned integer")?,
            None => 30,
        };
        ensure!((1..=100).contains(&steps), "Steps outside supported range");
        inject(&mut graph, &workflow.steps_node, "steps", json!(steps))?;
        let (width, height) = dimensions(input)?;
        inject(&mut graph, &workflow.width_node, "width", json!(width))?;
        inject(&mut graph, &workflow.height_node, "height", json!(height))?;
        inject(
            &mut graph,
            &workflow.checkpoint_node,
            "ckpt_name",
            json!(workflow.checkpoint_name),
        )?;
        let client_id = crate::cluster::protocol::identifier();
        let ws_url = format!("ws://127.0.0.1:{}/ws?clientId={client_id}", self.port);
        let websocket_config = WebSocketConfig::default()
            .max_message_size(Some(262_144))
            .max_frame_size(Some(262_144));
        let (mut socket, _) = connect_async_with_config(&ws_url, Some(websocket_config), false)
            .await
            .context("Cannot connect to loopback ComfyUI progress socket")?;
        scope.check()?;
        let response = self
            .client
            .post(format!("http://127.0.0.1:{}/prompt", self.port))
            .json(&json!({"prompt":graph,"client_id":client_id}))
            .timeout(Duration::from_secs(15))
            .send()
            .await?;
        ensure!(
            response.status().is_success(),
            "ComfyUI rejected approved workflow"
        );
        let submitted = bounded_json(response, 262_144).await?;
        let prompt_id = submitted["prompt_id"]
            .as_str()
            .filter(|id| safe_identity(id))
            .context("ComfyUI returned invalid prompt identity")?
            .to_owned();
        let progress = async {
            loop {
                ensure!(self.healthy(), "ComfyUI stopped during workflow");
                let message =
                    match tokio::time::timeout(Duration::from_secs(30), socket.next()).await {
                        Ok(message) => message.context("ComfyUI progress socket closed")??,
                        Err(_) => continue,
                    };
                match message {
                    Message::Text(text) => {
                        let event: Value = serde_json::from_str(&text)?;
                        let data = &event["data"];
                        if event["type"] == "execution_error" && data["prompt_id"] == prompt_id {
                            anyhow::bail!("ComfyUI workflow execution failed")
                        }
                        if event["type"] == "execution_interrupted"
                            && data["prompt_id"] == prompt_id
                        {
                            anyhow::bail!("ComfyUI workflow interrupted")
                        }
                        if event["type"] == "progress" && data["prompt_id"] == prompt_id {
                            let value = data["value"].as_u64().unwrap_or(0);
                            let max = data["max"].as_u64().filter(|max| *max > 0).unwrap_or(1);
                            let pct = value
                                .saturating_mul(100)
                                .checked_div(max)
                                .unwrap_or(0)
                                .min(100);
                            let _ = output.try_send(
                                json!({"_job_progress":{"stage":"running","progress":pct}}),
                            );
                        }
                        if event["type"] == "executing"
                            && data["prompt_id"] == prompt_id
                            && data["node"].is_null()
                        {
                            break;
                        }
                    }
                    Message::Binary(_) => (),
                    Message::Close(_) => {
                        anyhow::bail!("ComfyUI progress socket closed before completion")
                    }
                    _ => (),
                }
            }
            let history = self.history(&prompt_id).await?;
            self.fetch_outputs(&history, workflow, job, attempt).await
        };
        progress.await
    }

    async fn history(&mut self, prompt_id: &str) -> Result<Value> {
        for _ in 0..30 {
            let response = self
                .client
                .get(format!(
                    "http://127.0.0.1:{}/history/{prompt_id}",
                    self.port
                ))
                .timeout(Duration::from_secs(5))
                .send()
                .await?;
            if response.status().is_success() {
                let value = bounded_json(response, 2_097_152).await?;
                if let Some(status) = value[prompt_id].get("status") {
                    ensure!(
                        status["completed"] == true && status["status_str"] == "success",
                        "ComfyUI history reports incomplete or failed execution"
                    );
                }
                if value
                    .get(prompt_id)
                    .is_some_and(|entry| entry["outputs"].is_object())
                {
                    return Ok(value[prompt_id]["outputs"].clone());
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        anyhow::bail!("ComfyUI history is incomplete")
    }

    async fn fetch_outputs(
        &mut self,
        history: &Value,
        workflow: &ApprovedWorkflow,
        job: &str,
        attempt: &str,
    ) -> Result<Vec<Artifact>> {
        let mut outputs = Vec::new();
        let mut seen = HashSet::new();
        for node in history
            .as_object()
            .context("ComfyUI outputs malformed")?
            .values()
        {
            for field in ["images", "videos"] {
                if let Some(items) = node[field].as_array() {
                    for item in items {
                        let filename = item["filename"]
                            .as_str()
                            .context("ComfyUI output filename missing")?;
                        let subfolder = item["subfolder"].as_str().unwrap_or("");
                        let kind = item["type"].as_str().unwrap_or("output");
                        ensure!(
                            safe_filename(filename)
                                && (subfolder.is_empty() || safe_filename(subfolder))
                                && kind == "output",
                            "Unsafe ComfyUI output identity"
                        );
                        if seen.insert((filename.to_owned(), subfolder.to_owned())) {
                            outputs.push((filename.to_owned(), subfolder.to_owned()));
                        }
                    }
                }
            }
        }
        ensure!(
            !outputs.is_empty() && outputs.len() <= 32,
            "ComfyUI returned no bounded outputs"
        );
        let destination = self.root.join("outputs").join(job).join(attempt);
        crate::worker::config::reject_links(&destination)?;
        std::fs::create_dir_all(&destination)?;
        crate::worker::secrets::restrict_access(&destination)?;
        let mut artifacts = Vec::new();
        for (index, (filename, subfolder)) in outputs.into_iter().enumerate() {
            let format = Path::new(&filename)
                .extension()
                .and_then(|extension| extension.to_str())
                .context("Output extension missing")?
                .to_ascii_lowercase();
            ensure!(
                format == workflow.output_format,
                "Output extension does not match approved workflow"
            );
            let mut url = url::Url::parse(&format!("http://127.0.0.1:{}/view", self.port))?;
            url.query_pairs_mut()
                .append_pair("filename", &filename)
                .append_pair("subfolder", &subfolder)
                .append_pair("type", "output");
            let response = self.client.get(url).send().await?;
            ensure!(
                response.status().is_success(),
                "ComfyUI output fetch failed"
            );
            let path = destination.join(format!("{index}.{format}"));
            let artifact = save_output(response, &path, &format, index as u32).await?;
            artifacts.push(artifact);
        }
        Ok(artifacts)
    }

    async fn interrupt(&mut self) {
        let _ = self
            .client
            .post(format!("http://127.0.0.1:{}/interrupt", self.port))
            .timeout(Duration::from_secs(2))
            .send()
            .await;
    }

    pub async fn stop(&mut self) {
        if self.child.is_some() {
            self.interrupt().await;
        }
        if let Some(mut child) = self.child.take() {
            let _ = tokio::time::timeout(Duration::from_secs(3), child.terminate()).await;
        }
        for task in self.log_tasks.drain(..) {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for ComfyRuntime {
    fn drop(&mut self) {
        for task in &self.log_tasks {
            task.abort();
        }
    }
}

async fn save_output(
    response: reqwest::Response,
    path: &Path,
    format: &str,
    index: u32,
) -> Result<Artifact> {
    if let Some(length) = response.content_length() {
        ensure!(
            length > 0 && length <= MAX_OUTPUT_BYTES,
            "ComfyUI output exceeds size limit"
        );
    }
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?;
    let mut stream = response.bytes_stream();
    use futures_util::StreamExt;
    let mut count = 0u64;
    let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
    let mut prefix = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        count = count
            .checked_add(chunk.len() as u64)
            .context("Output size overflow")?;
        ensure!(
            count <= MAX_OUTPUT_BYTES,
            "ComfyUI output exceeds size limit"
        );
        if prefix.len() < 16 {
            prefix.extend_from_slice(&chunk[..chunk.len().min(16 - prefix.len())]);
        }
        digest.update(&chunk);
        file.write_all(&chunk)?;
    }
    ensure!(
        count > 0 && valid_magic(format, &prefix),
        "Output magic bytes do not match extension"
    );
    file.sync_all()?;
    let sha256 = digest
        .finish()
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(Artifact {
        path: path.to_owned(),
        format: format.into(),
        bytes: count,
        sha256,
        index,
    })
}

fn safe_identity(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}
fn safe_filename(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 255
        && value.is_ascii()
        && !value.contains("..")
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}
fn read_json(path: &Path, limit: u64) -> Result<Value> {
    let metadata = std::fs::metadata(path)?;
    ensure!(metadata.len() <= limit, "Approved workflow too large");
    Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}
fn inject(graph: &mut Value, node: &str, key: &str, value: Value) -> Result<()> {
    let inputs = graph[node]["inputs"]
        .as_object_mut()
        .context("Approved workflow parameter node missing")?;
    ensure!(
        inputs.contains_key(key),
        "Approved workflow parameter binding missing"
    );
    inputs.insert(key.into(), value);
    Ok(())
}
fn sanitize_prompt(prompt: &str) -> Result<String> {
    let prompt: String = prompt
        .chars()
        .filter(|character| !character.is_control() || matches!(character, '\n' | '\t'))
        .collect();
    let prompt = prompt.trim().to_owned();
    ensure!(
        !prompt.is_empty() && prompt.chars().count() <= 8000,
        "Invalid or excessive media prompt"
    );
    Ok(prompt)
}
fn random_seed() -> u64 {
    use ring::rand::SecureRandom;
    let mut bytes = [0u8; 4];
    ring::rand::SystemRandom::new()
        .fill(&mut bytes)
        .expect("OS random unavailable");
    u32::from_le_bytes(bytes) as u64
}
fn dimensions(input: &Value) -> Result<(u32, u32)> {
    let (mut width, mut height) = (1024u32, 1024u32);
    if let Some(size) = input.get("size") {
        let size = size.as_str().context("Size must be a string")?;
        let (w, h) = size.split_once('x').context("Invalid media size")?;
        width = w.parse()?;
        height = h.parse()?;
    }
    if let Some(w) = input.get("width") {
        width = u32::try_from(w.as_u64().context("Width must be an unsigned integer")?)?;
    }
    if let Some(h) = input.get("height") {
        height = u32::try_from(h.as_u64().context("Height must be an unsigned integer")?)?;
    }
    ensure!(
        (64..=2048).contains(&width)
            && (64..=2048).contains(&height)
            && width % 8 == 0
            && height % 8 == 0,
        "Media dimensions must be multiples of eight between 64 and 2048"
    );
    Ok((width, height))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_magic_and_sanitizes_prompt() {
        assert!(valid_magic("mp4", b"\x00\x00\x00\x18ftyp"));
        assert!(!valid_magic("mp4", b"not-video"));
        assert_eq!(sanitize_prompt(" hello\0 world ").unwrap(), "hello world");
        assert!(sanitize_prompt(&"x".repeat(8001)).is_err());
    }
    #[test]
    fn dimensions_are_bounded_and_aligned() {
        assert_eq!(dimensions(&json!({"size":"512x768"})).unwrap(), (512, 768));
        for invalid in [
            json!({"size":"513x768"}),
            json!({"width":3000}),
            json!({"width":63}),
        ] {
            assert!(dimensions(&invalid).is_err());
        }
    }
}

#[cfg(all(test, unix))]
#[path = "comfyui_tests.rs"]
mod protocol_tests;
