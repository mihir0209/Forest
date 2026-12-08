use super::{
    config::{ApprovedModel, WorkerConfig},
    process::SupervisedChild,
    telemetry::Telemetry,
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    io::Read,
    path::Path,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

#[path = "endpoint_startup.rs"]
mod endpoint_startup;
#[path = "inference.rs"]
mod inference;
#[path = "runtime_logs.rs"]
pub(super) mod logs;
#[path = "openai.rs"]
mod openai;

#[derive(Default, Debug)]
pub struct OffloadEvidence {
    pub offloaded_layers: u64,
    pub total_layers: u64,
    pub fault: bool,
}

impl OffloadEvidence {
    pub fn observe(&mut self, line: &str) {
        let lower = line.to_ascii_lowercase();
        if [
            "cuda error",
            "out of memory",
            "failed to allocate",
            "gpu fault",
            "no space left",
            "disk full",
            "i/o error",
        ]
        .iter()
        .any(|needle| lower.contains(needle))
        {
            self.fault = true;
        }
        if let Some((_, tail)) = lower.split_once("offloaded ") {
            if let Some((counts, _)) = tail.split_once(" layers to gpu") {
                if let Some((loaded, total)) = counts.split_once('/') {
                    if let (Ok(loaded), Ok(total)) = (loaded.parse::<u64>(), total.parse::<u64>()) {
                        self.offloaded_layers = loaded;
                        self.total_layers = total;
                    }
                }
            }
        }
    }

    pub fn proven(&self, before: Option<u64>, after: Option<u64>) -> bool {
        !self.fault
            && self.offloaded_layers > 0
            && self.offloaded_layers <= self.total_layers
            && before
                .zip(after)
                .is_some_and(|(before, after)| after > before)
    }
}

pub fn verify_file(root: &Path, relative: &Path, hash: &str, immutable: bool) -> Result<()> {
    super::config::relative_path(relative)?;
    let path = root.join(relative);
    super::config::reject_links(&path)?;
    ensure!(
        std::fs::canonicalize(&path)?.starts_with(std::fs::canonicalize(root)?),
        "Pinned file escaped worker root"
    );
    let mut file = std::fs::File::open(&path)?;
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file() && metadata.len() > 0,
        "Pinned file must be nonempty and regular"
    );
    if immutable {
        ensure!(
            metadata.permissions().readonly(),
            "Approved file must be read-only"
        );
    }
    let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
    let mut buffer = [0u8; 65536];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
    }
    let actual: String = digest
        .finish()
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    ensure!(actual == hash, "Pinned file SHA256 mismatch");
    Ok(())
}

pub fn verify_inventory(config: &WorkerConfig) -> Result<Vec<ApprovedModel>> {
    config.validate()?;
    let managed = super::operations::managed_llama(config)?;
    let Some(llama) = &config.llama else {
        return Ok(Vec::new());
    };
    super::config::reject_links(&config.root.join(&llama.executable))?;
    if !config.root.join(&llama.executable).exists() {
        return Ok(Vec::new());
    }
    verify_file(&config.root, &llama.executable, &llama.sha256, true)?;
    let mut models = Vec::new();
    for model in &llama.models {
        super::config::reject_links(&config.root.join(&model.file))?;
        if config.root.join(&model.file).exists() {
            verify_file(&config.root, &model.file, &model.sha256, true)?;
            models.push(model.clone());
        }
    }
    for model in managed {
        ensure!(
            !models
                .iter()
                .any(|existing| existing.model_id == model.model_id
                    && existing.version == model.version),
            "Managed and configured model identity conflict"
        );
        models.push(model);
    }
    Ok(models)
}

pub struct Runtime {
    media_control_url: String,
    config: WorkerConfig,
    inventory: Vec<ApprovedModel>,
    managed: Vec<(crate::cluster::signing::SignedManifest, bool)>,
    workflows: Vec<super::config::ApprovedWorkflow>,
    endpoints: Vec<openai::EndpointRuntime>,
    startup_services: std::collections::HashMap<
        String,
        std::sync::Arc<tokio::sync::Mutex<endpoint_startup::StartupSupervisor>>,
    >,
    endpoint_loaded: bool,
    comfy: Option<super::comfyui::ComfyRuntime>,
    child: Option<SupervisedChild>,
    loaded: Option<(String, String)>,
    loaded_models: watch::Sender<Value>,
    served_model: Option<String>,
    evidence: Arc<Mutex<OffloadEvidence>>,
    log_tasks: Vec<tokio::task::JoinHandle<()>>,
    healthy: Arc<AtomicBool>,
    client: reqwest::Client,
}

impl Runtime {
    pub async fn new(config: WorkerConfig, healthy: Arc<AtomicBool>) -> Result<Self> {
        let checked = config.clone();
        let inventory = tokio::task::spawn_blocking(move || verify_inventory(&checked)).await??;
        let managed = super::operations::managed(&config, false)?;
        let workflows = super::comfyui::verified_workflows(&config, &managed)?;
        let comfy = config
            .comfyui
            .clone()
            .map(|settings| super::comfyui::ComfyRuntime::new(&config, settings))
            .transpose()?;
        let endpoints = config
            .openai_compatible
            .iter()
            .map(|profile| openai::EndpointRuntime::new(&config.root, profile.clone()))
            .collect::<Result<Vec<_>>>()?;
        let startup_services = config
            .openai_compatible
            .iter()
            .filter_map(|profile| profile.startup.as_ref())
            .map(|startup| {
                (
                    startup.id.clone(),
                    std::sync::Arc::new(tokio::sync::Mutex::new(
                        endpoint_startup::StartupSupervisor::new(startup.clone()),
                    )),
                )
            })
            .collect();
        Ok(Self {
            media_control_url: config.control_url.clone(),
            config,
            inventory,
            managed,
            workflows,
            endpoints,
            startup_services,
            endpoint_loaded: false,
            comfy,
            child: None,
            loaded: None,
            loaded_models: watch::channel(json!([])).0,
            served_model: None,
            evidence: Arc::new(Mutex::new(OffloadEvidence::default())),
            log_tasks: Vec::new(),
            healthy,
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(2))
                .build()?,
        })
    }

    pub fn inventory(&self) -> Value {
        let runtime_version = self
            .config
            .llama
            .as_ref()
            .map(|runtime| runtime.runtime_version.as_str())
            .unwrap_or("");
        let mut records = self.inventory.iter().map(|model| json!({"model_id":model.model_id,"version":model.version,"workload":model.workload,"manifest_sha256":model.manifest_sha256,"runtime_version":runtime_version,"verified":true,"active":super::operations::is_active(&self.config,&model.model_id,&model.version),"is_loaded":self.loaded.as_ref().is_some_and(|loaded| loaded.0 == model.model_id && loaded.1 == model.version)})).collect::<Vec<_>>();
        for (signed, active) in &self.managed {
            let model = &signed.manifest;
            if model.runtime == "openai-compatible" {
                continue;
            }
            if model.runtime == "llama.cpp"
                && (model.workload == "embedding"
                    || self
                        .config
                        .llama
                        .as_ref()
                        .is_some_and(|runtime| runtime.runtime_version != model.runtime_version))
            {
                // Embeddings require the verified executable/model inventory above.
                continue;
            }
            if model.runtime == "comfyui"
                && !self.workflows.iter().any(|workflow| {
                    workflow.model_id == model.model_id
                        && workflow.version == model.version
                        && workflow.manifest_sha256 == signed.manifest.digest().unwrap_or_default()
                })
            {
                continue;
            }
            if !records.iter().any(|record| {
                record["model_id"] == model.model_id && record["version"] == model.version
            }) {
                records.push(json!({"model_id":model.model_id,"version":model.version,"manifest_sha256":model.digest().unwrap_or_default(),"runtime_version":model.runtime_version,"verified":true,"active":active,"is_loaded":self.loaded.as_ref().is_some_and(|loaded|loaded.0==model.model_id&&loaded.1==model.version)}));
            }
        }
        for endpoint in &self.endpoints {
            let profile = &endpoint.profile;
            records.push(self.endpoint_record(profile));
        }
        json!(records)
    }

    fn endpoint_record(&self, profile: &super::endpoint_config::EndpointProfile) -> Value {
        json!({"model_id":profile.model_id,"version":profile.version,"workload":profile.workload,"runtime":"openai-compatible","runtime_version":super::endpoint_config::RUNTIME_VERSION,"manifest_sha256":profile.manifest_sha256,"endpoint_profile":profile.metadata().expect("validated endpoint metadata"),"resource_class":"endpoint","capabilities":profile.capabilities,"verified":true,"active":super::operations::is_active(&self.config,&profile.model_id,&profile.version),"is_loaded":self.endpoint_loaded && self.healthy.load(Ordering::Acquire) && self.loaded.as_ref().is_some_and(|loaded| loaded.0 == profile.model_id && loaded.1 == profile.version)})
    }

    pub fn requires_gpu(&self) -> bool {
        !self.endpoint_loaded && (!self.inventory.is_empty() || !self.workflows.is_empty())
    }

    pub fn requires_gpu_for(&self, model: &str, version: &str) -> bool {
        !self.endpoints.iter().any(|endpoint| {
            endpoint.profile.model_id == model && endpoint.profile.version == version
        })
    }

    pub async fn refresh_inventory(&mut self) -> Result<()> {
        let config = self.config.clone();
        self.inventory = tokio::task::spawn_blocking(move || verify_inventory(&config)).await??;
        self.managed = super::operations::managed(&self.config, false)?;
        self.workflows = super::comfyui::verified_workflows(&self.config, &self.managed)?;
        Ok(())
    }

    /// At most one proved loaded identity; independent control writers can observe
    /// changes while this runtime is owned by a warmup or inference task.
    pub fn loaded_models(&self) -> watch::Receiver<Value> {
        self.loaded_models.subscribe()
    }

    pub fn supports(&self, model: &str, version: &str) -> bool {
        self.endpoints.iter().any(|endpoint| {
            endpoint.profile.model_id == model && endpoint.profile.version == version
        }) || self
            .inventory
            .iter()
            .any(|entry| entry.model_id == model && entry.version == version)
            || self
                .workflows
                .iter()
                .any(|workflow| workflow.model_id == model && workflow.version == version)
    }

    pub fn supports_workload(&self, workload: &str, model: &str, version: &str) -> bool {
        if self.endpoints.iter().any(|endpoint| {
            endpoint.profile.model_id == model
                && endpoint.profile.version == version
                && endpoint.profile.supports(workload)
        }) {
            return true;
        }
        if matches!(workload, "text" | "embedding") {
            self.inventory.iter().any(|entry| {
                entry.model_id == model && entry.version == version && entry.workload == workload
            })
        } else {
            self.workflows.iter().any(|workflow| {
                workflow.workload == workload
                    && workflow.model_id == model
                    && workflow.version == version
            })
        }
    }

    pub fn healthy(&mut self) -> bool {
        let llama_live = self
            .child
            .as_mut()
            .is_some_and(|child| matches!(child.child_mut().try_wait(), Ok(None)));
        let comfy_live = self
            .comfy
            .as_mut()
            .is_some_and(super::comfyui::ComfyRuntime::healthy);
        let live = llama_live || comfy_live || self.endpoint_loaded;
        let healthy = live
            && (self.endpoint_loaded
                || !self
                    .evidence
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .fault)
            && self.healthy.load(Ordering::Acquire);
        self.healthy.store(healthy, Ordering::Release);
        if !healthy {
            self.loaded_models.send_replace(json!([]));
        }
        healthy
    }

    pub(super) async fn monitor_health(&mut self) {
        if !self.healthy() && !self.endpoint_loaded {
            self.stop().await;
        }
    }

    pub async fn stop(&mut self) {
        self.loaded_models.send_replace(json!([]));
        self.healthy.store(false, Ordering::Release);
        self.loaded = None;
        self.endpoint_loaded = false;
        self.served_model = None;
        if let Some(mut child) = self.child.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), child.terminate()).await;
        }
        if let Some(comfy) = self.comfy.as_mut() {
            comfy.stop().await;
        }
        for task in self.log_tasks.drain(..) {
            task.abort();
            let _ = task.await;
        }
    }

    /// Final worker shutdown also closes locally approved endpoint process trees.
    /// Session disconnects call `stop` only, preserving the one service owner.
    pub async fn shutdown(&mut self) -> Result<()> {
        self.stop().await;
        let mut first_error = None;
        for service in self.startup_services.values() {
            let mut service = service.lock().await;
            if let Err(error) = service.shutdown().await {
                first_error.get_or_insert(error);
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    pub async fn prepare(&mut self, model_id: &str, version: &str) -> Result<()> {
        self.prepare_scoped(
            model_id,
            version,
            &super::comfyui::ExecutionScope::unleased(CancellationToken::new()),
        )
        .await
    }

    async fn prepare_scoped(
        &mut self,
        model_id: &str,
        version: &str,
        scope: &super::comfyui::ExecutionScope,
    ) -> Result<()> {
        scope.check()?;
        if self
            .loaded
            .as_ref()
            .is_some_and(|model| model.0 == model_id && model.1 == version)
            && self.healthy()
        {
            return Ok(());
        }
        if let Some(endpoint) = self
            .endpoints
            .iter()
            .find(|endpoint| {
                endpoint.profile.model_id == model_id && endpoint.profile.version == version
            })
            .cloned()
        {
            self.stop().await;
            let startup = endpoint
                .profile
                .startup
                .as_ref()
                .and_then(|profile| self.startup_services.get(&profile.id))
                .cloned();
            if let Some(startup) = &startup {
                startup.lock().await.ensure_ready(&endpoint, || {}).await?;
            } else {
                endpoint.probe().await?;
            }
            scope.check()?;
            self.endpoint_loaded = true;
            self.loaded = Some((model_id.into(), version.into()));
            self.healthy.store(true, Ordering::Release);
            self.loaded_models
                .send_replace(json!([self.endpoint_record(&endpoint.profile)]));
            let healthy = self.healthy.clone();
            let loaded = self.loaded_models.clone();
            let profile = endpoint.profile.clone();
            let record = self.endpoint_record(&profile);
            self.log_tasks.push(tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    let result = if let Some(startup) = &startup {
                        startup
                            .lock()
                            .await
                            .ensure_ready(&endpoint, || {
                                healthy.store(false, Ordering::Release);
                                loaded.send_replace(json!([]));
                            })
                            .await
                    } else {
                        endpoint.probe().await
                    };
                    if result.is_ok() {
                        healthy.store(true, Ordering::Release);
                        loaded.send_replace(json!([record]));
                    } else {
                        healthy.store(false, Ordering::Release);
                        loaded.send_replace(json!([]));
                    }
                }
            }));
            return Ok(());
        }
        if let Some(workflow) = self
            .workflows
            .iter()
            .find(|workflow| workflow.model_id == model_id && workflow.version == version)
            .cloned()
        {
            self.stop().await;
            self.evidence = Arc::new(Mutex::new(OffloadEvidence::default()));
            let checked = self.config.clone();
            let managed = self.managed.clone();
            tokio::task::spawn_blocking(move || {
                super::comfyui::verified_workflows(&checked, &managed)
            })
            .await??;
            scope.check()?;
            let before = Telemetry::sample(&self.config.root).await;
            ensure!(
                before.gpu_memory_available(),
                "GPU telemetry unavailable; CPU fallback forbidden"
            );
            let comfy = self.comfy.as_mut().context("ComfyUI is not configured")?;
            if let Err(error) = comfy.ensure_running(scope).await {
                self.stop().await;
                return Err(error);
            }
            let warmup = crate::cluster::protocol::identifier();
            let (progress, _) = mpsc::channel(1);
            let artifacts = tokio::time::timeout(
                Duration::from_secs(180),
                comfy.execute(
                    &workflow,
                    &json!({"prompt":"warmup","steps":1,"seed":0,"width":64,"height":64}),
                    "warmup",
                    &warmup,
                    progress,
                    scope.clone(),
                ),
            )
            .await
            .context("ComfyUI warmup timed out")??;
            let after = Telemetry::sample(&self.config.root).await.vram_used_mb();
            ensure!(
                before
                    .vram_used_mb()
                    .zip(after)
                    .is_some_and(|(before, after)| after > before),
                "ComfyUI warmup did not prove GPU allocation"
            );
            for artifact in artifacts {
                tokio::fs::remove_file(artifact.path).await?;
            }
            self.loaded = Some((model_id.into(), version.into()));
            self.served_model = Some(workflow.model_id.clone());
            let runtime_version = self
                .config
                .comfyui
                .as_ref()
                .context("ComfyUI config missing")?
                .runtime_version
                .clone();
            self.loaded_models.send_replace(json!([{"model_id":workflow.model_id,"version":workflow.version,"manifest_sha256":workflow.manifest_sha256,"runtime_version":runtime_version,"verified":true,"is_loaded":true}]));
            self.healthy.store(true, Ordering::Release);
            let client = self.client.clone();
            let port = self.config.runtime_templates.comfyui_port;
            let healthy = self.healthy.clone();
            let loaded = self.loaded_models.clone();
            self.log_tasks.push(tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if !client
                        .get(format!("http://127.0.0.1:{port}/system_stats"))
                        .timeout(Duration::from_secs(2))
                        .send()
                        .await
                        .is_ok_and(|response| response.status().is_success())
                    {
                        healthy.store(false, Ordering::Release);
                        loaded.send_replace(json!([]));
                        break;
                    }
                }
            }));
            return Ok(());
        }
        self.stop().await;
        let model = self
            .inventory
            .iter()
            .find(|model| model.model_id == model_id && model.version == version)
            .context("Exact model/version not installed")?
            .clone();
        let config = self.config.clone();
        let pinned_model = model.clone();
        tokio::task::spawn_blocking(move || {
            let llama = config.llama.as_ref().context("No approved runtime")?;
            verify_file(&config.root, &llama.executable, &llama.sha256, true)?;
            verify_file(&config.root, &pinned_model.file, &pinned_model.sha256, true)
        })
        .await??;
        let baseline = Telemetry::sample(&self.config.root).await;
        ensure!(
            baseline.gpu_memory_available(),
            "GPU telemetry unavailable; CPU fallback forbidden"
        );
        let before = baseline.vram_used_mb();
        ensure!(
            before.is_some(),
            "GPU telemetry unavailable; CPU fallback forbidden"
        );
        let llama = self.config.llama.as_ref().context("No approved runtime")?;
        let runtime_version = llama.runtime_version.clone();
        let mut command = tokio::process::Command::new(self.config.root.join(&llama.executable));
        command
            .current_dir(self.config.root.join("runtimes/llama.cpp"))
            .args(["-m"])
            .arg(self.config.root.join(&model.file))
            .args([
                "--host",
                "127.0.0.1",
                "--port",
                &self.config.runtime_templates.llama_port.to_string(),
                "-ngl",
                "99",
                "-c",
                &self.config.runtime_templates.max_context.to_string(),
                "--parallel",
                "1",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if model.workload == "embedding" {
            command.args(["--embedding", "--pooling", "mean"]);
        }
        let mut child = SupervisedChild::spawn(&mut command)?;
        self.evidence = Arc::new(Mutex::new(OffloadEvidence::default()));
        let stdout = child
            .child_mut()
            .stdout
            .take()
            .context("Runtime stdout missing")?;
        let stderr = child
            .child_mut()
            .stderr
            .take()
            .context("Runtime stderr missing")?;
        self.log_tasks.push(logs::capture(
            stdout,
            self.config.root.join("logs/llama-stdout.log"),
            self.evidence.clone(),
        ));
        self.log_tasks.push(logs::capture(
            stderr,
            self.config.root.join("logs/llama-stderr.log"),
            self.evidence.clone(),
        ));
        self.child = Some(child);
        let result = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                ensure!(
                    matches!(
                        self.child
                            .as_mut()
                            .context("Runtime missing")?
                            .child_mut()
                            .try_wait(),
                        Ok(None)
                    ),
                    "Runtime crashed during startup"
                );
                ensure!(
                    !self
                        .evidence
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner())
                        .fault,
                    "Runtime GPU/disk/log fault"
                );
                if let Some(served_model) = self.probe_model(&model.file).await? {
                    {
                        let evidence = self
                            .evidence
                            .lock()
                            .unwrap_or_else(|poison| poison.into_inner());
                        ensure!(
                            evidence.total_layers == 0 || evidence.offloaded_layers > 0,
                            "Explicit CPU fallback rejected"
                        );
                    }
                    let after = Telemetry::sample(&self.config.root).await.vram_used_mb();
                    if self
                        .evidence
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner())
                        .proven(before, after)
                    {
                        return Ok::<_, anyhow::Error>(served_model);
                    }
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .context("Runtime readiness/GPU offload timed out")
        .and_then(|result| result);
        let served_model = match result {
            Ok(served_model) => served_model,
            Err(error) => {
                self.stop().await;
                return Err(error);
            }
        };
        if model.workload == "embedding" {
            let input = json!({"model":served_model,"input":"Forest readiness probe"});
            let probe = tokio::time::timeout(
                Duration::from_secs(10),
                inference::embedding(
                    &self.client,
                    self.config.runtime_templates.llama_port,
                    &input,
                    &mut self.child,
                    &self.evidence,
                ),
            )
            .await
            .context("Embedding readiness probe timed out")
            .and_then(|result| result);
            if let Err(error) = probe {
                self.stop().await;
                return Err(error);
            }
        }
        self.loaded = Some((model_id.into(), version.into()));
        self.served_model = Some(served_model);
        self.loaded_models.send_replace(json!([{
            "model_id":model.model_id,
            "version":model.version,
            "manifest_sha256":model.manifest_sha256,
            "runtime_version":runtime_version,
            "verified":true,
            "is_loaded":true,
        }]));
        self.healthy.store(true, Ordering::Release);
        let client = self.client.clone();
        let port = self.config.runtime_templates.llama_port;
        let model_file = self.config.root.join(&model.file);
        let evidence = self.evidence.clone();
        let healthy = self.healthy.clone();
        let loaded_models = self.loaded_models.clone();
        self.log_tasks.push(tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if !probe(&client, port, &model_file)
                    .await
                    .is_ok_and(|model| model.is_some())
                {
                    evidence
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner())
                        .fault = true;
                    healthy.store(false, Ordering::Release);
                    loaded_models.send_replace(json!([]));
                    break;
                }
            }
        }));
        Ok(())
    }

    async fn probe_model(&mut self, model: &Path) -> Result<Option<String>> {
        probe(
            &self.client,
            self.config.runtime_templates.llama_port,
            &self.config.root.join(model),
        )
        .await
    }

    pub async fn execute(
        &mut self,
        model: &str,
        version: &str,
        input: Value,
        cancel: CancellationToken,
        lease: watch::Receiver<tokio::time::Instant>,
        deadline: tokio::time::Instant,
        output: mpsc::Sender<Value>,
    ) -> Result<Value> {
        if let Some(endpoint) = self
            .endpoints
            .iter()
            .find(|endpoint| {
                endpoint.profile.model_id == model && endpoint.profile.version == version
            })
            .cloned()
        {
            let mut lease = lease;
            let operation = async {
                let started = std::time::Instant::now();
                self.prepare(model, version).await?;
                let load_ms = super::timing::elapsed(started);
                let mut result = if input.get("messages").is_some() {
                    endpoint.execute(input, &output).await?
                } else {
                    endpoint.embedding(input).await?
                };
                if let Some(load_ms) = load_ms {
                    result["_forest_timing"]["load_ms"] = json!(load_ms);
                }
                Ok(result)
            };
            let result = tokio::select! { biased; _ = cancel.cancelled() => Err(anyhow::anyhow!("Attempt cancelled")), _ = lease_expired(&mut lease, deadline) => Err(anyhow::anyhow!("Attempt lease/deadline expired")), result = operation => result };
            if result.is_err() {
                self.stop().await;
            }
            return result;
        }
        self.execute_llama(
            "text", model, version, input, cancel, lease, deadline, output,
        )
        .await
    }

    pub async fn execute_embedding(
        &mut self,
        model: &str,
        version: &str,
        input: Value,
        cancel: CancellationToken,
        lease: watch::Receiver<tokio::time::Instant>,
        deadline: tokio::time::Instant,
        output: mpsc::Sender<Value>,
    ) -> Result<Value> {
        if self.endpoints.iter().any(|endpoint| {
            endpoint.profile.model_id == model && endpoint.profile.version == version
        }) {
            return self
                .execute(model, version, input, cancel, lease, deadline, output)
                .await;
        }
        self.execute_llama(
            "embedding",
            model,
            version,
            input,
            cancel,
            lease,
            deadline,
            output,
        )
        .await
    }

    async fn execute_llama(
        &mut self,
        workload: &str,
        model: &str,
        version: &str,
        mut input: Value,
        cancel: CancellationToken,
        mut lease: watch::Receiver<tokio::time::Instant>,
        deadline: tokio::time::Instant,
        output: mpsc::Sender<Value>,
    ) -> Result<Value> {
        let operation = async {
            ensure!(
                self.supports_workload(workload, model, version),
                "Exact llama.cpp workload unavailable"
            );
            if workload == "embedding" {
                crate::cluster::embeddings::request(&input)?;
            }
            let prepare_started = std::time::Instant::now();
            self.prepare(model, version).await?;
            let load_ms = super::timing::elapsed(prepare_started);
            input
                .as_object_mut()
                .context("Chat input must be an object")?
                .insert(
                    "model".into(),
                    json!(
                        self.served_model
                            .as_ref()
                            .context("Verified served model ID missing")?
                    ),
                );
            let mut result = if workload == "embedding" {
                let mut result = inference::embedding(
                    &self.client,
                    self.config.runtime_templates.llama_port,
                    &input,
                    &mut self.child,
                    &self.evidence,
                )
                .await?;
                result["model"] = json!(format!("cluster/{model}@{version}"));
                result
            } else {
                inference::stream(
                    &self.client,
                    self.config.runtime_templates.llama_port,
                    input,
                    &output,
                    &mut self.child,
                    &self.evidence,
                )
                .await?
            };
            if let Some(load_ms) = load_ms {
                result["_forest_timing"]["load_ms"] = json!(load_ms);
            }
            Ok(result)
        };
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(anyhow::anyhow!("Attempt cancelled")),
            _ = lease_expired(&mut lease, deadline) => Err(anyhow::anyhow!("Attempt lease/deadline expired")),
            result = operation => result,
        };
        if result.is_err() {
            self.stop().await;
        }
        result
    }

    pub async fn execute_media(
        &mut self,
        model: &str,
        version: &str,
        input: Value,
        job: &str,
        attempt: &str,
        worker: &str,
        session: &str,
        token: &str,
        cancel: CancellationToken,
        lease: watch::Receiver<tokio::time::Instant>,
        deadline: tokio::time::Instant,
        output: mpsc::Sender<Value>,
    ) -> Result<Value> {
        let workload = self
            .endpoints
            .iter()
            .find(|endpoint| {
                endpoint.profile.model_id == model && endpoint.profile.version == version
            })
            .map(|endpoint| endpoint.profile.workload.clone())
            .or_else(|| {
                self.workflows
                    .iter()
                    .find(|workflow| workflow.model_id == model && workflow.version == version)
                    .map(|workflow| workflow.workload.clone())
            })
            .context("Exact media workload unavailable")?;
        self.execute_media_workload(
            &workload, model, version, input, job, attempt, worker, session, token, cancel, lease,
            deadline, output,
        )
        .await
    }

    /// Explicit test transport, scoped to this runtime; production configuration remains WSS-only.
    pub(crate) fn loopback_media_transport(&mut self, control: &str) -> Result<()> {
        let url = url::Url::parse(control)?;
        ensure!(
            url.scheme() == "ws"
                && url
                    .host_str()
                    .and_then(|host| host.parse::<std::net::IpAddr>().ok())
                    .is_some_and(|ip| ip.is_loopback())
                && url.username().is_empty()
                && url.query().is_none()
                && url.fragment().is_none(),
            "Loopback test media transport required"
        );
        self.media_control_url = control.into();
        Ok(())
    }

    pub async fn execute_media_workload(
        &mut self,
        workload: &str,
        model: &str,
        version: &str,
        input: Value,
        job: &str,
        attempt: &str,
        worker: &str,
        session: &str,
        token: &str,
        cancel: CancellationToken,
        mut lease: watch::Receiver<tokio::time::Instant>,
        deadline: tokio::time::Instant,
        output: mpsc::Sender<Value>,
    ) -> Result<Value> {
        crate::cluster::signing::identity(job)?;
        crate::cluster::signing::identity(attempt)?;
        let output_directory = self.config.root.join("outputs").join(job).join(attempt);
        super::config::reject_links(&output_directory)?;
        let cleanup = EndpointOutputCleanup(output_directory);
        let scope = super::comfyui::ExecutionScope::new(cancel.clone(), lease.clone(), deadline);
        let operation = async {
            let prepare_started = std::time::Instant::now();
            self.prepare_scoped(model, version, &scope).await?;
            let load_ms = super::timing::elapsed(prepare_started);
            let inference_started = std::time::Instant::now();
            let artifacts = if let Some(endpoint) = self
                .endpoints
                .iter()
                .find(|endpoint| {
                    endpoint.profile.model_id == model && endpoint.profile.version == version
                })
                .cloned()
            {
                endpoint
                    .media(
                        workload,
                        input.clone(),
                        &self.config.root,
                        job,
                        attempt,
                        &output,
                    )
                    .await?
            } else {
                let workflow = self
                    .workflows
                    .iter()
                    .find(|workflow| workflow.model_id == model && workflow.version == version)
                    .context("Exact ComfyUI workload not installed")?
                    .clone();
                self.comfy
                    .as_mut()
                    .context("ComfyUI runtime is not configured")?
                    .execute(&workflow, &input, job, attempt, output, scope.clone())
                    .await?
            };
            let inference_ms = super::timing::elapsed(inference_started);
            let mut upload_config = self.config.clone();
            upload_config.control_url = self.media_control_url.clone();
            let mut result = super::comfyui::upload_artifacts(
                &upload_config,
                worker,
                session,
                token,
                job,
                attempt,
                artifacts,
            )
            .await?;
            let mut timing = json!({});
            if let Some(load_ms) = load_ms {
                timing["load_ms"] = json!(load_ms);
            }
            if let Some(inference_ms) = inference_ms {
                timing["inference_ms"] = json!(inference_ms);
            }
            result["_forest_timing"] = timing;
            Ok(result)
        };
        let result = tokio::select! {biased;_=cancel.cancelled()=>Err(anyhow::anyhow!("Attempt cancelled")),_ = lease_expired(&mut lease,deadline)=>Err(anyhow::anyhow!("Attempt lease/deadline expired")),result=operation=>result};
        drop(cleanup);
        if result.is_err() {
            self.stop().await;
        }
        result
    }
}

async fn probe(client: &reqwest::Client, port: u16, expected: &Path) -> Result<Option<String>> {
    let base = format!("http://127.0.0.1:{port}");
    let health = client
        .get(format!("{base}/health"))
        .timeout(Duration::from_secs(2))
        .send()
        .await;
    let Ok(health) = health else { return Ok(None) };
    if !health.status().is_success() {
        return Ok(None);
    }
    ensure!(
        bounded_json(health, 65536).await?["status"] == "ok",
        "Runtime health probe not ready"
    );
    let response = client
        .get(format!("{base}/v1/models"))
        .timeout(Duration::from_secs(2))
        .send()
        .await?;
    ensure!(response.status().is_success(), "Runtime model probe failed");
    let data = bounded_json(response, 65536).await?;
    let models = data["data"]
        .as_array()
        .context("Runtime model response malformed")?;
    ensure!(
        models.len() == 1
            && models[0]["id"]
                .as_str()
                .is_some_and(|id| Path::new(id) == expected
                    || Path::new(id) == expected.file_name().map(Path::new).unwrap_or(expected)),
        "Runtime served wrong model"
    );
    Ok(Some(
        models[0]["id"]
            .as_str()
            .context("Runtime model identity missing")?
            .to_owned(),
    ))
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.loaded_models.send_replace(json!([]));
        self.healthy.store(false, Ordering::Release);
        // Do not leave detached health monitors holding a supervisor Arc after
        // an in-flight operation is aborted during reconnect.
        for task in &self.log_tasks {
            task.abort();
        }
    }
}

pub async fn lease_expired(
    lease: &mut watch::Receiver<tokio::time::Instant>,
    deadline: tokio::time::Instant,
) {
    loop {
        let expires = (*lease.borrow_and_update()).min(deadline);
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(expires) => return,
            changed = lease.changed() => if changed.is_err() { return; },
        }
    }
}

pub async fn bounded_json(response: reqwest::Response, limit: usize) -> Result<Value> {
    use futures_util::StreamExt;
    ensure!(
        response
            .content_length()
            .is_none_or(|length| length <= limit as u64),
        "Runtime response too large"
    );
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        ensure!(
            bytes.len() + chunk.len() <= limit,
            "Runtime response too large"
        );
        bytes.extend_from_slice(&chunk);
    }
    Ok(serde_json::from_slice(&bytes)?)
}

struct EndpointOutputCleanup(std::path::PathBuf);
impl Drop for EndpointOutputCleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
