use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    pub worker_id: String,
    pub control_url: String,
    pub root: PathBuf,
    pub heartbeat_secs: u64,
    #[serde(default)]
    pub runtime_templates: RuntimeTemplates,
    #[serde(default)]
    pub llama: Option<LlamaConfig>,
    #[serde(default)]
    pub lifecycle: LifecycleConfig,
    #[serde(default)]
    pub comfyui: Option<ComfyUiConfig>,
    #[serde(default)]
    pub openai_compatible: Vec<super::endpoint_config::EndpointProfile>,
    #[serde(default)]
    pub command_profiles: Vec<super::command_config::CommandProfile>,
    #[serde(default)]
    pub lan_sync: Option<LanSyncConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LanSyncConfig {
    pub bind_addr: std::net::SocketAddr,
    pub advertised_addr: std::net::SocketAddr,
    pub certificate_path: PathBuf,
    pub private_key_path: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComfyUiConfig {
    pub runtime_version: String,
    pub python_sha256: String,
    pub main_sha256: String,
    pub extra_paths_sha256: String,
    pub workflows: Vec<ApprovedWorkflow>,
    pub runtime_files: Vec<RuntimeFile>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeFile {
    pub path: PathBuf,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovedWorkflow {
    pub model_id: String,
    pub version: String,
    pub manifest_sha256: String,
    pub workload: String,
    pub template: PathBuf,
    pub template_sha256: String,
    pub checkpoint: PathBuf,
    pub checkpoint_sha256: String,
    pub checkpoint_name: String,
    pub output_format: String,
    pub prompt_node: String,
    pub seed_node: String,
    pub seed_input: String,
    pub steps_node: String,
    pub width_node: String,
    pub height_node: String,
    pub checkpoint_node: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LifecycleConfig {
    pub repository_bases: Vec<String>,
    pub max_bytes_per_second: u64,
    pub max_storage_bytes: u64,
    #[serde(default)]
    pub storage_roots: std::collections::BTreeMap<String, PathBuf>,
}

impl Default for LifecycleConfig {
    fn default() -> Self {
        Self {
            repository_bases: Vec::new(),
            max_bytes_per_second: 16 * 1024 * 1024,
            max_storage_bytes: 1 << 40,
            storage_roots: std::collections::BTreeMap::from([(String::from("models"), PathBuf::from("models"))]),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LlamaConfig {
    pub executable: PathBuf,
    pub sha256: String,
    pub runtime_version: String,
    pub models: Vec<ApprovedModel>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovedModel {
    pub model_id: String,
    pub version: String,
    pub file: PathBuf,
    pub sha256: String,
    pub manifest_sha256: String,
    #[serde(default = "text_workload")]
    pub workload: String,
}

fn text_workload() -> String {
    "text".into()
}

pub fn validate_digest(digest: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        digest.len() == 64
            && digest
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()),
        "Expected lowercase SHA256"
    );
    Ok(())
}

pub fn relative_path(path: &Path) -> anyhow::Result<()> {
    anyhow::ensure!(
        !path.as_os_str().is_empty()
            && path
                .components()
                .all(|part| matches!(part, Component::Normal(_))),
        "Pinned path must be relative without traversal"
    );
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeTemplates {
    pub llama_port: u16,
    pub comfyui_port: u16,
    pub max_context: u32,
}

impl Default for RuntimeTemplates {
    fn default() -> Self {
        Self {
            llama_port: 8081,
            comfyui_port: 8188,
            max_context: 4096,
        }
    }
}

impl WorkerConfig {
    pub fn new(worker_id: &str, control_url: &str, root: PathBuf) -> anyhow::Result<Self> {
        let config = Self {
            worker_id: worker_id.into(),
            control_url: control_url.into(),
            root,
            heartbeat_secs: 5,
            runtime_templates: RuntimeTemplates::default(),
            llama: None,
            lifecycle: LifecycleConfig::default(),
            comfyui: None,
            openai_compatible: Vec::new(),
            command_profiles: Vec::new(),
            lan_sync: None,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        validate_worker_id(&self.worker_id)?;
        anyhow::ensure!(
            self.command_profiles.len() <= 128,
            "Too many command profiles"
        );
        let mut command_ids = std::collections::HashSet::new();
        for profile in &self.command_profiles {
            profile.validate()?;
            anyhow::ensure!(
                command_ids.insert(&profile.id),
                "Duplicate command profile ID"
            );
        }
        anyhow::ensure!(
            (1024..=1024 * 1024 * 1024).contains(&self.lifecycle.max_bytes_per_second)
                && self.lifecycle.max_storage_bytes > 0
                && self.lifecycle.max_storage_bytes <= crate::cluster::signing::MAX_PACKAGE_BYTES
                && self.lifecycle.repository_bases.len() <= 16,
            "Invalid lifecycle limits"
        );
        for base in &self.lifecycle.repository_bases {
            anyhow::ensure!(
                crate::cluster::signing::https_url(base)?.query().is_none(),
                "Repository base cannot contain credentials"
            );
        }
        anyhow::ensure!(self.lifecycle.storage_roots.len() <= 32, "Too many storage roots");
        let mut storage_paths: Vec<String> = Vec::new();
        for (alias, path) in &self.lifecycle.storage_roots {
            crate::cluster::signing::identity(alias)?;
            if path.is_absolute() { validate_root(path)?; } else { relative_path(path)?; }
            let resolved = self.root.join(path);
            reject_links(&resolved)?;
            let normalized = resolved.to_string_lossy().replace('\\', "/").trim_end_matches('/').to_ascii_lowercase();
            for protected in ["config", "state", "bin", "runtimes", "logs", "outputs", "staging"] {
                let protected = self.root.join(protected).to_string_lossy().replace('\\', "/").to_ascii_lowercase();
                anyhow::ensure!(!path_overlap(&normalized, &protected), "Storage root overlaps worker control files");
            }
            anyhow::ensure!(!storage_paths.iter().any(|other| path_overlap(other, &normalized)), "Storage roots cannot overlap");
            storage_paths.push(normalized);
        }
        let url = url::Url::parse(&self.control_url).context("Invalid control URL")?;
        if url.scheme() != "wss"
            || url.host_str().is_none()
            || !url.username().is_empty()
            || self
                .control_url
                .split_once("://")
                .map(|(_, tail)| tail.split('/').next().unwrap_or("").contains('@'))
                .unwrap_or(true)
            || url.query().is_some()
            || url.fragment().is_some()
            || self.control_url.chars().any(char::is_control)
        {
            bail!(
                "Control URL must be WSS without userinfo, query, fragment, or control characters"
            );
        }
        validate_root(&self.root)?;
        if let Some(lan) = &self.lan_sync {
            anyhow::ensure!(crate::cluster::packages::private_ip(lan.bind_addr.ip()), "LAN sync bind address must be private");
            anyhow::ensure!(crate::cluster::packages::private_ip(lan.advertised_addr.ip()), "LAN sync advertised address must be private");
            anyhow::ensure!(lan.bind_addr.port() >= 1024 && lan.advertised_addr.port() >= 1024, "LAN sync port must be unprivileged");
            relative_path(&lan.certificate_path)?;
            relative_path(&lan.private_key_path)?;
            anyhow::ensure!(lan.certificate_path.starts_with("config") && lan.private_key_path.starts_with("config"), "LAN sync credentials must live under config");
        }
        if self.heartbeat_secs != 5 {
            bail!("heartbeat_secs must be exactly 5");
        }
        if let Some(llama) = &self.llama {
            relative_path(&llama.executable)?;
            anyhow::ensure!(
                llama.executable.starts_with("runtimes/llama.cpp"),
                "Executable must live inside runtimes/llama.cpp"
            );
            validate_digest(&llama.sha256)?;
            anyhow::ensure!(
                !llama.runtime_version.is_empty()
                    && llama.runtime_version.len() <= 128
                    && llama.models.len() <= 128,
                "Invalid runtime configuration"
            );
            let mut identities = std::collections::HashSet::new();
            for model in &llama.models {
                anyhow::ensure!(
                    ["text", "embedding"].contains(&model.workload.as_str()),
                    "Unsupported llama.cpp workload"
                );
                relative_path(&model.file)?;
                anyhow::ensure!(
                    model.file.starts_with("models")
                        && model
                            .file
                            .extension()
                            .is_some_and(|extension| extension == "gguf"),
                    "Model must be a GGUF under models"
                );
                validate_digest(&model.sha256)?;
                validate_digest(&model.manifest_sha256)?;
                anyhow::ensure!(
                    !model.model_id.is_empty()
                        && model.model_id.len() <= 128
                        && !model.version.is_empty()
                        && model.version.len() <= 128
                        && identities.insert((&model.model_id, &model.version)),
                    "Invalid or duplicate model identity"
                );
            }
        }
        if let Some(comfy) = &self.comfyui {
            anyhow::ensure!(
                !comfy.runtime_version.is_empty()
                    && comfy.runtime_version.len() <= 128
                    && !comfy.workflows.is_empty()
                    && comfy.workflows.len() <= 128,
                "Invalid ComfyUI inventory"
            );
            for digest in [
                &comfy.python_sha256,
                &comfy.main_sha256,
                &comfy.extra_paths_sha256,
            ] {
                validate_digest(digest)?;
            }
            anyhow::ensure!(
                !comfy.runtime_files.is_empty() && comfy.runtime_files.len() <= 100_000,
                "Pinned ComfyUI runtime tree is required"
            );
            let mut paths = std::collections::HashSet::new();
            for file in &comfy.runtime_files {
                relative_path(&file.path)?;
                validate_digest(&file.sha256)?;
                anyhow::ensure!(
                    file.path.starts_with("runtimes/ComfyUI") && paths.insert(&file.path),
                    "Invalid runtime pin"
                );
            }
            let mut identities = std::collections::HashSet::new();
            for workflow in &comfy.workflows {
                anyhow::ensure!(
                    !workflow.model_id.is_empty()
                        && workflow.model_id.len() <= 128
                        && !workflow.version.is_empty()
                        && workflow.version.len() <= 128
                        && ["seed", "noise_seed"].contains(&workflow.seed_input.as_str()),
                    "Invalid workflow identity or seed binding"
                );
                anyhow::ensure!(
                    ["image", "video"].contains(&workflow.workload.as_str())
                        && identities.insert((&workflow.model_id, &workflow.version)),
                    "Invalid or duplicate ComfyUI workload identity"
                );
                validate_digest(&workflow.manifest_sha256)?;
                validate_digest(&workflow.template_sha256)?;
                validate_digest(&workflow.checkpoint_sha256)?;
                relative_path(&workflow.template)?;
                relative_path(&workflow.checkpoint)?;
                anyhow::ensure!(
                    workflow.template.starts_with("runtimes/ComfyUI/workflows")
                        && workflow
                            .template
                            .extension()
                            .is_some_and(|ext| ext == "json")
                        && workflow.checkpoint.starts_with("models")
                        && workflow
                            .checkpoint
                            .extension()
                            .is_some_and(|extension| extension == "safetensors"),
                    "ComfyUI files must be approved workflow JSON and safetensors under managed roots"
                );
                anyhow::ensure!(
                    ["png", "webp", "mp4", "webm"].contains(&workflow.output_format.as_str())
                        && ((workflow.workload == "image"
                            && ["png", "webp"].contains(&workflow.output_format.as_str()))
                            || (workflow.workload == "video"
                                && ["mp4", "webm"].contains(&workflow.output_format.as_str()))),
                    "Workflow output format does not match workload"
                );
                anyhow::ensure!(
                    [
                        &workflow.prompt_node,
                        &workflow.seed_node,
                        &workflow.steps_node,
                        &workflow.width_node,
                        &workflow.height_node,
                        &workflow.checkpoint_node
                    ]
                    .iter()
                    .all(|id| !id.is_empty()
                        && id.len() <= 32
                        && id.bytes().all(|byte| byte.is_ascii_alphanumeric())),
                    "Invalid workflow node ID"
                );
                anyhow::ensure!(
                    !workflow.checkpoint_name.is_empty()
                        && workflow.checkpoint_name.len() <= 240
                        && !workflow.checkpoint_name.contains(['/', '\\', ':'])
                        && !workflow.checkpoint_name.contains(".."),
                    "Invalid approved checkpoint name"
                );
            }
        }
        if self.runtime_templates.llama_port == 0
            || self.runtime_templates.comfyui_port == 0
            || self.runtime_templates.llama_port == self.runtime_templates.comfyui_port
            || self.runtime_templates.max_context == 0
        {
            bail!("Runtime ports must be distinct and nonzero; context must be nonzero");
        }
        anyhow::ensure!(
            self.openai_compatible.len() <= 128,
            "Too many endpoint profiles"
        );
        let mut endpoint_identities = std::collections::HashSet::new();
        let mut startup_identities = std::collections::HashSet::new();
        for profile in &self.openai_compatible {
            profile.validate()?;
            if let Some(startup) = &profile.startup {
                anyhow::ensure!(
                    startup_identities.insert(&startup.id),
                    "Endpoint startup identity can have only one owner"
                );
            }
            anyhow::ensure!(
                endpoint_identities.insert((&profile.model_id, &profile.version))
                    && self.llama.as_ref().is_none_or(|llama| !llama
                        .models
                        .iter()
                        .any(|model| model.model_id == profile.model_id
                            && model.version == profile.version))
                    && self.comfyui.as_ref().is_none_or(|comfy| !comfy
                        .workflows
                        .iter()
                        .any(|model| model.model_id == profile.model_id
                            && model.version == profile.version)),
                "Duplicate endpoint/model identity"
            );
        }
        Ok(())
    }

    pub fn load(path: &Path) -> anyhow::Result<Self> {
        Self::load_with_control_url(path, std::env::var_os("FOREST_CONTROL_URL"))
    }

    fn load_with_control_url(
        path: &Path,
        control_url: Option<std::ffi::OsString>,
    ) -> anyhow::Result<Self> {
        reject_links(path)?;
        let mut config: Self = serde_json::from_slice(&std::fs::read(path)?)?;
        if let Some(value) = control_url {
            config.control_url = value
                .into_string()
                .map_err(|_| anyhow::anyhow!("FOREST_CONTROL_URL must be Unicode"))?;
        }
        config.validate()?;
        let expected = config.root.join("config/worker.json");
        if std::fs::canonicalize(path)? != std::fs::canonicalize(expected)? {
            bail!("Configuration must live under its worker root");
        }
        Ok(config)
    }

    pub fn create_layout(&self) -> anyhow::Result<()> {
        self.validate()?;
        for directory in [
            "",
            "bin",
            "config",
            "runtimes",
            "runtimes/llama.cpp",
            "runtimes/ComfyUI",
            "models",
            "staging",
            "state",
            "outputs",
            "logs",
        ] {
            let path = self.root.join(directory);
            reject_links(&path)?;
            std::fs::create_dir_all(&path)?;
            super::secrets::restrict_access(&path)?;
        }
        Ok(())
    }

    pub fn startup_wrapper(&self) -> anyhow::Result<String> {
        self.validate()?;
        Ok("@echo off\r\nsetlocal DisableDelayedExpansion\r\n\"%SystemRoot%\\System32\\WindowsPowerShell\\v1.0\\powershell.exe\" -NoLogo -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"%~dp0start-worker.ps1\"\r\nexit /b %errorlevel%\r\n".into())
    }

    pub fn startup_logging_script(&self) -> anyhow::Result<String> {
        self.validate()?;
        Ok(r#"$ErrorActionPreference = 'Stop'
$logPath = Join-Path $PSScriptRoot 'logs\startup.log'
$archivePath = "$logPath.1"
$workerPath = Join-Path $PSScriptRoot 'bin\9r.exe'
$configPath = Join-Path $PSScriptRoot 'config\worker.json'
$handoffPath = Join-Path $PSScriptRoot 'state\worker-update-handoff.json'
$env:FOREST_WORKER_LAUNCHER_PROTOCOL = 'forest-update-v1'
$limit = 16MB
$encoding = [System.Text.UTF8Encoding]::new($false)
function Write-BoundedLogLine([string]$line) {
    $bytes = $encoding.GetByteCount($line + "`r`n")
    if ((Test-Path -LiteralPath $logPath) -and ((Get-Item -LiteralPath $logPath).Length + $bytes -gt $limit)) {
        $length = (Get-Item -LiteralPath $logPath).Length
        Remove-Item -LiteralPath $archivePath -Force -ErrorAction SilentlyContinue
        if ($length -le $limit) {
            Move-Item -LiteralPath $logPath -Destination $archivePath -Force
        } else {
            $source = [System.IO.File]::OpenRead($logPath)
            $archive = [System.IO.File]::Create($archivePath)
            try {
                $source.Position = $length - $limit
                $remaining = [long]$limit
                $buffer = [byte[]]::new(65536)
                while ($remaining -gt 0) {
                    $count = $source.Read($buffer, 0, [int][Math]::Min($buffer.Length, $remaining))
                    if ($count -eq 0) { break }
                    $archive.Write($buffer, 0, $count)
                    $remaining -= $count
                }
            } finally {
                $archive.Dispose()
                $source.Dispose()
            }
            Remove-Item -LiteralPath $logPath -Force
        }
    }
    [System.IO.File]::AppendAllText($logPath, $line + "`r`n", $encoding)
}
while ($true) {
    # Run replacement only while the native child is stopped. Keep this
    # launcher and its Scheduled Task alive under the original DPAPI identity.
    if (Test-Path -LiteralPath $handoffPath) {
        $handoffFile = Get-Item -LiteralPath $handoffPath -Force
        if ($handoffFile.Length -gt 4096 -or ($handoffFile.Attributes -band [System.IO.FileAttributes]::ReparsePoint)) { throw 'Invalid worker update handoff' }
        $handoff = [System.IO.File]::ReadAllText($handoffPath) | ConvertFrom-Json
        if ($handoff.operation_id -isnot [string] -or $handoff.operation_id -cnotmatch '^[A-Za-z0-9_.-]{1,128}$' -or $handoff.operation_id.EndsWith('.')) { throw 'Invalid worker update identity' }
        $helperPath = Join-Path $PSScriptRoot ('state\worker-update-' + $handoff.operation_id + '.ps1')
        $helperFile = Get-Item -LiteralPath $helperPath -Force
        if ($helperFile.Length -gt 32768 -or ($helperFile.Attributes -band [System.IO.FileAttributes]::ReparsePoint)) { throw 'Invalid worker update helper' }
        $ErrorActionPreference = 'Continue'
        try {
            & "$env:SystemRoot\System32\WindowsPowerShell\v1.0\powershell.exe" -NoLogo -NoProfile -NonInteractive -ExecutionPolicy Bypass -File $helperPath 2>&1 | ForEach-Object { Write-BoundedLogLine '[update output redacted]' }
            $helperExit = $LASTEXITCODE
        } finally {
            $ErrorActionPreference = 'Stop'
        }
        if (Test-Path -LiteralPath $handoffPath) { throw 'Worker update helper did not finish; preserving recovery state' }
        Write-BoundedLogLine "Worker update handoff exited code $helperExit"
    }
    $ErrorActionPreference = 'Continue'
    try {
        & $workerPath worker run --config $configPath 2>&1 | ForEach-Object { Write-BoundedLogLine '[worker output redacted]' }
        $workerExit = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = 'Stop'
    }
    if (Test-Path -LiteralPath $handoffPath) { continue }
    Write-BoundedLogLine "Worker exited code $workerExit; retry in 60 seconds"
    Start-Sleep -Seconds 60
}
"#.into())
    }
}

fn path_overlap(left: &str, right: &str) -> bool {
    left == right || left.starts_with(&format!("{right}/")) || right.starts_with(&format!("{left}/"))
}

pub fn validate_worker_id(id: &str) -> anyhow::Result<()> {
    if !(1..=64).contains(&id.len())
        || !id.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        || !id
            .bytes()
            .all(|value| value.is_ascii_alphanumeric() || matches!(value, b'_' | b'-'))
    {
        bail!(
            "Worker ID must contain 1-64 ASCII letters, digits, underscores or hyphens and start with a letter or digit"
        );
    }
    Ok(())
}

pub fn default_root() -> anyhow::Result<PathBuf> {
    #[cfg(windows)]
    let base = std::env::var_os("LOCALAPPDATA").map(PathBuf::from);
    #[cfg(not(windows))]
    let base = std::env::var_os("HOME").map(|value| PathBuf::from(value).join(".local/share"));
    Ok(base
        .context("Cannot find worker data directory; provide --root")?
        .join("AI-Cluster"))
}

pub fn validate_root(root: &Path) -> anyhow::Result<()> {
    let text = root.to_str().context("Worker root must be Unicode")?;
    if text
        .chars()
        .any(|value| value.is_control() || matches!(value, '%' | '"'))
        || !root.is_absolute()
        || root.parent().is_none()
        || root
            .components()
            .any(|part| matches!(part, Component::ParentDir | Component::CurDir))
    {
        bail!(
            "Unsafe worker root: use an absolute data directory without traversal, %, quotes, or controls"
        );
    }
    #[cfg(windows)]
    validate_windows_root(
        text,
        &std::env::var("USERPROFILE").context("USERPROFILE is required")?,
    )?;
    #[cfg(unix)]
    {
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .context("HOME is required")?;
        let service_state = is_service_state_root(root, &home);
        if service_state {
            validate_private_service_state(&home)?;
        }
        if root.parent() == Some(Path::new("/"))
            || [
                "/etc", "/usr", "/bin", "/sbin", "/dev", "/proc", "/sys", "/boot", "/lib",
                "/lib64", "/root", "/var", "/run", "/opt",
            ]
            .iter()
            .any(|base| root.starts_with(base) && !(*base == "/var" && service_state))
        {
            bail!("Worker root cannot be a system directory");
        }
        if root == home && !service_state {
            bail!("Use a dedicated worker directory inside the profile");
        }
        if ["/home", "/Users"]
            .iter()
            .any(|base| root.starts_with(base))
            && !root.starts_with(&home)
        {
            bail!("Worker root cannot be in another user's profile");
        }
    }
    reject_links(root)
}

#[cfg(unix)]
fn is_service_state_root(root: &Path, home: &Path) -> bool {
    home.parent() == Some(Path::new("/var/lib")) && root.starts_with(home)
}

#[cfg(unix)]
fn validate_private_service_state(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::MetadataExt;
    reject_links(path)?;
    let metadata =
        std::fs::symlink_metadata(path).context("Service state directory must already exist")?;
    anyhow::ensure!(
        metadata.is_dir()
            && metadata.uid() == unsafe { libc::geteuid() }
            && metadata.mode() & 0o077 == 0,
        "Service state directory must be owned by the worker account and private (0700)"
    );
    Ok(())
}

pub fn validate_windows_root(root: &str, profile: &str) -> anyhow::Result<()> {
    let normalized = root.replace('/', "\\").to_ascii_lowercase();
    let profile = profile.replace('/', "\\").to_ascii_lowercase();
    let parts: Vec<_> = normalized.split('\\').collect();
    if normalized
        .chars()
        .any(|value| value.is_control() || matches!(value, '%' | '"'))
        || parts.len() < 2
        || parts[0].len() != 2
        || !parts[0].as_bytes()[0].is_ascii_alphabetic()
        || !parts[0].ends_with(':')
        || parts[1..].iter().all(|part| part.is_empty())
        || parts[1..]
            .iter()
            .any(|part| part.is_empty() || part.ends_with(['.', ' ']) || part.contains(':'))
        || parts[1..].iter().any(|part| {
            let name = part.split('.').next().unwrap_or("");
            matches!(name, "con" | "prn" | "aux" | "nul")
                || (name.len() == 4
                    && (name.starts_with("com") || name.starts_with("lpt"))
                    && matches!(name.as_bytes()[3], b'1'..=b'9'))
        })
        || parts.iter().any(|part| {
            matches!(
                *part,
                "." | ".."
                    | "windows"
                    | "program files"
                    | "program files (x86)"
                    | "programdata"
                    | "recovery"
                    | "$recycle.bin"
                    | "system volume information"
            )
        })
    {
        bail!("Unsafe Windows worker data directory");
    }
    if parts.get(1) == Some(&"users") && !normalized.starts_with(&(profile + "\\")) {
        bail!("Worker root cannot be another profile or the profile root");
    }
    Ok(())
}

pub fn reject_links(path: &Path) -> anyhow::Result<()> {
    for ancestor in path.ancestors() {
        match std::fs::symlink_metadata(ancestor) {
            Ok(metadata) => {
                let is_link = metadata.file_type().is_symlink();
                #[cfg(windows)]
                let is_link = {
                    use std::os::windows::fs::MetadataExt;
                    is_link || metadata.file_attributes() & 0x400 != 0
                };
                if is_link {
                    bail!("Worker paths cannot contain symlinks or reparse points");
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{WorkerConfig, validate_worker_id};

    #[test]
    fn startup_id_has_one_local_owner_across_endpoint_profiles() {
        let mut config = WorkerConfig::new(
            "worker1",
            "wss://master.example/ws/v1/workers",
            std::env::temp_dir().join(format!(
                "forest-startup-owner-{}",
                crate::cluster::protocol::identifier()
            )),
        )
        .unwrap();
        let profile = |model: &str| {
            serde_json::from_value(serde_json::json!({
            "model_id":model,"version":"v1","upstream_model":"fixture","base_url":"http://127.0.0.1:8089/v1",
            "credential_file":"config/endpoint.token","capabilities":["chat"],"concurrency":1,"resource_class":"endpoint","manifest_sha256":"a".repeat(64),
            "startup":{"id":"fixture-owner","executable":"/bin/sh","executable_sha256":"b".repeat(64),"arguments":["-c","sleep 1"],"working_directory":"/tmp","environment":{}}
        })).unwrap()
        };
        config.openai_compatible = vec![profile("one"), profile("two")];
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("only one owner")
        );
    }

    #[test]
    fn command_windows_startup_wrapper_restarts_exact_child_with_bounded_delay() {
        let config = WorkerConfig::new(
            "worker1",
            "wss://master.example/ws/v1/workers",
            std::env::temp_dir().join("forest-wrapper-test"),
        )
        .unwrap();
        let script = config.startup_wrapper().unwrap();
        assert!(script.contains("-File \"%~dp0start-worker.ps1\""));
        let log = config.startup_logging_script().unwrap();
        assert!(log.contains("& $workerPath worker run --config $configPath"));
        assert!(
            log.contains("$ErrorActionPreference = 'Continue'\n    try {\n        & $workerPath")
        );
        assert!(log.contains(
            "$workerExit = $LASTEXITCODE\n    } finally {\n        $ErrorActionPreference = 'Stop'"
        ));
        assert!(log.contains("$limit = 16MB"));
        assert!(log.contains("'[worker output redacted]'"));
        assert!(log.contains("Move-Item -LiteralPath $logPath -Destination $archivePath"));
        assert!(log.contains("$source.Position = $length - $limit"));
        assert!(log.contains("Start-Sleep -Seconds 60"));
    }

    #[cfg(unix)]
    #[test]
    fn service_state_requires_existing_owned_private_directory_without_links() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let root = std::env::temp_dir().join(format!(
            "forest-state-{}",
            crate::cluster::protocol::identifier()
        ));
        let home = std::path::Path::new("/var/lib/forest-service");
        for path in ["/var/lib/forest-service", "/var/lib/forest-service/worker"] {
            assert!(super::is_service_state_root(
                std::path::Path::new(path),
                home
            ));
        }
        for path in ["/var/lib", "/var/lib/dpkg", "/var/lib/forest-service-other"] {
            assert!(!super::is_service_state_root(
                std::path::Path::new(path),
                home
            ));
        }
        assert!(!super::is_service_state_root(
            home,
            std::path::Path::new("/var/lib")
        ));
        assert!(!super::is_service_state_root(
            home,
            std::path::Path::new("/home/service")
        ));
        assert!(super::validate_private_service_state(&root).is_err());
        std::fs::create_dir(&root).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(super::validate_private_service_state(&root).is_ok());
        for mode in [0o750, 0o707, 0o777] {
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(mode)).unwrap();
            assert!(super::validate_private_service_state(&root).is_err());
        }
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        let linked = root.join("linked");
        symlink(&root, &linked).unwrap();
        assert!(super::validate_private_service_state(&linked).is_err());
        let file = root.join("file");
        std::fs::write(&file, b"file").unwrap();
        assert!(super::validate_private_service_state(&file).is_err());
        for path in [
            "/var",
            "/var/lib",
            "/var/lib/dpkg",
            "/var/log/worker",
            "/etc/forest",
            "/var/lib/../worker",
        ] {
            assert!(
                super::validate_root(std::path::Path::new(path)).is_err(),
                "{path}"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn worker_ids_are_portable_and_not_limited_to_the_original_fleet() {
        for id in [
            "PC01",
            "PC14",
            "worker_15",
            "node-02",
            "a",
            &format!("x{}", "y".repeat(63)),
        ] {
            assert!(validate_worker_id(id).is_ok(), "{id}");
        }
        for id in [
            "",
            "_node",
            "-node",
            ".node",
            "has space",
            "node.name",
            "naïve",
            &"a".repeat(65),
        ] {
            assert!(validate_worker_id(id).is_err(), "{id}");
        }
    }

    #[test]
    fn runtime_control_url_override_is_validated_and_keeps_json_default() {
        let root = std::env::temp_dir().join(format!(
            "forest-url-{}",
            crate::cluster::protocol::identifier()
        ));
        let config = WorkerConfig::new(
            "worker_15",
            "wss://original.example/ws/v1/workers",
            root.clone(),
        )
        .unwrap();
        config.create_layout().unwrap();
        let path = root.join("config/worker.json");
        std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();

        let default = WorkerConfig::load_with_control_url(&path, None).unwrap();
        assert_eq!(default.control_url, "wss://original.example/ws/v1/workers");
        let overridden = WorkerConfig::load_with_control_url(
            &path,
            Some("wss://stable.example/ws/v1/workers".into()),
        )
        .unwrap();
        assert_eq!(overridden.control_url, "wss://stable.example/ws/v1/workers");
        for invalid in [
            "ws://stable.example/workers",
            "wss://user@stable.example/workers",
            "wss://stable.example/workers?token=secret",
        ] {
            assert!(
                WorkerConfig::load_with_control_url(&path, Some(invalid.into())).is_err(),
                "{invalid}"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}
