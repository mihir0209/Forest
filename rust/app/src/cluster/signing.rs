use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

pub const MAX_MANIFEST_BYTES: usize = 65536;
pub const MAX_PACKAGE_BYTES: u64 = 1 << 40;

pub fn canonical<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    fn sorted(value: Value) -> Value {
        match value {
            Value::Object(values) => Value::Object(
                values
                    .into_iter()
                    .map(|(key, value)| (key, sorted(value)))
                    .collect::<BTreeMap<_, _>>()
                    .into_iter()
                    .collect(),
            ),
            Value::Array(values) => Value::Array(values.into_iter().map(sorted).collect()),
            value => value,
        }
    }
    Ok(serde_json::to_vec(&sorted(serde_json::to_value(value)?))?)
}

pub fn sha256(bytes: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub fn identity(value: &str) -> Result<()> {
    ensure!(
        !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
            && !matches!(value, "." | "..")
            && !value.ends_with('.'),
        "Invalid lifecycle identity"
    );
    safe_path(value)
}

pub fn safe_path(value: &str) -> Result<()> {
    ensure!(
        !value.is_empty() && value.len() <= 240 && value.is_ascii(),
        "Invalid artifact path"
    );
    for part in value.split('/') {
        ensure!(
            !part.is_empty()
                && part != "."
                && part != ".."
                && !part.ends_with(['.', ' '])
                && part
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')),
            "Unsafe artifact path"
        );
        let stem = part
            .split('.')
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase();
        ensure!(
            !["CON", "PRN", "AUX", "NUL", "CLOCK$"].contains(&stem.as_str())
                && !(stem.len() == 4
                    && (stem.starts_with("COM") || stem.starts_with("LPT"))
                    && stem.as_bytes()[3].is_ascii_digit()),
            "Reserved artifact path"
        );
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelFile {
    pub path: String,
    pub bytes: u64,
    pub sha256: String,
    pub source_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointMetadata {
    pub profile_sha256: String,
    pub upstream_model: String,
    pub response_models: Vec<String>,
    pub capabilities: Vec<String>,
    pub concurrency: u16,
    pub resource_class: String,
}

impl EndpointMetadata {
    pub fn supports(&self, workload: &str) -> bool {
        let capability = match workload {
            "text" => "chat",
            "embedding" => "embedding",
            "image" => "image-generation",
            "video" => "video-generation",
            "audio" => "audio-speech",
            _ => return false,
        };
        self.capabilities.iter().any(|value| value == capability)
    }

    pub fn validate(&self) -> Result<()> {
        crate::worker::config::validate_digest(&self.profile_sha256)?;
        let model_identity = |value: &str| {
            !value.is_empty()
                && value.len() <= 256
                && !value.contains('*')
                && !value
                    .chars()
                    .any(|character| character.is_control() || character.is_whitespace())
        };
        ensure!(
            model_identity(&self.upstream_model)
                && (1..=16).contains(&self.response_models.len())
                && self
                    .response_models
                    .iter()
                    .all(|value| model_identity(value)),
            "Invalid exact endpoint model identity"
        );
        let aliases: HashSet<_> = self.response_models.iter().collect();
        let capabilities: HashSet<_> = self.capabilities.iter().map(String::as_str).collect();
        ensure!(
            aliases.len() == self.response_models.len()
                && capabilities.len() == self.capabilities.len()
                && !capabilities.is_empty()
                && capabilities.iter().all(|value| [
                    "chat",
                    "chat-stream",
                    "embedding",
                    "image-generation",
                    "video-generation",
                    "audio-speech"
                ]
                .contains(value))
                && (!capabilities.contains("chat-stream") || capabilities.contains("chat"))
                && self.concurrency == 1
                && self.resource_class == "endpoint",
            "Endpoint requires explicit supported capabilities and exactly one non-GPU slot"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub model_id: String,
    pub version: String,
    pub workload: String,
    pub runtime: String,
    pub runtime_version: String,
    pub min_vram_mb: u64,
    pub min_disk_bytes: u64,
    #[serde(
        default,
        deserialize_with = "profile_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub execution_vram_mb: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint_profile: Option<EndpointMetadata>,
    pub files: Vec<ModelFile>,
}

fn profile_value<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Value>, D::Error> {
    Ok(Some(Value::deserialize(deserializer)?))
}

impl Manifest {
    pub fn validate(&self) -> Result<()> {
        identity(&self.model_id)?;
        identity(&self.version)?;
        identity(&self.runtime_version)?;
        ensure!(
            self.min_vram_mb <= 1_048_576 && self.min_disk_bytes <= MAX_PACKAGE_BYTES,
            "Invalid model resource profile"
        );
        if self.runtime == "openai-compatible" {
            ensure!(
                ["text", "embedding", "image", "video", "audio"].contains(&self.workload.as_str())
                    && self.runtime_version == crate::worker::endpoint_config::RUNTIME_VERSION
                    && self.min_vram_mb == 0
                    && self.min_disk_bytes == 0
                    && self.execution_vram_mb.is_none()
                    && self.files.is_empty(),
                "Endpoint manifests require an approved workload, no weight artifacts, and non-GPU resources"
            );
            let metadata = self
                .endpoint_profile
                .as_ref()
                .context("Endpoint metadata required")?;
            metadata.validate()?;
            ensure!(
                metadata.supports(&self.workload),
                "Endpoint primary workload lacks signed capability"
            );
            ensure!(
                canonical(self)?.len() <= MAX_MANIFEST_BYTES,
                "Manifest too large"
            );
            return Ok(());
        }
        ensure!(
            self.endpoint_profile.is_none() && self.min_vram_mb > 0,
            "GPU profiles require positive VRAM and cannot claim endpoint resources"
        );
        super::scheduler::execution_vram(&serde_json::to_value(self)?, self.min_vram_mb as i64)?;
        ensure!(
            (1..=128).contains(&self.files.len()),
            "Invalid manifest file count"
        );
        ensure!(
            matches!(
                (self.runtime.as_str(), self.workload.as_str()),
                ("llama.cpp", "text" | "embedding") | ("comfyui", "image" | "video")
            ),
            "Unapproved runtime profile"
        );
        ensure!(
            self.workload != "embedding" || self.files.len() == 1,
            "Embedding profile requires one dedicated GGUF"
        );
        let mut paths = HashSet::new();
        let mut total = 0u64;
        for file in &self.files {
            safe_path(&file.path)?;
            identity(&file.source_id)?;
            crate::worker::config::validate_digest(&file.sha256)?;
            ensure!(
                file.bytes > 0 && file.bytes <= MAX_PACKAGE_BYTES,
                "Invalid artifact size"
            );
            total = total
                .checked_add(file.bytes)
                .context("Package size overflow")?;
            let lower = file.path.to_ascii_lowercase();
            ensure!(
                !lower.ends_with(".manifest.json") && paths.insert(lower.clone()),
                "Duplicate artifact path"
            );
            let extension = lower.rsplit('.').next().unwrap_or_default();
            ensure!(
                match self.runtime.as_str() {
                    "llama.cpp" => extension == "gguf",
                    "comfyui" => ["safetensors", "json", "gguf"].contains(&extension),
                    _ => false,
                },
                "Unapproved executable, pickle or archive artifact"
            );
        }
        for path in &paths {
            ensure!(
                !paths
                    .iter()
                    .any(|other| other != path && other.starts_with(&format!("{path}/"))),
                "Colliding artifact paths"
            );
        }
        ensure!(
            total <= self.min_disk_bytes && total <= MAX_PACKAGE_BYTES,
            "Manifest storage reservation too small"
        );
        ensure!(
            canonical(self)?.len() <= MAX_MANIFEST_BYTES,
            "Manifest too large"
        );
        Ok(())
    }

    pub fn digest(&self) -> Result<String> {
        Ok(sha256(&canonical(self)?))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignedManifest {
    pub manifest: Manifest,
    pub signature_b64: String,
}

impl SignedManifest {
    pub fn verify(&self, key: &[u8]) -> Result<()> {
        verify(key, &canonical(&self.manifest)?, &self.signature_b64)?;
        self.manifest.validate()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Action {
    InstallModel,
    SwitchModel,
    UnloadModel,
    DeleteModel,
    RestartModel,
    Drain,
    Resume,
    RestartAgent,
    UpdateAgent,
    GetStatus,
    ExecuteCommand,
    FetchPackage,
    SyncPackage,
}

impl Action {
    pub fn name(self) -> &'static str {
        match self {
            Self::InstallModel => "INSTALL_MODEL",
            Self::SwitchModel => "SWITCH_MODEL",
            Self::UnloadModel => "UNLOAD_MODEL",
            Self::DeleteModel => "DELETE_MODEL",
            Self::RestartModel => "RESTART_MODEL",
            Self::Drain => "DRAIN",
            Self::Resume => "RESUME",
            Self::RestartAgent => "RESTART_AGENT",
            Self::UpdateAgent => "UPDATE_AGENT",
            Self::GetStatus => "GET_STATUS",
            Self::ExecuteCommand => "EXECUTE_COMMAND",
            Self::FetchPackage => "FETCH_PACKAGE",
            Self::SyncPackage => "SYNC_PACKAGE",
        }
    }
    pub fn needs_model(self) -> bool {
        matches!(
            self,
            Self::InstallModel
                | Self::SwitchModel
                | Self::UnloadModel
                | Self::DeleteModel
                | Self::RestartModel
        )
    }
    pub fn destructive(self) -> bool {
        self != Self::GetStatus
    }
}

pub const WINDOWS_RELEASE_MANIFEST: &str = "release_manifest";
pub const WINDOWS_RELEASE_SIGNATURE: &str = "release_signature";
pub const WINDOWS_RELEASE_BINARY: &str = "release_binary";

/// Validate and canonicalize the master-controlled worker release directory.
/// Capabilities must never contain query strings, credentials, or fragments.
pub fn worker_release_base(text: &str) -> Result<url::Url> {
    let base = https_url(text)?;
    ensure!(
        base.query().is_none() && base.fragment().is_none() && !base.path().contains('%'),
        "Worker release base must not contain query, fragment, or encoded path"
    );
    Ok(base)
}

pub fn worker_release_sources(base: &url::Url, expires_at: i64) -> BTreeMap<String, SourceGrant> {
    let directory = format!("{}/", base.as_str().trim_end_matches('/'));
    [
        (WINDOWS_RELEASE_MANIFEST, "release.json"),
        (WINDOWS_RELEASE_SIGNATURE, "release.json.sig"),
        (WINDOWS_RELEASE_BINARY, "9r-windows-x64.exe"),
    ]
    .into_iter()
    .map(|(id, file)| {
        (
            id.to_owned(),
            SourceGrant {
                url: format!("{directory}{file}"),
                expires_at,
            },
        )
    })
    .collect()
}

fn validate_worker_release_sources(sources: &BTreeMap<String, SourceGrant>) -> Result<()> {
    ensure!(
        sources.len() == 3,
        "Worker update requires exactly three release sources"
    );
    let files = [
        (WINDOWS_RELEASE_MANIFEST, "release.json"),
        (WINDOWS_RELEASE_SIGNATURE, "release.json.sig"),
        (WINDOWS_RELEASE_BINARY, "9r-windows-x64.exe"),
    ];
    let mut directory: Option<url::Url> = None;
    for (id, filename) in files {
        let grant = sources.get(id).context("Missing worker release source")?;
        let url = https_url(&grant.url)?;
        ensure!(
            url.query().is_none(),
            "Worker release source cannot contain a query"
        );
        ensure!(
            url.path().ends_with(&format!("/{filename}")),
            "Unexpected worker release artifact"
        );
        let parent = url.join("./")?;
        if let Some(expected) = &directory {
            ensure!(
                parent == *expected,
                "Worker release sources must share one directory"
            );
        } else {
            directory = Some(parent);
        }
    }
    ensure!(
        sources
            .keys()
            .all(|key| files.iter().any(|(id, _)| key.as_str() == *id)),
        "Unexpected worker release source"
    );
    Ok(())
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceGrant {
    pub url: String,
    pub expires_at: i64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Operation {
    pub operation_id: String,
    pub target_worker_id: String,
    pub action: Action,
    pub manifest_sha256: String,
    pub issued_at: i64,
    pub expires_at: i64,
    pub nonce: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest: Option<SignedManifest>,
    #[serde(default)]
    pub sources: BTreeMap<String, SourceGrant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<crate::worker::command_config::SignedCommand>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer: Option<super::packages::Transfer>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignedOperation {
    pub operation: Operation,
    pub signature_b64: String,
}

impl SignedOperation {
    pub fn verify(&self, key: &[u8], worker: &str, now: i64) -> Result<()> {
        verify(key, &canonical(&self.operation)?, &self.signature_b64)?;
        let operation = &self.operation;
        identity(&operation.operation_id)?;
        identity(&operation.nonce)?;
        crate::worker::config::validate_worker_id(&operation.target_worker_id)?;
        ensure!(
            operation.target_worker_id == worker,
            "Signed operation target mismatch"
        );
        ensure!(
            operation.issued_at <= now
                && operation.expires_at > now
                && operation.expires_at > operation.issued_at
                && operation.expires_at - operation.issued_at <= 86400,
            "Signed operation expired or future dated"
        );
        if operation.action.needs_model() {
            identity(
                operation
                    .model_id
                    .as_deref()
                    .context("Missing signed model")?,
            )?;
            identity(
                operation
                    .version
                    .as_deref()
                    .context("Missing signed version")?,
            )?;
            crate::worker::config::validate_digest(&operation.manifest_sha256)?;
            let signed = operation
                .manifest
                .as_ref()
                .context("Missing signed manifest")?;
            signed.verify(key)?;
            ensure!(
                operation.model_id.as_deref() == Some(&signed.manifest.model_id)
                    && operation.version.as_deref() == Some(&signed.manifest.version)
                    && operation.manifest_sha256 == signed.manifest.digest()?,
                "Signed manifest identity mismatch"
            );
        } else {
            ensure!(
                operation.model_id.is_none()
                    && operation.version.is_none()
                    && operation.manifest.is_none()
                    && operation.manifest_sha256.is_empty(),
                "Unexpected model in control operation"
            );
        }
        if operation.action == Action::ExecuteCommand {
            let command = operation
                .command
                .as_ref()
                .context("Missing signed command profile")?;
            command.input.validate()?;
            crate::worker::config::validate_digest(&command.profile_sha256)?;
        } else {
            ensure!(operation.command.is_none(), "Unexpected command parameters");
        }
        if matches!(operation.action, Action::FetchPackage | Action::SyncPackage) {
            let transfer = operation.transfer.as_ref().context("Missing signed package transfer")?;
            transfer.validate()?;
            ensure!((operation.action == Action::SyncPackage) == transfer.source.is_some()
                && operation.expires_at-operation.issued_at <= 3600, "Transfer type or expiry mismatch");
            if let Some(source) = &transfer.source { ensure!(source.worker_id != worker, "Self sync rejected"); }
        } else { ensure!(operation.transfer.is_none(), "Unexpected package transfer"); }
        if operation.action == Action::InstallModel {
            let manifest = &operation
                .manifest
                .as_ref()
                .context("Missing manifest")?
                .manifest;
            let expected: HashSet<&str> = manifest
                .files
                .iter()
                .map(|file| file.source_id.as_str())
                .collect();
            ensure!(
                operation.sources.len() <= 128
                    && expected.len() == operation.sources.len()
                    && expected
                        .iter()
                        .all(|source| operation.sources.contains_key(*source)),
                "Artifact authorizations must match the manifest sources exactly"
            );
        } else if operation.action == Action::FetchPackage {
            let transfer = operation.transfer.as_ref().context("Missing transfer")?;
            let expected: HashSet<String> = transfer.recipe.files.iter().map(|file| super::packages::file_source_id(&file.path)).collect();
            ensure!(operation.sources.len() == expected.len() && expected.iter().all(|source| operation.sources.contains_key(source)), "Package sources must match recipe files");
            for file in &transfer.recipe.files {
                ensure!(operation.sources[&super::packages::file_source_id(&file.path)].url == file.url, "Package source differs from recipe");
            }
        } else if operation.action == Action::SyncPackage {
            ensure!(operation.sources.is_empty(), "LAN sync cannot carry provider artifact grants");
        } else if operation.action == Action::UpdateAgent {
            validate_worker_release_sources(&operation.sources)?;
        } else {
            ensure!(operation.sources.is_empty(), "Unexpected artifact grants");
        }
        for (source, grant) in &operation.sources {
            identity(source)?;
            ensure!(
                grant.expires_at > now
                    && grant.expires_at == operation.expires_at
                    && grant.expires_at - now <= 3600,
                "Artifact authorization must cover exactly the bounded operation lifetime"
            );
            https_url(&grant.url)?;
        }
        ensure!(
            canonical(self)?.len() <= 240_000,
            "Signed operation too large"
        );
        Ok(())
    }
}

pub fn https_url(text: &str) -> Result<url::Url> {
    ensure!(
        text.len() <= 8192 && !text.chars().any(char::is_control) && !text.contains('\\'),
        "Invalid artifact authorization"
    );
    let url =
        url::Url::parse(text).map_err(|_| anyhow::anyhow!("Invalid artifact authorization"))?;
    ensure!(
        url.scheme() == "https"
            && url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "Artifact source must be HTTPS without credentials or fragment"
    );
    let path = url.path().to_ascii_lowercase();
    ensure!(
        !["%2e", "%2f", "%5c", "%00"]
            .iter()
            .any(|escape| path.contains(escape)),
        "Encoded artifact path separators rejected"
    );
    Ok(url)
}

pub fn approved_url(text: &str, bases: &[String]) -> Result<url::Url> {
    let url = https_url(text)?;
    ensure!(
        bases.iter().any(
            |base| https_url(base).is_ok_and(|base| base.query().is_none()
                && base.origin() == url.origin()
                && (url.path() == base.path()
                    || url
                        .path()
                        .starts_with(&format!("{}/", base.path().trim_end_matches('/')))))
        ),
        "Artifact repository not approved"
    );
    Ok(url)
}

pub fn decode_key(text: &str, private: bool) -> Result<Vec<u8>> {
    let label = if private { "PRIVATE KEY" } else { "PUBLIC KEY" };
    let trimmed = text.trim();
    let encoded = if trimmed.starts_with("-----BEGIN ") {
        trimmed
            .strip_prefix(&format!("-----BEGIN {label}-----"))
            .and_then(|text| text.strip_suffix(&format!("-----END {label}-----")))
            .context("Unexpected signing key format")?
            .chars()
            .filter(|character| !character.is_whitespace())
            .collect::<String>()
    } else {
        trimmed.to_owned()
    };
    let decoded = STANDARD
        .decode(encoded)
        .map_err(|_| anyhow::anyhow!("Invalid signing key encoding"))?;
    if private {
        return Ok(decoded);
    }
    if decoded.len() == 32 {
        return Ok(decoded);
    }
    ensure!(
        decoded.len() == 44
            && decoded.starts_with(&[
                0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00
            ]),
        "Expected Ed25519 SPKI public key"
    );
    Ok(decoded[12..].to_vec())
}

pub fn verify(key: &[u8], bytes: &[u8], signature: &str) -> Result<()> {
    let signature = STANDARD
        .decode(signature)
        .map_err(|_| anyhow::anyhow!("Invalid Ed25519 signature"))?;
    ensure!(
        key.len() == 32 && signature.len() == 64,
        "Invalid Ed25519 key or signature length"
    );
    UnparsedPublicKey::new(&ED25519, key)
        .verify(bytes, &signature)
        .map_err(|_| anyhow::anyhow!("Ed25519 signature verification failed"))
}

pub struct SigningService {
    key: Option<Ed25519KeyPair>,
    pub public_key: Vec<u8>,
    pub repository_bases: Vec<String>,
    worker_release_base: Option<url::Url>,
}

impl SigningService {
    pub fn new(
        private: Option<&str>,
        public: Option<&str>,
        repository_bases: Vec<String>,
    ) -> Result<Self> {
        let key = private
            .map(|text| {
                decode_key(text, true).and_then(|bytes| {
                    Ed25519KeyPair::from_pkcs8(&bytes)
                        .map_err(|_| anyhow::anyhow!("Invalid Ed25519 PKCS8 private key"))
                })
            })
            .transpose()?;
        let public_key = match (public, &key) {
            (Some(text), _) => decode_key(text, false)?,
            (None, Some(key)) => key.public_key().as_ref().to_vec(),
            _ => anyhow::bail!("Signing service unavailable: configure pinned public key"),
        };
        ensure!(
            key.as_ref()
                .is_none_or(|key| key.public_key().as_ref() == public_key),
            "Signing key pair mismatch"
        );
        for base in &repository_bases {
            ensure!(
                https_url(base)?.query().is_none(),
                "Repository base cannot contain a capability"
            );
        }
        Ok(Self {
            key,
            public_key,
            repository_bases,
            worker_release_base: None,
        })
    }

    pub fn from_env() -> Result<Self> {
        let service = Self::new(
            std::env::var("WORKER_SIGNING_PRIVATE_KEY").ok().as_deref(),
            std::env::var("WORKER_SIGNING_PUBLIC_KEY").ok().as_deref(),
            std::env::var("MODEL_REPO_BASE_URL")
                .ok()
                .into_iter()
                .collect(),
        )?;
        Ok(service.with_optional_worker_release_base(
            std::env::var("WORKER_RELEASE_BASE_URL").ok().as_deref(),
        ))
    }

    fn with_optional_worker_release_base(mut self, value: Option<&str>) -> Self {
        self.worker_release_base = value.and_then(|value| match worker_release_base(value) {
            Ok(base) => Some(base),
            Err(_) => {
                tracing::warn!("Invalid WORKER_RELEASE_BASE_URL; worker updates are unavailable");
                None
            }
        });
        self
    }

    pub fn worker_release_sources(&self, expires_at: i64) -> Result<BTreeMap<String, SourceGrant>> {
        ensure!(self.key.is_some(), "Worker updates require a master signing key");
        let base = self
            .worker_release_base
            .as_ref()
            .context("WORKER_RELEASE_BASE_URL is required for worker updates")?;
        Ok(worker_release_sources(base, expires_at))
    }

    pub fn with_worker_release_base(mut self, text: &str) -> Result<Self> {
        self.worker_release_base = Some(worker_release_base(text)?);
        Ok(self)
    }

    pub fn worker_release_base_display(&self) -> Option<String> {
        self.worker_release_base.as_ref().map(ToString::to_string)
    }

    pub(super) fn worker_release_ready(&self) -> bool {
        self.key.is_some() && self.worker_release_base.is_some()
    }

    pub(super) fn can_sign(&self) -> bool {
        self.key.is_some()
    }

    pub fn sign_manifest(&self, manifest: Manifest) -> Result<SignedManifest> {
        manifest.validate()?;
        let key = self.key.as_ref().context("Master signing key is not configured")?;
        let signed = SignedManifest {
            signature_b64: STANDARD.encode(key.sign(&canonical(&manifest)?).as_ref()),
            manifest,
        };
        signed.verify(&self.public_key)?;
        Ok(signed)
    }

    pub fn sign(&self, operation: Operation) -> Result<SignedOperation> {
        let key = self
            .key
            .as_ref()
            .context("Signing service unavailable: offline signer required")?;
        let signed = SignedOperation {
            signature_b64: STANDARD.encode(key.sign(&canonical(&operation)?).as_ref()),
            operation,
        };
        self.validate(&signed)?;
        Ok(signed)
    }

    pub fn validate(&self, operation: &SignedOperation) -> Result<()> {
        operation.verify(
            &self.public_key,
            &operation.operation.target_worker_id,
            chrono::Utc::now().timestamp(),
        )?;
        for grant in operation.operation.sources.values() {
            if operation.operation.action == Action::UpdateAgent {
                let base = self
                    .worker_release_base
                    .as_ref()
                    .context("WORKER_RELEASE_BASE_URL is required for worker updates")?;
                let expected = worker_release_sources(base, operation.operation.expires_at);
                ensure!(
                    operation.operation.sources == expected,
                    "Worker update sources differ from master configuration"
                );
                https_url(&grant.url)?;
            } else if matches!(operation.operation.action, Action::FetchPackage | Action::SyncPackage) {
                super::packages::source_allowed(&grant.url, &self.repository_bases)?;
            } else {
                approved_url(&grant.url, &self.repository_bases)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod worker_release_tests {
    use super::*;

    #[test]
    fn worker_release_base_accepts_only_static_https_directories_without_credentials() {
        assert_eq!(
            worker_release_base("https://downloads.example/releases/v1/")
                .unwrap()
                .as_str(),
            "https://downloads.example/releases/v1/"
        );
        for invalid in [
            "http://downloads.example/releases/",
            "https://username@downloads.example/releases/",
            "https://downloads.example/releases/?token=secret",
            "https://downloads.example/releases/#latest",
            "https://downloads.example/releases/%2fprivate/",
        ] {
            assert!(
                worker_release_base(invalid).is_err(),
                "accepted invalid release directory {invalid}"
            );
        }
    }

    #[test]
    fn release_source_grants_are_fixed_filenames_in_one_directory() {
        let base = worker_release_base("https://downloads.example/releases/v1").unwrap();
        let grants = worker_release_sources(&base, 1234);
        assert_eq!(grants.len(), 3);
        assert_eq!(
            grants[WINDOWS_RELEASE_MANIFEST].url,
            "https://downloads.example/releases/v1/release.json"
        );
        assert_eq!(
            grants[WINDOWS_RELEASE_SIGNATURE].url,
            "https://downloads.example/releases/v1/release.json.sig"
        );
        assert_eq!(
            grants[WINDOWS_RELEASE_BINARY].url,
            "https://downloads.example/releases/v1/9r-windows-x64.exe"
        );
        assert!(grants.values().all(|grant| grant.expires_at == 1234));
        validate_worker_release_sources(&grants).unwrap();

        let mut redirected = grants.clone();
        redirected.get_mut(WINDOWS_RELEASE_BINARY).unwrap().url =
            "https://downloads.example/other/9r-windows-x64.exe".into();
        assert!(validate_worker_release_sources(&redirected).is_err());
    }

    #[test]
    fn update_signing_requires_master_configured_sources() {
        let document = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
        let private = STANDARD.encode(document.as_ref());
        let invalid_config = SigningService::new(Some(&private), None, vec![])
            .unwrap()
            .with_optional_worker_release_base(Some("http://downloads.example/releases/v1/"));
        let service = SigningService::new(Some(&private), None, vec![])
            .unwrap()
            .with_worker_release_base("https://downloads.example/releases/v1/")
            .unwrap();
        let verifier = SigningService::new(None, Some(&STANDARD.encode(&service.public_key)), vec![])
            .unwrap()
            .with_worker_release_base("https://downloads.example/releases/v1/")
            .unwrap();
        let now = chrono::Utc::now().timestamp();
        assert!(service.worker_release_ready());
        assert!(!verifier.worker_release_ready());
        assert!(verifier.worker_release_sources(now + 300).is_err());
        let mut operation = Operation {
            operation_id: "worker-update-001".into(),
            target_worker_id: "PC01".into(),
            action: Action::UpdateAgent,
            manifest_sha256: String::new(),
            issued_at: now,
            expires_at: now + 300,
            nonce: "worker-update-nonce".into(),
            model_id: None,
            version: None,
            manifest: None,
            sources: service.worker_release_sources(now + 300).unwrap(),
            command: None,
            transfer: None,
        };
        service.sign(operation.clone()).unwrap();
        assert!(invalid_config.worker_release_base_display().is_none());
        assert!(invalid_config.sign(operation.clone()).is_err());
        let status = Operation {
            action: Action::GetStatus,
            sources: BTreeMap::new(),
            ..operation.clone()
        };
        invalid_config.sign(status).unwrap();
        operation
            .sources
            .get_mut(WINDOWS_RELEASE_BINARY)
            .unwrap()
            .url = "https://other.example/9r-windows-x64.exe".into();
        assert!(service.sign(operation).is_err());
    }
}
