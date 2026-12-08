use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

pub const RUNTIME_VERSION: &str = "openai-compatible-v1";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelDiscovery {
    #[default]
    Listed,
    Declared,
}

impl ModelDiscovery {
    fn is_listed(&self) -> bool {
        *self == Self::Listed
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointProfile {
    pub model_id: String,
    pub version: String,
    pub upstream_model: String,
    #[serde(default, skip_serializing_if = "ModelDiscovery::is_listed")]
    pub model_discovery: ModelDiscovery,
    #[serde(default = "text_workload", skip_serializing_if = "is_text")]
    pub workload: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifact_origins: Vec<String>,
    #[serde(default)]
    pub response_models: Vec<String>,
    pub base_url: String,
    pub credential_file: PathBuf,
    pub capabilities: Vec<String>,
    pub concurrency: u16,
    pub resource_class: String,
    pub manifest_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub startup: Option<EndpointStartup>,
}

/// A locally approved executable that can provide this endpoint. All fields use
/// JSON strings so the approved digest is identical on Linux and Windows.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointStartup {
    pub id: String,
    pub executable: String,
    pub executable_sha256: String,
    pub arguments: Vec<String>,
    pub working_directory: String,
    #[serde(default)]
    pub environment: std::collections::BTreeMap<String, String>,
}

impl EndpointStartup {
    pub fn validate(&self) -> Result<()> {
        crate::cluster::signing::identity(&self.id)?;
        super::config::validate_digest(&self.executable_sha256)?;
        ensure!(
            portable_absolute_path(&self.executable)
                && portable_absolute_path(&self.working_directory),
            "Startup executable and working directory must be absolute portable paths"
        );
        ensure!(
            self.arguments.len() <= 64
                && self
                    .arguments
                    .iter()
                    .all(|value| value.len() <= 2048 && !value.chars().any(char::is_control)),
            "Invalid startup argument list"
        );
        ensure!(
            self.environment.len() <= 16,
            "Too many startup environment variables"
        );
        let mut names = std::collections::HashSet::new();
        for (key, value) in &self.environment {
            ensure!(
                ["SystemRoot", "TEMP", "TMP", "COMPUTERNAME"].contains(&key.as_str())
                    && names.insert(key.to_ascii_lowercase()),
                "Startup environment variable is not approved"
            );
            ensure!(
                !value.is_empty() && value.len() <= 1024 && !value.chars().any(char::is_control),
                "Invalid startup environment value"
            );
        }
        Ok(())
    }
}

fn portable_absolute_path(value: &str) -> bool {
    if value.is_empty()
        || value.len() > 2048
        || value
            .chars()
            .any(|ch| ch.is_control() || matches!(ch, '"' | '%' | '\0'))
    {
        return false;
    }
    if value.starts_with('/') {
        !value.split('/').any(|part| part == "..")
    } else {
        let bytes = value.as_bytes();
        bytes.len() >= 3
            && bytes[0].is_ascii_alphabetic()
            && bytes[1] == b':'
            && matches!(bytes[2], b'\\' | b'/')
            && !value.split(['\\', '/']).any(|part| part == "..")
    }
}

fn text_workload() -> String {
    "text".into()
}
fn is_text(value: &String) -> bool {
    value == "text"
}

impl EndpointProfile {
    pub fn supports(&self, workload: &str) -> bool {
        self.metadata()
            .is_ok_and(|metadata| metadata.supports(workload))
    }

    pub fn metadata(&self) -> Result<crate::cluster::signing::EndpointMetadata> {
        Ok(crate::cluster::signing::EndpointMetadata {
            profile_sha256: self.digest()?,
            upstream_model: self.upstream_model.clone(),
            response_models: self.expected_models(),
            capabilities: self.capabilities.clone(),
            concurrency: self.concurrency,
            resource_class: self.resource_class.clone(),
        })
    }

    pub fn expected_models(&self) -> Vec<String> {
        if self.response_models.is_empty() {
            vec![self.upstream_model.clone()]
        } else {
            self.response_models.clone()
        }
    }

    pub fn digest(&self) -> Result<String> {
        let mut value = serde_json::to_value(self)?;
        value.as_object_mut().unwrap().remove("manifest_sha256");
        value["response_models"] = serde_json::json!(self.expected_models());
        value["credential_file"] = serde_json::json!(self.credential_path()?);
        Ok(crate::cluster::signing::sha256(
            &crate::cluster::signing::canonical(&value)?,
        ))
    }

    fn credential_path(&self) -> Result<String> {
        Ok(self
            .credential_file
            .iter()
            .map(|part| {
                part.to_str()
                    .ok_or_else(|| anyhow::anyhow!("Endpoint credential path must be Unicode"))
            })
            .collect::<Result<Vec<_>>>()?
            .join("/"))
    }

    pub fn validate(&self) -> Result<()> {
        crate::cluster::signing::identity(&self.model_id)?;
        crate::cluster::signing::identity(&self.version)?;
        super::config::validate_digest(&self.manifest_sha256)?;
        endpoint_url(&self.base_url)?;
        ensure!(
            self.metadata()?.supports(&self.workload),
            "Primary workload lacks its explicit capability"
        );
        if self.model_discovery == ModelDiscovery::Declared {
            let capability = match self.workload.as_str() {
                "image" => "image-generation",
                "audio" => "audio-speech",
                _ => anyhow::bail!("Declared model discovery requires image or audio"),
            };
            ensure!(
                self.capabilities == [capability],
                "Declared discovery requires one exact generation capability"
            );
        }
        ensure!(
            self.artifact_origins.len() <= 16,
            "Too many artifact origins"
        );
        let mut origins = std::collections::HashSet::new();
        for origin in &self.artifact_origins {
            let parsed = endpoint_url(origin)?;
            ensure!(
                parsed.host_str().is_some_and(|host| !host.contains('*'))
                    && parsed.path() == "/"
                    && parsed.origin().ascii_serialization() == *origin
                    && origins.insert(origin),
                "Artifact allowlist requires unique exact origins without paths"
            );
        }
        super::config::relative_path(&self.credential_file)?;
        crate::cluster::signing::safe_path(&self.credential_path()?)?;
        ensure!(
            self.credential_file.starts_with("config")
                && self.credential_file.components().count() > 1,
            "Endpoint credential must be under worker config"
        );
        if let Some(startup) = &self.startup {
            startup.validate()?;
        }
        self.metadata()?.validate()
    }
}

pub fn endpoint_url(text: &str) -> Result<url::Url> {
    ensure!(
        text.len() <= 2048
            && !text
                .chars()
                .any(|character| character.is_control() || character.is_whitespace())
            && !text.contains('\\'),
        "Invalid endpoint URL"
    );
    let parsed = url::Url::parse(text).map_err(|_| anyhow::anyhow!("Invalid endpoint URL"))?;
    let authority = text
        .split_once("://")
        .map(|(_, rest)| rest.split('/').next().unwrap_or_default())
        .unwrap_or_default();
    let loopback = parsed.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    ensure!(
        parsed.host_str().is_some()
            && !authority.contains('@')
            && parsed.username().is_empty()
            && parsed.query().is_none()
            && parsed.fragment().is_none()
            && (parsed.scheme() == "https" || (parsed.scheme() == "http" && loopback)),
        "Endpoint requires loopback HTTP or verified HTTPS without credentials, query or fragment"
    );
    ensure!(
        !["%2f", "%5c", "%00", "%2e"]
            .iter()
            .any(|escape| parsed.path().to_ascii_lowercase().contains(escape)),
        "Encoded endpoint path separators rejected"
    );
    Ok(parsed)
}

/// Validate the fixed operation contract before admitting work and again at the worker.
pub(crate) fn validate_request(workload: &str, input: &serde_json::Value) -> Result<()> {
    let allowed: &[&str] = match workload {
        "embedding" => {
            crate::cluster::embeddings::request(input)?;
            return Ok(());
        }
        "audio" => {
            crate::cluster::gateway_request::speech_request(input)?;
            return Ok(());
        }
        "image" => &[
            "model",
            "prompt",
            "n",
            "size",
            "quality",
            "response_format",
            "style",
            "output_format",
            "background",
            "image_detail",
            "watermark",
            "prompt_extend",
        ],
        "video" => &[
            "model",
            "prompt",
            "aspect_ratio",
            "duration",
            "loop_video",
            "response_format",
            "operation",
        ],
        "text" => return Ok(()),
        _ => anyhow::bail!("Unsupported endpoint operation"),
    };
    let object = input
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("Endpoint input must be an object"))?;
    ensure!(
        object.keys().all(|key| allowed.contains(&key.as_str()))
            && input.to_string().len() <= 65536,
        "Unsupported endpoint media option"
    );
    ensure!(
        input["prompt"]
            .as_str()
            .is_some_and(|prompt| !prompt.trim().is_empty() && prompt.len() <= 32768),
        "Media prompt required within byte cap"
    );
    ensure!(
        input
            .get("response_format")
            .is_none_or(|value| value.is_null() || value == "url"),
        "Endpoint media requires URL response format"
    );
    if workload == "image" {
        let _: crate::media::images::ImageGenerationRequest =
            serde_json::from_value(input.clone())?;
        ensure!(
            input.get("n").is_none_or(
                |value| value.is_null() || value.as_u64().is_some_and(|n| (1..=4).contains(&n))
            ),
            "Endpoint image count must be 1 to 4"
        );
        ensure!(
            input
                .get("output_format")
                .is_none_or(|value| value.is_null()
                    || ["png", "jpeg", "webp"].iter().any(|format| value == format)),
            "Unsupported endpoint image format"
        );
        for field in ["watermark", "prompt_extend"] {
            ensure!(
                input.get(field).is_none_or(serde_json::Value::is_boolean),
                "Invalid image boolean option"
            );
        }
    } else {
        let _: crate::media::videos::VideoGenerationRequest =
            serde_json::from_value(input.clone())?;
        ensure!(
            input
                .get("operation")
                .is_none_or(|value| value == "generations"),
            "Endpoint supports video generations only"
        );
        ensure!(
            input.get("duration").is_none_or(|value| value.is_null()
                || value
                    .as_u64()
                    .is_some_and(|duration| (1..=60).contains(&duration))),
            "Video duration outside allowed range"
        );
    }
    for field in [
        "size",
        "quality",
        "style",
        "aspect_ratio",
        "background",
        "image_detail",
    ] {
        ensure!(
            input.get(field).is_none_or(|value| value.is_null()
                || value.as_str().is_some_and(|text| !text.is_empty()
                    && text.len() <= 128
                    && !text.chars().any(char::is_control))),
            "Invalid media option"
        );
    }
    Ok(())
}

#[cfg(test)]
mod multimodal_tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn explicit_capabilities_primary_workload_and_artifact_origins_are_digest_bound() {
        let old = json!({"model_id":"text","version":"v1","upstream_model":"exact","response_models":["exact"],"base_url":"https://api.example.com/v1","credential_file":"config/upstream.key","capabilities":["chat"],"concurrency":1,"resource_class":"endpoint","manifest_sha256":"a".repeat(64)});
        let mut profile: EndpointProfile = serde_json::from_value(old.clone()).unwrap();
        profile.validate().unwrap();
        let mut old_digest = old.clone();
        old_digest
            .as_object_mut()
            .unwrap()
            .remove("manifest_sha256");
        assert_eq!(
            profile.digest().unwrap(),
            crate::cluster::signing::sha256(
                &crate::cluster::signing::canonical(&old_digest).unwrap()
            ),
            "Omitted multimodal defaults preserve existing text digests"
        );
        let digest = profile.digest().unwrap();
        profile.startup = Some(EndpointStartup {
            id: "operator-openai-loopback".into(),
            executable: r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe".into(),
            executable_sha256: "b".repeat(64),
            arguments: vec![
                "-NoProfile".into(),
                "-File".into(),
                r"C:\ForestWorker\fixtures\openai.ps1".into(),
            ],
            working_directory: r"C:\ForestWorker\fixtures".into(),
            environment: [
                ("SystemRoot".into(), r"C:\Windows".into()),
                ("TEMP".into(), r"C:\ForestWorker\staging\runtime-tmp".into()),
                ("TMP".into(), r"C:\ForestWorker\staging\runtime-tmp".into()),
            ]
            .into(),
        });
        profile.startup.as_ref().unwrap().validate().unwrap();
        let attached_digest = profile.digest().unwrap();
        assert_ne!(
            attached_digest, digest,
            "Startup executable attachment is signed with the endpoint profile"
        );
        let json = serde_json::to_vec(&profile).unwrap();
        let roundtrip: EndpointProfile = serde_json::from_slice(&json).unwrap();
        assert_eq!(
            roundtrip.digest().unwrap(),
            attached_digest,
            "String metadata has a portable canonical digest"
        );
        profile
            .startup
            .as_mut()
            .unwrap()
            .environment
            .insert("PATH".into(), "unapproved".into());
        assert!(
            profile.validate().is_err(),
            "ambient environment injection is rejected"
        );
        profile.startup = None;
        profile.artifact_origins = vec!["https://media.example.com".into()];
        assert_ne!(profile.digest().unwrap(), digest);
        for origin in [
            "https://media.example.com/path",
            "https://media.example.com/",
            "https://media.example.com?query",
            "https://*.example.com",
            "http://169.254.169.254",
        ] {
            profile.artifact_origins = vec![origin.into()];
            assert!(profile.validate().is_err(), "{origin}");
        }
        profile.artifact_origins.clear();
        profile.workload = "embedding".into();
        assert!(profile.validate().is_err());
        profile.capabilities = vec!["embedding".into()];
        profile.validate().unwrap();
        assert!(profile.supports("embedding"));
        assert!(!profile.supports("text"));
        assert!(!profile.supports("audio"));
        for capability in ["chat-stream", "audio-transcription", "gpu", "video", "*"] {
            profile.capabilities = vec![capability.into()];
            assert!(profile.validate().is_err(), "{capability}");
        }
    }
    #[test]
    fn image_request_accepts_bounded_generation_options() {
        let input = json!({
            "model":"exact", "prompt":"A forest", "size":"auto", "n":1,
            "quality":"auto", "background":"auto", "image_detail":"high",
            "output_format":"png", "watermark":true, "prompt_extend":true
        });
        validate_request("image", &input).unwrap();
        for (field, value) in [
            ("background", json!(true)),
            ("image_detail", json!("high\n")),
            ("watermark", json!("true")),
            ("prompt_extend", json!(1)),
        ] {
            let mut invalid = input.clone();
            invalid[field] = value;
            assert!(validate_request("image", &invalid).is_err(), "{field}");
        }
    }

    #[test]
    fn media_request_rejects_unapproved_operations_urls_headers_and_out_of_range_options() {
        for workload in ["image", "video"] {
            validate_request(workload, &json!({"model":"exact","prompt":"tree"})).unwrap();
            for field in [
                "url",
                "base_url",
                "headers",
                "api_key",
                "image_url",
                "video_url",
            ] {
                let mut input = json!({"model":"exact","prompt":"tree"});
                input[field] = json!("https://unapproved.example");
                assert!(
                    validate_request(workload, &input).is_err(),
                    "{workload}/{field}"
                );
            }
        }
        for input in [
            json!({"prompt":"tree","operation":"edits"}),
            json!({"prompt":"tree","duration":0}),
            json!({"prompt":"tree","duration":61}),
        ] {
            assert!(validate_request("video", &input).is_err());
        }
        for input in [
            json!({"prompt":"tree","n":0}),
            json!({"prompt":"tree","n":5}),
            json!({"prompt":"tree","response_format":"b64_json"}),
        ] {
            assert!(validate_request("image", &input).is_err());
        }
        for input in [
            json!({"model":"exact","input":""}),
            json!({"model":"exact","input":"tree","speed":0}),
            json!({"model":"exact","input":"tree","response_format":"pcm"}),
            json!({"model":"exact","input":"tree","stream":true}),
        ] {
            assert!(validate_request("audio", &input).is_err());
        }
    }
}
