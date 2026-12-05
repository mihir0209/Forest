use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

pub const RUNTIME_VERSION: &str = "openai-compatible-v1";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointProfile {
    pub model_id: String,
    pub version: String,
    pub upstream_model: String,
    #[serde(default)]
    pub response_models: Vec<String>,
    pub base_url: String,
    pub credential_file: PathBuf,
    pub capabilities: Vec<String>,
    pub concurrency: u16,
    pub resource_class: String,
    pub manifest_sha256: String,
}

impl EndpointProfile {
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
        super::config::relative_path(&self.credential_file)?;
        crate::cluster::signing::safe_path(&self.credential_path()?)?;
        ensure!(
            self.credential_file.starts_with("config")
                && self.credential_file.components().count() > 1,
            "Endpoint credential must be under worker config"
        );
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
