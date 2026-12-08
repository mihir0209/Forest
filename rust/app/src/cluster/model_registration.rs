use super::signing::Manifest;
use crate::worker::endpoint_config::{EndpointProfile, ModelDiscovery, RUNTIME_VERSION};
use anyhow::Result;
use serde::Deserialize;
use std::path::PathBuf;

/// Secrets and executable startup commands are deliberately worker-local.
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Registration {
    Endpoint {
        model_id: String,
        version: String,
        workload: String,
        upstream_model: String,
        base_url: String,
        credential_file: PathBuf,
        #[serde(default)]
        response_models: Vec<String>,
        capabilities: Vec<String>,
        #[serde(default)]
        model_discovery: ModelDiscovery,
        #[serde(default)]
        artifact_origins: Vec<String>,
    },
    Artifact { manifest: Manifest },
}

impl Registration {
    pub(super) fn build(self) -> Result<(Manifest, Option<EndpointProfile>)> {
        match self {
            Self::Artifact { manifest } => {
                anyhow::ensure!(manifest.runtime != "openai-compatible", "Use endpoint registration for API integrations");
                manifest.validate()?;
                Ok((manifest, None))
            }
            Self::Endpoint { model_id, version, workload, upstream_model, base_url, credential_file, response_models, capabilities, model_discovery, artifact_origins } => {
                let mut profile = EndpointProfile { model_id: model_id.clone(), version: version.clone(), workload: workload.clone(), upstream_model, base_url, credential_file, response_models, capabilities, model_discovery, artifact_origins, concurrency: 1, resource_class: "endpoint".into(), manifest_sha256: "0".repeat(64), startup: None };
                profile.validate()?;
                let manifest = Manifest { model_id, version, workload, runtime: "openai-compatible".into(), runtime_version: RUNTIME_VERSION.into(), min_vram_mb: 0, min_disk_bytes: 0, execution_vram_mb: None, endpoint_profile: Some(profile.metadata()?), files: vec![] };
                manifest.validate()?;
                profile.manifest_sha256 = manifest.digest()?;
                profile.validate()?;
                Ok((manifest, Some(profile)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn guided_endpoint_binds_exact_worker_configuration_without_secrets() {
        let mut input = json!({"kind":"endpoint","model_id":"my-model","version":"1","workload":"text","upstream_model":"exact/upstream","base_url":"http://127.0.0.1:8080/v1","credential_file":"config/inference.token","capabilities":["chat","chat-stream"]});
        let (manifest, profile) = serde_json::from_value::<Registration>(input.clone()).unwrap().build().unwrap();
        let profile = profile.unwrap();
        assert_eq!(manifest.endpoint_profile.as_ref().unwrap().profile_sha256, profile.digest().unwrap());
        assert_eq!(manifest.digest().unwrap(), profile.manifest_sha256);
        input["credential_file"] = json!("config/../../secret");
        assert!(serde_json::from_value::<Registration>(input).unwrap().build().is_err());
    }
}
