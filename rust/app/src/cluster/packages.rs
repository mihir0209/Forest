use super::signing;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, net::{IpAddr, SocketAddr}};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PackageFile {
    pub path: String,
    pub bytes: u64,
    pub sha256: String,
    pub url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Recipe {
    pub name: String,
    pub source: String,
    pub revision: String,
    pub files: Vec<PackageFile>,
}

impl Recipe {
    pub fn validate(&self) -> Result<()> {
        signing::identity(&self.name)?;
        signing::identity(&self.revision)?;
        ensure!((1..=128).contains(&self.files.len()), "Package requires 1 to 128 files");
        ensure!(self.source.len() <= 2048 && !self.source.chars().any(char::is_control), "Invalid recipe source");
        let mut paths = HashSet::new();
        let mut total = 0u64;
        for file in &self.files {
            signing::safe_path(&file.path)?;
            ensure!(paths.insert(file.path.to_ascii_lowercase()) && !file.path.eq_ignore_ascii_case("forest.package.json"), "Duplicate or reserved package path");
            crate::worker::config::validate_digest(&file.sha256)?;
            public_url(&file.url)?;
            ensure!(file.bytes > 0, "Empty package artifact");
            total = total.checked_add(file.bytes).context("Package size overflow")?;
        }
        for path in &paths {
            ensure!(!paths.iter().any(|other| other.starts_with(&format!("{path}/"))), "File/directory collision");
        }
        ensure!(total <= signing::MAX_PACKAGE_BYTES && signing::canonical(self)?.len() <= 160_000, "Package is too large");
        Ok(())
    }
    pub fn digest(&self) -> Result<String> { self.validate()?; Ok(signing::sha256(&signing::canonical(self)?)) }
    pub fn bytes(&self) -> u64 { self.files.iter().map(|file| file.bytes).sum() }
}

pub fn private_ip(ip: IpAddr) -> bool {
    match ip { IpAddr::V4(ip) => ip.is_private(), IpAddr::V6(ip) => ip.is_unique_local() }
}

pub fn public_url(text: &str) -> Result<url::Url> {
    let url = signing::https_url(text)?;
    let host = url.host_str().context("Missing source host")?;
    ensure!(url.query().is_none() && url.port().is_none_or(|port| port == 443)
        && host != "localhost" && !host.ends_with(".localhost") && !host.ends_with(".local")
        && host.parse::<IpAddr>().is_err(), "Source requires a public HTTPS hostname without query or custom port");
    Ok(url)
}

pub fn hf_host(host: &str) -> bool {
    host == "huggingface.co" || host.ends_with(".huggingface.co") || host == "hf.co" || host.ends_with(".hf.co")
}

pub fn file_source_id(path: &str) -> String {
    format!("file-{}", signing::sha256(path.as_bytes()))
}

pub fn source_allowed(text: &str, bases: &[String]) -> Result<()> {
    let url = public_url(text)?;
    if url.host_str() == Some("huggingface.co") { return Ok(()); }
    signing::approved_url(text, bases)?;
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LanPeer {
    pub worker_id: String,
    pub address: SocketAddr,
    pub certificate_b64: String,
}
impl LanPeer {
    pub fn validate(&self) -> Result<()> {
        crate::worker::config::validate_worker_id(&self.worker_id)?;
        ensure!(private_ip(self.address.ip()) && self.address.port() >= 1024, "LAN address must be a private IP and unprivileged port");
        use base64::Engine;
        let cert = base64::engine::general_purpose::STANDARD.decode(&self.certificate_b64)?;
        ensure!((128..=8192).contains(&cert.len()), "Invalid LAN certificate");
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Transfer {
    pub recipe: Recipe,
    pub storage_root: String,
    pub path: String,
    #[serde(default, skip_serializing_if="Option::is_none")]
    pub source: Option<LanPeer>,
    #[serde(default, skip_serializing_if="Option::is_none")]
    pub destination_ip: Option<IpAddr>,
    #[serde(default, skip_serializing_if="Option::is_none")]
    pub source_storage_root: Option<String>,
    #[serde(default, skip_serializing_if="Option::is_none")]
    pub source_path: Option<String>,
}
impl Transfer {
    pub fn validate(&self) -> Result<()> {
        self.recipe.validate()?;
        signing::identity(&self.storage_root)?;
        signing::safe_path(&self.path)?;
        match (&self.source, self.destination_ip) {
            (None, None) => { ensure!(self.source_storage_root.is_none() && self.source_path.is_none(), "Unexpected source location"); },
            (Some(source), Some(ip)) => {
                source.validate()?;
                ensure!(private_ip(ip) && source.address.ip() != ip, "Distinct private LAN destination required");
                signing::identity(self.source_storage_root.as_deref().context("Missing source storage root")?)?;
                signing::safe_path(self.source_path.as_deref().context("Missing source path")?)?;
            },
            _ => anyhow::bail!("Incomplete LAN transfer binding"),
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Location {
    pub worker_id: String,
    pub package_sha256: String,
    pub storage_root: String,
    pub path: String,
    pub resolved_path: String,
    pub recipe: Recipe,
    pub source_worker_id: Option<String>,
    pub transferred_bytes: u64,
    pub verified_at: String,
}
impl Location {
    pub fn validate(&self) -> Result<()> {
        crate::worker::config::validate_worker_id(&self.worker_id)?;
        ensure!(self.package_sha256 == self.recipe.digest()?, "Package receipt digest mismatch");
        signing::identity(&self.storage_root)?; signing::safe_path(&self.path)?;
        ensure!(!self.resolved_path.is_empty() && self.resolved_path.len() <= 2048 && !self.resolved_path.chars().any(char::is_control), "Invalid resolved path");
        ensure!(self.transferred_bytes <= self.recipe.bytes(), "Invalid transfer byte count");
        chrono::DateTime::parse_from_rfc3339(&self.verified_at)?;
        if let Some(source) = &self.source_worker_id { crate::worker::config::validate_worker_id(source)?; ensure!(source != &self.worker_id, "Self sync rejected"); }
        Ok(())
    }
    pub fn matches(&self, transfer: &Transfer, worker: &str) -> Result<()> {
        self.validate()?;
        ensure!(self.worker_id == worker && self.recipe == transfer.recipe && self.storage_root == transfer.storage_root && self.path == transfer.path
            && self.source_worker_id.as_deref() == transfer.source.as_ref().map(|source| source.worker_id.as_str()), "Receipt differs from signed transfer");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn file(path: &str) -> PackageFile { PackageFile { path: path.into(), bytes: 1, sha256: "00".repeat(32), url: "https://huggingface.co/example/repo/resolve/main/file".into() } }
    #[test]
    fn recipe_rejects_traversal_duplicates_and_reserved_paths() {
        let mut recipe = Recipe { name: "granite".into(), source: "huggingface:example/repo".into(), revision: "main".into(), files: vec![file("../model") ] };
        assert!(recipe.validate().is_err());
        recipe.files = vec![file("model"), file("MODEL")];
        assert!(recipe.validate().is_err());
        recipe.files = vec![file("forest.package.json")];
        assert!(recipe.validate().is_err());
    }
    #[test]
    fn transfer_requires_private_distinct_peer() {
        let transfer = Transfer { recipe: Recipe { name: "granite".into(), source: "huggingface:example/repo".into(), revision: "main".into(), files: vec![file("model")] }, storage_root: "models".into(), path: "granite".into(), source: Some(LanPeer { worker_id: "PC01".into(), address: "10.0.0.2:4433".parse().unwrap(), certificate_b64: base64::Engine::encode(&base64::engine::general_purpose::STANDARD, vec![1u8; 256]) }), destination_ip: Some("10.0.0.3".parse().unwrap()), source_storage_root:Some("models".into()), source_path:Some("source-granite".into()) };
        assert!(transfer.validate().is_ok());
        let mut invalid = transfer.clone(); invalid.destination_ip = Some("8.8.8.8".parse().unwrap());
        assert!(invalid.validate().is_err());
    }
    #[test]
    fn source_ids_do_not_collide_for_nested_paths() {
        assert_ne!(file_source_id("a/b"), file_source_id("a_b"));
    }
}
