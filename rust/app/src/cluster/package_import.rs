use super::{packages::{PackageFile, Recipe, hf_host}, signing};
use anyhow::{Context, Result, ensure};
use futures_util::StreamExt;
use serde_json::Value;

const SMALL_FILE_LIMIT: usize = 2_000_000;
const METADATA_LIMIT: usize = 4_000_000;

fn repository(value: &str) -> Result<String> {
    let value = value.trim();
    let repo = if value.starts_with("https://") {
        let url = url::Url::parse(value)?;
        ensure!(url.host_str()==Some("huggingface.co") && url.port().is_none_or(|port| port==443)
            && url.username().is_empty() && url.password().is_none() && url.query().is_none() && url.fragment().is_none(),
            "Use a public https://huggingface.co/owner/repository URL without query or fragment");
        url.path().trim_matches('/').to_owned()
    } else { value.to_owned() };
    let parts: Vec<_> = repo.split('/').collect();
    ensure!(parts.len() == 2, "Use owner/repository or its Hugging Face root URL; enter the branch, tag or commit separately");
    for part in parts { signing::identity(part)?; }
    Ok(repo)
}

fn documentation(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    lower.split('/').any(|part| part.starts_with('.'))
        || lower.starts_with("readme") || lower.starts_with("license")
        || lower.starts_with("docs/") || lower.starts_with("assets/")
        || [".png", ".jpg", ".jpeg", ".gif", ".svg", ".pdf"].iter().any(|ext| lower.ends_with(ext))
}

async fn bounded(response: reqwest::Response, maximum: usize) -> Result<Vec<u8>> {
    let response = response.error_for_status()?;
    ensure!(response.content_length().is_none_or(|bytes| bytes <= maximum as u64), "Repository response exceeds limit");
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        ensure!(bytes.len().saturating_add(chunk.len()) <= maximum, "Repository response exceeds limit");
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn resolve(client: &reqwest::Client, mut url: url::Url) -> Result<reqwest::Response> {
    for _ in 0..6 {
        let response = client.get(url.clone()).send().await?;
        if !response.status().is_redirection() { return Ok(response); }
        let location = response.headers().get(reqwest::header::LOCATION).context("Missing repository redirect")?.to_str()?;
        url = url.join(location)?;
        signing::https_url(url.as_str())?;
        ensure!(hf_host(url.host_str().unwrap_or_default()) && url.port().is_none_or(|port| port == 443), "Repository redirect host rejected");
    }
    anyhow::bail!("Repository redirect limit exceeded")
}

async fn metadata(repo: &str, requested_revision: Option<&str>) -> Result<(String, Value, reqwest::Client)> {
    let repo = repository(repo)?;
    let requested = requested_revision.unwrap_or("main");
    ensure!(!requested.is_empty() && requested.len()<=240 && requested.split('/').all(|part| signing::identity(part).is_ok()), "Invalid branch, tag or commit");
    let client = reqwest::Client::builder().no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(30)).build()?;
    let mut url = url::Url::parse(&format!("https://huggingface.co/api/models/{repo}/revision/"))?;
    url.path_segments_mut().map_err(|_| anyhow::anyhow!("Invalid repository URL"))?.pop_if_empty().push(requested);
    url.set_query(Some("blobs=true"));
    let metadata: Value = serde_json::from_slice(&bounded(client.get(url).send().await?, METADATA_LIMIT).await?)?;
    let revision=metadata["sha"].as_str().context("Repository revision is missing")?;
    ensure!(revision.len()==40 && revision.bytes().all(|byte| byte.is_ascii_hexdigit()), "Repository did not resolve to an immutable commit");
    ensure!(metadata["siblings"].as_array().is_some_and(|tree| tree.len()<=4096), "Repository metadata is missing or exceeds 4096 files");
    Ok((repo, metadata, client))
}

pub(super) async fn huggingface_preview(repo: &str, revision: Option<&str>) -> Result<Value> {
    let (repo, metadata, _) = metadata(repo, revision).await?;
    let files=metadata["siblings"].as_array().context("Repository files missing")?.iter().filter_map(|item| {
        let path=item["rfilename"].as_str()?;
        if documentation(path) || signing::safe_path(path).is_err() { return None; }
        Some(serde_json::json!({"path":path,"bytes":item["size"]}))
    }).collect::<Vec<_>>();
    ensure!(!files.is_empty(), "No supported model files were found in this repository");
    Ok(serde_json::json!({"repo":repo,"revision":metadata["sha"],"files":files}))
}

pub(super) async fn huggingface(repo: &str, requested_revision: Option<&str>, selected: &[String]) -> Result<Recipe> {
    let (repo, metadata, client) = metadata(repo, requested_revision).await?;
    ensure!(selected.len()<=128, "Select at most 128 files for one package");
    let revision = metadata["sha"].as_str().context("Repository revision is missing")?;
    ensure!(revision.len() == 40 && revision.bytes().all(|byte| byte.is_ascii_hexdigit()), "Repository did not resolve to an immutable commit");
    let tree = metadata["siblings"].as_array().context("Repository metadata did not contain files")?;
    ensure!(tree.len() <= 4096, "Repository contains too many files");
    let mut files = Vec::new();
    let mut small_bytes = 0u64;
    for item in tree {
        let path = item["rfilename"].as_str().context("Repository file path is missing")?;
        if documentation(path) || (!selected.is_empty() && !selected.iter().any(|wanted| wanted==path)) { continue; }
        signing::safe_path(path)?;
        ensure!(files.len() < 128, "Package exceeds 128 files; choose exact files in the repository preview");
        let size = item["size"].as_u64().context("Repository file length is missing")?;
        ensure!(size > 0, "Empty repository artifact is unsupported");
        let url = format!("https://huggingface.co/{repo}/resolve/{revision}/{path}");
        let sha256 = if let Some(sha) = item["lfs"]["sha256"].as_str() {
            crate::worker::config::validate_digest(sha)?;
            sha.to_owned()
        } else {
            ensure!(size <= SMALL_FILE_LIMIT as u64, "Large file has no SHA256 metadata; provide a custom recipe with a trusted SHA256");
            small_bytes += size;
            ensure!(small_bytes <= 16_000_000, "Small-file hashing budget exceeded");
            let bytes = bounded(resolve(&client, url.parse()?).await?, SMALL_FILE_LIMIT).await?;
            ensure!(bytes.len() as u64 == size, "Repository file length changed");
            signing::sha256(&bytes)
        };
        files.push(PackageFile { path: path.into(), bytes:size, sha256, url });
    }
    ensure!(selected.iter().all(|path| files.iter().any(|file: &PackageFile| &file.path==path)), "A selected file is missing or unsupported in the pinned revision");
    files.sort_by(|a,b| a.path.cmp(&b.path));
    let recipe = Recipe { name: repo.replace('/', "-"), source:format!("huggingface:{repo}"), revision:revision.to_ascii_lowercase(), files };
    recipe.validate()?;
    Ok(recipe)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn repository_rejects_url_path_and_query_injection() {
        for invalid in ["../repo", "owner/../repo", "owner/repo?x=1", "owner/repo#main", "owner/%2e%2e"] {
            assert!(repository(invalid).is_err(), "{invalid}");
        }
        assert_eq!(repository("https://huggingface.co/a/b/").unwrap(), "a/b");
        assert_eq!(repository("ibm-granite/granite-docling-v2-500m").unwrap(), "ibm-granite/granite-docling-v2-500m");
    }
    #[test]
    fn importer_keeps_configs_and_templates() {
        for required in ["config.json", "tokenizer_config.json", "chat_template.jinja", "model.safetensors", "processor_config.json"] { assert!(!documentation(required)); }
        for excluded in [".gitattributes", "README.md", "assets/example.png", "docling_technical_report_p1.png"] { assert!(documentation(excluded)); }
    }
}
