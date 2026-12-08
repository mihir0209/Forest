use crate::media::validation::valid_magic;
use anyhow::{Context, Result, ensure};
use base64::Engine;
use chrono::Utc;
use ring::hmac;
use serde::Serialize;
use std::time::Duration;
use url::Url;

#[derive(Clone)]
pub struct S3Storage {
    endpoint: Url,
    bucket: String,
    region: String,
    access_key: String,
    secret_key: String,
    client: reqwest::Client,
    sha256_put: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct UploadTarget {
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub expires_in: u32,
}

impl S3Storage {
    pub fn from_env() -> Result<Self> {
        let backend = std::env::var("MEDIA_STORAGE_BACKEND").unwrap_or_default();
        ensure!(
            matches!(backend.as_str(), "s3" | "r2"),
            "MEDIA_STORAGE_BACKEND must be s3 or r2"
        );
        let endpoint =
            std::env::var("MEDIA_S3_ENDPOINT").context("MEDIA_S3_ENDPOINT is required")?;
        let bucket = std::env::var("MEDIA_S3_BUCKET").context("MEDIA_S3_BUCKET is required")?;
        let region = std::env::var("MEDIA_S3_REGION").unwrap_or_else(|_| {
            if backend == "r2" {
                "auto".into()
            } else {
                "us-east-1".into()
            }
        });
        let access_key = std::env::var("MEDIA_S3_ACCESS_KEY_ID")
            .context("MEDIA_S3_ACCESS_KEY_ID is required")?;
        let secret_key = std::env::var("MEDIA_S3_SECRET_ACCESS_KEY")
            .context("MEDIA_S3_SECRET_ACCESS_KEY is required")?;
        let mut storage = Self::new(&endpoint, &bucket, &region, &access_key, &secret_key, false)?;
        storage.sha256_put = backend == "s3";
        Ok(storage)
    }

    fn new(
        endpoint: &str,
        bucket: &str,
        region: &str,
        access_key: &str,
        secret_key: &str,
        allow_loopback_http: bool,
    ) -> Result<Self> {
        let endpoint = Url::parse(endpoint)?;
        ensure!(
            endpoint.username().is_empty()
                && endpoint.password().is_none()
                && endpoint.query().is_none()
                && endpoint.fragment().is_none(),
            "Invalid storage endpoint"
        );
        ensure!(
            endpoint.scheme() == "https"
                || allow_loopback_http
                    && endpoint.scheme() == "http"
                    && endpoint
                        .host_str()
                        .and_then(|host| host.parse::<std::net::IpAddr>().ok())
                        .is_some_and(|ip| ip.is_loopback()),
            "Storage endpoint must use HTTPS"
        );
        ensure!(
            !endpoint.path().contains("..")
                && bucket.len() <= 63
                && !bucket.is_empty()
                && bucket
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.')),
            "Invalid storage bucket"
        );
        ensure!(
            !region.is_empty()
                && region.len() <= 64
                && !access_key.is_empty()
                && access_key.len() <= 128
                && secret_key.len() >= 16,
            "Invalid storage credentials or region"
        );
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(60))
            .build()?;
        Ok(Self {
            endpoint,
            bucket: bucket.into(),
            region: region.into(),
            access_key: access_key.into(),
            secret_key: secret_key.into(),
            client,
            sha256_put: true,
        })
    }

    fn object_url(&self, key: &str) -> Result<Url> {
        ensure!(
            !key.is_empty()
                && key.len() <= 512
                && key.split('/').all(|part| !part.is_empty()
                    && part != "."
                    && part != ".."
                    && part
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric()
                            || matches!(byte, b'-' | b'_' | b'.'))),
            "Invalid immutable object key"
        );
        let mut url = self.endpoint.clone();
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| anyhow::anyhow!("Storage endpoint cannot accept an object path"))?;
            path.pop_if_empty();
            path.push(&self.bucket);
            for segment in key.split('/') {
                path.push(segment);
            }
        }
        Ok(url)
    }

    pub fn authorize_put(
        &self,
        key: &str,
        bytes: u64,
        sha256: &str,
        content_type: &str,
    ) -> Result<UploadTarget> {
        ensure!(
            bytes > 0 && bytes <= 2 * 1024 * 1024 * 1024,
            "Media size outside allowed range"
        );
        ensure!(
            sha256.len() == 64
                && sha256
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()),
            "Invalid media SHA256"
        );
        ensure!(
            matches!(
                content_type,
                "image/png"
                    | "image/jpeg"
                    | "image/webp"
                    | "video/mp4"
                    | "video/webm"
                    | "audio/mpeg"
                    | "audio/wav"
                    | "audio/flac"
                    | "audio/aac"
                    | "audio/opus"
                    | "audio/ogg"
            ),
            "Unsupported media type"
        );
        let checksum = base64::engine::general_purpose::STANDARD.encode(hex_decode(sha256)?);
        let signed = if self.sha256_put {
            "content-length;content-type;host;if-none-match;x-amz-checksum-sha256"
        } else {
            "content-length;content-type;host;if-none-match"
        };
        let url = self.presign(
            "PUT",
            key,
            300,
            signed,
            Some((bytes, &checksum, content_type)),
        )?;
        let mut headers = vec![
            ("content-length".into(), bytes.to_string()),
            ("if-none-match".into(), "*".into()),
            ("content-type".into(), content_type.into()),
        ];
        if self.sha256_put {
            headers.push(("x-amz-checksum-sha256".into(), checksum));
        }
        Ok(UploadTarget {
            url: url.to_string(),
            headers,
            expires_in: 300,
        })
    }

    pub(crate) async fn audio_bytes(
        &self,
        key: &str,
        expected_bytes: u64,
        hash: &str,
        format: &str,
    ) -> Result<Vec<u8>> {
        ensure!(
            expected_bytes > 0 && expected_bytes <= 64 * 1024 * 1024,
            "Audio delivery size exceeded cap"
        );
        let response = self
            .client
            .get(self.presign("GET", key, 60, "host", None)?)
            .send()
            .await?;
        ensure!(
            response.status().is_success()
                && response
                    .content_length()
                    .is_none_or(|size| size == expected_bytes),
            "Audio storage unavailable or size mismatch"
        );
        use futures_util::StreamExt;
        let mut stream = response.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            ensure!(
                bytes.len() + chunk.len() <= expected_bytes as usize,
                "Audio delivery exceeded authorized size"
            );
            bytes.extend_from_slice(&chunk);
        }
        ensure!(
            bytes.len() == expected_bytes as usize
                && valid_magic(format, &bytes)
                && crate::cluster::signing::sha256(&bytes) == hash,
            "Audio storage integrity mismatch"
        );
        Ok(bytes)
    }

    pub async fn verify_remote(
        &self,
        key: &str,
        expected_bytes: u64,
        expected_sha256: &str,
        format: &str,
    ) -> Result<String> {
        let url = self.presign("GET", key, 60, "host", None)?;
        let response = self.client.get(url).send().await?;
        ensure!(
            response.status().is_success(),
            "Remote media object is not durable"
        );
        ensure!(
            response
                .content_length()
                .is_none_or(|length| length == expected_bytes),
            "Remote media length mismatch"
        );
        let etag = response
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .trim_matches('"')
            .to_owned();
        let mut stream = response.bytes_stream();
        use futures_util::StreamExt;
        let mut count = 0u64;
        let mut prefix = Vec::new();
        let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            count = count
                .checked_add(chunk.len() as u64)
                .context("Media byte count overflow")?;
            ensure!(
                count <= expected_bytes,
                "Remote media exceeds authorized size"
            );
            if prefix.len() < 16 {
                prefix.extend_from_slice(&chunk[..chunk.len().min(16 - prefix.len())]);
            }
            digest.update(&chunk);
        }
        ensure!(valid_magic(format, &prefix), "Remote media format mismatch");
        ensure!(count == expected_bytes, "Remote media length mismatch");
        let actual = hex_encode(digest.finish().as_ref());
        ensure!(actual == expected_sha256, "Remote media SHA256 mismatch");
        Ok(etag)
    }

    pub fn delivery_url(&self, key: &str, expires_seconds: u32) -> Result<String> {
        ensure!(
            (30..=300).contains(&expires_seconds),
            "Invalid delivery expiry"
        );
        Ok(self
            .presign("GET", key, expires_seconds, "host", None)?
            .to_string())
    }

    fn presign(
        &self,
        method: &str,
        key: &str,
        expires: u32,
        signed_headers: &str,
        put: Option<(u64, &str, &str)>,
    ) -> Result<Url> {
        self.presign_at(method, key, expires, signed_headers, put, Utc::now())
    }

    fn presign_at(
        &self,
        method: &str,
        key: &str,
        expires: u32,
        signed_headers: &str,
        put: Option<(u64, &str, &str)>,
        now: chrono::DateTime<Utc>,
    ) -> Result<Url> {
        let mut url = self.object_url(key)?;
        let date = now.format("%Y%m%d").to_string();
        let timestamp = now.format("%Y%m%dT%H%M%SZ").to_string();
        let scope = format!("{date}/{}/{}/aws4_request", self.region, "s3");
        let mut query = vec![
            ("X-Amz-Algorithm", "AWS4-HMAC-SHA256".to_owned()),
            ("X-Amz-Credential", format!("{}/{scope}", self.access_key)),
            ("X-Amz-Date", timestamp.clone()),
            ("X-Amz-Expires", expires.to_string()),
            ("X-Amz-SignedHeaders", signed_headers.to_owned()),
        ];
        query.sort_by(|left, right| left.0.cmp(right.0));
        let canonical_query = query
            .iter()
            .map(|(name, value)| format!("{}={}", aws_encode(name), aws_encode(value)))
            .collect::<Vec<_>>()
            .join("&");
        let host = url.host_str().context("Storage endpoint has no host")?;
        let host = if let Some(port) = url.port() {
            format!("{host}:{port}")
        } else {
            host.to_owned()
        };
        let canonical_headers = match put {
            Some((bytes, checksum, content_type)) => format!(
                "content-length:{bytes}\ncontent-type:{content_type}\nhost:{host}\nif-none-match:*\n{}",
                if self.sha256_put {
                    format!("x-amz-checksum-sha256:{checksum}\n")
                } else {
                    String::new()
                }
            ),
            None => format!("host:{host}\n"),
        };
        let canonical = format!(
            "{method}\n{}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\nUNSIGNED-PAYLOAD",
            url.path()
        );
        let canonical_hash =
            hex_encode(ring::digest::digest(&ring::digest::SHA256, canonical.as_bytes()).as_ref());
        let string_to_sign = format!("AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{canonical_hash}");
        let signing_key = self.signing_key(&date);
        let signature = hex_encode(&hmac_sha256(&signing_key, string_to_sign.as_bytes()));
        query.push(("X-Amz-Signature", signature));
        url.set_query(None);
        url.set_query(Some(
            &query
                .iter()
                .map(|(name, value)| format!("{}={}", aws_encode(name), aws_encode(value)))
                .collect::<Vec<_>>()
                .join("&"),
        ));
        Ok(url)
    }

    fn signing_key(&self, date: &str) -> Vec<u8> {
        let date_key = hmac_sha256(
            format!("AWS4{}", self.secret_key).as_bytes(),
            date.as_bytes(),
        );
        let region_key = hmac_sha256(&date_key, self.region.as_bytes());
        let service_key = hmac_sha256(&region_key, b"s3");
        hmac_sha256(&service_key, b"aws4_request")
    }

    #[cfg(test)]
    pub(crate) fn loopback_for_test(endpoint: &str) -> Result<Self> {
        Self::new(
            endpoint,
            "media-test",
            "us-east-1",
            "TESTACCESSKEY",
            "test-secret-key-that-is-not-production",
            true,
        )
    }
}

#[cfg(test)]
#[path = "media_storage_tests.rs"]
pub(crate) mod fixture;

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data)
        .as_ref()
        .to_vec()
}
fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
fn hex_decode(value: &str) -> Result<Vec<u8>> {
    ensure!(value.len() % 2 == 0, "Invalid hex digest");
    value
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair)?, 16).map_err(Into::into))
        .collect()
}
fn aws_encode(value: &str) -> String {
    let mut output = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            output.push(byte as char);
        } else {
            output.push_str(&format!("%{byte:02X}"));
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presigned_put_binds_length_checksum_and_create_only_condition() {
        let storage = S3Storage::loopback_for_test("http://127.0.0.1:9000").unwrap();
        let target = storage
            .authorize_put(
                "forest/owner/asset-1",
                3,
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
                "image/png",
            )
            .unwrap();
        assert!(target.url.contains("X-Amz-SignedHeaders=content-length%3Bcontent-type%3Bhost%3Bif-none-match%3Bx-amz-checksum-sha256"));
        assert_eq!(
            target
                .headers
                .iter()
                .find(|(name, _)| name == "if-none-match")
                .unwrap()
                .1,
            "*"
        );
        assert!(!target.url.contains("test-secret-key"));
    }

    #[test]
    fn production_configuration_rejects_http_and_unsupported_providers() {
        assert!(
            S3Storage::new(
                "http://127.0.0.1:9000",
                "bucket",
                "us-east-1",
                "TESTACCESSKEY",
                "test-secret-key-that-is-not-production",
                false
            )
            .is_err()
        );
        assert!(
            S3Storage::new(
                "https://s3.example.com",
                "bucket",
                "us-east-1",
                "TESTACCESSKEY",
                "test-secret-key-that-is-not-production",
                false
            )
            .is_ok()
        );
    }
}
