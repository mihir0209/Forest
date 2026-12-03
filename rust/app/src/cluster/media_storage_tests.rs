use super::*;
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::any,
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Clone, Default)]
pub(crate) struct Store {
    pub objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    pub puts: Arc<AtomicUsize>,
    pub gets: Arc<AtomicUsize>,
    pub fail_puts: Arc<AtomicUsize>,
    pub lose_receipts: Arc<AtomicUsize>,
}
pub(crate) struct StorageFixture {
    pub endpoint: String,
    pub state: Store,
    task: tokio::task::JoinHandle<()>,
}
impl StorageFixture {
    pub async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let state = Store::default();
        let router = Router::new()
            .route("/{*object}", any(handle))
            .with_state(state.clone());
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        Self {
            endpoint,
            state,
            task,
        }
    }
    pub fn storage(&self) -> S3Storage {
        S3Storage::loopback_for_test(&self.endpoint).unwrap()
    }
}
impl Drop for StorageFixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn verify_signature(request: &Request) -> Result<()> {
    let uri = request.uri();
    let query = url::form_urlencoded::parse(uri.query().context("query required")?.as_bytes())
        .into_owned()
        .collect::<HashMap<_, _>>();
    ensure!(query.len() == 6, "unexpected presign parameters");
    let get = |key: &str| {
        query
            .get(key)
            .map(String::as_str)
            .context("missing presign field")
    };
    ensure!(
        get("X-Amz-Algorithm")? == "AWS4-HMAC-SHA256",
        "invalid algorithm"
    );
    let date = get("X-Amz-Date")?;
    let instant = chrono::NaiveDateTime::parse_from_str(date, "%Y%m%dT%H%M%SZ")?.and_utc();
    let seconds: i64 = get("X-Amz-Expires")?.parse()?;
    ensure!(
        (1..=300).contains(&seconds)
            && instant <= Utc::now() + chrono::Duration::seconds(5)
            && instant + chrono::Duration::seconds(seconds) > Utc::now(),
        "presign expired"
    );
    let credential = get("X-Amz-Credential")?;
    let (access, scope) = credential.split_once('/').context("scope missing")?;
    ensure!(
        access == "TESTACCESSKEY" && scope == format!("{}/us-east-1/s3/aws4_request", &date[..8]),
        "scope mismatch"
    );
    let signed = get("X-Amz-SignedHeaders")?;
    ensure!(
        signed == "host"
            || signed == "content-length;content-type;host;if-none-match;x-amz-checksum-sha256"
            || signed == "content-length;content-type;host;if-none-match",
        "unexpected signed headers"
    );
    let mut canonical_headers = String::new();
    for name in signed.split(';') {
        canonical_headers.push_str(name);
        canonical_headers.push(':');
        canonical_headers.push_str(
            request
                .headers()
                .get(name)
                .context("signed header missing")?
                .to_str()?
                .trim(),
        );
        canonical_headers.push('\n');
    }
    let mut pairs = query
        .iter()
        .filter(|(name, _)| name.as_str() != "X-Amz-Signature")
        .map(|(name, value)| (aws_encode(name), aws_encode(value)))
        .collect::<Vec<_>>();
    pairs.sort();
    let canonical_query = pairs
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&");
    let canonical = format!(
        "{}\n{}\n{canonical_query}\n{canonical_headers}\n{signed}\nUNSIGNED-PAYLOAD",
        request.method(),
        uri.path()
    );
    let hash =
        hex_encode(ring::digest::digest(&ring::digest::SHA256, canonical.as_bytes()).as_ref());
    let string = format!("AWS4-HMAC-SHA256\n{date}\n{scope}\n{hash}");
    let date_key = hmac_sha256(
        b"AWS4test-secret-key-that-is-not-production",
        date[..8].as_bytes(),
    );
    let region_key = hmac_sha256(&date_key, b"us-east-1");
    let service_key = hmac_sha256(&region_key, b"s3");
    let key = hmac_sha256(&service_key, b"aws4_request");
    ensure!(
        get("X-Amz-Signature")? == hex_encode(&hmac_sha256(&key, string.as_bytes())),
        "signature mismatch"
    );
    Ok(())
}

async fn handle(State(state): State<Store>, request: Request) -> Response {
    if verify_signature(&request).is_err() {
        return StatusCode::FORBIDDEN.into_response();
    }
    let key = request.uri().path().to_owned();
    if request.method() == "PUT" {
        state.puts.fetch_add(1, Ordering::SeqCst);
        if state
            .fail_puts
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        if request
            .headers()
            .get("if-none-match")
            .and_then(|value| value.to_str().ok())
            != Some("*")
        {
            return StatusCode::FORBIDDEN.into_response();
        }
        let checksum = request
            .headers()
            .get("x-amz-checksum-sha256")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let body = to_bytes(request.into_body(), 64 * 1024).await.unwrap();
        if checksum.is_some_and(|expected| {
            expected
                != base64::engine::general_purpose::STANDARD
                    .encode(ring::digest::digest(&ring::digest::SHA256, &body).as_ref())
        }) {
            return StatusCode::BAD_REQUEST.into_response();
        }
        let mut objects = state.objects.lock().unwrap();
        if objects.contains_key(&key) {
            return StatusCode::PRECONDITION_FAILED.into_response();
        }
        objects.insert(key, body.to_vec());
        drop(objects);
        if state
            .lose_receipts
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        return StatusCode::OK.into_response();
    }
    if request.method() == "GET" {
        state.gets.fetch_add(1, Ordering::SeqCst);
        let bytes = state.objects.lock().unwrap().get(&key).cloned();
        return bytes
            .map(|bytes| ([(header::ETAG, "\"provider-etag\"")], Body::from(bytes)).into_response())
            .unwrap_or_else(|| StatusCode::NOT_FOUND.into_response());
    }
    StatusCode::METHOD_NOT_ALLOWED.into_response()
}

#[tokio::test]
async fn signed_http_put_is_create_only_and_remote_bytes_are_independently_proven() {
    let fixture = StorageFixture::start().await;
    let storage = fixture.storage();
    let bytes = b"\x89PNG\r\n\x1a\nactual image";
    let hash = hex_encode(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref());
    let target = storage
        .authorize_put("forest/owner/asset", bytes.len() as u64, &hash, "image/png")
        .unwrap();
    let client = reqwest::Client::new();
    let put = || {
        let mut request = client.put(&target.url);
        for (name, value) in &target.headers {
            request = request.header(name, value);
        }
        request.body(bytes.to_vec())
    };
    assert_eq!(put().send().await.unwrap().status(), 200);
    storage
        .verify_remote("forest/owner/asset", bytes.len() as u64, &hash, "png")
        .await
        .unwrap();
    assert_eq!(
        put().send().await.unwrap().status(),
        412,
        "presign reuse cannot mutate a verified object"
    );
    let stripped = client
        .put(&target.url)
        .header("content-type", "image/png")
        .header("content-length", bytes.len())
        .body(bytes.to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(stripped.status(), 403);
    fixture
        .state
        .objects
        .lock()
        .unwrap()
        .insert("/media-test/forest/owner/asset".into(), {
            let mut corrupt = bytes.to_vec();
            *corrupt.last_mut().unwrap() ^= 1;
            corrupt
        });
    assert!(
        storage
            .verify_remote("forest/owner/asset", bytes.len() as u64, &hash, "png")
            .await
            .is_err(),
        "valid identity and ETag cannot prove wrong bytes"
    );
    let expired = storage
        .presign_at(
            "GET",
            "forest/owner/asset",
            30,
            "host",
            None,
            Utc::now() - chrono::Duration::minutes(1),
        )
        .unwrap();
    assert_eq!(client.get(expired).send().await.unwrap().status(), 403);
    let mut r2 = storage.clone();
    r2.sha256_put = false;
    let target = r2
        .authorize_put("forest/owner/r2", bytes.len() as u64, &hash, "image/png")
        .unwrap();
    assert!(
        !target
            .headers
            .iter()
            .any(|(name, _)| name == "x-amz-checksum-sha256")
    );
    let mut request = client.put(&target.url);
    for (name, value) in &target.headers {
        request = request.header(name, value);
    }
    assert_eq!(
        request.body(bytes.to_vec()).send().await.unwrap().status(),
        200
    );
    r2.verify_remote("forest/owner/r2", bytes.len() as u64, &hash, "png")
        .await
        .unwrap();
}

#[tokio::test]
async fn remote_content_with_correct_hash_but_wrong_magic_is_rejected() {
    let fixture = StorageFixture::start().await;
    let storage = fixture.storage();
    let bytes = b"not a PNG despite a matching authorized hash";
    let hash = crate::cluster::signing::sha256(bytes);
    let target = storage
        .authorize_put(
            "forest/owner/wrong-magic",
            bytes.len() as u64,
            &hash,
            "image/png",
        )
        .unwrap();
    let mut request = reqwest::Client::new().put(&target.url);
    for (name, value) in target.headers {
        request = request.header(name, value);
    }
    assert_eq!(
        request.body(bytes.to_vec()).send().await.unwrap().status(),
        200
    );
    let error = storage
        .verify_remote("forest/owner/wrong-magic", bytes.len() as u64, &hash, "png")
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "Remote media format mismatch");
}
