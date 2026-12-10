use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use ninerouter::{config::Config, db::Database, routes::AppState};
use serde_json::{Value, json};
use std::sync::Arc;
use tower::ServiceExt;

fn isolated_test(test: impl std::future::Future<Output = ()>) {
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(test);
}

struct TestEnv(Vec<(&'static str, Option<std::ffi::OsString>)>);
impl TestEnv {
    fn set(values: &[(&'static str, String)]) -> Self {
        let mut previous = Vec::new();
        for (key, value) in values {
            previous.push((*key, std::env::var_os(key)));
            unsafe {
                std::env::set_var(key, value);
            }
        }
        Self(previous)
    }
}
impl Drop for TestEnv {
    fn drop(&mut self) {
        for (key, value) in self.0.drain(..) {
            unsafe {
                match value {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
    }
}

fn credentials() -> TestEnv {
    use base64::Engine;
    let key =
        ring::signature::Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    TestEnv::set(&[
        ("ADMIN_API_TOKEN", "security-fixture-bootstrap".into()),
        ("FOREST_AUTH_MODE", "mfa".into()),
        (
            "FOREST_MFA_KEY_B64",
            base64::engine::general_purpose::STANDARD.encode([0x7du8; 32]),
        ),
        (
            "WORKER_SIGNING_PRIVATE_KEY",
            base64::engine::general_purpose::STANDARD.encode(key.as_ref()),
        ),
        ("TELEGRAM_BOT_TOKEN", "".into()),
    ])
}

async fn create_login(
    router: &axum::Router,
    db: &Database,
    email: &str,
    role: &str,
) -> (String, Value) {
    let (status, _, user) = call(
        router,
        "POST",
        "/api/admin/users",
        Some("security-fixture-bootstrap"),
        json!({"email":email,"role":"user","password":"temporary-fixture-credential"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{user}");
    if role != "user" {
        let pool = db.pg_backend().unwrap().cluster_pool();
        let connection = pool.acquire().await.unwrap();
        let user_id = user["id"].as_str().unwrap();
        connection
            .client()
            .execute("DELETE FROM user_roles WHERE user_id=$1", &[&user_id])
            .await
            .unwrap();
        connection
            .client()
            .execute(
                "INSERT INTO user_roles(user_id,role_id) VALUES($1,$2)",
                &[&user_id, &role],
            )
            .await
            .unwrap();
    }
    let (status, _, login) = call(
        router,
        "POST",
        "/api/cluster/auth/login",
        None,
        json!({"email":email,"password":"temporary-fixture-credential"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{login}");
    (user["id"].as_str().unwrap().to_owned(), login)
}

fn totp(secret: &str, offset: i64) -> String {
    let mut bytes = Vec::new();
    let mut accumulator = 0u32;
    let mut bits = 0;
    for byte in secret.bytes() {
        let index = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
            .iter()
            .position(|candidate| *candidate == byte)
            .unwrap() as u32;
        accumulator = (accumulator << 5) | index;
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            bytes.push((accumulator >> bits) as u8);
        }
    }
    let counter = chrono::Utc::now().timestamp() / 30 + offset;
    let signature = ring::hmac::sign(
        &ring::hmac::Key::new(ring::hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, &bytes),
        &(counter as u64).to_be_bytes(),
    );
    let digest = signature.as_ref();
    let start = (digest[19] & 15) as usize;
    format!(
        "{:06}",
        (u32::from_be_bytes(digest[start..start + 4].try_into().unwrap()) & 0x7fff_ffff)
            % 1_000_000
    )
}

async fn ready(router: &axum::Router) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if call(router, "GET", "/ready", None, json!({})).await.0 == StatusCode::OK {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

fn state(db: Arc<Database>, config: Arc<Config>) -> AppState {
    let tracker = ninerouter::combo_router::ComboTracker::new();
    AppState {
        db,
        config: config.clone(),
        proxy: Arc::new(ninerouter::proxy::ProxyService::new()),
        original: ninerouter::original::Original::empty(),
        combo_tracker: tracker.clone(),
        token_cache: Default::default(),
        circuit_breaker: tracker.circuit_breakers.clone(),
        console_buffer: Default::default(),
        rate_limiter: Arc::new(ninerouter::ratelimit::RateLimiter::from_config(&config)),
    }
}

async fn fixture() -> Option<(axum::Router, Arc<Database>, Arc<Config>)> {
    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let root = std::env::temp_dir().join(format!(
        "forest-security-{}",
        ninerouter::cluster::protocol::identifier()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let config = Arc::new(Config {
        data_dir: root,
        jwt_secret: "security-fixture-session-key".into(),
        ..Default::default()
    });
    let db = Database::open_postgres(&config, &url).unwrap();
    Some((
        ninerouter::routes::create_router(state(db.clone(), config.clone())),
        db,
        config,
    ))
}

async fn call(
    router: &axum::Router,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Value,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "localhost")
        .header("content-type", "application/json");
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let response = router
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = to_bytes(response.into_body(), 1_048_576).await.unwrap();
    (
        status,
        headers,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[test]
fn cluster_bootstrap_rejects_default_and_spoofed_locality_and_unbound_sso() {
    isolated_test(async {
        let Some((router, _db, config)) = fixture().await else {
            return;
        };
        for forwarded in ["127.0.0.1", "203.0.113.20"] {
            let response = router
                .clone()
                .oneshot(
                    Request::post("/api/auth/login")
                        .header("host", "localhost")
                        .header("x-forwarded-for", forwarded)
                        .header("content-type", "application/json")
                        .body(Body::from(json!({"password":"123456"}).to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::FORBIDDEN,
                "unconfigured bootstrap must fail closed"
            );
        }
        let generic = ninerouter::auth::create_dashboard_jwt(&config.jwt_secret);
        let sso = ninerouter::sso_misc_api::create_dashboard_jwt_with_claims(
            &config.jwt_secret,
            json!({"oidc":true,"oidcSub":"unbound","oidcEmail":"admin@example.test"}),
        );
        for token in [&generic, &sso] {
            assert_eq!(
                call(&router, "GET", "/v1/admin/workers", Some(token), json!({}))
                    .await
                    .0,
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                call(
                    &router,
                    "PATCH",
                    "/api/settings",
                    Some(token),
                    json!({"requireLogin":false})
                )
                .await
                .0,
                StatusCode::UNAUTHORIZED
            );
        }
        assert_eq!(
            call(&router, "POST", "/api/auth/reset-password", None, json!({}))
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
    });
}

#[test]
fn persisted_users_sessions_roles_and_revocation_cannot_escalate_to_legacy_admin() {
    isolated_test(async {
        let Some((router, db, _config)) = fixture().await else {
            return;
        };
        let _environment =
            TestEnv::set(&[("ADMIN_API_TOKEN", "security-fixture-bootstrap".into())]);
        let admin = "security-fixture-bootstrap";
        let (status, _, created) = call(&router, "POST", "/api/admin/users", Some(admin), json!({"email":"user@example.test","password":"temporary-fixture-credential","role":"user","quotas":{"rpm":2,"tpm":5000}})).await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        assert!(created.get("password_hash").is_none());
        let id = created["id"].as_str().unwrap();
        let (status, _, login) = call(
            &router,
            "POST",
            "/api/cluster/auth/login",
            None,
            json!({"email":"user@example.test","password":"temporary-fixture-credential"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{login}");
        let token = login["token"].as_str().unwrap();
        assert!(!ninerouter::auth::verify_dashboard_jwt(
            token,
            "security-fixture-session-key"
        ));
        for (method, path, body) in [
            ("GET", "/api/admin/users", json!({})),
            (
                "POST",
                "/api/admin/users",
                json!({"email":"evil@example.test","password":"temporary-fixture-credential","role":"admin"}),
            ),
            (
                "PATCH",
                "/api/settings",
                json!({"password":"replacement","oidcIssuerUrl":"https://attacker.test"}),
            ),
            ("POST", "/api/auth/reset-password", json!({})),
        ] {
            assert!(
                matches!(
                    call(&router, method, path, Some(token), body).await.0,
                    StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
                ),
                "{path}"
            );
        }
        let (status, _, _) = call(
            &router,
            "PATCH",
            &format!("/api/admin/users/{id}"),
            Some(admin),
            json!({"status":"disabled"}),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            call(
                &router,
                "GET",
                "/api/cluster/auth/session",
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::OK
        );
        let rows = db
            .pg_backend()
            .unwrap()
            .cluster_pool()
            .query(
                "SELECT count(*) FROM audit_log WHERE correlation_id IS NOT NULL AND target=$1"
                    .into(),
                vec![id.into()],
            )
            .unwrap();
        assert!(rows[0].get::<_, i64>(0) >= 2);
    });
}

#[test]
fn sensitive_user_administration_requires_fresh_persisted_session_mfa() {
    isolated_test(async {
        let _environment = credentials();
        let Some((router, db, _)) = fixture().await else {
            return;
        };
        let suffix = ninerouter::cluster::protocol::identifier();
        let admin_email = format!("step-up-admin-{suffix}@example.test");
        let target_email = format!("step-up-target-{suffix}@example.test");
        let (_, admin_login) = create_login(&router, &db, &admin_email, "admin").await;
        let admin_token = admin_login["token"].as_str().unwrap();
        let (target_id, _) = create_login(&router, &db, &target_email, "user").await;

        for (method, path, body, token) in [
            (
                "POST",
                "/api/admin/users".to_owned(),
                json!({"email":format!("static-created-admin-{suffix}@example.test"),"role":"admin","password":"replacement-credential"}),
                "security-fixture-bootstrap",
            ),
            (
                "POST",
                "/api/admin/users".to_owned(),
                json!({"email":format!("unassured-created-admin-{suffix}@example.test"),"role":"admin","password":"replacement-credential"}),
                admin_token,
            ),
            (
                "PATCH",
                format!("/api/admin/users/{target_id}"),
                json!({"role":"operator"}),
                admin_token,
            ),
            (
                "PATCH",
                format!("/api/admin/users/{target_id}"),
                json!({"status":"disabled"}),
                admin_token,
            ),
            (
                "PATCH",
                format!("/api/admin/users/{target_id}"),
                json!({"password":"replacement-credential"}),
                admin_token,
            ),
            (
                "PATCH",
                format!("/api/admin/users/{target_id}"),
                json!({"oidc_identity":{"issuer":"https://identity.example.test","subject":"subject-1"}}),
                admin_token,
            ),
        ] {
            assert_eq!(
                call(&router, method, &path, Some(token), body).await.0,
                StatusCode::FORBIDDEN,
                "sensitive mutation should require an assured persisted session: {path}"
            );
        }

        let (_, _, enrollment) = call(
            &router,
            "POST",
            "/api/cluster/auth/mfa/enroll",
            Some(admin_token),
            json!({}),
        )
        .await;
        assert!(enrollment["secret"].as_str().is_some(), "{enrollment}");
        let code = totp(enrollment["secret"].as_str().unwrap(), -1);
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/verify",
                Some(admin_token),
                json!({"code":code}),
            )
            .await
            .0,
            StatusCode::OK
        );
        let (status, _, updated) = call(
            &router,
            "PATCH",
            &format!("/api/admin/users/{target_id}"),
            Some(admin_token),
            json!({"role":"operator"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{updated}");
        let (status, _, created) = call(
            &router,
            "POST",
            "/api/admin/users",
            Some(admin_token),
            json!({"email":format!("assured-created-admin-{suffix}@example.test"),"role":"admin","password":"replacement-credential"}),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        assert_eq!(created["roles"][0], "admin");

        let rows = db.pg_backend().unwrap().cluster_pool().query(
            "SELECT outcome,details_json::text FROM audit_log WHERE target LIKE '/api/admin/users%' AND action IN ('http.post','http.patch') ORDER BY id".into(),
            vec![],
        ).unwrap();
        assert!(rows.iter().any(|row| row.get::<_, String>(0) == "denied"));
        assert!(rows.iter().any(|row| row.get::<_, String>(0) == "success"));
        assert!(rows.iter().all(|row| row.get::<_, String>(1) == "{}"));
    });
}

#[test]
fn session_and_logout_cookies_are_secure_except_explicit_local_development() {
    isolated_test(async {
        let _credentials = credentials();
        let _production = TestEnv::set(&[
            ("NODE_ENV", "production".into()),
            ("AUTH_COOKIE_INSECURE_LOCAL_DEV", "true".into()),
            ("AUTH_COOKIE_SECURE", "false".into()),
        ]);
        let Some((router, db, _)) = fixture().await else {
            return;
        };
        let email = format!(
            "cookie-security-{}@example.test",
            ninerouter::cluster::protocol::identifier()
        );
        create_login(&router, &db, &email, "user").await;
        let (_, production_headers, production_login) = call(
            &router,
            "POST",
            "/api/cluster/auth/login",
            None,
            json!({"email":email,"password":"temporary-fixture-credential"}),
        )
        .await;
        assert!(
            production_headers[axum::http::header::SET_COOKIE]
                .to_str()
                .unwrap()
                .contains("; Secure")
        );
        let (production_logout_status, production_logout, _) = call(
            &router,
            "DELETE",
            "/api/cluster/auth/session",
            Some(production_login["token"].as_str().unwrap()),
            json!({}),
        )
        .await;
        assert_eq!(production_logout_status, StatusCode::OK);
        assert!(
            production_logout[axum::http::header::SET_COOKIE]
                .to_str()
                .unwrap()
                .contains("; Secure")
        );

        let _local_development = TestEnv::set(&[
            ("NODE_ENV", "development".into()),
            ("AUTH_COOKIE_INSECURE_LOCAL_DEV", "true".into()),
            ("AUTH_COOKIE_SECURE", "false".into()),
        ]);
        let (_, development_headers, development_login) = call(
            &router,
            "POST",
            "/api/cluster/auth/login",
            None,
            json!({"email":email,"password":"temporary-fixture-credential"}),
        )
        .await;
        assert!(
            !development_headers[axum::http::header::SET_COOKIE]
                .to_str()
                .unwrap()
                .contains("; Secure")
        );
        let (development_logout_status, development_logout, _) = call(
            &router,
            "DELETE",
            "/api/cluster/auth/session",
            Some(development_login["token"].as_str().unwrap()),
            json!({}),
        )
        .await;
        assert_eq!(development_logout_status, StatusCode::OK);
        assert!(
            !development_logout[axum::http::header::SET_COOKIE]
                .to_str()
                .unwrap()
                .contains("; Secure")
        );
    });
}

#[test]
fn mfa_enrollment_replay_freshness_session_binding_and_destructive_execution() {
    isolated_test(async {
        let _environment = credentials();
        let Some((router, db, _)) = fixture().await else {
            return;
        };
        ready(&router).await;
        let (id, login) = create_login(&router, &db, "admin@example.test", "admin").await;
        let token = login["token"].as_str().unwrap();
        let desired = json!({"action":"DRAIN","workers":["PC01"]});
        assert_eq!(
            call(
                &router,
                "POST",
                "/v1/admin/operations/confirm",
                Some(token),
                desired.clone()
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call(
                &router,
                "POST",
                "/v1/admin/operations/confirm",
                Some("security-fixture-bootstrap"),
                desired.clone()
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        let (status, _, enrollment) = call(
            &router,
            "POST",
            "/api/cluster/auth/mfa/enroll",
            Some(token),
            json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{enrollment}");
        let secret = enrollment["secret"].as_str().unwrap();
        let pool = db.pg_backend().unwrap().cluster_pool();
        let encrypted = pool
            .query(
                "SELECT secret_enc FROM user_authenticators WHERE user_id=$1 AND state='pending'".into(),
                vec![id.clone().into()],
            )
            .unwrap()[0]
            .get::<_, String>(0);
        assert!(!encrypted.contains(secret));
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/verify",
                Some(token),
                json!({"code":"abcdef"})
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        let accepted_code = totp(secret, -1);
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/verify",
                Some(token),
                json!({"code":accepted_code})
            )
            .await
            .0,
            StatusCode::OK
        );
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/verify",
                Some(token),
                json!({"code":accepted_code})
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        let (_, _, second) = call(
            &router,
            "POST",
            "/api/cluster/auth/login",
            None,
            json!({"email":"admin@example.test","password":"temporary-fixture-credential"}),
        )
        .await;
        let other = second["token"].as_str().unwrap();
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/verify",
                Some(other),
                json!({"code":accepted_code})
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        let (status, _, confirmation) = call(
            &router,
            "POST",
            "/v1/admin/operations/confirm",
            Some(token),
            desired.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{confirmation}");
        let mut execution = desired.clone();
        execution["confirmation"] = confirmation["confirmation"].clone();
        assert_eq!(
            call(
                &router,
                "POST",
                "/v1/admin/deployments",
                Some(other),
                execution.clone()
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/verify",
                Some(other),
                json!({"code":totp(secret,0)})
            )
            .await
            .0,
            StatusCode::OK
        );
        assert_eq!(
            call(
                &router,
                "POST",
                "/v1/admin/workers/enroll",
                Some("security-fixture-bootstrap"),
                json!({"worker_id":"PC01"})
            )
            .await
            .0,
            StatusCode::CREATED
        );
        assert_eq!(
            call(
                &router,
                "POST",
                "/v1/admin/deployments",
                Some(other),
                execution.clone()
            )
            .await
            .0,
            StatusCode::BAD_REQUEST,
            "other session cannot consume confirmation"
        );
        pool.execute(
        "UPDATE cluster_sessions SET mfa_verified_at=now()-interval '49 hours' WHERE user_id=$1"
            .into(),
        vec![id.clone().into()],
    )
    .unwrap();
        assert_eq!(
            call(
                &router,
                "POST",
                "/v1/admin/deployments",
                Some(token),
                execution.clone()
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/verify",
                Some(token),
                json!({"code":totp(secret,1)})
            )
            .await
            .0,
            StatusCode::OK
        );
        let (status, _, deployed) = call(
            &router,
            "POST",
            "/v1/admin/deployments",
            Some(token),
            execution.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{deployed}");
        assert_eq!(
            call(
                &router,
                "POST",
                "/v1/admin/deployments",
                Some(token),
                execution
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            call(
                &router,
                "DELETE",
                "/api/cluster/auth/session",
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::OK
        );
        assert_eq!(
            call(
                &router,
                "POST",
                "/v1/admin/operations/confirm",
                Some(token),
                desired
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            pool.query(
                "SELECT count(*) FROM deployments WHERE created_by=$1".into(),
                vec![id.clone().into()]
            )
            .unwrap()[0]
                .get::<_, i64>(0),
            1
        );
        let audit=pool.query("SELECT actor_json::text,details_json::text,correlation_id FROM audit_log WHERE action LIKE 'mfa.%'".into(),vec![]).unwrap();
        assert!(audit.len() >= 4);
        for row in audit {
            assert!(!row.get::<_, String>(0).contains(secret));
            assert!(!row.get::<_, String>(1).contains(&accepted_code));
            assert!(row.get::<_, Option<String>>(2).is_some());
        }
    });
}

#[test]
fn exact_cors_and_cookie_csrf_cover_native_legacy_media_and_sse_paths() {
    isolated_test(async {
        let _environment = credentials();
        let Some((router, db, _)) = fixture().await else {
            return;
        };
        let (_, login) = create_login(&router, &db, "csrf@example.test", "user").await;
        let token = login["token"].as_str().unwrap();
        let csrf = login["csrf_token"].as_str().unwrap();
        let _origins = TestEnv::set(&[(
            "ALLOWED_ORIGINS",
            "https://dashboard.example.test,http://localhost".into(),
        )]);
        for path in [
            "/v1/jobs",
            "/api/dashboard/chat/completions",
            "/v1/images/generations",
            "/v1/videos/generations",
            "/api/settings",
            "/api/auth/reset-password",
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::post(path)
                        .header("host", "localhost")
                        .header("origin", "https://dashboard.example.test")
                        .header("cookie", format!("auth_token={token}"))
                        .header("content-type", "application/json")
                        .body(Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path}");
            assert_ne!(
                response
                    .headers()
                    .get("access-control-allow-origin")
                    .and_then(|header| header.to_str().ok()),
                Some("*")
            );
        }
        let okay = router
            .clone()
            .oneshot(
                Request::post("/api/cluster/auth/mfa/enroll")
                    .header("host", "localhost")
                    .header("origin", "https://dashboard.example.test")
                    .header("cookie", format!("auth_token={token}"))
                    .header("x-csrf-token", csrf)
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(okay.status(), StatusCode::OK);
        assert_eq!(
            okay.headers()["access-control-allow-origin"],
            "https://dashboard.example.test"
        );
        for origin in [
            "https://dashboard.example.test.attacker.test",
            "https://dashboard.example.test/",
            "null",
            "https://attacker.test",
        ] {
            for (method, path) in [
                ("OPTIONS", "/v1/jobs"),
                ("GET", "/v1/jobs/missing/events"),
                ("POST", "/v1/images/generations"),
            ] {
                let response = router
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method(method)
                            .uri(path)
                            .header("host", "localhost")
                            .header("origin", origin)
                            .header("authorization", format!("Bearer {token}"))
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::FORBIDDEN, "{origin} {path}");
                assert!(
                    response
                        .headers()
                        .get("access-control-allow-origin")
                        .is_none()
                );
            }
        }
        let preflight = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("OPTIONS")
                    .uri("/v1/images/generations")
                    .header("host", "localhost")
                    .header("origin", "https://dashboard.example.test")
                    .header("access-control-request-method", "POST")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            preflight.headers()["access-control-allow-origin"],
            "https://dashboard.example.test"
        );
    });
}

#[test]
fn durable_quota_races_token_context_output_caps_and_admin_visibility() {
    isolated_test(async {
        let url = match std::env::var("TEST_DATABASE_URL") {
            Ok(url) => url,
            Err(_) => return,
        };
        let root = std::env::temp_dir().join(format!(
            "forest-security-quota-{}",
            ninerouter::cluster::protocol::identifier()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let db = Database::open_postgres(
            &Config {
                data_dir: root,
                ..Default::default()
            },
            &url,
        )
        .unwrap();
        let pool = db.pg_backend().unwrap().cluster_pool();
        let cluster = ninerouter::cluster::Cluster::new(Some(pool.clone()));
        cluster.recover().await.unwrap();
        let connection = pool.acquire().await.unwrap();
        connection.client().batch_execute("INSERT INTO users(id,quota_policy_json) VALUES('owner:quota','{\"rpm\":3,\"tpm\":100000,\"max_concurrent\":100,\"max_output_tokens\":64,\"max_context_tokens\":256}'),('admin:reader','{}'); INSERT INTO user_roles VALUES('admin:reader','admin'); INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('quota-model','quota','1','text','llama.cpp','{}','digest','signature',0,0,'fixture')").await.unwrap();
        drop(connection);
        let desired = json!({"model_id":"quota","model_version":"1","workload":"text","input":{"messages":[{"role":"user","content":"hello"}],"max_tokens":32}});
        let mut pending = Vec::new();
        for _ in 0..12 {
            let cluster = cluster.clone();
            let desired = desired.clone();
            pending.push(tokio::spawn(async move {
                cluster.submit("owner:quota", None, &desired).await
            }));
        }
        let mut accepted = Vec::new();
        for task in pending {
            match task.await.unwrap() {
                Ok(job) => accepted.push(job),
                Err(error) => assert!(error.to_string().contains("quota"), "{error}"),
            }
        }
        assert_eq!(accepted.len(), 3);
        assert_eq!(cluster.jobs("admin:reader").await.unwrap().len(), 3);
        assert!(cluster.jobs("owner:foreign").await.unwrap().is_empty());
        assert!(
            cluster
                .job("admin:reader", accepted[0]["id"].as_str().unwrap())
                .await
                .is_ok()
        );
        for (policy, input) in [
            (
                json!({"max_output_tokens":1}),
                json!({"messages":[],"max_tokens":2}),
            ),
            (
                json!({"max_context_tokens":1}),
                json!({"messages":[],"max_tokens":1}),
            ),
            (json!({"tpm":1}), json!({"messages":[],"max_tokens":1})),
            (json!({"rpm":0}), json!({"messages":[],"max_tokens":1})),
            (
                json!({"daily_jobs":0}),
                json!({"messages":[],"max_tokens":1}),
            ),
        ] {
            let user = ninerouter::cluster::protocol::identifier();
            let connection = pool.acquire().await.unwrap();
            connection
                .client()
                .execute(
                    "INSERT INTO users(id,quota_policy_json)VALUES($1,$2::text::jsonb)",
                    &[&user, &policy.to_string()],
                )
                .await
                .unwrap();
            drop(connection);
            let mut request = desired.clone();
            request["input"] = input;
            assert!(
                cluster
                    .submit(&user, None, &request)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("quota")
            );
        }
        let connection = pool.acquire().await.unwrap();
        let row = connection
            .client()
            .query_one(
                "SELECT requests,tokens FROM cluster_quota_usage WHERE user_id='owner:quota'",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(row.get::<_, i64>(0), 3);
        assert!(row.get::<_, i64>(1) > 96);
    });
}

async fn controlled() -> Option<(
    axum::Router,
    Arc<Database>,
    Arc<ninerouter::cluster::Cluster>,
)> {
    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let root = std::env::temp_dir().join(format!(
        "forest-security-control-{}",
        ninerouter::cluster::protocol::identifier()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let config = Arc::new(Config {
        data_dir: root,
        jwt_secret: "security-fixture-session-key".into(),
        ..Default::default()
    });
    let db = Database::open_postgres(&config, &url).unwrap();
    let cluster = ninerouter::cluster::Cluster::with_signing(
        db.pg_backend().unwrap().cluster_pool(),
        ninerouter::cluster::signing::SigningService::from_env().unwrap(),
    );
    cluster.recover().await.unwrap();
    Some((
        ninerouter::cluster::api::router(state(db.clone(), config), cluster.clone()),
        db,
        cluster,
    ))
}

async fn telegram(router: &axum::Router, update: Value, secret: &str) -> (StatusCode, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::post("/telegram/webhook")
                .header("content-type", "application/json")
                .header("x-telegram-bot-api-secret-token", secret)
                .body(Body::from(update.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1_048_576).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

fn message(update: i64, actor: i64, text: &str) -> Value {
    json!({"update_id":update,"message":{"message_id":1,"date":1,"from":{"id":actor,"is_bot":false},"chat":{"id":actor,"type":"private"},"text":text}})
}
fn callback(update: i64, actor: i64, data: &str) -> Value {
    json!({"update_id":update,"callback_query":{"id":format!("callback-{update}"),"from":{"id":actor,"is_bot":false},"message":{"message_id":1,"date":1,"chat":{"id":actor,"type":"private"}},"data":data}})
}

#[test]
fn telegram_exact_dedup_private_numeric_binding_and_fresh_mfa_callbacks() {
    isolated_test(async {
        let _environment = credentials();
        let _telegram = TestEnv::set(&[
            ("TELEGRAM_WEBHOOK_SECRET", "fixture_webhook_secret".into()),
            ("TELEGRAM_ALLOWED_USER_IDS", "1234,2345,9999".into()),
            ("TELEGRAM_ADMIN_IDS", "1234,2345,9999".into()),
        ]);
        let Some((router, db, cluster)) = controlled().await else {
            return;
        };
        let (id, login) = create_login(&router, &db, "telegram@example.test", "admin").await;
        let token = login["token"].as_str().unwrap();
        let (_, _, initial_mfa) = call(&router, "POST", "/api/cluster/auth/mfa/enroll", Some(token), json!({})).await;
        assert_eq!(call(&router, "POST", "/api/cluster/auth/mfa/verify", Some(token), json!({"code":totp(initial_mfa["secret"].as_str().unwrap(),-1)})).await.0, StatusCode::OK);
        for actor in [1234, 2345] {
            assert_eq!(
                call(
                    &router,
                    "POST",
                    "/api/cluster/auth/telegram/link",
                    Some(token),
                    json!({"user_id":id,"telegram_user_id":actor})
                )
                .await
                .0,
                StatusCode::OK
            );
        }
        let valid = message(100, 1234, "/status");
        assert_eq!(
            telegram(&router, valid.clone(), "wrong").await.0,
            StatusCode::UNAUTHORIZED
        );
        let mut group = valid.clone();
        group["message"]["chat"]["type"] = json!("group");
        assert_eq!(
            telegram(&router, group, "fixture_webhook_secret").await.0,
            StatusCode::FORBIDDEN
        );
        let mut missing = valid.clone();
        missing["message"]["from"]["id"] = json!("1234");
        assert_eq!(
            telegram(&router, missing, "fixture_webhook_secret").await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            telegram(
                &router,
                message(100, 9999, "/status"),
                "fixture_webhook_secret"
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        {
            let _alias = TestEnv::set(&[("TELEGRAM_ADMIN_IDS", "2345".into())]);
            assert_eq!(
                telegram(
                    &router,
                    message(8, 1234, "/status"),
                    "fixture_webhook_secret"
                )
                .await
                .0,
                StatusCode::FORBIDDEN,
                "spec allowlist intersects legacy environment restriction"
            );
        }
        assert_eq!(
            telegram(&router, valid.clone(), "fixture_webhook_secret")
                .await
                .0,
            StatusCode::OK
        );
        assert_eq!(
            telegram(&router, valid, "fixture_webhook_secret").await.0,
            StatusCode::OK
        );
        assert_eq!(
            telegram(
                &router,
                message(7, 1234, "/nodes"),
                "fixture_webhook_secret"
            )
            .await
            .0,
            StatusCode::OK,
            "unseen lower IDs must be accepted"
        );
        let pool = db.pg_backend().unwrap().cluster_pool();
        assert_eq!(
            pool.query("SELECT count(*) FROM telegram_updates".into(), vec![])
                .unwrap()[0]
                .get::<_, i64>(0),
            2
        );
        assert_eq!(
            telegram(
                &router,
                message(101, 1234, "/drain PC01"),
                "fixture_webhook_secret"
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        let (_, _, enrollment) = call(
            &router,
            "POST",
            "/api/cluster/auth/mfa/enroll",
            Some(token),
            json!({}),
        )
        .await;
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/confirm",
                Some(token),
                json!({"authenticator_id":enrollment["authenticator_id"],"code":totp(enrollment["secret"].as_str().unwrap(),0)})
            )
            .await
            .0,
            StatusCode::OK
        );
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/telegram/authorize",
                Some(token),
                json!({"telegram_user_id":1234})
            )
            .await
            .0,
            StatusCode::OK
        );
        cluster.enroll("PC01", "admin:token").await.unwrap();
        assert_eq!(
            telegram(
                &router,
                message(102, 1234, "/drain PC01"),
                "fixture_webhook_secret"
            )
            .await
            .0,
            StatusCode::OK
        );
        let row=pool.query("SELECT payload_json::text FROM outbox WHERE topic='telegram.message' AND payload_json ? 'reply_markup' ORDER BY id DESC LIMIT 1".into(),vec![]).unwrap();
        let prompt: Value = serde_json::from_str(row[0].get(0)).unwrap();
        let data = prompt["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
            .as_str()
            .unwrap();
        assert!(data.len() <= 64);
        assert_eq!(
            telegram(&router, callback(103, 2345, data), "fixture_webhook_secret")
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        for invalid in ["inline", "inaccessible", "missing"] {
            let mut update = callback(104, 1234, data);
            if invalid == "inline" {
                update["callback_query"]["inline_message_id"] = json!("inline");
            } else if invalid == "inaccessible" {
                update["callback_query"]["message"]["date"] = json!(0);
            } else {
                update["callback_query"]
                    .as_object_mut()
                    .unwrap()
                    .remove("message");
            }
            assert_eq!(
                telegram(&router, update, "fixture_webhook_secret").await.0,
                StatusCode::FORBIDDEN
            );
        }
        pool.execute(
            "UPDATE telegram_nonces SET expires_at=now()-interval '1 second'".into(),
            vec![],
        )
        .unwrap();
        assert_eq!(
            telegram(&router, callback(105, 1234, data), "fixture_webhook_secret")
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        pool.execute(
            "UPDATE telegram_nonces SET expires_at=now()+interval '1 minute'".into(),
            vec![],
        )
        .unwrap();
        assert_eq!(
            telegram(&router, callback(106, 1234, data), "fixture_webhook_secret")
                .await
                .0,
            StatusCode::OK
        );
        assert_eq!(
            telegram(&router, callback(107, 1234, data), "fixture_webhook_secret")
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            telegram(&router, callback(106, 1234, data), "fixture_webhook_secret")
                .await
                .0,
            StatusCode::OK
        );
        assert_eq!(
            pool.query("SELECT count(*) FROM deployments".into(), vec![])
                .unwrap()[0]
                .get::<_, i64>(0),
            1
        );
        assert_eq!(pool.query("SELECT count(*) FROM outbox WHERE topic='telegram.callback' AND payload_json->>'text'='Operation accepted'".into(),vec![]).unwrap()[0].get::<_,i64>(0),1);
        pool.execute(
            "UPDATE telegram_updates SET state='pending',completed_at=NULL WHERE update_id=106"
                .into(),
            vec![],
        )
        .unwrap();
        assert_eq!(
            telegram(&router, callback(106, 1234, data), "fixture_webhook_secret")
                .await
                .0,
            StatusCode::FORBIDDEN,
            "consumed callbacks remain denied even if admission is retried"
        );
        assert_eq!(
            pool.query("SELECT count(*) FROM deployments".into(), vec![])
                .unwrap()[0]
                .get::<_, i64>(0),
            1
        );
        // Model a crash after the service transaction commits but before webhook
        // nonce/admission completion. Recovery must use source_key even after expiry.
        pool.execute(
            "UPDATE telegram_updates SET state='pending',completed_at=NULL WHERE update_id=106"
                .into(),
            vec![],
        )
        .unwrap();
        pool.execute(
            "UPDATE telegram_nonces SET consumed_at=NULL,expires_at=now()-interval '1 second'"
                .into(),
            vec![],
        )
        .unwrap();
        assert_eq!(
            telegram(&router, callback(106, 1234, data), "fixture_webhook_secret")
                .await
                .0,
            StatusCode::OK
        );
        assert_eq!(
            pool.query("SELECT count(*) FROM deployments".into(), vec![])
                .unwrap()[0]
                .get::<_, i64>(0),
            1
        );
        assert_eq!(
            pool.query(
                "SELECT count(*) FROM outbox WHERE dedup_key='telegram-ack:106'".into(),
                vec![]
            )
            .unwrap()[0]
                .get::<_, i64>(0),
            1
        );
        for (index, text) in ["/status", "/nodes", "/node PC01", "/models", "/jobs"]
            .iter()
            .enumerate()
        {
            assert_eq!(
                telegram(
                    &router,
                    message(200 + index as i64, 1234, text),
                    "fixture_webhook_secret"
                )
                .await
                .0,
                StatusCode::OK,
                "{text}"
            );
        }
        // Browsing uses its own allowlisted callback namespace and preserves the identity gate.
        assert_eq!(telegram(&router,callback(240,1234,"r:nodes:0"),"fixture_webhook_secret").await.0,StatusCode::OK);
        let read: Value = serde_json::from_str(pool.query("SELECT payload_json::text FROM outbox WHERE dedup_key='telegram-read:240'".into(),vec![]).unwrap()[0].get(0)).unwrap();
        assert!(read["text"].as_str().unwrap().contains("PC01"));
        assert!(!read["text"].as_str().unwrap().starts_with('{'));
        assert_eq!(pool.query("SELECT count(*) FROM outbox WHERE dedup_key='telegram-ack:240' AND topic='telegram.callback'".into(),vec![]).unwrap()[0].get::<_,i64>(0),1);
        for (offset,data) in ["r:deploy:0","r:node:../PC01","r:jobs:-1","r:nodes:0:extra"].iter().enumerate() {
            assert_eq!(telegram(&router,callback(241+offset as i64,1234,data),"fixture_webhook_secret").await.0,StatusCode::FORBIDDEN);
        }
        assert_eq!(telegram(&router,callback(245,9999,"r:status:0"),"fixture_webhook_secret").await.0,StatusCode::FORBIDDEN);
        assert_eq!(telegram(&router,message(246,1234,"/status@forest_fixture_bot"),"fixture_webhook_secret").await.0,StatusCode::OK);
        assert_eq!(telegram(&router,message(247,1234,"/drain PC01"),"fixture_webhook_secret").await.0,StatusCode::OK);
        let prompt: Value = serde_json::from_str(pool.query("SELECT payload_json::text FROM outbox WHERE dedup_key='telegram-confirm:247'".into(),vec![]).unwrap()[0].get(0)).unwrap();
        assert!(prompt["text"].as_str().unwrap().contains("Drain workers"));
        assert!(prompt["text"].as_str().unwrap().contains("PC01"));
        let cancel = prompt["reply_markup"]["inline_keyboard"][0][1]["callback_data"].as_str().unwrap();
        assert!(cancel.starts_with("c:"));
        assert_eq!(telegram(&router,callback(248,1234,cancel),"fixture_webhook_secret").await.0,StatusCode::OK);
        let confirm = prompt["reply_markup"]["inline_keyboard"][0][0]["callback_data"].as_str().unwrap();
        assert_eq!(telegram(&router,callback(249,1234,confirm),"fixture_webhook_secret").await.0,StatusCode::FORBIDDEN);
        assert_eq!(telegram(&router,callback(250,1234,cancel),"fixture_webhook_secret").await.0,StatusCode::FORBIDDEN);
        assert_eq!(pool.query("SELECT count(*) FROM deployments".into(),vec![]).unwrap()[0].get::<_,i64>(0),1,"cancel and replay create no deployment");
        let receipt: Value = serde_json::from_str(pool.query("SELECT payload_json::text FROM outbox WHERE dedup_key='telegram-receipt:106'".into(),vec![]).unwrap()[0].get(0)).unwrap();
        let deployment_id: String = pool.query("SELECT id FROM deployments LIMIT 1".into(),vec![]).unwrap()[0].get(0);
        assert!(receipt["text"].as_str().unwrap().contains(&deployment_id));
        assert!(receipt["text"].as_str().unwrap().contains("/cluster/deployments"));
        pool.execute(
        "UPDATE cluster_sessions SET mfa_verified_at=now()-interval '49 hours' WHERE user_id=$1"
            .into(),
        vec![id.clone().into()],
    )
    .unwrap();
        assert_eq!(
            telegram(
                &router,
                message(210, 1234, "/drain PC01"),
                "fixture_webhook_secret"
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(telegram(&router,callback(251,1234,"r:status:0"),"fixture_webhook_secret").await.0,StatusCode::OK,"read-only menu does not require mutation MFA");
        // Bot API requires every inline_keyboard row to be an array, including status Refresh.
        for update_id in [100, 200, 201, 202, 203, 204, 240, 246, 251] {
            let reply: Value = serde_json::from_str(pool.query("SELECT payload_json::text FROM outbox WHERE dedup_key=$1".into(),vec![format!("telegram-read:{update_id}").into()]).unwrap()[0].get(0)).unwrap();
            let rows = reply["reply_markup"]["inline_keyboard"].as_array().expect("inline keyboard array");
            assert!(!rows.is_empty());
            for row in rows {
                let buttons = row.as_array().unwrap_or_else(|| panic!("keyboard row is not an array for update {update_id}"));
                assert!(!buttons.is_empty());
                for button in buttons {
                    assert!(button["text"].as_str().is_some_and(|text| !text.is_empty()));
                    assert!(button["callback_data"].as_str().is_some_and(|data| !data.is_empty() && data.len() <= 64));
                }
            }
        }
        let error: Value = serde_json::from_str(pool.query("SELECT payload_json::text FROM outbox WHERE dedup_key='telegram-error:210'".into(),vec![]).unwrap()[0].get(0)).unwrap();
        assert!(error["text"].as_str().unwrap().contains("/cluster/security#telegram"));
        pool.execute(
            "UPDATE telegram_updates SET state='pending',completed_at=NULL WHERE update_id=210"
                .into(),
            vec![],
        )
        .unwrap();
        pool.execute("UPDATE telegram_admins SET active=false".into(), vec![])
            .unwrap();
        cluster.tick().await.unwrap();
        assert_eq!(
            pool.query(
                "SELECT state FROM telegram_updates WHERE update_id=210".into(),
                vec![]
            )
            .unwrap()[0]
                .get::<_, String>(0),
            "completed"
        );
    });
}

#[test]
fn cookie_reauthentication_status_revocation_and_standalone_csrf_are_consistent() {
    isolated_test(async {
        let _environment = credentials();
        let Some((router, db, _cluster)) = controlled().await else {
            return;
        };
        let (id, login) = create_login(&router, &db, "cookie@example.test", "operator").await;
        let token = login["token"].as_str().unwrap();
        let pool = db.pg_backend().unwrap().cluster_pool();
        let (status, _, session) = call(
            &router,
            "GET",
            "/api/cluster/auth/session",
            Some(token),
            json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(session["authenticated"], true);
        assert_eq!(session["role"], "operator");
        assert_eq!(session["csrf_token"], login["csrf_token"]);
        assert_eq!(
            call(&router, "GET", "/v1/admin/workers", Some(token), json!({}))
                .await
                .0,
            StatusCode::OK
        );
        for (method, path) in [
            ("GET", "/api/admin/users"),
            ("POST", "/v1/admin/workers/enroll"),
        ] {
            assert_eq!(
                call(
                    &router,
                    method,
                    path,
                    Some(token),
                    json!({"worker_id":"PC01"})
                )
                .await
                .0,
                StatusCode::FORBIDDEN
            );
        }
        let response = router
            .clone()
            .oneshot(
                Request::post("/api/cluster/auth/mfa/enroll")
                    .header("host", "localhost")
                    .header("origin", "http://localhost")
                    .header("cookie", format!("auth_token={token}"))
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::FORBIDDEN,
            "standalone route requires CSRF"
        );
        pool.execute(
            "UPDATE cluster_sessions SET expires_at=now()-interval '1 second' WHERE user_id=$1"
                .into(),
            vec![id.clone().into()],
        )
        .unwrap();
        assert_eq!(
            call(
                &router,
                "GET",
                "/api/cluster/auth/session",
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
        for origin in [None, Some("https://evil.test"), Some("http://localhost")] {
            let mut request = Request::post("/api/cluster/auth/login")
                .header("host", "localhost")
                .header("cookie", format!("auth_token={token}"))
                .header("content-type", "application/json");
            if let Some(origin) = origin {
                request = request.header("origin", origin);
            }
            let response=router.clone().oneshot(request.body(Body::from(json!({"email":"cookie@example.test","password":"temporary-fixture-credential"}).to_string())).unwrap()).await.unwrap();
            assert_eq!(
                response.status(),
                if origin == Some("http://localhost") {
                    StatusCode::OK
                } else {
                    StatusCode::FORBIDDEN
                }
            );
        }
        let (_, _, fresh) = call(
            &router,
            "POST",
            "/api/cluster/auth/login",
            None,
            json!({"email":"cookie@example.test","password":"temporary-fixture-credential"}),
        )
        .await;
        let fresh = fresh["token"].as_str().unwrap();
        assert_eq!(
            call(
                &router,
                "PATCH",
                &format!("/api/admin/users/{id}"),
                Some("security-fixture-bootstrap"),
                json!({"role":"user"})
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call(&router, "GET", "/v1/admin/workers", Some(fresh), json!({}))
                .await
                .0,
            StatusCode::OK
        );
    });
}

#[test]
fn bootstrap_login_is_persisted_supports_mfa_and_returns_legacy_status_flags() {
    isolated_test(async {
        let _environment = credentials();
        let _bootstrap =
            TestEnv::set(&[("INITIAL_PASSWORD", "explicit-bootstrap-credential".into())]);
        let Some((router, _db, _)) = fixture().await else {
            return;
        };
        let response = router
            .clone()
            .oneshot(
                Request::post("/api/auth/login")
                    .header("host", "localhost")
                    .header("origin", "http://localhost")
                    .header("cookie", "auth_token=expired")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"password":"explicit-bootstrap-credential"}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let login: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1048576).await.unwrap())
                .unwrap();
        let token = login["token"].as_str().unwrap();
        assert!(login["csrf_token"].as_str().is_some());
        let (status, _, session) =
            call(&router, "GET", "/api/auth/status", Some(token), json!({})).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(session["authenticated"], true);
        assert_eq!(session["id"], "admin:dashboard");
        assert_eq!(session["role"], "admin");
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/enroll",
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::OK
        );
        assert_eq!(
            call(&router, "POST", "/api/auth/logout", Some(token), json!({}))
                .await
                .0,
            StatusCode::OK
        );
        assert_eq!(
            call(&router, "GET", "/api/auth/status", Some(token), json!({}))
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
    });
}

#[test]
fn mfa_config_tampering_future_assurance_disable_and_reenrollment_fail_closed() {
    isolated_test(async {
        let _environment = credentials();
        let Some((router, db, _)) = controlled().await else {
            return;
        };
        let (id, login) = create_login(&router, &db, "mfa-state@example.test", "admin").await;
        let token = login["token"].as_str().unwrap();
        {
            let _bad = TestEnv::set(&[("FOREST_MFA_KEY_B64", "bad-key".into())]);
            assert_eq!(
                call(
                    &router,
                    "POST",
                    "/api/cluster/auth/mfa/enroll",
                    Some(token),
                    json!({})
                )
                .await
                .0,
                StatusCode::BAD_REQUEST
            );
        }
        let (_, _, enrollment) = call(
            &router,
            "POST",
            "/api/cluster/auth/mfa/enroll",
            Some(token),
            json!({}),
        )
        .await;
        let secret = enrollment["secret"].as_str().unwrap();
        let pool = db.pg_backend().unwrap().cluster_pool();
        pool.execute(
            "UPDATE user_authenticators SET secret_enc='tampered' WHERE user_id=$1 AND state='pending'".into(),
            vec![id.clone().into()],
        )
        .unwrap();
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/verify",
                Some(token),
                json!({"code":totp(secret,-1)})
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        let (_, _, enrollment) = call(
            &router,
            "POST",
            "/api/cluster/auth/mfa/enroll",
            Some(token),
            json!({}),
        )
        .await;
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/verify",
                Some(token),
                json!({"code":totp(enrollment["secret"].as_str().unwrap(),-1),"authenticator_id":enrollment["authenticator_id"],"enrollment":true})
            )
            .await
            .0,
            StatusCode::OK
        );
        let (_, _, rotation) = call(
            &router,
            "POST",
            "/api/cluster/auth/mfa/enroll",
            Some(token),
            json!({}),
        )
        .await;
        pool.execute(
        "UPDATE cluster_sessions SET mfa_verified_at=now()-interval '49 hours' WHERE user_id=$1"
            .into(),
        vec![id.clone().into()],
    )
    .unwrap();
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/verify",
                Some(token),
                json!({"code":totp(enrollment["secret"].as_str().unwrap(),0)})
            )
            .await
            .0,
            StatusCode::OK,
            "abandoned rotation must preserve the active authenticator"
        );
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/verify",
                Some(token),
                json!({"code":totp(rotation["secret"].as_str().unwrap(),1),"authenticator_id":rotation["authenticator_id"],"enrollment":true})
            )
            .await
            .0,
            StatusCode::OK,
            "verified additional authenticator is activated atomically"
        );
        pool.execute(
        "UPDATE cluster_sessions SET mfa_verified_at=now()+interval '1 minute' WHERE user_id=$1"
            .into(),
        vec![id.clone().into()],
    )
    .unwrap();
        assert_eq!(
            call(
                &router,
                "POST",
                "/v1/admin/operations/confirm",
                Some(token),
                json!({"action":"DRAIN","workers":["PC01"]})
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/enroll",
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        pool.execute(
            "UPDATE cluster_sessions SET mfa_verified_at=now() WHERE user_id=$1".into(),
            vec![id.clone().into()],
        )
        .unwrap();
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/disable",
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::OK
        );
        assert_eq!(
            call(
                &router,
                "GET",
                "/api/cluster/auth/session",
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
        let (_, _, login) = call(
            &router,
            "POST",
            "/api/cluster/auth/login",
            None,
            json!({"email":"mfa-state@example.test","password":"temporary-fixture-credential"}),
        )
        .await;
        let token = login["token"].as_str().unwrap();
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/enroll",
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::OK
        );
        let row=pool.query("SELECT mfa_enabled,mfa_secret_enc IS NULL,EXISTS(SELECT 1 FROM user_authenticators WHERE user_id=$1 AND state='pending') FROM users WHERE id=$1".into(),vec![id.into()]).unwrap();
        assert!(!row[0].get::<_, bool>(0));
        assert!(row[0].get::<_, bool>(1));
        assert!(row[0].get::<_, bool>(2));
    });
}

#[test]
fn review_fix_slow_delivery_keeps_scheduler_live_beyond_twenty_seconds() {
    isolated_test(async {
        let _credentials = credentials();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = calls.clone();
        let transport = axum::Router::new().route(
            "/{method}",
            axum::routing::post(move || {
                let observed = observed.clone();
                async move {
                    observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                    axum::Json(json!({"ok":true}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _transport = TestEnv::set(&[(
            "FOREST_TELEGRAM_TEST_URL",
            format!("http://{}", listener.local_addr().unwrap()),
        )]);
        let server = tokio::spawn(async move { axum::serve(listener, transport).await.unwrap() });
        let Some((router, db, _)) = fixture().await else {
            server.abort();
            return;
        };
        ready(&router).await;
        let pool = db.pg_backend().unwrap().cluster_pool();
        pool.acquire().await.unwrap().client().batch_execute("INSERT INTO outbox(topic,payload_json) SELECT 'telegram.message','{\"chat_id\":1234,\"text\":\"slow fixture\"}'::jsonb FROM generate_series(1,8); INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('slow','slow','1','text','llama.cpp','{}','hash','signature',0,0,'fixture')").await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while calls.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let started = tokio::time::Instant::now();
        while started.elapsed() < std::time::Duration::from_secs(28) {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            assert_eq!(
                call(&router, "GET", "/ready", None, json!({})).await.0,
                StatusCode::OK,
                "slow delivery must not stop scheduler renewal"
            );
        }
        let (status, _, job) = call(
            &router,
            "POST",
            "/v1/jobs",
            Some("security-fixture-bootstrap"),
            json!({"workload":"text","model_id":"slow","model_version":"1","input":"hello"}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "admission after28s: {job}");
        let renewed = pool
            .query(
                "SELECT renewed_at>now()-interval '2 seconds' FROM cluster_master".into(),
                vec![],
            )
            .unwrap();
        assert!(renewed[0].get::<_, bool>(0));
        assert!(
            calls.load(std::sync::atomic::Ordering::SeqCst) >= 6,
            "supervisor must start another real HTTP batch after the25s batch deadline"
        );
        server.abort();
    });
}

#[test]
fn review_fix_version_update_uses_current_persisted_admin_and_fresh_mfa() {
    isolated_test(async {
        let _credentials = credentials();
        let _development = TestEnv::set(&[("NODE_ENV", "development".into())]);
        let Some((router, db, config)) = fixture().await else {
            return;
        };
        ready(&router).await;
        for token in [
            ninerouter::auth::create_dashboard_jwt(&config.jwt_secret),
            ninerouter::sso_misc_api::create_dashboard_jwt_with_claims(
                &config.jwt_secret,
                json!({"oidcSub":"unbound"}),
            ),
        ] {
            assert_eq!(
                call(
                    &router,
                    "POST",
                    "/api/version/update",
                    Some(&token),
                    json!({})
                )
                .await
                .0,
                StatusCode::UNAUTHORIZED
            );
        }
        let (id, login) = create_login(&router, &db, "updater@example.test", "admin").await;
        let token = login["token"].as_str().unwrap();
        let (status, _, denied) = call(
            &router,
            "POST",
            "/api/version/update",
            Some(token),
            json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_ne!(
            denied["message"], "Update is only available in production build (9router CLI)",
            "unassured admin must fail before production boundary"
        );
        let (_, _, enrollment) = call(
            &router,
            "POST",
            "/api/cluster/auth/mfa/enroll",
            Some(token),
            json!({}),
        )
        .await;
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/cluster/auth/mfa/verify",
                Some(token),
                json!({"code":totp(enrollment["secret"].as_str().unwrap(),0)})
            )
            .await
            .0,
            StatusCode::OK
        );
        let (status, _, allowed) = call(
            &router,
            "POST",
            "/api/version/update",
            Some(token),
            json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            allowed["message"], "Update is only available in production build (9router CLI)",
            "assured admin passes auth, without invoking updater"
        );
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/version/update",
                Some("security-fixture-bootstrap"),
                json!({})
            )
            .await
            .0,
            StatusCode::FORBIDDEN,
            "automation token has no MFA"
        );
        let pool = db.pg_backend().unwrap().cluster_pool();
        pool.execute(
        "UPDATE cluster_sessions SET mfa_verified_at=now()-interval '49 hours' WHERE user_id=$1"
            .into(),
        vec![id.clone().into()],
    )
    .unwrap();
        let (_, _, stale) = call(
            &router,
            "POST",
            "/api/version/update",
            Some(token),
            json!({}),
        )
        .await;
        assert_ne!(stale["message"], allowed["message"]);
        pool.execute(
            "UPDATE users SET status='disabled' WHERE id=$1".into(),
            vec![id.clone().into()],
        )
        .unwrap();
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/version/update",
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
        pool.execute(
            "UPDATE users SET status='active' WHERE id=$1".into(),
            vec![id.clone().into()],
        )
        .unwrap();
        pool.execute(
            "UPDATE user_roles SET role_id='operator' WHERE user_id=$1".into(),
            vec![id.clone().into()],
        )
        .unwrap();
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/version/update",
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
        pool.execute(
            "UPDATE user_roles SET role_id='admin' WHERE user_id=$1".into(),
            vec![id.clone().into()],
        )
        .unwrap();
        pool.execute(
            "UPDATE cluster_sessions SET revoked_at=now() WHERE user_id=$1".into(),
            vec![id.into()],
        )
        .unwrap();
        assert_eq!(
            call(
                &router,
                "POST",
                "/api/version/update",
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
    });
}

#[test]
fn review_fix_alert_recipient_intersection_is_rechecked_on_retry() {
    isolated_test(async {
        let _credentials = credentials();
        let _restriction = TestEnv::set(&[
            ("TELEGRAM_ADMIN_IDS", "1234,2345".into()),
            ("TELEGRAM_ALLOWED_USER_IDS", "1234".into()),
        ]);
        let Some((_, db, cluster)) = controlled().await else {
            return;
        };
        let pool = db.pg_backend().unwrap().cluster_pool();
        pool.acquire().await.unwrap().client().batch_execute("INSERT INTO users(id)VALUES('alert-admin'),('alert-operator'); INSERT INTO user_roles VALUES('alert-admin','admin'),('alert-operator','operator'); INSERT INTO telegram_admins(telegram_user_id,user_id)VALUES(1234,'alert-admin'),(2345,'alert-admin'),(3456,'alert-operator'); INSERT INTO outbox(topic,dedup_key,payload_json)VALUES('alert.worker_offline','restricted-fixture','{}')").await.unwrap();
        let calls = Arc::new(tokio::sync::Mutex::new(Vec::<i64>::new()));
        let observed = calls.clone();
        let transport = axum::Router::new().route(
            "/sendMessage",
            axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
                let observed = observed.clone();
                async move {
                    observed
                        .lock()
                        .await
                        .push(body["chat_id"].as_i64().unwrap());
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        axum::Json(json!({"ok":false})),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, transport).await.unwrap() });
        assert_eq!(
            cluster.dispatch_outbox_to_fixture(&endpoint).await.unwrap(),
            1
        );
        assert_eq!(*calls.lock().await, vec![1234]);
        let _changed = TestEnv::set(&[
            ("TELEGRAM_ADMIN_IDS", "2345,3456".into()),
            ("TELEGRAM_ALLOWED_USER_IDS", "2345,3456".into()),
        ]);
        pool.execute("UPDATE outbox SET available_at=now()-interval '1 second' WHERE dedup_key='restricted-fixture'".into(),vec![]).unwrap();
        assert_eq!(
            cluster.dispatch_outbox_to_fixture(&endpoint).await.unwrap(),
            1
        );
        assert_eq!(
            *calls.lock().await,
            vec![1234, 2345],
            "retry must use current environment restriction and persisted admin role"
        );
        let _malformed = TestEnv::set(&[("TELEGRAM_ADMIN_IDS", "2345,invalid".into())]);
        pool.execute("UPDATE outbox SET available_at=now()-interval '1 second' WHERE dedup_key='restricted-fixture'".into(),vec![]).unwrap();
        assert_eq!(
            cluster.dispatch_outbox_to_fixture(&endpoint).await.unwrap(),
            1
        );
        assert_eq!(
            *calls.lock().await,
            vec![1234, 2345],
            "malformed restriction must disclose nothing"
        );
        server.abort();
    });
}

#[test]
fn outbox_local_http_protocol_retry_backoff_dedup_and_exhaustion() {
    isolated_test(async {
        let _environment = credentials();
        let Some((_router, db, cluster)) = controlled().await else {
            return;
        };
        let pool = db.pg_backend().unwrap().cluster_pool();
        let connection = pool.acquire().await.unwrap();
        connection.client().batch_execute("INSERT INTO users(id) VALUES('admin:alerts'); INSERT INTO user_roles VALUES('admin:alerts','admin'); INSERT INTO telegram_admins(telegram_user_id,user_id)VALUES(1234,'admin:alerts'); INSERT INTO workers(id,status,disk_free_bytes)VALUES('PC01','unhealthy',1)").await.unwrap();
        drop(connection);
        cluster.tick().await.unwrap();
        cluster.tick().await.unwrap();
        assert_eq!(
            pool.query(
                "SELECT count(*) FROM outbox WHERE topic LIKE 'alert.%'".into(),
                vec![]
            )
            .unwrap()[0]
                .get::<_, i64>(0),
            2
        );
        assert_eq!(
            cluster.dispatch_alert_outbox().await.unwrap(),
            0,
            "dispatch remains disabled by default"
        );
        assert!(
            cluster
                .dispatch_outbox_to_fixture("https://api.telegram.org/bot-real-token")
                .await
                .is_err()
        );
        pool.execute("INSERT INTO outbox(topic,dedup_key,payload_json)VALUES('telegram.callback','callback-fixture','{\"callback_query_id\":\"fixture-callback\",\"text\":\"accepted\"}')".into(),vec![]).unwrap();
        let calls = Arc::new(tokio::sync::Mutex::new(Vec::<(String, Value)>::new()));
        let sent = calls.clone();
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = count.clone();
        let fixture = axum::Router::new().route(
            "/{method}",
            axum::routing::post(
                move |axum::extract::Path(method): axum::extract::Path<String>,
                      axum::Json(value): axum::Json<Value>| {
                    let sent = sent.clone();
                    let counter = counter.clone();
                    async move {
                        sent.lock().await.push((method, value));
                        if counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                            (
                                StatusCode::TOO_MANY_REQUESTS,
                                axum::Json(json!({"ok":false})),
                            )
                        } else {
                            (StatusCode::OK, axum::Json(json!({"ok":true})))
                        }
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, fixture).await.unwrap() });
        assert_eq!(
            cluster.dispatch_outbox_to_fixture(&endpoint).await.unwrap(),
            3
        );
        let row=pool.query("SELECT attempts,dispatched_at IS NULL,available_at>now(),last_error FROM outbox ORDER BY id LIMIT 1".into(),vec![]).unwrap();
        assert_eq!(row[0].get::<_, i32>(0), 1);
        assert!(row[0].get::<_, bool>(1));
        assert!(row[0].get::<_, bool>(2));
        assert_eq!(row[0].get::<_, String>(3), "Telegram delivery failed");
        assert_eq!(
            cluster.dispatch_outbox_to_fixture(&endpoint).await.unwrap(),
            0,
            "retry respects backoff"
        );
        pool.execute(
            "UPDATE outbox SET available_at=now()-interval '1 second' WHERE dispatched_at IS NULL"
                .into(),
            vec![],
        )
        .unwrap();
        assert_eq!(
            cluster.dispatch_outbox_to_fixture(&endpoint).await.unwrap(),
            1
        );
        let sent = calls.lock().await;
        assert_eq!(sent.len(), 4);
        assert!(
            sent.iter()
                .any(|(method, body)| method == "answerCallbackQuery"
                    && body["callback_query_id"] == "fixture-callback")
        );
        assert!(
            sent.iter()
                .any(|(method, body)| method == "sendMessage" && body["chat_id"] == 1234)
        );
        drop(sent);
        pool.execute("INSERT INTO outbox(topic,dedup_key,payload_json,attempts)VALUES('telegram.message','exhausted','{}',8)".into(),vec![]).unwrap();
        assert_eq!(
            cluster.dispatch_outbox_to_fixture(&endpoint).await.unwrap(),
            0
        );
        server.abort();
    });
}

#[test]
fn actual_worker_failures_offline_and_deployment_transitions_enqueue_sanitized_alerts() {
    isolated_test(async {
        let _environment = credentials();
        let Some((_router, db, cluster)) = controlled().await else {
            return;
        };
        let pool = db.pg_backend().unwrap().cluster_pool();
        pool.execute("INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version) VALUES('alert-model','exact','1','text','llama.cpp','{}','sha256','signature',100,10,'r1')".into(),vec![]).unwrap();
        let enrollment = cluster.enroll("PC01", "admin").await.unwrap();
        let auth = cluster.connect_worker("PC01", &enrollment).await.unwrap();
        let inventory = json!({"models":[{"model_id":"exact","version":"1","manifest_sha256":"sha256","runtime_version":"r1","verified":true,"is_loaded":true}],"vram_total_mb":1024,"vram_free_mb":1024,"disk_free_bytes":10_000_000_000i64,"capacity":1,"runtime_healthy":true});
        for reason in [
            "CUDA OOM contains-private-token",
            "disk full contains-private-token",
        ] {
            cluster
                .register("PC01", &auth.session_id, &inventory)
                .await
                .unwrap();
            cluster.submit("owner:alerts",None,&json!({"model_id":"exact","model_version":"1","workload":"text","input":{"prompt":"hello"}})).await.unwrap();
            let assignment = cluster.reserve().await.unwrap().unwrap();
            let frame = |kind: &str, seq: i64| {
                ninerouter::cluster::protocol::Frame::decode(&json!({"v":1,"type":kind,"session_id":auth.session_id,"ts":chrono::Utc::now().to_rfc3339(),"seq":seq,"job_id":assignment["job_id"],"attempt_id":assignment["attempt_id"],"lease_id":assignment["lease_id"],"error":reason}).to_string()).unwrap()
            };
            cluster
                .apply_frame("PC01", &frame("JOB_ACCEPT", 1))
                .await
                .unwrap();
            cluster
                .apply_frame("PC01", &frame("JOB_FAILED", 2))
                .await
                .unwrap();
            assert!(
                !cluster
                    .apply_frame("PC01", &frame("JOB_FAILED", 2))
                    .await
                    .unwrap_or(false)
            );
        }
        let rows = pool
            .query(
                "SELECT payload_json::text FROM outbox WHERE topic='alert.runtime' ORDER BY id"
                    .into(),
                vec![],
            )
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows[0].get::<_, String>(0).contains("GPU job failure"));
        assert!(rows[1].get::<_, String>(0).contains("disk job failure"));
        for row in rows {
            assert!(!row.get::<_, String>(0).contains("contains-private-token"));
        }
        pool.execute("UPDATE workers SET status='offline',last_heartbeat_at=now()-interval '1 minute' WHERE id='PC01'".into(),vec![]).unwrap();
        pool.execute("INSERT INTO deployments(id,action,target_selector_json,status,created_by)VALUES('alert-failed','DRAIN','{}','FAILED','owner:alerts')".into(),vec![]).unwrap();
        cluster.tick().await.unwrap();
        cluster.tick().await.unwrap();
        for topic in ["alert.worker_offline", "alert.deployment"] {
            assert_eq!(
                pool.query(
                    "SELECT count(*) FROM outbox WHERE topic=$1".into(),
                    vec![topic.into()]
                )
                .unwrap()[0]
                    .get::<_, i64>(0),
                1,
                "{topic}"
            );
        }
    });
}

#[test]
fn telegram_setup_keeps_secrets_server_side_and_requires_current_admin_assurance() {
    isolated_test(async {
        let _credentials = credentials();
        let calls = Arc::new(std::sync::Mutex::new(Vec::<(String, Value)>::new()));
        let mode = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fixture = axum::Router::new().route("/{method}", axum::routing::post({
            let calls = calls.clone(); let mode = mode.clone();
            move |axum::extract::Path(method): axum::extract::Path<String>, axum::Json(body): axum::Json<Value>| {
                let calls = calls.clone(); let mode = mode.clone();
                async move {
                    calls.lock().unwrap().push((method.clone(), body));
                    use axum::response::IntoResponse;
                    match mode.load(std::sync::atomic::Ordering::SeqCst) {
                        1 => return axum::Json(json!({"ok":false,"description":"private-fixture-token-must-never-leak"})).into_response(),
                        2 => return (StatusCode::OK, "x".repeat(70_000)).into_response(),
                        3 => return (StatusCode::TEMPORARY_REDIRECT, [("location", "/should-not-follow")]).into_response(),
                        _ => {}
                    }
                    if mode.load(std::sync::atomic::Ordering::SeqCst) == 4 && method == "setMyCommands" {
                        return axum::Json(json!({"ok":false})).into_response();
                    }
                    let result = match method.as_str() {
                        "getMe" => json!({"id":11223344,"is_bot":true,"username":"forest_fixture_bot"}),
                        "getWebhookInfo" => json!({"url":"https://forest.example.com/telegram/webhook","pending_update_count":0}),
                        _ => json!(true),
                    };
                    axum::Json(json!({"ok":true,"result":result})).into_response()
                }
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, fixture).await.unwrap() });
        let _telegram = TestEnv::set(&[
            ("FOREST_TELEGRAM_TEST_URL", endpoint),
            ("TELEGRAM_WEBHOOK_URL", "https://forest.example.com/telegram/webhook".into()),
            ("TELEGRAM_WEBHOOK_SECRET", "private_fixture_secret".into()),
            ("TELEGRAM_ADMIN_IDS", "1234,2345".into()),
            ("TELEGRAM_ALLOWED_USER_IDS", "1234".into()),
        ]);
        let Some((router, db, cluster)) = controlled().await else { task.abort(); return; };
        let route = "/api/cluster/admin/telegram";
        let (id, login) = create_login(&router, &db, "setup-admin@fixture.invalid", "admin").await;
        let token = login["token"].as_str().unwrap();
        let (_, ordinary) = create_login(&router, &db, "setup-user@fixture.invalid", "user").await;
        for access in [None, Some("security-fixture-bootstrap"), ordinary["token"].as_str()] {
            assert!(!call(&router, "GET", route, access, json!({})).await.0.is_success());
        }
        let (_, _, status) = call(&router, "GET", route, Some(token), json!({})).await;
        assert_eq!(status["configured"]["transport"], true);
        assert_eq!(status["mfa_fresh"], false);
        assert!(!status.to_string().contains("private_fixture_secret"));
        assert!(calls.lock().unwrap().is_empty(), "status must be offline-only");
        for suffix in ["webhook", "test"] {
            assert_eq!(call(&router, "POST", &format!("{route}/{suffix}"), Some(token), json!({"telegram_user_id":1234})).await.0, StatusCode::FORBIDDEN);
        }
        let (_, _, enrollment) = call(&router,"POST","/api/cluster/auth/mfa/enroll",Some(token),json!({})).await;
        assert_eq!(call(&router,"POST","/api/cluster/auth/mfa/verify",Some(token),json!({"code":totp(enrollment["secret"].as_str().unwrap(),-1)})).await.0,StatusCode::OK);
        assert_eq!(call(&router,"POST","/api/cluster/auth/telegram/link",Some(token),json!({"user_id":id,"telegram_user_id":1234})).await.0,StatusCode::OK);
        assert_eq!(call(&router,"POST","/api/cluster/auth/telegram/authorize",Some(token),json!({"telegram_user_id":1234})).await.0,StatusCode::OK);
        let (_, _, status) = call(&router,"GET",route,Some(token),json!({})).await;
        assert_eq!(status["mfa_fresh"],true);
        assert!(status["bindings"][0]["authorized_until_epoch"].as_i64().unwrap() > chrono::Utc::now().timestamp());
        let (_, _, probe) = call(&router,"POST",&format!("{route}/probe"),Some(token),json!({})).await;
        assert_eq!(probe["bot"]["username"],"forest_fixture_bot");
        assert_eq!(probe["webhook"]["matches_configured"],true);
        assert_eq!(call(&router,"POST",&format!("{route}/webhook"),Some(token),json!({"url":"https://ignored.invalid/"})).await.0,StatusCode::OK);
        let registration = calls.lock().unwrap().iter().find(|(method,_)| method == "setWebhook").unwrap().1.clone();
        assert_eq!(registration["url"],"https://forest.example.com/telegram/webhook");
        assert_eq!(registration["secret_token"],"private_fixture_secret");
        assert_eq!(registration["allowed_updates"],json!(["message","callback_query"]));
        assert_eq!(registration["drop_pending_updates"],false);
        let commands = calls.lock().unwrap().iter().find(|(method,_)|method=="setMyCommands").unwrap().1.clone();
        assert_eq!(commands["scope"]["type"],"all_private_chats");
        assert!(commands["commands"].as_array().unwrap().iter().any(|command|command["command"]=="nodes"));
        mode.store(4,std::sync::atomic::Ordering::SeqCst);
        let (failed,_,failure) = call(&router,"POST",&format!("{route}/webhook"),Some(token),json!({})).await;
        assert_eq!(failed,StatusCode::BAD_REQUEST);
        assert_ne!(failure["registered"],true,"menu failure must not claim completed provisioning");
        mode.store(0,std::sync::atomic::Ordering::SeqCst);
        for invalid in [0,-1,9999,2345] {
            assert_eq!(call(&router,"POST",&format!("{route}/test"),Some(token),json!({"telegram_user_id":invalid})).await.0,StatusCode::BAD_REQUEST);
        }
        let (status, _, queued) = call(&router,"POST",&format!("{route}/test"),Some(token),json!({"telegram_user_id":1234})).await;
        assert_eq!(status,StatusCode::OK); assert_eq!(queued["queued"],true);
        cluster.dispatch_alert_outbox().await.unwrap();
        assert!(calls.lock().unwrap().iter().any(|(method,body)| method == "sendMessage" && body["chat_id"] == 1234));
        let pool = db.pg_backend().unwrap().cluster_pool();
        pool.execute("UPDATE telegram_admins SET user_id=(SELECT id FROM users WHERE email='setup-user@fixture.invalid') WHERE telegram_user_id=1234".into(),vec![]).unwrap();
        assert_eq!(call(&router,"POST",&format!("{route}/test"),Some(token),json!({"telegram_user_id":1234})).await.0,StatusCode::BAD_REQUEST);
        for bad in ["http://localhost/telegram/webhook","https://127.0.0.1/telegram/webhook","https://forest.example.com/other"] {
            let _url = TestEnv::set(&[("TELEGRAM_WEBHOOK_URL",bad.into())]);
            assert_eq!(call(&router,"POST",&format!("{route}/webhook"),Some(token),json!({})).await.0,StatusCode::BAD_REQUEST);
        }
        for failure in [1,2,3] {
            mode.store(failure,std::sync::atomic::Ordering::SeqCst);
            let (status,_,body) = call(&router,"POST",&format!("{route}/probe"),Some(token),json!({})).await;
            assert_eq!(status,StatusCode::BAD_REQUEST);
            assert!(!body.to_string().contains("private-fixture-token"));
        }
        assert!(!calls.lock().unwrap().iter().any(|(method,_)| method == "should-not-follow"));
        pool.execute("UPDATE cluster_sessions SET mfa_verified_at=now()-interval '49 hours'".into(),vec![]).unwrap();
        assert_eq!(call(&router,"POST",&format!("{route}/webhook"),Some(token),json!({})).await.0,StatusCode::FORBIDDEN);
        pool.execute("UPDATE users SET status='disabled' WHERE id=$1".into(),vec![id.into()]).unwrap();
        assert!(!call(&router,"GET",route,Some(token),json!({})).await.0.is_success());
        task.abort();
    });
}

#[test]
fn telegram_people_require_assurance_preserve_ownership_and_revoke_authority() {
    isolated_test(async {
        let _environment = credentials();
        let _telegram = TestEnv::set(&[("TELEGRAM_ALLOWED_USER_IDS", "".into()), ("TELEGRAM_ADMIN_IDS", "".into())]);
        let Some((router, db, _cluster)) = controlled().await else { return; };
        let (id, login) = create_login(&router, &db, "people-admin@example.test", "admin").await;
        let (operator, _) = create_login(&router, &db, "people-operator@example.test", "operator").await;
        let (ordinary, _) = create_login(&router, &db, "people-user@example.test", "user").await;
        let token = login["token"].as_str().unwrap();
        let route = "/api/cluster/admin/telegram/bindings";
        let body = json!({"user_id":id,"telegram_user_id":1234});
        for endpoint in [route, "/api/cluster/auth/telegram/link"] {
            assert_eq!(call(&router,"POST",endpoint,Some("security-fixture-bootstrap"),body.clone()).await.0,StatusCode::FORBIDDEN);
            assert!(!call(&router,"POST",endpoint,Some(token),body.clone()).await.0.is_success());
        }
        let (_,_,mfa)=call(&router,"POST","/api/cluster/auth/mfa/enroll",Some(token),json!({})).await;
        assert_eq!(call(&router,"POST","/api/cluster/auth/mfa/verify",Some(token),json!({"code":totp(mfa["secret"].as_str().unwrap(),-1)})).await.0,StatusCode::OK);
        for (person, account) in [(1234, &id), (2345, &operator)] {
            assert_eq!(call(&router,"POST",route,Some(token),json!({"user_id":account,"telegram_user_id":person})).await.0,StatusCode::OK);
        }
        for invalid in [json!(0),json!(-1),json!("1234"),json!(9007199254740992_i64)] {
            assert_eq!(call(&router,"POST",route,Some(token),json!({"user_id":id,"telegram_user_id":invalid})).await.0,StatusCode::BAD_REQUEST);
        }
        assert_eq!(call(&router,"POST",route,Some(token),json!({"user_id":ordinary,"telegram_user_id":3456})).await.0,StatusCode::BAD_REQUEST);
        assert_eq!(call(&router,"POST","/api/cluster/auth/telegram/link",Some(token),json!({"user_id":operator,"telegram_user_id":1234})).await.0,StatusCode::BAD_REQUEST);
        assert_eq!(call(&router,"POST","/api/cluster/auth/telegram/authorize",Some(token),json!({"telegram_user_id":2345})).await.0,StatusCode::BAD_REQUEST);
        assert_eq!(call(&router,"POST","/api/cluster/auth/telegram/authorize",Some(token),json!({"telegram_user_id":1234})).await.0,StatusCode::OK);
        assert_eq!(call(&router,"POST",route,Some(token),body.clone()).await.0,StatusCode::OK);
        let pool=db.pg_backend().unwrap().cluster_pool();
        assert!(pool.query("SELECT session_hash FROM telegram_admins WHERE telegram_user_id=1234".into(),vec![]).unwrap()[0].get::<_,Option<String>>(0).is_some(),"idempotent add keeps own authority");
        let (_,_,status)=call(&router,"GET","/api/cluster/admin/telegram",Some(token),json!({})).await;
        assert_eq!(status["bindings"].as_array().unwrap().len(),2);
        assert!(status["accounts"].as_array().unwrap().iter().any(|a|a["id"]==operator));
        assert!(!status["accounts"].as_array().unwrap().iter().any(|a|a["id"]==ordinary));
        pool.execute("INSERT INTO telegram_nonces(nonce_hash,telegram_user_id,action,payload_json,expires_at)VALUES('people-nonce',1234,'DRAIN','{}',now()+interval '2 minutes')".into(),vec![]).unwrap();
        assert_eq!(call(&router,"DELETE",&format!("{route}/1234"),Some(token),json!({})).await.0,StatusCode::OK);
        let row=&pool.query("SELECT active,session_hash FROM telegram_admins WHERE telegram_user_id=1234".into(),vec![]).unwrap()[0];
        assert!(!row.get::<_,bool>(0));assert!(row.get::<_,Option<String>>(1).is_none());
        assert!(pool.query("SELECT consumed_at IS NOT NULL FROM telegram_nonces WHERE nonce_hash='people-nonce'".into(),vec![]).unwrap()[0].get::<_,bool>(0));
        assert!(!telegram(&router,message(1,1234,"/status"),"fixture_webhook_secret").await.0.is_success());
        pool.execute("UPDATE cluster_sessions SET mfa_verified_at=now()-interval '49 hours'".into(),vec![]).unwrap();
        assert_eq!(call(&router,"DELETE",&format!("{route}/2345"),Some(token),json!({})).await.0,StatusCode::FORBIDDEN);
        assert_eq!(call(&router,"POST",route,Some(token),body).await.0,StatusCode::FORBIDDEN);
    });
}

#[test]
fn guided_registration_requires_current_admin_mfa_and_preserves_exact_profiles() {
    isolated_test(async {
        let _environment = credentials();
        let Some((router, db, _cluster)) = controlled().await else { return; };
        let (id, login) = create_login(&router, &db, "guided-admin@example.test", "admin").await;
        let (_, ordinary) = create_login(&router, &db, "guided-user@example.test", "user").await;
        let token = login["token"].as_str().unwrap();
        let body = json!({"kind":"endpoint","model_id":"exact-integration","version":"1","workload":"text","upstream_model":"exact/upstream","base_url":"http://127.0.0.1:8080/v1","credential_file":"config/inference.token","capabilities":["chat","chat-stream"]});
        let path = "/v1/admin/models/guided";
        for unassured in ["security-fixture-bootstrap", token, ordinary["token"].as_str().unwrap()] {
            assert_eq!(call(&router,"POST",path,Some(unassured),body.clone()).await.0,StatusCode::FORBIDDEN);
        }
        let (_,_,enrollment) = call(&router,"POST","/api/cluster/auth/mfa/enroll",Some(token),json!({})).await;
        let (_,_,pending) = call(&router,"GET","/api/cluster/auth/session",Some(token),json!({})).await;
        assert_eq!(pending["mfa_pending"],true);
        assert_eq!(pending["mfa_fresh"],false);
        assert_eq!(call(&router,"POST","/api/cluster/auth/mfa/verify",Some(token),json!({"code":totp(enrollment["secret"].as_str().unwrap(),-1)})).await.0,StatusCode::OK);
        let (status,_,registered) = call(&router,"POST",path,Some(token),body.clone()).await;
        assert_eq!(status,StatusCode::OK,"{registered}");
        let profile: ninerouter::worker::endpoint_config::EndpointProfile = serde_json::from_value(registered["worker_endpoint_profile"].clone()).unwrap();
        profile.validate().unwrap();
        let pool=db.pg_backend().unwrap().cluster_pool();
        let rows=pool.query("SELECT manifest_json::text,signature_b64 FROM model_versions WHERE model_id='exact-integration'".into(),vec![]).unwrap();
        let signed=ninerouter::cluster::signing::SignedManifest { manifest: serde_json::from_str(rows[0].get(0)).unwrap(), signature_b64: rows[0].get(1) };
        signed.verify(&ninerouter::cluster::signing::SigningService::from_env().unwrap().public_key).unwrap();
        assert_eq!(signed.manifest.endpoint_profile.unwrap().profile_sha256,profile.digest().unwrap());
        let mut unsafe_body=body.clone(); unsafe_body["credential_file"]=json!("config/../../escape");
        assert_eq!(call(&router,"POST",path,Some(token),unsafe_body).await.0,StatusCode::BAD_REQUEST);
        let mut changed=body.clone(); changed["upstream_model"]=json!("other/model");
        assert!(!call(&router,"POST",path,Some(token),changed).await.0.is_success(),"registered versions are immutable");
        pool.execute("UPDATE cluster_sessions SET mfa_verified_at=now()-interval '49 hours' WHERE user_id=$1".into(),vec![id.into()]).unwrap();
        assert_eq!(call(&router,"POST",path,Some(token),body).await.0,StatusCode::FORBIDDEN);
        let (status,_,rotation)=call(&router,"POST","/api/cluster/auth/mfa/enroll",Some(token),json!({})).await;
        assert_eq!(status,StatusCode::BAD_REQUEST);
        assert!(rotation["error"].as_str().unwrap().contains("current authenticator"));
        assert!(rotation.get("secret").is_none());
    });
}

#[path = "forest_security/auth_modes.rs"]
mod auth_modes;
