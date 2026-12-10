use super::*;

const ENROLL: &str = "/api/cluster/auth/mfa/enroll";
const CONFIRM: &str = "/api/cluster/auth/mfa/confirm";
const VERIFY: &str = "/api/cluster/auth/mfa/verify";
const LIST: &str = "/api/cluster/auth/mfa/authenticators";
const SESSION: &str = "/api/cluster/auth/session";

async fn add(router: &axum::Router, token: &str, name: &str) -> Value {
    let (status, _, value) = call(router, "POST", ENROLL, Some(token), json!({"name":name})).await;
    assert_eq!(status, StatusCode::OK);
    assert!(value["authenticator_id"].as_str().is_some());
    assert_eq!(value["name"], name);
    value
}

async fn confirm_entry(router: &axum::Router, token: &str, entry: &Value, offset: i64) {
    let (status, _, result) = call(router, "POST", CONFIRM, Some(token), json!({
        "authenticator_id":entry["authenticator_id"],"code":totp(entry["secret"].as_str().unwrap(),offset)
    })).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["confirmed"], true);
}

async fn check_code(router: &axum::Router, token: &str, entry: &Value, offset: i64) -> StatusCode {
    call(
        router,
        "POST",
        VERIFY,
        Some(token),
        json!({"authenticator_id":entry["authenticator_id"],
        "code":totp(entry["secret"].as_str().unwrap(),offset)}),
    )
    .await
    .0
}

async fn sign_in(router: &axum::Router, email: &str) -> Value {
    let (status, _, value) = call(
        router,
        "POST",
        "/api/cluster/auth/login",
        None,
        json!({"email":email,"password":"temporary-fixture-credential"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    value
}

#[test]
fn multiple_authenticators_keep_independent_replay_and_owned_confirmation() {
    isolated_test(async {
        let _environment = credentials();
        let Some((router, db, _)) = fixture().await else {
            return;
        };
        let (id, login) = create_login(&router, &db, "multi-owner@example.test", "user").await;
        let token = login["token"].as_str().unwrap();
        let first = add(&router, token, "Personal phone").await;
        confirm_entry(&router, token, &first, -1).await;
        let other_login = sign_in(&router, "multi-owner@example.test").await;
        let other = other_login["token"].as_str().unwrap();
        let second = add(&router, token, "Backup tablet").await;
        let second_id = second["authenticator_id"].as_str().unwrap();
        assert_ne!(first["authenticator_id"], second["authenticator_id"]);
        assert_eq!(
            call(
                &router,
                "POST",
                ENROLL,
                Some(other),
                json!({"name":"Unassured"})
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            call(
                &router,
                "DELETE",
                &format!("{LIST}/{second_id}"),
                Some(other),
                json!({})
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(check_code(&router, other, &first, 0).await, StatusCode::OK);
        // An active device cannot prove possession of a pending device.
        assert_eq!(
            call(
                &router,
                "POST",
                CONFIRM,
                Some(other),
                json!({"authenticator_id":second_id,
            "code":totp(first["secret"].as_str().unwrap(),1)})
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            call(
                &router,
                "POST",
                VERIFY,
                Some(other),
                json!({"authenticator_id":second_id,
            "code":totp(second["secret"].as_str().unwrap(),-1)})
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        confirm_entry(&router, other, &second, -1).await;
        let (_, _, old_session) = call(&router, "GET", SESSION, Some(token), json!({})).await;
        assert_eq!(old_session["mfa_enabled"], true);
        assert_eq!(old_session["mfa_pending"], false);
        assert_eq!(
            old_session["mfa_fresh"], false,
            "new credential invalidates other session assurance"
        );
        let (_, _, current) = call(&router, "GET", SESSION, Some(other), json!({})).await;
        assert_eq!(
            current["sensitive_actions_allowed"], true,
            "nonadmin assurance remains usable for own authenticators"
        );
        assert_eq!(current["security_mode"], "mfa");
        assert_eq!(current["mfa_required"], true);
        assert_eq!(
            check_code(&router, other, &first, 1).await,
            StatusCode::OK,
            "first entry survives adding the second"
        );
        let (_, _, replayed) = call(
            &router,
            "POST",
            VERIFY,
            Some(other),
            json!({"authenticator_id":second_id,
            "code":totp(second["secret"].as_str().unwrap(),-1)}),
        )
        .await;
        assert!(replayed["error"].as_str().unwrap().contains("already used"));
        assert_eq!(
            check_code(&router, other, &second, 0).await,
            StatusCode::OK,
            "second device has its own counter"
        );
        let third = add(&router, other, "Emergency phone").await;
        let (_, foreign_login) =
            create_login(&router, &db, "other-owner@example.test", "user").await;
        let foreign = foreign_login["token"].as_str().unwrap();
        let foreign_pending = add(&router, foreign, "Foreign pending").await;
        let foreign_id = foreign_pending["authenticator_id"].as_str().unwrap();
        assert_eq!(
            call(
                &router,
                "POST",
                CONFIRM,
                Some(other),
                json!({"authenticator_id":foreign_id,
            "code":totp(foreign_pending["secret"].as_str().unwrap(),-1)})
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            call(
                &router,
                "DELETE",
                &format!("{LIST}/{foreign_id}"),
                Some(other),
                json!({})
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        let (status, headers, listed) = call(&router, "GET", LIST, Some(other), json!({})).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers["cache-control"], "no-store");
        let entries = listed["authenticators"].as_array().unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(
            entries
                .iter()
                .filter(|entry| entry["state"] == "active")
                .count(),
            2
        );
        for entry in entries {
            let keys = entry.as_object().unwrap();
            assert!(keys.keys().all(|key| {
                [
                    "id",
                    "name",
                    "state",
                    "created_at",
                    "confirmed_at",
                    "last_used_at",
                ]
                .contains(&key.as_str())
            }));
            assert!(!keys.contains_key("secret"));
            assert!(!keys.contains_key("secret_enc"));
            assert!(!keys.contains_key("counter"));
        }
        for entry in [&first, &second, &third] {
            let secret = entry["secret"].as_str().unwrap();
            assert!(!listed.to_string().contains(secret));
            assert!(!current.to_string().contains(secret));
        }
        let pool = db.pg_backend().unwrap().cluster_pool();
        assert_eq!(
            pool.query(
                "SELECT count(*) FROM user_authenticators WHERE user_id=$1 AND state='active'"
                    .into(),
                vec![id.into()]
            )
            .unwrap()[0]
                .get::<_, i64>(0),
            2
        );
        let first_id = first["authenticator_id"].as_str().unwrap();
        let (_, _, removed) = call(
            &router,
            "DELETE",
            &format!("{LIST}/{first_id}"),
            Some(other),
            json!({}),
        )
        .await;
        assert_eq!(removed["removed"], true);
        assert_eq!(removed["sessions_revoked"], false);
        assert_eq!(removed["assurance_invalidated"], true);
        assert_eq!(
            check_code(&router, other, &first, 1).await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(check_code(&router, other, &second, 1).await, StatusCode::OK);
        let third_id = third["authenticator_id"].as_str().unwrap();
        assert_eq!(
            call(
                &router,
                "DELETE",
                &format!("{LIST}/{third_id}"),
                Some(other),
                json!({})
            )
            .await
            .0,
            StatusCode::OK
        );
        let (_, _, removed) = call(
            &router,
            "DELETE",
            &format!("{LIST}/{second_id}"),
            Some(other),
            json!({}),
        )
        .await;
        assert_eq!(removed["sessions_revoked"], true);
        assert_eq!(
            call(&router, "GET", SESSION, Some(other), json!({}))
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
    });
}

#[test]
fn authenticator_limit_serializes_concurrent_additions_and_shares_attempt_budget() {
    isolated_test(async {
        let _environment = credentials();
        let _password = TestEnv::set(&[("FOREST_AUTH_MODE", "password".into())]);
        let Some((router, db, _)) = fixture().await else {
            return;
        };
        let (id, login) = create_login(&router, &db, "bounded@example.test", "user").await;
        let token = login["token"].as_str().unwrap();
        for name in ["".to_owned(), "x".repeat(65), "control\nname".into()] {
            assert_eq!(
                call(&router, "POST", ENROLL, Some(token), json!({"name":name}))
                    .await
                    .0,
                StatusCode::BAD_REQUEST
            );
        }
        // Request admission performs synchronous database reads. Drive each request
        // on its own thread so one blocked admission cannot suspend transactions
        // already holding connections on this fixture's current-thread runtime.
        let start = Arc::new(tokio::sync::Barrier::new(13));
        let attempts = (0..12)
            .map(|index| {
                let router = router.clone();
                let token = token.to_owned();
                let start = start.clone();
                tokio::task::spawn_blocking(move || {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap()
                        .block_on(async {
                            start.wait().await;
                            call(
                                &router,
                                "POST",
                                ENROLL,
                                Some(&token),
                                json!({"name":format!("Device {index}")}),
                            )
                            .await
                        })
                })
            })
            .collect::<Vec<_>>();
        let results = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            start.wait().await;
            futures_util::future::join_all(attempts).await
        })
        .await
        .expect("twelve concurrent enrollment requests must finish within 20 seconds")
        .into_iter()
        .map(Result::unwrap)
        .collect::<Vec<_>>();
        assert_eq!(
            results
                .iter()
                .filter(|result| result.0 == StatusCode::OK)
                .count(),
            10
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| result.0 == StatusCode::BAD_REQUEST)
                .count(),
            2
        );
        let pool = db.pg_backend().unwrap().cluster_pool();
        assert_eq!(
            pool.query(
                "SELECT count(*) FROM user_authenticators WHERE user_id=$1".into(),
                vec![id.clone().into()]
            )
            .unwrap()[0]
                .get::<_, i64>(0),
            10
        );
        let entries = results
            .into_iter()
            .filter(|result| result.0 == StatusCode::OK)
            .map(|result| result.2)
            .collect::<Vec<_>>();
        // Use malformed codes so no accidental six-digit TOTP collision can affect this budget test.
        for attempt in 0..5 {
            assert_eq!(call(&router,"POST",CONFIRM,Some(token),json!({"authenticator_id":entries[attempt%2]["authenticator_id"],"code":"abcdef"})).await.0,StatusCode::BAD_REQUEST);
        }
        // Set the shared window/count together to avoid a wall-clock boundary between assertions.
        pool.execute("UPDATE users SET mfa_attempt_window=floor(extract(epoch FROM now())/30)::bigint,mfa_attempts=5 WHERE id=$1".into(),vec![id.clone().into()]).unwrap();
        let (_, _, limited) = call(
            &router,
            "POST",
            CONFIRM,
            Some(token),
            json!({"authenticator_id":entries[1]["authenticator_id"],"code":"abcdef"}),
        )
        .await;
        assert!(
            limited["error"]
                .as_str()
                .unwrap()
                .contains("Too many MFA attempts")
        );
        pool.execute(
            "UPDATE users SET mfa_attempt_window=0,mfa_attempts=0 WHERE id=$1".into(),
            vec![id.into()],
        )
        .unwrap();
        confirm_entry(&router, token, &entries[0], -1).await;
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
            call(&router, "GET", SESSION, Some(token), json!({}))
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
        let login = sign_in(&router, "bounded@example.test").await;
        let (_, _, listed) = call(&router, "GET", LIST, login["token"].as_str(), json!({})).await;
        assert_eq!(listed["authenticators"], json!([]));
        let mut connection = pool.acquire().await.unwrap();
        ninerouter::cluster::schema::migrate(connection.client_mut())
            .await
            .unwrap();
        assert_eq!(
            connection
                .client()
                .query_one("SELECT count(*) FROM user_authenticators", &[])
                .await
                .unwrap()
                .get::<_, i64>(0),
            0,
            "disable survives schema replay"
        );
    });
}

#[test]
fn legacy_migration_keeps_both_enrollments_and_replay_then_never_resurrects_removal() {
    isolated_test(async {
        let _environment = credentials();
        let Some((router, db, _)) = fixture().await else {
            return;
        };
        let (id, login) = create_login(&router, &db, "legacy@example.test", "admin").await;
        let token = login["token"].as_str().unwrap();
        let first = add(&router, token, "Legacy active source").await;
        let pending = add(&router, token, "Legacy pending source").await;
        let pool = db.pg_backend().unwrap().cluster_pool();
        let window = chrono::Utc::now().timestamp() / 30;
        {
            let mut connection = pool.acquire().await.unwrap();
            let tx = connection.client_mut().transaction().await.unwrap();
            tx.execute("UPDATE users SET mfa_authenticators_migrated=false,mfa_enabled=true,mfa_counter=$2,mfa_attempt_window=$2,mfa_attempts=2,mfa_secret_enc=(SELECT secret_enc FROM user_authenticators WHERE id=$3),mfa_pending_secret_enc=(SELECT secret_enc FROM user_authenticators WHERE id=$4) WHERE id=$1",&[&id,&window,&first["authenticator_id"].as_str().unwrap(),&pending["authenticator_id"].as_str().unwrap()]).await.unwrap();
            tx.execute("DELETE FROM user_authenticators WHERE user_id=$1", &[&id])
                .await
                .unwrap();
            tx.commit().await.unwrap();
            ninerouter::cluster::schema::migrate(connection.client_mut())
                .await
                .unwrap();
            ninerouter::cluster::schema::migrate(connection.client_mut())
                .await
                .unwrap();
            let row = connection.client().query_one("SELECT mfa_authenticators_migrated,mfa_secret_enc IS NULL,mfa_pending_secret_enc IS NULL,mfa_attempts FROM users WHERE id=$1",&[&id]).await.unwrap();
            assert!(row.get::<_, bool>(0) && row.get::<_, bool>(1) && row.get::<_, bool>(2));
            assert_eq!(
                row.get::<_, i32>(3),
                2,
                "legacy rate limit survives migration"
            );
        }
        let (_, _, listed) = call(&router, "GET", LIST, Some(token), json!({})).await;
        assert_eq!(listed["authenticators"].as_array().unwrap().len(), 2);
        let active_id = listed["authenticators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["state"] == "active")
            .unwrap()["id"]
            .as_str()
            .unwrap();
        let pending_id = listed["authenticators"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["state"] == "pending")
            .unwrap()["id"]
            .as_str()
            .unwrap();
        let (_, _, replayed) = call(
            &router,
            "POST",
            VERIFY,
            Some(token),
            json!({"authenticator_id":active_id,"code":totp(first["secret"].as_str().unwrap(),0)}),
        )
        .await;
        assert!(replayed["error"].as_str().unwrap().contains("already used"));
        assert_eq!(call(&router,"POST",VERIFY,Some(token),json!({"authenticator_id":active_id,"code":totp(first["secret"].as_str().unwrap(),1)})).await.0,StatusCode::OK);
        assert_eq!(call(&router,"POST",CONFIRM,Some(token),json!({"authenticator_id":pending_id,"code":totp(pending["secret"].as_str().unwrap(),-1)})).await.0,StatusCode::OK,"legacy pending secret survives migration with independent counter");
        assert_eq!(
            call(
                &router,
                "DELETE",
                &format!("{LIST}/{active_id}"),
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::OK
        );
        assert_eq!(call(&router,"POST",VERIFY,Some(token),json!({"authenticator_id":pending_id,"code":totp(pending["secret"].as_str().unwrap(),0)})).await.0,StatusCode::OK);
        assert_eq!(
            call(
                &router,
                "DELETE",
                &format!("{LIST}/{pending_id}"),
                Some(token),
                json!({})
            )
            .await
            .0,
            StatusCode::OK
        );
        let mut connection = pool.acquire().await.unwrap();
        ninerouter::cluster::schema::migrate(connection.client_mut())
            .await
            .unwrap();
        assert_eq!(
            connection
                .client()
                .query_one(
                    "SELECT count(*) FROM user_authenticators WHERE user_id=$1",
                    &[&id]
                )
                .await
                .unwrap()
                .get::<_, i64>(0),
            0
        );
    });
}

#[test]
fn local_recovery_deletes_all_entries_revokes_sessions_and_survives_migration() {
    isolated_test(async {
        let _environment = credentials();
        let Some((router, db, config)) = fixture().await else {
            return;
        };
        let (id, login) = create_login(&router, &db, "recover-all@example.test", "admin").await;
        let token = login["token"].as_str().unwrap();
        let first = add(&router, token, "Recovered active").await;
        confirm_entry(&router, token, &first, -1).await;
        add(&router, token, "Recovered pending").await;
        let result = tokio::process::Command::new(env!("CARGO_BIN_EXE_9r"))
            .args(["admin", "recover-mfa", "--user-id", &id, "--confirm", &id])
            .env("DATABASE_URL", std::env::var("TEST_DATABASE_URL").unwrap())
            .env("DATA_DIR", &config.data_dir)
            .output()
            .await
            .unwrap();
        assert!(result.status.success(), "recovery command must succeed");
        assert_eq!(
            call(&router, "GET", SESSION, Some(token), json!({}))
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
        let pool = db.pg_backend().unwrap().cluster_pool();
        let mut connection = pool.acquire().await.unwrap();
        ninerouter::cluster::schema::migrate(connection.client_mut())
            .await
            .unwrap();
        assert_eq!(
            connection
                .client()
                .query_one(
                    "SELECT count(*) FROM user_authenticators WHERE user_id=$1",
                    &[&id]
                )
                .await
                .unwrap()
                .get::<_, i64>(0),
            0
        );
        let row = connection
            .client()
            .query_one(
                "SELECT mfa_enabled,mfa_authenticators_migrated FROM users WHERE id=$1",
                &[&id],
            )
            .await
            .unwrap();
        assert!(!row.get::<_, bool>(0));
        assert!(row.get::<_, bool>(1));
    });
}

#[test]
fn auth_mode_defaults_to_mfa_password_mode_preserves_session_rbac_and_csrf() {
    isolated_test(async {
        let _environment = credentials();
        // The default must remain strict even when deployment configuration omits the variable.
        unsafe {
            std::env::remove_var("FOREST_AUTH_MODE");
        }
        let Some((router, db, _cluster)) = controlled().await else {
            return;
        };
        let (id, login) = create_login(&router, &db, "mode-admin@example.test", "admin").await;
        let (_, ordinary) = create_login(&router, &db, "mode-user@example.test", "user").await;
        let (_, operator) =
            create_login(&router, &db, "mode-operator@example.test", "operator").await;
        let token = login["token"].as_str().unwrap();
        assert_eq!(login["expires_in"], 48 * 60 * 60);
        let path = "/v1/admin/operations/confirm";
        let desired = json!({"action":"DRAIN","workers":["PC01"]});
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
            call(&router, "POST", path, Some(token), desired.clone())
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        let (_, _, session) = call(&router, "GET", SESSION, Some(token), json!({})).await;
        assert_eq!(session["security_mode"], "mfa");
        assert_eq!(session["mfa_required"], true);
        assert_eq!(session["mfa_fresh"], false);
        assert_eq!(session["sensitive_actions_allowed"], false);
        assert!(session["sensitive_actions_expires_at"].is_null());
        let pool = db.pg_backend().unwrap().cluster_pool();
        let initial = add(&router, token, "Strict initial").await;
        confirm_entry(&router, token, &initial, -1).await;
        pool.execute("UPDATE cluster_sessions SET mfa_verified_at=now()-interval '6 minutes' WHERE user_id=$1".into(),vec![id.clone().into()]).unwrap();
        assert_eq!(
            call(&router, "POST", path, Some(token), desired.clone())
                .await
                .0,
            StatusCode::OK,
            "six minutes remains fresh within the 48-hour policy"
        );
        pool.execute("UPDATE cluster_sessions SET mfa_verified_at=now()-interval '49 hours' WHERE user_id=$1".into(),vec![id.clone().into()]).unwrap();
        assert_eq!(
            call(&router, "POST", path, Some(token), desired.clone())
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        let _password = TestEnv::set(&[("FOREST_AUTH_MODE", "password".into())]);
        // A fresh password-only session must work without borrowing stale MFA from another session.
        let password_login = sign_in(&router, "mode-admin@example.test").await;
        let password_token = password_login["token"].as_str().unwrap();
        let (_, _, session) = call(&router, "GET", SESSION, Some(password_token), json!({})).await;
        assert_eq!(session["security_mode"], "password");
        assert_eq!(session["mfa_required"], false);
        assert_eq!(session["mfa_enabled"], true);
        assert_eq!(session["mfa_fresh"], false);
        assert!(session["mfa_expires_at"].is_null());
        assert_eq!(session["sensitive_actions_allowed"], true);
        assert_eq!(
            session["sensitive_actions_expires_at"],
            session["session_expires_at"]
        );
        assert_eq!(
            call(&router, "POST", path, None, desired.clone()).await.0,
            StatusCode::UNAUTHORIZED
        );
        for denied in [
            "security-fixture-bootstrap",
            ordinary["token"].as_str().unwrap(),
            operator["token"].as_str().unwrap(),
        ] {
            assert_eq!(
                call(&router, "POST", path, Some(denied), desired.clone())
                    .await
                    .0,
                StatusCode::FORBIDDEN
            );
        }
        let (_, _, static_session) = call(
            &router,
            "GET",
            SESSION,
            Some("security-fixture-bootstrap"),
            json!({}),
        )
        .await;
        assert_eq!(
            static_session["sensitive_actions_allowed"], false,
            "password mode never upgrades automation credentials"
        );
        assert_eq!(
            call(
                &router,
                "POST",
                ENROLL,
                Some("security-fixture-bootstrap"),
                json!({"name":"Static"})
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        for csrf in [
            "invalid-csrf",
            password_login["csrf_token"].as_str().unwrap(),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::post(path)
                        .header("host", "localhost")
                        .header("origin", "http://localhost")
                        .header("content-type", "application/json")
                        .header("cookie", format!("auth_token={password_token}"))
                        .header("x-csrf-token", csrf)
                        .body(Body::from(desired.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                if csrf == "invalid-csrf" {
                    StatusCode::FORBIDDEN
                } else {
                    StatusCode::OK
                }
            );
        }
        let (status, _, confirmation) =
            call(&router, "POST", path, Some(password_token), desired.clone()).await;
        assert_eq!(status, StatusCode::OK);
        let mut execution = desired.clone();
        execution["confirmation"] = confirmation["confirmation"].clone();
        assert_eq!(
            call(
                &router,
                "POST",
                "/v1/admin/deployments",
                Some(password_token),
                execution
            )
            .await
            .0,
            StatusCode::OK
        );
        let registration = json!({"kind":"endpoint","model_id":"password-mode-model","version":"1","workload":"text","upstream_model":"exact/upstream","base_url":"http://127.0.0.1:8080/v1","credential_file":"config/inference.token","capabilities":["chat"]});
        assert_eq!(
            call(
                &router,
                "POST",
                "/v1/admin/models/guided",
                Some(password_token),
                registration
            )
            .await
            .0,
            StatusCode::OK
        );
        let (status,_,privileged) = call(&router,"POST","/api/admin/users",Some(password_token),json!({"email":"password-privileged@example.test","role":"operator","password":"temporary-fixture-credential"})).await;
        assert_eq!(status, StatusCode::CREATED);
        assert!(
            privileged["roles"]
                .as_array()
                .unwrap()
                .contains(&json!("operator"))
        );
        // Optional MFA remains manageable without first verifying the existing device.
        let additional = add(&router, password_token, "Password optional device").await;
        confirm_entry(&router, password_token, &additional, -1).await;
        let (_, _, optional) = call(&router, "GET", SESSION, Some(password_token), json!({})).await;
        assert_eq!(
            optional["mfa_fresh"], true,
            "only actual verification sets MFA freshness"
        );
        let fresh = sign_in(&router, "mode-admin@example.test").await;
        let fresh_token = fresh["token"].as_str().unwrap();
        assert_eq!(
            call(
                &router,
                "DELETE",
                &format!(
                    "{LIST}/{}",
                    additional["authenticator_id"].as_str().unwrap()
                ),
                Some(fresh_token),
                json!({})
            )
            .await
            .0,
            StatusCode::OK
        );
        pool.execute(
            "UPDATE cluster_sessions SET revoked_at=now() WHERE user_id=$1".into(),
            vec![id.clone().into()],
        )
        .unwrap();
        assert_eq!(
            call(&router, "POST", path, Some(fresh_token), desired.clone())
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
        let expired = sign_in(&router, "mode-admin@example.test").await;
        pool.execute(
            "UPDATE cluster_sessions SET expires_at=now()-interval '1 second' WHERE user_id=$1"
                .into(),
            vec![id.clone().into()],
        )
        .unwrap();
        assert_eq!(
            call(
                &router,
                "POST",
                path,
                expired["token"].as_str(),
                desired.clone()
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
        let disabled = sign_in(&router, "mode-admin@example.test").await;
        pool.execute(
            "UPDATE users SET status='disabled' WHERE id=$1".into(),
            vec![id.into()],
        )
        .unwrap();
        assert_eq!(
            call(&router, "POST", path, disabled["token"].as_str(), desired)
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
    });
}

#[test]
fn invalid_auth_mode_rejects_startup_and_does_not_admit_existing_sessions() {
    isolated_test(async {
        let _environment = credentials();
        let Some((router, db, config)) = controlled().await else {
            return;
        };
        let (_, login) = create_login(&router, &db, "invalid-mode@example.test", "admin").await;
        let token = login["token"].as_str().unwrap();
        for invalid in ["", "Password", "mfa ", "disabled"] {
            let _mode = TestEnv::set(&[("FOREST_AUTH_MODE", invalid.into())]);
            let cfg = ninerouter::db_pg::PgConfig::new(
                &std::env::var("TEST_DATABASE_URL").unwrap(),
                None,
                false,
                Some(1),
            )
            .unwrap();
            let error = ninerouter::db_pg::PgBackend::connect(cfg)
                .err()
                .expect("invalid mode must reject startup");
            assert!(error.to_string().contains("FOREST_AUTH_MODE"));
            assert_eq!(
                call(&router, "GET", SESSION, Some(token), json!({}))
                    .await
                    .0,
                StatusCode::BAD_REQUEST
            );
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
                    ENROLL,
                    Some(token),
                    json!({"name":"Misconfigured"})
                )
                .await
                .0,
                StatusCode::BAD_REQUEST
            );
        }
        drop(config);
    });
}

#[test]
fn password_mode_telegram_uses_current_persisted_session_without_claiming_mfa() {
    isolated_test(async {
        let _environment = credentials();
        let _telegram = TestEnv::set(&[
            ("FOREST_AUTH_MODE", "password".into()),
            ("TELEGRAM_WEBHOOK_SECRET", "fixture_webhook_secret".into()),
            ("TELEGRAM_ALLOWED_USER_IDS", "1234".into()),
            ("TELEGRAM_ADMIN_IDS", "1234".into()),
        ]);
        let Some((router, db, _cluster)) = controlled().await else {
            return;
        };
        let (id, login) =
            create_login(&router, &db, "password-telegram@example.test", "admin").await;
        let token = login["token"].as_str().unwrap();
        let route = "/api/cluster/admin/telegram";
        let body = json!({"user_id":id,"telegram_user_id":1234});
        assert_eq!(
            call(
                &router,
                "POST",
                &format!("{route}/bindings"),
                Some(token),
                body.clone()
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
        let (_, _, status) = call(&router, "GET", route, Some(token), json!({})).await;
        assert_eq!(status["security_mode"], "password");
        assert_eq!(status["mfa_required"], false);
        assert_eq!(status["mfa_fresh"], false);
        assert_eq!(status["sensitive_actions_allowed"], true);
        assert!(status["sensitive_actions_expires_at"].as_str().is_some());
        assert_eq!(status["bindings"][0]["sensitive_actions_allowed"], true);
        assert!(
            status["bindings"][0]["authorized_until_epoch"]
                .as_i64()
                .unwrap()
                > chrono::Utc::now().timestamp()
        );
        assert_eq!(
            call(
                &router,
                "POST",
                &format!("{route}/bindings"),
                Some("security-fixture-bootstrap"),
                body
            )
            .await
            .0,
            StatusCode::FORBIDDEN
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
            telegram(
                &router,
                message(1, 1234, "/drain PC01"),
                "fixture_webhook_secret"
            )
            .await
            .0,
            StatusCode::OK
        );
        let pool = db.pg_backend().unwrap().cluster_pool();
        let payload: Value = serde_json::from_str(
            pool.query(
                "SELECT payload_json::text FROM outbox WHERE dedup_key='telegram-confirm:1'".into(),
                vec![],
            )
            .unwrap()[0]
                .get(0),
        )
        .unwrap();
        let confirm = payload["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
            .as_str()
            .unwrap();
        assert_eq!(
            telegram(
                &router,
                callback(2, 1234, confirm),
                "fixture_webhook_secret"
            )
            .await
            .0,
            StatusCode::OK
        );
        pool.execute(
            "UPDATE cluster_sessions SET revoked_at=now() WHERE user_id=$1".into(),
            vec![id.into()],
        )
        .unwrap();
        assert_eq!(
            telegram(
                &router,
                message(3, 1234, "/drain PC01"),
                "fixture_webhook_secret"
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
    });
}
