use ninerouter::worker::{
    config::WorkerConfig,
    journal::{BeginOutcome, Journal, OperationState},
};
use std::path::PathBuf;

fn scratch(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "forest-{label}-{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap()
    ));
    std::fs::create_dir_all(&path).unwrap();
    path
}

#[cfg(windows)]
#[test]
fn standard_worker_acl_protects_directories_files_and_dpapi_roundtrip() {
    use ninerouter::worker::secrets;
    let root = scratch("standard-acl");
    let token = root.join("credential.token");
    secrets::restrict_access(&root).unwrap();
    secrets::store_token(&token, b"synthetic-acl-test").unwrap();
    assert_eq!(
        secrets::load_token(&token).unwrap().as_slice(),
        b"synthetic-acl-test"
    );
    // Repeat on existing objects, and inspect the effective descriptor rather
    // than the script's construction to catch privileged persistence requests.
    secrets::restrict_access(&root).unwrap();
    secrets::restrict_access(&token).unwrap();
    let paths = [&root, &token]
        .iter()
        .map(|path| format!("'{}'", path.to_str().unwrap().replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(",");
    let script = format!(
        "$ErrorActionPreference='Stop'; $sid=[Security.Principal.WindowsIdentity]::GetCurrent().User; foreach($path in @({paths})) {{ $acl=Get-Acl -LiteralPath $path; $rules=@($acl.GetAccessRules($true,$true,[Security.Principal.SecurityIdentifier])); if(-not $acl.AreAccessRulesProtected -or $rules.Count -ne 1 -or $rules[0].IdentityReference -ne $sid -or $rules[0].AccessControlType -ne 'Allow' -or $rules[0].FileSystemRights -ne 'FullControl' -or $acl.GetOwner([Security.Principal.SecurityIdentifier]) -ne $sid) {{ throw 'Worker ACL is not private to its owner' }} }}"
    );
    let output = std::process::Command::new("powershell.exe")
        .args(["-NoProfile", "-NonInteractive", "-Command", &script])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn patched_sqlite_and_nested_blob_url_keep_storage_and_origin_boundaries() {
    assert!(rusqlite::version_number() >= 3_054_000);
    let nested = format!("{}https://example.test/", "blob:".repeat(10_000));
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let url = url::Url::parse(&nested).unwrap();
            assert_eq!(url.origin().ascii_serialization(), "null");
        })
        .unwrap()
        .join()
        .unwrap();
    assert_eq!(
        url::Url::parse("blob:https://example.test/id")
            .unwrap()
            .origin()
            .ascii_serialization(),
        "https://example.test"
    );
}

#[tokio::test]
async fn bootstrap_downloads_stop_at_limits_over_verified_https() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let script = include_str!("../../../deploy/windows/setup-worker.ps1");
    let policy = script
        .split("$DownloadPolicy = @'\n")
        .nth(1)
        .expect("bootstrap must declare its shared download policy")
        .split("\n'@ | ConvertFrom-Json")
        .next()
        .unwrap();
    let policy: serde_json::Value = serde_json::from_str(policy).unwrap();
    let root = scratch("bounded-downloads");
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let ca = root.join("fixture.pem");
    std::fs::write(&ca, cert.pem()).unwrap();
    let tls = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![cert.der().clone()],
        rustls_pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
    )
    .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(tls));
    // The executable bound represents an authenticated manifest's byte count.
    for limit in [
        policy["manifest_max_bytes"].as_u64().unwrap(),
        policy["signature_bytes"].as_u64().unwrap(),
        8192,
    ] {
        for framing in [
            "advertised-oversize",
            "chunked-oversize",
            "no-length-oversize",
            "exact",
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let acceptor = acceptor.clone();
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = acceptor.accept(socket).await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                    assert!(request.len() < 16384);
                }
                let length = if framing == "exact" {
                    limit
                } else {
                    limit + 8192
                };
                let header = match framing {
                    "chunked-oversize" => {
                        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
                            .to_owned()
                    }
                    "no-length-oversize" => {
                        "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_owned()
                    }
                    _ => format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n"
                    ),
                };
                if socket.write_all(header.as_bytes()).await.is_err() {
                    return;
                }
                let body = vec![b'x'; length as usize];
                if framing == "chunked-oversize"
                    && socket
                        .write_all(format!("{length:x}\r\n").as_bytes())
                        .await
                        .is_err()
                {
                    return;
                }
                if socket.write_all(&body).await.is_err() {
                    return;
                }
                if framing == "chunked-oversize" {
                    let _ = socket.write_all(b"\r\n0\r\n\r\n").await;
                }
                let _ = socket.shutdown().await;
            });
            let output_path = root.join(format!("{limit}-{framing}"));
            let mut command = tokio::process::Command::new("curl");
            command.kill_on_drop(true);
            for argument in policy["curl_args"].as_array().unwrap() {
                command.arg(argument.as_str().unwrap());
            }
            let output = tokio::time::timeout(
                std::time::Duration::from_secs(20),
                command
                    .args(["--cacert"])
                    .arg(&ca)
                    .args(["--noproxy", "*", "--max-filesize"])
                    .arg(limit.to_string())
                    .arg("--output")
                    .arg(&output_path)
                    .arg("--url")
                    .arg(format!("https://localhost:{port}/release"))
                    .output(),
            )
            .await
            .unwrap()
            .unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(5), server)
                .await
                .unwrap()
                .unwrap();
            let received = std::fs::read(&output_path).unwrap_or_default();
            assert!(
                received.len() as u64 <= limit,
                "{framing} wrote beyond {limit}"
            );
            if framing == "exact" {
                assert!(
                    output.status.success(),
                    "{}",
                    String::from_utf8_lossy(&output.stderr)
                );
                assert_eq!(received, vec![b'x'; limit as usize]);
            } else {
                assert_eq!(
                    output.status.code(),
                    Some(63),
                    "{framing}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn serve_preserves_gateway_defaults() {
    assert!(!ninerouter::cli::dispatch(&["serve".into()]).await.unwrap());
    assert!(!ninerouter::cli::dispatch(&["run".into()]).await.unwrap());
    assert!(!ninerouter::cli::dispatch(&[]).await.unwrap());
}

#[test]
fn worker_configuration_rejects_unsafe_inputs() {
    let root = scratch("safe root");
    for id in ["", "_node", "-node", "has space", "PC01/../PC02"] {
        assert!(WorkerConfig::new(id, "wss://master.example/ws/v1/workers", root.clone()).is_err());
    }
    for id in ["PC00", "PC15", "pc01", "PC1", "worker-node_15"] {
        assert!(WorkerConfig::new(id, "wss://master.example/ws/v1/workers", root.clone()).is_ok());
    }
    for url in [
        "ws://master.example/ws",
        "wss://user:secret@master.example/ws",
        "wss://master.example/ws?token=secret",
        "wss://master.example/ws#secret",
    ] {
        assert!(WorkerConfig::new("PC01", url, root.clone()).is_err());
    }
    for path in [
        "/",
        "/tmp",
        "/var/log",
        "/usr/forest",
        "/etc/forest",
        "/tmp/bad%root",
        "/tmp/bad\"root",
        "/tmp/bad\nroot",
    ] {
        assert!(
            WorkerConfig::new("PC01", "wss://master.example/ws", path.into()).is_err(),
            "{path}"
        );
    }
    let config =
        WorkerConfig::new("PC14", "wss://master.example/ws/v1/workers", root.clone()).unwrap();
    assert_eq!(config.heartbeat_secs, 5);
    assert!(!serde_json::to_string(&config).unwrap().contains("token"));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn operation_journal_survives_restart_and_rejects_nonce_reuse() {
    let root = scratch("journal");
    let path = root.join("operations.sqlite");
    {
        let mut journal = Journal::open(&path).unwrap();
        assert_eq!(
            journal.begin("op1", "nonce1", "sha1").unwrap(),
            BeginOutcome::New
        );
        journal
            .checkpoint("op1", "weights.gguf", 123, Some("etag1"))
            .unwrap();
        journal
            .transition("op1", OperationState::Running, None)
            .unwrap();
    }
    {
        let mut journal = Journal::open(&path).unwrap();
        assert_eq!(
            journal.begin("op1", "nonce1", "sha1").unwrap(),
            BeginOutcome::Existing(OperationState::Running)
        );
        assert!(journal.begin("op2", "nonce1", "sha2").is_err());
        assert!(journal.begin("op1", "nonce2", "sha2").is_err());
        let pending = journal.pending().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(
            journal
                .download_checkpoint("op1", "weights.gguf")
                .unwrap()
                .unwrap()
                .bytes_downloaded,
            123
        );
        journal
            .transition("op1", OperationState::Succeeded, Some("verified"))
            .unwrap();
        assert_eq!(
            journal.get("op1").unwrap().unwrap().result.as_deref(),
            Some("verified")
        );
        assert!(journal.advance_sequence("op1", 1).unwrap());
        assert!(!journal.advance_sequence("op1", 1).unwrap());
        assert!(
            journal
                .transition("op1", OperationState::Running, None)
                .is_err()
        );
        assert!(journal.pending().unwrap().is_empty());
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn token_storage_is_private_and_roundtrips_without_logging() {
    let root = scratch("secrets");
    let path = root.join("worker.token");
    ninerouter::worker::secrets::store_token(&path, b"enrollment-secret-123").unwrap();
    assert_eq!(
        &**ninerouter::worker::secrets::load_token(&path).unwrap(),
        b"enrollment-secret-123"
    );
    assert_eq!(
        format!(
            "{:?}",
            ninerouter::worker::secrets::load_token(&path).unwrap()
        ),
        "SecretToken([REDACTED])"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    assert!(ninerouter::worker::secrets::store_token(&path, b"replacement").is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn worker_init_runs_once_and_never_prints_the_enrollment_token() {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let root = scratch("cli-init");
    let mut child = Command::new(env!("CARGO_BIN_EXE_9r"))
        .args([
            "worker",
            "init",
            "--worker-id",
            "PC01",
            "--control-url",
            "wss://master.example/ws/v1/workers",
            "--root",
        ])
        .arg(&root)
        .arg("--token-stdin")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"never-print-this-enrollment-token\n")
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!String::from_utf8_lossy(&output.stdout).contains("never-print"));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("never-print"));
    for path in [
        "config/worker.json",
        "config/worker.token",
        "state/operations.sqlite",
        "state/active-models.json",
        "start-worker.cmd",
    ] {
        assert!(root.join(path).is_file(), "missing {path}");
    }
    assert!(
        !std::fs::read_to_string(root.join("config/worker.json"))
            .unwrap()
            .contains("never-print")
    );
    let original = std::fs::read(root.join("config/worker.token")).unwrap();
    let repeated = Command::new(env!("CARGO_BIN_EXE_9r"))
        .args([
            "worker",
            "init",
            "--worker-id",
            "PC01",
            "--control-url",
            "wss://master.example/ws/v1/workers",
            "--root",
        ])
        .arg(&root)
        .arg("--token-stdin")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!repeated.status.success());
    assert_eq!(
        original,
        std::fs::read(root.join("config/worker.token")).unwrap()
    );
    let status = Command::new(env!("CARGO_BIN_EXE_9r"))
        .args(["worker", "status", "--config"])
        .arg(root.join("config/worker.json"))
        .output()
        .unwrap();
    assert!(status.status.success());
    assert!(String::from_utf8_lossy(&status.stdout).contains("stopped"));
    let instance = ninerouter::worker::process::InstanceLock::acquire(&root).unwrap();
    let run = Command::new(env!("CARGO_BIN_EXE_9r"))
        .args(["worker", "run", "--config"])
        .arg(root.join("config/worker.json"))
        .output()
        .unwrap();
    assert!(!run.status.success());
    assert!(String::from_utf8_lossy(&run.stderr).contains("Another worker instance"));
    drop(instance);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn worker_lock_is_exclusive_and_released_on_drop() {
    let root = scratch("lock");
    let lock = ninerouter::worker::process::InstanceLock::acquire(&root).unwrap();
    assert!(ninerouter::worker::process::InstanceLock::acquire(&root).is_err());
    drop(lock);
    drop(ninerouter::worker::process::InstanceLock::acquire(&root).unwrap());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn scheduled_task_definition_is_safe_without_installing_it() {
    let config =
        WorkerConfig::new("PC01", "wss://master.example/ws", scratch("task root")).unwrap();
    let script = ninerouter::cli::service::worker_install_script(&config).unwrap();
    for required in [
        "-AtStartup",
        "PT45S",
        "IgnoreNew",
        "RestartCount",
        "ExecutionTimeLimit",
        "Get-Credential",
        "-RunLevel Limited",
    ] {
        assert!(script.contains(required), "missing {required}");
    }
    assert!(!script.contains("S4U"));
    assert!(!script.contains("-EncodedCommand"));
    assert!(!script.contains("/RP"));
    let wrapper = config.startup_wrapper().unwrap();
    assert!(
        wrapper.contains("\"%SystemRoot%\\System32\\WindowsPowerShell\\v1.0\\powershell.exe\"")
    );
    assert!(wrapper.contains("-File \"%~dp0start-worker.ps1\""));
    assert!(wrapper.contains("exit /b %errorlevel%"));
    assert!(!wrapper.contains(">>"));
    let logger = config.startup_logging_script().unwrap();
    for required in [
        "Join-Path $PSScriptRoot 'bin\\9r.exe'",
        "Join-Path $PSScriptRoot 'config\\worker.json'",
        "$limit = 16MB",
        "Move-Item -LiteralPath $logPath -Destination $archivePath",
        "$source.Position = $length - $limit",
        "& $workerPath worker run --config $configPath 2>&1 | ForEach-Object { Write-BoundedLogLine '[worker output redacted]' }",
        "$workerExit = $LASTEXITCODE",
        "Start-Sleep -Seconds 60",
    ] {
        assert!(logger.contains(required), "missing {required}");
    }
    std::fs::remove_dir_all(config.root).unwrap();
}

#[test]
fn windows_roots_are_validated_without_host_service_changes() {
    use ninerouter::worker::config::validate_windows_root;
    assert!(validate_windows_root(r"D:\AI Cluster", r"C:\Users\worker").is_ok());
    assert!(
        validate_windows_root(
            r"C:\Users\worker\AppData\Local\AI-Cluster",
            r"C:\Users\worker"
        )
        .is_ok()
    );
    for root in [
        r"C:\",
        r"C:\Windows\Cluster",
        r"C:\Program Files\Cluster",
        r"C:\Users\other\Cluster",
        r"C:\Users\worker",
        r"D:\AI%Cluster",
        r"D:\models\..\bad",
        r"\\server\share\Cluster",
        r"D:\bad.\Cluster",
        r"D:\CON",
        r"D:\NUL.txt",
        r"D:\COM1\Cluster",
    ] {
        assert!(
            validate_windows_root(root, r"C:\Users\worker").is_err(),
            "{root}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn supervised_child_kills_its_process_group() {
    use ninerouter::worker::process::SupervisedChild;
    let root = scratch("process-group");
    let ready = root.join("ready");
    let escaped = root.join("escaped");
    let mut command = tokio::process::Command::new("sh");
    command.args([
        "-c",
        "(sleep 0.5; printf escaped > \"$2\") & printf ready > \"$1\"; wait",
        "forest-group-test",
    ]);
    command.arg(&ready).arg(&escaped);
    let mut child = SupervisedChild::spawn(&mut command).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !ready.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    child.terminate().await.unwrap();
    assert!(child.child_mut().try_wait().unwrap().is_some());
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    assert!(
        !escaped.exists(),
        "A runtime descendant escaped process-group cleanup"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn cluster_schema_bootstrap_is_idempotent_and_enforces_relations() {
    use ninerouter::db_pg::{PgBackend, PgConfig};
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("TEST_DATABASE_URL absent; live cluster migration check skipped");
        return;
    };
    let root = scratch("postgres-schema");
    let config = PgConfig::new(&url, root.to_str(), false, Some(3)).unwrap();
    let backend = PgBackend::connect(config.clone()).unwrap();
    let again = PgBackend::connect(config.clone()).unwrap();
    let pool = backend.cluster_pool();
    let mut connection = pool.acquire().await.unwrap();
    ninerouter::cluster::schema::migrate(connection.client_mut())
        .await
        .unwrap();
    let client = connection.client_mut();
    let count: i64 = client
        .query_one("SELECT count(*) FROM roles", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, 3);
    let version: String = client
        .query_one(
            "SELECT value FROM \"_meta\" WHERE key='cluster_schema_version'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(version, ninerouter::cluster::schema::VERSION.to_string());
    client.batch_execute("INSERT INTO users(id,email) VALUES ('u1','one@example.test'),('u2','two@example.test');
        INSERT INTO workers(id) VALUES ('PC01');
        INSERT INTO model_versions(id,model_id,version,workload,runtime,manifest_json,manifest_sha256,signature_b64,min_vram_mb,min_disk_bytes,runtime_version)
        VALUES('mv1','model','1','text','llama.cpp','{}','hash','signature',1,1,'approved');
        INSERT INTO jobs(id,user_id,idempotency_key,workload,model_id,model_version,request_json,deadline_at)
        VALUES ('j1','u1','retry-key','text','model','1','{}',now()+interval '1 hour'),
               ('j2','u2','retry-key','text','model','1','{}',now()+interval '1 hour');").await.unwrap();
    assert!(client.execute("INSERT INTO jobs(id,user_id,idempotency_key,workload,model_id,model_version,request_json,deadline_at) VALUES ('duplicate','u1','retry-key','text','model','1','{}',now())", &[]).await.is_err());
    assert!(
        client
            .execute("INSERT INTO workers(id) VALUES ('../PC15')", &[])
            .await
            .is_err()
    );
    assert!(
        client
            .execute("UPDATE jobs SET status='INVALID' WHERE id='j1'", &[])
            .await
            .is_err()
    );
    assert!(client.execute("INSERT INTO worker_credentials(id,worker_id,token_hash,token_prefix,credential_kind) VALUES ('cred','PC01','hash','pre','enrollment')", &[]).await.is_err());
    client.batch_execute("INSERT INTO \"apiKeys\"(id,key,\"createdAt\") VALUES ('key1','test-key',now()::text); UPDATE jobs SET api_key_id='key1' WHERE id='j1'; DELETE FROM \"apiKeys\" WHERE id='key1';").await.unwrap();
    let key: Option<String> = client
        .query_one("SELECT api_key_id FROM jobs WHERE id='j1'", &[])
        .await
        .unwrap()
        .get(0);
    assert!(key.is_none());
    let tables: i64 = client.query_one("SELECT count(*) FROM information_schema.tables WHERE table_schema=current_schema() AND table_name IN ('users','roles','user_roles','workers','worker_credentials','worker_sessions','model_versions','worker_models','jobs','job_attempts','resource_leases','job_events','deployments','deployment_targets','operation_events','media_assets','telegram_admins','telegram_nonces','outbox','audit_log')", &[]).await.unwrap().get(0);
    assert_eq!(tables, 20);
    drop(again);
    drop(backend);
    client
        .batch_execute(&format!(
            "DROP SCHEMA \"{}\" CASCADE",
            config.schema.unwrap()
        ))
        .await
        .unwrap();
    std::fs::remove_dir_all(root).unwrap();
}
