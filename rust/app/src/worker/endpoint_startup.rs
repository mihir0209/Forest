use super::super::{config, endpoint_config::EndpointStartup, process::SupervisedChild};
use super::openai::EndpointRuntime;
use anyhow::{Context, Result, ensure};
use std::{io::Read, path::PathBuf, process::Stdio, time::Duration};

const READINESS_BUDGET: Duration = Duration::from_secs(45);
const MAX_EXECUTABLE_BYTES: u64 = 512 * 1024 * 1024;

pub(super) struct StartupSupervisor {
    profile: EndpointStartup,
    child: Option<SupervisedChild>,
    restart_count: u32,
    started_at: Option<tokio::time::Instant>,
}

impl StartupSupervisor {
    pub(super) fn new(profile: EndpointStartup) -> Self {
        Self {
            profile,
            child: None,
            restart_count: 0,
            started_at: None,
        }
    }

    /// Start the approved child if needed and wait independently for the endpoint
    /// model probe. A running process alone never makes the endpoint ready.
    pub(super) async fn ensure_ready(
        &mut self,
        endpoint: &EndpointRuntime,
        on_unready: impl FnMut(),
    ) -> Result<()> {
        self.ensure_ready_for(endpoint, READINESS_BUDGET, on_unready)
            .await
    }

    async fn ensure_ready_for(
        &mut self,
        endpoint: &EndpointRuntime,
        budget: Duration,
        mut on_unready: impl FnMut(),
    ) -> Result<()> {
        let deadline = tokio::time::Instant::now() + budget;
        loop {
            self.ensure_child(&mut on_unready).await?;
            if endpoint.probe().await.is_ok() {
                return Ok(());
            }
            on_unready();
            if let Some(child) = &mut self.child {
                if child.child_mut().try_wait()?.is_some() {
                    self.reap_exited().await?;
                }
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "Approved endpoint did not become ready before its startup deadline"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn ensure_child(&mut self, on_unready: &mut impl FnMut()) -> Result<()> {
        if let Some(child) = &mut self.child {
            if child.child_mut().try_wait()?.is_none() {
                if self
                    .started_at
                    .is_some_and(|started| started.elapsed() >= Duration::from_secs(60))
                {
                    self.restart_count = 1;
                }
                return Ok(());
            }
            on_unready();
            self.reap_exited().await?;
        }
        if self.restart_count > 0 {
            let exponent = self.restart_count.saturating_sub(1).min(7);
            tokio::time::sleep(Duration::from_millis((250u64 << exponent).min(30_000))).await;
        }
        verify_executable(
            self.profile.executable.clone(),
            self.profile.executable_sha256.clone(),
        )
        .await?;
        let mut command = tokio::process::Command::new(&self.profile.executable);
        command
            .args(&self.profile.arguments)
            .current_dir(&self.profile.working_directory)
            .env_clear()
            .envs(&self.profile.environment)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        self.child =
            Some(SupervisedChild::spawn(&mut command).context("Approved endpoint startup failed")?);
        self.restart_count = self.restart_count.saturating_add(1);
        self.started_at = Some(tokio::time::Instant::now());
        Ok(())
    }

    async fn reap_exited(&mut self) -> Result<()> {
        if let Some(mut child) = self.child.take() {
            child
                .terminate()
                .await
                .context("Cannot clean up exited endpoint process tree")?;
        }
        self.started_at = None;
        Ok(())
    }

    pub(super) async fn shutdown(&mut self) -> Result<()> {
        if let Some(mut child) = self.child.take() {
            child
                .terminate()
                .await
                .context("Cannot stop approved endpoint process tree")?;
        }
        self.started_at = None;
        Ok(())
    }
}

async fn verify_executable(path: String, expected: String) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        verify_executable_blocking(&PathBuf::from(path), &expected)
    })
    .await
    .context("Pinned executable verification task failed")??;
    Ok(())
}

fn verify_executable_blocking(path: &std::path::Path, expected: &str) -> Result<()> {
    config::reject_links(path)?;
    let mut file = std::fs::File::open(path).context("Pinned startup executable is unavailable")?;
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file() && metadata.len() > 0 && metadata.len() <= MAX_EXECUTABLE_BYTES,
        "Pinned startup executable has invalid size or type"
    );
    let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
    let mut read = 0u64;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        read = read.saturating_add(count as u64);
        ensure!(
            read <= MAX_EXECUTABLE_BYTES,
            "Pinned startup executable exceeds its size bound"
        );
        digest.update(&buffer[..count]);
    }
    let actual: String = digest
        .finish()
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    ensure!(
        actual == expected,
        "Pinned startup executable digest mismatch"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::endpoint_config::EndpointProfile;
    use std::collections::BTreeMap;

    fn pinned(
        executable: &str,
        arguments: Vec<String>,
        working_directory: String,
    ) -> EndpointStartup {
        let bytes = std::fs::read(executable).unwrap();
        EndpointStartup {
            id: "fixture-service".into(),
            executable: executable.into(),
            executable_sha256: crate::cluster::signing::sha256(&bytes),
            arguments,
            working_directory,
            environment: BTreeMap::new(),
        }
    }

    #[test]
    fn pinned_executable_mismatch_is_rejected() {
        let root = std::env::temp_dir().join(format!(
            "forest-startup-pin-{}",
            crate::cluster::protocol::identifier()
        ));
        std::fs::create_dir(&root).unwrap();
        let path = root.join("executable");
        std::fs::write(&path, b"original").unwrap();
        let expected = crate::cluster::signing::sha256(b"original");
        std::fs::write(&path, b"changed").unwrap();
        assert!(
            verify_executable_blocking(&path, &expected)
                .unwrap_err()
                .to_string()
                .contains("digest mismatch")
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn actual_child_crash_restart_and_shutdown_contain_descendants() {
        let root = std::env::temp_dir().join(format!(
            "forest-endpoint-startup-{}",
            crate::cluster::protocol::identifier()
        ));
        std::fs::create_dir(&root).unwrap();
        let pids = root.join("pids");
        let marker = root.join("escaped");
        let script = format!(
            "(/bin/sleep 1; /usr/bin/touch {}) & echo $! >> {}; wait",
            marker.display(),
            pids.display()
        );
        let shell = std::fs::canonicalize("/bin/sh").unwrap();
        let profile = pinned(
            shell.to_str().unwrap(),
            vec!["-c".into(), script],
            root.to_string_lossy().into_owned(),
        );
        let mut supervisor = StartupSupervisor::new(profile);
        supervisor.ensure_child(&mut || {}).await.unwrap();
        let first = supervisor.child.as_mut().unwrap().child_mut().id().unwrap();
        supervisor.ensure_child(&mut || {}).await.unwrap();
        assert_eq!(
            first,
            supervisor.child.as_mut().unwrap().child_mut().id().unwrap(),
            "repeated activation reuses the one owned child"
        );
        unsafe {
            libc::kill(first as i32, libc::SIGKILL);
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if supervisor
                    .child
                    .as_mut()
                    .unwrap()
                    .child_mut()
                    .try_wait()
                    .unwrap()
                    .is_some()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        supervisor.ensure_child(&mut || {}).await.unwrap();
        let second = supervisor.child.as_mut().unwrap().child_mut().id().unwrap();
        assert_ne!(first, second, "crashed service gets one replacement child");
        supervisor.shutdown().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert!(
            !marker.exists(),
            "contained descendant cannot outlive worker shutdown"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn running_child_is_not_ready_without_a_successful_model_probe() {
        use std::os::unix::fs::PermissionsExt;
        let root = std::env::temp_dir().join(format!(
            "forest-endpoint-not-ready-{}",
            crate::cluster::protocol::identifier()
        ));
        std::fs::create_dir_all(root.join("config")).unwrap();
        let token = root.join("config/endpoint.token");
        std::fs::write(&token, b"fixture-token").unwrap();
        std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o600)).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let unused = listener.local_addr().unwrap();
        drop(listener);
        let endpoint_profile: EndpointProfile = serde_json::from_value(serde_json::json!({
            "model_id":"fixture","version":"v1","upstream_model":"fixture-model","base_url":format!("http://{unused}/v1"),
            "credential_file":"config/endpoint.token","capabilities":["chat"],"concurrency":1,"resource_class":"endpoint","manifest_sha256":"a".repeat(64)
        })).unwrap();
        let endpoint = EndpointRuntime::new(&root, endpoint_profile).unwrap();
        let sleep = std::fs::canonicalize("/bin/sleep").unwrap();
        let profile = pinned(sleep.to_str().unwrap(), vec!["10".into()], "/tmp".into());
        let mut supervisor = StartupSupervisor::new(profile);
        let error = supervisor
            .ensure_ready_for(&endpoint, Duration::from_millis(300), || {})
            .await
            .unwrap_err();
        assert!(error.to_string().contains("did not become ready"));
        assert!(
            supervisor
                .child
                .as_mut()
                .unwrap()
                .child_mut()
                .try_wait()
                .unwrap()
                .is_none(),
            "process start does not imply endpoint readiness"
        );
        supervisor.shutdown().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    mod recovery {
        use super::*;
        use crate::worker::{config::WorkerConfig, runtime::Runtime, secrets};
        use axum::{
            Json, Router,
            extract::State,
            http::StatusCode,
            response::{IntoResponse, Response},
            routing::get,
        };
        use serde_json::{Value, json};
        use std::sync::{
            Arc,
            atomic::{AtomicBool, AtomicU8, Ordering},
        };
        use tokio::sync::{Semaphore, mpsc, watch};

        #[derive(Clone)]
        struct ProbeControl {
            mode: Arc<AtomicU8>,
            probes: mpsc::UnboundedSender<u8>,
            release: Arc<Semaphore>,
        }

        async fn models(State(control): State<ProbeControl>) -> Response {
            let mode = control.mode.load(Ordering::Acquire);
            control.probes.send(mode).unwrap();
            if mode == 1 {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            if mode == 2 {
                control.release.acquire().await.unwrap().forget();
            }
            Json(json!({"data":[{"id":"fixture-model"}]})).into_response()
        }

        struct Fixture {
            runtime: Runtime,
            root: PathBuf,
            server: tokio::task::JoinHandle<()>,
            control: ProbeControl,
            probes: mpsc::UnboundedReceiver<u8>,
            healthy: Arc<AtomicBool>,
            loaded: watch::Receiver<Value>,
        }

        impl Fixture {
            async fn new() -> Self {
                let root = std::env::temp_dir().join(format!(
                    "forest-endpoint-recovery-{}",
                    crate::cluster::protocol::identifier()
                ));
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                let (probes, observed) = mpsc::unbounded_channel();
                let control = ProbeControl {
                    mode: Arc::new(AtomicU8::new(0)),
                    probes,
                    release: Arc::new(Semaphore::new(0)),
                };
                let app = Router::new()
                    .route("/v1/models", get(models))
                    .with_state(control.clone());
                let server = tokio::spawn(async move {
                    axum::serve(listener, app).await.unwrap();
                });
                let mut config = WorkerConfig::new(
                    "fixture-node",
                    "wss://master.example/ws/v1/workers",
                    root.clone(),
                )
                .unwrap();
                let sleep = std::fs::canonicalize("/bin/sleep").unwrap();
                let startup = pinned(sleep.to_str().unwrap(), vec!["120".into()], "/tmp".into());
                config.openai_compatible = vec![serde_json::from_value(json!({
                    "model_id":"fixture","version":"v1","upstream_model":"fixture-model","base_url":format!("http://{address}/v1"),
                    "credential_file":"config/endpoint.token","capabilities":["chat"],"concurrency":1,"resource_class":"endpoint","manifest_sha256":"a".repeat(64),
                    "startup":startup
                })).unwrap()];
                config.create_layout().unwrap();
                secrets::store_token(&root.join("config/endpoint.token"), b"fixture-token")
                    .unwrap();
                let healthy = Arc::new(AtomicBool::new(false));
                let mut runtime = Runtime::new(config, healthy.clone()).await.unwrap();
                let loaded = runtime.loaded_models();
                runtime.prepare("fixture", "v1").await.unwrap();
                Self {
                    runtime,
                    root,
                    server,
                    control,
                    probes: observed,
                    healthy,
                    loaded,
                }
            }

            async fn observed(&mut self, mode: u8) {
                tokio::time::timeout(Duration::from_secs(7), async {
                    while self.probes.recv().await.unwrap() != mode {}
                })
                .await
                .expect("background monitor reaches the controlled HTTP probe");
            }

            async fn readiness(&self, ready: bool) {
                tokio::time::timeout(Duration::from_secs(1), async {
                    loop {
                        if self.healthy.load(Ordering::Acquire) == ready
                            && self.loaded.borrow().as_array().unwrap().is_empty() != ready
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("health and loaded identity change before the recovery budget");
            }

            async fn child_id(&self) -> u32 {
                self.runtime.startup_services["fixture-service"]
                    .lock()
                    .await
                    .child
                    .as_mut()
                    .unwrap()
                    .child_mut()
                    .id()
                    .unwrap()
            }
        }

        impl Drop for Fixture {
            fn drop(&mut self) {
                self.server.abort();
                let _ = std::fs::remove_dir_all(&self.root);
            }
        }

        #[tokio::test]
        async fn failed_probe_clears_readiness_and_blocks_same_model_prepare_until_recovered() {
            let mut fixture = Fixture::new().await;
            let original = fixture.loaded.borrow().clone();
            let child = fixture.child_id().await;
            fixture.control.mode.store(1, Ordering::Release);
            fixture.observed(1).await;
            fixture.readiness(false).await;
            assert_eq!(fixture.runtime.inventory()[0]["is_loaded"], false);
            let mut preparation = Box::pin(fixture.runtime.prepare("fixture", "v1"));
            assert!(
                tokio::time::timeout(Duration::from_millis(350), &mut preparation)
                    .await
                    .is_err(),
                "same-model work waits for readiness instead of using stale health"
            );
            fixture.control.mode.store(0, Ordering::Release);
            tokio::time::timeout(Duration::from_secs(3), preparation)
                .await
                .unwrap()
                .unwrap();
            fixture.readiness(true).await;
            assert_eq!(*fixture.loaded.borrow(), original);
            assert_eq!(
                fixture.child_id().await,
                child,
                "an HTTP outage does not spawn a duplicate child"
            );
            fixture.runtime.shutdown().await.unwrap();
        }

        #[tokio::test]
        async fn exited_child_clears_readiness_before_replacement_model_probe_completes() {
            let mut fixture = Fixture::new().await;
            let original = fixture.loaded.borrow().clone();
            let child = fixture.child_id().await;
            fixture.control.mode.store(2, Ordering::Release);
            assert_eq!(unsafe { libc::kill(child as i32, libc::SIGKILL) }, 0);
            fixture.observed(2).await;
            fixture.readiness(false).await;
            assert_eq!(fixture.runtime.inventory()[0]["is_loaded"], false);
            fixture.control.mode.store(0, Ordering::Release);
            fixture.control.release.add_permits(1);
            fixture.readiness(true).await;
            assert_eq!(*fixture.loaded.borrow(), original);
            assert_ne!(
                fixture.child_id().await,
                child,
                "the replacement child needs its own exact-model readiness proof"
            );
            fixture.runtime.shutdown().await.unwrap();
        }

        #[tokio::test]
        async fn connection_watchdog_preserves_idle_endpoint_recovery() {
            let mut fixture = Fixture::new().await;
            let original = fixture.loaded.borrow().clone();
            let child = fixture.child_id().await;
            fixture.control.mode.store(2, Ordering::Release);
            assert_eq!(unsafe { libc::kill(child as i32, libc::SIGKILL) }, 0);
            fixture.observed(2).await;
            fixture.readiness(false).await;
            fixture.runtime.monitor_health().await;
            assert!(!fixture.healthy.load(Ordering::Acquire));
            assert!(fixture.loaded.borrow().as_array().unwrap().is_empty());
            fixture.control.mode.store(0, Ordering::Release);
            fixture.control.release.add_permits(1);
            fixture.readiness(true).await;
            assert_eq!(*fixture.loaded.borrow(), original);
            let replacement = fixture.child_id().await;
            assert_ne!(replacement, child);
            for _ in 0..3 {
                fixture.runtime.monitor_health().await;
                assert_eq!(fixture.child_id().await, replacement);
            }
            fixture.runtime.shutdown().await.unwrap();
        }

        #[tokio::test]
        async fn healthy_child_keeps_readiness_during_successful_monitor_probe() {
            let mut fixture = Fixture::new().await;
            let original = fixture.loaded.borrow().clone();
            let child = fixture.child_id().await;
            fixture.control.mode.store(2, Ordering::Release);
            fixture.observed(2).await;
            assert!(fixture.healthy.load(Ordering::Acquire));
            assert_eq!(*fixture.loaded.borrow(), original);
            fixture.control.mode.store(0, Ordering::Release);
            fixture.control.release.add_permits(1);
            fixture.readiness(true).await;
            assert_eq!(fixture.child_id().await, child);
            fixture.runtime.shutdown().await.unwrap();
        }
    }
}
