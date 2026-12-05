use super::super::{
    config,
    endpoint_config::EndpointStartup,
    process::SupervisedChild,
};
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
    pub(super) async fn ensure_ready(&mut self, endpoint: &EndpointRuntime) -> Result<()> {
        self.ensure_ready_for(endpoint, READINESS_BUDGET).await
    }

    async fn ensure_ready_for(
        &mut self,
        endpoint: &EndpointRuntime,
        budget: Duration,
    ) -> Result<()> {
        let deadline = tokio::time::Instant::now() + budget;
        loop {
            self.ensure_child().await?;
            if endpoint.probe().await.is_ok() {
                return Ok(());
            }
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

    async fn ensure_child(&mut self) -> Result<()> {
        if let Some(child) = &mut self.child {
            if child.child_mut().try_wait()?.is_none() {
                if self.started_at.is_some_and(|started| started.elapsed() >= Duration::from_secs(60)) {
                    self.restart_count = 1;
                }
                return Ok(());
            }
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
        supervisor.ensure_child().await.unwrap();
        let first = supervisor.child.as_mut().unwrap().child_mut().id().unwrap();
        supervisor.ensure_child().await.unwrap();
        assert_eq!(first, supervisor.child.as_mut().unwrap().child_mut().id().unwrap(), "repeated activation reuses the one owned child");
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
        supervisor.ensure_child().await.unwrap();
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
            .ensure_ready_for(&endpoint, Duration::from_millis(300))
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
}
