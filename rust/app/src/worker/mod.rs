pub mod comfyui;
pub mod command_config;
mod commands;
pub mod config;
pub mod connection;
mod downloads;
mod lan_sync;
mod package_store;
pub mod endpoint_config;
pub mod journal;
mod lifecycle_fs;
pub mod operations;
pub mod process;
mod release_update;
pub mod runtime;
pub mod secrets;
pub mod sse;
pub mod telemetry;
mod timing;

use anyhow::{Context, bail};
use config::WorkerConfig;
use std::io::{BufRead, IsTerminal, Read};
use std::path::PathBuf;
use zeroize::Zeroizing;

pub async fn dispatch(args: &[String]) -> anyhow::Result<()> {
    let command = args.first().map(String::as_str).unwrap_or("help");
    if command == "verify-release" {
        anyhow::ensure!(
            args.len() == 9,
            "Usage: 9r worker verify-release --public-key PATH --manifest PATH --signature PATH --binary PATH"
        );
        let mut paths = std::collections::HashMap::new();
        for pair in args[1..].chunks_exact(2) {
            anyhow::ensure!(
                ["--public-key", "--manifest", "--signature", "--binary"]
                    .contains(&pair[0].as_str())
                    && paths
                        .insert(pair[0].as_str(), std::path::Path::new(&pair[1]))
                        .is_none(),
                "Invalid release verifier arguments"
            );
        }
        operations::verify_release(
            paths["--public-key"],
            paths["--manifest"],
            paths["--signature"],
            paths["--binary"],
        )?;
        println!("Signed release verified");
        return Ok(());
    }
    if matches!(command, "help" | "--help" | "-h")
        || args
            .iter()
            .skip(1)
            .any(|value| matches!(value.as_str(), "--help" | "-h"))
    {
        println!(
            "9r worker init --worker-id PC01 --control-url wss://master/ws/v1/workers [--root PATH] [--token-stdin]\n9r worker run|status|install-service|uninstall-service|repair-launcher [--config PATH]\n9r worker profile-digest|profile-secret --config PATH --profile MODEL_ID@VERSION [--token-stdin]\n9r worker command-profile-digest --config PATH --profile PROFILE_ID"
        );
        return Ok(());
    }
    let mut worker_id = None;
    let mut control_url = None;
    let mut root = None;
    let mut config_path = None;
    let mut token_stdin = false;
    let mut profile_selector = None;
    let mut arguments = args.iter().skip(1);
    while let Some(flag) = arguments.next() {
        if flag == "--token-stdin" {
            token_stdin = true;
            continue;
        }
        if !matches!(
            flag.as_str(),
            "--worker-id" | "--control-url" | "--root" | "--config" | "--profile"
        ) {
            bail!("Unknown worker option: {flag}");
        }
        let value = arguments
            .next()
            .with_context(|| format!("Missing value for {flag}"))?
            .clone();
        match flag.as_str() {
            "--worker-id" => worker_id = Some(value),
            "--control-url" => control_url = Some(value),
            "--root" => root = Some(PathBuf::from(value)),
            "--config" => config_path = Some(PathBuf::from(value)),
            "--profile" => profile_selector = Some(value),
            _ => unreachable!(),
        }
    }
    let root = match root {
        Some(root) => root,
        None => config::default_root()?,
    };
    if command == "init" {
        anyhow::ensure!(config_path.is_none(), "init uses --root, not --config");
        let config = WorkerConfig::new(
            &worker_id.context("--worker-id is required")?,
            &control_url.context("--control-url is required")?,
            root,
        )?;
        config.create_layout()?;
        let _lock = process::InstanceLock::acquire(&config.root)?;
        let path = config.root.join("config/worker.json");
        anyhow::ensure!(
            !path.exists() && !config.root.join("config/worker.token").exists(),
            "Worker already initialized; credentials will not be overwritten"
        );
        let token = read_enrollment_token(token_stdin)?;
        secrets::store_token(&config.root.join("config/worker.token"), token.as_bytes())?;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        let mut file = options.open(&path)?;
        secrets::restrict_access(&path)?;
        use std::io::Write;
        file.write_all(&serde_json::to_vec_pretty(&config)?)?;
        file.sync_all()?;
        write_new(
            &config.root.join("start-worker.cmd"),
            config.startup_wrapper()?.as_bytes(),
        )?;
        let startup_log_script = config.root.join("start-worker.ps1");
        write_new(
            &startup_log_script,
            config.startup_logging_script()?.as_bytes(),
        )?;
        secrets::restrict_access(&startup_log_script)?;
        write_new(&config.root.join("state/active-models.json"), b"{}\n")?;
        let executable = std::env::current_exe()?;
        let destination = config.root.join(if cfg!(windows) {
            "bin/9r.exe"
        } else {
            "bin/9r"
        });
        config::reject_links(&destination)?;
        if destination.exists() {
            anyhow::ensure!(
                std::fs::canonicalize(&executable)? == std::fs::canonicalize(&destination)?,
                "Worker binary already exists at destination"
            );
        } else {
            let mut source = std::fs::File::open(executable)?;
            let mut target = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&destination)?;
            std::io::copy(&mut source, &mut target)?;
            target.sync_all()?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&destination, std::fs::Permissions::from_mode(0o700))?;
            }
        }
        let _journal = journal::Journal::open(&config.root.join("state/operations.sqlite"))?;
        println!(
            "Initialized {}; install the trusted deployment-public.pem in config before running",
            config.worker_id
        );
        return Ok(());
    }
    anyhow::ensure!(
        worker_id.is_none()
            && control_url.is_none()
            && (!token_stdin || command == "profile-secret"),
        "Enrollment options are only valid with init or profile-secret"
    );
    let config =
        WorkerConfig::load(&config_path.unwrap_or_else(|| root.join("config/worker.json")))?;
    if command == "command-profile-digest" {
        let id = profile_selector.context("--profile PROFILE_ID is required")?;
        let profile = config
            .command_profiles
            .iter()
            .find(|profile| profile.id == id)
            .context("Local command profile not found")?;
        println!("{}", profile.digest()?);
        return Ok(());
    }
    if matches!(command, "profile-digest" | "profile-secret") {
        let selector = profile_selector.context("--profile MODEL_ID@VERSION is required")?;
        let profile = config
            .openai_compatible
            .iter()
            .find(|profile| format!("{}@{}", profile.model_id, profile.version) == selector)
            .context("Exact local endpoint profile not found")?;
        if command == "profile-digest" {
            println!("{}", profile.digest()?);
        } else {
            let credential = read_enrollment_token(token_stdin)?;
            secrets::store_token(
                &config.root.join(&profile.credential_file),
                credential.as_bytes(),
            )?;
            println!("Endpoint credential protected for the worker account");
        }
        return Ok(());
    }
    anyhow::ensure!(
        profile_selector.is_none(),
        "--profile requires profile-digest or profile-secret"
    );
    match command {
        "run" => {
            connection::run(config).await?;
        }
        "status" => {
            let running = process::InstanceLock::is_held(&config.root)?;
            println!(
                "{}: configured; instance lock {}",
                config.worker_id,
                if running {
                    "held (connection health unknown)"
                } else {
                    "available (stopped)"
                }
            );
        }
        "install-service" => crate::cli::service::install_worker(&config)?,
        "uninstall-service" => crate::cli::service::uninstall_worker(&config)?,
        "repair-launcher" => {
            #[cfg(windows)]
            {
                refresh_startup_launcher(&config)?;
                println!("Worker launcher refreshed. Start its existing scheduled task under the enrollment account.");
            }
            #[cfg(not(windows))]
            bail!("Managed worker launcher repair requires Windows");
        }
        _ => bail!("Unknown worker command: {command}"),
    }
    Ok(())
}

#[cfg(any(windows, test))]
fn refresh_startup_launcher(config: &WorkerConfig) -> anyhow::Result<()> {
    let _lock = process::InstanceLock::acquire(&config.root)?;
    for (name, script) in [
        ("start-worker.ps1", config.startup_logging_script()?),
        ("start-worker.cmd", config.startup_wrapper()?),
    ] {
        lifecycle_fs::atomic(&config.root.join(name), script.as_bytes())?;
    }
    Ok(())
}

fn write_new(path: &std::path::Path, bytes: &[u8]) -> anyhow::Result<()> {
    config::reject_links(path)?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?;
    use std::io::Write;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

fn read_enrollment_token(from_stdin: bool) -> anyhow::Result<Zeroizing<String>> {
    let token = if from_stdin {
        let mut token = Zeroizing::new(String::new());
        std::io::stdin().lock().take(8194).read_line(&mut token)?;
        while token.ends_with(['\r', '\n']) {
            token.pop();
        }
        token
    } else {
        anyhow::ensure!(
            std::io::stdin().is_terminal(),
            "Use --token-stdin explicitly for a noninteractive enrollment token"
        );
        Zeroizing::new(rpassword::prompt_password("Enrollment token: ")?)
    };
    anyhow::ensure!(
        !token.is_empty() && token.len() <= 8192,
        "Enrollment token is empty or too large"
    );
    Ok(token)
}

#[cfg(test)]
mod launcher_repair_tests {
    use super::*;

    #[test]
    fn worker_update_launcher_repair_requires_stopped_worker_and_preserves_configuration() {
        let config = WorkerConfig::new(
            "PC01",
            "wss://master.test/ws/v1/workers",
            std::env::temp_dir().join(format!("forest-launcher-{}", crate::cluster::protocol::identifier())),
        ).unwrap();
        config.create_layout().unwrap();
        let path = config.root.join("config/worker.json");
        let token = config.root.join("config/worker.token");
        std::fs::write(&path, b"existing config").unwrap();
        std::fs::write(&token, b"protected token fixture").unwrap();
        std::fs::write(config.root.join("start-worker.ps1"), b"old launcher").unwrap();
        let lock = process::InstanceLock::acquire(&config.root).unwrap();
        assert!(refresh_startup_launcher(&config).is_err());
        assert_eq!(std::fs::read(config.root.join("start-worker.ps1")).unwrap(), b"old launcher");
        drop(lock);
        refresh_startup_launcher(&config).unwrap();
        assert_eq!(std::fs::read_to_string(config.root.join("start-worker.ps1")).unwrap(), config.startup_logging_script().unwrap());
        assert_eq!(std::fs::read_to_string(config.root.join("start-worker.cmd")).unwrap(), config.startup_wrapper().unwrap());
        assert_eq!(std::fs::read(path).unwrap(), b"existing config");
        assert_eq!(std::fs::read(token).unwrap(), b"protected token fixture");
        std::fs::remove_dir_all(config.root).unwrap();
    }
}
