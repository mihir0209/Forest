use super::{
    command_config::{CommandProfile, SignedCommand},
    config::WorkerConfig,
    process::SupervisedChild,
};
use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::{
    process::Stdio,
    time::{Duration, Instant},
};
use tokio::io::{AsyncRead, AsyncReadExt};
use zeroize::Zeroizing;

pub fn inventory(config: &WorkerConfig) -> Result<Vec<super::command_config::CommandInventory>> {
    config
        .command_profiles
        .iter()
        .map(CommandProfile::inventory)
        .collect()
}

async fn capture(mut input: impl AsyncRead + Unpin, limit: usize) -> Result<(Vec<u8>, bool)> {
    let mut retained = Vec::new();
    let mut truncated = false;
    let mut chunk = [0u8; 4096];
    loop {
        let count = input.read(&mut chunk).await?;
        if count == 0 {
            return Ok((retained, truncated));
        }
        let keep = count.min(limit.saturating_sub(retained.len()));
        retained.extend_from_slice(&chunk[..keep]);
        truncated |= keep < count;
    }
}

fn secret_values(config: &WorkerConfig, extra: &[Zeroizing<String>]) -> Vec<Zeroizing<String>> {
    let mut secrets = extra.to_vec();
    for path in std::iter::once(config.root.join("config/worker.token")).chain(
        config
            .openai_compatible
            .iter()
            .map(|profile| config.root.join(&profile.credential_file)),
    ) {
        if let Ok(value) = super::secrets::load_token(&path) {
            if let Ok(value) = String::from_utf8(value.to_vec()) {
                if !value.is_empty() {
                    secrets.push(Zeroizing::new(value));
                }
            }
        }
    }
    for profile in &config.command_profiles {
        for value in profile.env.values().filter(|value| !value.is_empty()) {
            secrets.push(Zeroizing::new(value.clone()));
        }
        for name in &profile.inherit_env {
            if let Ok(value) = std::env::var(name) {
                if !value.is_empty() {
                    secrets.push(Zeroizing::new(value));
                }
            }
        }
    }
    secrets.sort_by_key(|value| std::cmp::Reverse(value.len()));
    secrets
}

fn redact(
    bytes: &[u8],
    mut truncated: bool,
    limit: usize,
    secrets: &[Zeroizing<String>],
) -> (String, bool) {
    let mut text = String::from_utf8_lossy(bytes).into_owned();
    for secret in secrets {
        text = text.replace(secret.as_str(), "[REDACTED]");
        // Capture can end in the middle of a known credential. Never retain
        // that credential's partial prefix at a truncation boundary.
        if truncated {
            for (length, _) in secret.char_indices().rev().filter(|(index, _)| *index > 0) {
                if text.ends_with(&secret[..length]) {
                    text.truncate(text.len() - length);
                    text.push_str("[REDACTED]");
                    break;
                }
            }
        }
    }
    if text.len() > limit {
        let mut end = limit;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
        truncated = true;
    }
    (text, truncated)
}

pub(super) async fn run(
    config: &WorkerConfig,
    signed: &SignedCommand,
    extra: &[Zeroizing<String>],
) -> Result<Value> {
    let profile = CommandProfile::resolve(config, signed)?;
    let secrets = secret_values(config, extra);
    let mut command = tokio::process::Command::new(&profile.executable);
    command.args(&profile.args).args(&signed.input.arguments);
    if let Some(shell) = &signed.input.shell_command {
        command.arg(shell);
    }
    command.env_clear();
    for name in &profile.inherit_env {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    command.envs(&profile.env);
    command.current_dir(profile.cwd.as_deref().unwrap_or(&config.root));
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let started_at = chrono::Utc::now();
    let started = Instant::now();
    let mut child = SupervisedChild::spawn(&mut command)?;
    let stdout = child
        .child_mut()
        .stdout
        .take()
        .context("Missing command stdout")?;
    let stderr = child
        .child_mut()
        .stderr
        .take()
        .context("Missing command stderr")?;
    let mut output = tokio::spawn(capture(stdout, profile.max_output_bytes / 2));
    let mut errors = tokio::spawn(capture(
        stderr,
        profile.max_output_bytes - profile.max_output_bytes / 2,
    ));
    let waited = tokio::time::timeout(
        Duration::from_secs(profile.timeout_secs),
        child.child_mut().wait(),
    )
    .await;
    let (exit_code, timed_out) = match waited {
        Ok(status) => (status?.code(), false),
        Err(_) => {
            child.terminate().await?;
            (None, true)
        }
    };
    // A parent may exit before its descendants close inherited pipe handles.
    // Closing the supervision boundary kills those descendants before draining.
    drop(child);
    let captured = tokio::time::timeout(Duration::from_secs(2), async {
        Ok::<_, anyhow::Error>(((&mut output).await??, (&mut errors).await??))
    })
    .await;
    let ((stdout, out_truncated), (stderr, err_truncated)) = match captured {
        Ok(result) => result?,
        Err(_) => {
            output.abort();
            errors.abort();
            anyhow::bail!("Command output drain timed out");
        }
    };
    let (stdout, out_truncated) = redact(
        &stdout,
        out_truncated,
        profile.max_output_bytes / 2,
        &secrets,
    );
    let (stderr, err_truncated) = redact(
        &stderr,
        err_truncated,
        profile.max_output_bytes - profile.max_output_bytes / 2,
        &secrets,
    );
    Ok(
        json!({"profile_id":profile.id,"profile_sha256":signed.profile_sha256,"exit_code":exit_code,"timed_out":timed_out,
        "success":!timed_out && exit_code == Some(0), "started_at":started_at.to_rfc3339(),"duration_ms":started.elapsed().as_millis() as u64,
        "stdout":stdout,"stderr":stderr,
        "stdout_truncated":out_truncated,"stderr_truncated":err_truncated,"truncated":out_truncated || err_truncated,
        "trust_grant":profile.inventory()?.trust_grant}),
    )
}
