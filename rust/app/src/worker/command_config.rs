use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::PathBuf};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum ParameterPolicy {
    #[default]
    Fixed,
    RemoteArgs {
        max_count: usize,
        max_arg_bytes: usize,
        max_total_bytes: usize,
    },
    ShellCommand {
        max_bytes: usize,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandProfile {
    pub id: String,
    pub executable: PathBuf,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub cwd: Option<PathBuf>,
    #[serde(default)]
    pub inherit_env: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub timeout_secs: u64,
    pub max_output_bytes: usize,
    #[serde(default)]
    pub parameters: ParameterPolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CommandInput {
    pub profile_id: String,
    #[serde(default)]
    pub arguments: Vec<String>,
    #[serde(default)]
    pub shell_command: Option<String>,
}

impl CommandInput {
    pub fn validate(&self) -> Result<()> {
        crate::cluster::signing::identity(&self.profile_id)?;
        ensure!(
            self.arguments.len() <= 128
                && self.arguments.iter().all(|arg| valid_text(arg, 8192))
                && self.arguments.iter().map(String::len).sum::<usize>() <= 32768
                && self
                    .shell_command
                    .as_ref()
                    .is_none_or(|text| valid_text(text, 32768))
                && (self.shell_command.is_none() || self.arguments.is_empty()),
            "Invalid bounded command input"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SignedCommand {
    pub input: CommandInput,
    pub profile_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandInventory {
    pub id: String,
    pub profile_sha256: String,
    pub parameter_mode: String,
    pub timeout_secs: u64,
    pub max_output_bytes: usize,
    pub concurrency: u8,
    pub trust_grant: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandResult {
    pub profile_id: String,
    pub profile_sha256: String,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub success: bool,
    pub started_at: String,
    pub duration_ms: u64,
    pub stdout: String,
    pub stderr: String,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
    pub truncated: bool,
    pub trust_grant: String,
}

impl CommandResult {
    pub fn validate(&self) -> Result<()> {
        crate::cluster::signing::identity(&self.profile_id)?;
        super::config::validate_digest(&self.profile_sha256)?;
        ensure!(
            self.stdout.len() + self.stderr.len() <= 8192
                && self.started_at.len() <= 64
                && self.duration_ms <= 3_605_000
                && ["fixed", "worker-user-remote-execution"].contains(&self.trust_grant.as_str())
                && self.success == (!self.timed_out && self.exit_code == Some(0)),
            "Invalid bounded command result"
        );
        Ok(())
    }
}

impl CommandInventory {
    pub fn validate(&self) -> Result<()> {
        crate::cluster::signing::identity(&self.id)?;
        super::config::validate_digest(&self.profile_sha256)?;
        ensure!(
            (1..=3600).contains(&self.timeout_secs)
                && (1..=8192).contains(&self.max_output_bytes)
                && self.concurrency == 1
                && ["fixed", "remote_args", "shell_command"]
                    .contains(&self.parameter_mode.as_str())
                && self.trust_grant
                    == if self.parameter_mode == "fixed" {
                        "fixed"
                    } else {
                        "worker-user-remote-execution"
                    },
            "Invalid command inventory"
        );
        Ok(())
    }
}

fn valid_text(value: &str, limit: usize) -> bool {
    value.len() <= limit && !value.contains('\0')
}

impl CommandProfile {
    pub fn validate(&self) -> Result<()> {
        crate::cluster::signing::identity(&self.id)?;
        let valid_path = |path: &std::path::Path| {
            path.is_absolute()
                && path.to_str().is_some_and(|text| valid_text(text, 4096))
                && !path.components().any(|part| {
                    matches!(
                        part,
                        std::path::Component::ParentDir | std::path::Component::CurDir
                    )
                })
        };
        ensure!(
            valid_path(&self.executable) && self.cwd.as_ref().is_none_or(|path| valid_path(path)),
            "Command executable and cwd must be absolute local paths"
        );
        ensure!(
            self.args.len() <= 128
                && self.args.iter().all(|arg| valid_text(arg, 8192))
                && self.args.iter().map(String::len).sum::<usize>() <= 32768
                && (1..=3600).contains(&self.timeout_secs)
                && (1..=8192).contains(&self.max_output_bytes),
            "Invalid command limits"
        );
        let valid_name = |name: &str| {
            !name.is_empty()
                && name.len() <= 128
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        };
        let mut names = std::collections::HashSet::new();
        ensure!(
            self.inherit_env.len() + self.env.len() <= 64
                && self
                    .inherit_env
                    .iter()
                    .all(|name| valid_name(name) && names.insert(name.to_ascii_uppercase()))
                && self.env.iter().all(|(name, value)| valid_name(name)
                    && names.insert(name.to_ascii_uppercase())
                    && valid_text(value, 8192))
                && self.env.values().map(String::len).sum::<usize>() <= 32768,
            "Invalid local command environment policy"
        );
        match self.parameters {
            ParameterPolicy::Fixed => {}
            ParameterPolicy::RemoteArgs {
                max_count,
                max_arg_bytes,
                max_total_bytes,
            } => ensure!(
                (1..=128).contains(&max_count)
                    && (1..=8192).contains(&max_arg_bytes)
                    && (1..=32768).contains(&max_total_bytes),
                "Invalid remote argument limits"
            ),
            ParameterPolicy::ShellCommand { max_bytes } => ensure!(
                (1..=32768).contains(&max_bytes),
                "Invalid shell command limit"
            ),
        }
        Ok(())
    }

    pub fn digest(&self) -> Result<String> {
        self.validate()?;
        Ok(crate::cluster::signing::sha256(
            &crate::cluster::signing::canonical(self)?,
        ))
    }

    pub fn inventory(&self) -> Result<CommandInventory> {
        let mode = match self.parameters {
            ParameterPolicy::Fixed => "fixed",
            ParameterPolicy::RemoteArgs { .. } => "remote_args",
            ParameterPolicy::ShellCommand { .. } => "shell_command",
        };
        Ok(CommandInventory {
            id: self.id.clone(),
            profile_sha256: self.digest()?,
            parameter_mode: mode.into(),
            timeout_secs: self.timeout_secs,
            max_output_bytes: self.max_output_bytes,
            concurrency: 1,
            trust_grant: if mode == "fixed" {
                "fixed"
            } else {
                "worker-user-remote-execution"
            }
            .into(),
        })
    }

    pub fn resolve<'a>(
        config: &'a super::config::WorkerConfig,
        command: &SignedCommand,
    ) -> Result<&'a Self> {
        command.input.validate()?;
        super::config::validate_digest(&command.profile_sha256)?;
        let profile = config
            .command_profiles
            .iter()
            .find(|profile| profile.id == command.input.profile_id)
            .context("Command profile is not locally approved")?;
        ensure!(
            profile.digest()? == command.profile_sha256,
            "Local command profile approval changed"
        );
        match profile.parameters {
            ParameterPolicy::Fixed => ensure!(
                command.input.arguments.is_empty() && command.input.shell_command.is_none(),
                "Fixed command profile rejects remote parameters"
            ),
            ParameterPolicy::RemoteArgs {
                max_count,
                max_arg_bytes,
                max_total_bytes,
            } => ensure!(
                command.input.shell_command.is_none()
                    && command.input.arguments.len() <= max_count
                    && command
                        .input
                        .arguments
                        .iter()
                        .all(|arg| arg.len() <= max_arg_bytes)
                    && command
                        .input
                        .arguments
                        .iter()
                        .map(String::len)
                        .sum::<usize>()
                        <= max_total_bytes,
                "Remote arguments exceed local policy"
            ),
            ParameterPolicy::ShellCommand { max_bytes } => ensure!(
                command.input.arguments.is_empty()
                    && command
                        .input
                        .shell_command
                        .as_ref()
                        .is_some_and(|text| !text.is_empty() && text.len() <= max_bytes),
                "Shell command exceeds local policy"
            ),
        }
        Ok(profile)
    }
}
