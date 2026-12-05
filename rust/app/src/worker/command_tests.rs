use super::tests::{execute_signed, operation, signer, worker};
use super::*;
use crate::worker::command_config::{CommandInput, SignedCommand};

fn profile(config: &mut WorkerConfig, args: &[&str]) {
    config.command_profiles.push(serde_json::from_value(json!({"id":"probe","executable":"/bin/sh","args":args,
        "cwd":config.root,"env":{},"inherit_env":[],"timeout_secs":2,"max_output_bytes":256,"parameters":{"mode":"fixed"}})).unwrap());
    config.validate().unwrap();
}

fn command(config: &WorkerConfig) -> crate::cluster::signing::Operation {
    let mut op = operation(Action::ExecuteCommand, None);
    op.command = Some(SignedCommand {
        input: CommandInput {
            profile_id: "probe".into(),
            arguments: vec![],
            shell_command: None,
        },
        profile_sha256: config.command_profiles[0].digest().unwrap(),
    });
    op
}

async fn runtime(config: &WorkerConfig) -> Runtime {
    Runtime::new(
        config.clone(),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn command_executes_current_identity_once_with_durable_result_and_bounded_redacted_output() {
    let mut config = worker();
    profile(
        &mut config,
        &[
            "-c",
            "id -u; printf '%s' \"$FIXTURE_TOKEN\"; printf '%01024d' 0; printf 'error-stream' >&2",
        ],
    );
    // No inherited PATH or master-provided environment; an explicit local grant.
    config.command_profiles[0].args[1] = "/usr/bin/id -u; printf '%s' \"$FIXTURE_TOKEN\"; printf '%01024d' 0; printf 'error-stream' >&2".into();
    config.command_profiles[0].env.insert(
        "FIXTURE_TOKEN".into(),
        "forest-fixture-command-credential".into(),
    );
    let (service, _) = signer(&config);
    let signed = service.sign(command(&config)).unwrap();
    let (_, result, events) = execute_signed(&config, runtime(&config).await, signed.clone()).await;
    let result = result.unwrap();
    assert_eq!(result["exit_code"], 0);
    assert_eq!(result["timed_out"], false);
    assert!(
        result["stdout"]
            .as_str()
            .unwrap()
            .starts_with(&format!("{}\n", unsafe { libc::geteuid() }))
    );
    assert!(
        !result
            .to_string()
            .contains("forest-fixture-command-credential")
    );
    assert!(result["stdout"].as_str().unwrap().contains("[REDACTED]"));
    assert_eq!(result["truncated"], true);
    assert!(
        result["stdout"].as_str().unwrap().len() + result["stderr"].as_str().unwrap().len() <= 256
    );
    let mut journal = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    assert_eq!(
        accept(&config, &mut journal, &signed).unwrap(),
        BeginOutcome::Existing(OperationState::Succeeded)
    );
    assert_eq!(
        journal
            .operation_events(&signed.operation.operation_id, 0)
            .unwrap(),
        events
    );
    let (output, _events) = mpsc::channel(32);
    let (_, replayed) = run(
        config.clone(),
        runtime(&config).await,
        signed,
        CancellationToken::new(),
        output,
    )
    .await;
    assert!(replayed.is_err());
    std::fs::remove_dir_all(config.root).unwrap();
}

#[tokio::test]
async fn command_timeout_kills_descendants_and_failed_exit_is_not_a_success() {
    let mut config = worker();
    let pid_file = config.root.join("child.pid");
    let script = format!("/bin/sleep 30 & echo $! > '{}'; wait", pid_file.display());
    profile(&mut config, &["-c", &script]);
    config.command_profiles[0].timeout_secs = 1;
    let (service, _) = signer(&config);
    let signed = service.sign(command(&config)).unwrap();
    let (_, result, events) = execute_signed(&config, runtime(&config).await, signed).await;
    assert_eq!(result.unwrap()["timed_out"], true);
    assert_eq!(events.last().unwrap()["success"], false);
    let pid = std::fs::read_to_string(pid_file)
        .unwrap()
        .trim()
        .parse::<i32>()
        .unwrap();
    for _ in 0..20 {
        let alive = std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
            stat.split(") ")
                .nth(1)
                .is_some_and(|tail| !tail.starts_with('Z'))
        });
        if !alive {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        !std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| stat
            .split(") ")
            .nth(1)
            .is_some_and(|tail| !tail.starts_with('Z')))
    );
    config.command_profiles[0].args = vec!["-c".into(), "exit 7".into()];
    let signed = service.sign(command(&config)).unwrap();
    let (_, result, events) = execute_signed(&config, runtime(&config).await, signed).await;
    assert_eq!(result.unwrap()["exit_code"], 7);
    assert_eq!(events.last().unwrap()["success"], false);
    std::fs::remove_dir_all(config.root).unwrap();
}

#[tokio::test]
async fn command_unknown_changed_policy_tampering_and_crash_do_not_execute() {
    let mut config = worker();
    profile(&mut config, &["-c", "printf executed >> sentinel"]);
    let (service, _) = signer(&config);
    let mut journal = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    let signed = service.sign(command(&config)).unwrap();
    let mut changed = signed.clone();
    changed
        .operation
        .command
        .as_mut()
        .unwrap()
        .input
        .arguments
        .push("injected".into());
    assert!(accept(&config, &mut journal, &changed).is_err());
    let mut op = command(&config);
    op.command
        .as_mut()
        .unwrap()
        .input
        .arguments
        .push("injected".into());
    assert!(accept(&config, &mut journal, &service.sign(op).unwrap()).is_err());
    let mut op = command(&config);
    op.command.as_mut().unwrap().input.profile_id = "unknown".into();
    assert!(accept(&config, &mut journal, &service.sign(op).unwrap()).is_err());
    config.command_profiles[0].timeout_secs = 3;
    assert!(accept(&config, &mut journal, &signed).is_err());
    config.command_profiles[0].timeout_secs = 2;
    assert_eq!(
        accept(&config, &mut journal, &signed).unwrap(),
        BeginOutcome::New
    );
    journal
        .transition(
            &signed.operation.operation_id,
            OperationState::Running,
            None,
        )
        .unwrap();
    // Simulate side effects followed by crash before the durable receipt.
    std::fs::write(config.root.join("sentinel"), "first-side-effect").unwrap();
    journal.interrupt_running().unwrap();
    let (output, _events) = mpsc::channel(32);
    let (_, result) = run(
        config.clone(),
        runtime(&config).await,
        signed,
        CancellationToken::new(),
        output,
    )
    .await;
    assert!(result.is_err());
    assert_eq!(
        std::fs::read_to_string(config.root.join("sentinel")).unwrap(),
        "first-side-effect"
    );
    assert!(serde_json::from_value::<crate::cluster::deployments::DeploymentRequest>(json!({"action":"EXECUTE_COMMAND","all":true,"executable":"/bin/sh","command":{"profile_id":"probe"}})).is_err());
    std::fs::remove_dir_all(config.root).unwrap();
}

#[tokio::test]
async fn command_remote_arguments_are_literal_and_shell_is_an_explicit_local_grant() {
    let mut config = worker();
    profile(&mut config, &[]);
    config.command_profiles[0].executable = "/usr/bin/printf".into();
    config.command_profiles[0].args = vec!["%s".into()];
    config.command_profiles[0].parameters =
        super::super::command_config::ParameterPolicy::RemoteArgs {
            max_count: 2,
            max_arg_bytes: 64,
            max_total_bytes: 128,
        };
    let (service, _) = signer(&config);
    let mut op = command(&config);
    op.command.as_mut().unwrap().input.arguments = vec!["$(touch sentinel); literal".into()];
    let (_, result, _) =
        execute_signed(&config, runtime(&config).await, service.sign(op).unwrap()).await;
    assert_eq!(result.unwrap()["stdout"], "$(touch sentinel); literal");
    assert!(!config.root.join("sentinel").exists());
    config.command_profiles[0].executable = "/bin/sh".into();
    config.command_profiles[0].args = vec!["-c".into()];
    config.command_profiles[0].parameters =
        super::super::command_config::ParameterPolicy::ShellCommand { max_bytes: 64 };
    let mut op = command(&config);
    op.command.as_mut().unwrap().input.shell_command = Some("printf approved-shell".into());
    let (_, result, _) =
        execute_signed(&config, runtime(&config).await, service.sign(op).unwrap()).await;
    assert_eq!(result.unwrap()["stdout"], "approved-shell");
    let inventory = config.command_profiles[0].inventory().unwrap();
    assert_eq!(inventory.trust_grant, "worker-user-remote-execution");
    let encoded = serde_json::to_string(&inventory).unwrap();
    assert!(!encoded.contains("/bin/sh"));
    std::fs::remove_dir_all(config.root).unwrap();
}
