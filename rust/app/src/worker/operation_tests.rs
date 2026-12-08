use super::*;
#[cfg(unix)]
use crate as worker_fixture_api;
use crate::cluster::{
    protocol,
    signing::{Manifest, ModelFile, Operation, SigningService},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::AtomicBool},
};
#[cfg(unix)]
#[path = "../../tests/fixtures/worker.rs"]
mod fixture;

pub(super) fn signer(config: &WorkerConfig) -> (SigningService, Ed25519KeyPair) {
    let document = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let key = Ed25519KeyPair::from_pkcs8(document.as_ref()).unwrap();
    std::fs::write(
        config.root.join("config/deployment-public.pem"),
        STANDARD.encode(key.public_key().as_ref()),
    )
    .unwrap();
    (
        SigningService::new(
            Some(&STANDARD.encode(document.as_ref())),
            None,
            vec!["https://repository.test/".into()],
        )
        .unwrap(),
        key,
    )
}

pub(super) fn worker() -> WorkerConfig {
    let config = WorkerConfig::new(
        "PC01",
        "wss://master.test/ws/v1/workers",
        std::env::temp_dir().join(format!("forest-operation-{}", protocol::identifier())),
    )
    .unwrap();
    config.create_layout().unwrap();
    config
}

pub(super) fn operation(action: Action, manifest: Option<SignedManifest>) -> Operation {
    let now = chrono::Utc::now().timestamp();
    Operation {
        operation_id: protocol::identifier(),
        nonce: protocol::identifier(),
        target_worker_id: "PC01".into(),
        action,
        manifest_sha256: manifest
            .as_ref()
            .map(|signed| signed.manifest.digest().unwrap())
            .unwrap_or_default(),
        issued_at: now,
        expires_at: now + 600,
        model_id: manifest
            .as_ref()
            .map(|signed| signed.manifest.model_id.clone()),
        version: manifest
            .as_ref()
            .map(|signed| signed.manifest.version.clone()),
        manifest,
        sources: BTreeMap::new(),
        command: None,
        transfer: None,
    }
}

fn package(
    config: &WorkerConfig,
    key: &Ed25519KeyPair,
    version: &str,
    body: &[u8],
    workload: &str,
) -> SignedManifest {
    let manifest = Manifest {
        model_id: "pine".into(),
        version: version.into(),
        runtime: "llama.cpp".into(),
        workload: workload.into(),
        runtime_version: "fixture-1".into(),
        min_vram_mb: 100,
        min_disk_bytes: body.len() as u64,
        execution_vram_mb: Some(json!(20)),
        endpoint_profile: None,
        files: vec![ModelFile {
            path: "weights.gguf".into(),
            source_id: "source".into(),
            bytes: body.len() as u64,
            sha256: signing::sha256(body),
        }],
    };
    let signed = SignedManifest {
        signature_b64: STANDARD.encode(key.sign(&signing::canonical(&manifest).unwrap()).as_ref()),
        manifest,
    };
    let destination = package_path(config, "pine", version).unwrap();
    std::fs::create_dir_all(&destination).unwrap();
    std::fs::write(destination.join("weights.gguf"), body).unwrap();
    std::fs::write(
        destination.join("forest.manifest.json"),
        serde_json::to_vec(&signed).unwrap(),
    )
    .unwrap();
    lifecycle_fs::immutable_tree(&destination).unwrap();
    signed
}

pub(super) async fn execute_signed(
    config: &WorkerConfig,
    runtime: Runtime,
    signed: SignedOperation,
) -> (Runtime, Result<Value>, Vec<Value>) {
    let mut journal = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    assert_eq!(
        accept(config, &mut journal, &signed).unwrap(),
        BeginOutcome::New
    );
    let (output, mut events) = mpsc::channel(32);
    let task = tokio::spawn(run(
        config.clone(),
        runtime,
        signed,
        CancellationToken::new(),
        output,
    ));
    let mut observed = Vec::new();
    while let Some(event) = events.recv().await {
        observed.push(event);
    }
    let (runtime, result) = task.await.unwrap();
    (runtime, result, observed)
}

#[tokio::test]
async fn durable_operation_replay_nonce_and_signature_guards_survive_restart() {
    let config = worker();
    let (service, key) = signer(&config);
    let signed = service.sign(operation(Action::GetStatus, None)).unwrap();
    let runtime = Runtime::new(config.clone(), Arc::new(AtomicBool::new(false)))
        .await
        .unwrap();
    let (_, result, events) = execute_signed(&config, runtime, signed.clone()).await;
    assert!(result.is_ok());
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["seq"], 1);
    assert_eq!(events[1]["seq"], 2);
    let mut reopened = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    assert_eq!(
        accept(&config, &mut reopened, &signed).unwrap(),
        BeginOutcome::Existing(OperationState::Succeeded)
    );
    assert_eq!(
        reopened
            .operation_events(&signed.operation.operation_id, 0)
            .unwrap(),
        events
    );
    let mut reused = signed.operation.clone();
    reused.operation_id = protocol::identifier();
    assert!(accept(&config, &mut reopened, &service.sign(reused).unwrap()).is_err());
    let mut modified = signed.clone();
    modified.operation.action = Action::Drain;
    assert!(accept(&config, &mut reopened, &modified).is_err());
    for (worker, issued, expires) in [("PC02", -1, 600), ("PC01", 100, 600), ("PC01", -600, -1)] {
        let mut invalid = operation(Action::GetStatus, None);
        invalid.target_worker_id = worker.into();
        let now = chrono::Utc::now().timestamp();
        invalid.issued_at = now + issued;
        invalid.expires_at = now + expires;
        let signed = SignedOperation {
            signature_b64: STANDARD
                .encode(key.sign(&signing::canonical(&invalid).unwrap()).as_ref()),
            operation: invalid,
        };
        assert!(accept(&config, &mut reopened, &signed).is_err());
    }
    let fresh = service.sign(operation(Action::GetStatus, None)).unwrap();
    accept(&config, &mut reopened, &fresh).unwrap();
    reopened
        .transition(&fresh.operation.operation_id, OperationState::Running, None)
        .unwrap();
    drop(reopened);
    let mut restarted = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    assert_eq!(restarted.interrupt_running().unwrap(), 1);
    assert_eq!(
        accept(&config, &mut restarted, &fresh).unwrap(),
        BeginOutcome::Existing(OperationState::Interrupted)
    );
    std::fs::remove_dir_all(config.root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn embedding_signed_inventory_carries_workload_and_hides_incompatible_runtime() {
    let mut config = worker();
    let (_, key) = signer(&config);
    let signed = package(&config, &key, "v1", b"GGUF embedding fixture", "embedding");
    let executable = config.root.join("runtimes/llama.cpp/pinned-runtime");
    std::fs::write(&executable, b"pinned fixture only, never executed").unwrap();
    fixture::set_mode(&executable, 0o555);
    config.llama = Some(crate::worker::config::LlamaConfig {
        executable: "runtimes/llama.cpp/pinned-runtime".into(),
        sha256: fixture::hash(&executable),
        runtime_version: "fixture-1".into(),
        models: vec![],
    });
    let models = managed_llama(&config).unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].workload, "embedding");
    assert_eq!(models[0].manifest_sha256, signed.manifest.digest().unwrap());
    let runtime = Runtime::new(config.clone(), Arc::new(AtomicBool::new(false)))
        .await
        .unwrap();
    assert!(runtime.supports_workload("embedding", "pine", "v1"));
    assert!(!runtime.supports_workload("text", "pine", "v1"));
    assert_eq!(runtime.inventory()[0]["workload"], "embedding");
    assert_eq!(runtime.inventory().as_array().unwrap().len(), 1);
    config.llama.as_mut().unwrap().runtime_version = "unsupported-runtime".into();
    let runtime = Runtime::new(config.clone(), Arc::new(AtomicBool::new(false)))
        .await
        .unwrap();
    assert_eq!(runtime.inventory(), json!([]));
    assert!(!runtime.supports_workload("embedding", "pine", "v1"));
    config.llama = None;
    let runtime = Runtime::new(config.clone(), Arc::new(AtomicBool::new(false)))
        .await
        .unwrap();
    assert_eq!(runtime.inventory(), json!([]));
    assert!(!runtime.supports_workload("embedding", "pine", "v1"));
    let mut unsupported = signed.manifest;
    unsupported.runtime = "comfyui".into();
    assert!(unsupported.validate().is_err());
    unsupported.runtime = "llama.cpp".into();
    unsupported.workload = "image".into();
    assert!(unsupported.validate().is_err());
    unsupported.workload = "embedding".into();
    let mut extra = unsupported.files[0].clone();
    extra.path = "other.gguf".into();
    unsupported.files.push(extra);
    assert!(unsupported.validate().is_err());
    std::fs::remove_dir_all(config.root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn health_tested_atomic_switch_rolls_back_and_signed_unload_delete_drain_resume_share_runtime()
 {
    let fixture = fixture::Fixture::new("lifecycle").await;
    let config = &fixture.config;
    let (service, key) = signer(config);
    let good = package(config, &key, "v1", b"GGUF good fixture", "text");
    let bad = package(config, &key, "v2", b"GGUFfail fixture", "text");
    let mut runtime = Runtime::new(config.clone(), Arc::new(AtomicBool::new(false)))
        .await
        .unwrap();
    assert!(
        runtime
            .inventory()
            .as_array()
            .unwrap()
            .iter()
            .any(|record| record["model_id"] == "pine" && record["active"] == false)
    );
    let switched = execute_signed(
        config,
        runtime,
        service
            .sign(operation(Action::SwitchModel, Some(good.clone())))
            .unwrap(),
    )
    .await;
    runtime = switched.0;
    assert!(switched.1.is_ok());
    assert!(runtime.healthy());
    let initial_pid = fixture::wait_file(&config.root.join("runtime.pid"))
        .await
        .trim()
        .parse::<i32>()
        .unwrap();
    let pointer = lifecycle_fs::read(&config.root.join("state/active-models.json"), 65536).unwrap();
    assert_eq!(
        active_models(config).unwrap().current.unwrap().version,
        "v1"
    );
    let rollback = execute_signed(
        config,
        runtime,
        service
            .sign(operation(Action::SwitchModel, Some(bad.clone())))
            .unwrap(),
    )
    .await;
    runtime = rollback.0;
    assert!(rollback.1.is_err());
    assert!(
        rollback
            .2
            .iter()
            .any(|event| event["stage"] == "rolled_back")
    );
    assert!(
        runtime.healthy(),
        "previous runtime must pass readiness after rollback"
    );
    assert_eq!(
        lifecycle_fs::read(&config.root.join("state/active-models.json"), 65536).unwrap(),
        pointer
    );
    fixture::assert_process_stopped(initial_pid).await;
    let failed_delete = execute_signed(
        config,
        runtime,
        service
            .sign(operation(Action::DeleteModel, Some(good.clone())))
            .unwrap(),
    )
    .await;
    runtime = failed_delete.0;
    assert!(failed_delete.1.is_err());
    assert!(config.root.join("models/pine/v1/weights.gguf").exists());
    let unloaded = execute_signed(
        config,
        runtime,
        service
            .sign(operation(Action::UnloadModel, Some(good.clone())))
            .unwrap(),
    )
    .await;
    runtime = unloaded.0;
    assert!(unloaded.1.is_ok());
    assert_eq!(*runtime.loaded_models().borrow(), json!([]));
    assert!(active_models(config).unwrap().current.is_none());
    let deleted = execute_signed(
        config,
        runtime,
        service
            .sign(operation(Action::DeleteModel, Some(good)))
            .unwrap(),
    )
    .await;
    runtime = deleted.0;
    assert!(deleted.1.is_ok());
    assert!(!config.root.join("models/pine/v1").exists());
    let drained = execute_signed(
        config,
        runtime,
        service.sign(operation(Action::Drain, None)).unwrap(),
    )
    .await;
    runtime = drained.0;
    assert!(drained.1.is_ok());
    assert!(active_models(config).unwrap().drained);
    let resumed = execute_signed(
        config,
        runtime,
        service.sign(operation(Action::Resume, None)).unwrap(),
    )
    .await;
    runtime = resumed.0;
    assert!(resumed.1.is_ok());
    assert!(!active_models(config).unwrap().drained);
    runtime.stop().await;
}

#[test]
fn release_verifier_authenticates_exact_raw_bytes_and_bounded_executable() {
    let config = worker();
    let (_, key) = signer(&config);
    let binary = config.root.join("9r-windows-x64.exe");
    std::fs::write(&binary, b"trusted signed executable fixture").unwrap();
    let manifest = config.root.join("release.json");
    let signature = config.root.join("release.json.sig");
    let bytes=serde_json::to_vec_pretty(&json!({"format":"forest-release-v1","filename":"9r-windows-x64.exe","bytes":std::fs::metadata(&binary).unwrap().len(),"sha256":downloads::file_hash(&binary).unwrap()})).unwrap();
    std::fs::write(&manifest, &bytes).unwrap();
    std::fs::write(&signature, key.sign(&bytes).as_ref()).unwrap();
    verify_release(
        &config.root.join("config/deployment-public.pem"),
        &manifest,
        &signature,
        &binary,
    )
    .unwrap();
    let mut changed = bytes.clone();
    changed.push(b'\n');
    std::fs::write(&manifest, changed).unwrap();
    assert!(
        verify_release(
            &config.root.join("config/deployment-public.pem"),
            &manifest,
            &signature,
            &binary
        )
        .is_err()
    );
    std::fs::write(&manifest, bytes).unwrap();
    std::fs::write(&binary, b"modified").unwrap();
    assert!(
        verify_release(
            &config.root.join("config/deployment-public.pem"),
            &manifest,
            &signature,
            &binary
        )
        .is_err()
    );
    std::fs::remove_dir_all(config.root).unwrap();
}

#[test]
fn release_verifier_rejects_signed_manifest_with_wrong_artifact_name_or_size() {
    let config = worker();
    let (_, key) = signer(&config);
    let binary = config.root.join("9r-windows-x64.exe");
    std::fs::write(&binary, b"trusted signed executable fixture").unwrap();
    let manifest = config.root.join("release.json");
    let signature = config.root.join("release.json.sig");
    for invalid in [
        json!({"format":"forest-release-v1","filename":"other.exe","bytes":32,"sha256":downloads::file_hash(&binary).unwrap()}),
        json!({"format":"forest-release-v1","filename":"9r-windows-x64.exe","bytes":0,"sha256":downloads::file_hash(&binary).unwrap()}),
        json!({"format":"forest-release-v1","filename":"9r-windows-x64.exe","bytes":u64::MAX,"sha256":downloads::file_hash(&binary).unwrap()}),
    ] {
        let bytes = serde_json::to_vec(&invalid).unwrap();
        std::fs::write(&manifest, &bytes).unwrap();
        std::fs::write(&signature, key.sign(&bytes).as_ref()).unwrap();
        assert!(
            verify_release(
                &config.root.join("config/deployment-public.pem"),
                &manifest,
                &signature,
                &binary
            )
            .is_err()
        );
    }
    std::fs::remove_dir_all(config.root).unwrap();
}

#[test]
fn update_operation_verifies_master_grants_and_deduplicates_durably() {
    let config = worker();
    let (service, _) = signer(&config);
    let service = service
        .with_worker_release_base("https://downloads.example/releases/v1/")
        .unwrap();
    let mut op = operation(Action::UpdateAgent, None);
    op.sources = service.worker_release_sources(op.expires_at).unwrap();
    let signed = service.sign(op).unwrap();
    assert!(verify_operation(&config, &signed).is_ok());

    let mut journal = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    assert_eq!(
        accept(&config, &mut journal, &signed).unwrap(),
        BeginOutcome::New
    );
    assert_eq!(
        accept(&config, &mut journal, &signed).unwrap(),
        BeginOutcome::Existing(OperationState::Received)
    );
    std::fs::remove_dir_all(config.root).unwrap();
}

#[test]
fn failed_windows_handoff_receipt_becomes_replayable_durable_operation_result() {
    let config = worker();
    let (service, _) = signer(&config);
    let service = service
        .with_worker_release_base("https://downloads.example/releases/v1/")
        .unwrap();
    let mut operation = operation(Action::UpdateAgent, None);
    operation.sources = service
        .worker_release_sources(operation.expires_at)
        .unwrap();
    let signed = service.sign(operation).unwrap();
    let id = &signed.operation.operation_id;
    let mut journal = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    assert_eq!(
        accept(&config, &mut journal, &signed).unwrap(),
        BeginOutcome::New
    );
    journal
        .transition(id, OperationState::Running, None)
        .unwrap();
    journal.request_restart(id).unwrap();

    let executable = config.root.join("bin/9r.exe");
    let staged = config
        .root
        .join("bin")
        .join(format!("9r.exe.update-{id}.new"));
    let backup = config
        .root
        .join("bin")
        .join(format!("9r.exe.previous-{id}"));
    let intent = crate::worker::release_update::PendingUpdate {
        operation_id: id.clone(),
        sha256: "a".repeat(64),
        previous_sha256: "b".repeat(64),
        executable,
        staged,
        backup,
        task_name: format!("AI-Cluster-{}", config.worker_id),
        state: "handoff_started".into(),
    };
    std::fs::write(
        config
            .root
            .join("state")
            .join(format!("worker-update-{id}.json")),
        serde_json::to_vec(&intent).unwrap(),
    )
    .unwrap();
    std::fs::write(
        config
            .root
            .join("state")
            .join(format!("worker-update-{id}.result.json")),
        serde_json::json!({
            "format":"forest-worker-update-result-v1",
            "operation_id":id,
            "compensation_complete":false,
            "rollback_succeeded":false,
            "scheduled_task_restart_succeeded":false
        })
        .to_string(),
    )
    .unwrap();

    crate::worker::release_update::import_handoff_result(&config, &mut journal).unwrap();
    let record = journal.get(id).unwrap().unwrap();
    assert_eq!(record.state, OperationState::Failed);
    assert!(
        record
            .result
            .unwrap()
            .contains("worker_update_handoff_failed")
    );
    assert!(journal.pending_restart().unwrap().is_none());
    assert_eq!(
        accept(&config, &mut journal, &signed).unwrap(),
        BeginOutcome::Existing(OperationState::Failed)
    );
    let events = journal.operation_events(id, 0).unwrap();
    assert_eq!(events.last().unwrap()["event_type"], "OP_RESULT");
    assert_eq!(events.last().unwrap()["success"], false);
    assert_eq!(
        events.last().unwrap()["result"]["compensation_complete"],
        false
    );
    assert!(
        !config
            .root
            .join("state")
            .join(format!("worker-update-{id}.result.json"))
            .exists()
    );
    std::fs::remove_dir_all(config.root).unwrap();
}

#[tokio::test]
async fn same_install_recovers_complete_and_partially_frozen_staging_but_rejects_corruption() {
    for frozen_file in ["weights.gguf", "forest.manifest.json", "all"] {
        let config = worker();
        let (service, key) = signer(&config);
        let signed_manifest = package(&config, &key, "v1", b"GGUF frozen fixture", "text");
        let mut op = operation(Action::InstallModel, Some(signed_manifest));
        op.sources.insert(
            "source".into(),
            signing::SourceGrant {
                url: "https://repository.test/model.gguf".into(),
                expires_at: op.expires_at,
            },
        );
        let mut config = config;
        config.lifecycle.repository_bases = vec!["https://repository.test/".into()];
        let signed = service.sign(op).unwrap();
        let destination = package_path(&config, "pine", "v1").unwrap();
        let staging = config
            .root
            .join("staging")
            .join(&signed.operation.operation_id);
        std::fs::rename(&destination, &staging).unwrap();
        if frozen_file != "all" {
            let path = staging.join(if frozen_file == "weights.gguf" {
                "forest.manifest.json"
            } else {
                "weights.gguf"
            });
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
            #[cfg(windows)]
            {
                let mut permissions = std::fs::metadata(&path).unwrap().permissions();
                permissions.set_readonly(false);
                std::fs::set_permissions(path, permissions).unwrap();
            }
        }
        let mut journal = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
        accept(&config, &mut journal, &signed).unwrap();
        journal
            .transition(
                &signed.operation.operation_id,
                OperationState::Running,
                None,
            )
            .unwrap();
        journal.interrupt_running().unwrap();
        assert_eq!(
            accept(&config, &mut journal, &signed).unwrap(),
            BeginOutcome::Existing(OperationState::Interrupted)
        );
        let runtime = Runtime::new(config.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .unwrap();
        let (output, mut events) = mpsc::channel(32);
        let (runtime, result) = run(
            config.clone(),
            runtime,
            signed.clone(),
            CancellationToken::new(),
            output,
        )
        .await;
        assert!(result.is_ok(), "frozen staging must commit: {result:?}");
        assert!(destination.exists());
        verify_package(&config, signed.operation.manifest.as_ref().unwrap()).unwrap();
        assert!(
            std::fs::metadata(destination.join("weights.gguf"))
                .unwrap()
                .permissions()
                .readonly()
        );
        assert_eq!(
            journal
                .get(&signed.operation.operation_id)
                .unwrap()
                .unwrap()
                .state,
            OperationState::Succeeded
        );
        while events.try_recv().is_ok() {}
        drop(runtime);
        // A different interrupted install has frozen but invalid bytes. It must not commit.
        let mut corrupt = signed.operation.clone();
        corrupt.operation_id = protocol::identifier();
        corrupt.nonce = protocol::identifier();
        let corrupt = service.sign(corrupt).unwrap();
        let staging = config
            .root
            .join("staging")
            .join(&corrupt.operation.operation_id);
        std::fs::rename(&destination, &staging).unwrap();
        let artifact = staging.join("weights.gguf");
        std::fs::remove_file(&artifact).unwrap();
        std::fs::write(&artifact, b"GGUF corrupt fixture").unwrap();
        lifecycle_fs::immutable_tree(&staging).unwrap();
        accept(&config, &mut journal, &corrupt).unwrap();
        journal
            .transition(
                &corrupt.operation.operation_id,
                OperationState::Running,
                None,
            )
            .unwrap();
        journal.interrupt_running().unwrap();
        let runtime = Runtime::new(config.clone(), Arc::new(AtomicBool::new(false)))
            .await
            .unwrap();
        let (output, mut corrupt_events) = mpsc::channel(32);
        let (_, result) = run(
            config.clone(),
            runtime,
            corrupt,
            CancellationToken::new(),
            output,
        )
        .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Frozen staging bytes failed verification")
        );
        let mut observed = Vec::new();
        while let Ok(event) = corrupt_events.try_recv() {
            observed.push(event);
        }
        assert_eq!(observed.last().unwrap()["success"], false);
        assert!(!destination.exists(), "unverified bytes must never install");
        lifecycle_fs::remove_tree(&staging).unwrap();
        std::fs::remove_dir_all(config.root).unwrap();
    }
}

#[tokio::test]
async fn restart_runner_persists_nonterminal_intent_without_any_terminal_write_or_receipt() {
    let config = worker();
    let (service, _) = signer(&config);
    let signed = service.sign(operation(Action::RestartAgent, None)).unwrap();
    let runtime = Runtime::new(config.clone(), Arc::new(AtomicBool::new(false)))
        .await
        .unwrap();
    let (_, result, events) = execute_signed(&config, runtime, signed.clone()).await;
    assert_eq!(result.unwrap()["restart_agent"], true);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["event_type"], "OP_PROGRESS");
    let journal = Journal::open(&config.root.join("state/operations.sqlite")).unwrap();
    assert_eq!(
        journal
            .get(&signed.operation.operation_id)
            .unwrap()
            .unwrap()
            .state,
        OperationState::Running
    );
    assert_eq!(
        journal.pending_restart().unwrap().as_deref(),
        Some(signed.operation.operation_id.as_str())
    );
    drop(journal);
    std::fs::remove_dir_all(config.root).unwrap();
}
