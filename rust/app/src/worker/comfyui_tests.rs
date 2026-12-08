use super::*;
use axum::{
    Json, Router,
    extract::{
        Path as AxumPath, Query, State,
        ws::{Message as WsMessage, WebSocketUpgrade},
    },
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::sync::Notify;

#[derive(Clone)]
struct FixtureState {
    client: Arc<Mutex<Option<String>>>,
    submitted: Arc<Mutex<Option<Value>>>,
    prompt: Arc<Notify>,
    interrupts: Arc<AtomicUsize>,
    filename: String,
    bytes: Vec<u8>,
    hold: bool,
    oversize: bool,
    error: bool,
}
struct Fixture {
    root: PathBuf,
    runtime: ComfyRuntime,
    workflow: ApprovedWorkflow,
    state: FixtureState,
    server: tokio::task::JoinHandle<()>,
}
impl Fixture {
    async fn start(
        format: &str,
        filename: &str,
        bytes: Vec<u8>,
        hold: bool,
        oversize: bool,
        error: bool,
    ) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = FixtureState {
            client: Default::default(),
            submitted: Default::default(),
            prompt: Default::default(),
            interrupts: Default::default(),
            filename: filename.into(),
            bytes,
            hold,
            oversize,
            error,
        };
        let router = Router::new()
            .route(
                "/system_stats",
                get(|| async { Json(json!({"devices":[{"type":"cuda","vram_total":1024}]})) }),
            )
            .route("/ws", get(ws))
            .route("/prompt", post(submit))
            .route("/history/{prompt}", get(history))
            .route("/view", get(view))
            .route("/interrupt", post(interrupt))
            .with_state(state.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let root = std::env::temp_dir().join(format!(
            "forest-comfy-{}",
            crate::cluster::protocol::identifier()
        ));
        let mut worker =
            WorkerConfig::new("PC01", "wss://master.example/ws/v1/workers", root.clone()).unwrap();
        worker.runtime_templates.comfyui_port = port;
        worker.create_layout().unwrap();
        std::fs::create_dir_all(root.join("runtimes/ComfyUI/workflows")).unwrap();
        std::fs::create_dir_all(root.join("models/test/1")).unwrap();
        let graph = json!({"1":{"class_type":"ApprovedNode","inputs":{"text":"template","seed":0,"steps":30,"width":512,"height":512,"ckpt_name":"untrusted.safetensors"}}});
        let template = PathBuf::from("runtimes/ComfyUI/workflows/approved.json");
        let checkpoint = PathBuf::from("models/test/1/approved.safetensors");
        let template_bytes = serde_json::to_vec(&graph).unwrap();
        std::fs::write(root.join(&template), &template_bytes).unwrap();
        std::fs::write(root.join(&checkpoint), b"fixture-weights").unwrap();
        for path in [root.join(&template), root.join(&checkpoint)] {
            let mut permissions = std::fs::metadata(&path).unwrap().permissions();
            permissions.set_readonly(true);
            std::fs::set_permissions(path, permissions).unwrap();
        }
        let workflow = ApprovedWorkflow {
            model_id: "test".into(),
            version: "1".into(),
            manifest_sha256: "0".repeat(64),
            workload: if ["mp4", "webm"].contains(&format) {
                "video"
            } else {
                "image"
            }
            .into(),
            template,
            template_sha256: crate::cluster::signing::sha256(&template_bytes),
            checkpoint,
            checkpoint_sha256: crate::cluster::signing::sha256(b"fixture-weights"),
            checkpoint_name: "approved.safetensors".into(),
            output_format: format.into(),
            prompt_node: "1".into(),
            seed_node: "1".into(),
            seed_input: "seed".into(),
            steps_node: "1".into(),
            width_node: "1".into(),
            height_node: "1".into(),
            checkpoint_node: "1".into(),
        };
        let config = ComfyUiConfig {
            runtime_version: "fixture".into(),
            python_sha256: "0".repeat(64),
            main_sha256: "0".repeat(64),
            extra_paths_sha256: "0".repeat(64),
            runtime_files: Vec::new(),
            workflows: vec![workflow.clone()],
        };
        let mut runtime = ComfyRuntime::new(&worker, config).unwrap();
        let mut command = tokio::process::Command::new("sh");
        command.args(["-c", "sleep 60"]);
        runtime.child = Some(SupervisedChild::spawn(&mut command).unwrap());
        Self {
            root,
            runtime,
            workflow,
            state,
            server,
        }
    }
    async fn run(&mut self, attempt: &str) -> Result<Vec<Artifact>> {
        let (output, _) = mpsc::channel(8);
        self.runtime.execute(&self.workflow,&json!({"prompt":" hello\u{0000} world ","seed":7,"steps":2,"size":"512x768","checkpoint":"ignored-client-value"}),"job",attempt,output,ExecutionScope::unleased(CancellationToken::new())).await
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
async fn ws(
    State(state): State<FixtureState>,
    Query(query): Query<HashMap<String, String>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    *state.client.lock().unwrap() = query.get("clientId").cloned();
    upgrade
        .on_upgrade(move |mut socket| async move {
            state.prompt.notified().await;
            socket
                .send(WsMessage::Binary(vec![0, 1, 2, 3].into()))
                .await
                .unwrap();
            socket
                .send(WsMessage::Text(
                    json!({"type":"executing","data":{"prompt_id":"unrelated","node":null}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            socket
                .send(WsMessage::Text(
                    json!({"type":"executed","data":{"prompt_id":"prompt-1","node":"1"}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            socket
                .send(WsMessage::Text(
                    json!({"type":"progress","data":{"prompt_id":"prompt-1","value":1,"max":2}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            if state.hold {
                let _ = socket.recv().await;
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            let message = if state.error {
                json!({"type":"execution_error","data":{"prompt_id":"prompt-1"}})
            } else {
                json!({"type":"executing","data":{"prompt_id":"prompt-1","node":null}})
            };
            socket
                .send(WsMessage::Text(message.to_string().into()))
                .await
                .unwrap();
        })
        .into_response()
}
async fn submit(State(state): State<FixtureState>, Json(body): Json<Value>) -> Response {
    if state.client.lock().unwrap().as_deref() != body["client_id"].as_str() {
        return StatusCode::CONFLICT.into_response();
    }
    *state.submitted.lock().unwrap() = Some(body);
    state.prompt.notify_one();
    Json(json!({"prompt_id":"prompt-1"})).into_response()
}
async fn history(
    State(state): State<FixtureState>,
    AxumPath(prompt): AxumPath<String>,
) -> Json<Value> {
    assert_eq!(prompt, "prompt-1");
    Json(
        json!({"prompt-1":{"outputs":{"1":{"images":[{"filename":state.filename,"subfolder":"","type":"output"}],"animated":[true]}}}}),
    )
}
async fn view(
    State(state): State<FixtureState>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    assert_eq!(query.get("filename"), Some(&state.filename));
    assert_eq!(query.get("type").map(String::as_str), Some("output"));
    if state.oversize {
        return (
            [(header::CONTENT_LENGTH, (MAX_OUTPUT_BYTES + 1).to_string())],
            state.bytes,
        )
            .into_response();
    }
    state.bytes.into_response()
}
async fn interrupt(State(state): State<FixtureState>) -> StatusCode {
    state.interrupts.fetch_add(1, Ordering::SeqCst);
    StatusCode::OK
}

#[tokio::test]
async fn actual_loopback_comfy_http_ws_image_and_video_flow_matches_prompt_and_magic() {
    for (format, filename, bytes) in [
        ("png", "image.png", b"\x89PNG\r\n\x1a\nimage bytes".to_vec()),
        (
            "mp4",
            "video.mp4",
            b"\0\0\0\x18ftypisomvideo bytes".to_vec(),
        ),
        ("webm", "video.webm", b"\x1aE\xdf\xa3video bytes".to_vec()),
    ] {
        let mut fixture =
            Fixture::start(format, filename, bytes.clone(), false, false, false).await;
        let (output, mut progress) = mpsc::channel(8);
        let started = std::time::Instant::now();
        let artifacts=fixture.runtime.execute(&fixture.workflow,&json!({"prompt":" hello\u{0000} world ","seed":7,"steps":2,"size":"512x768","checkpoint":"ignored"}),"job","attempt",output,ExecutionScope::unleased(CancellationToken::new())).await.unwrap();
        println!(
            "MEDIA_MEASUREMENTS source=real_loopback_comfy_http_ws format={format} execute_to_artifact_ms={}",
            started.elapsed().as_millis()
        );
        assert_eq!(artifacts.len(), 1);
        assert_eq!(std::fs::read(&artifacts[0].path).unwrap(), bytes);
        assert!(
            artifacts[0]
                .path
                .starts_with(fixture.root.join("outputs/job/attempt"))
        );
        assert_eq!(artifacts[0].sha256, crate::cluster::signing::sha256(&bytes));
        assert_eq!(
            progress.try_recv().unwrap()["_job_progress"]["progress"],
            50
        );
        let submitted = fixture.state.submitted.lock().unwrap().clone().unwrap();
        let inputs = &submitted["prompt"]["1"]["inputs"];
        assert_eq!(inputs["text"], "hello world");
        assert_eq!(inputs["seed"], 7);
        assert_eq!(inputs["width"], 512);
        assert_eq!(inputs["height"], 768);
        assert_eq!(inputs["ckpt_name"], "approved.safetensors");
        fixture.runtime.stop().await;
    }
}

#[tokio::test]
async fn rejects_unsafe_names_wrong_magic_oversize_and_execution_error() {
    for (filename, bytes, oversize, error) in [
        (
            "../escape.png",
            b"\x89PNG\r\n\x1a\nbytes".to_vec(),
            false,
            false,
        ),
        ("output.png", b"wrong image magic".to_vec(), false, false),
        (
            "output.png",
            b"\x89PNG\r\n\x1a\nbytes".to_vec(),
            true,
            false,
        ),
        (
            "output.png",
            b"\x89PNG\r\n\x1a\nbytes".to_vec(),
            false,
            true,
        ),
    ] {
        let mut fixture = Fixture::start("png", filename, bytes, false, oversize, error).await;
        assert!(fixture.run("attempt").await.is_err());
        assert!(!fixture.root.join("escape.png").exists());
        fixture.runtime.stop().await;
    }
    for input in [
        json!({"prompt":"test","seed":-1}),
        json!({"prompt":"test","steps":"30"}),
        json!({"prompt":"test","width":"512"}),
    ] {
        let mut fixture = Fixture::start(
            "png",
            "output.png",
            b"\x89PNG\r\n\x1a\nbytes".to_vec(),
            false,
            false,
            false,
        )
        .await;
        let (output, _) = mpsc::channel(1);
        assert!(
            fixture
                .runtime
                .execute(
                    &fixture.workflow,
                    &input,
                    "job",
                    "attempt",
                    output,
                    ExecutionScope::unleased(CancellationToken::new())
                )
                .await
                .is_err()
        );
        assert!(fixture.state.submitted.lock().unwrap().is_none());
        fixture.runtime.stop().await;
    }
}

#[tokio::test]
async fn cancellation_interrupts_and_terminates_owned_process_before_slot_reuse() {
    let mut fixture = Fixture::start(
        "png",
        "image.png",
        b"\x89PNG\r\n\x1a\nimage".to_vec(),
        true,
        false,
        false,
    )
    .await;
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    let state = fixture.state.clone();
    let watcher = tokio::spawn(async move {
        loop {
            if state.submitted.lock().unwrap().is_some() {
                trigger.cancel();
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let (output, _) = mpsc::channel(1);
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        fixture.runtime.execute(
            &fixture.workflow,
            &json!({"prompt":"test"}),
            "job",
            "attempt",
            output,
            ExecutionScope::unleased(cancel),
        ),
    )
    .await
    .unwrap();
    assert!(result.is_err());
    watcher.await.unwrap();
    assert!(fixture.state.interrupts.load(Ordering::SeqCst) > 0);
    assert!(fixture.runtime.child.is_none());
    assert!(!fixture.runtime.healthy());
}

#[test]
fn cancellation_while_verification_is_queued_never_submits_a_prompt() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut fixture = Fixture::start(
            "png",
            "image.png",
            b"\x89PNG\r\n\x1a\nimage".to_vec(),
            false,
            false,
            false,
        )
        .await;
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            blocked.recv().unwrap();
        });
        ready.await.unwrap();
        let cancel = CancellationToken::new();
        let (output, _) = mpsc::channel(8);
        let input = json!({"prompt":"test"});
        let result = {
            let operation = fixture.runtime.execute(
                &fixture.workflow,
                &input,
                "job",
                "attempt",
                output,
                ExecutionScope::unleased(cancel.clone()),
            );
            tokio::pin!(operation);
            assert!(futures_util::poll!(&mut operation).is_pending());
            cancel.cancel();
            tokio::time::timeout(Duration::from_secs(1), &mut operation).await
        };
        release.send(()).unwrap();
        blocker.await.unwrap();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert!(
            result
                .expect("cancellation must not wait for verification")
                .is_err()
        );
        assert!(
            fixture.state.submitted.lock().unwrap().is_none(),
            "cancelled verification must not submit a prompt"
        );
        assert!(
            fixture.runtime.child.is_none(),
            "cancellation must stop the owned runtime"
        );
    });
}

#[test]
fn lease_or_deadline_expiry_during_verification_never_submits_a_prompt() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        for expire_lease in [true, false] {
            let mut fixture = Fixture::start(
                "png",
                "image.png",
                b"\x89PNG\r\n\x1a\nimage".to_vec(),
                false,
                false,
                false,
            )
            .await;
            let (entered, ready) = tokio::sync::oneshot::channel();
            let (release, blocked) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                entered.send(()).unwrap();
                blocked.recv().unwrap();
            });
            ready.await.unwrap();
            let deadline = Instant::now() + Duration::from_millis(100);
            let (lease, receiver) = watch::channel(Instant::now() + Duration::from_secs(30));
            let scope = ExecutionScope::new(CancellationToken::new(), receiver, deadline);
            let (output, _) = mpsc::channel(8);
            let input = json!({"prompt":"test"});
            let result = {
                let operation = fixture.runtime.execute(
                    &fixture.workflow,
                    &input,
                    "job",
                    "attempt",
                    output,
                    scope,
                );
                tokio::pin!(operation);
                assert!(futures_util::poll!(&mut operation).is_pending());
                if expire_lease {
                    lease.send_replace(Instant::now() - Duration::from_secs(1));
                } else {
                    tokio::time::sleep_until(deadline).await;
                }
                tokio::time::timeout(Duration::from_secs(1), &mut operation).await
            };
            release.send(()).unwrap();
            blocker.await.unwrap();
            tokio::task::spawn_blocking(|| ()).await.unwrap();
            assert!(
                result
                    .expect("expiry must not wait for verification")
                    .is_err()
            );
            assert!(fixture.state.client.lock().unwrap().is_none());
            assert!(fixture.state.submitted.lock().unwrap().is_none());
            assert!(fixture.runtime.child.is_none());
        }
    });
}

#[test]
fn cancelled_cold_verification_cannot_start_a_process_after_unblocking() {
    use std::os::unix::fs::PermissionsExt;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut fixture = Fixture::start(
            "png",
            "image.png",
            b"\x89PNG\r\n\x1a\nimage".to_vec(),
            false,
            false,
            false,
        )
        .await;
        fixture.runtime.stop().await;
        std::fs::create_dir_all(fixture.root.join("runtimes/ComfyUI/python_embeded")).unwrap();
        for (relative, bytes) in [
            (
                "runtimes/ComfyUI/python_embeded/python.exe",
                b"#!/bin/sh\nprintf started > started\nsleep 60\n".as_slice(),
            ),
            ("runtimes/ComfyUI/main.py", b"approved main".as_slice()),
            ("runtimes/ComfyUI/extra_model_paths.yaml", b"{}".as_slice()),
        ] {
            let path = fixture.root.join(relative);
            std::fs::write(&path, bytes).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o555)).unwrap();
        }
        let mut pins = Vec::new();
        for relative in [
            "runtimes/ComfyUI/python_embeded/python.exe",
            "runtimes/ComfyUI/main.py",
            "runtimes/ComfyUI/extra_model_paths.yaml",
            "runtimes/ComfyUI/workflows/approved.json",
        ] {
            pins.push(crate::worker::config::RuntimeFile {
                path: relative.into(),
                sha256: crate::cluster::signing::sha256(
                    &std::fs::read(fixture.root.join(relative)).unwrap(),
                ),
            });
        }
        fixture.runtime.config.python_sha256 = pins[0].sha256.clone();
        fixture.runtime.config.main_sha256 = pins[1].sha256.clone();
        fixture.runtime.config.extra_paths_sha256 = pins[2].sha256.clone();
        fixture.runtime.config.runtime_files = pins;
        verify_runtime_tree(&fixture.root, &fixture.runtime.config).unwrap();
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            blocked.recv().unwrap();
        });
        ready.await.unwrap();
        let cancel = CancellationToken::new();
        let scope = ExecutionScope::unleased(cancel.clone());
        let result = {
            let operation = fixture.runtime.ensure_running(&scope);
            tokio::pin!(operation);
            assert!(futures_util::poll!(&mut operation).is_pending());
            cancel.cancel();
            tokio::time::timeout(Duration::from_secs(1), &mut operation).await
        };
        release.send(()).unwrap();
        blocker.await.unwrap();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert!(
            result
                .expect("cold verification must be cancellable")
                .is_err()
        );
        assert!(fixture.runtime.child.is_none());
        assert!(!fixture.root.join("runtimes/ComfyUI/started").exists());
        assert!(fixture.state.submitted.lock().unwrap().is_none());
    });
}

#[test]
fn runtime_tree_rejects_unpinned_code_and_symlinked_imports() {
    let root = std::env::temp_dir().join(format!(
        "forest-comfy-pins-{}",
        crate::cluster::protocol::identifier()
    ));
    std::fs::create_dir_all(root.join("runtimes/ComfyUI")).unwrap();
    let path = root.join("runtimes/ComfyUI/main.py");
    std::fs::write(&path, b"approved").unwrap();
    let mut permissions = std::fs::metadata(&path).unwrap().permissions();
    permissions.set_readonly(true);
    std::fs::set_permissions(&path, permissions).unwrap();
    let config = ComfyUiConfig {
        runtime_version: "fixture".into(),
        python_sha256: "0".repeat(64),
        main_sha256: "0".repeat(64),
        extra_paths_sha256: "0".repeat(64),
        workflows: Vec::new(),
        runtime_files: vec![super::super::config::RuntimeFile {
            path: PathBuf::from("runtimes/ComfyUI/main.py"),
            sha256: crate::cluster::signing::sha256(b"approved"),
        }],
    };
    verify_runtime_tree(&root, &config).unwrap();
    std::fs::write(root.join("runtimes/ComfyUI/unapproved.py"), b"unapproved").unwrap();
    assert!(verify_runtime_tree(&root, &config).is_err());
    std::fs::remove_file(root.join("runtimes/ComfyUI/unapproved.py")).unwrap();
    std::os::unix::fs::symlink("/tmp", root.join("runtimes/ComfyUI/linked")).unwrap();
    assert!(verify_runtime_tree(&root, &config).is_err());
}

#[tokio::test]
async fn approved_inventory_binds_entire_runtime_template_and_signed_checkpoint_directory() {
    use crate::cluster::signing::{self, Manifest, ModelFile, SignedManifest};
    use base64::Engine;
    use ring::signature::KeyPair;
    let mut fixture = Fixture::start(
        "png",
        "image.png",
        b"\x89PNG\r\n\x1a\nimage".to_vec(),
        false,
        false,
        false,
    )
    .await;
    let root = &fixture.root;
    std::fs::create_dir_all(root.join("runtimes/ComfyUI/python_embeded")).unwrap();
    let paths =
        json!({"forest":{"base_path":root.to_str().unwrap(),"checkpoints":"models/test/1"}});
    let extra = serde_json::to_vec(&paths).unwrap();
    for (path, bytes) in [
        (
            "runtimes/ComfyUI/python_embeded/python.exe",
            b"approved python".as_slice(),
        ),
        ("runtimes/ComfyUI/main.py", b"approved main".as_slice()),
        ("runtimes/ComfyUI/extra_model_paths.yaml", extra.as_slice()),
    ] {
        std::fs::write(root.join(path), bytes).unwrap();
    }
    let key = ring::signature::Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
    let manifest = Manifest {
        model_id: "test".into(),
        version: "1".into(),
        workload: "image".into(),
        runtime: "comfyui".into(),
        runtime_version: "fixture".into(),
        min_vram_mb: 100,
        min_disk_bytes: 15,
        execution_vram_mb: Some(json!(100)),
        endpoint_profile: None,
        files: vec![ModelFile {
            path: "approved.safetensors".into(),
            bytes: 15,
            sha256: signing::sha256(b"fixture-weights"),
            source_id: "fixture-source".into(),
        }],
    };
    let signed = SignedManifest {
        signature_b64: base64::engine::general_purpose::STANDARD
            .encode(key.sign(&signing::canonical(&manifest).unwrap()).as_ref()),
        manifest,
    };
    signed.verify(key.public_key().as_ref()).unwrap();
    std::fs::write(
        root.join("models/test/1/forest.manifest.json"),
        serde_json::to_vec(&signed).unwrap(),
    )
    .unwrap();
    let mut workflow = fixture.workflow.clone();
    workflow.manifest_sha256 = signed.manifest.digest().unwrap();
    let mut runtime_files = Vec::new();
    for relative in [
        "runtimes/ComfyUI/python_embeded/python.exe",
        "runtimes/ComfyUI/main.py",
        "runtimes/ComfyUI/extra_model_paths.yaml",
        "runtimes/ComfyUI/workflows/approved.json",
    ] {
        let path = root.join(relative);
        let bytes = std::fs::read(&path).unwrap();
        let mut permissions = std::fs::metadata(&path).unwrap().permissions();
        permissions.set_readonly(true);
        std::fs::set_permissions(&path, permissions).unwrap();
        runtime_files.push(crate::worker::config::RuntimeFile {
            path: relative.into(),
            sha256: signing::sha256(&bytes),
        });
    }
    let mut worker =
        WorkerConfig::new("PC01", "wss://master.example/ws/v1/workers", root.clone()).unwrap();
    worker.comfyui = Some(ComfyUiConfig {
        runtime_version: "fixture".into(),
        python_sha256: signing::sha256(b"approved python"),
        main_sha256: signing::sha256(b"approved main"),
        extra_paths_sha256: signing::sha256(&extra),
        workflows: vec![workflow],
        runtime_files,
    });
    assert_eq!(
        verified_workflows(&worker, &[(signed.clone(), true)])
            .unwrap()
            .len(),
        1
    );
    let mut wrong = worker.clone();
    wrong.comfyui.as_mut().unwrap().workflows[0].manifest_sha256 = "0".repeat(64);
    assert!(verified_workflows(&wrong, &[(signed.clone(), true)]).is_err());
    wrong = worker.clone();
    wrong.comfyui.as_mut().unwrap().workflows[0].template_sha256 = "0".repeat(64);
    assert!(verified_workflows(&wrong, &[(signed.clone(), true)]).is_err());
    std::fs::write(
        root.join("models/test/1/unsafe.ckpt"),
        b"untrusted serialized checkpoint",
    )
    .unwrap();
    assert!(verified_workflows(&worker, &[(signed, true)]).is_err());
    fixture.runtime.stop().await;
}
