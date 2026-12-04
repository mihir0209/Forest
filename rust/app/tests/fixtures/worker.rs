use super::worker_fixture_api::{
    cluster::protocol,
    worker::config::{ApprovedModel, LlamaConfig, WorkerConfig},
};
use std::path::{Path, PathBuf};

pub struct Fixture {
    pub root: PathBuf,
    pub config: WorkerConfig,
    old_path: Option<std::ffi::OsString>,
}

impl Fixture {
    pub async fn new(mode: &str) -> Self {
        let root = std::env::temp_dir().join(format!("forest-runtime-{}", protocol::identifier()));
        let mut config =
            WorkerConfig::new("PC01", "wss://master.example/ws/v1/workers", root.clone()).unwrap();
        config.create_layout().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        config.runtime_templates.llama_port = listener.local_addr().unwrap().port();
        drop(listener);
        let runtime = root.join("runtimes/llama.cpp/llama-fixture");
        let model = root.join("models/tree.gguf");
        std::fs::write(&model, b"GGUF approved fixture, not a real inference model").unwrap();
        let script = include_str!("worker_runtime.py").replace("FIXTURE_MODE", mode);
        std::fs::write(&runtime, script).unwrap();
        set_mode(&runtime, 0o555);
        set_mode(&model, 0o444);
        config.llama = Some(LlamaConfig {
            executable: PathBuf::from("runtimes/llama.cpp/llama-fixture"),
            sha256: hash(&runtime),
            runtime_version: "fixture-1".into(),
            models: vec![ApprovedModel {
                model_id: "tree".into(),
                version: "v1".into(),
                file: PathBuf::from("models/tree.gguf"),
                sha256: hash(&model),
                manifest_sha256: "a".repeat(64),
                workload: "text".into(),
            }],
        });
        let bin = root.join("fixture-bin");
        std::fs::create_dir_all(&bin).unwrap();
        let gpu = bin.join("nvidia-smi");
        let gpu_script = format!(
            "#!/usr/bin/python3\nimport sys, pathlib, fcntl\nassert sys.argv[1:] == ['--query-gpu=name,driver_version,memory.total,memory.used,memory.free,utilization.gpu,temperature.gpu','--format=csv,noheader,nounits']\np=pathlib.Path({:?})\nwith p.open('a+') as f:\n fcntl.flock(f.fileno(), fcntl.LOCK_EX)\n f.seek(0)\n old=f.read()\n n=int(old)+1 if old else 1\n f.seek(0)\n f.truncate()\n f.write(str(n))\n f.flush()\nused=100*n\nprint(f'Fixture GPU, fixture-driver, 32768, {{used}}, {{32768-used}}, 1, 32')\n",
            root.join("gpu-count").to_string_lossy()
        );
        std::fs::write(&gpu, gpu_script).unwrap();
        set_mode(&gpu, 0o555);
        let old_path = std::env::var_os("PATH");
        let mut paths = vec![bin];
        paths.extend(std::env::split_paths(&old_path.clone().unwrap_or_default()));
        unsafe {
            std::env::set_var("PATH", std::env::join_paths(paths).unwrap());
        }
        Self {
            root,
            config,
            old_path,
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        unsafe {
            match &self.old_path {
                Some(path) => std::env::set_var("PATH", path),
                None => std::env::remove_var("PATH"),
            }
        }
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

pub fn hash(path: &Path) -> String {
    ring::digest::digest(&ring::digest::SHA256, &std::fs::read(path).unwrap())
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

pub async fn wait_file(path: &Path) -> String {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Ok(text) = std::fs::read_to_string(path) {
                if !text.is_empty() {
                    return text;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

pub async fn assert_process_stopped(pid: i32) {
    tokio::time::timeout(std::time::Duration::from_secs(3), async move {
        loop {
            let gone = unsafe { libc::kill(pid, 0) } != 0;
            let zombie = std::fs::read_to_string(format!("/proc/{pid}/stat"))
                .is_ok_and(|stat| stat.split_whitespace().nth(2) == Some("Z"));
            if gone || zombie {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
