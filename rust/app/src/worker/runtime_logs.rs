use super::OffloadEvidence;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

pub fn capture(
    reader: impl AsyncRead + Unpin + Send + 'static,
    path: PathBuf,
    evidence: Arc<Mutex<OffloadEvidence>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if read_log(reader, path, &evidence).await.is_err() {
            evidence
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .fault = true;
        }
    })
}

async fn read_log(
    mut reader: impl AsyncRead + Unpin,
    path: PathBuf,
    evidence: &Arc<Mutex<OffloadEvidence>>,
) -> anyhow::Result<()> {
    let mut pending = Vec::new();
    let mut buffer = [0u8; 2048];
    let mut log = RotatingLog::open(path).await?;
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            break;
        }
        for byte in &buffer[..count] {
            if *byte == b'\n' || pending.len() == 4096 {
                let line = String::from_utf8_lossy(&pending);
                let message = {
                    let mut evidence = evidence.lock().unwrap_or_else(|poison| poison.into_inner());
                    evidence.observe(&line);
                    if evidence.fault {
                        "runtime fault [details redacted]\n".to_owned()
                    } else if line.contains("offloaded ") {
                        format!(
                            "offloaded {}/{} layers to GPU\n",
                            evidence.offloaded_layers, evidence.total_layers
                        )
                    } else {
                        "[runtime output redacted]\n".into()
                    }
                };
                log.append(message.as_bytes()).await?;
                pending.clear();
            }
            if *byte != b'\n' {
                pending.push(*byte);
            }
        }
    }
    if !pending.is_empty() {
        evidence
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .observe(&String::from_utf8_lossy(&pending));
        log.append(b"[runtime output redacted]\n").await?;
    }
    Ok(())
}

struct RotatingLog {
    path: PathBuf,
    file: tokio::fs::File,
    length: u64,
}

impl RotatingLog {
    async fn open(path: PathBuf) -> anyhow::Result<Self> {
        let target = path.clone();
        let (file, length) = tokio::task::spawn_blocking(move || {
            super::super::config::reject_links(&target)?;
            let mut options = std::fs::OpenOptions::new();
            options.append(true).create(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
            }
            let file = options.open(&target)?;
            super::super::secrets::restrict_access(&target)?;
            let length = file.metadata()?.len();
            Ok::<_, anyhow::Error>((file, length))
        })
        .await??;
        Ok(Self {
            path,
            file: tokio::fs::File::from_std(file),
            length,
        })
    }

    async fn append(&mut self, bytes: &[u8]) -> anyhow::Result<()> {
        if self.length + bytes.len() as u64 > 1_048_576 {
            let previous = self.path.with_extension("log.1");
            super::super::config::reject_links(&previous)?;
            self.file.flush().await?;
            if tokio::fs::try_exists(&previous).await? {
                tokio::fs::remove_file(&previous).await?;
            }
            tokio::fs::rename(&self.path, previous).await?;
            *self = Self::open(self.path.clone()).await?;
        }
        self.file.write_all(bytes).await?;
        self.length += bytes.len() as u64;
        Ok(())
    }
}
