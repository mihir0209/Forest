use super::OffloadEvidence;
use std::{
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

const MAX_LOG_BYTES: u64 = 1_048_576;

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
    log.file.flush().await?;
    Ok(())
}

fn validate_regular_file(metadata: &std::fs::Metadata) -> anyhow::Result<()> {
    anyhow::ensure!(
        metadata.is_file(),
        "Runtime log target must be a regular file"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        anyhow::ensure!(
            metadata.nlink() == 1,
            "Runtime log target cannot be hardlinked"
        );
    }
    Ok(())
}

fn validate_target(path: &Path) -> anyhow::Result<bool> {
    super::super::config::reject_links(path)?;
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => {
            validate_regular_file(&metadata)?;
            Ok(true)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn open_bounded_file(path: &Path, create: bool) -> anyhow::Result<(std::fs::File, u64)> {
    validate_target(path)?;
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create(create);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = options.open(path)?;
    let metadata = file.metadata()?;
    validate_regular_file(&metadata)?;
    super::super::secrets::restrict_access(path)?;
    let length = metadata.len();
    if length > MAX_LOG_BYTES {
        let tail_start = length - MAX_LOG_BYTES;
        let mut offset = 0;
        let mut buffer = [0u8; 65_536];
        while offset < MAX_LOG_BYTES {
            let count = (MAX_LOG_BYTES - offset).min(buffer.len() as u64) as usize;
            file.seek(SeekFrom::Start(tail_start + offset))?;
            file.read_exact(&mut buffer[..count])?;
            file.seek(SeekFrom::Start(offset))?;
            file.write_all(&buffer[..count])?;
            offset += count as u64;
        }
        file.set_len(MAX_LOG_BYTES)?;
    }
    drop(file);
    validate_target(path)?;
    options.read(false).append(true).create(false);
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    validate_regular_file(&metadata)?;
    anyhow::ensure!(
        metadata.len() <= MAX_LOG_BYTES,
        "Runtime log exceeds size limit"
    );
    Ok((file, metadata.len()))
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
            validate_target(&target)?;
            let previous = target.with_extension("log.1");
            if validate_target(&previous)? {
                open_bounded_file(&previous, false)?;
            }
            open_bounded_file(&target, true)
        })
        .await??;
        Ok(Self {
            path,
            file: tokio::fs::File::from_std(file),
            length,
        })
    }

    async fn append(&mut self, bytes: &[u8]) -> anyhow::Result<()> {
        anyhow::ensure!(
            bytes.len() <= MAX_LOG_BYTES as usize,
            "Runtime log record exceeds size limit"
        );
        if self.length + bytes.len() as u64 > MAX_LOG_BYTES {
            let previous = self.path.with_extension("log.1");
            validate_target(&self.path)?;
            let previous_exists = validate_target(&previous)?;
            self.file.flush().await?;
            if previous_exists {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::{path::Path, time::Duration};

    const PRODUCTION_LIMIT: usize = 1_048_576;

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!(
                "forest-runtime-logs-{}",
                crate::cluster::protocol::identifier()
            ));
            std::fs::create_dir(&root).unwrap();
            Self(root)
        }

        fn log(&self) -> PathBuf {
            self.0.join("runtime.log")
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    async fn append_and_flush(log: &mut RotatingLog, bytes: &[u8]) {
        log.append(bytes).await.unwrap();
        log.file.flush().await.unwrap();
    }

    fn assert_bounded(path: &Path) {
        assert!(std::fs::metadata(path).unwrap().len() <= PRODUCTION_LIMIT as u64);
    }

    fn assert_file_contents(path: &Path, expected: &[u8]) {
        assert!(
            std::fs::read(path).unwrap() == expected,
            "unexpected runtime log contents: {}",
            path.display()
        );
    }

    fn oversized_contents() -> Vec<u8> {
        (0..PRODUCTION_LIMIT + 131_089)
            .map(|offset| (offset % 251) as u8)
            .collect()
    }

    #[tokio::test]
    async fn append_and_reopen_preserve_existing_active_and_archive_bytes() {
        let directory = TestDirectory::new();
        let path = directory.log();
        let archive = path.with_extension("log.1");
        std::fs::write(&path, b"existing\n").unwrap();
        std::fs::write(&archive, b"previous\n").unwrap();
        let mut log = RotatingLog::open(path.clone()).await.unwrap();
        append_and_flush(&mut log, b"first\n").await;
        drop(log);
        let mut reopened = RotatingLog::open(path.clone()).await.unwrap();
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"other handle\n")
            .unwrap();
        append_and_flush(&mut reopened, b"second\n").await;
        assert_eq!(
            std::fs::read(&path).unwrap(),
            b"existing\nfirst\nother handle\nsecond\n"
        );
        assert_eq!(std::fs::read(&archive).unwrap(), b"previous\n");
        assert_bounded(&path);
        assert_bounded(&archive);
    }

    #[tokio::test]
    async fn exact_production_boundary_rotates_only_when_crossed_and_replaces_one_archive() {
        let directory = TestDirectory::new();
        let path = directory.log();
        let archive = path.with_extension("log.1");
        let mut contents = vec![b'a'; PRODUCTION_LIMIT - 4];
        std::fs::write(&path, &contents).unwrap();
        std::fs::write(&archive, b"older archive").unwrap();
        let mut log = RotatingLog::open(path.clone()).await.unwrap();
        append_and_flush(&mut log, b"tail").await;
        contents.extend_from_slice(b"tail");
        assert_file_contents(&path, &contents);
        assert_eq!(std::fs::read(&archive).unwrap(), b"older archive");
        append_and_flush(&mut log, b"next\n").await;
        assert_eq!(std::fs::read(&path).unwrap(), b"next\n");
        assert_file_contents(&archive, &contents);
        assert_eq!(std::fs::read_dir(&directory.0).unwrap().count(), 2);
        assert_bounded(&path);
        assert_bounded(&archive);
    }

    #[tokio::test]
    async fn oversized_active_is_trimmed_to_its_recent_production_sized_tail_before_rotation() {
        let directory = TestDirectory::new();
        let path = directory.log();
        let archive = path.with_extension("log.1");
        let contents = oversized_contents();
        let tail = &contents[contents.len() - PRODUCTION_LIMIT..];
        std::fs::write(&path, &contents).unwrap();
        std::fs::write(&archive, b"previous\n").unwrap();
        let mut log = RotatingLog::open(path.clone()).await.unwrap();
        assert_file_contents(&path, tail);
        assert_eq!(std::fs::read(&archive).unwrap(), b"previous\n");
        assert_bounded(&path);
        append_and_flush(&mut log, b"new\n").await;
        assert_eq!(std::fs::read(&path).unwrap(), b"new\n");
        assert_file_contents(&archive, tail);
        assert_bounded(&archive);
    }

    #[tokio::test]
    async fn oversized_archive_is_trimmed_during_open_without_changing_bounded_active() {
        let directory = TestDirectory::new();
        let path = directory.log();
        let archive = path.with_extension("log.1");
        let contents = oversized_contents();
        std::fs::write(&path, b"active\n").unwrap();
        std::fs::write(&archive, &contents).unwrap();
        let _log = RotatingLog::open(path.clone()).await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"active\n");
        assert_file_contents(&archive, &contents[contents.len() - PRODUCTION_LIMIT..]);
        assert_bounded(&path);
        assert_bounded(&archive);
    }

    #[tokio::test]
    async fn append_larger_than_production_limit_is_rejected_without_modifying_logs() {
        let directory = TestDirectory::new();
        let path = directory.log();
        let archive = path.with_extension("log.1");
        std::fs::write(&path, b"active\n").unwrap();
        std::fs::write(&archive, b"previous\n").unwrap();
        let mut log = RotatingLog::open(path.clone()).await.unwrap();
        let result = log.append(&vec![b'x'; PRODUCTION_LIMIT + 1]).await;
        log.file.flush().await.unwrap();
        assert!(result.is_err(), "an oversized record must be rejected");
        assert_eq!(std::fs::read(&path).unwrap(), b"active\n");
        assert_eq!(std::fs::read(&archive).unwrap(), b"previous\n");
    }

    #[tokio::test]
    async fn one_record_at_the_production_limit_is_accepted_and_bounded() {
        let directory = TestDirectory::new();
        let path = directory.log();
        let contents = vec![b'x'; PRODUCTION_LIMIT];
        let mut log = RotatingLog::open(path.clone()).await.unwrap();
        append_and_flush(&mut log, &contents).await;
        assert_file_contents(&path, &contents);
        assert!(!path.with_extension("log.1").exists());
        assert_bounded(&path);
    }

    #[tokio::test]
    async fn non_regular_active_and_archive_targets_are_rejected() {
        for archive_target in [false, true] {
            let directory = TestDirectory::new();
            let path = directory.log();
            let target = if archive_target {
                std::fs::write(&path, b"active\n").unwrap();
                path.with_extension("log.1")
            } else {
                path.clone()
            };
            std::fs::create_dir(&target).unwrap();
            std::fs::write(target.join("preserved"), b"untouched").unwrap();
            assert!(RotatingLog::open(path.clone()).await.is_err());
            assert_eq!(
                std::fs::read(target.join("preserved")).unwrap(),
                b"untouched"
            );
            if archive_target {
                assert_eq!(std::fs::read(&path).unwrap(), b"active\n");
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn active_and_archive_symlinks_are_rejected_without_changing_external_target() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        for archive_target in [false, true] {
            let directory = TestDirectory::new();
            let path = directory.log();
            let external = directory.0.join("external");
            let contents = oversized_contents();
            std::fs::write(&external, &contents).unwrap();
            std::fs::set_permissions(&external, std::fs::Permissions::from_mode(0o640)).unwrap();
            let target = if archive_target {
                std::fs::write(&path, b"active\n").unwrap();
                path.with_extension("log.1")
            } else {
                path.clone()
            };
            symlink(&external, &target).unwrap();
            assert!(RotatingLog::open(path).await.is_err());
            assert_file_contents(&external, &contents);
            assert_eq!(
                std::fs::metadata(&external).unwrap().permissions().mode() & 0o777,
                0o640
            );
            assert!(
                std::fs::symlink_metadata(target)
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hardlinked_logs_are_rejected_without_trimming_external_inode() {
        for archive_target in [false, true] {
            let directory = TestDirectory::new();
            let path = directory.log();
            let external = directory.0.join("external");
            let contents = oversized_contents();
            std::fs::write(&external, &contents).unwrap();
            let target = if archive_target {
                std::fs::write(&path, b"active\n").unwrap();
                path.with_extension("log.1")
            } else {
                path.clone()
            };
            std::fs::hard_link(&external, target).unwrap();
            assert!(RotatingLog::open(path).await.is_err());
            assert_file_contents(&external, &contents);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn archive_symlink_introduced_before_rotation_is_rejected() {
        use std::os::unix::fs::symlink;
        let directory = TestDirectory::new();
        let path = directory.log();
        let external = directory.0.join("external");
        let contents = vec![b'a'; PRODUCTION_LIMIT];
        std::fs::write(&path, &contents).unwrap();
        std::fs::write(&external, b"untouched").unwrap();
        let mut log = RotatingLog::open(path.clone()).await.unwrap();
        symlink(&external, path.with_extension("log.1")).unwrap();
        assert!(log.append(b"next\n").await.is_err());
        assert_file_contents(&path, &contents);
        assert_eq!(std::fs::read(&external).unwrap(), b"untouched");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn active_and_archive_permissions_remain_private_after_recovery_and_rotation() {
        use std::os::unix::fs::PermissionsExt;
        let directory = TestDirectory::new();
        let path = directory.log();
        let archive = path.with_extension("log.1");
        for target in [&path, &archive] {
            std::fs::write(target, oversized_contents()).unwrap();
            std::fs::set_permissions(target, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        let mut log = RotatingLog::open(path.clone()).await.unwrap();
        for target in [&path, &archive] {
            assert_eq!(
                std::fs::metadata(target).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        append_and_flush(&mut log, b"new\n").await;
        for target in [&path, &archive] {
            assert_eq!(
                std::fs::metadata(target).unwrap().permissions().mode() & 0o777,
                0o600
            );
            assert_bounded(target);
        }
    }

    #[tokio::test]
    async fn capture_observes_offload_counts_while_redacting_secrets() {
        let directory = TestDirectory::new();
        let path = directory.log();
        let evidence = Arc::new(Mutex::new(OffloadEvidence::default()));
        let input = b"offloaded 7/9 layers to GPU fixture-runtime-secret\nAuthorization: fixture-runtime-secret\n";
        tokio::time::timeout(
            Duration::from_secs(20),
            capture(
                std::io::Cursor::new(input.to_vec()),
                path.clone(),
                evidence.clone(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let observed = evidence.lock().unwrap();
        assert_eq!((observed.offloaded_layers, observed.total_layers), (7, 9));
        assert!(!observed.fault);
        assert_eq!(
            std::fs::read(&path).unwrap(),
            b"offloaded 7/9 layers to GPU\n[runtime output redacted]\n"
        );
        assert_bounded(&path);
    }

    #[tokio::test]
    async fn capture_observes_faults_and_keeps_secrets_out_of_active_and_archive() {
        let directory = TestDirectory::new();
        let path = directory.log();
        let archive = path.with_extension("log.1");
        std::fs::write(&path, vec![b'a'; PRODUCTION_LIMIT - 1]).unwrap();
        let evidence = Arc::new(Mutex::new(OffloadEvidence::default()));
        let input = b"offloaded 7/9 layers to GPU fixture-runtime-secret\nCUDA error: fixture-runtime-secret\ndisk full fixture-runtime-secret";
        tokio::time::timeout(
            Duration::from_secs(20),
            capture(
                std::io::Cursor::new(input.to_vec()),
                path.clone(),
                evidence.clone(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let observed = evidence.lock().unwrap();
        assert_eq!((observed.offloaded_layers, observed.total_layers), (7, 9));
        assert!(observed.fault);
        let active = std::fs::read(&path).unwrap();
        assert_eq!(active, b"offloaded 7/9 layers to GPU\nruntime fault [details redacted]\n[runtime output redacted]\n");
        for target in [&path, &archive] {
            let bytes = std::fs::read(target).unwrap();
            assert!(
                !bytes
                    .windows(b"fixture-runtime-secret".len())
                    .any(|window| window == b"fixture-runtime-secret")
            );
            assert_bounded(target);
        }
    }
}
