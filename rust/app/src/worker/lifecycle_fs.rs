use anyhow::{Context, Result, ensure};
use std::{
    io::{Read, Write},
    path::Path,
};

pub(super) fn read(path: &Path, maximum: u64) -> Result<Vec<u8>> {
    super::config::reject_links(path)?;
    let file = std::fs::File::open(path)?;
    ensure!(
        file.metadata()?.is_file() && file.metadata()?.len() <= maximum,
        "Lifecycle file exceeds bound"
    );
    let mut bytes = Vec::new();
    file.take(maximum + 1).read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= maximum,
        "Lifecycle file exceeds bound"
    );
    Ok(bytes)
}

pub(super) fn sync_parent(path: &Path) -> Result<()> {
    #[cfg(unix)]
    std::fs::File::open(path.parent().context("Missing lifecycle parent")?)?.sync_all()?;
    Ok(())
}

pub(super) fn atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    super::config::reject_links(path)?;
    let parent = path.parent().context("Missing lifecycle parent")?;
    let temporary = parent.join(format!(
        ".lifecycle-{}",
        crate::cluster::protocol::identifier()
    ));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    super::secrets::restrict_access(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    super::config::reject_links(path)?;
    #[cfg(unix)]
    let renamed = std::fs::rename(&temporary, path);
    #[cfg(windows)]
    let renamed = {
        use std::os::windows::ffi::OsStrExt;
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn MoveFileExW(existing: *const u16, new: *const u16, flags: u32) -> i32;
        }
        let source: Vec<u16> = temporary.as_os_str().encode_wide().chain(Some(0)).collect();
        let destination: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
        if unsafe { MoveFileExW(source.as_ptr(), destination.as_ptr(), 0x1 | 0x8) } != 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    };
    if let Err(error) = renamed {
        let _ = std::fs::remove_file(temporary);
        return Err(error.into());
    }
    sync_parent(path)
}

pub(super) fn usage(path: &Path) -> Result<u64> {
    super::config::reject_links(path)?;
    if !path.exists() {
        return Ok(0);
    }
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.is_file() {
        return Ok(metadata.len());
    }
    ensure!(metadata.is_dir(), "Unsupported lifecycle filesystem object");
    let mut total = 0u64;
    let mut count = 0usize;
    for item in std::fs::read_dir(path)? {
        count += 1;
        ensure!(count <= 2048, "Lifecycle directory exceeds bound");
        total = total
            .checked_add(usage(&item?.path())?)
            .context("Storage accounting overflow")?;
    }
    Ok(total)
}

pub(super) fn immutable_tree(path: &Path) -> Result<()> {
    super::config::reject_links(path)?;
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.is_dir() {
        for item in std::fs::read_dir(path)? {
            immutable_tree(&item?.path())?;
        }
    } else {
        ensure!(metadata.is_file(), "Unsupported artifact object");
        let mut permissions = metadata.permissions();
        permissions.set_readonly(true);
        std::fs::set_permissions(path, permissions)?;
    }
    Ok(())
}

pub(super) fn remove_tree(path: &Path) -> Result<()> {
    super::config::reject_links(path)?;
    if !path.exists() {
        return Ok(());
    }
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        super::config::reject_links(&entry.path())?;
        if entry.file_type()?.is_dir() {
            remove_tree(&entry.path())?;
        } else {
            ensure!(entry.file_type()?.is_file(), "Unsupported artifact object");
            #[cfg(windows)]
            {
                let mut permissions = entry.metadata()?.permissions();
                permissions.set_readonly(false);
                std::fs::set_permissions(entry.path(), permissions)?;
            }
            std::fs::remove_file(entry.path())?;
        }
    }
    std::fs::remove_dir(path)?;
    sync_parent(path)
}
