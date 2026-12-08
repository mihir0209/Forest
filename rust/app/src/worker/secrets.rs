use anyhow::{Context, bail};
use std::io::Write;
use std::path::Path;
use zeroize::Zeroizing;

pub struct SecretToken(Zeroizing<Vec<u8>>);

impl std::ops::Deref for SecretToken {
    type Target = Vec<u8>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::fmt::Debug for SecretToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SecretToken([REDACTED])")
    }
}

pub fn restrict_access(path: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = if path.is_dir() { 0o700 } else { 0o600 };
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))?;
    }
    #[cfg(windows)]
    {
        let output = std::process::Command::new("whoami")
            .args(["/user", "/fo", "csv", "/nh"])
            .output()?;
        anyhow::ensure!(
            output.status.success(),
            "Cannot identify worker account SID"
        );
        let csv = String::from_utf8(output.stdout)?;
        let sid = csv
            .trim()
            .rsplit(',')
            .next()
            .context("No account SID")?
            .trim_matches('"');
        anyhow::ensure!(
            sid.starts_with("S-1-")
                && sid
                    .chars()
                    .all(|value| value.is_ascii_digit() || value == '-' || value == 'S'),
            "Invalid account SID"
        );
        let target = path
            .to_str()
            .context("Worker ACL path must be Unicode")?
            .replace('\'', "''");
        let (kind, target_kind, inheritance) = if path.is_dir() {
            (
                "DirectorySecurity",
                "Directory",
                "ContainerInherit,ObjectInherit",
            )
        } else {
            ("FileSecurity", "File", "None")
        };
        // Persist only the modified DACL. PowerShell Set-Acl also requests
        // audit-security access, which a standard worker account does not hold.
        let script = format!(
            "$ErrorActionPreference='Stop'; $acl=[Security.AccessControl.{kind}]::new(); $acl.SetAccessRuleProtection($true,$false); $sid=[Security.Principal.SecurityIdentifier]::new('{sid}'); $rule=[Security.AccessControl.FileSystemAccessRule]::new($sid,'FullControl','{inheritance}','None','Allow'); $acl.AddAccessRule($rule); [IO.{target_kind}]::SetAccessControl('{target}',$acl)"
        );
        let status = std::process::Command::new("powershell.exe")
            .args(["-NoProfile", "-NonInteractive", "-Command", &script])
            .status()?;
        anyhow::ensure!(status.success(), "Cannot restrict worker ACLs");
    }
    Ok(())
}

pub fn store_token(path: &Path, token: &[u8]) -> anyhow::Result<()> {
    if token.is_empty() || token.len() > 8192 || token.iter().any(|value| value.is_ascii_control())
    {
        bail!("Enrollment token must be nonempty, bounded, and contain no controls");
    }
    super::config::reject_links(path)?;
    let parent = path.parent().context("Token path needs a parent")?;
    restrict_access(parent)?;
    #[cfg(windows)]
    let protected = dpapi_protect(token)?;
    #[cfg(not(windows))]
    let protected = Zeroizing::new(token.to_vec());
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = options
        .open(path)
        .context("Cannot create token; existing credentials are never overwritten")?;
    restrict_access(path)?;
    file.write_all(&protected)?;
    file.sync_all()?;
    let roundtrip = load_token(path)?;
    anyhow::ensure!(token == &*roundtrip, "Credential roundtrip failed");
    Ok(())
}

pub fn load_token(path: &Path) -> anyhow::Result<SecretToken> {
    super::config::reject_links(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(path)?;
        anyhow::ensure!(
            metadata.mode() & 0o077 == 0 && metadata.uid() == unsafe { libc::geteuid() },
            "Token must be private to the worker user"
        );
    }
    anyhow::ensure!(
        std::fs::metadata(path)?.len() <= 16384,
        "Protected credential is too large"
    );
    let protected = Zeroizing::new(std::fs::read(path)?);
    #[cfg(windows)]
    return dpapi_unprotect(&protected).map(SecretToken);
    #[cfg(not(windows))]
    Ok(SecretToken(protected))
}

pub fn replace_token(path: &Path, token: &[u8]) -> anyhow::Result<()> {
    super::config::reject_links(path)?;
    let parent = path.parent().context("Token path needs a parent")?;
    let temporary = parent.join(format!(
        ".credential-{}",
        crate::cluster::protocol::identifier()
    ));
    store_token(&temporary, token)?;
    #[cfg(unix)]
    let replaced = std::fs::rename(&temporary, path);
    #[cfg(windows)]
    let replaced = {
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
    if let Err(error) = replaced {
        let _ = std::fs::remove_file(temporary);
        return Err(error.into());
    }
    #[cfg(unix)]
    std::fs::File::open(parent)?.sync_all()?;
    anyhow::ensure!(
        load_token(path)?.as_slice() == token,
        "Credential replacement verification failed"
    );
    Ok(())
}

#[cfg(windows)]
#[repr(C)]
struct DataBlob {
    length: u32,
    bytes: *mut u8,
}

#[cfg(windows)]
#[link(name = "crypt32")]
unsafe extern "system" {
    fn CryptProtectData(
        input: *const DataBlob,
        description: *const u16,
        entropy: *const DataBlob,
        reserved: *mut std::ffi::c_void,
        prompt: *mut std::ffi::c_void,
        flags: u32,
        output: *mut DataBlob,
    ) -> i32;
    fn CryptUnprotectData(
        input: *const DataBlob,
        description: *mut *mut u16,
        entropy: *const DataBlob,
        reserved: *mut std::ffi::c_void,
        prompt: *mut std::ffi::c_void,
        flags: u32,
        output: *mut DataBlob,
    ) -> i32;
}

#[cfg(windows)]
#[link(name = "kernel32")]
unsafe extern "system" {
    fn LocalFree(memory: *mut std::ffi::c_void) -> *mut std::ffi::c_void;
}

#[cfg(windows)]
pub fn dpapi_protect(plaintext: &[u8]) -> anyhow::Result<Zeroizing<Vec<u8>>> {
    dpapi(plaintext, true)
}

#[cfg(windows)]
pub fn dpapi_unprotect(ciphertext: &[u8]) -> anyhow::Result<Zeroizing<Vec<u8>>> {
    dpapi(ciphertext, false)
}

#[cfg(windows)]
fn dpapi(input: &[u8], protect: bool) -> anyhow::Result<Zeroizing<Vec<u8>>> {
    use zeroize::Zeroize;
    let mut input = Zeroizing::new(input.to_vec());
    let source = DataBlob {
        length: u32::try_from(input.len())?,
        bytes: input.as_mut_ptr(),
    };
    let mut output = DataBlob {
        length: 0,
        bytes: std::ptr::null_mut(),
    };
    let success = unsafe {
        if protect {
            CryptProtectData(
                &source,
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                1,
                &mut output,
            )
        } else {
            CryptUnprotectData(
                &source,
                std::ptr::null_mut(),
                std::ptr::null(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                1,
                &mut output,
            )
        }
    };
    anyhow::ensure!(
        success != 0,
        "DPAPI CurrentUser operation failed: {}",
        std::io::Error::last_os_error()
    );
    let result = unsafe {
        let buffer = std::slice::from_raw_parts_mut(output.bytes, output.length as usize);
        let result = Zeroizing::new(buffer.to_vec());
        buffer.zeroize();
        LocalFree(output.bytes.cast());
        result
    };
    Ok(result)
}
