use anyhow::{Context, Result, ensure};
use serde::Serialize;
use std::{path::Path, process::Stdio, time::Duration};
use tokio::io::AsyncReadExt;

pub const GPU_QUERY: &str = "--query-gpu=name,driver_version,memory.total,memory.used,memory.free,utilization.gpu,temperature.gpu";

pub(super) fn hostname() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .ok()
        .filter(|name| !name.is_empty() && name.len() <= 256 && !name.chars().any(char::is_control))
        .unwrap_or_else(|| "unknown".into())
}

#[derive(Clone, Debug, Serialize)]
pub struct Gpu {
    pub name: String,
    pub driver_version: String,
    pub memory_total_mb: Option<u64>,
    pub memory_used_mb: Option<u64>,
    pub memory_free_mb: Option<u64>,
    pub utilization_percent: Option<u64>,
    pub temperature_c: Option<u64>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct Telemetry {
    pub gpus: Option<Vec<Gpu>>,
    pub disk_free_bytes: Option<u64>,
    pub ram_total_bytes: Option<u64>,
    pub ram_available_bytes: Option<u64>,
}

impl Telemetry {
    pub fn gpu_memory_available(&self) -> bool {
        self.vram_total_mb().is_some_and(|total| total > 0)
            && self.vram_used_mb().is_some()
            && self.vram_free_mb().is_some()
    }
    pub fn vram_total_mb(&self) -> Option<u64> {
        self.gpus
            .as_ref()?
            .iter()
            .try_fold(0u64, |sum, gpu| sum.checked_add(gpu.memory_total_mb?))
    }
    pub fn vram_free_mb(&self) -> Option<u64> {
        self.gpus
            .as_ref()?
            .iter()
            .try_fold(0u64, |sum, gpu| sum.checked_add(gpu.memory_free_mb?))
    }
    pub fn vram_used_mb(&self) -> Option<u64> {
        self.gpus
            .as_ref()?
            .iter()
            .try_fold(0u64, |sum, gpu| sum.checked_add(gpu.memory_used_mb?))
    }

    pub async fn sample(root: &Path) -> Self {
        let gpus = query_gpu(Path::new("nvidia-smi")).await.ok();
        let (ram_total_bytes, ram_available_bytes) = system_ram();
        Self {
            gpus,
            disk_free_bytes: disk_free_bytes(root).ok(),
            ram_total_bytes,
            ram_available_bytes,
        }
    }
}

pub async fn query_gpu(executable: &Path) -> Result<Vec<Gpu>> {
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut child = tokio::process::Command::new(executable)
            .args([GPU_QUERY, "--format=csv,noheader,nounits"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let mut bytes = Vec::new();
        child
            .stdout
            .take()
            .context("No GPU query output")?
            .take(65537)
            .read_to_end(&mut bytes)
            .await?;
        ensure!(bytes.len() <= 65536, "GPU query output too large");
        ensure!(child.wait().await?.success(), "GPU query failed");
        parse_gpu_csv(std::str::from_utf8(&bytes)?)
    })
    .await
    .context("GPU query timed out")?
}

pub fn parse_gpu_csv(text: &str) -> Result<Vec<Gpu>> {
    fn number(value: &str) -> Result<Option<u64>> {
        if matches!(value, "N/A" | "[N/A]" | "[Not Supported]" | "Not Supported") {
            return Ok(None);
        }
        Ok(Some(value.parse().context("Invalid GPU metric")?))
    }
    let mut gpus = Vec::new();
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        ensure!(gpus.len() < 64, "Too many GPUs");
        let mut fields = Vec::new();
        let mut field = String::new();
        let mut quoted = false;
        let mut characters = line.chars().peekable();
        while let Some(character) = characters.next() {
            match character {
                '"' if quoted && characters.peek() == Some(&'"') => {
                    field.push('"');
                    characters.next();
                }
                '"' => quoted = !quoted,
                ',' if !quoted => {
                    fields.push(field.trim().to_owned());
                    field.clear();
                }
                _ => field.push(character),
            }
        }
        fields.push(field.trim().to_owned());
        ensure!(
            !quoted && fields.len() == 7 && !fields[0].is_empty(),
            "Invalid GPU CSV"
        );
        let gpu = Gpu {
            name: fields[0].clone(),
            driver_version: fields[1].clone(),
            memory_total_mb: number(&fields[2])?,
            memory_used_mb: number(&fields[3])?,
            memory_free_mb: number(&fields[4])?,
            utilization_percent: number(&fields[5])?,
            temperature_c: number(&fields[6])?,
        };
        ensure!(
            gpu.memory_free_mb
                .zip(gpu.memory_total_mb)
                .is_none_or(|(free, total)| free <= total)
                && gpu.utilization_percent.is_none_or(|value| value <= 100),
            "Invalid GPU metric range"
        );
        gpus.push(gpu);
    }
    ensure!(!gpus.is_empty(), "No GPUs reported");
    Ok(gpus)
}

#[cfg(unix)]
pub fn disk_free_bytes(path: &Path) -> Result<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    let mut stats: libc::statvfs = unsafe { std::mem::zeroed() };
    ensure!(
        unsafe { libc::statvfs(path.as_ptr(), &mut stats) } == 0,
        "Cannot read free disk space"
    );
    (stats.f_bavail as u64)
        .checked_mul(stats.f_frsize as u64)
        .context("Disk size overflow")
}

#[cfg(windows)]
pub fn disk_free_bytes(path: &Path) -> Result<u64> {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetDiskFreeSpaceExW(
            path: *const u16,
            available: *mut u64,
            total: *mut u64,
            free: *mut u64,
        ) -> i32;
    }
    let path: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let mut available = 0;
    ensure!(
        unsafe {
            GetDiskFreeSpaceExW(
                path.as_ptr(),
                &mut available,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        } != 0,
        "Cannot read free disk space"
    );
    Ok(available)
}

#[cfg(target_os = "linux")]
pub fn system_ram() -> (Option<u64>, Option<u64>) {
    let Ok(text) = std::fs::read_to_string("/proc/meminfo") else {
        return (None, None);
    };
    let metric = |key: &str| {
        text.lines().find_map(|line| {
            line.strip_prefix(key)?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()?
                .checked_mul(1024)
        })
    };
    (metric("MemTotal:"), metric("MemAvailable:"))
}

#[cfg(windows)]
pub fn system_ram() -> (Option<u64>, Option<u64>) {
    #[repr(C)]
    struct MemoryStatus {
        length: u32,
        load: u32,
        total: u64,
        available: u64,
        page_total: u64,
        page_available: u64,
        virtual_total: u64,
        virtual_available: u64,
        extended: u64,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GlobalMemoryStatusEx(status: *mut MemoryStatus) -> i32;
    }
    let mut status: MemoryStatus = unsafe { std::mem::zeroed() };
    status.length = std::mem::size_of::<MemoryStatus>() as u32;
    if unsafe { GlobalMemoryStatusEx(&mut status) } == 0 {
        (None, None)
    } else {
        (Some(status.total), Some(status.available))
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
pub fn system_ram() -> (Option<u64>, Option<u64>) {
    (None, None)
}
