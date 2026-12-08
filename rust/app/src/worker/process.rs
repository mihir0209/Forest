use anyhow::Context;
use fs2::FileExt;
use std::path::Path;

pub struct InstanceLock(std::fs::File);

impl InstanceLock {
    pub fn is_held(root: &Path) -> anyhow::Result<bool> {
        match Self::acquire(root) {
            Ok(_lock) => Ok(false),
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .map(|error| {
                        error.kind() == std::io::ErrorKind::WouldBlock
                            || error.raw_os_error() == fs2::lock_contended_error().raw_os_error()
                    })
                    .unwrap_or(false) =>
            {
                Ok(true)
            }
            Err(error) => Err(error),
        }
    }

    pub fn acquire(root: &Path) -> anyhow::Result<Self> {
        let path = root.join("worker.lock");
        super::config::reject_links(&path)?;
        let mut options = std::fs::OpenOptions::new();
        options.create(true).read(true).write(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let file = options.open(&path)?;
        file.try_lock_exclusive()
            .context("Another worker instance holds this root")?;
        super::secrets::restrict_access(&path)?;
        Ok(Self(file))
    }
}

impl Drop for InstanceLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.0);
    }
}

pub struct SupervisedChild {
    child: tokio::process::Child,
    #[cfg(unix)]
    group_id: Option<i32>,
    #[cfg(windows)]
    job: WindowsJob,
}

impl SupervisedChild {
    pub fn spawn(command: &mut tokio::process::Command) -> anyhow::Result<Self> {
        command.kill_on_drop(true);
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.as_std_mut().process_group(0);
        }
        #[cfg(windows)]
        let job = WindowsJob::new()?;
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            command.as_std_mut().creation_flags(0x00000004);
        }
        let child = command.spawn().context("Cannot spawn supervised runtime")?;
        #[cfg(unix)]
        let group_id = Some(child.id().context("Runtime exited before grouping")? as i32);
        #[cfg(windows)]
        if let Err(error) = job.assign_and_resume(&child) {
            let mut child = child;
            let _ = child.start_kill();
            return Err(error);
        }
        Ok(Self {
            child,
            #[cfg(unix)]
            group_id,
            #[cfg(windows)]
            job,
        })
    }

    pub fn child_mut(&mut self) -> &mut tokio::process::Child {
        &mut self.child
    }

    pub async fn terminate(&mut self) -> anyhow::Result<()> {
        self.kill_tree();
        self.child.wait().await?;
        Ok(())
    }

    fn kill_tree(&mut self) {
        #[cfg(unix)]
        if let Some(group_id) = self.group_id.take() {
            unsafe {
                libc::kill(-group_id, libc::SIGKILL);
            }
        }
        #[cfg(windows)]
        self.job.terminate();
    }
}

impl Drop for SupervisedChild {
    fn drop(&mut self) {
        self.kill_tree();
    }
}

#[cfg(windows)]
struct WindowsJob(windows_sys::Win32::Foundation::HANDLE);

#[cfg(windows)]
unsafe impl Send for WindowsJob {}

#[cfg(windows)]
impl WindowsJob {
    fn new() -> anyhow::Result<Self> {
        use windows_sys::Win32::System::JobObjects::*;
        let handle = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        anyhow::ensure!(
            !handle.is_null(),
            "CreateJobObject failed: {}",
            std::io::Error::last_os_error()
        );
        let job = Self(handle);
        let mut information: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
        information.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let success = unsafe {
            SetInformationJobObject(
                handle,
                JobObjectExtendedLimitInformation,
                (&information as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                std::mem::size_of_val(&information) as u32,
            )
        };
        anyhow::ensure!(
            success != 0,
            "Cannot set KILL_ON_JOB_CLOSE: {}",
            std::io::Error::last_os_error()
        );
        Ok(job)
    }

    fn assign_and_resume(&self, child: &tokio::process::Child) -> anyhow::Result<()> {
        let handle = child
            .raw_handle()
            .context("Runtime process handle unavailable")?;
        let success = unsafe {
            windows_sys::Win32::System::JobObjects::AssignProcessToJobObject(self.0, handle.cast())
        };
        anyhow::ensure!(
            success != 0,
            "Cannot assign runtime to Job Object: {}",
            std::io::Error::last_os_error()
        );
        #[link(name = "ntdll")]
        unsafe extern "system" {
            fn NtResumeProcess(handle: windows_sys::Win32::Foundation::HANDLE) -> i32;
        }
        let status = unsafe { NtResumeProcess(handle.cast()) };
        anyhow::ensure!(
            status >= 0,
            "Cannot resume supervised runtime: NTSTATUS {status}"
        );
        Ok(())
    }

    fn terminate(&self) {
        unsafe {
            windows_sys::Win32::System::JobObjects::TerminateJobObject(self.0, 1);
        }
    }
}

#[cfg(windows)]
impl Drop for WindowsJob {
    fn drop(&mut self) {
        unsafe {
            windows_sys::Win32::Foundation::CloseHandle(self.0);
        }
    }
}
