//! Keeping a child process and the processes it starts together for cleanup.
//!
//! On Unix the child leads its own process group, and termination signals
//! that group. On Windows the child is assigned to a job object with
//! kill-on-close, so dropping the guard ends the tree without referring to a
//! PID that may have been reused.

#[cfg(windows)]
use windows_sys::Win32::Foundation::CloseHandle;
#[cfg(windows)]
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
    SetInformationJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
};

/// A guard over a child's process tree.
pub(crate) struct ChildTree {
    #[cfg(unix)]
    pid: Option<i32>,
    #[cfg(windows)]
    job: Option<isize>,
    #[cfg(unix)]
    armed: bool,
}

impl ChildTree {
    #[cfg(unix)]
    pub(crate) fn attach_pid(pid: Option<u32>) -> Self {
        Self {
            pid: pid.and_then(|pid| i32::try_from(pid).ok()),
            armed: true,
        }
    }

    #[cfg(not(any(unix, windows)))]
    pub(crate) fn attach_pid(_pid: Option<u32>) -> Self {
        Self {}
    }

    #[cfg(windows)]
    pub(crate) fn attach_handle(handle: Option<std::os::windows::io::RawHandle>) -> Self {
        let Some(handle) = handle else {
            return Self { job: None };
        };
        // SAFETY: plain Win32 calls on a job this function owns.
        unsafe {
            let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
            if job.is_null() {
                tracing::warn!("Could not create a job object for child cleanup");
                return Self { job: None };
            }
            let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            let set = SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                std::ptr::addr_of!(limits).cast(),
                std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            );
            if set == 0 {
                CloseHandle(job);
                tracing::warn!("Could not configure the child job object");
                return Self { job: None };
            }
            if AssignProcessToJobObject(job, handle as _) == 0 {
                CloseHandle(job);
                tracing::warn!("Could not tie the child process to its job object");
                return Self { job: None };
            }
            Self {
                job: Some(job as isize),
            }
        }
    }

    /// Leaves a normally completed Unix process group alone until drop.
    pub(crate) fn disarm(&mut self) {
        #[cfg(unix)]
        {
            self.armed = false;
        }
    }

    /// Stops the child tree now. On Windows closing the only job handle
    /// triggers kill-on-close for every process in the job.
    pub(crate) fn terminate(&mut self) {
        #[cfg(unix)]
        {
            if let Some(pid) = self.pid {
                // SAFETY: kill(2) with a negative pid signals that process
                // group; it touches no memory of ours.
                unsafe { libc::kill(-pid, libc::SIGKILL) };
            }
            self.armed = false;
        }
        #[cfg(windows)]
        if let Some(job) = self.job.take() {
            // SAFETY: the handle is owned by this guard.
            unsafe { CloseHandle(job as _) };
        }
    }
}

impl Drop for ChildTree {
    fn drop(&mut self) {
        #[cfg(unix)]
        if self.armed {
            if let Some(pid) = self.pid {
                // SAFETY: kill(2) with a negative pid signals that process
                // group; it touches no memory of ours.
                unsafe { libc::kill(-pid, libc::SIGKILL) };
            }
        }
        #[cfg(windows)]
        if let Some(job) = self.job.take() {
            // SAFETY: the handle is owned by this guard; closing the last job
            // handle terminates its processes through kill-on-close.
            unsafe { CloseHandle(job as _) };
        }
    }
}
