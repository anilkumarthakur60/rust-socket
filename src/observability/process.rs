//! Cross-platform process resource sampling via the `sysinfo` crate.
//!
//! sysinfo's CPU readings are deltas between two refreshes, so we keep a
//! long-lived `System` and refresh on each sample. A `Mutex` guards it; the
//! sample call is rare (dashboard polls every few seconds) so contention is
//! a non-issue.

use serde::Serialize;
use std::sync::Mutex;
use sysinfo::{Pid, ProcessRefreshKind, RefreshKind, System};

#[derive(Debug, Clone, Serialize, Default)]
pub struct ProcessSnapshot {
    /// Percent of one logical CPU (so a 4-thread saturation shows ~400 on
    /// a 4-core box). `None` if the platform doesn't expose it.
    pub cpu_percent: Option<f32>,
    /// Resident set size in MB.
    pub rss_mb: Option<u64>,
    /// Open file descriptors (sysinfo reports this on Linux/macOS; Windows
    /// returns `None`).
    pub fd_count: Option<usize>,
    /// Process ID — useful when you want to `lsof -p` from the dashboard.
    pub pid: u32,
}

pub struct ProcessSampler {
    pid: Pid,
    pid_u32: u32,
    system: Mutex<System>,
}

impl ProcessSampler {
    pub fn new() -> Self {
        let pid_u32 = std::process::id();
        let pid = Pid::from(pid_u32 as usize);
        let system = System::new_with_specifics(
            RefreshKind::new().with_processes(ProcessRefreshKind::new().with_cpu().with_memory()),
        );
        Self {
            pid,
            pid_u32,
            system: Mutex::new(system),
        }
    }

    pub fn sample(&self) -> ProcessSnapshot {
        let mut snap = ProcessSnapshot {
            pid: self.pid_u32,
            ..Default::default()
        };
        let Ok(mut sys) = self.system.lock() else {
            return snap;
        };
        // CPU and memory only: "everything" would also re-read the process's
        // environment (which holds the secrets), command line, disk I/O, …
        sys.refresh_process_specifics(self.pid, ProcessRefreshKind::new().with_cpu().with_memory());
        if let Some(p) = sys.process(self.pid) {
            snap.cpu_percent = Some(p.cpu_usage());
            // sysinfo returns memory in bytes since 0.30.
            snap.rss_mb = Some(p.memory() / 1024 / 1024);
        }
        snap.fd_count = read_fd_count();
        snap
    }
}

impl Default for ProcessSampler {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(target_os = "linux")]
fn read_fd_count() -> Option<usize> {
    std::fs::read_dir("/proc/self/fd").ok().map(|d| d.count())
}

#[cfg(target_os = "macos")]
fn read_fd_count() -> Option<usize> {
    // /dev/fd is the canonical place on macOS. Reading it is cheap; we
    // don't go through libproc to keep the dependency surface small.
    std::fs::read_dir("/dev/fd").ok().map(|d| d.count())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn read_fd_count() -> Option<usize> {
    None
}
