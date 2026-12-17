#[cfg(target_os = "linux")]
use std::fs;
#[cfg(target_os = "macos")]
use tracing::warn;

#[cfg(target_os = "macos")]
const SZOMB: u32 = 5;

#[cfg(target_os = "linux")]
pub fn proc_running(pid: u32) -> bool {
    let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
        return false;
    };
    // `pid (comm) S …` — comm may contain anything, so find the last ')'.
    let state = stat
        .rfind(')')
        .and_then(|paren_at| stat[paren_at + 1..].trim_start().chars().next());
    !matches!(state, Some('Z') | None)
}

#[cfg(target_os = "macos")]
pub fn proc_running(pid: u32) -> bool {
    use libproc::{bsd_info::BSDInfo, proc_pid::pidinfo};
    if pid == 0 {
        return false;
    }
    match pidinfo::<BSDInfo>(pid as i32, 0) {
        Ok(info) => info.pbi_status != SZOMB,
        Err(error) => {
            if !error.contains("No such process") {
                warn!(pid, error = %format_args!("{error:#}"), "process liveness query failed");
            }
            false
        }
    }
}
