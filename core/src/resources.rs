use std::{cell::RefCell, rc::Rc};

use json::{Deserialize, Serialize};
use serde_with::skip_serializing_none;

use std::{
    fs,
    path::Path,
    process::Command,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::logging::strip_ansi;

#[skip_serializing_none]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchRecord {
    pub label: String,
    pub role: String,
    pub bin: String,
    pub bin_version: String,
    pub bin_fingerprint: String,
    pub identity: String,
    pub launched_at: String,
    pub rpc_port: Option<u16>,
    pub ws_port: Option<u16>,
    pub metrics_port: u16,
    pub replication_port: Option<u16>,
    pub upstream: Option<String>,
    pub storage_dir: String,
    pub accountsdb_dir: Option<String>,
    pub log: String,
    pub config: Option<String>,
    #[serde(default)]
    pub pid: u32,
    #[serde(default)]
    pub relaunches: u32,
    pub exit: Option<String>,
}

impl LaunchRecord {
    pub(crate) fn set_storage(&mut self, ledger: &Path, accountsdb: &Path) {
        self.storage_dir = ledger.display().to_string();
        self.accountsdb_dir = Some(accountsdb.display().to_string());
    }
}

#[derive(Default)]
pub(crate) struct Launches {
    records: RefCell<Vec<Rc<Launch>>>,
}

impl Launches {
    pub(crate) fn record(&self, mut launch: LaunchRecord) -> Rc<Launch> {
        launch.launched_at = utc_stamp();
        let record = Rc::new(Launch(RefCell::new(launch)));
        self.records.borrow_mut().push(record.clone());
        record
    }

    pub(crate) fn snapshot(&self) -> Vec<LaunchRecord> {
        self.records.borrow().iter().map(|record| record.0.borrow().clone()).collect()
    }
}

pub(crate) struct Launch(RefCell<LaunchRecord>);

impl Launch {
    pub(crate) fn relaunched(&self, pid: u32, ledger: &Path, accountsdb: &Path) {
        let mut launch = self.0.borrow_mut();
        launch.pid = pid;
        launch.relaunches += 1;
        launch.set_storage(ledger, accountsdb);
        launch.exit = None;
    }

    pub(crate) fn record_exit(&self, message: String) {
        self.0.borrow_mut().exit = Some(message);
    }
}

pub(crate) fn utc_stamp() -> String {
    let secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let (hours, minutes, seconds) = ((secs / 3600) % 24, (secs / 60) % 60, secs % 60);
    let days = (secs / 86_400) as i64 + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = if month_index < 10 { month_index + 3 } else { month_index - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    format!("{year:04}{month:02}{day:02}T{hours:02}{minutes:02}{seconds:02}Z")
}

pub(crate) fn binary_provenance(path: &Path) -> (String, String) {
    (binary_version(path), fingerprint(path))
}

// A validator prints its version and then its shutdown log lines; only the
// first line names the build, and terminal colour codes are noise.
fn binary_version(path: &Path) -> String {
    Command::new(path)
        .arg("--version")
        .output()
        .ok()
        .filter(|out| out.status.success())
        .and_then(|out| version_line(&String::from_utf8_lossy(&out.stdout)))
        .unwrap_or_else(|| "unknown".into())
}

fn version_line(output: &str) -> Option<String> {
    let line = output.lines().map(str::trim).find(|line| !line.is_empty())?;
    Some(strip_ansi(line).into_owned())
}

fn fingerprint(path: &Path) -> String {
    match fs::metadata(path) {
        Ok(meta) => {
            let mtime = meta
                .modified()
                .ok()
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .map(|duration| duration.as_secs())
                .unwrap_or(0);
            format!("{}-{}", meta.len(), mtime)
        }
        Err(_) => "unknown".into(),
    }
}
