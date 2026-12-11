use std::{
    borrow::Cow,
    collections::{BTreeMap, VecDeque},
    io,
    path::Path,
};

use tracing::{debug, enabled, info, Level};

use crate::{
    logging::{read_log_tail, strip_ansi},
    netfault::Faults,
    resources::LaunchRecord,
};

const MAX_LINES: usize = 8;
const MAX_LINE_BYTES: usize = 2048;

pub(super) fn emit_faults(faults: &Faults, log: Option<&Path>) {
    let timeline = faults.timeline();
    for event in &timeline.entries {
        info!(%event, "fault timeline");
    }
    let Some(content) = log.and_then(|path| read_log_tail(path).ok()) else {
        return;
    };
    let mut recent = diagnostic_lines(&content).rev();
    let targeted = timeline
        .account
        .as_deref()
        .and_then(|account| recent.clone().find(|line| line.contains(account)));
    if let Some(line) = targeted.or_else(|| recent.next()) {
        let text = excerpt(line);
        info!(validator_line = %text, "recent validator diagnostic");
    }
}

/// Recent context for a failure; shared logs may include earlier scenarios.
pub(super) fn emit(shared: Option<&Path>, launches: &[LaunchRecord]) {
    let mut sources = BTreeMap::new();
    if let Some(path) = shared {
        let label = path.file_stem().unwrap_or_default().to_string_lossy();
        sources.insert(path, (label.trim_start_matches("er-").to_owned(), None));
    }
    for launch in launches {
        sources.insert(Path::new(&launch.log), (launch.label.clone(), Some(launch)));
    }
    for (path, (node, launch)) in sources {
        let version = launch.map(|launch| launch.bin_version.as_str()).filter(|v| *v != "unknown");
        info!(%node, log = %path.display(), version, "validator log");
        if !enabled!(Level::DEBUG) {
            continue;
        }
        let mut entries = VecDeque::new();
        let previous = path.with_extension("log.prev");
        for (previous_boot, source) in [(true, previous.as_path()), (false, path)] {
            let content = match read_log_tail(source) {
                Ok(content) => content,
                Err(error) => {
                    if error.kind() != io::ErrorKind::NotFound {
                        debug!(%node, log = %source.display(), %error,
                            "cannot read recent validator logs");
                    }
                    continue;
                }
            };
            for line in diagnostic_lines(&content) {
                if entries.len() == MAX_LINES {
                    entries.pop_front();
                }
                entries.push_back((previous_boot, excerpt(line).into_owned()));
            }
        }
        for (previous_boot, text) in entries {
            debug!(%node, previous_boot = previous_boot.then_some(true), validator_line = %text,
                "recent validator log");
        }
    }
}

fn diagnostic_lines(content: &str) -> impl DoubleEndedIterator<Item = Cow<'_, str>> + Clone {
    content.lines().map(strip_ansi).filter(|line| is_diagnostic(line))
}

fn excerpt(line: Cow<'_, str>) -> Cow<'_, str> {
    if line.len() <= MAX_LINE_BYTES {
        return line;
    }
    format!(
        "{} ... [truncated]",
        &line[..line.floor_char_boundary(MAX_LINE_BYTES)]
    )
    .into()
}

fn is_diagnostic(line: &str) -> bool {
    let mut fields = line.trim_start_matches('[').split_whitespace();
    let Some(first) = fields.next() else { return false };
    let level = if first.as_bytes().first().is_some_and(u8::is_ascii_digit) && first.contains('T') {
        fields.next()
    } else {
        Some(first)
    };
    matches!(level, Some("WARN" | "ERROR"))
}
