use std::{
    collections::BTreeMap,
    path::PathBuf,
    process::ExitCode,
    time::{Duration, Instant},
};

use anyhow::Error;
use pubkey::Pubkey;
use redsuite_core::{
    api::{ConfirmTimeout, RpcError, SendError, TxError},
    rpc_types::request::RpcRequest,
    transport::http::TransportError,
};
use serde::{Deserialize, Serialize};
use serde_with::{serde_as, DisplayFromStr};
use signature::Signature;

use crate::{
    lifecycle::{Traffic as LifecycleTraffic, Unfinished},
    load::Traffic,
    pool::Readiness,
    target::{Binding, Target},
    Selection,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Code {
    #[error("invalid input")]
    InvalidInput,
    #[error("preparation required")]
    SetupRequired,
    #[error("pool incompatible with target or expected state")]
    PoolMismatch,
    #[error("pool is in use")]
    PoolBusy,
    #[error("public state check failed")]
    CheckFailed,
    #[error("RPC rejected the transaction")]
    RpcRejected,
    #[error("transaction execution failed")]
    ExecutionFailed,
    #[error("transaction outcome is unknown")]
    UnknownOutcome,
    #[error("operation failed")]
    OperationFailed,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Chain {
    Base,
    Er,
}

#[serde_as]
#[derive(Clone, Copy, Serialize)]
pub(crate) struct Stage {
    phase: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    chain: Option<Chain>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde_as(as = "Option<DisplayFromStr>")]
    account: Option<Pubkey>,
}

impl Stage {
    pub(crate) fn new(phase: &'static str, chain: Option<Chain>, account: Option<Pubkey>) -> Self {
        Self { phase, chain, account }
    }
}

#[serde_as]
#[derive(Serialize)]
pub(crate) struct Failure {
    #[serde(flatten)]
    stage: Stage,
    code: Code,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde_as(as = "Option<DisplayFromStr>")]
    signature: Option<Signature>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rpc_code: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    method: Option<String>,
    pub(crate) count: u64,
}

impl Failure {
    pub(crate) fn new(stage: Stage, signature: Option<Signature>, error: &Error) -> Self {
        let rpc =
            error
                .downcast_ref::<RpcError>()
                .or_else(|| match error.downcast_ref::<SendError>() {
                    Some(SendError::Rejected(error)) => Some(error),
                    _ => None,
                });
        let code = error.downcast_ref::<Code>().copied().unwrap_or_else(|| {
            if error.is::<TxError>()
                || matches!(
                    error.downcast_ref::<SendError>(),
                    Some(SendError::Execution(_))
                )
            {
                Code::ExecutionFailed
            } else if rpc.is_some_and(|rpc| matches!(rpc.method, RpcRequest::SendTransaction)) {
                Code::RpcRejected
            } else if error.is::<ConfirmTimeout>() {
                Code::UnknownOutcome
            } else {
                Code::OperationFailed
            }
        });

        // Do not print simulation logs or request bodies echoed by RPC errors.
        let message = if let Some(rpc) = rpc {
            rpc.error.message.clone()
        } else if let Some(TransportError::Status { status, .. }) =
            error.downcast_ref::<TransportError>()
        {
            format!("HTTP {status}")
        } else {
            format!("{error:#}")
        };
        Self {
            stage,
            code,
            message,
            signature,
            rpc_code: rpc.map(|rpc| rpc.error.code.code()),
            method: rpc.map(|rpc| rpc.method.to_string()),
            count: 1,
        }
    }

    pub(crate) fn same_kind(&self, other: &Self) -> bool {
        self.stage.phase == other.stage.phase
            && self.code == other.code
            && self.rpc_code == other.rpc_code
    }

    fn redact(&mut self, target: &Target) {
        self.message = target.redact(&self.message);
    }
}

#[serde_as]
#[derive(Serialize)]
pub(crate) struct Evidence {
    #[serde(flatten)]
    stage: Stage,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde_as(as = "Option<DisplayFromStr>")]
    pub(crate) signature: Option<Signature>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) slot: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde_as(as = "Option<DisplayFromStr>")]
    pub(crate) value: Option<u64>,
}

#[derive(Serialize)]
pub(crate) struct Report {
    schema_version: u8,
    command: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    subject: Option<String>,
    target: String,
    pool: String,
    status: &'static str,
    seconds: f64,
    phase_seconds: BTreeMap<&'static str, f64>,
    #[serde(skip)]
    stage_started: Instant,
    #[serde(skip)]
    stage: Stage,
    #[serde(skip)]
    signature: Option<Signature>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_command: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) binding: Option<Binding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) manifest: Option<PathBuf>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) readiness: Vec<Readiness>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) traffic: Option<Traffic>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) lifecycle: Option<LifecycleTraffic>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) unfinished: Vec<Unfinished>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    evidence: Vec<Evidence>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    failures: Vec<Failure>,
}

impl Report {
    pub(crate) fn new(command: &'static str, subject: Option<&str>, selection: &Selection) -> Self {
        Self {
            schema_version: 1,
            command,
            subject: subject.map(str::to_owned),
            target: selection.target.clone(),
            pool: selection.pool.clone(),
            status: "ok",
            seconds: 0.0,
            phase_seconds: BTreeMap::new(),
            stage_started: Instant::now(),
            stage: Stage::new("start", None, None),
            signature: None,
            next_command: None,
            binding: None,
            manifest: None,
            readiness: Vec::new(),
            traffic: None,
            lifecycle: None,
            unfinished: Vec::new(),
            evidence: Vec::new(),
            failures: Vec::new(),
        }
    }

    pub(crate) fn stage(
        &mut self,
        phase: &'static str,
        chain: Option<Chain>,
        account: Option<Pubkey>,
    ) {
        self.tally_stage();
        self.stage = Stage::new(phase, chain, account);
        self.signature = None;
    }

    fn tally_stage(&mut self) {
        let elapsed = self.stage_started.elapsed().as_secs_f64();
        if self.stage.phase != "start" {
            *self.phase_seconds.entry(self.stage.phase).or_default() += elapsed;
        }
        self.stage_started = Instant::now();
    }

    pub(crate) fn signed(&mut self, signature: Signature) {
        self.signature = Some(signature);
    }

    pub(crate) fn observe(&mut self, slot: Option<u64>, value: Option<u64>) {
        self.evidence.push(Evidence {
            stage: self.stage,
            signature: self.signature,
            slot,
            value,
        });
    }

    pub(crate) fn add_failures(&mut self, failures: impl IntoIterator<Item = Failure>) {
        self.failures.extend(failures);
    }

    pub(crate) fn fail(&mut self, error: &Error) {
        self.failures.push(Failure::new(self.stage, self.signature, error));
    }

    pub(crate) fn finish(
        &mut self,
        selection: &Selection,
        target: Option<&Target>,
        interrupted: bool,
        elapsed: Duration,
        lifecycle_load: bool,
    ) -> ExitCode {
        if let Some(target) = target {
            for failure in &mut self.failures {
                failure.redact(target);
            }
        }
        if interrupted
            && self.signature.is_some()
            && self.evidence.last().is_none_or(|item| item.signature != self.signature)
        {
            self.observe(None, None);
        }
        self.tally_stage();
        self.seconds = elapsed.as_secs_f64();
        let (status, exit) = match (
            interrupted,
            self.failures.first().map(|failure| failure.code),
        ) {
            (true, _) => ("interrupted", 130),
            (_, Some(Code::InvalidInput)) => ("invalid_input", 2),
            (_, Some(Code::SetupRequired)) => ("setup_required", 1),
            (_, Some(_)) => ("failed", 1),
            (_, None) => ("ok", 0),
        };
        self.status = status;
        if !self.unfinished.is_empty() && !lifecycle_load {
            let mut args = selection.command(&["load", "lifecycle"]);
            args.extend(["--count".into(), "1".into()]);
            self.next_command = Some(args);
        } else if self.command != "prepare"
            && self.failures.iter().any(|failure| failure.code == Code::SetupRequired)
        {
            let mut args = selection.command(&["prepare"]);
            if lifecycle_load && self.readiness.is_empty() {
                args.extend(["--lifecycle-cells".into(), "4".into()]);
            }
            self.next_command = Some(args);
        }
        ExitCode::from(exit)
    }

    pub(crate) fn print(&self) {
        println!("{} ({:.2}s)", self.status, self.seconds);
        if let Some(traffic) = &self.traffic {
            println!("{traffic}");
        }
        if let Some(lifecycle) = &self.lifecycle {
            println!("{lifecycle}");
        }
        for entry in &self.unfinished {
            eprintln!("{entry}");
        }
        for role in &self.readiness {
            println!("{role}");
        }
        for failure in &self.failures {
            let stage = failure.stage;
            eprint!("{}", stage.phase);
            if let Some(chain) = stage.chain {
                eprint!(" [{chain:?}]");
            }
            if let Some(account) = stage.account {
                eprint!(" {account}");
            }
            eprint!(": {}", failure.message);
            if let Some(signature) = failure.signature {
                eprint!(" (signature {signature})");
            }
            if failure.count > 1 {
                eprint!(" ({} occurrences)", failure.count);
            }
            eprintln!();
        }
        if let Some(args) = &self.next_command {
            let args = args
                .iter()
                .map(|arg| {
                    if arg.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_./".contains(&b)) {
                        arg.clone()
                    } else {
                        format!("'{}'", arg.replace('\'', "'\\''"))
                    }
                })
                .collect::<Vec<_>>();
            eprintln!("Next: {}", args.join(" "));
        }
    }
}
