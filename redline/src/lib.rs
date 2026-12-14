mod lifecycle;
mod load;
mod pool;
mod report;
mod smoke;
mod target;

use std::{
    future::Future,
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    path::PathBuf,
    process::ExitCode,
    time::{Duration, Instant},
};

use anyhow::Context;
use clap::{Args, Command, Subcommand, ValueEnum};
use json::json;
use serde::Serialize;
use tokio::sync::watch;

use pool::{Access, Pool, Role, MAX_ACCOUNTS};
use redsuite_core::Result;
use report::{Code, Report};
use target::{Session, Target};

#[derive(Subcommand)]
pub enum Cli {
    /// List commands, workloads and probes without connecting to a target.
    List {
        #[arg(long)]
        json: bool,
    },
    /// Inspect fixture readiness without sending transactions.
    Status(Selection),
    /// Create missing fixtures or reuse compatible ones.
    Prepare {
        #[command(flatten)]
        selection: Selection,
        /// Number of write cells for a new pool (default 8).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=MAX_ACCOUNTS))]
        accounts: Option<u32>,
        /// Add this many reusable lifecycle cells and their action counters.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=MAX_ACCOUNTS))]
        lifecycle_cells: Option<u32>,
    },
    /// Generate bounded traffic.
    Load {
        #[arg(value_enum)]
        workload: Workload,
        #[command(flatten)]
        selection: Selection,
        #[command(flatten)]
        options: LoadOptions,
    },
    /// Check a public state transition.
    Smoke {
        #[arg(value_enum)]
        probe: Probe,
        #[command(flatten)]
        selection: Selection,
    },
}

#[derive(Args)]
pub struct Selection {
    /// Profile name in the configuration file.
    #[arg(long, value_parser = name)]
    target: String,
    /// Named fixture pool.
    #[arg(long, default_value = "default", value_parser = name)]
    pool: String,
    #[arg(long, default_value = "redsuite.toml")]
    config: PathBuf,
    /// Pool state directory (default: target/redsuite-redline beside the config).
    #[arg(long)]
    state_dir: Option<PathBuf>,
    /// Write one versioned JSON result to stdout.
    #[arg(long)]
    json: bool,
}

impl Selection {
    fn command(&self, command: &[&str]) -> Vec<String> {
        let mut args: Vec<_> = ["redsuite", "redline"]
            .into_iter()
            .chain(command.iter().copied())
            .map(str::to_owned)
            .collect();
        args.extend([
            "--target".into(),
            self.target.clone(),
            "--pool".into(),
            self.pool.clone(),
            "--config".into(),
            self.config.display().to_string(),
        ]);
        if let Some(dir) = &self.state_dir {
            args.extend(["--state-dir".into(), dir.display().to_string()]);
        }
        args
    }
}

#[derive(Clone, Copy, ValueEnum)]
pub enum Workload {
    /// Submit writes to the pool's delegated cells on ER.
    ErWrite,
    /// Verify repeated delegation, settlement, and base-to-ER propagation.
    Lifecycle,
}

#[derive(Clone, Copy, ValueEnum)]
pub enum Probe {
    /// Check first-read parity, watched base-to-ER propagation and write refusal.
    Mirror,
    /// Check delegation, commit, undelegation and post-settlement propagation.
    Roundtrip,
}

#[derive(Args)]
pub struct LoadOptions {
    /// Logical operations to admit.
    #[arg(long, conflicts_with = "duration", required_unless_present = "duration")]
    count: Option<NonZeroU64>,
    /// Time to admit operations, excluding setup and drain.
    #[arg(long, value_parser = duration)]
    duration: Option<Duration>,
    /// Target operations per second (default: 10 ER writes or 1 lifecycle start).
    #[arg(long)]
    rate: Option<NonZeroU32>,
    /// Maximum concurrent logical operations.
    #[arg(long, default_value = "4")]
    concurrency: NonZeroUsize,
    /// Require confirmed ER writes. Lifecycle always checks confirmed state.
    #[arg(long)]
    confirm: bool,
}

impl LoadOptions {
    fn rate(&self, default: NonZeroU32) -> NonZeroU32 {
        self.rate.unwrap_or(default)
    }

    fn limit(&self) -> Result<redsuite_core::runner::Limit> {
        use redsuite_core::runner::Limit;

        match (self.count, self.duration) {
            (Some(count), None) => Ok(Limit::Count(count)),
            (None, Some(duration)) => Ok(Limit::Duration(duration)),
            _ => Err(
                anyhow::anyhow!("choose exactly one of --count and --duration")
                    .context(Code::InvalidInput),
            ),
        }
    }
}

fn name(value: &str) -> std::result::Result<String, String> {
    if !value.is_empty() && value.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b)) {
        return Ok(value.to_owned());
    }
    Err("use letters, digits, underscores or hyphens".into())
}

fn duration(value: &str) -> std::result::Result<Duration, String> {
    let duration = humantime::parse_duration(value).map_err(|error| error.to_string())?;
    if duration.is_zero() || Instant::now().checked_add(duration).is_none() {
        return Err("duration must be positive and fit a monotonic deadline".into());
    }
    Ok(duration)
}

fn print_json(value: &impl Serialize) -> Result<()> {
    println!("{}", json::to_string(value)?);
    Ok(())
}

fn list(as_json: bool) -> Result<ExitCode> {
    let mut command =
        Cli::augment_subcommands(Command::new("redline")).disable_help_subcommand(true);
    command.build();
    if as_json {
        let commands: Vec<_> = command.get_subcommands().map(|entry| {
            let args: Vec<_> = entry.get_arguments().filter(|arg| arg.get_id() != "help").map(|arg| {
                let values: Vec<_> = arg.get_possible_values().iter().map(|value| json!({
                    "name": value.get_name(),
                    "description": value.get_help().map(ToString::to_string),
                })).collect();
                json!({
                    "name": arg.get_id().as_str(),
                    "flag": arg.get_long(),
                    "description": arg.get_help().map(ToString::to_string),
                    "required": arg.is_required_set(),
                    "defaults": arg.get_default_values().iter().map(|v| v.to_string_lossy()).collect::<Vec<_>>(),
                    "values": values,
                })
            }).collect();
            json!({
                "name": entry.get_name(),
                "description": entry.get_about().map(ToString::to_string),
                "arguments": args,
            })
        }).collect();
        print_json(&json!({"schema_version": 1, "commands": commands}))?;
    } else {
        for entry in command.get_subcommands() {
            println!(
                "{}  {}",
                entry.get_name(),
                entry.get_about().context("missing command description")?
            );
            for argument in entry.get_arguments().filter(|arg| arg.get_long().is_none()) {
                for value in argument.get_possible_values() {
                    println!(
                        "  {}  {}",
                        value.get_name(),
                        value.get_help().context("missing name description")?
                    );
                }
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

impl Cli {
    pub async fn run(self, stop: watch::Receiver<bool>) -> Result<ExitCode> {
        let (selection, command, subject) = match &self {
            Self::List { json } => return list(*json),
            Self::Status(selection) => (selection, "status", None),
            Self::Prepare { selection, .. } => (selection, "prepare", None),
            Self::Load { selection, workload, .. } => {
                (selection, "load", workload.to_possible_value())
            }
            Self::Smoke { selection, probe } => (selection, "smoke", probe.to_possible_value()),
        };
        let started = Instant::now();
        let mut report = Report::new(
            command,
            subject.as_ref().map(|value| value.get_name()),
            selection,
        );
        if !selection.json {
            eprintln!(
                "redline {command}: target={}, pool={}",
                selection.target, selection.pool
            );
        }
        report.stage("config", None, None);
        let target = Target::read(selection).context(Code::InvalidInput);
        match &target {
            Ok(target) => {
                if let Err(error) = self.run_on_target(target, selection, &stop, &mut report).await
                {
                    report.fail(&error);
                }
            }
            Err(error) => report.fail(error),
        }
        let exit = report.finish(
            selection,
            target.as_ref().ok(),
            *stop.borrow(),
            started.elapsed(),
            matches!(
                &self,
                Self::Load {
                    workload: Workload::Lifecycle,
                    ..
                }
            ),
        );
        if selection.json {
            print_json(&report)?;
        } else {
            report.print();
        }
        Ok(exit)
    }

    async fn run_on_target(
        &self,
        target: &Target,
        selection: &Selection,
        stop: &watch::Receiver<bool>,
        report: &mut Report,
    ) -> Result<()> {
        let setup = async {
            let session = Session::connect(target, report).await?;
            report.stage("pool", None, None);
            let access = match self {
                Self::Prepare { accounts, lifecycle_cells, .. } => Access::Prepare {
                    accounts: *accounts,
                    lifecycle_cells: *lifecycle_cells,
                },
                _ => Access::Existing,
            };
            let pool = Pool::open(selection, &session, access)?;
            report.manifest = Some(pool.path().to_owned());
            Ok((session, pool))
        };
        let Some((session, mut pool)) = cancellable(stop, setup).await? else {
            return Ok(());
        };

        // Traffic owns its stop-and-drain path; all other sends are journaled.
        if let Self::Load { workload, options, .. } = self {
            return match workload {
                Workload::ErWrite => {
                    let setup = pool.require(&session, Role::Load, report);
                    if let Some(cells) = cancellable(stop, setup).await? {
                        load::run(&session, cells, options, stop.clone(), report).await?;
                    }
                    Ok(())
                }
                Workload::Lifecycle => {
                    lifecycle::run(&session, &mut pool, options, stop, report).await
                }
            };
        }
        cancellable(stop, async {
            match self {
                Self::Status(_) => pool.status(&session, report).await,
                Self::Prepare { .. } => pool.prepare(&session, report).await,
                Self::Smoke { probe, .. } => smoke::run(*probe, &session, &mut pool, report).await,
                Self::Load { .. } | Self::List { .. } => unreachable!(),
            }
        })
        .await?;
        Ok(())
    }
}

async fn cancellable<T>(
    stop: &watch::Receiver<bool>,
    operation: impl Future<Output = Result<T>>,
) -> Result<Option<T>> {
    let mut stop = stop.clone();
    tokio::select! {
        biased;
        _ = stop.wait_for(|stop| *stop) => Ok(None),
        result = operation => result.map(Some),
    }
}
