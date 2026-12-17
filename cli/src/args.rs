use std::num::NonZeroUsize;

use clap::{Args, Parser, Subcommand};
use redsuite_core::frontend;

#[derive(Parser)]
#[command(
    name = "redsuite",
    version,
    about = "Validator correctness, security, and performance scenarios",
    after_long_help = frontend::env_help()
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    /// Traffic and public smoke checks on an existing ER.
    #[command(subcommand)]
    Redline(redline::Cli),
    /// Correctness checks.
    #[command(subcommand)]
    Redshift(Checks),
    /// Security checks.
    #[command(subcommand)]
    Redhat(Checks),
    #[command(about = "Run mixed scenarios on a shared ER until a failure or Ctrl+C.")]
    Continuous(ContinuousRun),
    #[command(flatten)]
    Shared(frontend::Command),
}

#[derive(Subcommand)]
pub enum Checks {
    /// List matching scenarios, or the whole family if omitted.
    List {
        /// Full/short scenario names or prefixes within this family.
        #[arg(value_name = "SELECTION")]
        selections: Vec<String>,
    },
    /// Run matching scenarios, or the whole family if omitted.
    Run(CheckRun),
}

#[derive(Args)]
pub struct Run {
    /// Full/short scenario name or prefix within this family.
    #[arg(value_name = "SELECTION")]
    pub selections: Vec<String>,
    /// Stop the stack and delete its storage after the run, retaining logs.
    #[arg(long)]
    pub cleanup: bool,
}

#[derive(Args)]
pub struct CheckRun {
    #[command(flatten)]
    pub run: Run,
    #[arg(long, value_name = "U64")]
    pub seed: Option<u64>,
    /// Maximum concurrent fresh scenarios.
    #[arg(long, default_value = "2", value_name = "N")]
    pub fresh_concurrency: NonZeroUsize,
    /// Maximum concurrent shared scenarios in each compatible ER group.
    #[arg(long, default_value = "4", value_name = "N")]
    pub shared_concurrency: NonZeroUsize,
    /// Run one scenario at a time; does not change cleanup behavior.
    #[arg(long)]
    pub serial: bool,
}

#[derive(Args)]
pub struct ContinuousRun {
    #[arg(long, value_name = "U64")]
    pub seed: Option<u64>,
    #[arg(
        long,
        help = "Maximum concurrent shared scenarios.",
        default_value = "4",
        value_name = "N"
    )]
    pub shared_concurrency: NonZeroUsize,
}
