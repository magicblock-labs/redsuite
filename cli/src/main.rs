mod args;
mod catalog;
mod suite;

use std::process::ExitCode;

use args::{Checks, Cli, Command};
use clap::Parser;
use redsuite_core::{catalog::Family, config::ExecutionConfig, logging, Result};
use suite::Suite;
use tokio::{sync::watch, task::LocalSet};
use tracing::error;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    if let Err(error) = logging::init() {
        eprintln!("cannot initialize logging: {error:#}");
        return ExitCode::FAILURE;
    }
    let outcome = LocalSet::new().run_until(dispatch(cli.command)).await;

    match outcome {
        Ok(code) => code,
        Err(error) => {
            error!(error = %format_args!("{error:#}"), "command failed");
            ExitCode::FAILURE
        }
    }
}

fn list(family: Family, selections: &[String]) -> Result<()> {
    let entries = if selections.is_empty() {
        catalog::entries(family)
    } else {
        catalog::select(family, selections)?
    };
    for entry in entries {
        println!(
            "{}{}",
            entry.name(family),
            if entry.explicit_only { " (explicit only)" } else { "" }
        );
    }
    Ok(())
}

async fn interruptible(
    run: impl AsyncFnOnce(watch::Receiver<bool>) -> Result<ExitCode>,
) -> Result<ExitCode> {
    let (stop, receiver) = watch::channel(false);
    let run = run(receiver);
    tokio::pin!(run);
    tokio::select! {
        biased;
        signal = tokio::signal::ctrl_c() => {
            signal?;
            stop.send_replace(true);
            if let Err(error) = run.await {
                error!(error = %format_args!("{error:#}"), "interrupted workload failed");
            }
            Ok(ExitCode::from(130))
        }
        outcome = &mut run => outcome,
    }
}

async fn checks(family: Family, command: Checks) -> Result<()> {
    match command {
        Checks::List { selections } => list(family, &selections),
        Checks::Run(args) => {
            let seed = args.seed.unwrap_or_else(rand::random);
            Suite::new(
                family,
                args.run,
                ExecutionConfig {
                    seed,
                    ..ExecutionConfig::default()
                },
                args.serial,
                args.fresh_concurrency,
                args.shared_concurrency,
            )?
            .run()
            .await
        }
    }
}

async fn dispatch(command: Command) -> Result<ExitCode> {
    match command {
        Command::Redshift(command) => checks(Family::Redshift, command).await?,
        Command::Redhat(command) => checks(Family::Redhat, command).await?,
        Command::Redline(command) => return interruptible(|stop| command.run(stop)).await,
        Command::Continuous(args) => {
            let seed = args.seed.unwrap_or_else(rand::random);
            return interruptible(async move |stop| {
                let config = ExecutionConfig { seed, stop: Some(stop) };
                suite::continuous::run(config, args.shared_concurrency.get()).await?;
                Ok(ExitCode::SUCCESS)
            })
            .await;
        }
        Command::Shared(command) => command.run()?,
    }
    Ok(ExitCode::SUCCESS)
}
