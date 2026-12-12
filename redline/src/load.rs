use std::{cell::RefCell, fmt};

use anyhow::{anyhow, Context};
use pubkey::Pubkey;
use redsuite_core::{
    programs::REDLINE,
    runner::{self, Limit},
    Result,
};
use serde::Serialize;
use tokio::sync::watch;

use crate::{
    report::{Chain, Code, Failure, Report, Stage},
    target::Session,
    LoadOptions,
};

#[derive(Serialize)]
pub(crate) struct Traffic {
    requested_count: Option<u64>,
    requested_seconds: Option<f64>,
    rate: u32,
    concurrency: usize,
    admitted: u64,
    accepted: u64,
    confirmed: Option<u64>,
    failed: u64,
    outstanding: usize,
    generation_seconds: f64,
    drain_seconds: f64,
}

impl fmt::Display for Traffic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} admitted, {} accepted", self.admitted, self.accepted)?;
        if let Some(confirmed) = self.confirmed {
            write!(f, ", {confirmed} confirmed")?;
        }
        write!(
            f,
            ", {} failed, {} outstanding; {:.2}s generation, {:.2}s drain",
            self.failed, self.outstanding, self.generation_seconds, self.drain_seconds
        )
    }
}

#[derive(Default)]
struct Tallies {
    accepted: u64,
    confirmed: u64,
    failed: u64,
    failures: Vec<Failure>,
}

impl Tallies {
    fn record(&mut self, failure: Failure) {
        self.failed += 1;
        if let Some(previous) =
            self.failures.iter_mut().find(|previous| previous.same_kind(&failure))
        {
            previous.count += 1;
        } else if self.failures.len() < 16 {
            self.failures.push(failure);
        }
    }
}

pub(crate) async fn run(
    session: &Session,
    cells: Vec<Pubkey>,
    options: &LoadOptions,
    stop: watch::Receiver<bool>,
    report: &mut Report,
) -> Result<()> {
    let limit = options.limit()?;
    let (requested_count, requested_seconds) = match limit {
        Limit::Count(count) => (Some(count.get()), None),
        Limit::Duration(duration) => (None, Some(duration.as_secs_f64())),
    };
    report.stage("traffic", Some(Chain::Er), None);
    let first: u64 = rand::random();
    let tallies = RefCell::new(Tallies::default());
    let window = runner::execute(
        limit,
        options.rate,
        options.concurrency,
        stop.clone(),
        |index| {
            let account = cells[((index - 1) % cells.len() as u64) as usize];
            let tallies = &tallies;
            let value = first.wrapping_add(index);
            async move {
                let er = &session.er;
                let mut stage = Stage::new("sign", Some(Chain::Er), Some(account));
                let mut signature = None;
                let result = async {
                    let tx = er.prepare(&[REDLINE.write(value, &[account])]).await?;
                    let signed = tx.signatures[0];
                    signature = Some(signed);
                    stage = Stage::new("submit", Some(Chain::Er), Some(account));
                    let accepted = er
                        .api()
                        .try_send_transaction(&tx)
                        .await
                        .context(Code::UnknownOutcome)??;
                    anyhow::ensure!(
                        accepted == signed,
                        "sendTransaction acknowledged a different signature"
                    );
                    tallies.borrow_mut().accepted += 1;
                    if options.confirm {
                        stage = Stage::new("confirm", Some(Chain::Er), Some(account));
                        er.api().try_confirm(&signed).await.context(Code::UnknownOutcome)??;
                        tallies.borrow_mut().confirmed += 1;
                    }
                    anyhow::Ok(())
                }
                .await;
                if let Err(error) = result {
                    tallies.borrow_mut().record(Failure::new(stage, signature, &error));
                }
            }
        },
    )
    .await;
    let Tallies {
        accepted,
        confirmed,
        failed,
        failures,
    } = tallies.into_inner();
    report.traffic = Some(Traffic {
        requested_count,
        requested_seconds,
        rate: options.rate.get(),
        concurrency: options.concurrency.get(),
        admitted: window.admitted,
        accepted,
        confirmed: options.confirm.then_some(confirmed),
        failed,
        outstanding: window.outstanding,
        generation_seconds: window.generation.as_secs_f64(),
        drain_seconds: window.drain.as_secs_f64(),
    });
    report.add_failures(failures);
    if window.outstanding != 0 {
        report.stage("drain", Some(Chain::Er), None);
        return Err(anyhow!(
            "{} operations did not finish before drain deadline",
            window.outstanding
        )
        .context(Code::UnknownOutcome));
    }
    if window.admitted == 0 && !*stop.borrow() {
        report.stage("admission", Some(Chain::Er), None);
        return Err(anyhow!("no operations admitted"));
    }
    Ok(())
}
