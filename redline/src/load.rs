use std::{
    cell::RefCell,
    fmt,
    num::{NonZeroU32, NonZeroUsize},
};

use anyhow::anyhow;
use pubkey::Pubkey;
use redsuite_core::{
    programs::REDLINE,
    runner::{self, Limit},
    Result,
};
use serde::Serialize;
use tokio::sync::watch;

use crate::{
    pool,
    report::{Chain, Code, Failure, Report, Stage},
    target::Session,
    LoadOptions,
};

#[derive(Serialize)]
pub(crate) struct Window {
    requested_count: Option<u64>,
    requested_seconds: Option<f64>,
    rate: u32,
    concurrency: usize,
    pub(crate) admitted: u64,
    outstanding: usize,
    generation_seconds: f64,
    drain_seconds: f64,
}

pub(crate) fn check_window(
    window: &runner::Window,
    stopped: bool,
    chain: Option<Chain>,
    report: &mut Report,
) -> Result<()> {
    if window.outstanding != 0 {
        report.stage("drain", chain, None);
        return Err(anyhow!(
            "{} operations did not finish before the drain deadline",
            window.outstanding
        )
        .context(Code::UnknownOutcome));
    }
    if window.admitted == 0 && !stopped {
        report.stage("admission", chain, None);
        return Err(anyhow!("no operations admitted"));
    }
    Ok(())
}

impl Window {
    pub(crate) fn new(
        limit: Limit,
        rate: NonZeroU32,
        concurrency: NonZeroUsize,
        window: runner::Window,
    ) -> Self {
        let (requested_count, requested_seconds) = match limit {
            Limit::Count(count) => (Some(count.get()), None),
            Limit::Duration(duration) => (None, Some(duration.as_secs_f64())),
        };
        Self {
            requested_count,
            requested_seconds,
            rate: rate.get(),
            concurrency: concurrency.get(),
            admitted: window.admitted,
            outstanding: window.outstanding,
            generation_seconds: window.generation.as_secs_f64(),
            drain_seconds: window.drain.as_secs_f64(),
        }
    }
}

impl fmt::Display for Window {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} outstanding; {:.2}s generation, {:.2}s drain",
            self.outstanding, self.generation_seconds, self.drain_seconds
        )
    }
}

#[derive(Serialize)]
pub(crate) struct Traffic {
    #[serde(flatten)]
    window: Window,
    accepted: u64,
    confirmed: Option<u64>,
    failed: u64,
}

impl fmt::Display for Traffic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} admitted, {} accepted",
            self.window.admitted, self.accepted
        )?;
        if let Some(confirmed) = self.confirmed {
            write!(f, ", {confirmed} confirmed")?;
        }
        write!(f, ", {} failed, {}", self.failed, self.window)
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
    let rate = options.rate(NonZeroU32::new(10).expect("nonzero default"));
    report.stage("traffic", Some(Chain::Er), None);
    let first: u64 = rand::random();
    let tallies = RefCell::new(Tallies::default());
    let window = runner::execute(limit, rate, options.concurrency, stop.clone(), |index| {
        let account = cells[((index - 1) % cells.len() as u64) as usize];
        let tallies = &tallies;
        let value = first.wrapping_add(index);
        Some(async move {
            let er = &session.er;
            let mut stage = Stage::new("sign", Some(Chain::Er), Some(account));
            let mut signature = None;
            let result = async {
                let tx = er.prepare(&[REDLINE.write(value, &[account])]).await?;
                let signed = tx.signatures[0];
                signature = Some(signed);
                stage = Stage::new("submit", Some(Chain::Er), Some(account));
                pool::broadcast(er.api(), &tx).await??;
                tallies.borrow_mut().accepted += 1;
                if options.confirm {
                    stage = Stage::new("confirm", Some(Chain::Er), Some(account));
                    pool::confirm(er.api(), &signed).await??;
                    tallies.borrow_mut().confirmed += 1;
                }
                anyhow::Ok(())
            }
            .await;
            if let Err(error) = result {
                tallies.borrow_mut().record(Failure::new(stage, signature, &error));
            }
        })
    })
    .await;
    let Tallies {
        accepted,
        confirmed,
        failed,
        failures,
    } = tallies.into_inner();
    let result = check_window(&window, *stop.borrow(), Some(Chain::Er), report);
    report.traffic = Some(Traffic {
        window: Window::new(limit, rate, options.concurrency, window),
        accepted,
        confirmed: options.confirm.then_some(confirmed),
        failed,
    });
    report.add_failures(failures);
    result
}
