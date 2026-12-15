use std::{
    future::Future,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    rc::Rc,
    result,
    time::Instant,
};

use anyhow::{ensure, Error};

use futures_util::FutureExt;
use tokio::task::LocalSet;
use tracing::{debug, error, instrument, Span};

use crate::{
    catalog::{Er, ErGroup, Fixture, ScenarioEntry},
    config::ExecutionConfig,
    context::{BaseCtx, ErCtx},
    report::{ScenarioReport, Unit},
    resources::LaunchRecord,
    runner::panic_message,
    topology, Result,
};

mod diagnostics;

/// A scenario may return measurements even when its validation fails.
pub trait Verdict {
    const REPORTS: bool;
    fn into_result(self) -> (Option<ScenarioReport>, Result<()>);
}

impl Verdict for () {
    const REPORTS: bool = false;
    fn into_result(self) -> (Option<ScenarioReport>, Result<()>) {
        (None, Ok(()))
    }
}

impl Verdict for ScenarioReport {
    const REPORTS: bool = true;
    fn into_result(self) -> (Option<ScenarioReport>, Result<()>) {
        (Some(self), Ok(()))
    }
}

impl Verdict for (ScenarioReport, Result<()>) {
    const REPORTS: bool = true;
    fn into_result(self) -> (Option<ScenarioReport>, Result<()>) {
        (Some(self.0), self.1)
    }
}

/// Setup produces the state consumed by a scenario on a harness-managed ER.
/// Options are `()` unless setup needs typed configuration.
pub trait Scenario<V = (), Options = ()>: Sized + 'static
where
    V: Verdict + 'static,
    Options: 'static,
{
    /// Enable the managed leader's native Yellowstone listener for this scenario.
    const NEEDS_YELLOWSTONE: bool = false;

    fn setup(base: Rc<BaseCtx>, er: ErCtx, options: Options) -> impl Future<Output = Result<Self>>;

    fn run(self) -> impl Future<Output = Result<V>>;

    fn shared(
        name: &'static str,
        group: &'static ErGroup,
        fixtures: &'static [Fixture],
        options: Options,
    ) -> ScenarioEntry {
        ScenarioEntry::shared::<Self, V, Options>(name, Er::Shared(group), fixtures, options)
    }

    fn exclusive(
        name: &'static str,
        group: &'static ErGroup,
        fixtures: &'static [Fixture],
        options: Options,
    ) -> ScenarioEntry {
        ScenarioEntry::shared::<Self, V, Options>(name, Er::Exclusive(group), fixtures, options)
    }
}

/// A scenario that owns its ER topology.
pub trait PrivateErScenario<V = (), Options = ()>: Sized + 'static
where
    V: Verdict + 'static,
    Options: 'static,
{
    fn setup(base: Rc<BaseCtx>, options: Options) -> impl Future<Output = Result<Self>>;

    fn run(self) -> impl Future<Output = Result<V>>;

    fn fresh(name: &'static str, fixtures: &'static [Fixture], options: Options) -> ScenarioEntry {
        ScenarioEntry::private::<Self, V, Options>(name, fixtures, options)
    }
}

#[derive(Debug)]
pub struct RunRecord {
    pub name: String,
    pub outcome: Result<()>,
    pub phase: &'static str,
    pub report: Option<ScenarioReport>,
    pub wall_seconds: Option<f64>,
    pub launches: Vec<LaunchRecord>,
}

impl RunRecord {
    pub fn not_run(name: String, reason: &str) -> Self {
        debug!(scenario = %name, reason, "scenario not run");
        let mut record = Self::new(name);
        record.phase = "not run";
        record.outcome = Err(Error::msg(reason.to_owned()));
        record
    }

    fn new(name: String) -> Self {
        Self {
            name,
            outcome: Ok(()),
            phase: "preflight",
            report: None,
            wall_seconds: None,
            launches: Vec::new(),
        }
    }

    pub fn passed(&self) -> bool {
        self.outcome.is_ok() && self.report.as_ref().is_none_or(|r| r.passed)
    }

    async fn run<V, State, Body>(
        &mut self,
        fixtures: &[Fixture],
        config: ExecutionConfig,
        base: result::Result<BaseCtx, String>,
        state: result::Result<State, String>,
        body: Body,
    ) -> Result<()>
    where
        V: Verdict,
        Body: AsyncFnOnce(Rc<BaseCtx>, State, &mut &'static str) -> Result<V>,
    {
        let total = Instant::now();
        let attached = config.environment.as_ref().is_some_and(|env| env.er.is_some());
        if V::REPORTS {
            self.report = Some(
                ScenarioReport::ok()
                    .setting("target", if attached { "attached" } else { "managed" }),
            );
        }
        self.phase = "topology";
        let base = Rc::new(base.map_err(Error::msg)?);
        let state = state.map_err(Error::msg)?;
        self.phase = "preflight";
        if config.environment.is_none() {
            preflight(fixtures)?;
        }
        self.phase = "setup";
        let started = Instant::now();
        // A scenario panic must not skip cleanup or prevent sibling runs.
        let result = AssertUnwindSafe(body(base.clone(), state, &mut self.phase))
            .catch_unwind()
            .await;
        let wall = started.elapsed().as_secs_f64();
        self.launches = base.launches().snapshot();
        self.wall_seconds = Some(wall);
        let (report, outcome) = match result {
            Ok(Ok(verdict)) => verdict.into_result(),
            Ok(Err(error)) => (None, Err(error)),
            Err(payload) => {
                self.phase = "panic";
                (None, Err(Error::msg(panic_message(payload))))
            }
        };
        self.report = report.or_else(|| self.report.take()).map(|report| {
            report
                .setting("target", if attached { "attached" } else { "managed" })
                .metric("wall seconds", Unit::Seconds, wall)
                .metric(
                    "total seconds",
                    Unit::Seconds,
                    total.elapsed().as_secs_f64(),
                )
        });
        outcome
    }

    fn conclude(
        &mut self,
        reports: bool,
        seed: u64,
        shared_log: Option<&Path>,
        shared_setup_failed: bool,
    ) {
        if reports {
            if let Err(error) = crate::report::persist_run(self) {
                if self.outcome.is_ok() {
                    self.phase = "persist";
                    self.outcome = Err(error);
                } else {
                    error!(error = %format_args!("{error:#}"), "report not persisted");
                }
            }
        }
        if self.passed() {
            debug!(seconds = self.wall_seconds, "passed");
            return;
        }
        Span::current().record("phase", self.phase);
        // The suite reports shared setup failures once at their source.
        if shared_setup_failed && self.phase == "topology" {
            return;
        }
        match &self.outcome {
            Err(error) => {
                error!(seed, seconds = self.wall_seconds, error = %format_args!("{error:#}"), "failed")
            }
            Ok(()) => error!(seed, "verdict failed"),
        }
        diagnostics::emit(shared_log, &self.launches);
    }
}

pub(crate) async fn run_shared_scenario<V, Body>(
    name: String,
    fixtures: &[Fixture],
    config: ExecutionConfig,
    base: result::Result<BaseCtx, String>,
    er: result::Result<ErCtx, String>,
    body: Body,
) -> RunRecord
where
    V: Verdict,
    Body: AsyncFnOnce(Rc<BaseCtx>, ErCtx, &mut &'static str) -> Result<V>,
{
    let log = match &er {
        Ok(er) => er.log_path().await,
        Err(_) => None,
    };
    let fault_log = log.clone();
    execute(
        name,
        fixtures,
        config,
        base,
        er,
        log,
        async move |base, er, stage| {
            let er = er.for_scenario();
            let outcome = AssertUnwindSafe(body(base, er.clone(), stage)).catch_unwind().await;
            let mut reset = Ok(());
            if let Some(faults) = er.active_faults() {
                let failed = !matches!(&outcome, Ok(Ok(_)));
                if failed {
                    diagnostics::emit_faults(faults, fault_log.as_deref());
                }
                reset = faults.reset().await;
                if !failed && reset.is_err() {
                    diagnostics::emit_faults(faults, fault_log.as_deref());
                }
            }
            match outcome {
                Ok(outcome) => outcome.and_then(|verdict| reset.map(|()| verdict)),
                Err(panic) => std::panic::resume_unwind(panic),
            }
        },
    )
    .await
}

pub(crate) async fn run_private_er_scenario<V, Body>(
    name: String,
    fixtures: &[Fixture],
    config: ExecutionConfig,
    base: result::Result<BaseCtx, String>,
    body: Body,
) -> RunRecord
where
    V: Verdict,
    Body: AsyncFnOnce(Rc<BaseCtx>, &mut &'static str) -> Result<V>,
{
    execute(
        name,
        fixtures,
        config,
        base,
        Ok(()),
        None,
        async move |base, (), stage| body(base, stage).await,
    )
    .await
}

// Error-level spans retain context without emitting standalone events.
#[instrument(name = "run", skip_all, level = "error", fields(scenario = %name, phase))]
async fn execute<V, State, Body>(
    name: String,
    fixtures: &[Fixture],
    config: ExecutionConfig,
    base: result::Result<BaseCtx, String>,
    state: result::Result<State, String>,
    shared_log: Option<PathBuf>,
    body: Body,
) -> RunRecord
where
    V: Verdict,
    Body: AsyncFnOnce(Rc<BaseCtx>, State, &mut &'static str) -> Result<V>,
{
    let persist = V::REPORTS && !config.continuous;
    let seed = config.seed;
    let shared_setup_failed = base.is_err() || state.is_err();
    let run = async {
        let mut record = RunRecord::new(name);
        debug!("started");
        record.outcome = record.run(fixtures, config, base, state, body).await;
        record.conclude(persist, seed, shared_log.as_deref(), shared_setup_failed);
        record
    };
    // Dropping the LocalSet cancels scenario-owned readers and background tasks.
    LocalSet::new().run_until(run).await
}

fn preflight(fixtures: &[Fixture]) -> Result<()> {
    topology::er_bin_path()?;
    for fixture in fixtures {
        fixture.resolve()?;
    }
    let Some(loaded) = topology::running_base_programs() else {
        return Ok(());
    };
    for fixture in fixtures {
        ensure!(
            fixture.program_id().is_none() || loaded.iter().any(|name| name == fixture.so_name()),
            "{} is staged, but the running base booted without it — \
                 run `cargo xtask stack down`, then run again",
            fixture.so_name()
        );
    }
    Ok(())
}
