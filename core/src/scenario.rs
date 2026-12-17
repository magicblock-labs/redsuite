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
    resources::LaunchRecord,
    runner::panic_message,
    topology, Result,
};

mod diagnostics;

/// Setup produces the state consumed by a scenario on a harness-managed ER.
/// Options are `()` unless setup needs typed configuration.
pub trait Scenario<Options = ()>: Sized + 'static
where
    Options: 'static,
{
    /// Enable the managed leader's native Yellowstone listener for this scenario.
    const NEEDS_YELLOWSTONE: bool = false;

    fn setup(base: Rc<BaseCtx>, er: ErCtx, options: Options) -> impl Future<Output = Result<Self>>;

    fn run(self) -> impl Future<Output = Result<()>>;

    fn shared(
        name: &'static str,
        group: &'static ErGroup,
        fixtures: &'static [Fixture],
        options: Options,
    ) -> ScenarioEntry {
        ScenarioEntry::shared::<Self, Options>(name, Er::Shared(group), fixtures, options)
    }

    fn exclusive(
        name: &'static str,
        group: &'static ErGroup,
        fixtures: &'static [Fixture],
        options: Options,
    ) -> ScenarioEntry {
        ScenarioEntry::shared::<Self, Options>(name, Er::Exclusive(group), fixtures, options)
    }
}

/// A scenario that owns its ER topology.
pub trait PrivateErScenario<Options = ()>: Sized + 'static
where
    Options: 'static,
{
    fn setup(base: Rc<BaseCtx>, options: Options) -> impl Future<Output = Result<Self>>;

    fn run(self) -> impl Future<Output = Result<()>>;

    fn fresh(name: &'static str, fixtures: &'static [Fixture], options: Options) -> ScenarioEntry {
        ScenarioEntry::private::<Self, Options>(name, fixtures, options)
    }
}

#[derive(Debug)]
pub struct RunRecord {
    pub name: String,
    pub outcome: Result<()>,
    pub phase: &'static str,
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
            wall_seconds: None,
            launches: Vec::new(),
        }
    }

    pub fn passed(&self) -> bool {
        self.outcome.is_ok()
    }

    async fn run<State, Body>(
        &mut self,
        fixtures: &[Fixture],
        base: result::Result<BaseCtx, String>,
        state: result::Result<State, String>,
        body: Body,
    ) -> Result<()>
    where
        Body: AsyncFnOnce(Rc<BaseCtx>, State, &mut &'static str) -> Result<()>,
    {
        self.phase = "topology";
        let base = Rc::new(base.map_err(Error::msg)?);
        let state = state.map_err(Error::msg)?;
        self.phase = "preflight";
        preflight(fixtures)?;
        self.phase = "setup";
        let started = Instant::now();
        // A scenario panic must not skip cleanup or prevent sibling runs.
        let result = AssertUnwindSafe(body(base.clone(), state, &mut self.phase))
            .catch_unwind()
            .await;
        let wall = started.elapsed().as_secs_f64();
        self.launches = base.launches().snapshot();
        self.wall_seconds = Some(wall);
        match result {
            Ok(outcome) => outcome,
            Err(error) => {
                self.phase = "panic";
                Err(Error::msg(panic_message(error)))
            }
        }
    }

    fn conclude(&mut self, seed: u64, shared_log: Option<&Path>, shared_setup_failed: bool) {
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

pub(crate) async fn run_shared_scenario<Body>(
    name: String,
    fixtures: &[Fixture],
    config: ExecutionConfig,
    base: result::Result<BaseCtx, String>,
    er: result::Result<ErCtx, String>,
    body: Body,
) -> RunRecord
where
    Body: AsyncFnOnce(Rc<BaseCtx>, ErCtx, &mut &'static str) -> Result<()>,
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

pub(crate) async fn run_private_er_scenario<Body>(
    name: String,
    fixtures: &[Fixture],
    config: ExecutionConfig,
    base: result::Result<BaseCtx, String>,
    body: Body,
) -> RunRecord
where
    Body: AsyncFnOnce(Rc<BaseCtx>, &mut &'static str) -> Result<()>,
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
async fn execute<State, Body>(
    name: String,
    fixtures: &[Fixture],
    config: ExecutionConfig,
    base: result::Result<BaseCtx, String>,
    state: result::Result<State, String>,
    shared_log: Option<PathBuf>,
    body: Body,
) -> RunRecord
where
    Body: AsyncFnOnce(Rc<BaseCtx>, State, &mut &'static str) -> Result<()>,
{
    let seed = config.seed;
    let shared_setup_failed = base.is_err() || state.is_err();
    let run = async {
        let mut record = RunRecord::new(name);
        debug!("started");
        record.outcome = record.run(fixtures, base, state, body).await;
        record.conclude(seed, shared_log.as_deref(), shared_setup_failed);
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
