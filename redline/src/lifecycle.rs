use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    fmt, fs,
    io::ErrorKind,
    num::{NonZeroU32, NonZeroUsize},
    path::PathBuf,
};

use anyhow::{anyhow, ensure, Context, Error};
use instruction::Instruction;
use pubkey::Pubkey;
use redsuite_core::{
    api::AccountWatch,
    dlp::{undelegation_request_pda, DELEGATION_PROGRAM_ID},
    programs::{Action, CellId, Commit, IntentBundle, SettlementMode, REDLINE},
    receipt::{fetch_commit_receipt, CommitWatch},
    runner, Account, Result,
};
use serde::{Deserialize, Serialize};
use serde_with::{serde_as, DisplayFromStr};
use signature::Signature;
use tokio::sync::watch;

use crate::{
    cancellable,
    load::{check_window, Window},
    pool::{self, Pending, PendingOutcome, Pool, Role},
    report::{Chain, Code, Failure, Report, Stage},
    smoke::{check_receipt, watched_image},
    target::Session,
    LoadOptions,
};

// Ordinary writes cannot be mistaken for a duplicate activation increment.
const WRITE_INCREMENT: u64 = 2;

#[derive(Clone, Copy, Deserialize, Serialize)]
enum Interim {
    None,
    Plain,
    Action,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
struct Recipe {
    activation: bool,
    interim: Interim,
    base_request: bool,
}

impl Recipe {
    fn at(index: u64) -> Self {
        Self {
            activation: !index.is_multiple_of(2),
            interim: [Interim::None, Interim::Plain, Interim::Action][(index / 2 % 3) as usize],
            base_request: !(index / 6).is_multiple_of(2),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Step {
    MirrorBefore,
    Delegate,
    Write,
    Commit,
    WriteAfterCommit,
    Undelegate,
    MirrorAfter,
}

impl Step {
    fn event(self, recipe: Recipe) -> Event {
        match self {
            Self::MirrorBefore | Self::MirrorAfter => Event::Mirror,
            Self::Delegate => Event::Delegate { action: recipe.activation },
            Self::Write | Self::WriteAfterCommit => Event::Write,
            Self::Commit => Event::Settle {
                mode: SettlementMode::Commit,
                action: matches!(recipe.interim, Interim::Action),
            },
            Self::Undelegate if recipe.base_request => Event::Request,
            Self::Undelegate => Event::Settle {
                mode: SettlementMode::Undelegate,
                action: false,
            },
        }
    }

    fn next(self, recipe: Recipe) -> Option<Self> {
        Some(match self {
            Self::MirrorBefore => Self::Delegate,
            Self::Delegate => Self::Write,
            Self::Write if matches!(recipe.interim, Interim::None) => Self::Undelegate,
            Self::Write => Self::Commit,
            Self::Commit => Self::WriteAfterCommit,
            Self::WriteAfterCommit => Self::Undelegate,
            Self::Undelegate => Self::MirrorAfter,
            Self::MirrorAfter => return None,
        })
    }
}

#[derive(Clone, Copy)]
enum Event {
    Mirror,
    Delegate { action: bool },
    Write,
    Settle { mode: SettlementMode, action: bool },
    Request,
}

impl Event {
    fn name(self) -> &'static str {
        match self {
            Self::Mirror => "base_write",
            Self::Delegate { action: true } => "delegate_with_action",
            Self::Delegate { action: false } => "delegate",
            Self::Write => "er_write",
            Self::Settle {
                mode: SettlementMode::Commit,
                action: true,
            } => "commit_with_action",
            Self::Settle {
                mode: SettlementMode::Commit,
                action: false,
            } => "commit",
            Self::Settle {
                mode: SettlementMode::Undelegate, ..
            } => "er_undelegation",
            Self::Request => "base_undelegation_request",
        }
    }

    fn chain(self) -> Chain {
        match self {
            Self::Mirror | Self::Delegate { .. } | Self::Request => Chain::Base,
            Self::Write | Self::Settle { .. } => Chain::Er,
        }
    }
}

enum Observation {
    Mirror(AccountWatch),
    Settlement(CommitWatch),
    Snapshot,
}

/// Fixture cells contain only their header; compare its identity, layout, and both markers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct Mark {
    value: u64,
    revision: u64,
}

impl Mark {
    fn from_account(account: &Account, id: CellId, owner: Pubkey) -> Result<Self> {
        ensure!(
            account.owner == owner,
            "expected owner {owner}, observed {}",
            account.owner
        );
        let header = pool::header(account, id)?;
        Ok(Self {
            value: header.value,
            revision: header.revision,
        })
    }

    fn increment(self, amount: u64) -> Result<Self> {
        Ok(Self {
            value: self.value.checked_add(amount).context("cell value overflow")?,
            revision: self.revision.checked_add(1).context("cell revision overflow")?,
        })
    }

    fn check(self, account: &Account, id: CellId, owner: Pubkey) -> Result<()> {
        let actual = Self::from_account(account, id, owner)?;
        ensure!(actual == self, "expected {self:?}, observed {actual:?}");
        Ok(())
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
struct Cycle {
    recipe: Recipe,
    step: Step,
    base: Mark,
    er: Mark,
    counter: Mark,
    lamports: u64,
    pending: Option<Pending>,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
struct Checkpoint {
    counter: Option<Mark>,
    cycle: Option<Cycle>,
}

struct Lane {
    id: CellId,
    key: Pubkey,
    counter: CellId,
    counter_key: Pubkey,
    path: PathBuf,
    state: Checkpoint,
}

impl Lane {
    fn open(pool: &Pool, id: CellId, counter: CellId) -> Result<Self> {
        let key = REDLINE.pda(id).0;
        let path = pool.path().with_file_name(format!("lifecycle-{key}.json"));
        let state = match fs::read(&path) {
            Ok(data) => {
                json::from_slice(&data).with_context(|| format!("reading {}", path.display()))?
            }
            Err(error) if error.kind() == ErrorKind::NotFound => Checkpoint::default(),
            Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
        };
        Ok(Self {
            id,
            key,
            counter,
            counter_key: REDLINE.pda(counter).0,
            path,
            state,
        })
    }

    fn checkpoint(&mut self, state: Checkpoint) -> Result<()> {
        pool::save(&self.path, &state)
            .with_context(|| format!("checkpoint for lifecycle cell {}", self.key))?;
        self.state = state;
        Ok(())
    }

    async fn start(&mut self, session: &Session, recipe: Recipe, trace: &mut Trace) -> Result<()> {
        let account = session
            .base
            .api()
            .get_account(&self.key)
            .await?
            .context("missing lifecycle cell")?;
        let base = Mark::from_account(&account, self.id, REDLINE.id())?;
        let counter = self.read_counter(session).await?;
        if let Some(expected) = self.state.counter {
            ensure!(
                counter == expected,
                "expected action counter {expected:?}, observed {counter:?}"
            );
        }
        trace.chain = Chain::Er;
        session
            .er
            .api()
            .await_account(&self.key, |image| base.check(image, self.id, REDLINE.id()))
            .await?;
        session
            .er
            .api()
            .await_delegation(
                &self.key,
                false,
                "new cycle starts with a base-owned mirror",
            )
            .await?;
        let cycle = Cycle {
            recipe,
            step: Step::MirrorBefore,
            base,
            er: base,
            counter,
            lamports: account.lamports,
            pending: None,
        };
        trace.phase = "lifecycle_checkpoint";
        self.checkpoint(Checkpoint { cycle: Some(cycle), ..self.state })
    }

    async fn read_counter(&self, session: &Session) -> Result<Mark> {
        let account = session
            .base
            .api()
            .get_account(&self.counter_key)
            .await?
            .with_context(|| format!("missing post-commit counter {}", self.counter_key))?;
        Mark::from_account(&account, self.counter, REDLINE.id())
            .with_context(|| format!("post-commit counter {}", self.counter_key))
    }

    async fn check_counter(&self, session: &Session, expected: Mark) -> Result<()> {
        let actual = self.read_counter(session).await?;
        ensure!(
            actual == expected,
            "post-commit counter {}: expected {expected:?}, observed {actual:?}",
            self.counter_key,
        );
        Ok(())
    }

    fn instructions(&self, session: &Session, cycle: Cycle, event: Event) -> Vec<Instruction> {
        let identity = session.binding.er;
        let payer = session.binding.payer;
        let instruction = match event {
            Event::Mirror | Event::Write => {
                let mark = if matches!(event, Event::Mirror) { cycle.base } else { cycle.er };
                REDLINE
                    .batch()
                    .nonce(mark.revision)
                    .add(&[self.key], WRITE_INCREMENT as i64)
                    .build()
            }
            Event::Delegate { action: true } => {
                REDLINE.delegate_with_increment(payer, self.id, identity, u32::MAX)
            }
            Event::Delegate { action: false } => {
                REDLINE.delegate(payer, self.id, Some(identity), u32::MAX)
            }
            Event::Request => REDLINE.request_undelegation(payer, self.id),
            Event::Settle { mode, action } => {
                let payer = session.binding.er_payer;
                let mut commit = Commit::new(mode, &[self.key]);
                if action {
                    let action = REDLINE
                        .batch()
                        .add(&[self.counter_key], 1)
                        .action(self.key, DELEGATION_PROGRAM_ID);
                    commit.after_commit.push(Action::new(payer, action, 100_000));
                }
                let mut bundle = IntentBundle::new(payer);
                bundle.validator = Some(identity);
                bundle.commits.push(commit);
                REDLINE.batch().nonce(cycle.er.revision).intents(bundle).build()
            }
        };
        if matches!(event, Event::Delegate { .. } | Event::Request) {
            // Identical base instructions must not deduplicate across cycles sharing a blockhash.
            return vec![instruction, REDLINE.batch().nonce(cycle.base.revision).build()];
        }
        vec![instruction]
    }

    async fn check_before(&self, session: &Session, cycle: Cycle, event: Event) -> Result<()> {
        let base = session
            .base
            .api()
            .get_account(&self.key)
            .await?
            .context("missing lifecycle cell")?;
        let owner = if matches!(event, Event::Mirror | Event::Delegate { .. }) {
            REDLINE.id()
        } else {
            DELEGATION_PROGRAM_ID
        };
        cycle.base.check(&base, self.id, owner)?;
        if matches!(event, Event::Settle { .. } | Event::Request) {
            ensure!(
                cycle.er != cycle.base,
                "expected an ER-only revision before settlement"
            );
        }
        if matches!(event, Event::Request) {
            let request = undelegation_request_pda(&self.key);
            ensure!(
                session.base.api().get_account(&request).await?.is_none(),
                "old undelegation request {request} still exists"
            );
        }
        Ok(())
    }

    async fn submit(
        &mut self,
        session: &Session,
        mut cycle: Cycle,
        event: Event,
        trace: &mut Trace,
    ) -> Result<(Signature, Observation)> {
        let sender = session.sender(event.chain());
        let mut failure = None;
        if let Some(pending) = cycle.pending {
            trace.signature = Some(pending.signature);
            trace.phase = "reconcile_transaction";
            match pending.outcome(sender.api()).await? {
                PendingOutcome::Confirmed => return Ok((pending.signature, Observation::Snapshot)),
                PendingOutcome::Expired => {}
                PendingOutcome::Failed(error) => failure = Some(error),
            }
        }
        trace.phase = event.name();
        trace.chain = Chain::Base;
        self.check_before(session, cycle, event).await.context(Code::CheckFailed)?;
        if cycle.pending.is_some() {
            // Even when replacing a failed or expired transaction, require the old pre-state.
            trace.chain = Chain::Er;
            let image = session
                .er
                .api()
                .get_account(&self.key)
                .await?
                .context("missing ER cell during recovery")?;
            cycle.er.check(&image, self.id, REDLINE.id()).context(Code::CheckFailed)?;
            trace.chain = Chain::Base;
            self.check_counter(session, cycle.counter).await.context(Code::CheckFailed)?;
        }
        trace.chain = Chain::Er;
        let observation = match event {
            Event::Mirror => {
                Observation::Mirror(session.er.api().watch_accounts(&[self.key]).await?)
            }
            Event::Settle { .. } => Observation::Settlement(
                CommitWatch::new(
                    session.er.api(),
                    &session.binding.er,
                    &session.binding.er_payer,
                )
                .await?,
            ),
            _ => Observation::Snapshot,
        };
        trace.chain = event.chain();
        let tx = sender.prepare(&self.instructions(session, cycle, event)).await?;
        let pending = Pending::new(self.key, &tx);
        if cycle.pending.is_some_and(|previous| previous.signature == pending.signature) {
            if let Some(error) = failure {
                return Err(anyhow::Error::from(error)
                    .context("cannot retry the failed signature until the blockhash changes"));
            }
            return Err(
                anyhow!("RPC returned the same expired blockhash").context(Code::UnknownOutcome)
            );
        }
        trace.signature = Some(pending.signature);
        cycle.pending = Some(pending);
        self.checkpoint(Checkpoint { cycle: Some(cycle), ..self.state })?;
        Ok((pool::send(sender, &tx).await??, observation))
    }

    async fn step(
        &mut self,
        session: &Session,
        mut cycle: Cycle,
        event: Event,
        trace: &mut Trace,
    ) -> Result<()> {
        let (signature, mut observation) = self.submit(session, cycle, event, trace).await?;
        if let Event::Settle { mode, .. } = event {
            trace.chain = Chain::Er;
            trace.phase = "settlement_receipt";
            let receipt = match observation {
                Observation::Settlement(watch) => watch.receipt(&signature).await?,
                _ => fetch_commit_receipt(session.er.api(), &signature).await?,
            };
            trace.signature = Some(receipt.signature);
            check_receipt(
                &receipt,
                self.key,
                matches!(mode, SettlementMode::Undelegate),
            )?;
            trace.phase = "settlement_base_confirmation";
            trace.chain = Chain::Base;
            receipt.confirm(session.base.api()).await?;
            observation = Observation::Snapshot;
        }
        trace.phase = event.name();
        self.verify(session, &mut cycle, event, observation, trace)
            .await
            .context(Code::CheckFailed)?;

        trace.phase = "lifecycle_checkpoint";
        self.checkpoint(Checkpoint {
            counter: Some(cycle.counter),
            cycle: cycle.step.next(cycle.recipe).map(|step| Cycle { step, pending: None, ..cycle }),
        })
    }

    async fn verify(
        &self,
        session: &Session,
        cycle: &mut Cycle,
        event: Event,
        observation: Observation,
        trace: &mut Trace,
    ) -> Result<()> {
        let base = session.base.api();
        let er = session.er.api();
        let id = self.id;
        let key = self.key;
        let program = REDLINE.id();
        let dlp = DELEGATION_PROGRAM_ID;
        match event {
            Event::Mirror => {
                trace.chain = Chain::Base;
                let expected = cycle.base.increment(WRITE_INCREMENT)?;
                base.await_account(&key, |account| expected.check(account, id, program)).await?;
                trace.chain = Chain::Er;
                if let Observation::Mirror(mut watch) = observation {
                    let observed =
                        watched_image(&mut watch, |account| expected.check(account, id, program))
                            .await;
                    observed
                        .with_context(|| format!("last ER watch slot: {:?}", watch.last_slot()))?;
                } else {
                    // Recovery has no pre-write watch. Re-establish state, not a measured event.
                    er.await_account(&key, |account| expected.check(account, id, program)).await?;
                }
                er.await_delegation(&key, false, "mirror is not delegated").await?;
                cycle.base = expected;
                cycle.er = expected;
            }
            Event::Delegate { action } => {
                trace.chain = Chain::Base;
                base.await_account(&key, |account| cycle.base.check(account, id, dlp)).await?;
                trace.chain = Chain::Er;
                er.await_delegation(&key, true, "new delegation visible on ER").await?;
                let expected = if action { cycle.base.increment(1)? } else { cycle.base };
                er.await_account(&key, |account| expected.check(account, id, program)).await?;
                cycle.er = expected;
            }
            Event::Write => {
                trace.chain = Chain::Er;
                let expected = cycle.er.increment(WRITE_INCREMENT)?;
                er.await_account(&key, |account| expected.check(account, id, program)).await?;
                trace.chain = Chain::Base;
                let snapshot =
                    base.get_account(&key).await?.context("missing delegated base cell")?;
                cycle
                    .base
                    .check(&snapshot, id, dlp)
                    .context("ER-only write changed base before settlement")?;
                cycle.er = expected;
            }
            Event::Settle {
                mode: SettlementMode::Commit,
                action,
            } => {
                trace.chain = Chain::Base;
                base.await_account(&key, |account| cycle.er.check(account, id, dlp)).await?;
                trace.chain = Chain::Er;
                er.await_delegation(&key, true, "regular commit keeps delegation").await?;
                if action {
                    trace.chain = Chain::Base;
                    let expected = cycle.counter.increment(1)?;
                    // The receipt's base transactions are already confirmed.
                    self.check_counter(session, expected).await?;
                    cycle.counter = expected;
                }
                cycle.base = cycle.er;
            }
            Event::Settle {
                mode: SettlementMode::Undelegate, ..
            }
            | Event::Request => {
                trace.chain = Chain::Base;
                let request = undelegation_request_pda(&key);
                base.await_accounts(
                    &[key, request],
                    "ownership return and request cleanup",
                    |images| {
                        let account = images[0].as_ref().context("released cell absent")?;
                        cycle.er.check(account, id, program)?;
                        ensure!(
                            account.lamports == cycle.lamports,
                            "released cell lamports differ: expected {}, observed {}",
                            cycle.lamports,
                            account.lamports
                        );
                        ensure!(images[1].is_none(), "undelegation request still exists");
                        Ok(())
                    },
                )
                .await?;
                cycle.base = cycle.er;
            }
        }
        if matches!(cycle.step, Step::MirrorAfter) {
            trace.chain = Chain::Base;
            self.check_counter(session, cycle.counter).await?;
        }
        Ok(())
    }

    fn unfinished(&self) -> Option<Unfinished> {
        let cycle = self.state.cycle?;
        Some(Unfinished {
            account: self.key,
            step: cycle.step,
            chain: cycle.step.event(cycle.recipe).chain(),
            signature: cycle.pending.map(|entry| entry.signature),
        })
    }
}

#[serde_as]
#[derive(Serialize)]
pub(crate) struct Unfinished {
    #[serde_as(as = "DisplayFromStr")]
    pub(crate) account: Pubkey,
    step: Step,
    chain: Chain,
    #[serde_as(as = "Option<DisplayFromStr>")]
    signature: Option<Signature>,
}

impl fmt::Display for Unfinished {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "unfinished lifecycle {}: {:?} ({:?})",
            self.account, self.step, self.chain
        )?;
        if let Some(signature) = self.signature {
            write!(f, " signature {signature}")?;
        }
        Ok(())
    }
}

pub(crate) fn unfinished(pool: &Pool) -> Result<Vec<Unfinished>> {
    pool.lifecycle_ids()
        .map(|(id, counter)| Lane::open(pool, id, counter).map(|lane| lane.unfinished()))
        .filter_map(Result::transpose)
        .collect()
}

struct Trace {
    phase: &'static str,
    chain: Chain,
    signature: Option<Signature>,
}

impl Trace {
    fn failure(&self, account: Pubkey, error: &anyhow::Error) -> Failure {
        Failure::new(
            Stage::new(self.phase, Some(self.chain), Some(account)),
            self.signature,
            error,
        )
    }
}

#[derive(Default, Serialize)]
struct Events {
    started: u64,
    verified: u64,
    failed: u64,
    verified_per_second: f64,
}

#[derive(Default)]
struct Tallies {
    completed: u64,
    events: BTreeMap<&'static str, Events>,
    failures: Vec<Failure>,
}

#[derive(Serialize)]
pub(crate) struct Traffic {
    #[serde(flatten)]
    window: Window,
    completed: u64,
    events: BTreeMap<&'static str, Events>,
}

impl fmt::Display for Traffic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "{} cycles admitted, {} completed, {}",
            self.window.admitted, self.completed, self.window,
        )?;
        for (event, count) in &self.events {
            writeln!(
                f,
                "{event}: {} verified, {} failed ({:.2}/s)",
                count.verified, count.failed, count.verified_per_second
            )?;
        }
        Ok(())
    }
}

async fn cycle(
    lane: &mut Lane,
    session: &Session,
    tallies: Option<&RefCell<Tallies>>,
) -> std::result::Result<(), (Trace, Error)> {
    while let Some(state) = lane.state.cycle {
        let event = state.step.event(state.recipe);
        if let Some(tallies) = tallies {
            tallies.borrow_mut().events.entry(event.name()).or_default().started += 1;
        }
        let mut trace = Trace {
            phase: event.name(),
            chain: event.chain(),
            signature: None,
        };
        let result = lane.step(session, state, event, &mut trace).await;
        if let Some(tallies) = tallies {
            let mut tallies = tallies.borrow_mut();
            let count = tallies.events.entry(event.name()).or_default();
            if result.is_ok() {
                count.verified += 1;
            } else {
                count.failed += 1;
            }
        }
        if let Err(error) = result {
            return Err((trace, error));
        }
    }
    Ok(())
}

pub(crate) async fn run(
    session: &Session,
    pool: &mut Pool,
    options: &LoadOptions,
    stop: &watch::Receiver<bool>,
    report: &mut Report,
) -> Result<()> {
    let mut lanes = pool
        .lifecycle_ids()
        .map(|(id, counter)| Lane::open(pool, id, counter))
        .collect::<Result<Vec<_>>>()?;
    if lanes.is_empty() {
        return Err(anyhow!("no lifecycle cells; use prepare --lifecycle-cells")
            .context(Code::SetupRequired));
    }
    let recover = async {
        pool.reconcile(session, report).await?;
        report.stage("recover_lifecycle", None, None);
        let mut failed = false;
        for lane in &mut lanes {
            if let Err((trace, error)) = cycle(lane, session, None).await {
                report.add_failures([trace.failure(lane.key, &error)]);
                failed = true;
            }
        }
        if failed {
            return Ok(false);
        }
        pool.require(session, Role::Lifecycle, report).await?;
        Ok(true)
    };
    let recovered = cancellable(stop, recover).await;
    if !matches!(recovered, Ok(Some(true))) {
        report.unfinished = lanes.iter().filter_map(Lane::unfinished).collect();
    }
    if recovered? != Some(true) {
        return Ok(());
    }

    let limit = options.limit()?;
    let rate = options.rate(NonZeroU32::MIN);
    let concurrency = NonZeroUsize::new(options.concurrency.get().min(lanes.len()))
        .context("no lifecycle cells")?;
    let available = RefCell::new(lanes.iter_mut().collect::<VecDeque<_>>());
    let tallies = RefCell::new(Tallies::default());
    report.stage("lifecycle", None, None);
    let window = runner::execute(limit, rate, concurrency, stop.clone(), |index| {
        if !tallies.borrow().failures.is_empty() {
            return None;
        }
        let lane = available.borrow_mut().pop_front()?;
        let (tallies, available) = (&tallies, &available);
        Some(async move {
            let mut trace = Trace {
                phase: "cycle_baseline",
                chain: Chain::Base,
                signature: None,
            };
            let result = match lane.start(session, Recipe::at(index - 1), &mut trace).await {
                Ok(()) => cycle(lane, session, Some(tallies)).await,
                Err(error) => Err((trace, error)),
            };
            let mut tallies = tallies.borrow_mut();
            match result {
                Ok(()) => tallies.completed += 1,
                Err((trace, error)) => tallies.failures.push(trace.failure(lane.key, &error)),
            }
            available.borrow_mut().push_back(lane);
        })
    })
    .await;
    drop(available);
    let seconds = (window.generation + window.drain).as_secs_f64();
    let Tallies { completed, mut events, failures } = tallies.into_inner();
    for count in events.values_mut() {
        count.verified_per_second = count.verified as f64 / seconds;
    }
    let result = check_window(&window, *stop.borrow(), None, report);
    report.lifecycle = Some(Traffic {
        window: Window::new(limit, rate, concurrency, window),
        completed,
        events,
    });
    report.add_failures(failures);
    report.unfinished = lanes.iter().filter_map(Lane::unfinished).collect();
    result
}
