use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    fs,
    path::Path,
    rc::Rc,
    time::Duration,
};

use anyhow::{ensure, Context};
use pubkey::Pubkey;
use redsuite_core::{
    api::transaction_meta,
    programs::{CellHeader, REDLINE},
    redline::{causal, Accounts},
    topology::{RestartConfig, RestartOutcome},
    wait, Api, BaseCtx, ChainCtx, ErCtx, Result, Scenario, TxSender,
};
use signature::Signature;
use tokio::{sync::watch, task::JoinSet, time};
use tracing::debug;

use crate::ACCOUNT_SPACE;

const PREP_PAYER_LAMPORTS: u64 = 4_000_000_000;
const READY_TIMEOUT: Duration = Duration::from_secs(120);
const SUPERBLOCK_POLL: Duration = Duration::from_millis(250);
const LANE_BACKOFF: Duration = Duration::from_millis(100);
const HASH_ITERS: u32 = 1;
const SIGKILL: i32 = 9;
const SUPERBLOCKS: &str = "engine_ledger_active_superblock_id";
const ACCOUNTSDB_SNAPSHOT_FILE: &str = "accountsdb.tar.zst";
const LANES: usize = 8;
const FILL: usize = 128;
const SCENARIO_TIMEOUT: Duration = Duration::from_secs(110);
const RESUME_TIMEOUT: Duration = Duration::from_secs(60);

/// Shutdown modes with distinct durability expectations for the per-lane confirmed tail.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    Graceful,
    Sigkill,
}

impl Mode {
    fn label(self) -> &'static str {
        match self {
            Mode::Graceful => "graceful",
            Mode::Sigkill => "sigkill",
        }
    }

    fn hard_kill(self) -> bool {
        matches!(self, Mode::Sigkill)
    }

    fn restart_config(self) -> RestartConfig {
        RestartConfig {
            hard_kill: self.hard_kill(),
            ready_timeout: READY_TIMEOUT,
            ..Default::default()
        }
    }
}

struct Phase {
    name: &'static str,
    started: time::Instant,
}

impl Phase {
    fn start(name: &'static str) -> Self {
        Self {
            name,
            started: time::Instant::now(),
        }
    }
}

/// Submission knowledge; transport interruption is unresolved until recovered history is queried.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Outcome {
    Unresolved,
    Confirmed,
    Failed,
    Dropped,
}

/// Per-lane write identity used to reconstruct the latest retained account value.
struct Record {
    id: u64,
    lane: usize,
    signature: Signature,
    outcome: Outcome,
}

async fn superblocks(er: &ErCtx) -> Result<u64> {
    Ok(er.scrape_metrics().await?.get(SUPERBLOCKS).unwrap_or(0.0) as u64)
}

fn archived_snapshots(storage_dir: &Path) -> Result<usize> {
    let mut count = 0;
    for entry in fs::read_dir(storage_dir)? {
        let entry = entry?;
        if entry.file_name().to_str().is_some_and(|name| name.starts_with("superblock-"))
            && entry.path().join(ACCOUNTSDB_SNAPSHOT_FILE).is_file()
        {
            count += 1;
        }
    }
    Ok(count)
}

/// Shared admission gate and submission journal for one set of concurrent writers.
struct LaneState {
    admit: Cell<bool>,
    stop: watch::Sender<bool>,
    records: RefCell<Vec<Record>>,
    next_id: Rc<Cell<u64>>,
    api: Api,
}

impl LaneState {
    async fn run(self: Rc<Self>, lane: usize, account: Pubkey, sender: TxSender) {
        while self.admit.get() {
            if self.send(lane, account, &sender).await.is_err() {
                time::sleep(LANE_BACKOFF).await;
            }
        }
    }

    /// Journals the signature before delivery so a shutdown-raced send can be resolved afterward.
    async fn send(&self, lane: usize, account: Pubkey, sender: &TxSender) -> Result<()> {
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let ix = REDLINE.hash(id, causal::HASH_INIT.to_bytes(), HASH_ITERS, &[account]);
        let tx = sender.prepare(&[ix]).await?;
        let signature = tx.signatures[0];
        let index = {
            let mut records = self.records.borrow_mut();
            let index = records.len();
            records.push(Record {
                id,
                lane,
                signature,
                outcome: Outcome::Unresolved,
            });
            index
        };
        let outcome = match sender.submit_prepared(&tx).await {
            Err(_) => Outcome::Unresolved,
            Ok(_) => await_status(&self.api, &signature, &self.stop).await,
        };
        self.records.borrow_mut()[index].outcome = outcome;
        Ok(())
    }
}

/// Owned writer tasks with separate stop-admitting and interrupt-confirmation controls.
struct Lanes {
    state: Rc<LaneState>,
    tasks: JoinSet<()>,
}

impl Lanes {
    fn start(api: Api, senders: &[TxSender], pool: &[Pubkey], next_id: Rc<Cell<u64>>) -> Self {
        let state = Rc::new(LaneState {
            api,
            next_id,
            admit: Cell::new(true),
            stop: watch::channel(false).0,
            records: RefCell::new(Vec::new()),
        });
        let mut tasks = JoinSet::new();
        for (lane, sender) in senders.iter().enumerate() {
            tasks.spawn_local(state.clone().run(lane, pool[lane], sender.clone()));
        }
        Self { state, tasks }
    }

    /// Stops admission and releases in-flight confirmation waits before shutting down the ER.
    fn halt(&self) {
        self.state.admit.set(false);
        self.state.stop.send_replace(true);
    }

    fn confirmed(&self) -> usize {
        self.state
            .records
            .borrow()
            .iter()
            .filter(|r| r.outcome == Outcome::Confirmed)
            .count()
    }

    /// Stops admission but lets current confirmations finish before collecting the journal.
    async fn drain(self) -> Vec<Record> {
        self.state.admit.set(false);
        self.tasks.join_all().await;
        self.state.records.take()
    }
}

/// Retains interrupted/transport-failed confirmation as unresolved, not as
/// execution failure or loss.
async fn await_status(api: &Api, signature: &Signature, stop: &watch::Sender<bool>) -> Outcome {
    let mut stopped = stop.subscribe();
    if *stopped.borrow() {
        return Outcome::Unresolved;
    }
    tokio::select! {
        _ = stopped.changed() => Outcome::Unresolved,
        outcome = api.try_confirm(signature) => match outcome {
            Ok(Ok(())) => Outcome::Confirmed,
            Ok(Err(_)) => Outcome::Failed,
            Err(_) => Outcome::Unresolved,
        }
    }
}

/// Resolves transport-ambiguous submissions against the recovered ledger, not send acknowledgments.
async fn resolve(api: &Api, records: &mut [Record]) -> Result<()> {
    for record in records.iter_mut() {
        if record.outcome != Outcome::Unresolved {
            continue;
        }
        record.outcome = match api.get_transaction(&record.signature).await? {
            Some(tx) if transaction_meta(&tx)?.err.is_none() => Outcome::Confirmed,
            Some(_) => Outcome::Failed,
            None => Outcome::Dropped,
        };
    }
    Ok(())
}

/// Requires each lane's account to contain its latest retained successful write.
async fn check_state(er: &ErCtx, pool: &[Pubkey], records: &[Record]) -> Result<()> {
    let mut expected = vec![None; pool.len()];
    for record in records.iter().filter(|record| record.outcome == Outcome::Confirmed) {
        let id = &mut expected[record.lane];
        *id = Some(id.unwrap_or(0).max(record.id));
    }
    for (pda, expected_id) in pool.iter().zip(expected) {
        let Some(expected_id) = expected_id else {
            continue;
        };
        let account = er
            .account(pda)
            .await?
            .with_context(|| format!("account {pda} missing on the ER"))?;
        let on_chain = CellHeader::written_id(&account.data)
            .with_context(|| format!("account {pda} data too short"))?;
        ensure!(on_chain == expected_id);
    }
    Ok(())
}

/// Allows only per-lane tail loss after SIGKILL; graceful shutdown may lose no confirmed record.
async fn settle_after_restart(api: &Api, mode: Mode, records: &mut [Record]) -> Result<()> {
    let mut per_lane: BTreeMap<usize, Vec<&mut Record>> = BTreeMap::new();
    for record in records.iter_mut().filter(|record| record.outcome == Outcome::Confirmed) {
        per_lane.entry(record.lane).or_default().push(record);
    }
    for mut lane in per_lane.into_values() {
        lane.sort_by_key(|record| record.id);
        let mut recovered = false;
        for record in lane.into_iter().rev() {
            let tx = api.get_transaction(&record.signature).await?;
            // A crash may lose a lane's tail, but never a hole before recovered history.
            if tx.is_none() && mode.hard_kill() && !recovered {
                record.outcome = Outcome::Dropped;
                continue;
            }
            let tx = tx.with_context(|| {
                format!(
                    "confirmed transaction {} missing after restart",
                    record.signature
                )
            })?;
            ensure!(
                transaction_meta(&tx)?.err.is_none(),
                "confirmed transaction {} failed after restart",
                record.signature
            );
            recovered = true;
        }
    }
    Ok(())
}

fn check_exit(mode: Mode, outcome: &RestartOutcome) -> Result<()> {
    match mode {
        Mode::Graceful => {
            ensure!(!outcome.needed_sigkill);
            ensure!(outcome.exit_code == Some(0));
        }
        Mode::Sigkill => {
            ensure!(outcome.exit_signal == Some(SIGKILL));
        }
    }
    if let (Some(before), Some(after)) = (outcome.slot_before, outcome.slot_after) {
        ensure!(after >= before / 2);
    }
    Ok(())
}

/// Crosses a checkpoint under load, checks recovery, then checks a second
/// restart after new progress.
async fn run_mode(base: &BaseCtx, er: &ErCtx, mode: Mode, phase: &mut Phase) -> Result<()> {
    let prep_payers = base.funded_payers(LANES, PREP_PAYER_LAMPORTS).await?;

    let storage_dir = er.storage_dir().await?;

    let pool = {
        let pool = Accounts::new(ACCOUNT_SPACE, er.identity())
            .init_batched(base, &prep_payers, LANES, true)
            .await?;
        er.await_clones(&pool, ACCOUNT_SPACE as usize).await?;
        pool
    };
    let senders: Vec<TxSender> =
        prep_payers.into_iter().map(|payer| er.sender(Rc::new(payer))).collect();
    let next_id = Rc::new(Cell::new(1u64));

    *phase = Phase::start("fill until archived snapshot");
    let lanes = fill(er, &storage_dir, &senders, &pool, next_id.clone()).await?;

    *phase = Phase::start("first restart");
    lanes.halt();
    let first = er.restart(mode.restart_config()).await?;
    check_exit(mode, &first)?;
    *phase = Phase::start("drain initial writers");
    let mut records = lanes.drain().await;
    ensure!(records.iter().any(|record| record.outcome == Outcome::Confirmed));

    *phase = Phase::start("verify first recovery");
    let api = er.api().clone();
    // Restart readiness follows ledger recovery; absent submissions were not retained.
    resolve(&api, &mut records).await?;
    settle_after_restart(&api, mode, &mut records).await?;
    check_state(er, &pool, &records).await?;
    debug!(
        case = mode.label(),
        slot_before = first.slot_before,
        slot_after = first.slot_after,
        "ledger and state verified after first restart"
    );

    *phase = Phase::start("wait for superblock under resumed load");
    let superblocks_before = superblocks(er).await?;
    let resumed = Lanes::start(api.clone(), &senders, &pool, next_id.clone());
    wait::retry_every(
        "resumed load crossing a superblock boundary",
        RESUME_TIMEOUT,
        SUPERBLOCK_POLL,
        async || {
            ensure!(superblocks(er).await? > superblocks_before);
            Ok(())
        },
    )
    .await?;
    *phase = Phase::start("drain resumed writers");
    let mut resumed_records = resumed.drain().await;
    *phase = Phase::start("verify resumed writes");
    resolve(&api, &mut resumed_records).await?;
    ensure!(!resumed_records.is_empty());
    ensure!(resumed_records.iter().all(|record| record.outcome == Outcome::Confirmed));
    records.extend(resumed_records);
    check_state(er, &pool, &records).await?;

    *phase = Phase::start("second restart");
    let second = er.restart(mode.restart_config()).await?;
    check_exit(mode, &second)?;
    *phase = Phase::start("verify second recovery");
    settle_after_restart(&api, mode, &mut records).await?;
    check_state(er, &pool, &records).await
}

/// Checks shutdown outcomes, recovered state, and resumed progress in graceful and SIGKILL modes.
pub struct RestartUnderLoad {
    base: Rc<BaseCtx>,
    er: ErCtx,
}

impl Scenario for RestartUnderLoad {
    async fn setup(base: Rc<BaseCtx>, er: ErCtx, _: ()) -> Result<Self> {
        Ok(Self { base, er })
    }

    /// Applies mode-specific durability expectations within one overall scenario deadline.
    async fn run(self) -> Result<()> {
        let deadline = time::Instant::now() + SCENARIO_TIMEOUT;
        for mode in [Mode::Graceful, Mode::Sigkill] {
            let mut phase = Phase::start("prepare accounts");
            let run = run_mode(&self.base, &self.er, mode, &mut phase);
            time::timeout_at(deadline, run)
                .await
                .with_context(|| {
                    format!(
                        "restart under load exceeded its {}-second budget",
                        SCENARIO_TIMEOUT.as_secs()
                    )
                })
                .and_then(|result| result)
                .with_context(|| {
                    format!(
                        "{}: {} (elapsed {:.1?}, ER pid {})",
                        mode.label(),
                        phase.name,
                        phase.started.elapsed(),
                        self.er.pid(),
                    )
                })?;
        }
        Ok(())
    }
}

/// Keeps writers active after enough confirmations and an archived superblock establish real load.
async fn fill(
    er: &ErCtx,
    storage_dir: &Path,
    senders: &[TxSender],
    pool: &[Pubkey],
    next_id: Rc<Cell<u64>>,
) -> Result<Lanes> {
    let superblocks_at_boot = superblocks(er).await?;
    let snapshots_at_boot = archived_snapshots(storage_dir)?;
    let lanes = Lanes::start(er.api().clone(), senders, pool, next_id);
    wait::retry_every(
        &format!(
            "fill of {} confirmed transactions and a sealed \
             superblock with its archived snapshot",
            FILL
        ),
        RESUME_TIMEOUT * 4,
        SUPERBLOCK_POLL,
        async || {
            ensure!(
                lanes.confirmed() >= FILL
                    && superblocks(er).await? > superblocks_at_boot
                    && archived_snapshots(storage_dir)? > snapshots_at_boot
            );
            Ok(())
        },
    )
    .await?;
    Ok(lanes)
}
