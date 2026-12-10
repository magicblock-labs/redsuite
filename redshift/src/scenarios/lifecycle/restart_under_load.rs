use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    fs,
    path::Path,
    rc::Rc,
    time::Duration,
};

use anyhow::{ensure, Context};
use ledger::testkit::{inspect_published, PublishedLedger};
use pubkey::Pubkey;
use redsuite_core::{
    api::transaction_meta,
    programs::{CellHeader, REDLINE},
    redline::{causal, Accounts},
    topology::{RestartConfig, RestartOutcome},
    wait, Api, BaseCtx, ChainCtx, ErCtx, Result, Scenario, TxSender,
};
use signature::Signature;
use tokio::{task::JoinSet, time};
use tracing::{debug, warn};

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

/// What the live client knew about the execution before stopping.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Outcome {
    Unresolved,
    Confirmed,
    Failed,
}

/// Per-lane write identity used to reconstruct the latest retained account value.
struct Record {
    id: u64,
    lane: usize,
    signature: Signature,
    outcome: Outcome,
    published: Option<ObservedHistory>,
}

/// A later seal cannot retroactively publish the index or execution records
/// that were already missing after an earlier crash.
#[derive(Clone, Copy)]
struct ObservedHistory {
    execution: Option<bool>,
    indexed: bool,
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

    /// Journals before delivery so even interrupted sends can be matched to the ledger.
    async fn send(&self, lane: usize, account: Pubkey, sender: &TxSender) -> Result<()> {
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let ix = REDLINE.hash(id, causal::HASH_INIT.to_bytes(), HASH_ITERS, &[account]);
        let tx = sender.prepare(&[ix]).await?;
        if !self.admit.get() {
            return Ok(());
        }
        let signature = tx.signatures[0];
        let index = {
            let mut records = self.records.borrow_mut();
            let index = records.len();
            records.push(Record {
                id,
                lane,
                signature,
                outcome: Outcome::Unresolved,
                published: None,
            });
            index
        };
        let outcome = match sender.submit_prepared(&tx).await {
            Err(_) => Outcome::Unresolved,
            Ok(_) => match self.api.try_confirm(&signature).await {
                Ok(Ok(())) => Outcome::Confirmed,
                Ok(Err(_)) => Outcome::Failed,
                Err(_) => Outcome::Unresolved,
            },
        };
        self.records.borrow_mut()[index].outcome = outcome;
        Ok(())
    }
}

/// Owns the writers and the journal for one stretch of live traffic.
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
            records: RefCell::new(Vec::new()),
        });
        let mut tasks = JoinSet::new();
        for (lane, sender) in senders.iter().enumerate() {
            tasks.spawn_local(state.clone().run(lane, pool[lane], sender.clone()));
        }
        Self { state, tasks }
    }

    /// Drops the client waits, not the work already accepted by the server.
    fn interrupt(mut self) -> Self {
        self.tasks.abort_all();
        self
    }

    fn confirmed(&self) -> usize {
        self.state
            .records
            .borrow()
            .iter()
            .filter(|r| r.outcome == Outcome::Confirmed)
            .count()
    }

    async fn finish(mut self) -> Result<Vec<Record>> {
        self.state.admit.set(false);
        while let Some(result) = self.tasks.join_next().await {
            match result {
                Ok(()) => {}
                Err(error) if error.is_cancelled() => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(self.state.records.take())
    }
}

async fn written_id(er: &ErCtx, key: &Pubkey) -> Result<u64> {
    let account = er
        .account(key)
        .await?
        .with_context(|| format!("account {key} missing on the ER"))?;
    CellHeader::written_id(&account.data).with_context(|| format!("account {key} data too short"))
}

async fn restart(
    er: &ErCtx,
    mode: Mode,
    records: &[Record],
) -> Result<(RestartOutcome, PublishedLedger)> {
    let cut = Rc::new(Cell::new(None));
    let captured = cut.clone();
    let signatures = records.iter().map(|record| record.signature).collect();
    let outcome = er
        .restart(RestartConfig {
            before_start: Box::new(move |params| {
                let path = &params.engine.ledger.directory;
                let ledger = inspect_published(path, &signatures)
                    .with_context(|| format!("inspecting stopped ledger at {}", path.display()))?;
                captured.set(Some(ledger));
                Ok(())
            }),
            ..mode.restart_config()
        })
        .await?;
    Ok((
        outcome,
        cut.take().context("restart did not inspect the stopped ledger")?,
    ))
}

#[derive(Debug)]
struct Write {
    id: u64,
    signature: Signature,
    superblock: u64,
}

struct ExpectedLane {
    initial: u64,
    last_success: Option<Write>,
    uncertain: Vec<Write>,
}

/// Account recovery is checked against the published data, not the RPC index.
async fn check_recovery(
    er: &ErCtx,
    pool: &[Pubkey],
    initial: &[u64],
    mode: Mode,
    records: &mut Vec<Record>,
    cut: PublishedLedger,
) -> Result<()> {
    let mut journal: HashMap<_, _> =
        records.iter_mut().map(|record| (record.signature, record)).collect();
    let mut expected: Vec<_> = initial
        .iter()
        .map(|&initial| ExpectedLane {
            initial,
            last_success: None,
            uncertain: Vec::new(),
        })
        .collect();
    let mut history = Vec::new();
    for transaction in cut.transactions {
        let signature = transaction.signature;
        let superblock = transaction.superblock;
        let record = journal
            .remove(&signature)
            .with_context(|| format!("duplicate published signature {signature}"))?;
        let lane = record.lane;
        let id = record.id;
        let complete = superblock < cut.head || !mode.hard_kill();
        let execution = transaction.result.map(|result| result.is_ok());
        let previous = record.published;
        let confirmation = match record.outcome {
            Outcome::Confirmed => Some(true),
            Outcome::Failed => Some(false),
            Outcome::Unresolved => None,
        };
        ensure!(
            confirmation.zip(execution).is_none_or(|(live, stored)| live == stored),
            "live and stored outcomes disagree: lane {lane}, write {id}, {signature}, superblock {superblock}"
        );
        ensure!(
            previous
                .and_then(|previous| previous.execution)
                .is_none_or(|old| execution == Some(old))
                && (!complete || previous.is_some() || execution.is_some()),
            "published execution missing or changed: lane {lane}, write {id}, {signature}, superblock {superblock}"
        );
        let success = execution.or(confirmation);
        let require_index = previous.map_or(complete, |previous| previous.indexed);
        history.push((record, superblock, execution, success, require_index));

        let expected = &mut expected[lane];
        let write = Write { id, signature, superblock };
        match success {
            Some(true) => {
                expected.last_success = Some(write);
                expected.uncertain.clear();
            }
            Some(false) => {}
            None => expected.uncertain.push(write),
        }
    }

    for record in journal.values() {
        let last = expected[record.lane].last_success.as_ref();
        ensure!(
            record.published.is_none()
                && (record.outcome != Outcome::Confirmed
                    || (mode.hard_kill() && last.is_none_or(|last| last.id < record.id))),
            "write {} in lane {} missing from published history: {} (retained {}..={})",
            record.id,
            record.lane,
            record.signature,
            cut.first,
            cut.head
        );
    }

    for (lane, (key, expected)) in pool.iter().zip(expected).enumerate() {
        let actual = written_id(er, key).await?;
        let last = expected.last_success;
        let known = last.as_ref().map_or(expected.initial, |write| write.id);
        let retained = last.map(|write| (write.signature, write.superblock));
        ensure!(
            actual == known || expected.uncertain.iter().any(|write| write.id == actual),
            "recovery mismatch: lane {lane} ({key}) has write {actual}, expected {known} (signature, superblock: {retained:?}); unresolved suffix {:?}",
            expected.uncertain
        );
        if !expected.uncertain.is_empty() {
            warn!(
                lane, %key, actual, known, uncertain = ?expected.uncertain,
                "published crash cut does not establish the lane's final execution outcome"
            );
        }
    }
    let mut missing_tail_history = 0;
    for (record, superblock, execution, success, require_index) in history {
        let Record { signature, id, lane, .. } = *record;
        let indexed = er.api().get_transaction(&signature).await?;
        if let Some(tx) = &indexed {
            let rpc_success = transaction_meta(tx)?.err.is_none();
            ensure!(
                success.is_none_or(|success| success == rpc_success),
                "RPC history disagrees with published result: lane {lane}, write {id}, {signature}, superblock {superblock}"
            );
        } else {
            ensure!(
                !require_index,
                "RPC history missing: lane {lane}, write {id}, {signature}, superblock {superblock}"
            );
            missing_tail_history += 1;
        }
        record.published = Some(ObservedHistory {
            execution,
            indexed: indexed.is_some(),
        });
    }
    // A confirmed but unpublished crash tail is gone; later writes cannot turn
    // its absence into a hole in history.
    records.retain(|record| record.published.is_some());
    debug!(
        missing_tail_history,
        head = cut.head,
        "verified published recovery state"
    );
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
    let mut initial = Vec::with_capacity(pool.len());
    for key in &pool {
        initial.push(written_id(er, key).await?);
    }

    *phase = Phase::start("fill until archived snapshot");
    let lanes = fill(er, &storage_dir, &senders, &pool, next_id.clone()).await?;

    *phase = Phase::start("first restart");
    let mut records = lanes.interrupt().finish().await?;
    let (first, cut) = restart(er, mode, &records).await?;
    check_exit(mode, &first)?;

    *phase = Phase::start("verify first recovery");
    check_recovery(er, &pool, &initial, mode, &mut records, cut).await?;
    debug!(
        case = mode.label(),
        slot_before = first.slot_before,
        slot_after = first.slot_after,
        "ledger and state verified after first restart"
    );

    *phase = Phase::start("wait for superblock under resumed load");
    let superblocks_before = superblocks(er).await?;
    let resumed = Lanes::start(er.api().clone(), &senders, &pool, next_id);
    wait::retry_every(
        "resumed load crossing a superblock boundary",
        RESUME_TIMEOUT,
        SUPERBLOCK_POLL,
        async || {
            ensure!(resumed.confirmed() != 0 && superblocks(er).await? > superblocks_before);
            Ok(())
        },
    )
    .await?;
    *phase = Phase::start("drain resumed writers");
    records.extend(resumed.finish().await?);

    *phase = Phase::start("second restart");
    let (second, cut) = restart(er, mode, &records).await?;
    check_exit(mode, &second)?;
    *phase = Phase::start("verify second recovery");
    check_recovery(er, &pool, &initial, mode, &mut records, cut).await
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
