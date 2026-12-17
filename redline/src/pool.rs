use std::{
    collections::BTreeSet,
    fmt, fs,
    fs::{File, OpenOptions},
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
};

use anyhow::{anyhow, Context};
use hash::Hash;
use instruction::Instruction;
use pubkey::Pubkey;
use redsuite_core::{
    api::{Api, SendError, TxError},
    commitment::CommitmentConfig,
    dlp::{delegation_record_pda, DelegationRecord, DELEGATION_PROGRAM_ID},
    programs::{CellHeader, CellId, UndelegationOutcome, REDLINE},
    Account, Result, TxSender,
};
use serde::{Deserialize, Serialize};
use serde_with::{serde_as, DisplayFromStr};
use signature::Signature;
use transaction::Transaction;

use crate::{
    lifecycle,
    report::{Chain, Code, Report},
    target::{Binding, Session},
    Selection,
};

const VERSION: u8 = 1;
const DEFAULT_ACCOUNTS: u32 = 8;
pub(crate) const MAX_ACCOUNTS: i64 = 10_000;
const SPACE: u32 = CellHeader::SIZE as u32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Role {
    Load,
    Mirror,
    Roundtrip,
    Lifecycle,
}

impl Role {
    const ALL: [Self; 4] = [Self::Load, Self::Mirror, Self::Roundtrip, Self::Lifecycle];

    fn indices(self, count: u32, lanes: u32) -> std::ops::Range<u64> {
        let count = u64::from(count);
        match self {
            Self::Load => 0..count,
            Self::Mirror => count..count + 1,
            Self::Roundtrip => count + 1..count + 2,
            Self::Lifecycle => count + 2..count + 2 + 2 * u64::from(lanes),
        }
    }

    fn delegated(self) -> bool {
        matches!(self, Self::Load)
    }
}

#[serde_as]
#[derive(Serialize)]
pub(crate) struct Readiness {
    role: Role,
    ready: usize,
    #[serde(skip_serializing_if = "is_zero")]
    unfinished: usize,
    #[serde_as(as = "Vec<DisplayFromStr>")]
    missing: Vec<Pubkey>,
    #[serde_as(as = "Vec<(DisplayFromStr, _)>")]
    incompatible: Vec<(Pubkey, String)>,
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}

impl fmt::Display for Readiness {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            fmt,
            "{:?}: {} ready, {} missing, {} incompatible",
            self.role,
            self.ready,
            self.missing.len(),
            self.incompatible.len()
        )?;
        if self.unfinished != 0 {
            write!(fmt, ", {} unfinished", self.unfinished)?;
        }
        Ok(())
    }
}

#[serde_as]
#[derive(Serialize, Deserialize)]
struct Manifest {
    version: u8,
    binding: Binding,
    first_index: u64,
    accounts: u32,
    #[serde(default, skip_serializing_if = "zero")]
    lifecycle_cells: u32,
    pending: Option<Pending>,
    #[serde_as(as = "Vec<DisplayFromStr>")]
    roundtrip_signatures: Vec<Signature>,
    #[serde(rename = "roundtrip_pending")]
    probe_pending: Option<(Chain, Pending)>,
}

fn zero(value: &u32) -> bool {
    *value == 0
}

impl Manifest {
    fn check(&self, binding: &Binding) -> Result<()> {
        if self.version != VERSION
            || !(1..=MAX_ACCOUNTS as u32).contains(&self.accounts)
            || self.lifecycle_cells > MAX_ACCOUNTS as u32
            || self
                .first_index
                .checked_add(u64::from(self.accounts) + 1 + 2 * u64::from(self.lifecycle_cells))
                .is_none()
        {
            return Err(anyhow!("incompatible pool manifest; choose a new --pool")
                .context(Code::PoolMismatch));
        }
        if self.binding != *binding {
            return Err(anyhow!(
                "pool is bound to {:?}; current target is {binding:?}; use the original target or a new --pool",
                self.binding
            ).context(Code::PoolMismatch));
        }
        Ok(())
    }
}

#[serde_as]
#[derive(Clone, Copy, Serialize, Deserialize)]
pub(crate) struct Pending {
    #[serde_as(as = "DisplayFromStr")]
    account: Pubkey,
    #[serde_as(as = "DisplayFromStr")]
    pub(crate) signature: Signature,
    #[serde_as(as = "DisplayFromStr")]
    blockhash: Hash,
}

impl Pending {
    pub(crate) fn new(account: Pubkey, tx: &Transaction) -> Self {
        Self {
            account,
            signature: tx.signatures[0],
            blockhash: tx.message.recent_blockhash,
        }
    }

    pub(crate) async fn outcome(self, api: &Api) -> Result<PendingOutcome> {
        // A transaction can land between an absent status and blockhash expiry.
        let valid = api.is_blockhash_valid(&self.blockhash).await?;
        let [status] = api
            .get_signature_statuses_with_history(&[self.signature])
            .await?
            .try_into()
            .map_err(|_| anyhow!("expected one signature status"))?;
        if let Some(status) = status {
            if status.satisfies_commitment(CommitmentConfig::confirmed()) {
                return Ok(match status.err {
                    Some(err) => PendingOutcome::Failed(TxError { err }),
                    None => PendingOutcome::Confirmed,
                });
            }
        } else if !valid {
            return Ok(PendingOutcome::Expired);
        }
        Err(
            anyhow!("transaction still unresolved; retry after confirmation or blockhash expiry")
                .context(Code::UnknownOutcome),
        )
    }
}

pub(crate) enum PendingOutcome {
    Confirmed,
    Failed(TxError),
    Expired,
}

enum State {
    Missing,
    Ready,
    Incompatible(String),
}

struct Cell {
    id: CellId,
    key: Pubkey,
    state: State,
}

#[derive(Clone, Copy)]
pub(crate) enum Journal {
    Prepare,
    Mirror(Chain),
    Roundtrip(Chain),
}

impl Journal {
    fn chain(self) -> Chain {
        match self {
            Self::Prepare => Chain::Base,
            Self::Mirror(chain) | Self::Roundtrip(chain) => chain,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Access {
    Existing,
    Prepare {
        accounts: Option<u32>,
        lifecycle_cells: Option<u32>,
    },
}

pub(crate) struct Pool {
    path: PathBuf,
    _lock: File,
    manifest: Manifest,
}

impl Pool {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn open(selection: &Selection, session: &Session, access: Access) -> Result<Self> {
        let create = matches!(access, Access::Prepare { .. });
        let path = selection
            .state_dir
            .clone()
            .unwrap_or_else(|| {
                selection
                    .config
                    .parent()
                    .unwrap_or_else(|| Path::new(""))
                    .join("target/redsuite-redline")
            })
            .join(&selection.target)
            .join(&selection.pool);
        if create {
            fs::create_dir_all(&path).context("creating pool directory")?;
        }
        let lock_path = path.join("lock");
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(create)
            .truncate(false)
            .open(&lock_path)
            .map_err(|error| {
                if error.kind() == ErrorKind::NotFound {
                    return anyhow!("pool {} has not been prepared", path.display())
                        .context(Code::SetupRequired);
                }
                anyhow!(error).context("opening pool lock")
            })?;
        lock.try_lock().map_err(|error| match error {
            std::fs::TryLockError::WouldBlock => {
                anyhow!("pool {} has an active run", path.display()).context(Code::PoolBusy)
            }
            std::fs::TryLockError::Error(error) => anyhow!(error).context("locking pool"),
        })?;
        let path = path.join("pool.json");
        let manifest: Option<Manifest> = match fs::read(&path) {
            Ok(bytes) => Some(
                json::from_slice(&bytes)
                    .context("invalid pool manifest")
                    .context(Code::PoolMismatch)?,
            ),
            Err(error) if error.kind() == ErrorKind::NotFound => None,
            Err(error) => return Err(error).context("reading pool manifest"),
        };
        let (manifest, new) = match (manifest, access) {
            (Some(mut data), access) => {
                data.check(&session.binding)?;
                let mut changed = false;
                if let Access::Prepare { accounts, lifecycle_cells } = access {
                    if accounts.is_some_and(|count| count != data.accounts) {
                        return Err(anyhow!(
                            "pool has {} write cells; choose a new --pool to change its size",
                            data.accounts
                        )
                        .context(Code::PoolMismatch));
                    }
                    if let Some(count) = lifecycle_cells {
                        if data.lifecycle_cells != 0 && data.lifecycle_cells != count {
                            return Err(anyhow!(
                                "pool has {} lifecycle cells; choose a new --pool to change its size",
                                data.lifecycle_cells
                            ).context(Code::PoolMismatch));
                        }
                        changed = data.lifecycle_cells != count;
                        data.lifecycle_cells = count;
                        data.check(&session.binding)?;
                    }
                }
                (data, changed)
            }
            (None, Access::Existing) => {
                return Err(anyhow!("pool {} has not been prepared", path.display())
                    .context(Code::SetupRequired));
            }
            (None, Access::Prepare { accounts, lifecycle_cells }) => (
                Manifest {
                    version: VERSION,
                    binding: session.binding.clone(),
                    first_index: rand::random::<u64>() & (u64::MAX >> 1),
                    accounts: accounts.unwrap_or(DEFAULT_ACCOUNTS),
                    lifecycle_cells: lifecycle_cells.unwrap_or_default(),
                    pending: None,
                    probe_pending: None,
                    roundtrip_signatures: Vec::new(),
                },
                true,
            ),
        };
        let pool = Self { path, _lock: lock, manifest };
        if new {
            pool.save()?;
        }
        Ok(pool)
    }

    fn save(&self) -> Result<()> {
        save(&self.path, &self.manifest)
    }

    pub(crate) fn lifecycle_ids(&self) -> impl Iterator<Item = (CellId, CellId)> + '_ {
        let first = u64::from(self.manifest.accounts) + 2;
        (0..u64::from(self.manifest.lifecycle_cells)).map(move |lane| {
            let id = self.cell_id(first + 2 * lane);
            (id, self.cell_id(first + 2 * lane + 1))
        })
    }

    fn cell_id(&self, offset: u64) -> CellId {
        CellId::new(
            self.manifest.binding.payer,
            self.manifest.first_index + offset,
        )
    }

    async fn inspect(
        &self,
        session: &Session,
        role: Role,
        unfinished: &BTreeSet<Pubkey>,
    ) -> Result<Vec<Cell>> {
        let manifest = &self.manifest;
        let api = session.base.api();
        let mut cells = Vec::new();
        let indices = role.indices(manifest.accounts, manifest.lifecycle_cells);
        for range in (indices.start..indices.end).step_by(50) {
            let chunk: Vec<_> = (range..indices.end.min(range.saturating_add(50)))
                .map(|offset| self.cell_id(offset))
                .map(|id| (id, REDLINE.pda(id).0))
                .filter(|(_, key)| !unfinished.contains(key))
                .collect();
            if chunk.is_empty() {
                continue;
            }
            let keys: Vec<_> =
                chunk.iter().flat_map(|(_, key)| [*key, delegation_record_pda(key)]).collect();
            let images = api
                .get_multiple_accounts(&keys)
                .await
                .context("reading fixtures and delegation records")?;
            if images.len() != keys.len() {
                return Err(anyhow!(
                    "base returned {} account images for {} keys",
                    images.len(),
                    keys.len()
                ));
            }
            let (pairs, _) = images.as_chunks::<2>();
            for ((id, key), [account, record]) in chunk.into_iter().zip(pairs) {
                let state = inspect_cell(id, account, record, role, session.binding.er);
                cells.push(Cell { id, key, state });
            }
        }
        Ok(cells)
    }

    async fn check(
        &self,
        session: &Session,
        role: Role,
        unfinished: &BTreeSet<Pubkey>,
        report: &mut Report,
    ) -> Result<Vec<Pubkey>> {
        let cells = self.inspect(session, role, unfinished).await?;
        let mut ready = Vec::new();
        let mut missing = Vec::new();
        let mut incompatible = Vec::new();
        for cell in cells {
            match cell.state {
                State::Ready => ready.push(cell.key),
                State::Missing => missing.push(cell.key),
                State::Incompatible(reason) => incompatible.push((cell.key, reason)),
            }
        }
        let outcome = if let Some((key, reason)) = incompatible.first() {
            Err(incompatible_fixture(*key, reason))
        } else if let Some(key) = missing.first() {
            Err(anyhow!("{} fixtures missing (first: {key})", missing.len())
                .context(Code::SetupRequired))
        } else {
            Ok(())
        };
        report.readiness.push(Readiness {
            role,
            ready: ready.len(),
            unfinished: unfinished.len(),
            missing,
            incompatible,
        });
        outcome.map(|()| ready)
    }

    fn roles(&self) -> impl Iterator<Item = Role> + use<> {
        let lifecycle = self.manifest.lifecycle_cells != 0;
        Role::ALL
            .into_iter()
            .filter(move |role| lifecycle || !matches!(role, Role::Lifecycle))
    }

    pub(crate) async fn status(&self, session: &Session, report: &mut Report) -> Result<()> {
        report.stage("inspect_fixtures", Some(Chain::Base), None);
        report.unfinished = lifecycle::unfinished(self)?;
        let unfinished = report.unfinished.iter().map(|lane| lane.account).collect();
        let none = BTreeSet::new();
        let mut result = Ok(());
        for role in self.roles() {
            let skip = if role == Role::Lifecycle { &unfinished } else { &none };
            let checked = self.check(session, role, skip, report).await;
            result = result.and(checked.map(|_| ()));
        }
        if !report.unfinished.is_empty() {
            return Err(
                anyhow!("unfinished lifecycle cycles; run load lifecycle to reconcile")
                    .context(Code::UnknownOutcome),
            );
        }
        result
    }

    pub(crate) async fn require(
        &self,
        session: &Session,
        role: Role,
        report: &mut Report,
    ) -> Result<Vec<Pubkey>> {
        report.stage("inspect_fixtures", Some(Chain::Base), None);
        let result = self.check(session, role, &BTreeSet::new(), report).await;
        if result.is_err() && matches!(role, Role::Roundtrip) {
            for &signature in &self.manifest.roundtrip_signatures {
                report.signed(signature);
                report.observe(None, None);
            }
        }
        result
    }

    pub(crate) fn start_roundtrip(&mut self) {
        // The first journal write persists this together with the new signature.
        self.manifest.roundtrip_signatures.clear();
    }

    /// No new transaction may replace an attempt whose outcome is still unknown.
    pub(crate) async fn reconcile(&mut self, session: &Session, report: &mut Report) -> Result<()> {
        let pending = [
            self.manifest.pending.map(|entry| (Chain::Base, entry)),
            self.manifest.probe_pending,
        ];
        for (chain, entry) in pending.into_iter().flatten() {
            report.stage("reconcile_transaction", Some(chain), Some(entry.account));
            report.signed(entry.signature);
            entry.outcome(session.sender(chain).api()).await?;
        }
        if pending.iter().any(Option::is_some) {
            self.manifest.pending = None;
            self.manifest.probe_pending = None;
            self.save()?;
        }
        Ok(())
    }

    pub(crate) async fn prepare(&mut self, session: &Session, report: &mut Report) -> Result<()> {
        report.stage("check_programs", Some(Chain::Base), None);
        session.programs().await?;
        self.reconcile(session, report).await?;
        report.unfinished = lifecycle::unfinished(self)?;
        if !report.unfinished.is_empty() {
            return Err(
                anyhow!("unfinished lifecycle cycles; run load lifecycle to reconcile")
                    .context(Code::UnknownOutcome),
            );
        }

        report.stage("inspect_fixtures", Some(Chain::Base), None);
        let mut missing = Vec::new();
        for role in self.roles() {
            for cell in self.inspect(session, role, &BTreeSet::new()).await? {
                match cell.state {
                    State::Ready => {}
                    State::Missing => missing.push((role, cell)),
                    State::Incompatible(reason) => {
                        return Err(incompatible_fixture(cell.key, &reason))
                    }
                }
            }
        }
        for (role, cell) in missing {
            report.stage("prepare_cell", Some(Chain::Base), Some(cell.key));
            let (create, _) = REDLINE.create(session.binding.payer, cell.id, SPACE);
            let mut instructions = vec![create];
            if role.delegated() {
                instructions.push(REDLINE.delegate(
                    session.binding.payer,
                    cell.id,
                    Some(session.binding.er),
                    u32::MAX,
                ));
            }
            self.submit(session, Journal::Prepare, cell.key, &instructions, report)
                .await??;
        }
        self.status(session, report).await
    }

    /// Persist the signature before the wire send, including for expected refusals.
    pub(crate) async fn submit(
        &mut self,
        session: &Session,
        journal: Journal,
        account: Pubkey,
        instructions: &[Instruction],
        report: &mut Report,
    ) -> Result<std::result::Result<Signature, SendError>> {
        let sender = session.sender(journal.chain());
        let transaction = sender.prepare(instructions).await?;
        let pending = Pending::new(account, &transaction);
        report.signed(pending.signature);
        if matches!(journal, Journal::Roundtrip(_)) {
            self.manifest.roundtrip_signatures.push(pending.signature);
        }
        self.record(journal, Some(pending))?;
        let outcome = send(sender, &transaction).await?;
        self.record(journal, None)?;
        Ok(outcome)
    }

    fn record(&mut self, journal: Journal, pending: Option<Pending>) -> Result<()> {
        match journal {
            Journal::Prepare => self.manifest.pending = pending,
            _ => self.manifest.probe_pending = pending.map(|entry| (journal.chain(), entry)),
        }
        self.save()
    }
}

/// An outer error leaves delivery or confirmation unknown.
pub(crate) async fn send(
    sender: &TxSender,
    transaction: &Transaction,
) -> Result<std::result::Result<Signature, SendError>> {
    let signature = match broadcast(sender.api(), transaction).await? {
        Ok(signature) => signature,
        Err(error) => return Ok(Err(error.into())),
    };
    Ok(confirm(sender.api(), &signature).await?.map(|()| signature).map_err(Into::into))
}

pub(crate) async fn broadcast(
    api: &Api,
    tx: &Transaction,
) -> Result<std::result::Result<Signature, redsuite_core::api::RpcError>> {
    let outcome = api.try_send_transaction(tx).await.context(Code::UnknownOutcome)?;
    if outcome.as_ref().is_ok_and(|signature| *signature != tx.signatures[0]) {
        return Err(
            anyhow!("sendTransaction acknowledged a different signature")
                .context(Code::UnknownOutcome),
        );
    }
    Ok(outcome)
}

pub(crate) async fn confirm(
    api: &Api,
    signature: &Signature,
) -> Result<std::result::Result<(), TxError>> {
    api.try_confirm(signature).await.context(Code::UnknownOutcome)
}

pub(crate) fn save(path: &Path, data: &impl Serialize) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp).context("writing pool state")?;
    file.write_all(&json::to_vec(data)?)?;
    file.sync_all()?;
    fs::rename(&tmp, path).context("replacing pool state")?;
    // Do not send a transaction until its journal entry is durable.
    File::open(path.parent().context("pool state has no directory")?)?.sync_all()?;
    Ok(())
}

fn incompatible_fixture(key: Pubkey, reason: &str) -> anyhow::Error {
    anyhow!("fixture {key}: {reason}; inspect the account or use a new --pool")
        .context(Code::PoolMismatch)
}

fn inspect_cell(
    id: CellId,
    account: &Option<Account>,
    record: &Option<Account>,
    role: Role,
    identity: Pubkey,
) -> State {
    let Some(account) = account else {
        return if record.is_none() {
            State::Missing
        } else {
            State::Incompatible("unexpected delegation record for absent cell".into())
        };
    };
    let owner = if role.delegated() { DELEGATION_PROGRAM_ID } else { REDLINE.id() };
    if account.owner != owner {
        return State::Incompatible(format!(
            "expected owner {owner}, observed {}",
            account.owner
        ));
    }
    if let Err(error) = header(account, id) {
        return State::Incompatible(format!("{error:#}"));
    }
    if role.delegated() {
        let matches = record.as_ref().is_some_and(|record| {
            record.owner == DELEGATION_PROGRAM_ID
                && DelegationRecord::try_from_bytes_with_discriminator(&record.data)
                    .is_ok_and(|data| data.authority == identity && data.owner == REDLINE.id())
        });
        if !matches {
            return State::Incompatible(format!(
                "expected delegation record for ER {identity} and owner {}",
                REDLINE.id()
            ));
        }
    } else if record.is_some() {
        return State::Incompatible("unexpected active delegation".into());
    }
    State::Ready
}

pub(crate) fn header(account: &Account, id: CellId) -> Result<CellHeader> {
    anyhow::ensure!(
        account.data.len() == CellHeader::SIZE,
        "expected {} fixture bytes, observed {}",
        CellHeader::SIZE,
        account.data.len(),
    );
    let header = CellHeader::try_decode(&account.data)?;
    anyhow::ensure!(header.id == id, "unexpected cell identity");
    anyhow::ensure!(
        header.undelegation == UndelegationOutcome::Accept,
        "unexpected undelegation policy"
    );
    Ok(header)
}
