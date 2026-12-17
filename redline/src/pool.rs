use std::{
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
    api::SendError,
    commitment::CommitmentConfig,
    dlp::{delegation_record_pda, DelegationRecord, DELEGATION_PROGRAM_ID},
    programs::{CellHeader, CellId, REDLINE},
    Account, Result,
};
use serde::{Deserialize, Serialize};
use serde_with::{serde_as, DisplayFromStr};
use signature::Signature;

use crate::{
    report::{Chain, Code, Report},
    target::{Binding, Session},
    Selection,
};

const VERSION: u8 = 1;
const DEFAULT_ACCOUNTS: u32 = 8;
pub(crate) const MAX_ACCOUNTS: i64 = 10_000;
const SPACE: u32 = CellHeader::SIZE as u32;

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Role {
    Load,
    Mirror,
    Roundtrip,
}

impl Role {
    const ALL: [Self; 3] = [Self::Load, Self::Mirror, Self::Roundtrip];

    fn indices(self, count: u32) -> std::ops::Range<u64> {
        let count = u64::from(count);
        match self {
            Self::Load => 0..count,
            Self::Mirror => count..count + 1,
            Self::Roundtrip => count + 1..count + 2,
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
    #[serde_as(as = "Vec<DisplayFromStr>")]
    missing: Vec<Pubkey>,
    #[serde_as(as = "Vec<(DisplayFromStr, _)>")]
    incompatible: Vec<(Pubkey, String)>,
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
        )
    }
}

#[serde_as]
#[derive(Serialize, Deserialize)]
struct Manifest {
    version: u8,
    binding: Binding,
    first_index: u64,
    accounts: u32,
    pending: Option<Pending>,
    #[serde_as(as = "Vec<DisplayFromStr>")]
    roundtrip_signatures: Vec<Signature>,
    #[serde(rename = "roundtrip_pending")]
    probe_pending: Option<(Chain, Pending)>,
}

impl Manifest {
    fn check(&self, binding: &Binding) -> Result<()> {
        if self.version != VERSION
            || !(1..=MAX_ACCOUNTS as u32).contains(&self.accounts)
            || self.first_index.checked_add(u64::from(self.accounts) + 1).is_none()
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
struct Pending {
    #[serde_as(as = "DisplayFromStr")]
    account: Pubkey,
    #[serde_as(as = "DisplayFromStr")]
    signature: Signature,
    #[serde_as(as = "DisplayFromStr")]
    blockhash: Hash,
}

impl Pending {
    fn new(account: Pubkey, tx: &transaction::Transaction) -> Self {
        Self {
            account,
            signature: tx.signatures[0],
            blockhash: tx.message.recent_blockhash,
        }
    }

    async fn reconcile(self, api: &redsuite_core::api::Api) -> Result<()> {
        // Read status after checking expiry: a transaction can land between
        // an absent status and the blockhash becoming invalid.
        let valid = api.is_blockhash_valid(&self.blockhash).await?;
        let status = api
            .get_signature_statuses_with_history(&[self.signature])
            .await?
            .into_iter()
            .next()
            .flatten();
        let confirmed = status
            .as_ref()
            .is_some_and(|status| status.satisfies_commitment(CommitmentConfig::confirmed()));
        if !confirmed && (status.is_some() || valid) {
            return Err(anyhow!(
                "transaction still unresolved; retry after confirmation or blockhash expiry"
            )
            .context(Code::UnknownOutcome));
        }
        Ok(())
    }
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

pub(crate) enum Access {
    Existing,
    Prepare(Option<u32>),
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
        let create = matches!(access, Access::Prepare(_));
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
            (Some(data), access) => {
                data.check(&session.binding)?;
                if let Access::Prepare(Some(count)) = access {
                    if count != data.accounts {
                        return Err(anyhow!(
                            "pool has {} write cells; choose a new --pool to change its size",
                            data.accounts
                        )
                        .context(Code::PoolMismatch));
                    }
                }
                (data, false)
            }
            (None, Access::Existing) => {
                return Err(anyhow!("pool {} has not been prepared", path.display())
                    .context(Code::SetupRequired));
            }
            (None, Access::Prepare(count)) => (
                Manifest {
                    version: VERSION,
                    binding: session.binding.clone(),
                    first_index: rand::random::<u64>() & (u64::MAX >> 1),
                    accounts: count.unwrap_or(DEFAULT_ACCOUNTS),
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
        let tmp = self.path.with_extension("tmp");
        let mut file = File::create(&tmp).context("writing pool manifest")?;
        file.write_all(&json::to_vec(&self.manifest)?)?;
        file.sync_all()?;
        fs::rename(&tmp, &self.path).context("replacing pool manifest")?;
        // Do not submit a transaction until its journal entry is durable.
        File::open(self.path.parent().context("manifest has no directory")?)?.sync_all()?;
        Ok(())
    }

    async fn inspect(&self, session: &Session, role: Role) -> Result<Vec<Cell>> {
        let manifest = &self.manifest;
        let api = session.base.api();
        let mut cells = Vec::new();
        let indices = role.indices(manifest.accounts);
        for range in (indices.start..indices.end).step_by(50) {
            let chunk: Vec<_> = (range..indices.end.min(range.saturating_add(50)))
                .map(|offset| CellId::new(manifest.binding.payer, manifest.first_index + offset))
                .map(|id| (id, REDLINE.pda(id).0))
                .collect();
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
            for ((id, key), pair) in chunk.into_iter().zip(images.chunks_exact(2)) {
                let state = inspect_cell(id, &pair[0], &pair[1], role, session.binding.er);
                cells.push(Cell { id, key, state });
            }
        }
        Ok(cells)
    }

    async fn check(
        &self,
        session: &Session,
        role: Role,
        report: &mut Report,
    ) -> Result<Vec<Pubkey>> {
        let cells = self.inspect(session, role).await?;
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
            missing,
            incompatible,
        });
        outcome.map(|()| ready)
    }

    pub(crate) async fn status(&self, session: &Session, report: &mut Report) -> Result<()> {
        report.stage("inspect_fixtures", Some(Chain::Base), None);
        let mut result = Ok(());
        for role in Role::ALL {
            let checked = self.check(session, role, report).await;
            result = result.and(checked.map(|_| ()));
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
        let result = self.check(session, role, report).await;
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
            entry.reconcile(session.sender(chain).api()).await?;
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

        report.stage("inspect_fixtures", Some(Chain::Base), None);
        let mut missing = Vec::new();
        for role in Role::ALL {
            for cell in self.inspect(session, role).await? {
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
        let api = sender.api();
        let outcome =
            match api.try_send_transaction(&transaction).await.context(Code::UnknownOutcome)? {
                Err(error) => Err(error.into()),
                Ok(signature) if signature == pending.signature => api
                    .try_confirm(&signature)
                    .await
                    .context(Code::UnknownOutcome)?
                    .map(|()| signature)
                    .map_err(SendError::from),
                Ok(_) => {
                    return Err(
                        anyhow!("sendTransaction acknowledged a different signature")
                            .context(Code::UnknownOutcome),
                    )
                }
            };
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
    if account.data.len() != SPACE as usize
        || !CellHeader::try_decode(&account.data).is_ok_and(|header| header.id == id)
    {
        return State::Incompatible(format!(
            "expected fixture layout ({SPACE} bytes) and cell identity; observed {} bytes",
            account.data.len()
        ));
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
