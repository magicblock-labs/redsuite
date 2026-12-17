use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    rc::Rc,
    time::Duration,
};

use account::Account;
use anyhow::{bail, ensure, Context};
use keypair::Keypair;
use ledger::testkit::PublishedLedger;
use pubkey::Pubkey;

use redsuite_core::{
    api::transaction_meta,
    programs::{CellHeader, REDSHIFT},
    signed::Signed,
    system,
    transaction_types::{
        EncodedConfirmedTransactionWithStatusMeta as TransactionInfo, UiTransactionError,
    },
    wait, BaseCtx, ChainCtx, ErCtx, Result, Scenario,
};
use signature::Signature;
use signer::Signer;

use crate::{scenarios::harness::restart_with_ledger, PAYER_LAMPORTS};

const ROUNDS: usize = 2;
const CHECKPOINT_TIMEOUT: Duration = Duration::from_secs(120);
type Receipt = (Signature, TransactionInfo);

/// Fee-aware state oracle: failed transactions charge fees without applying cell updates.
#[derive(Clone, Debug, PartialEq, Eq)]
struct State {
    payer_lamports: u64,
    cell_lamports: u64,
    cell: CellHeader,
}

impl State {
    fn apply(&mut self, write: &Write) -> Result<()> {
        self.payer_lamports =
            self.payer_lamports.checked_sub(write.fee).context("fee payer exhausted")?;
        if write.error.is_none() {
            self.cell.value += u64::from(write.id);
            self.cell.revision += 1;
        }
        Ok(())
    }

    fn decode(accounts: &[Option<Account>]) -> Result<State> {
        let [payer, cell] = accounts else {
            bail!("expected images for the fee payer and the cell");
        };
        let payer = payer.as_ref().context("fee payer missing")?;
        let cell = cell.as_ref().context("cell missing")?;
        Ok(State {
            payer_lamports: payer.lamports,
            cell_lamports: cell.lamports,
            cell: CellHeader::try_decode(&cell.data)?,
        })
    }
}

struct Write {
    id: u8,
    signature: Signature,
    fee: u64,
    error: Option<UiTransactionError>,
}

impl Write {
    fn check(&self, evidence: &TransactionInfo) -> Result<()> {
        let meta = transaction_meta(evidence)?;
        ensure!(
            meta.err == self.error && meta.fee == self.fee,
            "write {} ({}): expected error {:?} and fee {}, got {:?} and {}",
            self.id,
            self.signature,
            self.error,
            self.fee,
            meta.err,
            meta.fee
        );
        let (payer_before, accounts_before) =
            meta.pre_balances.split_first().context("missing pre-execution payer balance")?;
        let (payer_after, accounts_after) = meta
            .post_balances
            .split_first()
            .context("missing post-execution payer balance")?;
        ensure!(
            payer_before.checked_sub(self.fee) == Some(*payer_after)
                && accounts_before == accounts_after,
            "unexpected balance changes in receipt {}",
            self.signature
        );
        Ok(())
    }
}

struct Workload {
    payer: Keypair,
    owner: Pubkey,
    keys: [Pubkey; 2],
    next_id: u8,
}

impl Workload {
    async fn check(&self, er: &ErCtx, expected: &State) -> Result<()> {
        let [payer, cell] = self.keys;
        // A public account read could reacquire a missing account and conceal a recovery gap.
        let images = er.local_accounts(&[system::system_id(), REDSHIFT.id()], &self.keys).await?;
        let actual = State::decode(&images)?;
        ensure!(
            &actual == expected,
            "checkpoint state mismatch for payer {payer} and cell {cell}: expected {expected:?}, got {actual:?}"
        );
        Ok(())
    }

    async fn submit(&mut self, er: &ErCtx) -> Result<Write> {
        self.next_id = self.next_id.checked_add(1).context("transaction ids exhausted")?;
        let id = self.next_id;
        let tx = Signed::new(er, &self.payer, self.owner, id, id.is_multiple_of(2), None).await?;
        let acknowledged = tx.send(er).await??;
        ensure!(
            acknowledged == tx.signature.to_string(),
            "wrong signature for write {id}"
        );
        Ok(Write {
            id,
            signature: tx.signature,
            fee: tx.fee,
            error: tx.error,
        })
    }

    async fn confirm(
        &self,
        er: &ErCtx,
        write: &Write,
        expected: &mut State,
    ) -> Result<TransactionInfo> {
        let receipt = er.api().await_transaction(&write.signature).await?;
        write.check(&receipt)?;
        expected.apply(write)?;
        self.check(er, expected).await?;
        Ok(receipt)
    }

    async fn protect_writes(
        &mut self,
        er: &ErCtx,
        count: usize,
        expected: &mut State,
        protected: &mut Vec<Receipt>,
    ) -> Result<()> {
        for _ in 0..count {
            let write = self.submit(er).await?;
            let receipt = self.confirm(er, &write, expected).await?;
            protected.push((write.signature, receipt));
        }
        Ok(())
    }

    async fn recover_tail(
        &self,
        er: &ErCtx,
        mut tail: HashMap<Signature, (Write, Option<TransactionInfo>)>,
        cut: &PublishedLedger,
        expected: &mut State,
        protected: &mut Vec<Receipt>,
    ) -> Result<()> {
        for entry in &cut.transactions {
            let signature = entry.signature;
            let (write, before) = tail
                .remove(&signature)
                .with_context(|| format!("duplicate published write {signature}"))?;
            let receipt = er.api().get_transaction(&signature).await?;
            ensure!(
                entry.superblock == cut.head || (entry.result.is_some() && receipt.is_some()),
                "incomplete history for sealed write {signature}"
            );
            if let Some(result) = &entry.result {
                let error = result.as_ref().err().cloned().map(UiTransactionError::from);
                ensure!(
                    error == write.error,
                    "write {signature}: published error {error:?}, expected {:?}",
                    write.error
                );
            }

            // Replay includes published inputs even if their execution headers are missing.
            expected.apply(&write)?;
            if let Some(receipt) = receipt {
                write
                    .check(&receipt)
                    .with_context(|| format!("crash-tail receipt for {signature}"))?;
                ensure!(
                    before.as_ref().is_none_or(|before| before == &receipt),
                    "receipt changed for write {signature}"
                );
                protected.push((signature, receipt));
            }
        }
        for signature in tail.keys() {
            ensure!(
                er.api().get_transaction(signature).await?.is_none(),
                "unpublished write {signature} appears in recovered history"
            );
        }
        self.check(er, expected).await.with_context(|| {
            format!(
                "published crash tail at head {}: {:?}",
                cut.head, cut.transactions
            )
        })
    }
}

/// Checks state recovery through two checkpoint/crash cycles.
/// Checkpoint-protected records must survive unchanged; the post-checkpoint tail is
/// reconstructed from retained transactions rather than assumed to survive in full.
pub struct CheckpointRecovery {
    er: ErCtx,
    storage_dir: PathBuf,
    workload: Workload,
    initial: State,
}

impl Scenario for CheckpointRecovery {
    async fn setup(base: Rc<BaseCtx>, er: ErCtx, _: ()) -> Result<Self> {
        let storage_dir = er.storage_dir().await?;
        let owner = base.funded_payer(PAYER_LAMPORTS).await?;
        let (cell, setup) = base.cells(REDSHIFT, &owner).prepare_delegated(er.identity(), u32::MAX);
        base.submit_and_confirm(&owner, &setup).await?;
        let payer = base.delegated_payer(&owner, er.identity(), PAYER_LAMPORTS).await?;
        let keys = [payer.pubkey(), cell];
        let initial = er.api().await_accounts(&keys, "accounts cloned", State::decode).await?;
        ensure!((initial.cell.value, initial.cell.revision) == (0, 0));
        let workload = Workload {
            payer,
            owner: owner.pubkey(),
            keys,
            next_id: 0,
        };
        Ok(Self {
            er,
            storage_dir,
            workload,
            initial,
        })
    }

    /// Separates archived evidence from the crash tail, then resumes writes after recovery.
    async fn run(self) -> Result<()> {
        let Self {
            er,
            storage_dir,
            mut workload,
            initial: mut expected,
        } = self;
        let mut protected = Vec::new();
        let mut previous_boundary = 0;

        for _ in 0..ROUNDS {
            workload.protect_writes(&er, 8, &mut expected, &mut protected).await?;
            let boundary = Self::checkpoint(&er, &storage_dir).await?;
            ensure!(boundary > previous_boundary);
            previous_boundary = boundary;
            Self::verify(&er, &protected).await?;
            workload.check(&er, &expected).await?;

            let mut live = expected.clone();
            let mut tail = HashMap::new();
            for index in 0..16 {
                let write = workload.submit(&er).await?;
                let receipt = if index < 4 {
                    Some(workload.confirm(&er, &write, &mut live).await?)
                } else {
                    None
                };
                tail.insert(write.signature, (write, receipt));
            }
            let timing =
                restart_with_ledger(&er, true, CHECKPOINT_TIMEOUT, tail.keys().copied()).await?;
            ensure!(timing.exit_signal == Some(9));
            Self::verify(&er, &protected).await.with_context(|| {
                format!("checkpoint {boundary}: verify protected history after crash")
            })?;
            workload
                .recover_tail(
                    &er,
                    tail,
                    &timing.before_start,
                    &mut expected,
                    &mut protected,
                )
                .await
                .with_context(|| format!("checkpoint {boundary}: verify crash recovery"))?;
            workload.protect_writes(&er, 2, &mut expected, &mut protected).await?;
        }

        Ok(())
    }
}

impl CheckpointRecovery {
    async fn head(er: &ErCtx) -> Result<u64> {
        Ok(er
            .scrape_metrics()
            .await?
            .get("engine_ledger_active_superblock_id")
            .context("missing ledger head metric")? as u64)
    }

    /// Waits for a sealed boundary and a nonempty accounts archive, not just a metric increment.
    async fn checkpoint(er: &ErCtx, storage_dir: &Path) -> Result<u64> {
        let sealed = Self::head(er).await?;
        let archive = storage_dir
            .join(format!("superblock-{:09}", sealed + 1))
            .join("accountsdb.tar.zst");
        wait::retry(
            &format!("checkpoint {sealed} archived at {}", archive.display()),
            CHECKPOINT_TIMEOUT,
            async || {
                ensure!(Self::head(er).await? > sealed);
                let metadata = archive.metadata()?;
                ensure!(metadata.is_file() && metadata.len() > 0);
                Ok(())
            },
        )
        .await?;
        Ok(sealed)
    }

    /// Requires previously protected transaction evidence to remain unchanged across recovery.
    async fn verify(er: &ErCtx, protected: &[Receipt]) -> Result<()> {
        for (signature, receipt) in protected {
            ensure!(
                er.api().get_transaction(signature).await?.as_ref() == Some(receipt),
                "protected receipt changed for write {signature}"
            );
        }
        Ok(())
    }
}
