use std::{rc::Rc, slice};

use anyhow::{ensure, Context};
use delegation_program_interface::{self as dpi, DelegationState};
use keypair::Keypair;
use pubkey::Pubkey;
use redsuite_core::{
    api::{transaction_logs, transaction_meta},
    programs::{CellHeader, CellId, SettlementMode, REDSHIFT},
    random,
    receipt::CommitReceipt,
    system, BaseCtx, ChainCtx, ErCtx, Result,
};
use signature::Signature;
use signer::Signer;
use wheels::layout::Decodable;

pub(super) async fn print_base_logs(base: &BaseCtx, phase: &str, signatures: &[Signature]) {
    for signature in signatures {
        eprintln!("\n{phase} — base transaction {signature}");
        let logs = base
            .api()
            .await_transaction(signature)
            .await
            .and_then(|tx| Ok(transaction_logs(transaction_meta(&tx)?).join("\n")));
        match logs {
            Ok(logs) if logs.is_empty() => eprintln!("Base RPC returned no program logs."),
            Ok(logs) => eprintln!("{logs}"),
            Err(error) => eprintln!("Could not read program logs ({error:#})."),
        }
    }
}

pub(super) async fn print_dlp_cu(
    base: &BaseCtx,
    labels: &[&str],
    signatures: &[Signature],
) -> Result<()> {
    let prefix = format!("Program {} consumed ", dpi::id());
    let mut consumed = Vec::new();
    for signature in signatures {
        let transaction = base.api().await_transaction(signature).await?;
        consumed.extend(
            transaction_logs(transaction_meta(&transaction)?).iter().filter_map(|log| {
                log.strip_prefix(&prefix)
                    .and_then(|rest| rest.split_once(" of "))
                    .map(|(consumed, _)| consumed.to_owned())
            }),
        );
    }

    if consumed.len() != labels.len() {
        print_base_logs(base, "Unexpected DLP invocation count", signatures).await;
    }
    ensure!(
        consumed.len() == labels.len(),
        "expected {} DLP invocations, found {}",
        labels.len(),
        consumed.len()
    );
    for (label, consumed) in labels.iter().zip(consumed) {
        eprintln!("{label}: {consumed} CU");
    }
    Ok(())
}

pub(super) struct Fixture {
    pub base: Rc<BaseCtx>,
    pub er: ErCtx,
    pub payer: Keypair,
    pub cluster: Pubkey,
}

impl Fixture {
    pub async fn new(base: Rc<BaseCtx>, er: ErCtx, scenario: &str) -> Result<Self> {
        let mut rng = random::rng(base.config().seed, &["redshift", scenario], 0);
        let payer = base.seeded_payer(&mut rng, crate::PAYER_LAMPORTS).await?;
        let cluster = random::keypair(&mut rng);
        base.submit_and_confirm_with(
            &payer,
            &[&cluster],
            &[dpi::instruction::init_delegation_cluster(
                payer.pubkey(),
                cluster.pubkey(),
                dpi::InitDelegationClusterArgs {
                    current_validator: er.identity(),
                    validator_rotation_authority: payer.pubkey(),
                    challenge_config: None,
                },
            )],
        )
        .await
        .context("create direct-mode v2 cluster; use REDSUITE_DLP_SO with the pinned DLP build")?;
        Ok(Self {
            base,
            er,
            payer,
            cluster: dpi::delegation_cluster_pda(&cluster.pubkey()),
        })
    }

    pub async fn create_cell(&self, index: u64, space: u32) -> Result<Pubkey> {
        self.create_cell_with_surplus(index, space, 0).await
    }

    pub async fn create_cell_with_surplus(
        &self,
        index: u64,
        space: u32,
        surplus_lamports: u64,
    ) -> Result<Pubkey> {
        let id = CellId::new(self.payer.pubkey(), index);
        let initial_space = space.min(dpi::PayloadBuffer::MAX_ACCOUNT_DATA_GROWTH_PER_WRITE as u32);
        let (create, cell) = REDSHIFT.create(self.payer.pubkey(), id, initial_space);
        self.base.submit_and_confirm(&self.payer, &[create]).await?;
        let mut current_space = initial_space;
        while current_space < space {
            current_space = current_space
                .saturating_add(dpi::PayloadBuffer::MAX_ACCOUNT_DATA_GROWTH_PER_WRITE as u32)
                .min(space);
            self.base
                .submit_and_confirm(
                    &self.payer,
                    &[REDSHIFT.resize(self.payer.pubkey(), cell, current_space)],
                )
                .await?;
        }
        if surplus_lamports != 0 {
            self.base
                .submit_and_confirm(
                    &self.payer,
                    &[system::transfer(&self.payer.pubkey(), &cell, surplus_lamports)],
                )
                .await?;
        }
        let opening_lamports = self
            .base
            .account(&cell)
            .await?
            .context("cell missing before delegation")?
            .lamports;
        let delegate_buffer = sdk::delegation::delegation_buffer_pda(&REDSHIFT.id(), &cell);
        if space as usize > dpi::PayloadBuffer::MAX_ACCOUNT_DATA_GROWTH_PER_WRITE {
            while self
                .base
                .account(&delegate_buffer)
                .await?
                .map_or(0, |account| account.data.len())
                < space as usize
            {
                self.base
                    .submit_and_confirm(
                        &self.payer,
                        &[REDSHIFT.prepare_delegate_v2(self.payer.pubkey(), id)],
                    )
                    .await?;
            }
        }
        let delegate = if space as usize <= dpi::instruction::MAX_INLINE_DELEGATE_PAYLOAD_LEN {
            REDSHIFT.delegate_v2(self.payer.pubkey(), id, self.cluster)
        } else {
            REDSHIFT.delegate_v2_staged(self.payer.pubkey(), id, self.cluster)
        };
        self.base.submit_and_confirm(&self.payer, &[delegate]).await?;
        ensure!(
            self.base.account(&delegate_buffer).await?.is_none(),
            "temporary delegation buffer was not closed"
        );
        let account = self
            .base
            .account(&dpi::delegation_state_pda(&cell))
            .await?
            .context("v2 DelegationState missing")?;
        ensure!(account.owner == dpi::id());
        let state = DelegationState::decode(&account.data)?;
        ensure!(state.discriminator() == DelegationState::DISCRIMINATOR);
        ensure!(*state.delegated_account() == cell);
        ensure!(*state.delegation_cluster() == self.cluster);
        ensure!(*state.original_owner() == REDSHIFT.id());
        let delegated_lamports = state.delegated_lamports();
        ensure!(delegated_lamports == opening_lamports);
        ensure!(state.last_commit_seq() == 0);
        let legacy = self
            .base
            .accounts(&[
                dpi::legacy::pda::delegation_record_pda_from_delegated_account(&cell),
                dpi::legacy::pda::delegation_metadata_pda_from_delegated_account(&cell),
            ])
            .await?;
        ensure!(
            legacy.iter().all(Option::is_none),
            "v2 fixture created legacy delegation PDAs"
        );
        self.er.await_clones(&[cell], space as usize).await?;
        self.er.await_delegated(&cell, "v2 account becomes writable on the ER").await?;
        let er_account =
            self.er.account(&cell).await?.context("ER cell missing after delegation")?;
        ensure!(er_account.lamports == delegated_lamports);
        Ok(cell)
    }

    pub async fn commit_id(&self, cell: &Pubkey) -> Result<u64> {
        let account = self
            .base
            .account(&dpi::delegation_state_pda(cell))
            .await?
            .context("v2 DelegationState missing")?;
        Ok(u64::from(
            DelegationState::decode(&account.data)?.last_commit_seq(),
        ))
    }

    pub async fn write(&self, cell: Pubkey, value: u64) -> Result<Vec<u8>> {
        self.er.cells(REDSHIFT, &self.payer).write(value, &[cell]).await?;
        let account = self.er.account(&cell).await?.context("ER cell missing after write")?;
        ensure!(CellHeader::written_id(&account.data) == Some(value));
        Ok(account.data)
    }

    pub async fn settle(
        &self,
        nonce: u64,
        cells: &[Pubkey],
        mode: SettlementMode,
    ) -> Result<CommitReceipt> {
        let signature = self.er.cells(REDSHIFT, &self.payer).settle(nonce, cells, mode).await?;
        let receipt = self
            .er
            .check_commit(
                &self.base,
                &signature,
                cells,
                matches!(mode, SettlementMode::Undelegate),
            )
            .await?;
        receipt.check_success("v2 settlement")?;
        Ok(receipt)
    }

    pub async fn await_base(&self, cell: Pubkey, data: &[u8], owner: Pubkey) -> Result<()> {
        self.base
            .api()
            .await_accounts(
                slice::from_ref(&cell),
                "v2 settlement data and owner",
                |accounts| {
                    let account = accounts[0].as_ref().context("base cell missing")?;
                    ensure!(account.data == data);
                    ensure!(account.owner == owner);
                    Ok(())
                },
            )
            .await?;
        Ok(())
    }

    pub async fn dlp_instructions(&self, signatures: &[Signature]) -> Result<Vec<Vec<u8>>> {
        let mut instructions = Vec::new();
        for signature in signatures {
            let confirmed = self.base.api().await_transaction(signature).await?;
            if transaction_meta(&confirmed)?.err.is_some() {
                continue;
            }
            let transaction =
                confirmed.transaction.transaction.decode().context("decode base transaction")?;
            let keys = transaction.message.static_account_keys();
            instructions.extend(
                transaction
                    .message
                    .instructions()
                    .iter()
                    .filter(|ix| keys.get(ix.program_id_index as usize) == Some(&dpi::id()))
                    .map(|ix| ix.data.clone()),
            );
        }
        Ok(instructions)
    }
}
