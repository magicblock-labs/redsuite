use std::rc::Rc;

use anyhow::{ensure, Context};
use delegation_program_interface::{self as dpi, DelegationState, DlpV2Instruction};
use pubkey::Pubkey;
use redsuite_core::{
    programs::{SettlementMode, REDSHIFT},
    BaseCtx, ChainCtx, ErCtx, Result, Scenario,
};
use solana_rent::Rent;
use wheels::layout::Decodable;

use super::v2::Fixture;

const INITIAL_LEN: u32 = 12 * 1024 + 37;
const GROWN_LEN: u32 = INITIAL_LEN + 2 * 10 * 1024 + 113;
const SHRUNK_LEN: u32 = 11 * 1024 + 19;
const SURPLUS_LAMPORTS: u64 = 1_000_000_000;

pub struct DlpV2LargeDirectLifecycle(Fixture);

impl Scenario for DlpV2LargeDirectLifecycle {
    async fn setup(base: Rc<BaseCtx>, er: ErCtx, _: ()) -> Result<Self> {
        Ok(Self(
            Fixture::new(base, er, "dlp_v2_large_direct_lifecycle").await?,
        ))
    }

    async fn run(self) -> Result<()> {
        let fixture = self.0;
        let surplus_vault = dpi::surplus_vault_pda(&fixture.cluster);
        let initial_vault_lamports = fixture
            .base
            .account(&surplus_vault)
            .await?
            .context("cluster surplus vault missing")?
            .lamports;
        let cell = fixture.create_cell_with_surplus(0, INITIAL_LEN, SURPLUS_LAMPORTS).await?;

        let initial = fixture
            .er
            .account(&cell)
            .await?
            .context("large ER cell missing after delegation")?;
        let initial_base = fixture
            .base
            .account(&cell)
            .await?
            .context("large base cell missing after delegation")?;
        ensure!(initial.owner == REDSHIFT.id());
        ensure!(initial_base.owner == dpi::id());
        ensure!(initial.data == initial_base.data);
        let delegated_lamports = initial.lamports;
        verify_committed_state(
            &fixture,
            cell,
            &initial.data,
            0,
            delegated_lamports,
            initial_vault_lamports,
        )
        .await?;

        let same_size = fixture.write(cell, 1).await?;
        let same_size_receipt = fixture.settle(1, &[cell], SettlementMode::Commit).await?;
        fixture.await_base(cell, &same_size, dpi::id()).await?;
        verify_committed_state(
            &fixture,
            cell,
            &same_size,
            1,
            delegated_lamports,
            initial_vault_lamports,
        )
        .await?;
        ensure_buffered_commit(&fixture, &same_size_receipt.base_signatures).await?;

        let grown = resize_and_write(&fixture, cell, GROWN_LEN, 2).await?;
        let grown_receipt = fixture.settle(2, &[cell], SettlementMode::Commit).await?;
        fixture.await_base(cell, &grown, dpi::id()).await?;
        verify_committed_state(
            &fixture,
            cell,
            &grown,
            2,
            delegated_lamports,
            initial_vault_lamports,
        )
        .await?;
        let grown_instructions = fixture.dlp_instructions(&grown_receipt.base_signatures).await?;
        ensure!(
            grown_instructions
                .iter()
                .filter(|data| data.starts_with(&DlpV2Instruction::ResizeDelegatedAccount.to_vec()))
                .count()
                >= 2,
            "growth larger than 10 KiB did not use multiple resize steps"
        );

        let shrunk = resize_and_write(&fixture, cell, SHRUNK_LEN, 3).await?;
        let shrink_receipt = fixture.settle(3, &[cell], SettlementMode::Commit).await?;
        fixture.await_base(cell, &shrunk, dpi::id()).await?;
        verify_committed_state(
            &fixture,
            cell,
            &shrunk,
            3,
            delegated_lamports,
            initial_vault_lamports,
        )
        .await?;
        ensure!(
            fixture
                .dlp_instructions(&shrink_receipt.base_signatures)
                .await?
                .iter()
                .any(|data| data.starts_with(&DlpV2Instruction::ResizeDelegatedAccount.to_vec())),
            "shrinking did not resize the base account"
        );

        let final_state = fixture.write(cell, 4).await?;
        let undelegate_receipt = fixture.settle(4, &[cell], SettlementMode::Undelegate).await?;
        fixture.await_base(cell, &final_state, REDSHIFT.id()).await?;
        let restored =
            fixture.base.account(&cell).await?.context("undelegated large cell missing")?;
        ensure!(restored.data == final_state);
        ensure!(restored.owner == REDSHIFT.id());
        ensure!(restored.lamports == delegated_lamports);
        ensure!(fixture.base.account(&dpi::delegation_state_pda(&cell)).await?.is_none());
        ensure!(
            fixture
                .base
                .account(&surplus_vault)
                .await?
                .context("cluster surplus vault missing")?
                .lamports
                == initial_vault_lamports
        );
        ensure_buffered_commit(&fixture, &undelegate_receipt.base_signatures).await?;
        ensure!(
            fixture
                .base
                .account(&dpi::state_buffer_pda(&cell, 4, &fixture.er.identity()))
                .await?
                .is_none(),
            "final StateBuffer was not consumed"
        );
        Ok(())
    }
}

async fn resize_and_write(
    fixture: &Fixture,
    cell: Pubkey,
    target_len: u32,
    value: u64,
) -> Result<Vec<u8>> {
    let account = fixture.er.account(&cell).await?.context("ER cell missing")?;
    let first = *account.data.first().context("ER cell data is empty")?;
    let mut current_len = account.data.len() as u32;
    while current_len != target_len {
        current_len = if current_len < target_len {
            current_len
                .saturating_add(dpi::StateBuffer::MAX_ACCOUNT_DATA_GROWTH_PER_WRITE as u32)
                .min(target_len)
        } else {
            target_len
        };
        fixture
            .er
            .submit_and_confirm(
                &fixture.payer,
                &[REDSHIFT.batch().resize_bytes(cell, current_len, first).build()],
            )
            .await?;
    }
    fixture.write(cell, value).await
}

async fn verify_committed_state(
    fixture: &Fixture,
    cell: Pubkey,
    expected_data: &[u8],
    expected_commit_seq: u32,
    delegated_lamports: u64,
    initial_vault_lamports: u64,
) -> Result<()> {
    let account = fixture.base.account(&cell).await?.context("base cell missing")?;
    let state_account = fixture
        .base
        .account(&dpi::delegation_state_pda(&cell))
        .await?
        .context("DelegationState missing")?;
    let state = DelegationState::decode(&state_account.data)?;
    let rent_reserve = Rent::default().minimum_balance(expected_data.len());

    ensure!(account.owner == dpi::id());
    ensure!(account.data == expected_data);
    ensure!(account.lamports == rent_reserve);
    ensure!(state.last_commit_seq() == expected_commit_seq);
    ensure!(state.delegated_lamports() == delegated_lamports);
    ensure!(state.rent_reserve_lamports() == rent_reserve);
    ensure!(
        fixture
            .base
            .account(&dpi::surplus_vault_pda(&fixture.cluster))
            .await?
            .context("cluster surplus vault missing")?
            .lamports
            == initial_vault_lamports + delegated_lamports - rent_reserve
    );
    Ok(())
}

async fn ensure_buffered_commit(
    fixture: &Fixture,
    signatures: &[signature::Signature],
) -> Result<()> {
    ensure!(
        fixture
            .dlp_instructions(signatures)
            .await?
            .iter()
            .any(|data| data.starts_with(&DlpV2Instruction::CommitFinalizeFromBuffer.to_vec())),
        "large settlement did not use CommitFinalizeFromBuffer"
    );
    Ok(())
}
