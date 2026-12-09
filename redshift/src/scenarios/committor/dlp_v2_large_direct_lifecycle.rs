use std::{
    collections::{BTreeMap, HashSet},
    rc::Rc,
};

use anyhow::{ensure, Context};
use delegation_program_interface::{self as dpi, DelegationState};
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
        println!("InitDelegationCluster {}", fixture.cluster);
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
        println!("DelegateStaged {cell} ({} bytes)", initial.data.len());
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
        let (same_size_instructions, same_size_count, same_capacity) = settle_and_report(
            &fixture,
            cell,
            1,
            SettlementMode::Commit,
            initial.data.len(),
            &same_size,
        )
        .await?;
        verify_committed_state(
            &fixture,
            cell,
            &same_size,
            1,
            delegated_lamports,
            initial_vault_lamports,
        )
        .await?;
        ensure_buffered_commit(&same_size_instructions)?;
        let same_capacity = same_capacity.context("payload buffer missing after commit")?;

        let grown = resize_and_write(&fixture, cell, GROWN_LEN, 2).await?;
        let (grown_instructions, grown_count, grown_capacity) = settle_and_report(
            &fixture,
            cell,
            2,
            SettlementMode::Commit,
            same_size.len(),
            &grown,
        )
        .await?;
        verify_committed_state(
            &fixture,
            cell,
            &grown,
            2,
            delegated_lamports,
            initial_vault_lamports,
        )
        .await?;
        ensure!(
            grown_instructions
                .iter()
                .filter(|data| data.starts_with(&dpi::Instruction::ResizeDelegatedAccount.to_vec()))
                .count()
                >= 2,
            "growth larger than 10 KiB did not use multiple resize steps"
        );
        let grown_capacity = grown_capacity.context("grown payload buffer missing")?;
        ensure!(grown_capacity >= same_capacity);

        let shrunk = resize_and_write(&fixture, cell, SHRUNK_LEN, 3).await?;
        let (shrink_instructions, shrink_count, shrink_capacity) = settle_and_report(
            &fixture,
            cell,
            3,
            SettlementMode::Commit,
            grown.len(),
            &shrunk,
        )
        .await?;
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
            shrink_instructions
                .iter()
                .any(|data| data.starts_with(&dpi::Instruction::ResizeDelegatedAccount.to_vec())),
            "shrinking did not resize the base account"
        );
        ensure!(shrink_capacity == Some(grown_capacity));

        let final_state = fixture.write(cell, 4).await?;
        let (undelegate_instructions, undelegate_count, final_capacity) = settle_and_report(
            &fixture,
            cell,
            4,
            SettlementMode::Undelegate,
            shrunk.len(),
            &final_state,
        )
        .await?;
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
        ensure_buffered_commit(&undelegate_instructions)?;
        ensure!(final_capacity.is_none());
        let total = same_size_count + grown_count + shrink_count + undelegate_count;
        println!("Settlement total: {total} confirmed DLP instructions");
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
                .saturating_add(dpi::PayloadBuffer::MAX_ACCOUNT_DATA_GROWTH_PER_WRITE as u32)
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
        println!("ER resize to {current_len} bytes");
    }
    fixture.write(cell, value).await
}

async fn settle_and_report(
    fixture: &Fixture,
    cell: Pubkey,
    sequence: u32,
    mode: SettlementMode,
    previous_len: usize,
    data: &[u8],
) -> Result<(Vec<Vec<u8>>, usize, Option<usize>)> {
    let buffer = dpi::payload_buffer_pda(&fixture.er.identity(), &cell.to_bytes());
    let api = fixture.base.api();
    let existing_signatures = api
        .get_signatures_for_address(&buffer, 1_000)
        .await?
        .into_iter()
        .collect::<HashSet<_>>();
    let receipt = fixture.settle(u64::from(sequence), &[cell], mode).await?;
    let (phase, owner) = match mode {
        SettlementMode::Commit => ("Commit", dpi::id()),
        SettlementMode::Undelegate => ("Undelegate", REDSHIFT.id()),
    };
    fixture.await_base(cell, data, owner).await?;
    let receipt_ixs = fixture.dlp_instructions(&receipt.base_signatures).await?;

    // Include buffer uploads and cleanup that the settlement receipt does not list.
    let undelegate = matches!(mode, SettlementMode::Undelegate);
    api.await_accounts(&[buffer], "v2 payload buffer lifecycle", |accounts| {
        ensure!(
            accounts[0].is_none() == undelegate,
            if undelegate {
                "PayloadBuffer was not closed after undelegation"
            } else {
                "PayloadBuffer was closed after an ordinary commit"
            }
        );
        Ok(())
    })
    .await?;
    let mut buffer_signatures = api.get_signatures_for_address(&buffer, 1_000).await?;
    buffer_signatures
        .retain(|sig| !existing_signatures.contains(sig) && !receipt.base_signatures.contains(sig));
    let buffer_ixs = fixture.dlp_instructions(&buffer_signatures).await?;

    let buffer_capacity = fixture
        .base
        .account(&buffer)
        .await?
        .map(|account| -> Result<usize> {
            let state = dpi::PayloadBuffer::decode(&account.data)?;
            ensure!(state.generation() == u64::from(sequence));
            ensure!(*state.authority() == fixture.er.identity());
            ensure!(*state.buffer_id() == cell.to_bytes());
            ensure!(state.finalized());
            Ok(state.payload().capacity())
        })
        .transpose()?;

    let mut counts = BTreeMap::<_, usize>::new();
    for ix in receipt_ixs.iter().chain(&buffer_ixs) {
        let name = ix
            .first()
            .and_then(|tag| dpi::Instruction::try_from(*tag).ok())
            .map_or("Unknown", |ix| ix.name());
        *counts.entry(name).or_default() += 1;
    }
    let size = data.len();
    let delta = size as isize - previous_len as isize;
    let total = receipt_ixs.len() + buffer_ixs.len();
    println!(
        "{phase} {sequence}: {previous_len} -> {size} bytes ({delta:+} bytes), \
         {total} confirmed DLP instructions"
    );
    for (name, count) in counts {
        println!("  {name} x {count}");
    }
    Ok((receipt_ixs, total, buffer_capacity))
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

fn ensure_buffered_commit(instructions: &[Vec<u8>]) -> Result<()> {
    ensure!(
        instructions
            .iter()
            .any(|data| data.starts_with(&dpi::Instruction::CommitStaged.to_vec())),
        "large settlement did not use CommitStaged"
    );
    Ok(())
}
