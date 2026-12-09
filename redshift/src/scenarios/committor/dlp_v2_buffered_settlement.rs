use std::rc::Rc;

use anyhow::{ensure, Context};
use delegation_program_interface::{self as dpi, DelegationState};
use redsuite_core::{
    programs::{SettlementMode, REDSHIFT},
    BaseCtx, ChainCtx, ErCtx, Result, Scenario,
};
use wheels::layout::Decodable;

use super::v2::Fixture;

const SURPLUS_LAMPORTS: u64 = 1_000_000;

pub struct DlpV2BufferedSettlement(Fixture);

impl Scenario for DlpV2BufferedSettlement {
    async fn setup(base: Rc<BaseCtx>, er: ErCtx, _: ()) -> Result<Self> {
        Ok(Self(
            Fixture::new(base, er, "dlp_v2_buffered_settlement").await?,
        ))
    }

    async fn run(self) -> Result<()> {
        let fixture = self.0;
        for (index, mode) in
            [SettlementMode::Commit, SettlementMode::Undelegate].into_iter().enumerate()
        {
            // Rewrite the whole payload so a small inline diff cannot avoid the buffer.
            let surplus_vault = dpi::surplus_vault_pda(&fixture.cluster);
            let vault_lamports = fixture
                .base
                .account(&surplus_vault)
                .await?
                .context("cluster surplus vault missing")?
                .lamports;
            let cell = fixture
                .create_cell_with_surplus(index as u64, 8 * 1024, SURPLUS_LAMPORTS)
                .await?;
            let delegated = fixture.base.account(&cell).await?.context("delegated cell missing")?;
            let state = fixture
                .base
                .account(&dpi::delegation_state_pda(&cell))
                .await?
                .context("delegation state missing")?;
            let state = DelegationState::decode(&state.data)?;
            let delegated_lamports = delegated
                .lamports
                .checked_add(SURPLUS_LAMPORTS)
                .context("delegated balance overflow")?;
            let rent_reserve_lamports = state.rent_reserve_lamports();
            ensure!(rent_reserve_lamports == delegated.lamports);
            ensure!(
                fixture
                    .base
                    .account(&surplus_vault)
                    .await?
                    .context("cluster surplus vault missing")?
                    .lamports
                    == vault_lamports + delegated_lamports - delegated.lamports
            );
            let snapshot = fixture.write(cell, u64::MAX).await?;
            let receipt = fixture.settle(index as u64 + 1, &[cell], mode).await?;
            let instructions = fixture.dlp_instructions(&receipt.base_signatures).await?;
            ensure!(
                instructions
                    .iter()
                    .any(|data| data.starts_with(&dpi::Instruction::CommitStaged.to_vec())),
                "settlement did not use a v2 PayloadBuffer"
            );

            let undelegate = matches!(mode, SettlementMode::Undelegate);
            fixture
                .await_base(
                    cell,
                    &snapshot,
                    if undelegate { REDSHIFT.id() } else { dpi::id() },
                )
                .await?;
            let settled = fixture.base.account(&cell).await?.context("settled cell missing")?;
            if undelegate {
                ensure!(settled.lamports == delegated_lamports);
                ensure!(
                    fixture
                        .base
                        .account(&surplus_vault)
                        .await?
                        .context("cluster surplus vault missing")?
                        .lamports
                        == vault_lamports
                );
                ensure!(fixture.base.account(&dpi::delegation_state_pda(&cell)).await?.is_none());
            } else {
                ensure!(settled.lamports == rent_reserve_lamports);
                ensure!(fixture.commit_id(&cell).await? == 1);
            }

            let buffer = dpi::payload_buffer_pda(&fixture.er.identity(), &cell.to_bytes());
            fixture
                .base
                .api()
                .await_accounts(&[buffer], "v2 buffer cleanup", |accounts| {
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
            let signatures = fixture.base.api().get_signatures_for_address(&buffer, 64).await?;
            let instructions = fixture.dlp_instructions(&signatures).await?;
            let expected = if undelegate {
                &[dpi::Instruction::WriteBuffer, dpi::Instruction::CloseBuffer][..]
            } else {
                &[dpi::Instruction::WriteBuffer][..]
            };
            for instruction in expected {
                ensure!(
                    instructions.iter().any(|data| data.starts_with(&instruction.to_vec())),
                    "missing {instruction:?}"
                );
            }
        }
        Ok(())
    }
}
