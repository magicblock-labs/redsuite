use std::rc::Rc;

use anyhow::ensure;
use delegation_program_interface as dpi;
use redsuite_core::{
    api::{transaction_logs, transaction_meta},
    programs::{CellHeader, SettlementMode, REDSHIFT},
    BaseCtx, ChainCtx, ErCtx, Result, Scenario,
};
use signature::Signature;

use super::v2::Fixture;

pub struct DlpV2Lifecycle(Fixture);

impl Scenario for DlpV2Lifecycle {
    async fn setup(base: Rc<BaseCtx>, er: ErCtx, _: ()) -> Result<Self> {
        Ok(Self(Fixture::new(base, er, "dlp_v2_lifecycle").await?))
    }

    async fn run(self) -> Result<()> {
        let fixture = self.0;
        let cell = fixture.create_cell(0, CellHeader::SIZE as u32).await?;
        let snapshot = fixture.write(cell, 11).await?;
        let commit = fixture.settle(1, &[cell], SettlementMode::Commit).await?;
        print_base_logs(&fixture.base, "Commit", &commit.base_signatures).await;
        fixture.await_base(cell, &snapshot, dpi::id()).await?;
        ensure!(fixture.commit_id(&cell).await? == 1);

        let snapshot = fixture.write(cell, 22).await?;
        let undelegation = fixture.settle(2, &[cell], SettlementMode::Undelegate).await?;
        print_base_logs(
            &fixture.base,
            "Commit + undelegate",
            &undelegation.base_signatures,
        )
        .await;
        fixture.await_base(cell, &snapshot, REDSHIFT.id()).await?;
        ensure!(fixture.base.account(&dpi::delegation_state_pda(&cell)).await?.is_none());
        Ok(())
    }
}

async fn print_base_logs(base: &BaseCtx, phase: &str, signatures: &[Signature]) {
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
