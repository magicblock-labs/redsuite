use std::rc::Rc;

use anyhow::{ensure, Context};
use delegation_program_interface::{
    self as dpi, CommitFinalizeArgs, CommitPayloadKind, UndelegateArgs,
};
use keypair::Keypair;
use pubkey::Pubkey;
use redsuite_core::{
    programs::{CellHeader, CellId, REDSHIFT},
    random, system, BaseCtx, ChainCtx, PrivateErScenario, Result,
};
use signature::Signature;
use signer::Signer;
use wheels::layout::Decodable;

use super::v2::print_dlp_cu;

const SURPLUS_LAMPORTS: u64 = 1_000_000;
const DIRECT_BASE_TOP_UP: u64 = 10_000;

pub struct DlpV2Lifecycle {
    base: Rc<BaseCtx>,
    payer: Keypair,
    validator: Keypair,
    cluster: Pubkey,
}

impl PrivateErScenario for DlpV2Lifecycle {
    async fn setup(base: Rc<BaseCtx>, _: ()) -> Result<Self> {
        let mut rng = random::rng(base.config().seed, &["redshift", "dlp_v2_lifecycle"], 0);
        let payer = base.seeded_payer(&mut rng, crate::PAYER_LAMPORTS).await?;
        let validator = base.seeded_payer(&mut rng, crate::PAYER_LAMPORTS).await?;
        let cluster_id = random::keypair(&mut rng);
        base.submit_and_confirm_with(
            &payer,
            &[&cluster_id],
            &[dpi::instruction::init_delegation_cluster(
                payer.pubkey(),
                cluster_id.pubkey(),
                dpi::InitDelegationClusterArgs {
                    current_validator: validator.pubkey(),
                    validator_rotation_authority: payer.pubkey(),
                    challenge_config: None,
                },
            )],
        )
        .await?;
        Ok(Self {
            base,
            payer,
            validator,
            cluster: dpi::delegation_cluster_pda(&cluster_id.pubkey()),
        })
    }

    async fn run(self) -> Result<()> {
        let id = CellId::new(self.payer.pubkey(), 0);
        let (create, cell) = REDSHIFT.create(self.payer.pubkey(), id, CellHeader::SIZE as u32);
        self.base.submit_and_confirm(&self.payer, &[create]).await?;
        self.base
            .submit_and_confirm(
                &self.payer,
                &[system::transfer(&self.payer.pubkey(), &cell, SURPLUS_LAMPORTS)],
            )
            .await?;
        let opening_account =
            self.base.account(&cell).await?.context("cell missing before delegation")?;
        let opening_lamports = opening_account.lamports;
        let data_len = opening_account.data.len();
        let surplus_vault = dpi::surplus_vault_pda(&self.cluster);
        let vault_lamports = self
            .base
            .account(&surplus_vault)
            .await?
            .context("cluster surplus vault missing")?
            .lamports;
        let delegate = self
            .base
            .submit_and_confirm(
                &self.payer,
                &[REDSHIFT.delegate_v2(self.payer.pubkey(), id, self.cluster)],
            )
            .await?;
        let label = format!("DelegateInline ({data_len} bytes)");
        print_dlp_cu(&self.base, &[&label], &[delegate]).await?;

        let delegated = self.base.account(&cell).await?.context("delegated cell missing")?;
        let state = self
            .base
            .account(&dpi::delegation_state_pda(&cell))
            .await?
            .context("delegation state missing")?;
        let state = dpi::DelegationState::decode(&state.data)?;
        ensure!(state.delegated_lamports() == opening_lamports);
        ensure!(state.rent_reserve_lamports() == delegated.lamports);
        ensure!(
            self.base
                .account(&surplus_vault)
                .await?
                .context("cluster surplus vault missing")?
                .lamports
                == vault_lamports + opening_lamports - delegated.lamports
        );

        self.base
            .submit_and_confirm(
                &self.payer,
                &[system::transfer(&self.payer.pubkey(), &cell, DIRECT_BASE_TOP_UP)],
            )
            .await?;
        let base_lamports = delegated.lamports + DIRECT_BASE_TOP_UP;
        let validator_lamports = self
            .base
            .account(&self.validator.pubkey())
            .await?
            .context("validator missing")?
            .lamports;

        let commit = self.commit(cell, 1, false).await?;
        let label = format!("CommitFinalize ({data_len} bytes)");
        print_dlp_cu(&self.base, &[&label], &[commit]).await?;
        ensure!(
            self.base.account(&cell).await?.context("delegated cell missing")?.lamports
                == base_lamports
        );

        let commit = self.commit(cell, 2, true).await?;
        let label = format!("CommitFinalize (undelegation, {data_len} bytes)");
        print_dlp_cu(&self.base, &[&label], &[commit]).await?;
        ensure!(
            self.base
                .account(&self.validator.pubkey())
                .await?
                .context("validator missing")?
                .lamports
                == validator_lamports
        );

        let undelegate = self
            .base
            .submit_and_confirm_with(
                &self.payer,
                &[&self.validator],
                &[dpi::instruction::undelegate(
                    self.validator.pubkey(),
                    cell,
                    REDSHIFT.id(),
                    self.cluster,
                    self.payer.pubkey(),
                    None,
                    UndelegateArgs {
                        settlement_lamports: opening_lamports,
                        state_buffer_commit_seq: None,
                    },
                )?],
            )
            .await?;
        let label = format!("Undelegate ({data_len} bytes)");
        print_dlp_cu(&self.base, &[&label], &[undelegate]).await?;

        let account = self.base.account(&cell).await?.context("undelegated cell missing")?;
        ensure!(account.owner == REDSHIFT.id());
        ensure!(account.lamports == opening_lamports + DIRECT_BASE_TOP_UP);
        ensure!(
            self.base
                .account(&surplus_vault)
                .await?
                .context("cluster surplus vault missing")?
                .lamports
                == vault_lamports
        );
        ensure!(self.base.account(&dpi::delegation_state_pda(&cell)).await?.is_none());
        Ok(())
    }
}

impl DlpV2Lifecycle {
    async fn commit(
        &self,
        cell: Pubkey,
        commit_seq: u32,
        allow_undelegation: bool,
    ) -> Result<Signature> {
        let account = self.base.account(&cell).await?.context("delegated cell missing")?;
        self.base
            .submit_and_confirm_with(
                &self.payer,
                &[&self.validator],
                &[dpi::instruction::commit_finalize(
                    self.validator.pubkey(),
                    self.cluster,
                    cell,
                    CommitFinalizeArgs {
                        commit_seq,
                        allow_undelegation,
                        payload_kind: CommitPayloadKind::FullData.value(),
                        payload: account.data,
                    },
                )?],
            )
            .await
    }
}
