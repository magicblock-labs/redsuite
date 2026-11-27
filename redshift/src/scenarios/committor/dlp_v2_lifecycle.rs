use std::rc::Rc;

use anyhow::{ensure, Context};
use delegation_program_interface::{self as dpi, CommitFinalizeArgs, CommitPayloadKind};
use keypair::Keypair;
use pubkey::Pubkey;
use redsuite_core::{
    programs::{CellHeader, CellId, REDSHIFT},
    random, BaseCtx, ChainCtx, PrivateErScenario, Result,
};
use signature::Signature;
use signer::Signer;

use super::v2::print_dlp_cu;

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
        let validator = random::keypair(&mut rng);
        let cluster_id = random::keypair(&mut rng);
        base.submit_and_confirm_with(
            &payer,
            &[&cluster_id],
            &[dpi::instruction_builder::init_delegation_cluster(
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
        let delegate = self
            .base
            .submit_and_confirm(
                &self.payer,
                &[REDSHIFT.delegate_v2(self.payer.pubkey(), id, self.cluster)],
            )
            .await?;
        print_dlp_cu(&self.base, &["Delegate"], &[delegate]).await?;

        let commit = self.commit(cell, 1, false).await?;
        print_dlp_cu(&self.base, &["CommitFinalize"], &[commit]).await?;

        let commit = self.commit(cell, 2, true).await?;
        print_dlp_cu(&self.base, &["CommitFinalize (undelegation)"], &[commit]).await?;

        let undelegate = self
            .base
            .submit_and_confirm_with(
                &self.payer,
                &[&self.validator],
                &[dpi::instruction_builder::undelegate(
                    self.validator.pubkey(),
                    cell,
                    REDSHIFT.id(),
                    self.cluster,
                    self.payer.pubkey(),
                )?],
            )
            .await?;
        print_dlp_cu(&self.base, &["Undelegate"], &[undelegate]).await?;

        let account = self.base.account(&cell).await?.context("undelegated cell missing")?;
        ensure!(account.owner == REDSHIFT.id());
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
                &[dpi::instruction_builder::commit_finalize(
                    self.validator.pubkey(),
                    self.cluster,
                    cell,
                    CommitFinalizeArgs {
                        commit_seq,
                        lamports: account.lamports,
                        owner: REDSHIFT.id(),
                        allow_undelegation,
                        payload_kind: CommitPayloadKind::FullData.value(),
                        payload_alignment_padding: 0,
                        payload: account.data,
                    },
                )?],
            )
            .await
    }
}
