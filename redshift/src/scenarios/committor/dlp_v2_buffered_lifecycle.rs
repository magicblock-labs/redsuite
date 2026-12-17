use std::rc::Rc;

use anyhow::{ensure, Context};
use delegation_program_interface::{
    self as dpi, CommitPayloadKind, CommitStagedArgs, UndelegateArgs, WriteBufferArgs,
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

use super::v2::{print_base_logs, print_dlp_cu};

const SURPLUS_LAMPORTS: u64 = 1_000_000;
const DIRECT_BASE_TOP_UP: u64 = 10_000;

pub struct DlpV2BufferedLifecycle {
    base: Rc<BaseCtx>,
    payer: Keypair,
    validator: Keypair,
    cluster: Pubkey,
}

impl PrivateErScenario for DlpV2BufferedLifecycle {
    async fn setup(base: Rc<BaseCtx>, _: ()) -> Result<Self> {
        let mut rng = random::rng(
            base.config().seed,
            &["redshift", "dlp_v2_buffered_lifecycle"],
            0,
        );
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

        let signatures = self.commit(cell, 1, false).await?;
        let write_label = format!("WriteBuffer ({data_len} bytes)");
        let commit_label = format!("CommitStaged ({data_len} bytes)");
        print_dlp_cu(&self.base, &[&write_label, &commit_label], &signatures).await?;
        let payload_buffer = dpi::payload_buffer_pda(&self.validator.pubkey(), &cell.to_bytes());
        let buffer_data_len = self
            .base
            .account(&payload_buffer)
            .await?
            .context("payload buffer missing after first commit")?
            .data
            .len();
        ensure!(
            self.base.account(&cell).await?.context("delegated cell missing")?.lamports
                == base_lamports
        );

        let final_commit_seq = 2;
        let signatures = self.commit(cell, final_commit_seq, true).await?;
        let write_label = format!("WriteBuffer (undelegation, {data_len} bytes)");
        let commit_label = format!("CommitStaged (undelegation, {data_len} bytes)");
        print_dlp_cu(&self.base, &[&write_label, &commit_label], &signatures).await?;
        ensure!(
            self.base
                .account(&payload_buffer)
                .await?
                .context("reused payload buffer missing")?
                .data
                .len()
                == buffer_data_len
        );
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
                        payload_generation: None,
                    },
                )?],
            )
            .await?;
        let label = format!("Undelegate ({data_len} bytes)");
        print_dlp_cu(&self.base, &[&label], &[undelegate]).await?;
        print_base_logs(&self.base, &label, &[undelegate]).await;

        let close = self
            .base
            .submit_and_confirm_with(
                &self.payer,
                &[&self.validator],
                &[dpi::instruction::close_buffer(
                    self.validator.pubkey(),
                    cell.to_bytes(),
                    self.payer.pubkey(),
                    u64::from(final_commit_seq),
                )?],
            )
            .await?;
        print_dlp_cu(&self.base, &["CloseBuffer"], &[close]).await?;
        ensure!(self.base.account(&payload_buffer).await?.is_none());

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

impl DlpV2BufferedLifecycle {
    async fn commit(
        &self,
        cell: Pubkey,
        commit_seq: u32,
        allow_undelegation: bool,
    ) -> Result<[Signature; 2]> {
        let account = self.base.account(&cell).await?.context("delegated cell missing")?;
        let total_len = u32::try_from(account.data.len()).context("cell data exceeds u32")?;
        let write = self
            .base
            .submit_and_confirm_with(
                &self.payer,
                &[&self.validator],
                &[dpi::instruction::write_buffer(
                    self.payer.pubkey(),
                    self.validator.pubkey(),
                    WriteBufferArgs {
                        buffer_id: cell.to_bytes(),
                        generation: u64::from(commit_seq),
                        total_len,
                        offset: 0,
                        chunk: account.data,
                    },
                )],
            )
            .await?;
        let finalize = self
            .base
            .submit_and_confirm_with(
                &self.payer,
                &[&self.validator],
                &[dpi::instruction::commit_staged(
                    self.validator.pubkey(),
                    self.cluster,
                    cell,
                    dpi::payload_buffer_pda(&self.validator.pubkey(), &cell.to_bytes()),
                    CommitStagedArgs {
                        commit_seq,
                        payload_generation: u64::from(commit_seq),
                        allow_undelegation,
                        payload_kind: CommitPayloadKind::FullData.value(),
                    },
                )?],
            )
            .await?;
        Ok([write, finalize])
    }
}
