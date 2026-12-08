use std::{collections::BTreeSet, rc::Rc};

use anyhow::{ensure, Context};
use delegation_program_interface as dpi;
use instruction::Instruction;
use keypair::Keypair;
use message::{v0, AddressLookupTableAccount, VersionedMessage};
use redsuite_core::{
    api::{transaction_logs, transaction_meta},
    programs::{CellHeader, CellId, REDSHIFT},
    random, BaseCtx, ChainCtx, PrivateErScenario, Result,
};
use signer::Signer;
use solana_address_lookup_table_interface::instruction::{
    create_lookup_table, extend_lookup_table,
};
use transaction::versioned::VersionedTransaction;

use super::v2::{print_base_logs, print_dlp_cu};

const BATCH_SIZES: [usize; 5] = [1, 5, 10, 16, 20];
const BATCH_PAYLOAD_LEN: usize = 8 * 1024;
const COMPUTE_UNIT_LIMIT: u32 = 1_400_000;
const LOOKUP_TABLE_EXTEND_SIZE: usize = 20;

pub struct DlpV2BatchDelegate {
    base: Rc<BaseCtx>,
    payer: Keypair,
    cluster: pubkey::Pubkey,
}

impl PrivateErScenario for DlpV2BatchDelegate {
    async fn setup(base: Rc<BaseCtx>, _: ()) -> Result<Self> {
        let mut rng = random::rng(
            base.config().seed,
            &["redshift", "dlp_v2_batch_delegate"],
            0,
        );
        let payer = base.seeded_payer(&mut rng, crate::PAYER_LAMPORTS).await?;
        let cluster_id = random::keypair(&mut rng);
        base.submit_and_confirm_with(
            &payer,
            &[&cluster_id],
            &[dpi::instruction::init_delegation_cluster(
                payer.pubkey(),
                cluster_id.pubkey(),
                dpi::InitDelegationClusterArgs {
                    current_validator: random::keypair(&mut rng).pubkey(),
                    validator_rotation_authority: payer.pubkey(),
                    challenge_config: None,
                },
            )],
        )
        .await?;
        Ok(Self {
            base,
            payer,
            cluster: dpi::delegation_cluster_pda(&cluster_id.pubkey()),
        })
    }

    async fn run(self) -> Result<()> {
        let mut next_index = 0_u64;
        let mut batches = Vec::with_capacity(BATCH_SIZES.len());
        for count in BATCH_SIZES {
            let ids: Vec<_> = (next_index..next_index + count as u64)
                .map(|index| CellId::new(self.payer.pubkey(), index))
                .collect();
            next_index += count as u64;

            let base_space = BATCH_PAYLOAD_LEN / count;
            let extra_bytes = BATCH_PAYLOAD_LEN % count;
            for (index, id) in ids.iter().enumerate() {
                let space = base_space + usize::from(index < extra_bytes);
                ensure!(space >= CellHeader::SIZE);
                let (create, _) = REDSHIFT.create(self.payer.pubkey(), *id, space as u32);
                self.base.submit_and_confirm(&self.payer, &[create]).await?;
            }
            batches.push((
                count,
                BATCH_PAYLOAD_LEN,
                ids.clone(),
                REDSHIFT.delegate_v2_many(self.payer.pubkey(), &ids, self.cluster),
            ));
        }

        let addresses: Vec<_> = batches
            .iter()
            .flat_map(|(_, _, _, instruction)| &instruction.accounts)
            .filter(|meta| !meta.is_signer)
            .map(|meta| meta.pubkey)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let recent_slot = self.base.api().get_slot().await?;
        let (create, lookup_table) =
            create_lookup_table(self.payer.pubkey(), self.payer.pubkey(), recent_slot);
        self.base.submit_and_confirm(&self.payer, &[create]).await?;
        for chunk in addresses.chunks(LOOKUP_TABLE_EXTEND_SIZE) {
            self.base
                .submit_and_confirm(
                    &self.payer,
                    &[extend_lookup_table(
                        lookup_table,
                        self.payer.pubkey(),
                        Some(self.payer.pubkey()),
                        chunk.to_vec(),
                    )],
                )
                .await?;
        }
        let extended_slot = self.base.api().get_slot().await?;
        self.base.api().await_slot(extended_slot + 1).await?;
        let lookup_table = AddressLookupTableAccount { key: lookup_table, addresses };

        for (count, payload_len, ids, instruction) in batches {
            let instructions = [compute_unit_limit(), instruction];
            let message = v0::Message::try_compile(
                &self.payer.pubkey(),
                &instructions,
                std::slice::from_ref(&lookup_table),
                self.base.api().get_latest_blockhash().await?,
            )?;
            let transaction =
                VersionedTransaction::try_new(VersionedMessage::V0(message), &[&self.payer])?;
            let signature = transaction.signatures[0];
            self.base.api().try_send_versioned_transaction(&transaction).await??;
            let outcome = self.base.api().try_confirm(&signature).await?;
            if count == 20 {
                ensure!(outcome.is_err(), "20-account batch unexpectedly succeeded");
                let transaction = self.base.api().await_transaction(&signature).await?;
                ensure!(
                    transaction_logs(transaction_meta(&transaction)?)
                        .iter()
                        .any(|log| log.ends_with("failed: invalid program argument")),
                    "20-account batch failed for an unexpected reason"
                );
                println!(
                    "DelegateInline 20 accounts ({payload_len} bytes): rejected by the SDK before DLP CPI (invoke_signed allows at most 16 signers)"
                );
                continue;
            }
            if let Err(error) = outcome {
                print_base_logs(
                    &self.base,
                    &format!("DelegateInline {count} accounts ({payload_len} bytes)"),
                    &[signature],
                )
                .await;
                return Err(error.into());
            }
            let label = format!("DelegateInline {count} accounts ({payload_len} bytes)");
            print_dlp_cu(&self.base, &[label.as_str()], &[signature]).await?;

            let source_buffer =
                sdk::delegation::delegation_buffer_pda(&REDSHIFT.id(), &REDSHIFT.pda(ids[0]).0);
            for id in &ids {
                let cell = REDSHIFT.pda(*id).0;
                let account =
                    self.base.account(&cell).await?.context("delegated account missing")?;
                ensure!(
                    account.owner == dpi::id(),
                    "delegated account has wrong owner"
                );
                ensure!(
                    CellHeader::try_decode(&account.data)?.id == *id,
                    "delegated account data changed"
                );
                ensure!(self.base.account(&dpi::delegation_state_pda(&cell)).await?.is_some());
            }
            ensure!(
                self.base.account(&source_buffer).await?.is_none(),
                "source buffer was not closed"
            );
        }
        Ok(())
    }
}

fn compute_unit_limit() -> Instruction {
    let mut data = vec![2];
    data.extend_from_slice(&COMPUTE_UNIT_LIMIT.to_le_bytes());
    Instruction {
        program_id: sdk_ids::compute_budget::ID,
        accounts: Vec::new(),
        data,
    }
}
