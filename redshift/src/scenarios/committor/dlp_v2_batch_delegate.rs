use std::{collections::BTreeSet, mem::size_of, rc::Rc};

use anyhow::{ensure, Context};
use delegation_program_interface::{
    self as dpi, CommitInlineArgs, CommitPayloadKind, CommitStagedArgs, WriteBufferArgs,
};
use dpi::instruction::CommitManyEntry;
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
    validator: Keypair,
    cluster: pubkey::Pubkey,
}

struct CommitUpdate {
    account: pubkey::Pubkey,
    payload: Vec<u8>,
    expected_data: Vec<u8>,
}

impl PrivateErScenario for DlpV2BatchDelegate {
    async fn setup(base: Rc<BaseCtx>, _: ()) -> Result<Self> {
        let mut rng = random::rng(
            base.config().seed,
            &["redshift", "dlp_v2_batch_delegate"],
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

        let mut addresses = batches
            .iter()
            .flat_map(|(_, _, _, instruction)| &instruction.accounts)
            .filter(|meta| !meta.is_signer)
            .map(|meta| meta.pubkey)
            .collect::<BTreeSet<_>>();
        for (count, _, ids, _) in &batches {
            addresses.extend(ids.iter().map(|id| {
                dpi::payload_buffer_pda(&self.validator.pubkey(), &REDSHIFT.pda(*id).0.to_bytes())
            }));
            addresses.insert(dpi::payload_buffer_pda(
                &self.validator.pubkey(),
                &batch_buffer_id(*count),
            ));
        }
        let addresses = addresses.into_iter().collect::<Vec<_>>();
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

            self.compare_commits(count, &ids, &lookup_table).await?;
        }
        Ok(())
    }
}

impl DlpV2BatchDelegate {
    async fn compare_commits(
        &self,
        count: usize,
        ids: &[CellId],
        lookup_table: &AddressLookupTableAccount,
    ) -> Result<()> {
        let updates = self.commit_updates(ids, 1).await?;
        let instructions = updates
            .iter()
            .map(|update| {
                dpi::instruction::commit_inline(
                    self.validator.pubkey(),
                    self.cluster,
                    update.account,
                    CommitInlineArgs {
                        commit_seq: 1,
                        allow_undelegation: false,
                        payload_kind: CommitPayloadKind::Diff.value(),
                        payload: update.payload.clone(),
                    },
                )
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let signature = self
            .submit_commit_transaction(
                &format!("repeated CommitInline for {count} accounts"),
                instructions,
                lookup_table,
            )
            .await?;
        self.print_commit_cu(&format!("CommitInline × {count}"), signature, count, count)
            .await?;
        self.assert_updates(&updates).await?;

        let updates = self.commit_updates(ids, 2).await?;
        let entries = commit_many_entries(&updates, 2);
        let signature = self
            .submit_commit_transaction(
                &format!("CommitManyInline for {count} accounts"),
                vec![dpi::instruction::commit_many_inline(
                    self.validator.pubkey(),
                    self.cluster,
                    &entries,
                )?],
                lookup_table,
            )
            .await?;
        self.print_commit_cu(
            &format!("CommitManyInline {count} accounts"),
            signature,
            1,
            count,
        )
        .await?;
        self.assert_updates(&updates).await?;

        let updates = self.commit_updates(ids, 3).await?;
        for update in &updates {
            self.upload_payload(update.account.to_bytes(), 3, &update.payload).await?;
        }
        let instructions = updates
            .iter()
            .map(|update| {
                dpi::instruction::commit_staged(
                    self.validator.pubkey(),
                    self.cluster,
                    update.account,
                    dpi::payload_buffer_pda(&self.validator.pubkey(), &update.account.to_bytes()),
                    CommitStagedArgs {
                        commit_seq: 3,
                        payload_generation: 3,
                        allow_undelegation: false,
                        payload_kind: CommitPayloadKind::Diff.value(),
                    },
                )
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let signature = self
            .submit_commit_transaction(
                &format!("repeated CommitStaged for {count} accounts"),
                instructions,
                lookup_table,
            )
            .await?;
        self.print_commit_cu(&format!("CommitStaged × {count}"), signature, count, count)
            .await?;
        self.assert_updates(&updates).await?;

        let updates = self.commit_updates(ids, 4).await?;
        let entries = commit_many_entries(&updates, 4);
        let buffer_id = batch_buffer_id(count);
        let payload_buffer = dpi::payload_buffer_pda(&self.validator.pubkey(), &buffer_id);
        let commit = dpi::instruction::commit_many_staged(
            self.validator.pubkey(),
            self.cluster,
            payload_buffer,
            4,
            &entries,
        )?;
        self.upload_payload(buffer_id, 4, &commit.payload).await?;
        let signature = self
            .submit_commit_transaction(
                &format!("CommitManyStaged for {count} accounts"),
                vec![commit.instruction],
                lookup_table,
            )
            .await?;
        self.print_commit_cu(
            &format!("CommitManyStaged {count} accounts"),
            signature,
            1,
            count,
        )
        .await?;
        self.assert_updates(&updates).await
    }

    async fn commit_updates(&self, ids: &[CellId], round: u32) -> Result<Vec<CommitUpdate>> {
        let mut updates = Vec::with_capacity(ids.len());
        for (index, id) in ids.iter().enumerate() {
            let account = REDSHIFT.pda(*id).0;
            let current =
                self.base.account(&account).await?.context("delegated account missing")?;
            ensure!(current.data.len() >= size_of::<u64>());
            let mut expected_data = current.data.clone();
            let marker = ((u64::from(round) << 32) | index as u64).to_le_bytes();
            let offset = expected_data.len() - marker.len();
            expected_data[offset..].copy_from_slice(&marker);
            let payload = dpi::diff::compute_diff(&current.data, &expected_data).to_vec();
            updates.push(CommitUpdate { account, payload, expected_data });
        }
        Ok(updates)
    }

    async fn assert_updates(&self, updates: &[CommitUpdate]) -> Result<()> {
        for update in updates {
            ensure!(
                self.base
                    .account(&update.account)
                    .await?
                    .context("committed account missing")?
                    .data
                    == update.expected_data,
                "committed account data does not match"
            );
        }
        Ok(())
    }

    async fn upload_payload(
        &self,
        buffer_id: [u8; 32],
        generation: u64,
        payload: &[u8],
    ) -> Result<()> {
        self.base
            .submit_and_confirm_with(
                &self.payer,
                &[&self.validator],
                &[dpi::instruction::write_buffer(
                    self.payer.pubkey(),
                    self.validator.pubkey(),
                    WriteBufferArgs {
                        buffer_id,
                        generation,
                        total_len: payload.len() as u32,
                        offset: 0,
                        chunk: payload.to_vec(),
                    },
                )],
            )
            .await?;
        Ok(())
    }

    async fn submit_commit_transaction(
        &self,
        phase: &str,
        instructions: Vec<Instruction>,
        lookup_table: &AddressLookupTableAccount,
    ) -> Result<signature::Signature> {
        let instructions =
            std::iter::once(compute_unit_limit()).chain(instructions).collect::<Vec<_>>();
        let message = v0::Message::try_compile(
            &self.payer.pubkey(),
            &instructions,
            std::slice::from_ref(lookup_table),
            self.base.api().get_latest_blockhash().await?,
        )?;
        let transaction = VersionedTransaction::try_new(
            VersionedMessage::V0(message),
            &[&self.payer, &self.validator],
        )?;
        let signature = transaction.signatures[0];
        self.base.api().try_send_versioned_transaction(&transaction).await??;
        if let Err(error) = self.base.api().try_confirm(&signature).await? {
            print_base_logs(&self.base, phase, &[signature]).await;
            return Err(error.into());
        }
        Ok(signature)
    }

    async fn print_commit_cu(
        &self,
        label: &str,
        signature: signature::Signature,
        expected_invocations: usize,
        account_count: usize,
    ) -> Result<()> {
        let transaction = self.base.api().await_transaction(&signature).await?;
        let prefix = format!("Program {} consumed ", dpi::id());
        let consumed = transaction_logs(transaction_meta(&transaction)?)
            .iter()
            .filter_map(|log| {
                log.strip_prefix(&prefix)
                    .and_then(|rest| rest.split_once(" of "))
                    .and_then(|(consumed, _)| consumed.parse::<u64>().ok())
            })
            .collect::<Vec<_>>();
        ensure!(
            consumed.len() == expected_invocations,
            "expected {expected_invocations} DLP invocations, found {}",
            consumed.len()
        );
        let total = consumed.iter().sum::<u64>();
        eprintln!(
            "{label}: {total} CU total ({} CU/account)",
            total / account_count as u64
        );
        Ok(())
    }
}

fn commit_many_entries<'a>(
    updates: &'a [CommitUpdate],
    commit_seq: u32,
) -> Vec<CommitManyEntry<'a>> {
    updates
        .iter()
        .map(|update| CommitManyEntry {
            delegated_account: update.account,
            commit_seq,
            allow_undelegation: false,
            payload_kind: CommitPayloadKind::Diff,
            payload: &update.payload,
        })
        .collect()
}

fn batch_buffer_id(count: usize) -> [u8; 32] {
    let mut buffer_id = [0; 32];
    buffer_id[..12].copy_from_slice(b"commit-many\0");
    buffer_id[12..20].copy_from_slice(&(count as u64).to_le_bytes());
    buffer_id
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
