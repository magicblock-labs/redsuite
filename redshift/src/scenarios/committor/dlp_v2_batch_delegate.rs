use std::{collections::BTreeSet, mem::size_of, rc::Rc};

use anyhow::{ensure, Context};
use delegation_program_interface::{
    self as dpi, CommitInlineArgs, CommitPayloadKind, CommitStagedArgs, WriteBufferArgs,
};
use dpi::instruction::CommitManyEntry;
use instruction::{AccountMeta, Instruction};
use keypair::Keypair;
use message::{v0, AddressLookupTableAccount, VersionedMessage};
use redsuite_core::{
    api::{transaction_logs, transaction_meta},
    programs::{CellHeader, CellId, FixtureInstruction, REDSHIFT},
    random, BaseCtx, ChainCtx, PrivateErScenario, Result,
};
use signer::Signer;
use solana_address_lookup_table_interface::instruction::{
    create_lookup_table, extend_lookup_table,
};
use transaction::versioned::VersionedTransaction;

use super::v2::print_base_logs;

const BATCH_CASES: [(BatchPayloadSize, &[usize]); 2] = [
    (BatchPayloadSize::Total(8 * 1024), &[1, 5, 10, 20]),
    (BatchPayloadSize::PerAccount(128), &[16]),
];
const COMPUTE_UNIT_LIMIT: u32 = 1_400_000;
const LOOKUP_TABLE_EXTEND_SIZE: usize = 20;
const CU_LABEL_WIDTH: usize = 30;
const WRITE_CHUNK_SIZE: usize = 800;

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

#[derive(Clone, Copy)]
enum BatchPayloadSize {
    /// The existing case: divide this total among all accounts in the batch.
    Total(usize),
    /// Give every account this much data.
    PerAccount(usize),
}

impl BatchPayloadSize {
    fn account_len(self, count: usize, index: usize) -> usize {
        match self {
            Self::Total(total) => total / count + usize::from(index < total % count),
            Self::PerAccount(len) => len,
        }
    }

    fn description(self, count: usize) -> String {
        match self {
            Self::Total(total) => format!("{total} bytes total"),
            Self::PerAccount(len) => {
                format!("{len} bytes/account ({} bytes total)", len * count)
            }
        }
    }
}

struct DelegationBatch {
    count: usize,
    payload_case: usize,
    ids: Vec<CellId>,
    instruction: Instruction,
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
        let mut batches = Vec::new();
        for (payload_case, (payload_size, counts)) in BATCH_CASES.into_iter().enumerate() {
            for &count in counts {
                let ids: Vec<_> = (next_index..next_index + count as u64)
                    .map(|index| CellId::new(self.payer.pubkey(), index))
                    .collect();
                next_index += count as u64;

                for (index, id) in ids.iter().enumerate() {
                    let space = payload_size.account_len(count, index);
                    ensure!(space >= CellHeader::SIZE);
                    let (create, _) = REDSHIFT.create(self.payer.pubkey(), *id, space as u32);
                    self.base.submit_and_confirm(&self.payer, &[create]).await?;
                }
                batches.push(DelegationBatch {
                    count,
                    payload_case,
                    ids: ids.clone(),
                    instruction: REDSHIFT.delegate_v2_many(self.payer.pubkey(), &ids, self.cluster),
                });
            }
        }

        let mut lookup_tables = Vec::with_capacity(BATCH_CASES.len());
        for payload_case in 0..BATCH_CASES.len() {
            let mut addresses = batches
                .iter()
                .filter(|batch| batch.payload_case == payload_case)
                .flat_map(|batch| &batch.instruction.accounts)
                .filter(|meta| !meta.is_signer)
                .map(|meta| meta.pubkey)
                .collect::<BTreeSet<_>>();
            for batch in batches.iter().filter(|batch| batch.payload_case == payload_case) {
                addresses.extend(batch.ids.iter().map(|id| {
                    dpi::payload_buffer_pda(
                        &self.validator.pubkey(),
                        &REDSHIFT.pda(*id).0.to_bytes(),
                    )
                }));
                addresses.insert(dpi::payload_buffer_pda(
                    &self.validator.pubkey(),
                    &batch_buffer_id(batch.count, batch.payload_case),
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
            lookup_tables.push(AddressLookupTableAccount { key: lookup_table, addresses });
        }

        for batch in batches {
            let count = batch.count;
            let (payload_size, _) = BATCH_CASES[batch.payload_case];
            let description = payload_size.description(count);
            eprintln!(
                "{count} {}: {description}",
                if count == 1 { "account" } else { "accounts" }
            );
            let lookup_table = &lookup_tables[batch.payload_case];

            let instructions = [compute_unit_limit(), batch.instruction.clone()];
            let message = v0::Message::try_compile(
                &self.payer.pubkey(),
                &instructions,
                std::slice::from_ref(lookup_table),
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
                eprintln!(
                    "  {:<CU_LABEL_WIDTH$} rejected before DLP CPI (invoke_signed allows at most 16 signers)",
                    "DelegateInline"
                );
                eprintln!();
                continue;
            }
            if let Err(error) = outcome {
                print_base_logs(
                    &self.base,
                    &format!("DelegateInline {count} accounts ({description})"),
                    &[signature],
                )
                .await;
                return Err(error.into());
            }
            self.print_batch_cu("DelegateInline", signature, 1, count, None).await?;

            let source_buffer = sdk::delegation::delegation_buffer_pda(
                &REDSHIFT.id(),
                &REDSHIFT.pda(batch.ids[0]).0,
            );
            for id in &batch.ids {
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

            self.compare_commits(&batch, lookup_table, 1, CommitPayloadKind::Diff).await?;
            if count == 16 {
                self.compare_commits(&batch, lookup_table, 5, CommitPayloadKind::FullData)
                    .await?;
            }
            eprintln!();
        }
        Ok(())
    }
}

impl DlpV2BatchDelegate {
    async fn compare_commits(
        &self,
        batch: &DelegationBatch,
        lookup_table: &AddressLookupTableAccount,
        first_seq: u32,
        kind: CommitPayloadKind,
    ) -> Result<()> {
        let count = batch.count;
        let updates = self.commit_updates(&batch.ids, kind).await?;
        let instructions = updates
            .iter()
            .map(|update| {
                dpi::instruction::commit_inline(
                    self.validator.pubkey(),
                    self.cluster,
                    update.account,
                    CommitInlineArgs {
                        commit_seq: first_seq,
                        allow_undelegation: false,
                        payload_kind: kind.value(),
                        payload: update.payload.clone(),
                    },
                )
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let label = format!("CommitInline × {count} ({kind:?})");
        let signature = self
            .submit_inline_commits(&label, batch, first_seq, instructions, lookup_table)
            .await?;
        self.print_batch_cu(&label, signature, count, count, Some((kind, &updates)))
            .await?;
        self.assert_updates(&updates).await?;

        let commit_seq = first_seq + 1;
        let updates = self.commit_updates(&batch.ids, kind).await?;
        let entries = commit_many_entries(&updates, commit_seq, kind);
        let instruction =
            dpi::instruction::commit_many_inline(self.validator.pubkey(), self.cluster, &entries)?;
        let label = format!("CommitManyInline ({kind:?})");
        let signature = self
            .submit_inline_commits(&label, batch, commit_seq, vec![instruction], lookup_table)
            .await?;
        self.print_batch_cu(&label, signature, 1, count, Some((kind, &updates))).await?;
        self.assert_updates(&updates).await?;

        self.compare_staged_commits(
            &batch.ids,
            batch.payload_case,
            lookup_table,
            first_seq + 2,
            kind,
        )
        .await
    }

    async fn submit_inline_commits(
        &self,
        label: &str,
        batch: &DelegationBatch,
        seq: u32,
        mut instructions: Vec<Instruction>,
        lookup_table: &AddressLookupTableAccount,
    ) -> Result<signature::Signature> {
        // Sixteen full account images exceed a transaction packet. Use the same CPI
        // for both encodings so each row measures the actual inline DLP instructions.
        if batch.count == 16 {
            let buffer_id = batch_buffer_id(batch.count, batch.payload_case);
            let buffer = dpi::payload_buffer_pda(&self.validator.pubkey(), &buffer_id);
            let mut bytes = Vec::new();
            for ix in &mut instructions {
                let start = dpi::PayloadBuffer::OFFSET_PAYLOAD_BYTES + bytes.len();
                bytes.extend_from_slice(&ix.data);
                let end = dpi::PayloadBuffer::OFFSET_PAYLOAD_BYTES + bytes.len();
                ix.data = FixtureInstruction::InvokeInlineCommit {
                    start: start.try_into()?,
                    end: end.try_into()?,
                }
                .into_data();
                ix.accounts.splice(
                    0..0,
                    [
                        AccountMeta::new_readonly(buffer, false),
                        AccountMeta::new_readonly(ix.program_id, false),
                    ],
                );
                ix.program_id = REDSHIFT.id();
            }
            self.upload_payload(buffer_id, seq.into(), &bytes).await?;
        }
        self.submit_commit_transaction(label, instructions, lookup_table).await
    }

    async fn compare_staged_commits(
        &self,
        ids: &[CellId],
        payload_case: usize,
        lookup_table: &AddressLookupTableAccount,
        commit_seq: u32,
        payload_kind: CommitPayloadKind,
    ) -> Result<()> {
        let count = ids.len();
        let updates = self.commit_updates(ids, payload_kind).await?;
        for update in &updates {
            self.upload_payload(
                update.account.to_bytes(),
                commit_seq.into(),
                &update.payload,
            )
            .await?;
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
                        commit_seq,
                        payload_generation: commit_seq.into(),
                        allow_undelegation: false,
                        payload_kind: payload_kind.value(),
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
        self.print_batch_cu(
            &format!("CommitStaged × {count} ({payload_kind:?})"),
            signature,
            count,
            count,
            Some((payload_kind, &updates)),
        )
        .await?;
        self.assert_updates(&updates).await?;

        let commit_seq = commit_seq + 1;
        let updates = self.commit_updates(ids, payload_kind).await?;
        let entries = commit_many_entries(&updates, commit_seq, payload_kind);
        let buffer_id = batch_buffer_id(count, payload_case);
        let payload_buffer = dpi::payload_buffer_pda(&self.validator.pubkey(), &buffer_id);
        let commit = dpi::instruction::commit_many_staged(
            self.validator.pubkey(),
            self.cluster,
            payload_buffer,
            commit_seq.into(),
            &entries,
        )?;
        self.upload_payload(buffer_id, commit_seq.into(), &commit.payload).await?;
        let signature = self
            .submit_commit_transaction(
                &format!("CommitManyStaged for {count} accounts"),
                vec![commit.instruction],
                lookup_table,
            )
            .await?;
        self.print_batch_cu(
            &format!("CommitManyStaged ({payload_kind:?})"),
            signature,
            1,
            count,
            Some((payload_kind, &updates)),
        )
        .await?;
        self.assert_updates(&updates).await
    }

    async fn commit_updates(
        &self,
        ids: &[CellId],
        payload_kind: CommitPayloadKind,
    ) -> Result<Vec<CommitUpdate>> {
        let mut updates = Vec::with_capacity(ids.len());
        for (index, id) in ids.iter().enumerate() {
            let account = REDSHIFT.pda(*id).0;
            let current =
                self.base.account(&account).await?.context("delegated account missing")?;
            ensure!(current.data.len() >= size_of::<u64>());
            let mut expected_data = current.data.clone();
            // Toggle the same bits each round. Both encodings start from identical
            // bytes and apply the same change for each of the four comparisons.
            let mask = ((1_u64 << 32) | index as u64).to_le_bytes();
            let offset = expected_data.len() - mask.len();
            for (byte, mask) in expected_data[offset..].iter_mut().zip(mask) {
                *byte ^= mask;
            }
            let payload = match payload_kind {
                CommitPayloadKind::Diff => {
                    dpi::diff::compute_diff(&current.data, &expected_data).to_vec()
                }
                CommitPayloadKind::FullData => expected_data.clone(),
            };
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
        for offset in (0..payload.len().max(1)).step_by(WRITE_CHUNK_SIZE) {
            let end = (offset + WRITE_CHUNK_SIZE).min(payload.len());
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
                            offset: offset as u32,
                            chunk: payload[offset..end].to_vec(),
                        },
                    )],
                )
                .await?;
        }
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

    async fn print_batch_cu(
        &self,
        label: &str,
        signature: signature::Signature,
        expected_invocations: usize,
        account_count: usize,
        commit: Option<(CommitPayloadKind, &[CommitUpdate])>,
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
        let mut diff_column = String::new();
        if let Some((CommitPayloadKind::Diff, updates)) = commit {
            let mut segments = 0;
            let mut bytes = 0;
            for update in updates {
                segments += dpi::diff::DiffSet::try_new(&update.payload)?.segments_count();
                bytes += update.payload.len();
            }
            diff_column = format!(
                "  diff segments: {segments:>2} total  {:>4.2}/account  \
                 encoded bytes: {bytes:>3} total  {:>5.2}/account",
                segments as f64 / account_count as f64,
                bytes as f64 / account_count as f64,
            );
        }
        eprintln!(
            "  {label:<CU_LABEL_WIDTH$} {total:>6} CU total  {:>5} CU/account{diff_column}",
            total / account_count as u64
        );
        Ok(())
    }
}

fn commit_many_entries<'a>(
    updates: &'a [CommitUpdate],
    commit_seq: u32,
    payload_kind: CommitPayloadKind,
) -> Vec<CommitManyEntry<'a>> {
    updates
        .iter()
        .map(|update| CommitManyEntry {
            delegated_account: update.account,
            commit_seq,
            allow_undelegation: false,
            payload_kind,
            payload: &update.payload,
        })
        .collect()
}

fn batch_buffer_id(count: usize, payload_case: usize) -> [u8; 32] {
    let mut buffer_id = [0; 32];
    buffer_id[..12].copy_from_slice(b"commit-many\0");
    buffer_id[12..20].copy_from_slice(&(count as u64).to_le_bytes());
    buffer_id[20..28].copy_from_slice(&(payload_case as u64).to_le_bytes());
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
