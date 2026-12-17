use std::{
    collections::BTreeMap,
    rc::Rc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, ensure, Context};
use futures_util::future::join_all;
use hash::Hash;
use pubkey::Pubkey;
use redsuite_core::{
    api::{encode, transaction_meta},
    programs::{CellHeader, REDLINE},
    redline::Accounts,
    rpc_types::{
        config::{
            RpcBlockConfig, RpcSignaturesForAddressConfig, RpcTransactionConfig,
            RpcTransactionLogsFilter,
        },
        request::RpcRequest,
        response::{
            Response, RpcBlockhash, RpcConfirmedTransactionStatusWithSignature, RpcKeyedAccount,
            RpcLogsResponse, RpcSignatureResult, SlotInfo,
        },
    },
    system,
    transport::{events::EventSubscriptions, wsraw::RawWs, NETWORK_TIMEOUT},
    wait, BaseCtx, ChainCtx, ErCtx, Result, Scenario, TxSender,
};
use serde::Deserialize;
use signature::Signature;
use signer::Signer;
use solana_account_decoder_client_types::UiAccount;
use solana_commitment_config::CommitmentConfig;
use solana_transaction_status_client_types::{
    EncodedConfirmedTransactionWithStatusMeta, TransactionDetails, UiConfirmedBlock,
    UiTransactionEncoding,
};
use tracing::instrument;
use transaction::Transaction;

use crate::ACCOUNT_SPACE;

const WRITES: usize = 16;
const PAYERS: usize = 2;
const PAYER_LAMPORTS: u64 = 2_000_000_000;
const FIRST_ID: u64 = 1_000;
const ACCOUNTS_PER_CALL: usize = 100;
const HISTORY_LIMIT: usize = 16;
const BURST_DEADLINE: Duration = Duration::from_secs(20);
const LEDGER_SETTLE_SLOTS: u64 = 10;

const ACCOUNT_LAMPORTS: u64 = 1_000_000_000;
const TRANSFER_LAMPORTS: u64 = 10_000;
const SEQUENTIAL_TRANSFERS: u64 = 2;
const RAW_FIRST_TIMEOUT: Duration = Duration::from_secs(3);
const RAW_DRAIN_TIMEOUT: Duration = Duration::from_millis(300);
const RAW_SILENCE_TIMEOUT: Duration = Duration::from_millis(700);

/// One distinct account update, linking its expected value to wire
/// transaction and history evidence.
struct Write {
    address: Pubkey,
    id: u64,
    transaction: Transaction,
    signature: Signature,
}

/// Only the delegation-status field needed to contrast delegated cells with ordinary payers.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawDelegationStatus {
    is_delegated: bool,
}

fn confirmed() -> CommitmentConfig {
    CommitmentConfig::confirmed()
}

fn block_config() -> RpcBlockConfig {
    RpcBlockConfig {
        encoding: Some(UiTransactionEncoding::Base64),
        transaction_details: Some(TransactionDetails::Signatures),
        rewards: Some(false),
        commitment: Some(confirmed()),
        max_supported_transaction_version: Some(0),
    }
}

/// Transfer oracle shared by account, log, program, and signature subscription checks.
struct WalletStream<'a> {
    er: &'a ErCtx,
    events: &'a EventSubscriptions,
    sender: TxSender,
    account1_pubkey: Pubkey,
    account2: Pubkey,
    account1_key: u64,
    account2_key: u64,
    sent: u64,
}

impl WalletStream<'_> {
    /// Compares account-balance notifications with sequential and concurrent confirmed transfers.
    #[instrument(skip_all, err)]
    async fn account_stream(&mut self) -> Result<Vec<(Signature, u64)>> {
        let mut executions = Vec::new();
        while self.sent < SEQUENTIAL_TRANSFERS {
            executions.push(self.transfer(TRANSFER_LAMPORTS).await?);
            self.sent += 1;
            let expected = ACCOUNT_LAMPORTS - self.sent * TRANSFER_LAMPORTS;
            self.await_event_where(
                self.account1_key,
                "sequential account 1 update",
                |event: &Response<UiAccount>| event.value.lamports == expected,
            )
            .await?;
            if self.sent == 1 {
                self.await_event_where(
                    self.account2_key,
                    "account 2 credit",
                    |event: &Response<UiAccount>| {
                        event.value.lamports == ACCOUNT_LAMPORTS + TRANSFER_LAMPORTS
                    },
                )
                .await?;
                for event in self.events.events::<Response<UiAccount>>(self.account2_key)? {
                    let lamports = event.value.lamports;
                    ensure!(
                        lamports == ACCOUNT_LAMPORTS
                            || lamports == ACCOUNT_LAMPORTS + TRANSFER_LAMPORTS
                    );
                }
            }
        }
        let mut previous = ACCOUNT_LAMPORTS;
        for event in self.events.events::<Response<UiAccount>>(self.account1_key)? {
            let lamports = event.value.lamports;
            ensure!(
                lamports == previous || previous.checked_sub(TRANSFER_LAMPORTS) == Some(lamports)
            );
            previous = lamports;
        }
        ensure!(previous == (ACCOUNT_LAMPORTS - SEQUENTIAL_TRANSFERS * TRANSFER_LAMPORTS));
        Ok(executions)
    }

    /// Requires one transfer to appear in both address-mention streams and program-account updates.
    #[instrument(skip_all, err)]
    async fn check_notifications(&mut self) -> Result<()> {
        let mentions1_key = self.events.logs_subscribe_mentions(&self.account1_pubkey).await?;
        let mentions2_key = self.events.logs_subscribe_mentions(&self.account2).await?;
        let program_key = self.events.program_subscribe(&system::system_id()).await?;
        self.events.await_subscribed(6).await?;
        let (signature, _) = self.transfer(TRANSFER_LAMPORTS).await?;
        let signature = signature.to_string();
        self.sent += 1;
        for (key, what) in [
            (mentions1_key, "logs mentions(account1) entry"),
            (mentions2_key, "logs mentions(account2) entry"),
        ] {
            let event = self
                .await_event_where(key, what, |event: &Response<RpcLogsResponse>| {
                    event.value.signature == signature
                })
                .await?;
            ensure!(event.value.err == None);
            ensure!(!event.value.logs.is_empty());
        }
        let expected1 = ACCOUNT_LAMPORTS - self.sent * TRANSFER_LAMPORTS;
        let expected2 = ACCOUNT_LAMPORTS + self.sent * TRANSFER_LAMPORTS;
        for (what, account, expected) in [
            ("program update 1", self.account1_pubkey, expected1),
            ("program update 2", self.account2, expected2),
        ] {
            self.await_event_where(program_key, what, |event: &Response<RpcKeyedAccount>| {
                event.value.pubkey == account.to_string()
                    && event.value.account.lamports == expected
            })
            .await?;
        }
        Ok(())
    }

    /// Covers subscriptions registered before delivery and after the
    /// signature is already confirmed.
    #[instrument(skip_all, err)]
    async fn check_signatures(&self) -> Result<()> {
        let mut ws = RawWs::connect(self.er.ws_url()).await?;
        let immediate_tx = self
            .sender
            .prepare(&[system::transfer(&self.account1_pubkey, &self.account2, 7_777)])
            .await?;
        let immediate = ws.signature_subscribe(&immediate_tx.signatures[0]).await?;
        self.sender.submit_prepared(&immediate_tx).await?;
        Self::await_signature(&mut ws, immediate).await?;
        // `transfer` already confirms, so the second subscription is registered after execution.
        let (delayed_signature, _) = self.transfer(8_888).await?;
        let delayed = ws.signature_subscribe(&delayed_signature).await?;
        Self::await_signature(&mut ws, delayed)
            .await
            .context("delayed subscription for an already-confirmed signature")
    }

    async fn await_signature(ws: &mut RawWs, subscription: u64) -> Result<()> {
        tokio::time::timeout(NETWORK_TIMEOUT, async {
            loop {
                let (method, id, payload) = ws.recv_notification().await?;
                ensure!(method == "signatureNotification" && id == subscription);
                let event: Response<RpcSignatureResult> = json::from_value(&payload)?;
                if let RpcSignatureResult::ProcessedSignature(result) = event.value {
                    ensure!(result.err.is_none(), "signature failed: {:?}", result.err);
                    return Ok(());
                }
            }
        })
        .await
        .context("signature notification never fired")?
    }

    /// Drains queued events before requiring silence
    /// from cancelled account/log/program/slot streams.
    #[instrument(skip_all, err)]
    async fn check_unsubscribe(&self) -> Result<()> {
        let mut raw = RawWs::connect(self.er.ws_url()).await?;
        for case in ["account", "logs", "program"] {
            let subscription = match case {
                "account" => raw.account_subscribe(&self.account1_pubkey).await?,
                "logs" => raw.logs_subscribe_mentions(&self.account1_pubkey).await?,
                _ => raw.program_subscribe(&system::system_id()).await?,
            };
            self.transfer(TRANSFER_LAMPORTS).await?;
            ensure!(raw.next_notification(RAW_FIRST_TIMEOUT).await?.is_some());
            let removed = match case {
                "account" => raw.account_unsubscribe(subscription).await?,
                "logs" => raw.logs_unsubscribe(subscription).await?,
                _ => raw.program_unsubscribe(subscription).await?,
            };
            ensure!(removed);
            while raw.next_notification(RAW_DRAIN_TIMEOUT).await?.is_some() {}
            self.transfer(TRANSFER_LAMPORTS).await?;
            ensure!(raw.next_notification(RAW_SILENCE_TIMEOUT).await?.is_none());
        }
        let slot_sub = raw.slot_subscribe().await?;
        ensure!(raw.next_notification(RAW_FIRST_TIMEOUT).await?.is_some());
        ensure!(raw.slot_unsubscribe(slot_sub).await?);
        while raw.next_notification(RAW_DRAIN_TIMEOUT).await?.is_some() {}
        ensure!(raw.next_notification(RAW_SILENCE_TIMEOUT).await?.is_none());
        let Err(refusal) = raw.try_logs_subscribe(RpcTransactionLogsFilter::All).await? else {
            bail!("all-log filter unexpectedly accepted");
        };
        ensure!(refusal.error.code.code() == -32602, "{refusal}");
        ensure!(
            refusal.error.message.contains("'all' filter is not supported"),
            "{refusal}"
        );
        let unsent = self
            .sender
            .prepare(&[system::transfer(&self.account1_pubkey, &self.account2, 9_999)])
            .await?;
        let signature_sub = raw.signature_subscribe(&unsent.signatures[0]).await?;
        raw.signature_unsubscribe(signature_sub).await?;
        ensure!(raw.malformed_frames() == 0);
        raw.close().await
    }

    async fn transfer(&self, lamports: u64) -> Result<(Signature, u64)> {
        let signature = self
            .sender
            .submit_fresh(&[system::transfer(
                &self.sender.payer().pubkey(),
                &self.account2,
                lamports,
            )])
            .await?;
        let confirmed = self.er.api().await_transaction(&signature).await?;
        let meta = transaction_meta(&confirmed)?;
        ensure!(meta.err == None);
        Ok((signature, confirmed.slot))
    }

    async fn await_event_where<T: serde::de::DeserializeOwned>(
        &self,
        key: u64,
        what: &str,
        matches: impl Fn(&T) -> bool,
    ) -> Result<T> {
        self.events.await_event(key, matches).await.with_context(|| what.to_owned())
    }
}

/// Checks simulation isolation and agreement between executed state,
/// history APIs, and subscriptions.
/// Distinct account writes anchor block/history comparisons; wallet
/// transfers anchor event payloads.
pub struct RpcStateAndEvents {
    base: Rc<BaseCtx>,
    er: ErCtx,
    events: EventSubscriptions,
    slot_key: u64,
}

impl Scenario for RpcStateAndEvents {
    /// Registers the slot stream before starting any concurrent observation workloads.
    async fn setup(base: Rc<BaseCtx>, er: ErCtx, _: ()) -> Result<Self> {
        let events = EventSubscriptions::connect(er.ws_url()).await?;
        let slot_key = events.slot_subscribe().await?;
        Ok(Self { base, er, events, slot_key })
    }

    /// Runs write/history, wallet-event, and slot-stream checks on
    /// the shared subscription connection.
    async fn run(self) -> Result<()> {
        tokio::try_join!(self.burst(), self.wallet_stream(), self.slot_stream(),)?;
        ensure!(self.events.malformed_frames() == 0);
        self.events.finalize();
        Ok(())
    }
}

impl RpcStateAndEvents {
    /// Follows the same writes from non-publishing simulation through
    /// execution, state, and history.
    async fn burst(&self) -> Result<()> {
        let (pdas, writes, payer) = self.prepare_writes().await?;
        self.check_simulation(&writes[0]).await?;
        let slots = self.send_writes(&writes).await?;
        self.check_blocks(&writes, &slots).await?;
        self.check_written_accounts(&pdas, &writes).await?;
        self.check_history(&writes, &slots).await?;
        self.check_delegation(&writes[0], payer).await
    }

    /// Requires observed slots to advance strictly on the already-registered stream.
    #[instrument(skip_all, err)]
    async fn slot_stream(&self) -> Result<()> {
        self.events.await_events(self.slot_key, 2).await?;
        let mut last_slot = 0u64;
        for event in self.events.events::<SlotInfo>(self.slot_key)? {
            let slot = event.slot;
            ensure!(slot > last_slot);
            last_slot = slot;
        }
        Ok(())
    }

    /// Prepares distinct signed updates so every account has
    /// an unambiguous transaction/value oracle.
    #[instrument(skip_all, err)]
    async fn prepare_writes(&self) -> Result<(Vec<Pubkey>, Vec<Write>, Pubkey)> {
        let client = self.er.api();
        let payers = self.base.funded_payers(PAYERS, PAYER_LAMPORTS).await?;
        let pdas = Accounts::new(ACCOUNT_SPACE, self.er.identity())
            .init_batched(self.base.as_ref(), &payers, WRITES, true)
            .await?;
        let per_payer = WRITES.div_ceil(PAYERS);
        self.await_clones(&pdas).await?;
        let blockhash = client.get_latest_blockhash().await?;
        ensure!(client.is_blockhash_valid(&blockhash).await?);
        let pda_strings: Vec<String> = pdas.iter().map(ToString::to_string).collect();
        let for_accounts: Response<RpcBlockhash> = self
            .er
            .api()
            .call(
                RpcRequest::Custom {
                    method: "getBlockhashForAccounts",
                },
                &(pda_strings,),
            )
            .await?;
        let for_accounts: Hash = for_accounts.value.blockhash.parse()?;
        ensure!(client.is_blockhash_valid(&for_accounts).await?);

        let writes: Vec<Write> = pdas
            .iter()
            .enumerate()
            .map(|(index, pda)| {
                let id = FIRST_ID + index as u64;
                let payer = &payers[index / per_payer];
                let transaction = Transaction::new_signed_with_payer(
                    &[REDLINE.write(id, &[*pda])],
                    Some(&payer.pubkey()),
                    &[payer],
                    blockhash,
                );
                let signature = transaction.signatures[0];
                Write {
                    address: *pda,
                    id,
                    transaction,
                    signature,
                }
            })
            .collect();

        Ok((pdas, writes, payers[0].pubkey()))
    }

    /// Successful simulation must leave neither the probe's state update nor a signature status.
    #[instrument(skip_all, err)]
    async fn check_simulation(&self, probe: &Write) -> Result<()> {
        let client = self.er.api();
        let message = encode(&probe.transaction.message)?;
        let _fee: Option<u64> =
            client.call_value(RpcRequest::GetFeeForMessage, &(message, confirmed())).await?;
        let simulation = client.simulate_transaction(&probe.transaction).await?;
        ensure!(simulation.err == None);
        let after_simulation = client
            .get_account(&probe.address)
            .await?
            .context("the probe account vanished after simulation")?;
        ensure!(CellHeader::written_id(&after_simulation.data) == Some(0));
        let after_simulation = client.get_signature_status(&probe.signature).await?;
        ensure!(after_simulation.is_none());

        Ok(())
    }

    /// Delivers a bounded burst and returns confirmed execution slots in submission order.
    #[instrument(skip_all, err)]
    async fn send_writes(&self, writes: &[Write]) -> Result<Vec<u64>> {
        let client = self.er.api();
        let signatures: Vec<_> = writes.iter().map(|write| write.signature).collect();
        let sends =
            join_all(writes.iter().map(|write| client.send_transaction(&write.transaction)));
        let sends = tokio::time::timeout(BURST_DEADLINE, sends)
            .await
            .with_context(|| format!("the burst of {WRITES} sends exceeded {BURST_DEADLINE:?}"))?;
        for sent in sends {
            sent?;
        }

        self.await_statuses(&signatures).await
    }

    /// Reconciles transaction lookups and block listings with the observed execution
    /// slots/signatures.
    #[instrument(skip_all, err)]
    async fn check_blocks(&self, writes: &[Write], slots: &[u64]) -> Result<()> {
        let client = self.er.api();
        let min_slot = *slots.iter().min().context("no slots recorded")?;
        let max_slot = *slots.iter().max().context("no slots recorded")?;
        self.await_publication(max_slot).await?;

        let mut by_slot: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
        for (index, slot) in slots.iter().enumerate() {
            by_slot.entry(*slot).or_default().push(index);
        }

        let mut block_times = Vec::with_capacity(writes.len());
        let config = RpcTransactionConfig {
            encoding: Some(UiTransactionEncoding::Base64),
            commitment: Some(confirmed()),
            max_supported_transaction_version: Some(0),
            min_context_slot: None,
        };
        for (write, slot) in writes.iter().zip(slots) {
            let transaction: EncodedConfirmedTransactionWithStatusMeta = client
                .call(
                    RpcRequest::GetTransaction,
                    &(write.signature.to_string(), config),
                )
                .await?;
            ensure!(transaction.slot == *slot);
            let meta = transaction.transaction.meta.context("getTransaction returned no meta")?;
            ensure!(meta.err == None);
            block_times
                .push(transaction.block_time.context("getTransaction returned no blockTime")?);
        }

        for (slot, indices) in &by_slot {
            let block: UiConfirmedBlock =
                client.call(RpcRequest::GetBlock, &(*slot, block_config())).await?;
            let block_time = client.call::<i64>(RpcRequest::GetBlockTime, &(*slot,)).await?;
            ensure!(block.block_time == Some(block_time));
            let listed = block.signatures.context("getBlock returned no signatures")?;
            for &index in indices {
                let signature = writes[index].signature.to_string();
                ensure!(listed.contains(&signature));
                ensure!(block_times[index] == block_time);
            }
        }
        let blocks: Vec<u64> = client
            .call(
                RpcRequest::GetBlocks,
                &(min_slot, Some(max_slot), confirmed()),
            )
            .await?;
        ensure!(blocks.windows(2).all(|pair| pair[0] < pair[1]));
        for slot in by_slot.keys() {
            ensure!(blocks.contains(slot));
        }
        let limited: Vec<u64> = client
            .call(
                RpcRequest::GetBlocksWithLimit,
                &(min_slot, (max_slot - min_slot + 1) as usize, confirmed()),
            )
            .await?;
        ensure!(limited == blocks);
        let slot_before = client.get_slot().await?;
        let height: u64 = client.call(RpcRequest::GetBlockHeight, &(confirmed(),)).await?;
        let slot_after = client.get_slot().await?;
        ensure!(slot_before <= height && height <= slot_after);
        ensure!(slot_before >= max_slot);

        Ok(())
    }

    /// Requires single/batched reads and balances to expose the same executed account images.
    #[instrument(skip_all, err)]
    async fn check_written_accounts(&self, pdas: &[Pubkey], writes: &[Write]) -> Result<()> {
        let client = self.er.api();
        for (chunk_index, chunk) in pdas.chunks(ACCOUNTS_PER_CALL).enumerate() {
            let batched = client.get_multiple_accounts(chunk).await?;
            for (offset, (pda, batched)) in chunk.iter().zip(batched).enumerate() {
                let write = &writes[chunk_index * ACCOUNTS_PER_CALL + offset];
                let batched = batched.context("getMultipleAccounts dropped a written account")?;
                let single = client
                    .get_account(pda)
                    .await?
                    .context("getAccountInfo dropped a written account")?;
                let balance = client.get_balance(pda).await?;
                ensure!(CellHeader::written_id(&single.data) == Some(write.id));
                ensure!(batched.data == single.data);
                ensure!(batched.lamports == single.lamports);
                ensure!(balance == single.lamports);
            }
        }

        Ok(())
    }

    /// Checks address-history membership and execution slots for
    /// each independently written account.
    #[instrument(skip_all, err)]
    async fn check_history(&self, writes: &[Write], slots: &[u64]) -> Result<()> {
        let client = self.er.api();
        for (write, slot) in writes.iter().zip(slots) {
            let config = RpcSignaturesForAddressConfig {
                limit: Some(HISTORY_LIMIT),
                commitment: Some(confirmed()),
                ..RpcSignaturesForAddressConfig::default()
            };
            let history: Vec<RpcConfirmedTransactionStatusWithSignature> = client
                .call(
                    RpcRequest::GetSignaturesForAddress,
                    &(write.address.to_string(), config),
                )
                .await?;
            let entry = history
                .iter()
                .find(|entry| entry.signature == write.signature.to_string())
                .with_context(|| {
                    format!(
                        "getSignaturesForAddress({}) does not list {}",
                        write.address, write.signature
                    )
                })?;
            ensure!(entry.slot == *slot);
            ensure!(entry.err == None);
        }

        Ok(())
    }

    /// Contrasts a delegated written cell with an ordinary payer through
    /// the raw delegation-status RPC.
    #[instrument(skip_all, err)]
    async fn check_delegation(&self, probe: &Write, payer: Pubkey) -> Result<()> {
        let delegated: RawDelegationStatus = self
            .er
            .api()
            .call(
                RpcRequest::Custom { method: "getDelegationStatus" },
                &(probe.address.to_string(),),
            )
            .await?;
        ensure!(delegated.is_delegated);
        let undelegated: RawDelegationStatus = self
            .er
            .api()
            .call(
                RpcRequest::Custom { method: "getDelegationStatus" },
                &(payer.to_string(),),
            )
            .await?;
        ensure!(!undelegated.is_delegated);
        Ok(())
    }

    async fn await_clones(&self, pdas: &[Pubkey]) -> Result<()> {
        self.er
            .api()
            .await_accounts(pdas, "delegated account clones", |accounts| {
                ensure!(accounts.iter().all(|account| account
                    .as_ref()
                    .is_some_and(|account| account.data.len() == ACCOUNT_SPACE as usize)));
                Ok(())
            })
            .await
    }

    /// Retries publication/commitment lag, but treats a confirmed execution error as terminal.
    async fn await_statuses(&self, signatures: &[Signature]) -> Result<Vec<u64>> {
        futures_util::future::try_join_all(
            signatures.iter().map(|signature| self.er.api().confirm(signature)),
        )
        .await?;
        self.er
            .api()
            .await_query("confirmed signature statuses", async || {
                let statuses = self.er.api().get_signature_statuses(signatures).await?;
                for status in statuses.iter().flatten() {
                    ensure!(
                        status.err.is_none(),
                        "confirmed transaction failed: {:?}",
                        status.err
                    );
                }
                let slots = statuses
                    .into_iter()
                    .map(|status| {
                        let status = status
                            .context("confirmed signature missing from getSignatureStatuses")?;
                        ensure!(status.satisfies_commitment(confirmed()));
                        Ok(status.slot)
                    })
                    .collect();
                Ok(wait::check(slots))
            })
            .await
    }

    /// Waits for block publication separately from signature confirmation.
    async fn await_publication(&self, slot: u64) -> Result<()> {
        let client = self.er.api();
        let params = (slot, block_config());
        client
            .await_query("block publication", async || {
                let block =
                    client.call::<Option<UiConfirmedBlock>>(RpcRequest::GetBlock, &params).await?;
                Ok(wait::check(block.context("block not published")))
            })
            .await
            .map(|_| ())
    }

    /// Establishes account-subscription delivery before testing related
    /// stream types and timestamps.
    async fn wallet_stream(&self) -> Result<()> {
        let funder = self.base.funded_payer(crate::PAYER_LAMPORTS).await?;
        let account1 =
            self.base.delegated_payer(&funder, self.er.identity(), ACCOUNT_LAMPORTS).await?;
        let account2 = self
            .base
            .delegated_payer(&funder, self.er.identity(), ACCOUNT_LAMPORTS)
            .await?
            .pubkey();
        let account1_pubkey = account1.pubkey();
        let sender = self.er.sender(Rc::new(account1));
        let account1_key = self.events.account_subscribe(&account1_pubkey).await?;
        let account2_key = self.events.account_subscribe(&account2).await?;
        self.events.await_subscribed(3).await?;

        let mut stream = WalletStream {
            er: &self.er,
            events: &self.events,
            sender,
            account1_pubkey,
            account2,
            account1_key,
            account2_key,
            sent: 0,
        };
        let executions = stream.account_stream().await?;
        let notifications = async {
            stream.check_notifications().await?;
            stream.check_signatures().await?;
            stream.check_unsubscribe().await
        };
        tokio::try_join!(self.timestamps(executions), notifications)?;
        Ok(())
    }

    /// Requires settled block and transaction timestamps to agree with `getBlockTime`.
    #[instrument(skip_all, err)]
    async fn timestamps(&self, executions: Vec<(Signature, u64)>) -> Result<()> {
        let last_slot = executions.last().map_or(0, |(_, slot)| *slot);
        self.er.api().await_slot(last_slot + LEDGER_SETTLE_SLOTS).await?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        for (signature, slot) in &executions {
            let time = self
                .er
                .api()
                .get_block_time(*slot)
                .await?
                .context("settled block time missing")?;
            let block = self.er.api().get_block(*slot).await?.context("settled block missing")?;
            let transaction = self
                .er
                .api()
                .get_transaction(signature)
                .await?
                .context("settled transaction missing")?;
            ensure!((block.block_time, transaction.block_time) == (Some(time), Some(time)));
            ensure!(time > 0 && time <= now);
        }
        Ok(())
    }
}
