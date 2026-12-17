use std::{ops::ControlFlow, rc::Rc, result, time::Duration};

use account::Account;
use anyhow::{anyhow, ensure, Context, Error};
use futures_util::{stream, StreamExt, TryStreamExt};
use pubkey::Pubkey;
use signature::Signature;
use solana_account_decoder_client_types::UiAccount;
use solana_commitment_config::CommitmentConfig;
use solana_rpc_client_types::response::Response;
use solana_transaction_status_client_types::EncodedConfirmedTransactionWithStatusMeta;
use tokio::time;
use transaction::Transaction;

use super::{decode_account, Api, ConfirmTimeout, SendError, TxError};
use crate::{
    transport::{
        events::{EventSubscriptions, Subscription},
        NETWORK_TIMEOUT,
    },
    wait, Result,
};

const INVARIANT_POLL: Duration = Duration::from_millis(50);

/// Acknowledged account subscriptions and their latest observed images, in request order.
pub struct AccountWatch {
    addresses: Vec<Pubkey>,
    subscriptions: Vec<Subscription<Response<UiAccount>>>,
    accounts: Vec<Option<Account>>,
    seen: Vec<bool>,
    last_slot: Option<u64>,
    deadline: time::Instant,
}

impl AccountWatch {
    pub fn last_slot(&self) -> Option<u64> {
        self.last_slot
    }

    /// Seed an existing-state observation without refetching on subsequent updates.
    pub fn seed(&mut self, accounts: Vec<Option<Account>>) -> Result<()> {
        ensure!(
            accounts.len() == self.addresses.len(),
            "account snapshot length mismatch"
        );
        self.accounts = accounts;
        self.seen.fill(true);
        Ok(())
    }

    pub async fn until<T>(
        &mut self,
        what: &str,
        ready: impl Fn(&[Option<Account>]) -> Result<T>,
    ) -> Result<T> {
        loop {
            let error = if self.seen.contains(&false) {
                anyhow!("account notifications missing")
            } else {
                match ready(&self.accounts) {
                    Ok(value) => return Ok(value),
                    Err(error) => error,
                }
            };
            let (index, update) =
                time::timeout_at(self.deadline, Subscription::next_from(&self.subscriptions))
                    .await
                    .with_context(|| {
                        format!("{what}: {error:#}; accounts={:?}", self.addresses)
                    })??;
            self.last_slot = Some(update.context.slot);
            let account = decode_account(update.value)?;
            // Account subscriptions report closure as the empty system account.
            self.accounts[index] = (account != Account::default()).then_some(account);
            self.seen[index] = true;
        }
    }
}

impl Api {
    pub async fn events(&self) -> Result<Rc<EventSubscriptions>> {
        let mut events = self.events.lock().await;
        if let Some(events) = events.as_ref().filter(|events| !events.is_closed()) {
            return Ok(events.clone());
        }
        let connection = Rc::new(EventSubscriptions::connect(&self.ws_url).await?);
        *events = Some(connection.clone());
        Ok(connection)
    }

    pub async fn await_account(
        &self,
        address: &Pubkey,
        ready: impl Fn(&Account) -> Result<()>,
    ) -> Result<Account> {
        self.await_accounts(&[*address], "account not ready", |accounts| {
            let account = accounts[0].as_ref().context("account missing")?;
            ready(account)?;
            Ok(account.clone())
        })
        .await
    }

    /// Reads fresh confirmed snapshots until the predicate holds, without requiring a subscription.
    pub async fn await_accounts<T>(
        &self,
        addresses: &[Pubkey],
        what: &str,
        ready: impl Fn(&[Option<Account>]) -> Result<T>,
    ) -> Result<T> {
        self.await_query(what, async || {
            let accounts = self.account_snapshot(addresses).await?;
            Ok(wait::check(ready(&accounts)))
        })
        .await
    }

    /// Seeds a watch once, then requires actual notifications for subsequent progress.
    /// Use this when another read could reacquire the accounts and invalidate the assertion.
    pub async fn await_account_updates<T>(
        &self,
        addresses: &[Pubkey],
        what: &str,
        ready: impl Fn(&[Option<Account>]) -> Result<T>,
    ) -> Result<T> {
        let mut watch = self.watch_accounts(addresses).await?;
        let accounts = time::timeout_at(watch.deadline, self.account_snapshot(addresses))
            .await
            .with_context(|| format!("{what}: initial snapshot deadline elapsed"))??;
        watch.seed(accounts)?;
        watch.until(what, ready).await
    }

    async fn account_snapshot(&self, addresses: &[Pubkey]) -> Result<Vec<Option<Account>>> {
        let mut accounts = Vec::with_capacity(addresses.len());
        for chunk in addresses.chunks(100) {
            let batch = self.get_multiple_accounts(chunk).await?;
            ensure!(
                batch.len() == chunk.len(),
                "account snapshot length mismatch"
            );
            accounts.extend(batch);
        }
        Ok(accounts)
    }

    pub async fn watch_accounts(&self, addresses: &[Pubkey]) -> Result<AccountWatch> {
        let events = self.events().await?;
        let deadline = time::Instant::now() + NETWORK_TIMEOUT;
        let subscriptions = stream::iter(addresses)
            .map(async |address| {
                time::timeout_at(deadline, events.account(address))
                    .await
                    .with_context(|| events.diagnostics())
                    .flatten()
                    .with_context(|| {
                        format!(
                            "accountSubscribe not acknowledged: address={address}, malformed={}",
                            events.malformed_frames()
                        )
                    })
            })
            .buffered(16)
            .try_collect()
            .await?;
        Ok(AccountWatch {
            addresses: addresses.to_vec(),
            subscriptions,
            accounts: vec![None; addresses.len()],
            seen: vec![false; addresses.len()],
            last_slot: None,
            deadline,
        })
    }

    /// Waits for a state predicate independently of notification delivery.
    pub async fn await_query<T>(
        &self,
        what: &str,
        observe: impl AsyncFnMut() -> Result<ControlFlow<T, Error>>,
    ) -> Result<T> {
        wait::observe(what, NETWORK_TIMEOUT, observe).await
    }

    /// Wait for the ER's public view to distinguish a delegated account from a mirror.
    pub async fn await_delegation(
        &self,
        account: &Pubkey,
        delegated: bool,
        what: &str,
    ) -> Result<()> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Status {
            is_delegated: bool,
        }
        self.await_query(what, async || {
            let status: Status = self
                .call(
                    solana_rpc_client_types::request::RpcRequest::Custom {
                        method: "getDelegationStatus",
                    },
                    &(account.to_string(),),
                )
                .await?;
            let observation = if status.is_delegated == delegated {
                Ok(())
            } else {
                Err(anyhow!(
                    "account {account}: expected delegated={delegated}, observed {}",
                    status.is_delegated
                ))
            };
            Ok(wait::check(observation))
        })
        .await
    }

    pub async fn await_slot(&self, slot: u64) -> Result<u64> {
        self.await_query(&format!("confirmed slot >= {slot}"), async || {
            let current = self.get_slot().await?;
            Ok(wait::when(current >= slot, current))
        })
        .await
    }

    /// Checks an invariant while the chain advances, including at or beyond the final slot.
    /// A stalled chain fails the observation rather than shortening the coverage window.
    pub async fn check_for_slots(
        &self,
        slots: u64,
        what: &str,
        mut check: impl AsyncFnMut() -> Result<()>,
    ) -> Result<()> {
        let mut through = None;
        wait::observe_every(what, NETWORK_TIMEOUT, INVARIANT_POLL, async || {
            let slot = self.get_slot().await?;
            let through = *through.get_or_insert_with(|| slot + slots);
            check().await?;
            Ok(if slot >= through {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(anyhow!("confirmed slot {slot} has not reached {through}"))
            })
        })
        .await
    }

    pub async fn confirm(&self, signature: &Signature) -> Result<()> {
        self.try_confirm(signature).await?.map_err(Into::into)
    }

    /// Execution failure is an inner error only once confirmed; an unknown outcome is an outer error.
    pub async fn try_confirm(&self, signature: &Signature) -> Result<result::Result<(), TxError>> {
        self.await_query(&format!("signature {signature}"), async || {
            let status = self
                .get_signature_status(signature)
                .await?
                .filter(|status| status.satisfies_commitment(CommitmentConfig::confirmed()));
            Ok(match status {
                Some(status) => {
                    ControlFlow::Break(status.err.map_or(Ok(()), |err| Err(TxError { err })))
                }
                None => ControlFlow::Continue(ConfirmTimeout.into()),
            })
        })
        .await
    }

    pub async fn send_and_confirm(&self, transaction: &Transaction) -> Result<Signature> {
        self.try_send_and_confirm(transaction).await?.map_err(Into::into)
    }

    /// Separates RPC rejection and execution failure from transport and confirmation failures.
    pub async fn try_send_and_confirm(
        &self,
        transaction: &Transaction,
    ) -> Result<result::Result<Signature, SendError>> {
        let signature = transaction.signatures[0];
        time::timeout(NETWORK_TIMEOUT, async {
            if let Err(error) = self.try_send_transaction(transaction).await? {
                return Ok(Err(error.into()));
            }
            let outcome = self.try_confirm(&signature).await?;
            Ok(outcome.map(|()| signature).map_err(Into::into))
        })
        .await
        .map_err(|_| ConfirmTimeout)?
    }

    pub async fn await_transaction(
        &self,
        signature: &Signature,
    ) -> Result<EncodedConfirmedTransactionWithStatusMeta> {
        self.await_query(&format!("transaction {signature} published"), async || {
            let transaction = self.get_transaction(signature).await?;
            Ok(wait::check(
                transaction.context("transaction not published"),
            ))
        })
        .await
    }
}
