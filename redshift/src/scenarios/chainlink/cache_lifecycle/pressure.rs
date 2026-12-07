use std::{future::Future, pin::pin, rc::Rc, time::Duration};

use account::Account;
use anyhow::{ensure, Context};
use futures_util::future::try_join_all;
use keypair::Keypair;
use pubkey::Pubkey;
use redsuite_core::{
    api::transaction_meta,
    netfault::{Held, RuleHandle, Selector},
    programs::{CellHeader, HashState, REDLINE},
    rpc_types::response::TransactionError,
    system, ChainCtx, ErCtx, Result, TxSender,
};
use signer::Signer;
use tokio::time;
use tracing::instrument;

use super::{
    await_local_value, cache_evictions, check_value, churn_cache, delegate_cells,
    finish_undelegation, hold_undelegation, CacheLifecycle, BASE_REFRESH, BASE_REWRITE,
    CACHE_CAPACITY, ER_WRITE,
};
use crate::{program::layout, ACCOUNT_OWNERS, ACCOUNT_SPACE, PAYER_LAMPORTS};

const DELEGATED_COUNT: usize = 2;
const PENDING_COUNT: usize = 2;
const FUNDING_BATCH: usize = 16;
const TIMEOUT: Duration = Duration::from_secs(20);
const SCENARIO_TIMEOUT: Duration = Duration::from_secs(180);

/// Protected images are ordered with the delegated accounts before the pending ones.
struct CacheAccounts {
    funder: Keypair,
    mirror: Pubkey,
    keys: Vec<Pubkey>,
    images: Vec<Option<Account>>,
    base_delegated: Vec<Option<Account>>,
    sender: TxSender,
}

impl CacheAccounts {
    fn delegated(&self) -> &[Pubkey] {
        &self.keys[..DELEGATED_COUNT]
    }

    fn pending(&self) -> &[Pubkey] {
        &self.keys[DELEGATED_COUNT..]
    }

    fn pending_images(&self) -> &[Option<Account>] {
        &self.images[DELEGATED_COUNT..]
    }
}

impl CacheLifecycle {
    pub(super) async fn pressure(&self, pool: &[Pubkey]) -> Result<()> {
        let (accounts, stale, settlement) = self.prepare_accounts().await?;
        let er = &self.er;
        let evictions = cache_evictions(er).await?;
        let mut traffic = Traffic::new(er, &accounts)?;
        let protected = accounts.keys.len();
        time::timeout(SCENARIO_TIMEOUT, async {
            traffic.progress(protected).await.context("warmed traffic starts")?;
            for notification in stale {
                notification.release();
            }
            traffic.during(protected, churn_cache(er, pool, evictions)).await?;
            self.blackout_discovery(&accounts.keys);
            traffic
                .progress(protected)
                .await
                .context("warmed traffic makes progress during the discovery blackout")?;
            // Settlement can change the pending images; only delegated images stay fixed now.
            traffic
                .during(
                    DELEGATED_COUNT,
                    self.complete_settlement(&accounts, settlement),
                )
                .await
        })
        .await??;

        ensure!(self.base.accounts(accounts.delegated()).await? == accounts.base_delegated);
        self.faults.reset().await
    }

    pub(super) async fn prepare_pool(&self) -> Result<Vec<Pubkey>> {
        let funder = self.base.funded_payer(PAYER_LAMPORTS).await?;
        let owner = funder.pubkey();
        let pool: Vec<_> = (0..CACHE_CAPACITY * 2).map(|_| Keypair::new().pubkey()).collect();
        try_join_all(pool.chunks(FUNDING_BATCH).map(|chunk| async {
            let transfers: Vec<_> =
                chunk.iter().map(|key| system::transfer(&owner, key, 1_000_000)).collect();
            self.base.submit_and_confirm(&funder, &transfers).await
        }))
        .await?;
        Ok(pool)
    }

    #[instrument(skip_all, err)]
    async fn prepare_accounts(&self) -> Result<(CacheAccounts, Vec<Held>, RuleHandle)> {
        let er = &self.er;
        let validator = er.identity();
        let funder = self.base.funded_payer(PAYER_LAMPORTS).await?;
        let payer = self.base.delegated_payer(&funder, validator, PAYER_LAMPORTS).await?;
        let mut keys = self
            .base
            .cells(REDLINE, &funder)
            .create_many(
                ACCOUNT_SPACE,
                validator,
                1 + DELEGATED_COUNT + PENDING_COUNT,
            )
            .await?;
        let mirror = keys.remove(0);
        let (delegated, pending) = keys.split_at(DELEGATED_COUNT);
        // Deliver the base delegation images only after the ER has written or begun settling them.
        let stale: Vec<_> = keys
            .iter()
            .map(|key| {
                self.faults.intercept(
                    Selector::method("programNotification").ws().notification().account(key),
                )
            })
            .collect();
        delegate_cells(&self.base, &funder, validator, 1..keys.len() + 1).await?;
        let stale = try_join_all(stale.into_iter().map(|trap| trap.wait(TIMEOUT))).await?;
        er.accounts(&keys).await?;
        er.cells(REDLINE, &payer).write(ER_WRITE, &keys[1..]).await?;
        let settlement = hold_undelegation(er, &self.faults, &funder, pending, TIMEOUT).await?;
        let images = er.local_accounts(&ACCOUNT_OWNERS, &keys).await?;
        ensure!(images.iter().all(Option::is_some));
        let base_delegated = self.base.accounts(delegated).await?;
        let sender = er.sender(Rc::new(payer));
        Ok((
            CacheAccounts {
                funder,
                mirror,
                keys,
                images,
                base_delegated,
                sender,
            },
            stale,
            settlement,
        ))
    }

    #[instrument(skip_all, err)]
    async fn complete_settlement(
        &self,
        accounts: &CacheAccounts,
        settlement: RuleHandle,
    ) -> Result<()> {
        let er = &self.er;
        let readonly = &[accounts.mirror];
        let pending = accounts.pending();
        finish_undelegation(&self.base, settlement, pending, accounts.pending_images()).await?;
        let cells = self.base.cells(REDLINE, &accounts.funder);
        cells.write(BASE_REWRITE, pending).await?;
        time::timeout(
            TIMEOUT,
            await_local_value(
                er,
                "ER discovers the completed undelegation",
                pending,
                BASE_REWRITE,
            ),
        )
        .await
        .context("ER did not discover the completed undelegation within the deadline")??;
        cells.write(BASE_REFRESH, readonly).await?;
        // Base confirmation does not wait for ER subscription delivery.
        er.api()
            .await_accounts(readonly, "final readonly mirror synchronized", |observed| {
                check_value(observed, BASE_REFRESH)
            })
            .await?;
        let local = er.local_accounts(&ACCOUNT_OWNERS, readonly).await?;
        // Readonly entries may be evicted after the fetch.
        for local in local.into_iter().flatten() {
            ensure!(CellHeader::written_id(&local.data) == Some(BASE_REFRESH));
        }
        Ok(())
    }
}

/// Owns the hash oracle and never has more than one warmed transaction in flight.
struct Traffic<'a> {
    er: &'a ErCtx,
    accounts: &'a CacheAccounts,
    hot: Account,
    hash: [u8; layout::HASH_SIZE],
    id: u64,
}

impl<'a> Traffic<'a> {
    fn new(er: &'a ErCtx, accounts: &'a CacheAccounts) -> Result<Self> {
        let hot = accounts.images[0].clone().context("warmed account missing")?;
        Ok(Self {
            er,
            accounts,
            hot,
            hash: [0; layout::HASH_SIZE],
            id: 0,
        })
    }

    async fn progress(&mut self, protected: usize) -> Result<()> {
        time::timeout(TIMEOUT, async {
            while !self.step(protected).await? {}
            Ok(())
        })
        .await?
    }

    async fn during(
        &mut self,
        protected: usize,
        operation: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        let mut operation = pin!(operation);
        loop {
            let mut step = pin!(self.step(protected));
            tokio::select! {
                biased;
                outcome = &mut step => { outcome?; }
                outcome = &mut operation => {
                    outcome?;
                    // Finish any submitted fold before advancing to the next phase.
                    step.await?;
                    return Ok(());
                }
            }
        }
    }

    async fn step(&mut self, protected: usize) -> Result<bool> {
        let accounts = self.accounts;
        self.id += 1;
        let ixs = [REDLINE.fold_hashes(self.id, 0, &accounts.keys[..1])];
        let signature = accounts.sender.submit(&ixs).await?;
        let outcome = self.er.api().await_transaction(&signature).await?;
        let meta = transaction_meta(&outcome)?;
        if let Some(error) = &meta.err {
            ensure!(
                TransactionError::from(error.clone()) == TransactionError::ProgramAccountNotFound,
                "warmed transaction {signature} failed: {error:?}"
            );
        } else {
            self.hash = HashState::fold(self.id, &[self.hash], 0);
            let data = &mut self.hot.data;
            let mut header = CellHeader::try_decode(data)?;
            header.value = self.id;
            header.revision += 2;
            header.write(data)?;
            data[layout::HASH_OFFSET..layout::HASH_OFFSET + layout::HASH_SIZE]
                .copy_from_slice(&self.hash);
        }
        let images = self.er.local_accounts(&ACCOUNT_OWNERS, &accounts.keys[..protected]).await?;
        ensure!(
            images[0].as_ref() == Some(&self.hot),
            "warmed account image differs"
        );
        ensure!(
            images[1..] == accounts.images[1..protected],
            "protected account images differ"
        );
        Ok(meta.err.is_none())
    }
}
