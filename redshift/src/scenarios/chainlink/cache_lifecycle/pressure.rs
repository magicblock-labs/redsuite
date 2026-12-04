use std::{cell::Cell, rc::Rc, time::Duration};

use account::Account;
use anyhow::{ensure, Context};
use futures_util::future::{try_join, try_join_all};
use keypair::Keypair;
use pubkey::Pubkey;
use redsuite_core::{
    api::transaction_meta,
    netfault::{RuleHandle, Selector},
    programs::{CellHeader, CellId, HashState, REDLINE},
    rpc_types::response::TransactionError,
    system, wait, ChainCtx, Result, TxSender,
};
use signer::Signer;
use tokio::{sync::Notify, time};
use tracing::instrument;

use super::{
    await_fetched_value, await_local_value, cache_evictions, churn_cache, CacheLifecycle, Mode,
    BASE_REFRESH, BASE_REWRITE, CACHE_CAPACITY, ER_WRITE, FETCHES,
};
use crate::{
    program::{self, layout, DELEGATION_PROGRAM_ID},
    ACCOUNT_OWNERS, ACCOUNT_SPACE, PAYER_LAMPORTS,
};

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
}

#[derive(Default)]
struct TrafficProgress {
    sent: Notify,
    phase: Cell<TrafficPhase>,
}

#[derive(Clone, Copy, Default)]
enum TrafficPhase {
    #[default]
    Protected,
    Settling,
    Done,
}

impl CacheLifecycle {
    pub(super) async fn pressure(&self, mode: Mode, pool: &[Pubkey]) -> Result<()> {
        let (accounts, settlement) = self.prepare_accounts().await?;
        let evictions = cache_evictions(&self.er).await?;
        let progress = TrafficProgress::default();
        // Register before polling traffic so the first send cannot be missed.
        let warmed = progress.sent.notified();
        let faults = async {
            time::timeout(TIMEOUT, warmed).await.context("warmed traffic starts")?;
            churn_cache(&self.er, pool, evictions).await?;
            match mode {
                Mode::DiscoveryGap => {
                    self.blackout_discovery(&accounts.keys);
                }
                Mode::StaleFetch => self.stale_fetch(&accounts, &progress).await?,
            }
            self.complete_settlement(&accounts, &progress, settlement, mode).await
        };
        let (_, recovery) = time::timeout(
            SCENARIO_TIMEOUT,
            try_join(self.traffic(&accounts, &progress), faults),
        )
        .await??;

        ensure!(self.base.accounts(accounts.delegated()).await? == accounts.base_delegated);
        self.faults.reset().await?;
        recovery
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
    async fn prepare_accounts(&self) -> Result<(CacheAccounts, RuleHandle)> {
        let er = &self.er;
        let validator = er.identity();
        let funder = self.base.funded_payer(PAYER_LAMPORTS).await?;
        let owner = funder.pubkey();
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
        let delegates: Vec<_> = (1..=keys.len())
            .map(|index| {
                REDLINE.delegate(
                    owner,
                    CellId::new(owner, index as u64),
                    Some(validator),
                    u32::MAX,
                )
            })
            .collect();
        self.base.submit_and_confirm(&funder, &delegates).await?;
        er.accounts(&keys).await?;
        er.cells(REDLINE, &payer).write(ER_WRITE, &keys[1..]).await?;
        let settlement = self.hold_undelegation(&funder, pending, TIMEOUT).await?;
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
            settlement,
        ))
    }

    /// Checks hash evolution and protected images on each warmed transaction during faults.
    #[instrument(skip_all, err)]
    async fn traffic(&self, accounts: &CacheAccounts, progress: &TrafficProgress) -> Result<()> {
        let er = &self.er;
        let traffic_keys = &accounts.keys[..1];

        let mut hot = accounts.images[0].clone().context("warmed account missing")?;
        let mut hash = [0; layout::HASH_SIZE];
        let mut id = 0;
        while !matches!(progress.phase.get(), TrafficPhase::Done) {
            id += 1;
            let ixs = [REDLINE.fold_hashes(id, 0, traffic_keys)];
            let signature = wait::retry("warmed submission recovers", TIMEOUT, async || {
                accounts.sender.submit(&ixs).await
            })
            .await?;
            let outcome = er.api().await_transaction(&signature).await?;
            let meta = transaction_meta(&outcome)?;
            if let Some(error) = &meta.err {
                ensure!(
                    TransactionError::from(error.clone())
                        == TransactionError::ProgramAccountNotFound
                );
            } else {
                hash = HashState::fold(id, &[hash], 0);
                let data = &mut hot.data;
                let mut header = CellHeader::try_decode(data)?;
                header.value = id;
                header.revision += 2;
                header.write(data)?;
                data[layout::HASH_OFFSET..layout::HASH_OFFSET + layout::HASH_SIZE]
                    .copy_from_slice(&hash);
            }
            let images = er.local_accounts(&ACCOUNT_OWNERS, &accounts.keys).await?;
            // Settlement can release pending accounts while the scan is in flight.
            let checked = if matches!(progress.phase.get(), TrafficPhase::Protected) {
                accounts.keys.len()
            } else {
                DELEGATED_COUNT
            };
            ensure!(
                images[0].as_ref() == Some(&hot),
                "warmed account image differs"
            );
            ensure!(
                images[1..checked] == accounts.images[1..checked],
                "protected account images differ"
            );
            if meta.err.is_none() {
                progress.sent.notify_waiters();
            }
        }
        Ok(())
    }

    /// A subscription update queued during cold acquisition must survive the older snapshot.
    #[instrument(skip_all, err)]
    async fn stale_fetch(
        &self,
        accounts: &CacheAccounts,
        progress: &TrafficProgress,
    ) -> Result<()> {
        let er = &self.er;
        let target = accounts.mirror;
        let mirror = &[target];
        let pending = accounts.pending();
        ensure!(er.local_accounts(&ACCOUNT_OWNERS, mirror).await?[0].is_none());
        let before = self.base.cells(REDLINE, &accounts.funder).read(&target).await?.value;
        let latest = BASE_REFRESH + 1;
        let fetch = Selector::methods(&FETCHES).http().account(&target);
        let requests = self.faults.observe(fetch.clone().request());
        let old = self.faults.intercept(fetch.response());
        let notification = self
            .faults
            .observe(Selector::method("accountNotification").ws().notification().account(&target));
        let (read, ()) = try_join(er.account(&target), async {
            let old = old.wait(TIMEOUT).await?;
            let cells = self.base.cells(REDLINE, &accounts.funder);
            try_join(cells.write(latest, mirror), async {
                notification.wait_hit(TIMEOUT).await.context("cold mirror receives an update")?;
                // The fetch owns the same lease that the update needs. Wait for the wire
                // notification, not the local write, before letting the fetch finish.
                old.release();
                Result::Ok(())
            })
            .await?;
            notification.remove();
            Ok(())
        })
        .await?;
        let value = crate::account_id(read);
        ensure!(
            value == Some(before) || value == Some(latest),
            "unexpected cold mirror: {value:?}"
        );
        await_local_value(
            er,
            "queued update survives the stale snapshot",
            mirror,
            latest,
        )
        .await?;
        ensure!(
            requests.hits() == 1,
            "cold mirror retried its fetch; HTTP may have supplied the newer value"
        );
        requests.remove();
        let resumed = progress.sent.notified();
        time::timeout(TIMEOUT, resumed).await.context("warmed traffic recovers")?;
        ensure!(self
            .base
            .accounts(pending)
            .await?
            .iter()
            .all(|a| matches!(a, Some(a) if a.owner == DELEGATION_PROGRAM_ID)));
        Ok(())
    }

    /// Defers a passive discovery failure until after traffic drains and faults are cleared.
    #[instrument(skip_all, err)]
    async fn complete_settlement(
        &self,
        accounts: &CacheAccounts,
        progress: &TrafficProgress,
        settlement: RuleHandle,
        mode: Mode,
    ) -> Result<Result<()>> {
        let er = &self.er;
        let readonly = &[accounts.mirror];
        let pending = accounts.pending();
        progress.phase.set(TrafficPhase::Settling);
        settlement.remove();
        self.base
            .api()
            .await_accounts(pending, "base undelegation", |actual| {
                for (actual, expected) in actual.iter().zip(&accounts.images[DELEGATED_COUNT..]) {
                    let actual = actual.as_ref().map(|a| (a.owner, &a.data));
                    let expected = expected.as_ref().map(|a| (program::id(), &a.data));
                    ensure!(actual == expected);
                }
                Result::Ok(())
            })
            .await?;
        self.base.cells(REDLINE, &accounts.funder).write(BASE_REWRITE, pending).await?;
        let recovery = if matches!(mode, Mode::DiscoveryGap) {
            let deleted = time::timeout(TIMEOUT, self.await_released(pending)).await?;
            self.faults.restore();
            deleted
        } else {
            Ok(())
        };
        // Released mirrors can be evicted; each probe must request acquisition again.
        await_fetched_value(
            er,
            "completed accounts refetch current base state",
            pending,
            BASE_REWRITE,
        )
        .await?;
        self.base.cells(REDLINE, &accounts.funder).write(BASE_REFRESH, readonly).await?;
        await_fetched_value(
            er,
            "final readonly mirrors synchronized",
            readonly,
            BASE_REFRESH,
        )
        .await?;
        let local = er.local_accounts(&ACCOUNT_OWNERS, readonly).await?;
        // Readonly entries may be evicted after the fetch.
        for local in local.into_iter().flatten() {
            ensure!(CellHeader::written_id(&local.data) == Some(BASE_REFRESH));
        }
        progress.phase.set(TrafficPhase::Done);
        Ok(recovery)
    }
}
