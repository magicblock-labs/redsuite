use std::{cell::Cell, rc::Rc, time::Duration};

use account::Account;
use anyhow::{ensure, Context};
use futures_util::future::{try_join, try_join_all};
use keypair::Keypair;
use pubkey::Pubkey;
use redsuite_core::{
    api::transaction_meta,
    netfault::{Held, RuleHandle, Selector, Transport},
    programs::{CellHeader, CellId, HashState, REDLINE},
    rpc_types::response::TransactionError,
    system, wait, ChainCtx, Result, TxSender,
};
use signer::Signer;
use tokio::{
    sync::Notify,
    time::{self, Instant},
};
use tracing::instrument;

use super::{
    await_local_value, cache_evictions, check_value, churn_cache, CacheLifecycle, Mode,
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
        let (accounts, stale, settlement) = self.prepare_accounts(mode).await?;
        let evictions = cache_evictions(&self.er).await?;
        let progress = TrafficProgress::default();
        // Register before polling traffic so the first send cannot be missed.
        let warmed = progress.sent.notified();
        let faults = async {
            time::timeout(TIMEOUT, warmed).await.context("warmed traffic starts")?;
            for held in stale {
                held.release();
            }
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
    async fn prepare_accounts(&self, mode: Mode) -> Result<(CacheAccounts, Vec<Held>, RuleHandle)> {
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
        let stale: Vec<_> = match mode {
            Mode::DiscoveryGap => Vec::new(),
            Mode::StaleFetch => keys
                .iter()
                .map(|key| {
                    self.faults.intercept(
                        Selector::method("programNotification").ws().notification().account(key),
                    )
                })
                .collect(),
        };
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
        let stale = try_join_all(stale.into_iter().map(|trap| trap.wait(TIMEOUT))).await?;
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
            stale,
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

    /// A delayed stale response must not replace the newer subscription image.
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
        // Holding a subscribe reply can turn normal replay into a setup timeout.
        let subscribe = Selector::method("accountSubscribe").ws().response();
        let reconnect = self.faults.observe(subscribe.clone().account(&pending[0]));
        self.faults.disconnect(Transport::Ws);
        reconnect.wait_hit(TIMEOUT).await.context("pending account resubscribe reply")?;
        reconnect.remove();

        let registered = self.faults.observe(subscribe.account(&target));
        let fetch = Selector::methods(&FETCHES).http().response().account(&target);
        let old = self.faults.intercept(fetch.clone());
        let latest = BASE_REFRESH + 1;
        let (read, retries) = try_join(er.account(&target), async {
            let old = old.wait(TIMEOUT).await?;
            // A later HTTP retry must not supply the value we expect from the subscription.
            let retries = self.faults.stall(fetch);
            registered.wait_hit(TIMEOUT).await.context("cold mirror subscribe reply")?;
            registered.remove();
            let notification = self.faults.observe(
                Selector::method("accountNotification").ws().notification().account(&target),
            );
            self.base.cells(REDLINE, &accounts.funder).write(latest, mirror).await?;
            notification.wait_hit(TIMEOUT).await.context("cold mirror receives an update")?;
            notification.remove();
            await_local_value(er, "newer value arrives before stale fetch", mirror, latest).await?;
            let resumed = progress.sent.notified();
            old.release();
            time::timeout(TIMEOUT, resumed).await.context("warmed traffic recovers")?;
            Ok(retries)
        })
        .await?;
        ensure!(crate::account_id(read) == Some(latest));
        await_local_value(er, "stale fetch leaves mirror unchanged", mirror, latest).await?;
        retries.remove();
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
        let released_at = Instant::now();
        self.base.cells(REDLINE, &accounts.funder).write(BASE_REWRITE, pending).await?;
        let recovery = if matches!(mode, Mode::DiscoveryGap) {
            await_local_value(
                er,
                "ER discovers the completed undelegation",
                pending,
                BASE_REWRITE,
            )
            .await
            .and_then(|()| {
                let elapsed = released_at.elapsed();
                ensure!(elapsed <= TIMEOUT);
                Ok(())
            })
        } else {
            // Completed accounts are evictable mirrors. A later reconnect
            // gap can invalidate them, so verify normal access refetches them.
            er.api()
                .await_accounts(
                    pending,
                    "completed accounts refetch current base state",
                    |observed| check_value(observed, BASE_REWRITE),
                )
                .await?;
            Ok(())
        };
        self.base.cells(REDLINE, &accounts.funder).write(BASE_REFRESH, readonly).await?;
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
        progress.phase.set(TrafficPhase::Done);
        Ok(recovery)
    }
}
