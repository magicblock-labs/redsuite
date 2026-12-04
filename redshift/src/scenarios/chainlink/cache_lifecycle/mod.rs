mod pressure;
mod reconnect;
mod stale_fetch;
mod transport;

pub use reconnect::WsReconnect;
pub use stale_fetch::StaleFetchOrdering;

use crate::{program, ACCOUNT_OWNERS};
use account::Account;
use anyhow::{ensure, Context};
use keypair::Keypair;
use pubkey::Pubkey;
use redsuite_core::{
    netfault::{Faults, RuleHandle, Selector},
    programs::{CellHeader, CellId, SettlementMode, REDLINE},
    wait, BaseCtx, ChainCtx, ErCtx, Result, Scenario,
};
use signer::Signer;
use std::{ops::Range, rc::Rc, time::Duration};

pub const CACHE_CAPACITY: usize = 256;
const FETCH_BATCH: usize = 32;
const EVICTIONS: &str = "engine_keeper_account_cache_evictions_total";

/// Witnesses mirror eviction/refetch while requiring protected resident images to remain unchanged.
/// Uses local-only reads for the eviction witness so observation cannot refill the cache entry.
pub async fn pressure_preserves(
    base: &BaseCtx,
    er: &ErCtx,
    mirror: Pubkey,
    pool: &[Pubkey],
    protected: &[Pubkey],
) -> Result<()> {
    let before = er.local_images(protected).await?;
    ensure!(
        before.iter().all(Option::is_some),
        "protected cache image missing"
    );
    let base_before = base.accounts(protected).await?;
    let expected = er.account(&mirror).await?.context("cache mirror missing")?;
    ensure!(base.account(&mirror).await? == Some(expected.clone()));
    ensure!(er.local_images(&[mirror]).await? == vec![Some(expected.clone())]);
    let evictions = cache_evictions(er).await?;
    churn_cache(er, pool, evictions).await?;
    tokio::time::timeout(
        Duration::from_secs(20),
        er.api().await_query(
            "resident mirror evicted under bounded cache pressure",
            async || {
                let images = er.local_images(&[mirror]).await?;
                let resident = images.iter().filter(|image| image.is_some()).count();
                Ok(wait::when(images == vec![None], resident))
            },
        ),
    )
    .await
    .context("cache mirror eviction not witnessed within 20s")??;
    ensure!(er.local_images(protected).await? == before);
    ensure!(base.accounts(protected).await? == base_before);
    ensure!(er.account(&mirror).await? == Some(expected.clone()));
    ensure!(er.local_images(&[mirror]).await? == vec![Some(expected.clone())]);
    ensure!(base.account(&mirror).await? == Some(expected));
    ensure!(er.local_images(protected).await? == before);
    ensure!(base.accounts(protected).await? == base_before);
    Ok(())
}

async fn cache_evictions(er: &ErCtx) -> Result<f64> {
    er.scrape_metrics().await?.get(EVICTIONS).context("eviction metric missing")
}

async fn churn_cache(er: &ErCtx, pool: &[Pubkey], previous: f64) -> Result<()> {
    for chunk in pool.chunks(FETCH_BATCH) {
        er.accounts(chunk).await?;
    }
    let current = cache_evictions(er).await?;
    ensure!(current > previous);
    Ok(())
}

/// Checks discovery through a transport gap while preserving pending/delegated residents.
/// Runs warmed traffic throughout pressure so cache correctness is
/// checked alongside execution progress.
pub struct CacheLifecycle {
    base: Rc<BaseCtx>,
    faults: Rc<Faults>,
    er: ErCtx,
}

impl CacheLifecycle {
    /// Isolate gRPC discovery without disturbing the committor's signature subscriptions.
    fn blackout_discovery(&self, keys: &[Pubkey]) {
        for key in keys {
            self.faults.stall(account_fetch(key).response());
        }
        self.faults.discard_notifications(Selector::methods(&[
            "accountNotification",
            "programNotification",
        ]));
    }
}

impl Scenario for CacheLifecycle {
    async fn setup(base: Rc<BaseCtx>, er: ErCtx, _: ()) -> Result<Self> {
        let faults = er.faults()?;
        Ok(Self { base, er, faults })
    }
    /// Runs the same discovery gap with and without eviction pressure.
    async fn run(self) -> Result<()> {
        self.transport_baseline().await?;
        let pool = self.prepare_pool().await?;
        self.pressure(&pool).await
    }
}

const ER_WRITE: u64 = 700;
const BASE_REWRITE: u64 = 900;
const BASE_REFRESH: u64 = 901;

fn account_fetch(key: &Pubkey) -> Selector {
    Selector::methods(&["getAccountInfo", "getMultipleAccounts"])
        .http()
        .account(key)
}

async fn delegate_cells(
    base: &BaseCtx,
    funder: &Keypair,
    validator: Pubkey,
    indices: Range<usize>,
) -> Result<()> {
    let owner = funder.pubkey();
    let delegates: Vec<_> = indices
        .map(|index| {
            REDLINE.delegate(
                owner,
                CellId::new(owner, index as u64),
                Some(validator),
                u32::MAX,
            )
        })
        .collect();
    base.submit_and_confirm(funder, &delegates).await?;
    Ok(())
}

async fn hold_undelegation(
    er: &ErCtx,
    faults: &Faults,
    funder: &Keypair,
    pending: &[Pubkey],
    timeout: Duration,
) -> Result<RuleHandle> {
    let settlement =
        faults.stall(Selector::method("sendTransaction").http().request().account(&pending[0]));
    er.cells(REDLINE, funder).settle(1, pending, SettlementMode::Undelegate).await?;
    settlement.wait_hit(timeout).await?;
    Ok(settlement)
}

async fn finish_undelegation(
    base: &BaseCtx,
    settlement: RuleHandle,
    keys: &[Pubkey],
    images: &[Option<Account>],
) -> Result<()> {
    settlement.remove();
    base.api()
        .await_accounts(keys, "base completes undelegation", |accounts| {
            for (account, image) in accounts.iter().zip(images) {
                let account = account.as_ref().context("settled account missing")?;
                ensure!(
                    account.owner == program::id()
                        && image.as_ref().is_some_and(|image| account.data == image.data),
                    "settled owner or data differs from the ER image"
                );
            }
            Ok(())
        })
        .await
}

/// Waits for resident state without a client fetch masking discovery failures.
async fn await_local_value(
    er: &ErCtx,
    what: &str,
    keys: &[Pubkey],
    expected: u64,
) -> Result<Vec<Option<Account>>> {
    er.api()
        .await_query(what, async || {
            let accounts = er.local_accounts(&ACCOUNT_OWNERS, keys).await?;
            Ok(wait::check(
                check_value(&accounts, expected).map(|()| accounts),
            ))
        })
        .await
}

async fn await_released(er: &ErCtx, keys: &[Pubkey]) -> Result<()> {
    er.api()
        .await_query("accounts leave the resident cache", async || {
            let accounts = er.local_accounts(&ACCOUNT_OWNERS, keys).await?;
            let resident = accounts.iter().filter(|account| account.is_some()).count();
            Ok(wait::when(resident == 0, resident))
        })
        .await?;
    Ok(())
}

/// A read that races release may not establish a new subscription.
async fn await_fetched_value(er: &ErCtx, what: &str, keys: &[Pubkey], expected: u64) -> Result<()> {
    er.api()
        .await_query(what, async || {
            Ok(wait::check(check_value(
                &er.accounts(keys).await?,
                expected,
            )))
        })
        .await
}

fn check_value(accounts: &[Option<Account>], expected: u64) -> Result<()> {
    for account in accounts {
        let actual = account.as_ref().and_then(|a| CellHeader::written_id(&a.data));
        ensure!(
            actual == Some(expected),
            "expected cell value {expected}, got {actual:?}"
        );
    }
    Ok(())
}
