mod pressure;
mod transport;

use crate::ACCOUNT_OWNERS;
use account::Account;
use anyhow::{ensure, Context};
use keypair::Keypair;
use pubkey::Pubkey;
use redsuite_core::{
    netfault::{Faults, RuleHandle, Selector, Transport},
    programs::{CellHeader, SettlementMode, REDLINE},
    wait, BaseCtx, ChainCtx, ErCtx, Result, Scenario,
};
use signer::Signer;
use std::{rc::Rc, time::Duration};

pub const CACHE_CAPACITY: usize = 256;
const FETCH_BATCH: usize = 32;
const EVICTIONS: &str = "engine_keeper_account_cache_evictions";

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

/// Fault profiles with separate account state and a shared eviction pool.
#[derive(Clone, Copy)]
enum Mode {
    /// Releases stale fetches amid eviction and reconnect churn.
    StaleFetch,
    /// Completes undelegation while HTTP/WS discovery paths are unavailable.
    DiscoveryGap,
}

/// Checks stale-fetch ordering or reconnect recovery while preserving pending/delegated residents.
/// Runs warmed traffic throughout pressure so cache correctness is
/// checked alongside execution progress.
pub struct CacheLifecycle {
    base: Rc<BaseCtx>,
    faults: Rc<Faults>,
    er: ErCtx,
}

impl CacheLifecycle {
    async fn hold_undelegation(
        &self,
        funder: &Keypair,
        pending: &[Pubkey],
        timeout: Duration,
    ) -> Result<RuleHandle> {
        let settlement = self
            .faults
            .stall(Selector::method("sendTransaction").http().request().account(&pending[0]));
        let instruction = REDLINE
            .batch()
            .nonce(1)
            .settle(funder.pubkey(), pending, SettlementMode::Undelegate)
            .build();
        self.er.submit_and_confirm(funder, &[instruction]).await?;
        settlement.wait_hit(timeout).await?;
        Ok(settlement)
    }

    /// Leaves gRPC as the only discovery source for these accounts.
    fn blackout_discovery(&self, keys: &[Pubkey]) -> RuleHandle {
        let ws = self.faults.stall(Selector::default().ws().response().notification());
        for key in keys {
            self.faults.stall(Selector::methods(&FETCHES).http().response().account(key));
        }
        self.faults.disconnect(Transport::Ws);
        ws
    }
}

impl Scenario for CacheLifecycle {
    async fn setup(base: Rc<BaseCtx>, er: ErCtx, _: ()) -> Result<Self> {
        let faults = er.faults()?;
        Ok(Self { base, er, faults })
    }
    /// Runs the no-eviction baseline before sharing one pool between the pressure cases.
    async fn run(self) -> Result<()> {
        self.transport_baseline().await?;
        let pool = self.prepare_pool().await?;
        self.pressure(Mode::DiscoveryGap, &pool).await?;
        self.pressure(Mode::StaleFetch, &pool).await
    }
}

impl CacheLifecycle {
    /// Local-only probes cannot refill released images while transport is unavailable.
    async fn await_released(&self, keys: &[Pubkey]) -> Result<()> {
        self.er
            .api()
            .await_query(
                "released images disappear during the subscription outage",
                async || {
                    let accounts = self.er.local_accounts(&ACCOUNT_OWNERS, keys).await?;
                    let absent = accounts.iter().all(Option::is_none);
                    Ok(wait::when(absent, absent))
                },
            )
            .await?;
        Ok(())
    }
}

const ER_WRITE: u64 = 700;
const BASE_REWRITE: u64 = 900;
const BASE_REFRESH: u64 = 901;
const FETCHES: [&str; 2] = ["getAccountInfo", "getMultipleAccounts"];

/// Reissues acquisition after each slot because an earlier failed read cannot create a subscription.
async fn await_fetched_value(er: &ErCtx, what: &str, keys: &[Pubkey], expected: u64) -> Result<()> {
    er.api()
        .await_query(what, async || {
            let values: Vec<_> =
                er.accounts(keys).await?.into_iter().map(crate::account_id).collect();
            let current = values.iter().all(|value| *value == Some(expected));
            Ok(wait::when(current, values))
        })
        .await?;
    Ok(())
}

/// Seeds from local state, then watches updates without a client fetch masking discovery failures.
async fn await_local_value(er: &ErCtx, what: &str, keys: &[Pubkey], expected: u64) -> Result<()> {
    let mut watch = er.api().watch_accounts(keys).await?;
    watch.seed(er.local_accounts(&ACCOUNT_OWNERS, keys).await?)?;
    watch.until(what, |accounts| check_value(accounts, expected)).await
}

fn check_value(accounts: &[Option<Account>], expected: u64) -> Result<()> {
    for account in accounts {
        let actual = account.as_ref().and_then(|a| CellHeader::written_id(&a.data));
        ensure!(actual == Some(expected));
    }
    Ok(())
}
