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
    topology::local_account_owners,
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
    let check_protected = async || {
        ensure!(
            er.local_images(protected).await? == before,
            "protected ER images changed"
        );
        ensure!(
            base.accounts(protected).await? == base_before,
            "protected base images changed"
        );
        Ok(())
    };
    let expected = er.account(&mirror).await?.context("cache mirror missing")?;
    let owners = local_account_owners();
    ensure!(base.account(&mirror).await?.as_ref() == Some(&expected));
    ensure!(er.local_account(owners, &mirror).await?.as_ref() == Some(&expected));
    churn_cache(er, pool).await?;
    wait::observe(
        "resident mirror evicted under bounded cache pressure",
        Duration::from_secs(20),
        async || {
            let resident = er.local_account(owners, &mirror).await?.is_some();
            Ok(wait::when(!resident, resident))
        },
    )
    .await?;
    check_protected().await?;
    ensure!(er.account(&mirror).await?.as_ref() == Some(&expected));
    ensure!(er.local_account(owners, &mirror).await?.as_ref() == Some(&expected));
    ensure!(base.account(&mirror).await? == Some(expected));
    check_protected().await
}

async fn cache_evictions(er: &ErCtx) -> Result<f64> {
    er.scrape_metrics().await?.get(EVICTIONS).context("eviction metric missing")
}

async fn churn_cache(er: &ErCtx, pool: &[Pubkey]) -> Result<()> {
    let previous = cache_evictions(er).await?;
    for chunk in pool.chunks(FETCH_BATCH) {
        er.accounts(chunk).await?;
    }
    let current = cache_evictions(er).await?;
    ensure!(
        current > previous,
        "cache eviction count did not advance from {previous}"
    );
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
    /// Leave gRPC discovery and the committor's signature subscriptions running.
    fn blackout_discovery(&self, keys: &[Pubkey]) {
        for key in keys {
            // A rejected fetch exercises fallback deletion without waiting out provider retries.
            self.faults.reject(account_fetch(key).request(), "cache discovery blackout");
        }
        self.faults.discard_notifications(Selector::methods(&[
            "accountNotification",
            "programNotification",
        ]));
    }

    async fn reacquire_released(&self, pending: &[Pubkey], timeout: Duration) -> Result<()> {
        // Do not lift the blackout or issue a client read until ChainSync has released the images.
        let er = &self.er;
        await_released(er, pending, timeout).await?;
        self.faults.reset().await?;
        await_fetched_value(
            er,
            "released accounts reacquire base state",
            pending,
            BASE_REWRITE,
            timeout,
        )
        .await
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
async fn await_mirror_value(er: &ErCtx, what: &str, keys: &[Pubkey], expected: u64) -> Result<()> {
    er.api()
        .await_query(what, async || {
            let accounts = er.local_accounts(&[program::ID], keys).await?;
            Ok(wait::check(check_value(&accounts, expected)))
        })
        .await
}

async fn await_released(er: &ErCtx, keys: &[Pubkey], timeout: Duration) -> Result<()> {
    // Scan the pending owner first: a DLP-to-program transition must not look like deletion.
    let [program, dlp] = ACCOUNT_OWNERS;
    wait::observe("accounts leave the resident cache", timeout, async || {
        let accounts = er.local_accounts(&[dlp, program], keys).await?;
        let resident = accounts.iter().flatten().count();
        Ok(wait::when(resident == 0, resident))
    })
    .await?;
    Ok(())
}

/// Retry explicit reads when a replacement watch is not ready yet.
async fn await_fetched_value(
    er: &ErCtx,
    what: &str,
    keys: &[Pubkey],
    expected: u64,
    timeout: Duration,
) -> Result<()> {
    wait::retry(what, timeout, async || {
        check_value(&er.accounts(keys).await?, expected)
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
