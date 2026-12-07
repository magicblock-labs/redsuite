use std::{rc::Rc, time::Duration};

use anyhow::{ensure, Context};
use futures_util::future::try_join;
use redsuite_core::{
    netfault::Faults, programs::REDLINE, wait, BaseCtx, ChainCtx, ErCtx, Result, Scenario,
};

use super::{await_local_value, check_value, fetch_replies};
use crate::{ACCOUNT_OWNERS, ACCOUNT_SPACE, PAYER_LAMPORTS};

const TIMEOUT: Duration = Duration::from_secs(20);
const OLD: u64 = 901;
const NEW: u64 = 902;

/// A cold read takes the subscription value even when its older HTTP snapshot arrives later.
pub struct StaleFetchOrdering {
    base: Rc<BaseCtx>,
    er: ErCtx,
    faults: Rc<Faults>,
}

impl Scenario for StaleFetchOrdering {
    async fn setup(base: Rc<BaseCtx>, er: ErCtx, _: ()) -> Result<Self> {
        let faults = er.faults()?;
        Ok(Self { base, er, faults })
    }

    async fn run(self) -> Result<()> {
        let er = &self.er;
        let funder = self.base.funded_payer(PAYER_LAMPORTS).await?;
        let cells = self.base.cells(REDLINE, &funder);
        let key = cells.create(ACCOUNT_SPACE, er.identity(), 0).await?;
        let keys = &[key];
        cells.write(OLD, keys).await?;
        ensure!(
            er.local_accounts(&ACCOUNT_OWNERS, keys).await?[0].is_none(),
            "mirror is not cold"
        );

        let before = late_fetches(er).await?;
        let fetch = fetch_replies(&key);
        let snapshot = self.faults.intercept(fetch.clone());
        let (read, snapshot) = try_join(er.account(&key), async {
            let snapshot = snapshot.wait(TIMEOUT).await.context("capture the old HTTP snapshot")?;
            // Install the gate before writing NEW so no HTTP reply can supply it.
            self.faults.stall(fetch);
            cells.write(NEW, keys).await?;
            Result::Ok(snapshot)
        })
        .await?;
        check_value(&[read], NEW).context("cold read did not resolve before the HTTP snapshot")?;
        let newer =
            await_local_value(er, "subscription materializes the newer value", keys, NEW).await?;

        snapshot.release();
        er.api()
            .await_query("validator processes the late HTTP snapshot", async || {
                let completed = late_fetches(er).await?;
                Ok(wait::when(completed > before, completed))
            })
            .await?;
        ensure!(
            er.local_accounts(&ACCOUNT_OWNERS, keys).await? == newer,
            "late HTTP snapshot changed the resident mirror"
        );
        self.faults.reset().await
    }
}

// This ER has only one getAccountInfo caller and one cold read. Other fetch contexts
// (including the local-only program account scans) cannot advance this witness.
async fn late_fetches(er: &ErCtx) -> Result<f64> {
    let metrics = er.scrape_metrics().await?;
    Ok(metrics
        .0
        .iter()
        .find(|(name, _)| {
            name.starts_with("mbv_chainlink_pending_fetch_accounts_total{")
                && name.contains("entrypoint=\"rpc_get_account\"")
                && name.contains("fetch_reason=\"requested_account\"")
                && name.contains("layer=\"remote_account_provider\"")
                && name.contains("outcome=\"rpc_fetch_completed_after_update\"")
        })
        .map_or(0.0, |(_, count)| *count))
}
