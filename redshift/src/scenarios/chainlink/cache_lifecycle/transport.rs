use std::time::Duration;

use anyhow::ensure;
use redsuite_core::{programs::REDLINE, wait, ChainCtx, Result};

use super::{
    await_fetched_value, await_local_value, await_released, cache_evictions, check_value,
    delegate_cells, finish_undelegation, hold_undelegation, CacheLifecycle, BASE_REFRESH,
    BASE_REWRITE, ER_WRITE,
};
use crate::{ACCOUNT_OWNERS, ACCOUNT_SPACE, PAYER_LAMPORTS};

const TIMEOUT: Duration = Duration::from_secs(30);
const CLONED_COUNT: usize = 1;
const PENDING_COUNT: usize = 2;

impl CacheLifecycle {
    /// Tests gRPC discovery of base rewrites and completed undelegation without cache eviction.
    /// HTTP fetch responses and WebSocket notifications are withheld to expose that path alone.
    pub(super) async fn transport_baseline(&self) -> Result<()> {
        let er = &self.er;
        let evictions_before = cache_evictions(er).await?;
        let validator = er.identity();
        let funder = self.base.funded_payer(PAYER_LAMPORTS).await?;
        let payer = self.base.delegated_payer(&funder, validator, PAYER_LAMPORTS).await?;

        let cells = self.base.cells(REDLINE, &funder);
        let keys = cells
            .create_many(ACCOUNT_SPACE, validator, CLONED_COUNT + PENDING_COUNT)
            .await?;
        let (cloned, pending) = keys.split_at(CLONED_COUNT);
        delegate_cells(&self.base, &funder, validator, CLONED_COUNT..keys.len()).await?;
        er.accounts(&keys).await?;
        er.cells(REDLINE, &payer).write(ER_WRITE, pending).await?;
        let images = er.local_accounts(&ACCOUNT_OWNERS, pending).await?;
        check_value(&images, ER_WRITE)?;

        let settlement = hold_undelegation(er, &self.faults, &funder, pending, TIMEOUT).await?;
        wait::retry(
            "gRPC mirror coverage before WebSocket loss",
            TIMEOUT,
            async || {
                let metrics = er.scrape_metrics().await?;
                let both =
                    metrics.get("engine_chainsync_coverage{coverage=\"both\"}").unwrap_or_default();
                let ws_only = metrics
                    .get("engine_chainsync_coverage{coverage=\"ws_only\"}")
                    .unwrap_or_default();
                ensure!(
                    both >= cloned.len() as f64 && ws_only == 0.0,
                    "coverage: {both} both, {ws_only} WebSocket-only"
                );
                Ok(())
            },
        )
        .await?;
        self.blackout_discovery(&keys);
        finish_undelegation(&self.base, settlement, pending, &images).await?;
        cells.write(BASE_REWRITE, pending).await?;
        cells.write(BASE_REFRESH, cloned).await?;

        await_local_value(
            er,
            "gRPC refreshes the cloned account",
            cloned,
            BASE_REFRESH,
        )
        .await?;
        await_released(er, pending).await?;

        self.faults.reset().await?;
        await_fetched_value(
            er,
            "released accounts reacquire base state",
            pending,
            BASE_REWRITE,
        )
        .await?;

        ensure!(
            cache_evictions(er).await? == evictions_before,
            "transport baseline evicted accounts"
        );
        Ok(())
    }
}
