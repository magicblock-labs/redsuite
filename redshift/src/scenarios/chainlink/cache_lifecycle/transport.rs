use std::time::Duration;

use anyhow::{bail, ensure};
use redsuite_core::{
    programs::{CellId, REDLINE},
    ChainCtx, Result,
};
use signer::Signer;
use tokio::time::Instant;

use super::{
    await_local_value, cache_evictions, check_value, CacheLifecycle, BASE_REFRESH, BASE_REWRITE,
    ER_WRITE,
};
use crate::{program, ACCOUNT_OWNERS, ACCOUNT_SPACE, PAYER_LAMPORTS};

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
        let owner = funder.pubkey();
        let payer = self.base.delegated_payer(&funder, validator, PAYER_LAMPORTS).await?;

        let keys = self
            .base
            .cells(REDLINE, &funder)
            .create_many(ACCOUNT_SPACE, validator, CLONED_COUNT + PENDING_COUNT)
            .await?;
        let (cloned, pending) = keys.split_at(CLONED_COUNT);
        let delegates: Vec<_> = (CLONED_COUNT..keys.len())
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
        er.cells(REDLINE, &payer).write(ER_WRITE, pending).await?;
        check_value(
            &er.local_accounts(&ACCOUNT_OWNERS, pending).await?,
            ER_WRITE,
        )?;

        let settlement = self.hold_undelegation(&funder, pending, TIMEOUT).await?;
        let ws_blackout = self.blackout_discovery(&keys);
        settlement.remove();

        self.base
            .api()
            .await_accounts(pending, "base completes the undelegation", |accounts| {
                let settled = accounts.iter().all(
                    |account| matches!(account, Some(account) if account.owner == program::id()),
                );
                ensure!(settled);
                Result::Ok(())
            })
            .await?;
        self.base.cells(REDLINE, &funder).write(BASE_REWRITE, pending).await?;
        self.base.cells(REDLINE, &funder).write(BASE_REFRESH, cloned).await?;

        let refresh_started = Instant::now();
        await_local_value(
            er,
            "the er observes a base write to a cloned account while websocket \
             is cut",
            cloned,
            BASE_REFRESH,
        )
        .await?;
        let refresh = refresh_started.elapsed();
        if let Err(error) = await_local_value(
            er,
            "undelegation discovered without WebSocket",
            pending,
            BASE_REWRITE,
        )
        .await
        {
            let served: Vec<_> =
                er.accounts(pending).await?.into_iter().map(crate::account_id).collect();
            bail!(
                "{error:#}; the cloned account did refresh over grpc after \
                 {refresh:.1?}, and a direct client read returns {served:?}"
            );
        }

        ensure!(ws_blackout.hits() > 0);
        self.faults.restore();

        ensure!(
            cache_evictions(er).await? == evictions_before,
            "transport baseline evicted accounts"
        );
        self.faults.reset().await?;
        Ok(())
    }
}
