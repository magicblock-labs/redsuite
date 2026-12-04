use std::{rc::Rc, time::Duration};

use super::{
    account_fetch, await_local_value, await_released, check_value, delegate_cells,
    finish_undelegation, hold_undelegation, BASE_REFRESH, BASE_REWRITE, ER_WRITE,
};
use crate::{ACCOUNT_OWNERS, ACCOUNT_SPACE, PAYER_LAMPORTS};
use anyhow::{ensure, Context};
use redsuite_core::{
    netfault::{Faults, Selector, Transport},
    programs::REDLINE,
    wait, BaseCtx, ChainCtx, ErCtx, Result, Scenario,
};

const TIMEOUT: Duration = Duration::from_secs(20);

/// Recovers a mirror after losing its last watch without disturbing a pending undelegation.
pub struct WsReconnect {
    base: Rc<BaseCtx>,
    er: ErCtx,
    faults: Rc<Faults>,
}

impl Scenario for WsReconnect {
    async fn setup(base: Rc<BaseCtx>, er: ErCtx, _: ()) -> Result<Self> {
        let faults = er.faults()?;
        Ok(Self { base, er, faults })
    }

    async fn run(self) -> Result<()> {
        let er = &self.er;
        let funder = self.base.funded_payer(PAYER_LAMPORTS).await?;
        let validator = er.identity();
        let payer = self.base.delegated_payer(&funder, validator, PAYER_LAMPORTS).await?;
        let cells = self.base.cells(REDLINE, &funder);
        let key = cells.create(ACCOUNT_SPACE, validator, 0).await?;
        let keys = &[key];
        let mirror = cells.create(ACCOUNT_SPACE, validator, 1).await?;
        let mirrors = &[mirror];

        // ChainSync retires account watches on delegation, so use a separate mirror for the loss.
        let ack = Selector::method("accountSubscribe").ws().subscription_ack().account(&mirror);
        let initial = self.faults.observe(ack.clone());
        er.account(&mirror).await?.context("read-only mirror missing")?;
        initial.wait_hit(TIMEOUT).await.context("establish mirror WebSocket watch")?;
        initial.remove();

        delegate_cells(&self.base, &funder, validator, 0..1).await?;
        er.cells(REDLINE, &payer).write(ER_WRITE, keys).await?;
        let settlement = hold_undelegation(er, &self.faults, &funder, keys, TIMEOUT).await?;
        let protected = er.local_accounts(&ACCOUNT_OWNERS, keys).await?;
        check_value(&protected, ER_WRITE)?;

        er.local_accounts(&ACCOUNT_OWNERS, mirrors).await?[0]
            .as_ref()
            .context("mirror not resident before disconnect")?;
        self.faults.disconnect(Transport::Ws);
        await_released(er, mirrors).await?;

        let replacement = self.faults.observe(ack);
        cells.write(BASE_REWRITE, mirrors).await?;
        // Reads can fail until the replacement socket is ready to subscribe.
        wait::retry("read reacquires the evicted mirror", TIMEOUT, async || {
            check_value(&[er.account(&mirror).await?], BASE_REWRITE)
        })
        .await?;
        replacement
            .wait_hit(TIMEOUT)
            .await
            .context("establish replacement WebSocket watch")?;
        ensure!(
            er.local_accounts(&ACCOUNT_OWNERS, keys).await? == protected,
            "losing and reacquiring the mirror changed the protected image"
        );

        // Only the replacement account watch can deliver this new value.
        self.faults.stall(account_fetch(&mirror).response());
        self.faults
            .discard_notifications(Selector::method("programNotification").account(&mirror));
        cells.write(BASE_REFRESH, mirrors).await?;
        await_local_value(
            er,
            "post-reconnect write reaches the resident mirror",
            mirrors,
            BASE_REFRESH,
        )
        .await?;

        finish_undelegation(&self.base, settlement, keys, &protected).await?;

        // Base confirmation does not mean the ER has completed the handoff to a read-only mirror.
        cells.write(BASE_REWRITE, keys).await?;
        await_local_value(
            er,
            "ER has refreshed the settled account",
            keys,
            BASE_REWRITE,
        )
        .await?;

        self.faults.reset().await
    }
}
