use std::{rc::Rc, time::Duration};

use super::{
    account_fetch, await_fetched_value, await_mirror_value, await_released, check_value,
    delegate_cells, finish_undelegation, hold_undelegation, BASE_REFRESH, BASE_REWRITE, ER_WRITE,
};
use crate::{ACCOUNT_OWNERS, ACCOUNT_SPACE, PAYER_LAMPORTS};
use anyhow::{ensure, Context};
use redsuite_core::{
    netfault::{Faults, Selector},
    programs::REDLINE,
    BaseCtx, ChainCtx, ErCtx, Result, Scenario,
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
        self.faults.trace_ws_account(&mirror);
        er.account(&mirror).await?.context("read-only mirror missing")?;

        delegate_cells(&self.base, &funder, validator, 0..1).await?;
        er.cells(REDLINE, &payer).write(ER_WRITE, keys).await?;
        let settlement = hold_undelegation(er, &self.faults, &funder, keys, TIMEOUT)
            .await
            .context("hold undelegation settlement")?;
        let protected = er.local_accounts(&ACCOUNT_OWNERS, keys).await?;
        check_value(&protected, ER_WRITE)?;

        er.local_account(&ACCOUNT_OWNERS, &mirror)
            .await?
            .context("mirror not resident before disconnect")?;
        let cut = self.faults.cut_ws_account(&mirror, TIMEOUT).await?;
        await_released(er, mirrors, TIMEOUT).await?;

        cells.write(BASE_REWRITE, mirrors).await?;
        await_fetched_value(
            er,
            "read reacquires the evicted mirror",
            mirrors,
            BASE_REWRITE,
            TIMEOUT,
        )
        .await?;
        self.faults.await_ws_account(&mirror, cut, TIMEOUT).await?;
        ensure!(
            er.local_accounts(&ACCOUNT_OWNERS, keys).await? == protected,
            "losing and reacquiring the mirror changed the protected image"
        );

        // Only the replacement account watch can deliver this new value.
        let fetch = self.faults.reject(
            account_fetch(&mirror).request(),
            "replacement watch must refresh the mirror",
        );
        let notifications = self
            .faults
            .discard_notifications(Selector::method("programNotification").account(&mirror));
        cells.write(BASE_REFRESH, mirrors).await?;
        await_mirror_value(
            er,
            "post-reconnect write reaches the resident mirror",
            mirrors,
            BASE_REFRESH,
        )
        .await?;
        fetch.remove();
        notifications.remove();

        finish_undelegation(&self.base, settlement, keys, &protected).await?;
        // Undelegation refreshes from base and installs a new watch for the settled account.
        self.faults.await_ws_account(&key, cut, TIMEOUT).await?;
        cells.write(BASE_REWRITE, keys).await?;
        await_mirror_value(
            er,
            "ER has refreshed the settled account",
            keys,
            BASE_REWRITE,
        )
        .await?;

        Ok(())
    }
}
