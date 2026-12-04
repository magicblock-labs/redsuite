use std::{rc::Rc, time::Duration};

use anyhow::{ensure, Context};
use futures_util::future::try_join;
use redsuite_core::{
    netfault::{Faults, Selector},
    programs::REDLINE,
    BaseCtx, ChainCtx, ErCtx, Result, Scenario,
};

use super::{account_fetch, await_local_value};
use crate::{ACCOUNT_OWNERS, ACCOUNT_SPACE, PAYER_LAMPORTS};

const TIMEOUT: Duration = Duration::from_secs(20);
const OLD: u64 = 901;
const NEW: u64 = 902;

/// A subscription update queued during cold acquisition survives the older HTTP snapshot.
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

        let fetch = account_fetch(&key);
        let requests = self.faults.observe(fetch.clone().request());
        let snapshot = self.faults.intercept(fetch.response());
        let notification = self
            .faults
            .observe(Selector::method("accountNotification").ws().notification().account(&key));
        let (read, ()) = try_join(er.account(&key), async {
            let snapshot = snapshot.wait(TIMEOUT).await.context("capture the old HTTP snapshot")?;
            try_join(cells.write(NEW, keys), async {
                notification.wait_hit(TIMEOUT).await.context("cold mirror receives an update")?;
                // The fetch holds the lease the update needs, so wait for the wire notification.
                snapshot.release();
                Result::Ok(())
            })
            .await?;
            Ok(())
        })
        .await?;
        let value = crate::account_id(read);
        ensure!(
            matches!(value, Some(OLD | NEW)),
            "unexpected cold mirror: {value:?}"
        );
        await_local_value(er, "queued update survives the stale snapshot", keys, NEW).await?;
        ensure!(
            requests.hits() == 1,
            "cold mirror retried its fetch; HTTP may have supplied the newer value"
        );
        self.faults.reset().await
    }
}
