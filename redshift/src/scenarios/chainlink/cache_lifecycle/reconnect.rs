use std::{rc::Rc, time::Duration};

use super::{
    await_local_value, check_value, delegate_cells, fetch_replies, finish_undelegation,
    hold_undelegation, BASE_REFRESH, BASE_REWRITE, ER_WRITE,
};
use crate::{ACCOUNT_OWNERS, ACCOUNT_SPACE, PAYER_LAMPORTS};
use anyhow::{ensure, Context};
use pubkey::Pubkey;
use redsuite_core::{
    netfault::{Faults, Selector, Transport},
    programs::REDLINE,
    BaseCtx, ChainCtx, ErCtx, Result, Scenario,
};

const TIMEOUT: Duration = Duration::from_secs(20);

/// Replays a protected watch on a replacement WebSocket without a cache-pressure backlog.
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

        let subscribe = Selector::method("accountSubscribe").ws();
        let initial = self.faults.observe(subscribe.clone().subscription_ack().account(&key));
        delegate_cells(&self.base, &funder, validator, 0..1).await?;
        er.cells(REDLINE, &payer).write(ER_WRITE, keys).await?;
        let settlement = hold_undelegation(er, &self.faults, &funder, keys, TIMEOUT).await?;
        initial.wait_hit(TIMEOUT).await.context("establish protected WebSocket watch")?;
        initial.remove();
        let protected = er.local_accounts(&ACCOUNT_OWNERS, keys).await?;
        check_value(&protected, ER_WRITE)?;

        reconnect(&self.faults, subscribe, &key).await?;
        ensure!(
            er.local_accounts(&ACCOUNT_OWNERS, keys).await? == protected,
            "replay changed the protected image"
        );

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

        // Only the direct account watch can deliver this new value.
        self.faults.stall(fetch_replies(&key));
        self.faults
            .discard_notifications(Selector::method("programNotification").account(&key));
        cells.write(BASE_REFRESH, keys).await?;
        await_local_value(
            er,
            "post-reconnect write reaches the resident mirror",
            keys,
            BASE_REFRESH,
        )
        .await?;
        self.faults.reset().await
    }
}

async fn reconnect(faults: &Faults, subscribe: Selector, key: &Pubkey) -> Result<()> {
    let request = faults.observe(subscribe.clone().request().account(key));
    let reply = faults.observe(subscribe.clone().response().account(key));
    let ack = subscribe.subscription_ack();
    let replay = faults.observe(ack.clone());
    let restored = faults.observe(ack.account(key));
    faults.disconnect(Transport::Ws);
    let result = restored.wait_hit(TIMEOUT).await.with_context(|| {
        let last_ack = replay.last_hit().map(|time| time.elapsed());
        format!(
            "replay for {key}: requests={}, replies={}, total successful replies={}, last ack age={last_ack:?}",
            request.hits(), reply.hits(), replay.hits(),
        )
    });
    for observation in [request, reply, replay, restored] {
        observation.remove();
    }
    result
}
