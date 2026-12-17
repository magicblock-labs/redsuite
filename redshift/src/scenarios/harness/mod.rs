pub mod example;

use std::time::Duration;

use anyhow::Context;
use ledger::testkit::{inspect_published, PublishedLedger};
use redsuite_core::{
    topology::{RestartConfig, RestartOutcome},
    ErCtx, Result,
};
use signature::Signature;

/// Captures published ledger data after the old process stops and before replay.
pub(super) async fn restart_with_ledger(
    er: &ErCtx,
    hard_kill: bool,
    ready_timeout: Duration,
    signatures: impl IntoIterator<Item = Signature>,
) -> Result<RestartOutcome<PublishedLedger>> {
    let signatures = signatures.into_iter().collect();
    er.restart(RestartConfig {
        hard_kill,
        ready_timeout,
        before_start: Box::new(move |params| {
            let path = &params.engine.ledger.directory;
            inspect_published(path, &signatures)
                .with_context(|| format!("inspecting stopped ledger at {}", path.display()))
        }),
    })
    .await
}
