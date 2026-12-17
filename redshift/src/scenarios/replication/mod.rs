pub mod observations;
pub mod replicated_runtime;
pub mod replication_promotion;
pub mod replication_recovery;
pub mod replication_settlement_recovery;
mod runtime;
pub mod snapshot_bootstrap;

use std::time::Duration;

use magicblock_config::LeaderParams;
use redsuite_core::topology::defer_grpc_account_watches;

pub(super) fn settings(params: &mut LeaderParams) {
    defer_grpc_account_watches(params);
    params.engine.blockstore.blocktime = Duration::from_millis(40);
    params.engine.blockstore.superblock = 0;
    params.engine.blockstore.checkpoint = observations::CHECKPOINT_SLOTS;
    params.engine.ledger.size_limit = i64::MAX as u64;
}
