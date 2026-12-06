pub mod aperture;
pub mod chainlink;
pub mod committor;
pub mod harness;
pub mod lifecycle;
pub mod replication;
pub mod scheduler;
pub mod storage;

use chainlink::projected_token_lifecycle::Mode as TokenMode;
use redsuite_core::{
    catalog::{BasePreparation, ErGroup, Fixture, ScenarioEntry, DEFAULT},
    scenario, ChainCtx, PrivateErScenario, Scenario,
};
use signer::Signer;
use std::time::Duration;

static RETRIES: ErGroup = ErGroup {
    proxy: true,
    ..ErGroup::new("transaction-retries")
};
static REPLAY: ErGroup = ErGroup::new("transaction-replay");
static COMMITTOR: ErGroup = ErGroup {
    proxy: true,
    ..ErGroup::new("committor-faults")
};
static CHAINLINK_FAULTS: ErGroup = ErGroup {
    proxy: true,
    ..ErGroup::new("chainlink-faults")
};
static CACHE: ErGroup = ErGroup {
    settings: |p| {
        p.engine.accountsdb.lru_capacity = 256;
    },
    proxy: true,
    ..ErGroup::new("small-cache")
};
static STORAGE: ErGroup = ErGroup {
    settings: |p| {
        p.engine.blockstore.blocktime = Duration::from_millis(50);
        p.engine.blockstore.superblock = 128;
    },
    ..ErGroup::new("storage")
};
static FOLLOWER_RECOVERY: ErGroup = ErGroup {
    settings: |p| {
        p.engine.blockstore.superblock = 0;
        p.engine.blockstore.checkpoint = replication::observations::CHECKPOINT_SLOTS;
    },
    followers: 2,
    ..ErGroup::new("follower-recovery")
};

static LEDGER_RETENTION: ErGroup = ErGroup {
    settings: |p| {
        p.engine.blockstore.blocktime = Duration::from_millis(10);
        // Match Engine's ledger pressure-check cadence.
        p.engine.blockstore.superblock = 512;
        p.engine.ledger.size_limit = 1;
    },
    ..ErGroup::new("ledger-retention")
};

static RUNTIME: ErGroup = ErGroup {
    label: replication::replicated_runtime::LABEL,
    settings: replication::settings,
    proxy: true,
    followers: 2,
};

static BOOTSTRAP: ErGroup = ErGroup {
    label: replication::snapshot_bootstrap::LABEL,
    settings: replication::snapshot_bootstrap::settings,
    proxy: true,
    followers: 1,
};

static PROMOTION: ErGroup = ErGroup {
    label: replication::replication_promotion::LABEL,
    settings: replication::settings,
    proxy: true,
    followers: 1,
};

pub fn catalog() -> Vec<ScenarioEntry> {
    vec![
        scenario!(
            replication::snapshot_bootstrap::SnapshotBootstrap,
            exclusive(&BOOTSTRAP, &[], ())
        ),
        scenario!(
            replication::replicated_runtime::ReplicatedRuntime,
            exclusive(&RUNTIME, &[Fixture::RedlineProgram], ())
        )
        .prepare_with(&replication::replicated_runtime::PREPARE),
        scenario!(
            replication::replication_promotion::ReplicationPromotion,
            exclusive(&PROMOTION, &[Fixture::RedlineProgram], ())
        )
        .prepare_with(&replication::replication_promotion::PREPARE),
        scenario!(
            committor::dlp_v2_lifecycle::DlpV2Lifecycle,
            fresh(&[Fixture::RedshiftProgram], ())
        )
        .named("dlp_v2_lifecycle")
        .explicit_only(),
        scenario!(
            committor::dlp_v2_batch_delegate::DlpV2BatchDelegate,
            fresh(&[Fixture::RedshiftProgram], ())
        )
        .named("dlp_v2_batch_delegate")
        .explicit_only(),
        scenario!(
            committor::dlp_v2_buffered_lifecycle::DlpV2BufferedLifecycle,
            fresh(&[Fixture::RedshiftProgram], ())
        )
        .named("dlp_v2_buffered_lifecycle")
        .explicit_only(),
        scenario!(
            committor::dlp_v2_buffered_settlement::DlpV2BufferedSettlement,
            shared(&DEFAULT, &[Fixture::RedshiftProgram], ())
        )
        .named("dlp_v2_buffered_settlement")
        .explicit_only(),
        scenario!(
            committor::dlp_v2_large_direct_lifecycle::DlpV2LargeDirectLifecycle,
            shared(&DEFAULT, &[Fixture::RedshiftProgram], ())
        )
        .named("dlp_v2_large_direct_lifecycle")
        .explicit_only(),
        scenario!(
            committor::dlp_mixed_settlement::DlpMixedSettlement,
            shared(&DEFAULT, &[Fixture::RedshiftProgram], ())
        )
        .named("dlp_mixed_settlement")
        .explicit_only(),
        scenario!(
            lifecycle::restart_under_load::RestartUnderLoad,
            exclusive(&STORAGE, &[Fixture::RedlineProgram], ())
        ),
        scenario!(
            storage::ledger_retention_consistency::LedgerRetentionConsistency,
            exclusive(&LEDGER_RETENTION, &[Fixture::RedshiftProgram], ())
        ),
        scenario!(
            replication::replication_recovery::ReplicationRecovery,
            exclusive(&FOLLOWER_RECOVERY, &[Fixture::RedshiftProgram], ())
        ),
        scenario!(
            storage::checkpoint_recovery::CheckpointRecovery,
            exclusive(&STORAGE, &[Fixture::RedshiftProgram], ())
        ),
        scenario!(
            storage::account_reads_during_resize::AccountReadsDuringResize,
            exclusive(&STORAGE, &[Fixture::RedshiftProgram], ())
        ),
        scenario!(
            chainlink::cache_lifecycle::CacheLifecycle,
            exclusive(&CACHE, &[Fixture::RedlineProgram], ())
        ),
        scenario!(
            committor::intent_execution_and_accounting::IntentExecutionAndAccounting,
            shared(&COMMITTOR, &[Fixture::RedshiftProgram], ())
        ),
        scenario!(
            committor::commit_recovery::CommitRecovery,
            exclusive(
                &COMMITTOR,
                &[Fixture::RedlineProgram, Fixture::RedshiftProgram],
                ()
            )
        )
        .ordered(1),
        scenario!(
            committor::commit_snapshot_ordering::CommitSnapshotOrdering,
            shared(&COMMITTOR, &[Fixture::RedlineProgram], ())
        )
        .ordered(1),
        scenario!(
            committor::undelegation_recovery::UndelegationRecovery,
            exclusive(&COMMITTOR, &[Fixture::RedlineProgram], ())
        )
        .ordered(1),
        scenario!(
            committor::stale_delegation_session_isolation::StaleDelegationSessionIsolation,
            shared(&DEFAULT, &[Fixture::RedshiftProgram], ())
        ),
        scenario!(
            committor::settlement_lifecycle::SettlementLifecycle,
            shared(
                &DEFAULT,
                &[Fixture::RedlineProgram, Fixture::RedshiftProgram],
                ()
            )
        ),
        scenario!(
            chainlink::program_upgrade_consistency::ProgramUpgradeConsistency,
            fresh(
                &[Fixture::RedlineProgram, Fixture::UpgradeProbe, Fixture::UpgradeProbeUpgraded],
                ()
            )
        ),
        scenario!(
            chainlink::program_clone_allowlist::ProgramCloneAllowlist,
            fresh(&[Fixture::RedshiftProgram], ())
        ),
        scenario!(
            chainlink::program_materialization::ProgramMaterialization,
            fresh(&[Fixture::RedlineProgram, Fixture::RedshiftProgram], ())
        ),
        scenario!(
            scheduler::scheduled_task_lifecycle::ScheduledTaskLifecycle,
            exclusive(&DEFAULT, &[Fixture::RedshiftProgram], ())
        ),
        scenario!(
            aperture::transaction_lifecycle::TransactionLifecycle,
            exclusive(
                &RETRIES,
                &[Fixture::RedlineProgram, Fixture::RedshiftProgram],
                aperture::transaction_lifecycle::Coverage::Admission
            )
        )
        .named("transaction_admission_and_observation"),
        scenario!(
            aperture::transaction_lifecycle::TransactionLifecycle,
            exclusive(
                &REPLAY,
                &[Fixture::RedshiftProgram],
                aperture::transaction_lifecycle::Coverage::Replay
            )
        )
        .named("transaction_replay_protection"),
        scenario!(
            aperture::rpc_state_and_events::RpcStateAndEvents,
            shared(&DEFAULT, &[Fixture::RedlineProgram], ())
        ),
        scenario!(
            aperture::token_rpc_views::TokenRpcViews,
            shared(&DEFAULT, &[], ())
        ),
        scenario!(
            aperture::rpc_compat_smoke::RpcCompatSmoke,
            shared(&DEFAULT, &[], ())
        ),
        scenario!(
            chainlink::account_mirroring_and_isolation::AccountMirroringAndIsolation,
            shared(&DEFAULT, &[Fixture::RedlineProgram], ())
        ),
        scenario!(
            chainlink::projected_token_lifecycle::ProjectedTokenLifecycle,
            exclusive(
                &CHAINLINK_FAULTS,
                &[Fixture::RedlineProgram],
                TokenMode::Backing
            )
        )
        .named("projected_token_backing_lifecycle")
        .ordered(1),
        scenario!(
            chainlink::projected_token_lifecycle::ProjectedTokenLifecycle,
            exclusive(
                &CHAINLINK_FAULTS,
                &[Fixture::RedlineProgram],
                TokenMode::Overlay
            )
        )
        .named("magic_ata_overlay_lifecycle")
        .ordered(1)
        .prepare_with(&RENT),
        scenario!(
            chainlink::post_delegation_risk_gate::PostDelegationRiskGate,
            fresh(&[], ())
        )
        .prepare_with(&RENT),
        scenario!(
            chainlink::activation_single_shot::ActivationSingleShot,
            exclusive(&CHAINLINK_FAULTS, &[Fixture::RedshiftProgram], ())
        )
        .ordered(1),
    ]
}

/// Initializes the base-wide rent PDA before any dependent scenario is scheduled.
static RENT: BasePreparation = BasePreparation {
    run: |base| {
        Box::pin(async move {
            let rent = sdk::spl::find_rent_pda().0;
            if base.account(&rent).await?.is_none() {
                let payer = base.funded_payer(2_000_000_000).await?;
                let ix = sdk::spl::builders::InitializeRentPdaBuilder { payer: payer.pubkey() }
                    .instruction();
                base.submit_and_confirm(&payer, &[ix]).await?;
            }
            Ok(())
        })
    },
};
