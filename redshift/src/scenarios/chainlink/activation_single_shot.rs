use std::{rc::Rc, time::Duration};

use anyhow::{ensure, Context};
use instruction::AccountMeta;
use keypair::Keypair;
use pubkey::Pubkey;

use redsuite_core::{
    dlp::{self, delegate_with_actions, DelegateArgs},
    netfault::{Faults, Selector, Transport},
    prep,
    programs::{CellHeader, REDSHIFT},
    system,
    topology::RestartConfig,
    BaseCtx, ChainCtx, ErCtx, Result, Scenario,
};
use signer::Signer;
use tokio::{task::JoinSet, time};

use crate::PAYER_LAMPORTS;

const AIRDROP: u64 = 2_000_000_000;
const DEPENDENCY_LAMPORTS: u64 = 1_000_000;
const ACTION_COUNT: u8 = 7;
const CONCURRENT_READS: usize = 16;
const CONCURRENT_SUBMISSIONS: usize = 8;
const INTERCEPT_TIMEOUT: Duration = Duration::from_secs(30);
const HELD_SLOTS: u64 = 6;
const STEADY_SLOTS: u64 = 10;
const RECOVERY_SLOTS: u64 = 15;
const DRAIN_TIMEOUT: Duration = Duration::from_secs(20);

/// Value and revision together distinguish a single action from repeated identical writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CellState {
    value: u64,
    revision: u64,
}

impl CellState {
    fn decode(data: &[u8]) -> Result<Self> {
        let cell = CellHeader::try_decode(data)?;
        Ok(Self {
            value: cell.value,
            revision: cell.revision,
        })
    }

    fn check(self, expected: Self) -> Result<()> {
        ensure!(self == expected, "expected {expected:?}, got {self:?}");
        Ok(())
    }
}

/// One activation target and the actors needed to race its discovery and observe its effects.
struct Activation<'a> {
    base: &'a BaseCtx,
    faults: &'a Faults,
    er: &'a ErCtx,
    funder: &'a Keypair,
    er_payer: &'a Rc<Keypair>,
    cell: Pubkey,
}

impl Activation<'_> {
    async fn state(&self) -> Result<CellState> {
        let account = self.er.account(&self.cell).await?.context("activation cell missing")?;
        CellState::decode(&account.data)
    }

    async fn await_cell(&self, expected: CellState, what: &str) -> Result<()> {
        self.er
            .api()
            .await_accounts(&[self.cell], what, |accounts| {
                let account = accounts[0].as_ref().context("activation cell missing")?;
                CellState::decode(&account.data)?.check(expected)
            })
            .await
    }

    /// Watches for delayed duplicate activation, not just the first correct value.
    async fn hold_steady(&self, expected: CellState, slots: u64) -> Result<()> {
        self.base
            .api()
            .check_for_slots(slots, "activation cell stays unchanged", async || {
                self.state().await?.check(expected)
            })
            .await
    }

    /// Delegates a trigger whose activation body either updates the cell or deliberately fails.
    async fn delegate_trigger(&self, dependency: &Pubkey, fail: bool) -> Result<Pubkey> {
        let mut action = if fail {
            REDSHIFT.batch().writable(&[self.cell]).fail(0).build()
        } else {
            REDSHIFT.batch().add(&[self.cell], i64::from(ACTION_COUNT)).build()
        };
        action.accounts.push(AccountMeta::new_readonly(*dependency, false));
        let trigger = self.base.funded_payer(AIRDROP).await?;
        let delegate = delegate_with_actions(
            &self.funder.pubkey(),
            &trigger.pubkey(),
            None,
            DelegateArgs {
                commit_frequency_ms: u32::MAX,
                seeds: vec![],
                validator: Some(self.er.identity()),
            },
            &[action],
        );
        // Publish the owner change with its record so discovery sees both.
        self.base
            .submit_and_confirm_with(
                self.funder,
                &[&trigger],
                &[system::assign(&trigger.pubkey(), &dlp::dlp_id()), delegate],
            )
            .await?;
        Ok(trigger.pubkey())
    }

    /// Competing requests that can independently discover the activation target.
    fn spawn_discovery_probes(&self, trigger: Pubkey) -> JoinSet<()> {
        let sender = self.er.sender(self.er_payer.clone());
        let mut probes = JoinSet::new();
        for _ in 0..CONCURRENT_READS {
            let api = self.er.api().clone();
            probes.spawn_local(async move {
                let _ = api.get_account(&trigger).await;
            });
        }
        for _ in 0..CONCURRENT_SUBMISSIONS {
            let sender = sender.clone();
            probes.spawn_local(async move {
                let _ = sender
                    .submit_fresh(&[system::transfer(&sender.payer().pubkey(), &trigger, 1)])
                    .await;
            });
        }
        probes
    }

    async fn notify_trigger(&self, trigger: &Pubkey) -> Result<()> {
        self.base
            .submit_and_confirm(
                self.funder,
                &[system::transfer(&self.funder.pubkey(), trigger, 1)],
            )
            .await?;
        Ok(())
    }

    /// Releases the blocked dependency, requiring one action effect or failed-activation rescue.
    async fn run(&self, fail: bool) -> Result<Pubkey> {
        let before = self.state().await?;
        let dependency = self.base.funded_payer(DEPENDENCY_LAMPORTS).await?.pubkey();
        let selector = Selector::methods(&["getMultipleAccounts", "getAccountInfo"])
            .http()
            .response()
            .account(&dependency);
        let stall = self.faults.stall(selector);
        let trigger = self.delegate_trigger(&dependency, fail).await?;
        stall.wait_hit(INTERCEPT_TIMEOUT).await?;
        let mut probes = self.spawn_discovery_probes(trigger);
        self.notify_trigger(&trigger).await?;
        self.hold_steady(before, HELD_SLOTS).await?;
        stall.remove();
        // Probe RPC outcomes aren't the oracle, but they must not outlive this activation.
        time::timeout(DRAIN_TIMEOUT, async {
            while let Some(probe) = probes.join_next().await {
                probe?;
            }
            Ok::<_, tokio::task::JoinError>(())
        })
        .await
        .context("activation discovery probes did not drain")??;
        if fail {
            self.base
                .api()
                .await_accounts(
                    &[trigger],
                    "the failed activation completes the rescue undelegation on base",
                    |accounts| {
                        let owner = accounts[0].as_ref().map(|account| account.owner);
                        ensure!(owner == Some(system::system_id()));
                        Ok(())
                    },
                )
                .await?;
            self.state().await?.check(before)?;
        } else {
            let expected = CellState {
                value: before.value + u64::from(ACTION_COUNT),
                revision: before.revision + 1,
            };
            self.await_cell(
                expected,
                "the released activation applies the cell action exactly once",
            )
            .await?;
            ensure!(self.er.account(&trigger).await?.is_some());
        }
        Ok(trigger)
    }
}

/// Checks single activation effects through notifications, reconnect, restart, and rescue.
/// Repeated discovery of a successful trigger must not replay its post-delegation action.
pub struct ActivationSingleShot {
    base: Rc<BaseCtx>,
    faults: Rc<Faults>,
    er: ErCtx,
}

impl Scenario for ActivationSingleShot {
    async fn setup(base: Rc<BaseCtx>, er: ErCtx, _: ()) -> Result<Self> {
        let faults = er.faults()?;
        Ok(Self { base, faults, er })
    }

    /// Reobserves a completed trigger across reconnect/restart before probing failed-action rescue.
    async fn run(self) -> Result<()> {
        let er = &self.er;
        let funder = self.base.funded_payer(PAYER_LAMPORTS).await?;
        let actor = self.base.funded_payer(PAYER_LAMPORTS).await?;
        let er_payer =
            Rc::new(self.base.delegated_payer(&funder, er.identity(), PAYER_LAMPORTS).await?);

        let cell = self
            .base
            .cells(REDSHIFT, &actor)
            .create_primary(er.identity(), prep::COMMIT_FREQUENCY_MS)
            .await?;
        let activation = Activation {
            base: &self.base,
            faults: &self.faults,
            er,
            funder: &funder,
            er_payer: &er_payer,
            cell,
        };
        let zero = CellState { value: 0, revision: 0 };
        activation.await_cell(zero, "the er clones the delegated cell").await?;

        let trigger = activation.run(false).await?;
        let applied = CellState {
            value: u64::from(ACTION_COUNT),
            revision: 1,
        };
        activation.hold_steady(applied, STEADY_SLOTS).await?;

        activation.notify_trigger(&trigger).await?;
        self.faults.disconnect(Transport::Http);
        self.faults.disconnect(Transport::Ws);
        activation.notify_trigger(&trigger).await?;
        activation.hold_steady(applied, STEADY_SLOTS).await?;

        let restart = self.er.restart(RestartConfig::default()).await?;
        ensure!(restart.exit_code == Some(0));
        activation
            .await_cell(
                applied,
                "the restarted er serves the cell with the action applied",
            )
            .await?;
        activation.notify_trigger(&trigger).await?;
        activation.hold_steady(applied, RECOVERY_SLOTS).await?;

        activation.run(true).await?;
        activation.hold_steady(applied, STEADY_SLOTS).await?;

        self.faults.reset().await?;
        Ok(())
    }
}
