use std::{
    fs,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::ExitStatus,
    rc::Rc,
    time::Duration,
};

use anyhow::{ensure, Context};
use magicblock_config::LeaderParams;
use pubkey::Pubkey;
use signer::Signer;
use tokio::sync::Mutex;
use tracing::debug;

use super::{
    config,
    config::{BaseEndpoints, ErOptions, ErPlan, ErPorts, RestartConfig},
    identity, process,
    process::PortLease,
    replicated::follower_label,
    state::{self, Storage},
};
use crate::{
    api::Api,
    catalog::ErGroup,
    context::{BaseCtx, ChainCtx, ErCtx},
    netfault::Proxy,
    report,
    resources::LaunchRecord,
    Result,
};

#[derive(Debug, Clone)]
pub struct RestartOutcome<T = ()> {
    // a graceful SIGTERM stop had to escalate to SIGKILL (it hung)
    pub needed_sigkill: bool,
    // clean SIGTERM shutdown is Some(0)
    pub exit_code: Option<i32>,
    pub exit_signal: Option<i32>,
    pub slot_before: Option<u64>,
    pub slot_after: Option<u64>,
    /// Result of the callback run on the stopped validator.
    pub before_start: T,
}

pub struct PrivateEr {
    proc: process::Owned,
    plan: ErPlan,
    log: PathBuf,
    ctx: ErCtx,
    ports: PortLease,
}

/// Owns the local process for an ER group; attached groups only borrow endpoints.
pub struct GroupEr {
    owner: Option<Rc<Mutex<PrivateEr>>>,
    ctx: ErCtx,
}

impl GroupEr {
    pub async fn boot(group: &ErGroup, base: &BaseCtx, yellowstone: bool) -> Result<Self> {
        if let Some(endpoints) = base.config().environment.as_ref().and_then(|env| env.er.as_ref())
        {
            ensure!(
                !yellowstone,
                "scenario requires a managed ER with a Yellowstone listener"
            );
            return Ok(Self {
                owner: None,
                ctx: ErCtx::attach(endpoints).await?,
            });
        }

        let proxy = if group.proxy { Some(Rc::new(Proxy::spawn(base).await?)) } else { None };
        let mut options = group.options();
        options.proxy = proxy.as_deref();
        options.yellowstone = yellowstone;
        let er = private_er(base, options).await?;
        er.wait_ready(config::ER_READY_TIMEOUT).await?;
        let mut ctx = er.ctx().clone();
        let owner = Rc::new(Mutex::new(er));
        ctx.owner = Some(Rc::downgrade(&owner));
        ctx.proxy = proxy;
        Ok(Self { owner: Some(owner), ctx })
    }

    pub fn ctx(&self) -> &ErCtx {
        &self.ctx
    }

    pub async fn finish(self) -> Result<()> {
        if let Some(owner) = self.owner {
            Rc::into_inner(owner)
                .context("ER group still in use during teardown")?
                .into_inner()
                .finish()
                .await?;
        }
        Ok(())
    }
}

impl PrivateEr {
    pub fn ctx(&self) -> &ErCtx {
        &self.ctx
    }

    pub(super) fn label(&self) -> &str {
        self.proc.label()
    }

    pub fn pid(&self) -> u32 {
        self.proc.pid()
    }

    pub fn identity(&self) -> Pubkey {
        self.ctx.identity()
    }

    pub fn replication_port(&self) -> u16 {
        self.plan.replication_port()
    }

    pub(super) fn params(&self) -> &LeaderParams {
        &self.plan.params
    }

    pub fn storage_dir(&self) -> &Path {
        self.plan.storage_dir()
    }

    // Current boot's log. After a restart the prior boot's log (with the
    // shutdown timing lines) is at log().with_extension("log.prev").
    pub fn log(&self) -> &Path {
        &self.log
    }

    fn rpc_api(&self) -> Api {
        Api::new(self.ctx.api().url().clone(), self.ctx.ws_url().clone())
    }

    pub async fn wait_ready(&self, timeout: Duration) -> Result<()> {
        let api = self.rpc_api();
        process::wait_until(
            timeout,
            "private ER reaching /health/primary",
            &self.log,
            self.proc.pid(),
            || api.primary_ready(),
        )
        .await
        .map_err(|error| self.ports.failure(error))
    }

    /// Stops the ER without relaunching, checking for a snapshot gap before SIGTERM.
    /// `hard_kill` skips the check and sends SIGKILL without flushing.
    pub async fn stop(&mut self, hard_kill: bool) -> Result<()> {
        self.prepare_shutdown(hard_kill).await?;
        self.stop_process(hard_kill).await?;
        Ok(())
    }

    async fn stop_process(&mut self, hard_kill: bool) -> Result<(ExitStatus, bool)> {
        let (status, needed_sigkill) = self
            .proc
            .terminate(hard_kill)
            .await?
            .context("private ER has no running process to stop")?;
        ensure!(
            hard_kill || (status.success() && !needed_sigkill),
            "private ER `{}` shutdown failed: {status}, needed_sigkill={needed_sigkill}; \
             log: {}; ledger: {}; AccountsDB: {}",
            self.proc.label(),
            self.log.display(),
            self.storage_dir().display(),
            self.plan.params.engine.accountsdb.directory.display(),
        );
        Ok((status, needed_sigkill))
    }

    /// Stops the ER and removes its storage once the child is reaped.
    /// Storage cleanup also runs after a failed snapshot wait; the wait error is retained.
    pub async fn finish(mut self) -> Result<()> {
        let stopped = if self.proc.has_child() { self.stop(false).await } else { Ok(()) };
        let removed = if self.proc.has_child() { Ok(()) } else { self.proc.discard_storage() };
        stopped.and(removed)
    }

    pub(super) fn adopt_storage(&mut self, donor: &mut process::Owned) -> Result<()> {
        self.proc.adopt_storage(donor)?.configure(&mut self.plan.params.engine);
        Ok(())
    }

    /// Stops and relaunches the ER on the same storage, identity and ports.
    /// A failed snapshot wait or unclean graceful stop aborts the restart.
    pub async fn restart<T>(&mut self, config: RestartConfig<T>) -> Result<RestartOutcome<T>> {
        let api = self.rpc_api();
        let hard_kill = config.hard_kill;
        let slot_before = match self.prepare_shutdown(hard_kill).await? {
            Some(slot) => Some(slot),
            None => api.get_slot().await.ok(),
        };
        let (exit_status, needed_sigkill) = self.stop_process(hard_kill).await?;
        let before_start = self.start(config).await?;
        let slot_after = api.get_slot().await.ok();

        Ok(RestartOutcome {
            needed_sigkill,
            exit_code: exit_status.code(),
            exit_signal: exit_status.signal(),
            slot_before,
            slot_after,
            before_start,
        })
    }

    pub(super) async fn start<T>(&mut self, config: RestartConfig<T>) -> Result<T> {
        ensure!(
            !self.proc.has_child(),
            "private ER must be stopped before starting"
        );
        let before_start = (config.before_start)(&mut self.plan.params)?;
        ensure!(
            self.proc.storage()?.matches(&self.plan.params.engine),
            "restart settings cannot change managed storage paths"
        );
        self.proc.relaunch(&self.plan, &self.log)?;
        let api = self.rpc_api();
        process::wait_until_every(
            process::RESTART_POLL,
            config.ready_timeout,
            "started ER reaching /health/primary",
            &self.log,
            self.proc.pid(),
            || api.primary_ready(),
        )
        .await
        .map_err(|error| self.ports.failure(error))?;
        self.ctx.pid = self.proc.pid();
        self.ctx.reset_blockhash();
        Ok(before_start)
    }

    /// Checks for a slot away from snapshot boundaries, terminating on failure.
    /// Superblock intervals of 1 or 2 have no eligible gap and use normal termination.
    /// This RPC check cannot synchronize with Engine's process-local snapshot barrier.
    async fn prepare_shutdown(&mut self, hard_kill: bool) -> Result<Option<u64>> {
        let superblock = self.plan.params.engine.blockstore.superblock;
        if hard_kill || superblock <= 2 || !self.proc.is_running() {
            return Ok(None);
        }
        let api = self.rpc_api();
        let result = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                ensure!(
                    self.proc.is_running(),
                    "private ER exited while waiting to shut down"
                );
                if let Ok(slot) = api.get_slot().await {
                    let offset = slot % superblock;
                    if offset != 0 && offset != superblock - 1 {
                        return Ok(Some(slot));
                    }
                }
                tokio::time::sleep(process::RESTART_POLL).await;
            }
        })
        .await
        .context("timed out waiting for private ER to finish its superblock snapshot")
        .and_then(|result| result);
        match result {
            Ok(slot) => Ok(slot),
            Err(error) => {
                if let Err(termination) = self.proc.terminate(false).await {
                    return Err(error.context(format!(
                        "terminating private ER after snapshot wait failed: {termination:#}"
                    )));
                }
                Err(error)
            }
        }
    }
}

pub async fn private_er(base: &BaseCtx, options: ErOptions<'_>) -> Result<PrivateEr> {
    let direct;
    let endpoints = match options.proxy {
        Some(proxy) => proxy.endpoints_for(base)?,
        None => {
            direct = BaseEndpoints::from_base(base)?;
            &direct
        }
    };
    let allowed_followers = (0..options.followers)
        .map(|index| {
            identity::identity_for_label(&follower_label(&options.label, index))
                .map(|identity| identity.pubkey())
        })
        .collect::<Result<Vec<_>>>()?;
    let dir = state::stack_dir();
    fs::create_dir_all(&dir)?;
    let er_bin = config::er_bin_path()?;
    let er_identity = identity::identity_for_label(&options.label)?;

    let mut ports = PortLease::default();
    let (rpc_port, ws_port) = ports.pair()?;
    let metrics_port = ports.single()?;
    let replication_port = ports.single()?;
    let yellowstone = options.yellowstone.then(|| ports.single()).transpose()?;
    let storage = Storage::new(dir.join(format!("er-{}", options.label)));
    storage.clear()?;
    let log = dir.join(format!("er-{}.log", options.label));
    let role = if allowed_followers.is_empty() { "private-er" } else { "leader" };
    let plan = ErPlan {
        bin: er_bin,
        config_path: config::config_path(&dir, &options.label),
        params: config::leader_params(
            er_identity,
            endpoints,
            ErPorts {
                rpc: rpc_port,
                metrics: metrics_port,
                replication: replication_port,
                yellowstone,
            },
            &storage,
            allowed_followers,
            options.settings,
        )?,
    };
    let identity_pubkey = plan.identity();
    debug!(%options.label, log = %log.display(), "starting rollup");
    let child = plan
        .spawn_initial(base, endpoints, &mut ports, &log)
        .await
        .with_context(|| format!("starting rollup `{}`", options.label))?;
    let (bin_version, bin_fingerprint) = report::binary_provenance(&plan.bin);
    let launch = LaunchRecord {
        label: options.label,
        role: role.to_owned(),
        bin: plan.bin.display().to_string(),
        bin_version,
        bin_fingerprint,
        identity: identity_pubkey.to_string(),
        rpc_port: Some(rpc_port),
        ws_port: Some(ws_port),
        metrics_port,
        replication_port: Some(replication_port),
        log: log.display().to_string(),
        ..LaunchRecord::default()
    };

    let proc = process::Owned::new("private ER", child, storage, base.launches(), launch);
    let pid = proc.pid();
    let er_api = Api::new(
        format!("http://127.0.0.1:{rpc_port}").parse()?,
        format!("ws://127.0.0.1:{ws_port}").parse()?,
    );
    let ready = process::wait_until(
        config::ER_READY_TIMEOUT,
        "private ER RPC answering",
        &log,
        pid,
        || async { er_api.server_alive().await },
    )
    .await
    .map_err(|error| ports.failure(error.context(format!("private ER `{}`", proc.label()))));
    ready?;
    let ctx = ErCtx::new(
        er_api.url().clone(),
        format!("ws://127.0.0.1:{ws_port}").parse()?,
        format!("http://127.0.0.1:{metrics_port}").parse()?,
        plan.params.aperture.yellowstone_listen.map(|addr| addr.0),
        identity_pubkey,
        pid,
    );
    Ok(PrivateEr { proc, plan, log, ctx, ports })
}
