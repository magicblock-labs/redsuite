mod http;
mod rpc;
mod ws;

use crate::{
    topology::BaseEndpoints,
    transport::{http as rpc_http, NETWORK_TIMEOUT},
    wait, BaseCtx, ChainCtx, Result,
};
use anyhow::{ensure, Context};
use pubkey::Pubkey;
use signature::Signature;
use std::{
    cell::{Cell, Ref, RefCell},
    collections::VecDeque,
    fmt, mem,
    rc::{Rc, Weak},
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::{oneshot, watch, Notify},
    task::{self, JoinHandle},
    time,
};
use url::Url;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transport {
    Http,
    Ws,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    Request,
    Response,
    Notification,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Operation {
    pub transport: Transport,
    pub stage: Stage,
    pub method: String,
    pub signatures: Vec<String>,
    pub accounts: Vec<String>,
}

impl Operation {
    pub fn signature(&self) -> Result<Signature> {
        let first = self
            .signatures
            .first()
            .context("the intercepted operation carries no signature")?;
        Ok(first.parse()?)
    }
}

#[derive(Clone, Debug, Default)]
pub struct Selector {
    transport: Option<Transport>,
    stages: Vec<Stage>,
    methods: Vec<String>,
    signature: Option<String>,
    account: Option<String>,
}

impl Selector {
    pub fn method(name: &str) -> Self {
        Self::methods(&[name])
    }

    pub fn methods(names: &[&str]) -> Self {
        Self {
            methods: names.iter().map(|name| (*name).to_owned()).collect(),
            ..Self::default()
        }
    }

    pub fn http(mut self) -> Self {
        self.transport = Some(Transport::Http);
        self
    }

    pub fn ws(mut self) -> Self {
        self.transport = Some(Transport::Ws);
        self
    }

    pub fn request(mut self) -> Self {
        self.stages.push(Stage::Request);
        self
    }

    pub fn response(mut self) -> Self {
        self.stages.push(Stage::Response);
        self
    }

    pub fn notification(mut self) -> Self {
        self.stages.push(Stage::Notification);
        self
    }

    pub fn signature(mut self, signature: &Signature) -> Self {
        self.signature = Some(signature.to_string());
        self
    }

    pub fn account(mut self, account: &Pubkey) -> Self {
        self.account = Some(account.to_string());
        self
    }

    fn matches(&self, operation: &Operation) -> bool {
        self.transport.is_none_or(|transport| transport == operation.transport)
            && (self.stages.is_empty() || self.stages.contains(&operation.stage))
            && (self.methods.is_empty() || self.methods.contains(&operation.method))
            && self
                .signature
                .as_ref()
                .is_none_or(|signature| operation.signatures.contains(signature))
            && self.account.as_ref().is_none_or(|account| operation.accounts.contains(account))
    }
}

enum Decision {
    Release,
    Discard,
    Reject(String),
    Rewrite(Operation, Rewrite),
}

type Rewrite = Rc<dyn Fn(&Operation, &mut json::Value)>;

struct Interception {
    selector: Selector,
    deliver: Option<oneshot::Sender<Held>>,
}

#[derive(Default)]
struct Hits {
    count: Cell<usize>,
    changed: Notify,
}

impl Hits {
    fn record(&self) -> bool {
        let count = self.count.get() + 1;
        self.count.set(count);
        self.changed.notify_waiters();
        count == 1
    }
}

enum Effect {
    Observe,
    Discard,
    Reject(String),
    Rewrite(Rewrite),
    Stall(watch::Sender<()>),
}

impl Effect {
    fn name(&self) -> &'static str {
        match self {
            Self::Observe => "observe",
            Self::Discard => "discard",
            Self::Reject(_) => "reject",
            Self::Rewrite(_) => "rewrite",
            Self::Stall(_) => "stall",
        }
    }
}

struct Rule {
    selector: Selector,
    effect: Effect,
    hits: Rc<Hits>,
}

#[derive(Default)]
struct Runtime {
    active: Weak<RefCell<State>>,
    http: Vec<JoinHandle<()>>,
    ws: ws::Sessions,
}

impl Runtime {
    fn disconnect(&mut self, transport: Transport, reason: &str) {
        let scope = self.active.upgrade();
        let mut state = scope.as_ref().map(|scope| scope.borrow_mut());
        let timeline = state.as_deref_mut().map(|state| &mut state.timeline);
        match transport {
            Transport::Http => {
                if let Some(timeline) = timeline {
                    timeline.record(format_args!("{reason}: HTTP"));
                }
                for handle in self.http.drain(..) {
                    handle.abort();
                }
            }
            Transport::Ws => self.ws.disconnect(timeline, reason),
        }
    }
}

type Shared = Rc<RefCell<Runtime>>;

pub(crate) struct Timeline {
    started: Instant,
    pub(crate) account: Option<String>,
    pub(crate) entries: VecDeque<String>,
}

impl Timeline {
    fn record(&mut self, event: fmt::Arguments<'_>) {
        const MAX_EVENTS: usize = 32;
        const MAX_BYTES: usize = 512;
        if self.entries.len() == MAX_EVENTS {
            self.entries.pop_front();
        }
        let mut entry = format!("+{:.3}s {event}", self.started.elapsed().as_secs_f64());
        entry.truncate(entry.floor_char_boundary(MAX_BYTES));
        self.entries.push_back(entry);
    }
}

struct State {
    traps: Vec<Interception>,
    rules: Vec<Rule>,
    unfired: Vec<String>,
    observed: [usize; 3],
    holding: usize,
    sequence: u64,
    reset: watch::Sender<()>,
    drained: Rc<Notify>,
    timeline: Timeline,
}

impl State {
    fn restore(&mut self) {
        self.rules.clear();
        self.reset.send_replace(());
        for trap in self.traps.drain(..) {
            if trap.deliver.is_some() {
                self.unfired.push(format!("{:?}", trap.selector));
            }
        }
    }
}

enum Gate {
    Decided(Decision),
    Held(oneshot::Receiver<Decision>, watch::Receiver<()>, Holding),
    Stalled(watch::Receiver<()>, Holding),
}

impl Gate {
    async fn resolve(self) -> (Decision, Option<Holding>) {
        match self {
            Self::Decided(decision) => (decision, None),
            Self::Held(decision, mut reset, holding) => {
                let decision = tokio::select! {
                    biased;
                    decision = decision => decision.unwrap_or(Decision::Release),
                    _ = reset.changed() => Decision::Release,
                };
                (decision, Some(holding))
            }
            Self::Stalled(mut resume, holding) => {
                let _ = resume.changed().await;
                (Decision::Release, Some(holding))
            }
        }
    }
}

fn gate(shared: &Shared, operation: Operation) -> Gate {
    let Some(scope) = shared.borrow().active.upgrade() else {
        return Gate::Decided(Decision::Release);
    };
    let state = &mut *scope.borrow_mut();
    state.observed[operation.stage as usize] += 1;
    for rule in &state.rules {
        if matches!(rule.effect, Effect::Observe) && rule.selector.matches(&operation) {
            rule.hits.record();
        }
    }
    // Persistent faults take precedence over one-shot interceptions.
    if let Some(rule) = state
        .rules
        .iter()
        .find(|rule| !matches!(rule.effect, Effect::Observe) && rule.selector.matches(&operation))
    {
        if rule.hits.record() {
            state.timeline.record(format_args!(
                "fault {} matched {:?} {:?} {}",
                rule.effect.name(),
                operation.transport,
                operation.stage,
                operation.method
            ));
        }
        return match &rule.effect {
            Effect::Observe => unreachable!("observers never decide"),
            Effect::Discard => Gate::Decided(Decision::Discard),
            Effect::Reject(message) => Gate::Decided(Decision::Reject(message.clone())),
            Effect::Rewrite(rewrite) => {
                Gate::Decided(Decision::Rewrite(operation, rewrite.clone()))
            }
            Effect::Stall(resume) => Gate::Stalled(
                resume.subscribe(),
                Holding::start(&scope, &mut state.holding),
            ),
        };
    }
    let Some(deliver) = state.traps.iter_mut().find_map(|trap| {
        if trap.deliver.is_some() && trap.selector.matches(&operation) {
            trap.deliver.take()
        } else {
            None
        }
    }) else {
        return Gate::Decided(Decision::Release);
    };
    let (decide, decision) = oneshot::channel();
    state.sequence += 1;
    state.timeline.record(format_args!(
        "interception #{} matched {:?} {:?} {}",
        state.sequence, operation.transport, operation.stage, operation.method
    ));
    let _ = deliver.send(Held {
        operation,
        sequence: state.sequence,
        decide,
    });
    Gate::Held(
        decision,
        state.reset.subscribe(),
        Holding::start(&scope, &mut state.holding),
    )
}

// Kept until the released operation has been forwarded, not merely unblocked.
struct Holding(Rc<RefCell<State>>);

impl Holding {
    fn start(scope: &Rc<RefCell<State>>, count: &mut usize) -> Self {
        *count += 1;
        Self(scope.clone())
    }
}

impl Drop for Holding {
    fn drop(&mut self) {
        let mut state = self.0.borrow_mut();
        state.holding -= 1;
        state.drained.notify_waiters();
    }
}

pub struct Held {
    pub operation: Operation,
    pub sequence: u64,
    decide: oneshot::Sender<Decision>,
}

impl Held {
    pub fn release(self) {
        let _ = self.decide.send(Decision::Release);
    }

    pub fn discard(self) {
        let _ = self.decide.send(Decision::Discard);
    }

    pub fn reject(self, message: &str) {
        let _ = self.decide.send(Decision::Reject(message.to_owned()));
    }
}

pub struct Trap {
    receive: oneshot::Receiver<Held>,
    selector: Selector,
    state: Rc<RefCell<State>>,
}

impl Trap {
    pub async fn wait(self, timeout: Duration) -> Result<Held> {
        time::timeout(timeout, self.receive)
            .await
            .context("interception timed out")
            .and_then(|held| held.context("interception restored before it arrived"))
            .with_context(|| {
                let state = self.state.borrow();
                format!(
                    "interception {:?}: held={}, observed [request, response, notification]={:?}",
                    self.selector, state.holding, state.observed
                )
            })
    }
}

pub struct RuleHandle {
    state: Weak<RefCell<State>>,
    hits: Rc<Hits>,
}

impl RuleHandle {
    pub fn hits(&self) -> usize {
        self.hits.count.get()
    }

    pub async fn wait_hit(&self, timeout: Duration) -> Result<()> {
        wait::on_change(&self.hits.changed, timeout, "fault hit", || {
            Ok((self.hits() > 0).then_some(()))
        })
        .await
    }

    pub fn remove(self) {
        if let Some(state) = self.state.upgrade() {
            state.borrow_mut().rules.retain(|rule| !Rc::ptr_eq(&rule.hits, &self.hits));
        }
    }
}

/// Scenario-owned faults; dropping the scope restores traffic.
pub struct Faults {
    state: Rc<RefCell<State>>,
    runtime: Shared,
}

impl Faults {
    pub fn intercept(&self, selector: Selector) -> Trap {
        let (deliver, receive) = oneshot::channel();
        self.state.borrow_mut().traps.push(Interception {
            selector: selector.clone(),
            deliver: Some(deliver),
        });
        Trap {
            receive,
            selector,
            state: self.state.clone(),
        }
    }

    pub fn observe(&self, selector: Selector) -> RuleHandle {
        self.rule(selector, Effect::Observe)
    }

    /// Drops matching WebSocket notifications without affecting requests or replies.
    pub fn discard_notifications(&self, mut selector: Selector) -> RuleHandle {
        selector.transport = Some(Transport::Ws);
        selector.stages = vec![Stage::Notification];
        self.rule(selector, Effect::Discard)
    }

    pub fn reject(&self, selector: Selector, message: &str) -> RuleHandle {
        self.rule(selector, Effect::Reject(message.to_owned()))
    }

    /// Edits matched JSON replies. The editor must preserve request ids and response slots.
    pub fn rewrite(
        &self,
        mut selector: Selector,
        edit: impl Fn(&Operation, &mut json::Value) + 'static,
    ) -> RuleHandle {
        selector.stages = vec![Stage::Response];
        self.rule(selector, Effect::Rewrite(Rc::new(edit)))
    }

    pub fn stall(&self, selector: Selector) -> RuleHandle {
        self.rule(selector, Effect::Stall(watch::channel(()).0))
    }

    fn rule(&self, selector: Selector, effect: Effect) -> RuleHandle {
        let mut state = self.state.borrow_mut();
        let hits = Rc::new(Hits::default());
        state.rules.push(Rule {
            selector,
            effect,
            hits: hits.clone(),
        });
        RuleHandle {
            state: Rc::downgrade(&self.state),
            hits,
        }
    }

    pub fn disconnect(&self, transport: Transport) {
        self.runtime.borrow_mut().disconnect(transport, "test cut");
    }

    pub(crate) fn timeline(&self) -> Ref<'_, Timeline> {
        Ref::map(self.state.borrow(), |state| &state.timeline)
    }

    pub fn restore(&self) {
        self.state.borrow_mut().restore();
    }

    pub async fn reset(&self) -> Result<()> {
        self.restore();
        let drained = self.state.borrow().drained.clone();
        wait::on_change(
            &drained,
            NETWORK_TIMEOUT,
            "released interceptions resuming",
            || Ok((self.state.borrow().holding == 0).then_some(())),
        )
        .await?;
        let unfired = mem::take(&mut self.state.borrow_mut().unfired);
        ensure!(
            unfired.is_empty(),
            "requested interceptions never occurred: {}",
            unfired.join("; ")
        );
        Ok(())
    }
}

impl Drop for Faults {
    fn drop(&mut self) {
        self.restore();
        self.runtime.borrow_mut().active = Weak::new();
    }
}

/// Owns the base-chain HTTP/WS listeners and their connection tasks.
pub struct Proxy {
    runtime: Shared,
    upstream_rpc: Url,
    endpoints: BaseEndpoints,
    listeners: [JoinHandle<()>; 2],
}

impl Proxy {
    pub async fn spawn(base: &BaseCtx) -> Result<Self> {
        let upstream = BaseEndpoints::from_base(base)?;
        let upstream_rpc = upstream.rpc_url.clone();
        let runtime = Rc::new(RefCell::new(Runtime::default()));
        let http_listener = TcpListener::bind("127.0.0.1:0").await?;
        let ws_listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoints = BaseEndpoints {
            rpc_url: format!("http://{}", http_listener.local_addr()?).parse()?,
            ws_url: format!("ws://{}", ws_listener.local_addr()?).parse()?,
            grpc_url: upstream.grpc_url,
        };
        let listeners = [
            task::spawn_local(http::accept(
                http_listener,
                upstream.rpc_url,
                rpc_http::client(),
                runtime.clone(),
            )),
            task::spawn_local(ws::accept(ws_listener, upstream.ws_url, runtime.clone())),
        ];
        Ok(Self {
            runtime,
            upstream_rpc,
            endpoints,
            listeners,
        })
    }

    pub(crate) fn endpoints_for(&self, base: &BaseCtx) -> Result<&BaseEndpoints> {
        ensure!(
            &self.upstream_rpc == base.api().url(),
            "fault proxy belongs to a different base chain"
        );
        Ok(&self.endpoints)
    }

    pub fn scope(&self) -> Result<Faults> {
        let mut runtime = self.runtime.borrow_mut();
        ensure!(
            runtime.active.upgrade().is_none(),
            "proxy already has an active fault scope"
        );
        let state = Rc::new(RefCell::new(State {
            traps: Vec::new(),
            rules: Vec::new(),
            unfired: Vec::new(),
            observed: [0; 3],
            holding: 0,
            sequence: 0,
            reset: watch::channel(()).0,
            drained: Rc::default(),
            timeline: Timeline {
                started: Instant::now(),
                account: None,
                entries: VecDeque::new(),
            },
        }));
        runtime.active = Rc::downgrade(&state);
        Ok(Faults {
            state,
            runtime: self.runtime.clone(),
        })
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        for listener in &self.listeners {
            listener.abort();
        }
        let mut runtime = self.runtime.borrow_mut();
        runtime.disconnect(Transport::Http, "teardown");
        runtime.disconnect(Transport::Ws, "teardown");
    }
}
