use super::{
    gate, rpc, Decision, Faults, Gate, Holding, Operation, Shared, Stage, Timeline, Transport,
};
use crate::{wait, Result};
use anyhow::{anyhow, bail, Context, Error};
use futures_util::{
    stream::{SplitSink, SplitStream},
    SinkExt, StreamExt,
};
use json::{JsonContainerTrait, JsonValueTrait, Value};
use pubkey::Pubkey;
use std::{
    cell::{Cell, RefCell},
    collections::{hash_map::Entry, HashMap},
    fmt,
    rc::Rc,
    slice,
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, Notify},
    task::{self, JoinHandle, JoinSet},
};
use tokio_tungstenite::{
    tungstenite::{Message, Result as WsResult, Utf8Bytes},
    MaybeTlsStream, WebSocketStream,
};
use url::Url;

#[derive(Default)]
pub(super) struct Sessions {
    last_id: u64,
    links: Vec<Connection>,
    changed: Rc<Notify>,
}

struct Connection {
    session: Rc<Session>,
    task: JoinHandle<()>,
}

impl Connection {
    fn is_open(&self) -> bool {
        !self.session.closed.get() && !self.task.is_finished()
    }
}

impl Sessions {
    pub(super) fn disconnect(&mut self, mut timeline: Option<&mut Timeline>, reason: &str) {
        for connection in self.links.drain(..) {
            if let Some(trace) = timeline.as_deref_mut().filter(|_| connection.is_open()) {
                trace.record(format_args!("ws#{}: {reason}", connection.session.id));
            }
            connection.task.abort();
        }
    }

    fn watching(&self, account: &str, after: u64) -> bool {
        self.links.iter().any(|connection| {
            connection.session.id > after
                && connection.is_open()
                && connection.session.watching(account)
        })
    }
}

impl Faults {
    /// Retain wire evidence for this account, including traffic before the fault.
    pub fn trace_ws_account(&self, account: &Pubkey) {
        self.state.borrow_mut().timeline.account = Some(account.to_string());
    }

    /// Cut the current WS connections only with an active account watch, returning the cut generation.
    pub async fn cut_ws_account(&self, account: &Pubkey, timeout: Duration) -> Result<u64> {
        let account = account.to_string();
        let changed = self.runtime.borrow().ws.changed.clone();
        wait::on_change(&changed, timeout, "live WS account watch", || {
            let mut runtime = self.runtime.borrow_mut();
            if !runtime.ws.watching(&account, 0) {
                return Ok(None);
            }
            // No yield between proving the precondition and retiring the old cohort.
            let cut = runtime.ws.last_id;
            runtime.disconnect(Transport::Ws, "test cut");
            Ok(Some(cut))
        })
        .await
        .with_context(|| format!("no live WS account watch for {account}; fault not injected"))
    }

    /// Require an account watch on a connection opened after the cut.
    pub async fn await_ws_account(
        &self,
        account: &Pubkey,
        cut: u64,
        timeout: Duration,
    ) -> Result<()> {
        let account = account.to_string();
        let changed = self.runtime.borrow().ws.changed.clone();
        wait::on_change(
            &changed,
            timeout,
            "WS account watch on a replacement connection",
            || Ok(self.runtime.borrow().ws.watching(&account, cut).then_some(())),
        )
        .await
        .with_context(|| {
            format!("WS cut applied through ws#{cut}; watch for {account} not restored")
        })
    }
}

struct Session {
    id: u64,
    closed: Cell<bool>,
    // Notification routing outlives the validator's watch until the base chain
    // acknowledges an unsubscribe. A subscribe ACK must be forwarded to count.
    subscriptions: RefCell<HashMap<u64, Rc<Subscription>>>,
}

impl Session {
    fn watching(&self, account: &str) -> bool {
        self.subscriptions.borrow().values().any(|sub| {
            sub.watch.get() == Watch::Live && account_watch(&sub.request) == Some(account)
        })
    }

    fn subscribe(&self, id: u64, request: &Operation) -> Rc<Subscription> {
        let mut subscriptions = self.subscriptions.borrow_mut();
        if let Some(sub) = subscriptions
            .get(&id)
            .filter(|sub| sub.watch.get() != Watch::Retired && sub.request == *request)
        {
            return sub.clone();
        }
        // A deferred ACK keeps its entry, so it cannot activate a reused ID.
        let sub = Rc::new(Subscription {
            id,
            request: request.clone(),
            watch: Cell::new(Watch::AwaitingAck),
        });
        subscriptions.insert(id, sub.clone());
        sub
    }

    fn unsubscribe(&self, shared: &Shared, id: u64) -> Option<Rc<Subscription>> {
        let sub = self.subscriptions.borrow().get(&id)?.clone();
        // The validator drops its local listener before sending the request.
        if sub.watch.replace(Watch::Retired) != Watch::Retired {
            self.trace(
                shared,
                Some(&sub.request),
                format_args!("unsubscribe requested for sub#{id}"),
            );
        }
        Some(sub)
    }

    fn confirm_unsubscribe(&self, sub: &Rc<Subscription>) {
        let mut subscriptions = self.subscriptions.borrow_mut();
        let Entry::Occupied(entry) = subscriptions.entry(sub.id) else { return };
        // The base chain may have reused the ID before replying to the old request.
        if Rc::ptr_eq(entry.get(), sub) {
            entry.remove();
        }
    }

    fn end(&self, shared: &Shared, error: &Error) {
        if !self.closed.replace(true) {
            self.trace(shared, None, format_args!("ended: {error:#}"));
        }
    }

    fn trace(&self, shared: &Shared, request: Option<&Operation>, event: fmt::Arguments<'_>) {
        let target = match request {
            Some(request) => {
                let Some(account) = account_watch(request) else { return };
                Some(account)
            }
            None => None,
        };
        let Some(scope) = shared.borrow().active.upgrade() else { return };
        let timeline = &mut scope.borrow_mut().timeline;
        if target.is_none() || timeline.account.as_deref() == target {
            timeline.record(format_args!("ws#{}: {event}", self.id));
        }
    }
}

fn account_watch(request: &Operation) -> Option<&str> {
    if request.method != "accountSubscribe" {
        return None;
    }
    request.accounts.first().map(String::as_str)
}

struct Subscription {
    id: u64,
    request: Operation,
    watch: Cell<Watch>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Watch {
    AwaitingAck,
    Live,
    Retired,
}

type ValidatorSocket = WebSocketStream<TcpStream>;
type BaseSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Outbound = mpsc::UnboundedSender<Delivery>;

struct Delivery {
    frame: Message,
    holding: Option<Holding>,
    acks: Vec<Rc<Subscription>>,
}

impl Delivery {
    fn plain(frame: Message) -> Self {
        Self {
            frame,
            holding: None,
            acks: Vec::new(),
        }
    }

    fn send(self, outbound: &Outbound) -> Result<()> {
        outbound.send(self).map_err(|_| anyhow!("validator writer stopped"))
    }
}

struct Reply {
    text: Utf8Bytes,
    parsed: Value,
    ack: Option<Rc<Subscription>>,
}

impl Reply {
    fn deliver(
        mut self,
        outbound: &Outbound,
        decision: Decision,
        holding: Option<Holding>,
    ) -> Result<()> {
        let frame = match decision {
            Decision::Discard => return Ok(()),
            Decision::Reject(message) => {
                if rpc::subscription(&self.parsed).is_some() {
                    return Ok(());
                }
                self.ack = None;
                rpc::rejection(&self.parsed, &message).into()
            }
            Decision::Release => self.text,
            Decision::Rewrite(operation, edit) => {
                let request_id = self.parsed.get("id").cloned();
                edit(&operation, &mut self.parsed);
                // Only an ACK the validator can associate with this request counts as live.
                self.ack = self.ack.filter(|sub| {
                    self.parsed.get("id") == request_id.as_ref()
                        && subscribe_id(&self.parsed) == Some(sub.id)
                });
                self.parsed.to_string().into()
            }
        };
        Delivery {
            frame: Message::Text(frame),
            holding,
            acks: self.ack.into_iter().collect(),
        }
        .send(outbound)
    }
}

fn subscribe_id(reply: &Value) -> Option<u64> {
    if !reply["error"].is_null() {
        return None;
    }
    reply["result"].as_u64()
}

pub(super) async fn accept(listener: TcpListener, upstream: Url, shared: Shared) {
    while let Ok((socket, _)) = listener.accept().await {
        let mut runtime = shared.borrow_mut();
        runtime.ws.last_id += 1;
        let session = Rc::new(Session {
            id: runtime.ws.last_id,
            closed: Cell::default(),
            subscriptions: RefCell::default(),
        });
        let task = task::spawn_local({
            let (upstream, shared, session) = (upstream.clone(), shared.clone(), session.clone());
            async move {
                if let Err(error) = serve(socket, upstream, &shared, &session).await {
                    session.end(&shared, &error);
                }
            }
        });
        runtime.ws.links.retain(|connection| !connection.task.is_finished());
        runtime.ws.links.push(Connection { session, task });
    }
}

struct Relay<'a> {
    base: SplitSink<BaseSocket, Message>,
    outbound: Outbound,
    shared: &'a Shared,
    session: &'a Session,
    pending: HashMap<String, (Operation, Option<Rc<Subscription>>)>,
    held_replies: JoinSet<Result<()>>,
}

impl Relay<'_> {
    async fn request(&mut self, frame: Message) -> Result<()> {
        let Message::Text(text) = frame else {
            return self.base.send(frame).await.context("write to base chain");
        };
        let parsed: Value = json::from_str(&text).unwrap_or_default();
        let requests = parsed.as_array().map_or(slice::from_ref(&parsed), |batch| batch.as_slice());
        let mut forwarded = Vec::new();
        let mut holds = Vec::new();
        for member in requests {
            let request = rpc::request(Transport::Ws, member);
            self.session.trace(
                self.shared,
                Some(&request),
                format_args!("accountSubscribe request id={}", member["id"]),
            );
            let unsubscribe = if request.method.ends_with("Unsubscribe") {
                member["params"][0]
                    .as_u64()
                    .and_then(|id| self.session.unsubscribe(self.shared, id))
            } else {
                None
            };
            let (decision, holding) = gate(self.shared, request.clone()).resolve().await;
            match decision {
                Decision::Discard => bail!("test discarded a WS request"),
                Decision::Reject(message) => Delivery {
                    frame: Message::Text(rpc::rejection(member, &message).into()),
                    holding,
                    acks: Vec::new(),
                }
                .send(&self.outbound)?,
                Decision::Release | Decision::Rewrite(..) => {
                    if let Some(id) = rpc::id(member) {
                        self.pending.insert(id, (request, unsubscribe));
                    }
                    forwarded.push(member);
                    holds.extend(holding);
                }
            }
        }
        let text = if forwarded.len() == requests.len() {
            text
        } else if forwarded.is_empty() {
            return Ok(());
        } else {
            json::to_string(&forwarded)?.into()
        };
        self.base.send(Message::Text(text)).await.context("write request to base chain")
    }

    fn identify_reply(&mut self, parsed: &Value) -> (Operation, Option<Rc<Subscription>>) {
        if let Some(id) = rpc::subscription(parsed) {
            let subscriptions = self.session.subscriptions.borrow();
            let request = subscriptions.get(&id).map(|sub| sub.request.clone());
            return (rpc::notification(parsed, request), None);
        }
        let (mut request, unsubscribe) = rpc::id(parsed)
            .and_then(|id| self.pending.remove(&id))
            .unwrap_or_else(|| (rpc::request(Transport::Ws, &Value::new()), None));

        if let Some(sub) = unsubscribe.filter(|_| parsed["result"].as_bool() == Some(true)) {
            self.session.confirm_unsubscribe(&sub);
            self.session.trace(
                self.shared,
                Some(&sub.request),
                format_args!("base confirmed unsubscribe for sub#{}", sub.id),
            );
        }
        let ack = if !request.method.ends_with("Subscribe") {
            None
        } else if let Some(id) = subscribe_id(parsed) {
            self.session.trace(
                self.shared,
                Some(&request),
                format_args!("base ACK sub#{id}"),
            );
            let sub = self.session.subscribe(id, &request);
            account_watch(&request).map(|_| sub)
        } else {
            self.session.trace(
                self.shared,
                Some(&request),
                format_args!("subscribe reply without ACK: {}", parsed["error"]),
            );
            None
        };
        request.stage = Stage::Response;
        (request, ack)
    }

    fn response(&mut self, frame: Message) -> Result<()> {
        let Message::Text(text) = frame else {
            return Delivery::plain(frame).send(&self.outbound);
        };
        let Ok(parsed) = json::from_str::<Value>(&text) else {
            return Delivery::plain(Message::Text(text)).send(&self.outbound);
        };
        if let Some(batch) = parsed.as_array() {
            let members: Vec<_> = batch
                .iter()
                .map(|member| {
                    let (operation, ack) = self.identify_reply(member);
                    (gate(self.shared, operation), ack)
                })
                .collect();
            if members.iter().all(|(gate, _)| matches!(gate, Gate::Decided(Decision::Release))) {
                return Delivery {
                    frame: Message::Text(text),
                    holding: None,
                    acks: members.into_iter().filter_map(|(_, ack)| ack).collect(),
                }
                .send(&self.outbound);
            }
            // A held member must not stall unrelated replies or their ACKs.
            for (member, (gate, ack)) in batch.iter().zip(members) {
                self.reply(
                    Reply {
                        text: member.to_string().into(),
                        parsed: member.clone(),
                        ack,
                    },
                    gate,
                )?;
            }
            return Ok(());
        }
        let (operation, ack) = self.identify_reply(&parsed);
        self.reply(Reply { text, parsed, ack }, gate(self.shared, operation))
    }

    fn reply(&mut self, reply: Reply, gate: Gate) -> Result<()> {
        match gate {
            Gate::Decided(decision) => reply.deliver(&self.outbound, decision, None),
            pending => {
                let outbound = self.outbound.clone();
                // Other replies and notifications must progress while this one is held.
                self.held_replies.spawn_local(async move {
                    let (decision, holding) = pending.resolve().await;
                    reply.deliver(&outbound, decision, holding)
                });
                Ok(())
            }
        }
    }

    async fn run(
        &mut self,
        mut validator: SplitStream<ValidatorSocket>,
        mut base: SplitStream<BaseSocket>,
    ) -> Result<()> {
        loop {
            tokio::select! {
                frame = validator.next() => self.request(read_frame(frame, "validator")?).await?,
                frame = base.next() => self.response(read_frame(frame, "base chain")?)?,
                Some(completed) = self.held_replies.join_next() => completed??,
            }
        }
    }
}

fn read_frame(frame: Option<WsResult<Message>>, peer: &str) -> Result<Message> {
    let frame = frame
        .with_context(|| format!("{peer} EOF"))?
        .with_context(|| format!("read from {peer}"))?;
    if let Message::Close(close) = frame {
        bail!("{peer} close frame: {close:?}");
    }
    Ok(frame)
}

async fn write_to_validator(
    mut validator: SplitSink<ValidatorSocket, Message>,
    mut outbound: mpsc::UnboundedReceiver<Delivery>,
    shared: &Shared,
    session: &Session,
) -> Result<()> {
    while let Some(Delivery { frame, holding: _hold, acks }) = outbound.recv().await {
        validator.send(frame).await.context("write to validator")?;
        for sub in acks {
            session.trace(
                shared,
                Some(&sub.request),
                format_args!("forwarded ACK sub#{}", sub.id),
            );
            if sub.watch.get() == Watch::AwaitingAck {
                sub.watch.set(Watch::Live);
                shared.borrow().ws.changed.notify_waiters();
            }
        }
    }
    bail!("validator writer stopped");
}

async fn serve(socket: TcpStream, upstream: Url, shared: &Shared, session: &Session) -> Result<()> {
    session.trace(shared, None, format_args!("accepted validator socket"));
    let validator = tokio_tungstenite::accept_async(socket).await.context("validator handshake")?;
    let (base, _) = tokio_tungstenite::connect_async(upstream.as_str())
        .await
        .context("base-chain handshake")?;
    session.trace(shared, None, format_args!("connected"));
    let (validator_write, validator_read) = validator.split();
    let (base_write, base_read) = base.split();
    let (outbound, deliveries) = mpsc::unbounded_channel();
    let mut relay = Relay {
        base: base_write,
        outbound,
        shared,
        session,
        pending: HashMap::new(),
        held_replies: JoinSet::new(),
    };
    let result = tokio::select! {
        result = relay.run(validator_read, base_read) => result,
        result = write_to_validator(validator_write, deliveries, shared, session) => result,
    };
    if let Err(error) = result {
        session.end(shared, &error);
    }
    relay.held_replies.shutdown().await;
    let _ = relay.base.close().await;
    Ok(())
}
