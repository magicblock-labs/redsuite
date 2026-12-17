use std::{
    cell::{Cell, Ref, RefCell, RefMut},
    collections::{HashMap, VecDeque},
    rc::Rc,
    result,
};

use anyhow::{anyhow, ensure, Context};
use futures_util::{stream::SplitSink, StreamExt};
use json::{LazyValue, Value};
use pubkey::Pubkey;
use serde::{de::DeserializeOwned, Serialize};
use signature::Signature;
use solana_commitment_config::CommitmentConfig;
use solana_rpc_client_types::{
    config::{
        RpcAccountInfoConfig, RpcProgramAccountsConfig, RpcSignatureSubscribeConfig,
        RpcTransactionLogsConfig, RpcTransactionLogsFilter,
    },
    request::RpcRequest,
};
use tokio::{
    sync::{Mutex, Notify},
    task,
    task::JoinHandle,
};
use tokio_tungstenite::tungstenite::Message;
use url::Url;

use super::{
    rpc::account_config,
    socket::{self, CloseReason, Frame, Socket},
    NETWORK_TIMEOUT,
};
use crate::{wait, Result};

// The upstream RpcRequest enum covers HTTP methods only.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Topic {
    Account,
    Logs,
    Program,
    Signature,
    Slot,
}

impl Topic {
    fn methods(self) -> (&'static str, &'static str) {
        match self {
            Self::Account => ("accountSubscribe", "accountUnsubscribe"),
            Self::Logs => ("logsSubscribe", "logsUnsubscribe"),
            Self::Program => ("programSubscribe", "programUnsubscribe"),
            Self::Signature => ("signatureSubscribe", "signatureUnsubscribe"),
            Self::Slot => ("slotSubscribe", "slotUnsubscribe"),
        }
    }

    pub(super) fn subscribe(self) -> RpcRequest {
        RpcRequest::Custom { method: self.methods().0 }
    }

    pub(super) fn unsubscribe(self) -> RpcRequest {
        RpcRequest::Custom { method: self.methods().1 }
    }
}

#[derive(Default)]
pub(super) struct EventBuffer {
    last_key: u64,
    pub(super) by_key: HashMap<u64, VecDeque<Value>>,
    pub(super) malformed: usize,
}

impl EventBuffer {
    pub(super) fn pop<T: DeserializeOwned>(&mut self, key: u64) -> Result<Option<T>> {
        ensure!(
            self.malformed == 0,
            "malformed subscription payloads: {}",
            self.malformed
        );
        self.by_key
            .get_mut(&key)
            .and_then(VecDeque::pop_front)
            .map(|value| json::from_value(&value).map_err(Into::into))
            .transpose()
    }

    pub(super) fn register(&mut self) -> u64 {
        self.last_key += 1;
        self.by_key.insert(self.last_key, VecDeque::new());
        self.last_key
    }

    fn observe(&mut self, key: u64, payload: &LazyValue<'_>) {
        match json::from_str(payload.as_raw_str()) {
            Ok(event) => {
                if let Some(events) = self.by_key.get_mut(&key) {
                    events.push_back(event);
                }
            }
            Err(_) => self.malformed += 1,
        }
    }
}

enum Request {
    Subscribe(u64),
    Unsubscribe,
}

struct Router {
    state: EventBuffer,
    requests: HashMap<u64, Request>,
    subscriptions: HashMap<u64, u64>,
    subscribed: usize,
    last_reply: Option<u64>,
    error: Option<String>,
    changed: Rc<Notify>,
}

impl Router {
    fn new() -> Self {
        Self {
            state: EventBuffer::default(),
            requests: HashMap::new(),
            subscriptions: HashMap::new(),
            subscribed: 0,
            last_reply: None,
            error: None,
            changed: Rc::new(Notify::new()),
        }
    }

    fn dispatch(&mut self, frame: Frame<'_>) -> result::Result<(), CloseReason> {
        match frame {
            Frame::Reply { id, result } => {
                self.last_reply = Some(id);
                match (self.requests.remove(&id), result) {
                    (Some(Request::Subscribe(key)), Ok(result)) => {
                        let subscription = json::from_str(result.as_raw_str())?;
                        self.subscriptions.insert(subscription, key);
                        self.subscribed += 1;
                    }
                    // Completed routes may be retired before asynchronous cleanup.
                    (Some(Request::Unsubscribe), Err(error))
                        if error.code == jsonrpc_core::ErrorCode::InvalidParams
                            && error.message == "Invalid subscription id." => {}
                    (_, Err(error)) => return Err(CloseReason::ServerError(error)),
                    _ => {}
                }
            }
            Frame::Notification { params, .. } => {
                let Some(&key) = self.subscriptions.get(&params.subscription) else {
                    return Ok(());
                };
                self.state.observe(key, &params.result);
            }
            Frame::Malformed => self.state.malformed += 1,
        }
        self.changed.notify_waiters();
        Ok(())
    }

    fn close(&mut self, reason: &CloseReason) {
        self.error = Some(reason.to_string());
        self.changed.notify_waiters();
    }

    fn check_error(&self) -> Result<()> {
        match &self.error {
            Some(error) => Err(anyhow!("ws stream: {error}")),
            None => Ok(()),
        }
    }
}

pub(super) struct Connection {
    url: Url,
    sink: Mutex<SplitSink<Socket, Message>>,
    next_id: Cell<u64>,
    last_sent: Cell<u64>,
    router: Rc<RefCell<Router>>,
    reader: JoinHandle<()>,
}

impl Connection {
    pub(super) async fn connect(url: &Url) -> Result<Self> {
        let (sink, mut stream) = socket::connect(url).await?.split();
        let router = Rc::new(RefCell::new(Router::new()));
        let reader_state = router.clone();
        let endpoint = url.clone();
        let reader = task::spawn_local(async move {
            let reason = socket::drive(&mut stream, |frame| {
                reader_state.borrow_mut().dispatch(frame)
            })
            .await;
            let mut router = reader_state.borrow_mut();
            if !router.requests.is_empty() {
                tracing::debug!(%endpoint, %reason, pending = router.requests.len(), "websocket closed with pending requests");
            }
            router.close(&reason);
        });
        Ok(Self {
            url: url.clone(),
            sink: Mutex::new(sink),
            next_id: Cell::new(1),
            last_sent: Cell::new(0),
            router,
            reader,
        })
    }

    pub(super) async fn subscribe(
        &self,
        topic: Topic,
        params: &impl Serialize,
        key: u64,
    ) -> Result<()> {
        let id = self.next_id.replace(self.next_id.get() + 1);
        // Register before sending: the reader may see an acknowledgment as soon as send yields.
        self.router.borrow_mut().requests.insert(id, Request::Subscribe(key));
        let mut sink = self.sink.lock().await;
        socket::send(&mut *sink, id, topic.subscribe(), params).await?;
        self.last_sent.set(id);
        Ok(())
    }

    pub(super) async fn subscribe_and_wait(
        &self,
        topic: Topic,
        params: &impl Serialize,
        key: u64,
    ) -> Result<()> {
        self.subscribe(topic, params, key).await?;
        self.await_ack(key).await
    }

    pub(super) fn state(&self) -> Ref<'_, EventBuffer> {
        Ref::map(self.router.borrow(), |router| &router.state)
    }

    pub(super) fn state_mut(&self) -> RefMut<'_, EventBuffer> {
        RefMut::map(self.router.borrow_mut(), |router| &mut router.state)
    }

    pub(super) fn check_error(&self) -> Result<()> {
        self.router.borrow().check_error()?;
        ensure!(!self.reader.is_finished(), "websocket reader stopped");
        Ok(())
    }

    pub(super) async fn await_subscribed(&self, count: usize) -> Result<()> {
        self.wait("subscription acks", || {
            Ok((self.router.borrow().subscribed >= count).then_some(()))
        })
        .await
    }

    pub(super) async fn wait_value<T>(
        &self,
        what: &str,
        mut observe: impl FnMut(&EventBuffer) -> Result<Option<T>>,
    ) -> Result<T> {
        self.wait(what, || observe(&self.router.borrow().state)).await
    }

    pub(super) async fn wait<T>(
        &self,
        what: &str,
        mut observe: impl FnMut() -> Result<Option<T>>,
    ) -> Result<T> {
        let changed = self.router.borrow().changed.clone();
        wait::on_change(&changed, NETWORK_TIMEOUT, what, || {
            self.check_error()?;
            observe()
        })
        .await
        .with_context(|| self.diagnostics())
    }

    pub(super) fn diagnostics(&self) -> String {
        let router = self.router.borrow();
        let pending: Vec<_> = router.requests.keys().take(16).copied().collect();
        format!(
            "websocket state: endpoint={}, last_sent={}, last_reply={:?}, pending={}, request_ids={pending:?}, active={}, acknowledged={}",
            self.url, self.last_sent.get(), router.last_reply,
            router.requests.len(), router.subscriptions.len(), router.subscribed
        )
    }

    async fn await_ack(&self, key: u64) -> Result<()> {
        self.wait("subscription acknowledgment", || {
            Ok((!self
                .router
                .borrow()
                .requests
                .values()
                .any(|request| matches!(request, Request::Subscribe(active) if *active == key)))
            .then_some(()))
        })
        .await
    }

    pub(super) async fn unsubscribe(&self, key: u64, topic: Topic) -> Result<()> {
        if let Err(error) = self.await_ack(key).await {
            self.router.borrow_mut().requests.retain(
                |_, request| !matches!(request, Request::Subscribe(active) if *active == key),
            );
            return Err(error);
        }
        let subscription = self
            .router
            .borrow()
            .subscriptions
            .iter()
            .find_map(|(&id, active)| (*active == key).then_some(id));
        let Some(subscription) = subscription else {
            return Ok(());
        };
        self.router.borrow_mut().subscriptions.remove(&subscription);
        let id = self.next_id.replace(self.next_id.get() + 1);
        let mut sink = self.sink.lock().await;
        self.router.borrow_mut().requests.insert(id, Request::Unsubscribe);
        socket::send(&mut *sink, id, topic.unsubscribe(), &(subscription,)).await?;
        self.last_sent.set(id);
        Ok(())
    }

    pub(super) fn stop(&self) {
        self.reader.abort();
        self.router.borrow_mut().close(&CloseReason::StreamEnded);
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

pub(super) fn account_params(account: &Pubkey) -> (String, RpcAccountInfoConfig) {
    (account.to_string(), account_config())
}

pub(super) fn program_params(program: &Pubkey) -> (String, RpcProgramAccountsConfig) {
    (
        program.to_string(),
        RpcProgramAccountsConfig {
            account_config: account_config(),
            ..RpcProgramAccountsConfig::default()
        },
    )
}

pub(super) fn logs_params(
    filter: RpcTransactionLogsFilter,
) -> (RpcTransactionLogsFilter, RpcTransactionLogsConfig) {
    (
        filter,
        RpcTransactionLogsConfig {
            commitment: Some(CommitmentConfig::confirmed()),
        },
    )
}

pub(super) fn signature_params(signature: &Signature) -> (String, RpcSignatureSubscribeConfig) {
    (
        signature.to_string(),
        RpcSignatureSubscribeConfig {
            commitment: Some(CommitmentConfig::confirmed()),
            ..RpcSignatureSubscribeConfig::default()
        },
    )
}
