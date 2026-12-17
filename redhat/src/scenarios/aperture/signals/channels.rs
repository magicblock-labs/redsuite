use super::{Fixture, OBSERVE, TIMEOUT};
use account::Account;
use anyhow::{bail, ensure, Context};
use futures_util::stream;
use instruction::Instruction;
use json::{JsonContainerTrait, JsonValueTrait, Value};
use message::{Message, VersionedMessage};
use pubkey::Pubkey;
use redsuite_core::{
    api::decode_account,
    rpc_types::response::TransactionError,
    signed::{audit, Signed},
    transport::wsraw::RawWs,
    wait, ChainCtx, Result,
};
use signature::Signature;
use signer::Signer;
use std::{net::SocketAddr, time::Duration};
use tokio::time::{sleep, timeout, Instant};
use tonic::Streaming;
use yellowstone_grpc_proto::geyser::{
    geyser_client::GeyserClient, subscribe_update::UpdateOneof, SubscribeRequest,
    SubscribeRequestFilterTransactions, SubscribeRequestPing, SubscribeUpdate,
    SubscribeUpdateTransaction,
};

pub(super) struct Probe {
    signature: Signature,
    subscription: u64,
    error: Option<TransactionError>,
}

impl Probe {
    pub(super) fn new(tx: &Signed, subscription: u64, error: Option<TransactionError>) -> Self {
        Self {
            signature: tx.signature,
            subscription,
            error,
        }
    }

    fn check_error(&self, actual: TransactionError) -> Result<()> {
        let expected = self
            .error
            .as_ref()
            .context("admission rejection reported an execution outcome")?;
        ensure!(
            &actual == expected,
            "wrong diagnostic: expected {expected:?}, observed {actual:?}"
        );
        Ok(())
    }

    fn check_ws_error(&self, value: &Value) -> Result<()> {
        ensure!(
            !value.is_null(),
            "failure notification omitted its error (#261)"
        );
        self.check_error(json::from_value(value)?)
    }
}

struct Stream {
    ws: RawWs,
    subscription: u64,
}

impl Stream {
    async fn recv(&mut self, method: &str) -> Result<Value> {
        let (actual, id, payload) = self.ws.recv_notification().await?;
        ensure!(
            actual == method && id == self.subscription,
            "expected {method} for subscription {}, got {actual} for {id}",
            self.subscription
        );
        Ok(payload)
    }
}

pub(super) struct Channels {
    accounts: Stream,
    logs: Stream,
    failures: Streaming<SubscribeUpdate>,
    signatures: RawWs,
}

const FAILURE_FILTER: &str = "failures";

#[derive(Default)]
pub(super) struct FailureSignals {
    pub(super) logs: bool,
    pub(super) signature: bool,
    pub(super) yellowstone: bool,
}

pub(super) fn account_image(value: &Value) -> Result<Account> {
    decode_account(json::from_value(value)?)
}

async fn subscribe_failures(addr: SocketAddr) -> Result<Streaming<SubscribeUpdate>> {
    const READY_PING: i32 = 1;
    let filters = SubscribeRequest {
        transactions: [(
            FAILURE_FILTER.into(),
            SubscribeRequestFilterTransactions {
                failed: Some(true),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    };
    let ping = SubscribeRequest {
        ping: Some(SubscribeRequestPing { id: READY_PING }),
        ..Default::default()
    };
    let mut client = GeyserClient::connect(format!("http://{addr}")).await?;
    // A finite request stream installs the filter, checks readiness, then half-closes.
    let mut updates = client.subscribe(stream::iter([filters, ping])).await?.into_inner();
    loop {
        let update = updates.message().await?.context("Yellowstone closed before readiness")?;
        match update.update_oneof {
            Some(UpdateOneof::Pong(pong)) if pong.id == READY_PING => return Ok(updates),
            Some(UpdateOneof::Ping(_)) => {}
            _ => bail!("unexpected Yellowstone update before failure probe"),
        }
    }
}

fn check_failure(tx: SubscribeUpdateTransaction, probe: Option<&Probe>) -> Result<()> {
    let tx = tx.transaction.context("Yellowstone omitted the failed transaction")?;
    let signature = Signature::try_from(tx.signature.as_slice())
        .context("invalid signature in Yellowstone transaction")?;
    let probe = probe.filter(|probe| probe.signature == signature).with_context(|| {
        format!("failure stream reported a legitimate or unrelated transaction (#261): {signature}")
    })?;
    let error = tx
        .meta
        .and_then(|meta| meta.err)
        .context("Yellowstone omitted the failure error")?;
    probe.check_error(wincode::deserialize(&error.err).context("decoding Yellowstone error")?)
}

fn check_logs(value: &Value, control: Signature, probe: Option<&Probe>) -> Result<bool> {
    let signature: Signature = value["signature"]
        .as_str()
        .context("logs signature missing")?
        .parse()
        .context("invalid logs signature")?;
    ensure!(value.get("err").is_some(), "logs omitted terminal result");
    let has_logs = value["logs"].as_array().is_some_and(|logs| !logs.is_empty());
    if signature == control {
        ensure!(value["err"].is_null(), "control logs reported failure");
        ensure!(
            has_logs,
            "logs channel omitted control execution logs (#261)"
        );
        return Ok(true);
    }
    let probe = probe.filter(|probe| probe.signature == signature).with_context(|| {
        format!("logs channel reported an unrelated/uncommitted outcome (#261): {value}")
    })?;
    probe.check_ws_error(&value["err"])?;
    if matches!(probe.error, Some(TransactionError::InstructionError(..))) {
        ensure!(
            has_logs,
            "logs channel omitted failed execution logs (#261)"
        );
    }
    Ok(false)
}

fn check_signature(id: u64, value: &Value, watch: u64, probe: Option<&Probe>) -> Result<bool> {
    ensure!(
        value.get("err").is_some(),
        "signature channel omitted terminal result"
    );
    if id == watch {
        ensure!(value["err"].is_null(), "control signature reported failure");
        return Ok(true);
    }
    let probe = probe.filter(|probe| probe.subscription == id).with_context(|| {
        format!("signature channel reported an unexpected outcome (#261): {value}")
    })?;
    probe.check_ws_error(&value["err"])?;
    Ok(false)
}

impl Channels {
    pub(super) async fn open(fixture: &Fixture) -> Result<Self> {
        let url = fixture.er.ws_url();
        let addr = fixture
            .er
            .yellowstone_addr()
            .context("leader Yellowstone listener is disabled")?;
        let key = &fixture.keys[1];
        let (accounts, logs, signatures, failures) = tokio::try_join!(
            async {
                let mut ws = RawWs::connect(url).await?;
                let subscription = ws.account_subscribe(key).await?;
                Ok(Stream { ws, subscription })
            },
            async {
                let mut ws = RawWs::connect(url).await?;
                let subscription = ws.logs_subscribe_mentions(key).await?;
                Ok(Stream { ws, subscription })
            },
            RawWs::connect(url),
            async {
                timeout(TIMEOUT, subscribe_failures(addr))
                    .await
                    .context("timed out subscribing to Yellowstone failures")?
                    .context("subscribing to leader Yellowstone failures")
            },
        )?;
        Ok(Self {
            accounts,
            logs,
            failures,
            signatures,
        })
    }

    pub(super) async fn watch(&mut self, tx: &Signed) -> Result<u64> {
        self.signatures.signature_subscribe(&tx.signature).await
    }

    pub(super) async fn submit_failure(
        &mut self,
        fixture: &mut Fixture,
        instructions: &[Instruction],
        error: &TransactionError,
    ) -> Result<(Signed, Probe, u64)> {
        let mut before = fixture.snapshot(&[]).await?;
        let hash = fixture.er.api().get_latest_blockhash().await?;
        let message =
            Message::new_with_blockhash(instructions, Some(&fixture.payer.pubkey()), &hash);
        let tx = Signed::from_versioned(
            &fixture.er,
            &fixture.payer,
            VersionedMessage::Legacy(message),
            Some(error.clone().into()),
        )
        .await?;
        let watch = self.watch(&tx).await?;
        let start = fixture.er.api().get_slot().await?;
        ensure!(tx.send(&fixture.er).await?? == tx.signature.to_string());
        let status = wait::retry(
            "failed transaction has a terminal status",
            TIMEOUT,
            async || {
                let status = fixture.er.api().get_signature_status(&tx.signature).await?;
                status.context("terminal status missing")
            },
        )
        .await?;
        ensure!(
            status.err.as_ref() == Some(error),
            "wrong failure status: {:?}",
            status.err
        );
        audit(&fixture.er, start, &[(&tx, 1)]).await?;
        before.local[0].as_mut().context("payer missing")?.lamports -= tx.fee;
        fixture.expected[0].as_mut().context("payer missing")?.lamports -= tx.fee;
        fixture.unchanged(&before).await?;
        let probe = Probe::new(&tx, watch, Some(error.clone()));
        Ok((tx, probe, status.slot))
    }

    pub(super) async fn control(
        &mut self,
        fixture: &mut Fixture,
        nonce: u64,
        inputs: &[Pubkey],
    ) -> Result<()> {
        self.control_with_probe(fixture, nonce, inputs, None).await?;
        Ok(())
    }

    pub(super) async fn pressure_control(
        &mut self,
        fixture: &mut Fixture,
        nonce: u64,
    ) -> Result<()> {
        self.write(fixture, nonce, &[], None, Duration::ZERO).await?;
        Ok(())
    }

    pub(super) async fn control_with_probe(
        &mut self,
        fixture: &mut Fixture,
        nonce: u64,
        inputs: &[Pubkey],
        probe: Option<&Probe>,
    ) -> Result<FailureSignals> {
        self.write(fixture, nonce, inputs, probe, OBSERVE).await
    }

    async fn write(
        &mut self,
        fixture: &mut Fixture,
        nonce: u64,
        inputs: &[Pubkey],
        probe: Option<&Probe>,
        grace: Duration,
    ) -> Result<FailureSignals> {
        let message = fixture.message(nonce, 1, inputs).await?;
        let control = Signed::from_versioned(
            &fixture.er,
            &fixture.payer,
            VersionedMessage::Legacy(message),
            None,
        )
        .await?;
        let watch = self.watch(&control).await?;
        fixture.check_signed_control(&control, 1, 1, false).await?;
        let image = fixture.expected[1].as_ref().context("control image missing")?;
        self.observe(control.signature, watch, image, probe, grace).await
    }

    async fn observe(
        &mut self,
        control: Signature,
        watch: u64,
        image: &Account,
        probe: Option<&Probe>,
        grace: Duration,
    ) -> Result<FailureSignals> {
        let (mut account_seen, mut logs_seen, mut signature_seen) = (false, false, false);
        let mut failures = FailureSignals::default();
        let expect_yellowstone = probe.is_some_and(|probe| probe.error.is_some());
        let mut settling = false;
        let deadline = sleep(TIMEOUT);
        tokio::pin!(deadline);
        while Instant::now() < deadline.deadline() {
            tokio::select! {
                _ = &mut deadline => break,
                notification = self.accounts.recv("accountNotification") => {
                    let actual = account_image(&notification?["value"])?;
                    ensure!(actual == *image, "account channel reported an uncommitted image (#261): expected {image:?}, observed {actual:?}");
                    account_seen = true;
                }
                notification = self.logs.recv("logsNotification") => {
                    let control = check_logs(&notification?["value"], control, probe)?;
                    logs_seen |= control;
                    failures.logs |= !control;
                }
                notification = self.signatures.recv_notification() => {
                    let (method, id, payload) = notification?;
                    ensure!(method == "signatureNotification");
                    let control = check_signature(id, &payload["value"], watch, probe)?;
                    signature_seen |= control;
                    failures.signature |= !control;
                }
                message = self.failures.message() => {
                    let update = message?.context("Yellowstone failure stream disconnected")?;
                    let tx = match update.update_oneof {
                        Some(UpdateOneof::Transaction(tx)) => tx,
                        Some(UpdateOneof::Ping(_)) => continue,
                        _ => bail!("unexpected update on Yellowstone failure stream"),
                    };
                    ensure!(update.filters == [FAILURE_FILTER], "wrong Yellowstone filter labels");
                    check_failure(tx, probe)?;
                    failures.yellowstone = true;
                }
            }
            // The control orders earlier events on each WebSocket, but not on Yellowstone.
            if !settling
                && account_seen
                && logs_seen
                && signature_seen
                && (!expect_yellowstone || failures.yellowstone)
            {
                let until = deadline.deadline().min(Instant::now() + grace);
                deadline.as_mut().reset(until);
                settling = true;
            }
        }
        if !(account_seen && logs_seen && signature_seen) {
            let missing: Vec<_> =
                [(account_seen, "account"), (logs_seen, "logs"), (signature_seen, "signature")]
                    .into_iter()
                    .filter_map(|(seen, channel)| (!seen).then_some(channel))
                    .collect();
            bail!("legitimate write missing channels {missing:?} (#261)");
        }
        ensure!(
            self.accounts.ws.malformed_frames() == 0
                && self.logs.ws.malformed_frames() == 0
                && self.signatures.malformed_frames() == 0,
            "malformed public notification (#261)"
        );
        Ok(failures)
    }
}
