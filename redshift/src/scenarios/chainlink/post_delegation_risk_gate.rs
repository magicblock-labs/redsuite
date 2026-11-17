use magicblock_config::config::AmlConfig;
use std::{cell::RefCell, collections::HashMap, rc::Rc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::Notify,
    task::{self, JoinHandle},
    time::{self, Instant},
};

use anyhow::{ensure, Context};
use keypair::Keypair;
use pubkey::Pubkey;
use redsuite_core::{
    api::{transaction_logs, transaction_meta},
    dlp, receipt, topology,
    topology::{ErOptions, PrivateEr},
    transport::NETWORK_TIMEOUT,
    wait, BaseCtx, ChainCtx, PrivateErScenario, Result,
};
use sdk::spl::{
    builders::{InitializeGlobalVaultBuilder, SetupAndDelegateShuttleEphemeralAtaWithMergeBuilder},
    find_rent_pda, find_shuttle_ata, find_shuttle_ephemeral_ata, find_shuttle_wallet_ata,
};
use signature::Signature;
use signer::Signer;
use solana_transaction_status_client_types::option_serializer::OptionSerializer;
use url::Url;

use super::spl;

const AIRDROP: u64 = 2_000_000_000;
const SHUTTLE_AMOUNT: u64 = 200;
const SHUTTLE_ID: u32 = 0;
const READY_TIMEOUT: Duration = Duration::from_secs(60);
const QUERY_TIMEOUT: Duration = Duration::from_secs(15);
const MERGE_TIMEOUT: Duration = Duration::from_secs(30);

// The risk server owns the threshold: the validator only ever sees the
// boolean verdict, so the mock computes isRisky from the seeded score here.
const RISK_THRESHOLD: u64 = 5;

/// Loopback risk service implementing `GET /risk?pubkey=<addr>` with an `isRisky` verdict.
/// Owns score-to-verdict policy and query evidence; the validator receives no numeric threshold.
pub struct MockRiskServer {
    base_url: Url,
    worker: JoinHandle<()>,
    service: Rc<RiskService>,
}

impl MockRiskServer {
    /// Binds a free loopback port and owns the worker until the server is dropped.
    pub async fn start() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let service = Rc::new(RiskService::default());
        let worker = task::spawn_local(service.clone().run(listener));

        Ok(Self {
            base_url: format!("http://{addr}").parse()?,
            worker,
            service,
        })
    }

    /// Sets the score used for subsequent verdicts without resetting query evidence.
    pub fn set_risk(&self, address: Pubkey, risk_score: u64) {
        self.service.risks.borrow_mut().entry(address).or_default().score = risk_score;
    }

    pub fn base_url(&self) -> &Url {
        &self.base_url
    }

    fn query_count(&self, owner: &Pubkey) -> usize {
        self.service.risks.borrow().get(owner).map_or(0, |risk| risk.queries)
    }
}

/// Per-owner verdict input and evidence that the validator actually consulted the gate.
#[derive(Default)]
struct Risk {
    score: u64,
    queries: usize,
}

/// Verdict state and a query notification used to synchronize checks with actual gate consultation.
#[derive(Default)]
struct RiskService {
    risks: RefCell<HashMap<Pubkey, Risk>>,
    changed: Notify,
}

impl RiskService {
    async fn run(self: Rc<Self>, listener: TcpListener) {
        while let Ok((stream, _)) = listener.accept().await {
            self.respond(stream).await;
        }
    }

    async fn respond(&self, mut stream: TcpStream) {
        let mut reader = BufReader::new((&mut stream).take(4096));
        let mut request = String::new();
        if !matches!(reader.read_line(&mut request).await, Ok(read) if read != 0) {
            return;
        }
        // A single TCP read need not contain even the complete request line.
        let mut header = String::new();
        loop {
            header.clear();
            match reader.read_line(&mut header).await {
                Ok(0) | Err(_) => return,
                Ok(_) if header == "\r\n" => break,
                Ok(_) => {}
            }
        }
        let body = self.body(&request);
        let status = if request.starts_with("GET /risk?") { "200 OK" } else { "404 Not Found" };
        let response = format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len(),
        );
        let _ = stream.write_all(response.as_bytes()).await;
    }

    fn body(&self, request: &str) -> String {
        if !request.starts_with("GET /risk?") || !request.contains("pubkey=") {
            return r#"{"error":"not found"}"#.to_owned();
        }
        let address = request
            .split("pubkey=")
            .nth(1)
            .unwrap_or("")
            .split(['&', ' '])
            .next()
            .unwrap_or("");
        let risk_score = match address.parse::<Pubkey>() {
            Ok(key) => {
                let mut risks = self.risks.borrow_mut();
                let risk = risks.entry(key).or_default();
                risk.queries += 1;
                self.changed.notify_waiters();
                risk.score
            }
            Err(_) => 0,
        };
        let is_risky = risk_score >= RISK_THRESHOLD;
        format!(r#"{{"isRisky":{is_risky}}}"#)
    }
}

impl Drop for MockRiskServer {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

/// Checks risk-gated activation, rescue, and the low-risk allowed-attempt control.
pub struct PostDelegationRiskGate {
    base: Rc<BaseCtx>,
    server: MockRiskServer,
    private: PrivateEr,
}

impl PrivateErScenario for PostDelegationRiskGate {
    async fn setup(base: Rc<BaseCtx>, _: ()) -> Result<Self> {
        let server = MockRiskServer::start().await?;
        let endpoint = server.base_url().join("risk")?;
        // No api key or threshold: both belong to the risk server now; loopback
        // http is the one plaintext scheme magicblock-aml accepts.
        let private = topology::private_er(
            &base,
            ErOptions {
                label: "aml-gate".to_owned(),
                settings: Box::new(move |params| {
                    params.chainsync.aml = Some(AmlConfig {
                        endpoint: endpoint.clone(),
                        timeout: Duration::from_secs(5),
                    });
                }),
                ..Default::default()
            },
        )
        .await?;
        private.wait_ready(READY_TIMEOUT).await?;

        Ok(Self { base, server, private })
    }

    /// Compares high-risk rescue with a low-risk allowed-attempt control,
    /// not guaranteed merge success.
    async fn run(self) -> Result<()> {
        // High-risk owner (score 9): the merge is blocked, no tokens move,
        // and the shuttle ATA is undelegated on base.
        self.run_risk_case(9, false).await?;

        // Low-risk owner (score 1): the gate allows a merge attempt.
        self.run_risk_case(1, true).await?;

        self.private.finish().await?;
        Ok(())
    }
}

impl PostDelegationRiskGate {
    /// Requires a real risk query before checking either rescue or the allowed merge attempt.
    async fn run_risk_case(&self, owner_risk: u64, expect_allowed: bool) -> Result<()> {
        let er_identity = self.private.ctx().identity();
        let owner = Keypair::new();
        let owner_pk = owner.pubkey();
        self.server.set_risk(owner_pk, owner_risk);

        let fee_payer = self.base.funded_payer(AIRDROP).await?;
        self.base.airdrop(&owner_pk, AIRDROP).await?;
        let recipient = Keypair::new();
        let mint = Keypair::new();

        let source_ata = spl::derive_ata(&owner_pk, &mint.pubkey());
        let destination_ata = spl::derive_ata(&recipient.pubkey(), &mint.pubkey());

        let (shuttle_ephemeral_ata, _) =
            find_shuttle_ephemeral_ata(&owner_pk, &mint.pubkey(), SHUTTLE_ID);
        let (shuttle_ata, _) = find_shuttle_ata(&shuttle_ephemeral_ata, &mint.pubkey());
        let projected = find_shuttle_wallet_ata(&mint.pubkey(), &shuttle_ephemeral_ata);
        let shuttle_accounts = [projected, shuttle_ata];
        let record = dlp::delegation_record_pda(&shuttle_ata);

        // 1. Create mint, source ATA, destination ATA, and mint tokens
        let setup_ixs = vec![
            spl::allocate_mint(&fee_payer.pubkey(), &mint.pubkey()),
            spl::initialize_mint(&mint.pubkey(), &owner_pk),
            spl::create_ata_idempotent(&fee_payer.pubkey(), &owner_pk, &mint.pubkey()),
            spl::create_ata_idempotent(&fee_payer.pubkey(), &recipient.pubkey(), &mint.pubkey()),
            spl::mint_to(&mint.pubkey(), &source_ata, &owner_pk, SHUTTLE_AMOUNT),
        ];
        self.base
            .submit_and_confirm_with(&fee_payer, &[&mint, &owner], &setup_ixs)
            .await?;

        // 2. Initialize rent PDA if it doesn't exist yet, and top it up
        let (rent_pda, _) = find_rent_pda();
        self.base.airdrop(&rent_pda, 1_000_000_000).await?;

        // 3. Initialize Global Vault and Validator Fees Vault
        let vault_ix = InitializeGlobalVaultBuilder {
            payer: fee_payer.pubkey(),
            mint: mint.pubkey(),
        }
        .instruction();
        self.base.submit_and_confirm(&fee_payer, &[vault_ix]).await?;

        let fees_vault = dlp::validator_fees_vault_pda(&er_identity);
        ensure!(self.base.account(&fees_vault).await?.is_some());

        for (address, balance) in [(source_ata, SHUTTLE_AMOUNT), (destination_ata, 0)] {
            let observed = spl::token_balance(self.private.ctx(), &address).await?;
            ensure!(
                observed == Some(balance),
                "ER setup ATA {address}: expected {balance}, got {observed:?}"
            );
        }

        // 4. Delegate shuttle ATA with post-delegation merge instruction
        let shuttle_ix = SetupAndDelegateShuttleEphemeralAtaWithMergeBuilder {
            payer: fee_payer.pubkey(),
            owner: owner_pk,
            mint: mint.pubkey(),
            source_ata,
            destination_ata,
            shuttle_id: SHUTTLE_ID,
            amount: SHUTTLE_AMOUNT,
            validator: Some(er_identity),
        }
        .instruction();
        let signature =
            self.base.submit_and_confirm_with(&fee_payer, &[&owner], &[shuttle_ix]).await?;
        let created = self.confirmed_balances(&signature, &record).await?;
        ensure!(
            created.is_some_and(|(before, after)| before == 0 && after > 0),
            "shuttle setup {signature} did not create delegation record {record}: {created:?}"
        );

        // 5. Wait for the risk server query
        wait::on_change(
            &self.server.service.changed,
            QUERY_TIMEOUT,
            "risk server queried shuttle owner",
            || Ok((self.server.query_count(&owner_pk) > 0).then_some(())),
        )
        .await?;

        // The gate controls attempts. An allowed action can still fail in the
        // deployed token program; only a successful action must move the tokens.
        let expected_balance = if expect_allowed {
            let merged = wait::retry("low-risk merge attempted", MERGE_TIMEOUT, async || {
                self.merge_attempt(shuttle_accounts, &destination_ata)
                    .await?
                    .context("merge attempt missing")
            })
            .await?;
            if merged {
                SHUTTLE_AMOUNT
            } else {
                0
            }
        } else {
            self.check_rescue(shuttle_ata, projected, record).await?;
            ensure!(
                self.merge_attempt(shuttle_accounts, &destination_ata).await?.is_none(),
                "high-risk shuttle {shuttle_ata} attempted the merge"
            );
            0
        };
        let actual = spl::token_balance(self.private.ctx(), &destination_ata).await?;
        ensure!(
            actual == Some(expected_balance),
            "destination ATA {destination_ata}: expected {expected_balance}, got {actual:?}"
        );
        Ok(())
    }

    /// Returns the result of a visible merge attempt, if one exists.
    async fn merge_attempt(
        &self,
        shuttle_accounts: [Pubkey; 2],
        destination: &Pubkey,
    ) -> Result<Option<bool>> {
        let api = self.private.ctx().api();
        let destination_signatures = api.get_signatures_for_address(destination, 10).await?;
        for shuttle in shuttle_accounts {
            let signatures = api.get_signatures_for_address(&shuttle, 10).await?;
            if let Some(shared) = signatures.iter().find(|sig| destination_signatures.contains(sig))
            {
                let tx = api.await_transaction(shared).await?;
                return Ok(Some(transaction_meta(&tx)?.err.is_none()));
            }
        }
        Ok(None)
    }

    async fn check_rescue(&self, shuttle: Pubkey, projected: Pubkey, record: Pubkey) -> Result<()> {
        let api = self.private.ctx().api().clone();
        let deadline = Instant::now() + NETWORK_TIMEOUT;
        // The rescue can materialize the raw shuttle or its wallet ATA
        // projection. Read committed history so missing a notification cannot
        // hide a schedule that has already completed.
        let (schedule, target) = time::timeout_at(
            deadline,
            wait::retry("high-risk rescue scheduling", NETWORK_TIMEOUT, async || {
                for key in [projected, shuttle] {
                    for signature in api.get_signatures_for_address(&key, 10).await? {
                        let Some(tx) = api.get_transaction(&signature).await? else { continue };
                        let meta = transaction_meta(&tx)?;
                        if meta.err.is_some() {
                            continue;
                        }
                        if let Some(target) =
                            receipt::receipt_target_in_logs(transaction_logs(meta))
                        {
                            return Ok((signature, target.after_slot(tx.slot)));
                        }
                    }
                }
                anyhow::bail!("no successful rescue scheduling transaction for shuttle {shuttle}")
            }),
        )
        .await
        .with_context(|| {
            format!("high-risk shuttle {shuttle}: rescue was not observed in ER history")
        })??;
        let receipt = time::timeout_at(deadline, receipt::fetch_receipt_for_target(&api, target))
            .await
            .with_context(|| {
                format!("high-risk shuttle {shuttle}: no settlement receipt for rescue {schedule}")
            })?
            .with_context(|| format!("reading settlement receipt for rescue {schedule}"))?;
        receipt.check_success("high-risk rescue")?;
        ensure!(
            receipt.requested_undelegation,
            "rescue {schedule} receipt {} did not request undelegation",
            receipt.signature
        );

        // The Base transaction is the closure witness. Reading the account
        // after a slot notification cannot prove which transaction closed it.
        for signature in &receipt.base_signatures {
            let balances = time::timeout_at(deadline, self.confirmed_balances(signature, &record))
                .await
                .with_context(|| format!("waiting for Base rescue transaction {signature}"))??;
            if balances.is_some_and(|(before, after)| before > 0 && after == 0) {
                return Ok(());
            }
        }
        anyhow::bail!(
            "rescue {schedule} settled as {:?} but did not close delegation record {record}",
            receipt.base_signatures
        )
    }

    /// Looks up the record's balances in a confirmed Base transaction, even
    /// when it was loaded from an address lookup table.
    async fn confirmed_balances(
        &self,
        signature: &Signature,
        record: &Pubkey,
    ) -> Result<Option<(u64, u64)>> {
        let tx = self.base.api().await_transaction(signature).await?;
        let decoded = tx
            .transaction
            .transaction
            .decode()
            .with_context(|| format!("decoding Base transaction {signature}"))?;
        let meta = transaction_meta(&tx)?;
        ensure!(
            meta.err.is_none(),
            "Base transaction {signature} failed: {:?}",
            meta.err
        );
        let keys = decoded.message.static_account_keys();
        let index = keys.iter().position(|key| key == record).or_else(|| {
            let OptionSerializer::Some(loaded) = &meta.loaded_addresses else {
                return None;
            };
            let record = record.to_string();
            loaded
                .writable
                .iter()
                .chain(&loaded.readonly)
                .position(|key| key == &record)
                .map(|index| keys.len() + index)
        });
        index
            .map(|index| {
                let before =
                    meta.pre_balances.get(index).context("missing pre-transaction balance")?;
                let after =
                    meta.post_balances.get(index).context("missing post-transaction balance")?;
                Ok((*before, *after))
            })
            .transpose()
    }
}
