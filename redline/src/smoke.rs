use anyhow::{anyhow, ensure, Context};
use instruction::Instruction;
use pubkey::Pubkey;
use redsuite_core::{
    api::{check_write_lockout, AccountWatch, SendError},
    dlp::DELEGATION_PROGRAM_ID,
    programs::{CellHeader, SettlementMode, REDLINE},
    receipt::{CommitReceipt, CommitWatch},
    Account, Result,
};
use signature::Signature;

use crate::{
    pool::{Journal, Pool, Role},
    report::{Chain, Code, Report},
    target::Session,
    Probe,
};

pub(crate) async fn run(
    probe: Probe,
    session: &Session,
    pool: &mut Pool,
    report: &mut Report,
) -> Result<()> {
    let role = match probe {
        Probe::Mirror => Role::Mirror,
        Probe::Roundtrip => Role::Roundtrip,
    };
    pool.reconcile(session, report).await?;
    let cells = pool.require(session, role, report).await?;
    let key = *cells.first().context("missing probe cell")?;
    let mut smoke = Smoke {
        probe,
        key,
        session,
        pool,
        report,
    };
    match probe {
        Probe::Mirror => smoke.mirror().await,
        Probe::Roundtrip => smoke.roundtrip().await,
    }
}

struct Smoke<'a> {
    probe: Probe,
    key: Pubkey,
    session: &'a Session,
    pool: &'a mut Pool,
    report: &'a mut Report,
}

impl Smoke<'_> {
    async fn mirror(&mut self) -> Result<()> {
        self.report.stage("mirror_baseline", Some(Chain::Base), Some(self.key));
        let baseline = self.read(Chain::Base).await?;
        let first = value(&baseline)?.wrapping_add(1);
        let written = self.write(Chain::Base, first).await?;

        self.report.stage("mirror_read", Some(Chain::Er), Some(self.key));
        self.wait_for_image(Chain::Er, REDLINE.id(), &written).await?;
        self.report.observe(None, Some(first));

        let next = first.wrapping_add(1);
        self.follow_base_write(next).await?;

        let write = REDLINE.write(next.wrapping_add(1), &[self.key]);
        let refusal = self
            .submit("mirror_write_refusal", Chain::Er, write)
            .await?
            .err()
            .context("ER accepted a write to a base-owned mirror")
            .context(Code::CheckFailed)?;
        check_write_lockout(&refusal).context(Code::CheckFailed)?;
        self.report.observe(None, None);
        Ok(())
    }

    async fn roundtrip(&mut self) -> Result<()> {
        self.report.stage("roundtrip_baseline", Some(Chain::Base), Some(self.key));
        let baseline = self.read(Chain::Base).await?;
        let header = CellHeader::try_decode(&baseline.data)?;
        let first = header.value.wrapping_add(1);

        // Matching bytes alone do not rule out a stale writable delegation.
        self.report.stage("base_owned_on_er", Some(Chain::Er), Some(self.key));
        self.wait_for_image(Chain::Er, REDLINE.id(), &baseline).await?;
        self.wait_for_delegation(false, "previous delegation still visible on ER")
            .await?;

        self.pool.start_roundtrip();
        let delegate = REDLINE.delegate(
            self.session.binding.payer,
            header.id,
            Some(self.session.binding.er),
            u32::MAX,
        );
        self.submit("delegate", Chain::Base, delegate).await??;
        self.report.observe(None, None);

        self.report.stage("delegation_visible", Some(Chain::Er), Some(self.key));
        self.wait_for_delegation(true, "new delegation not visible on ER").await?;
        self.wait_for_image(Chain::Er, REDLINE.id(), &baseline).await?;

        for (mode, marker) in [
            (SettlementMode::Commit, first),
            (SettlementMode::Undelegate, first.wrapping_add(1)),
        ] {
            self.report.stage("before_commit", Some(Chain::Base), Some(self.key));
            let pre_write = self.read(Chain::Base).await?;
            ensure!(
                pre_write.owner == DELEGATION_PROGRAM_ID,
                "base owner is not the delegation program: {}",
                pre_write.owner
            );
            let snapshot = self.write(Chain::Er, marker).await?;

            self.report.stage("uncommitted_base", Some(Chain::Base), Some(self.key));
            let base = self.read(Chain::Base).await?;
            matches_image(&base, DELEGATION_PROGRAM_ID, &pre_write).context(Code::CheckFailed)?;
            self.report.observe(None, Some(value(&base)?));

            self.settle(marker, mode).await?;
            let owner = if matches!(mode, SettlementMode::Commit) {
                DELEGATION_PROGRAM_ID
            } else {
                REDLINE.id()
            };
            self.report.stage("settled_base", Some(Chain::Base), Some(self.key));
            self.wait_for_image(Chain::Base, owner, &snapshot).await?;
            self.report.observe(None, Some(marker));
        }

        self.follow_base_write(first.wrapping_add(2)).await?;
        self.report.stage("released_on_er", Some(Chain::Er), Some(self.key));
        self.wait_for_delegation(false, "released account still delegated on ER").await
    }

    async fn follow_base_write(&mut self, marker: u64) -> Result<()> {
        self.report.stage("arm_base_update_watch", Some(Chain::Er), Some(self.key));
        let mut watch = self.session.er.api().watch_accounts(&[self.key]).await?;
        let written = self.write(Chain::Base, marker).await?;

        self.report.stage("base_update_on_er", Some(Chain::Er), Some(self.key));
        let outcome = watched_image(&mut watch, |account| {
            matches_image(account, REDLINE.id(), &written)
        })
        .await;
        self.report.observe(watch.last_slot(), outcome.is_ok().then_some(marker));
        outcome.context(Code::CheckFailed)
    }

    async fn settle(&mut self, nonce: u64, mode: SettlementMode) -> Result<()> {
        let undelegate = matches!(mode, SettlementMode::Undelegate);
        let binding = &self.session.binding;
        self.report.stage("arm_settlement_watch", Some(Chain::Er), Some(self.key));
        let watch = CommitWatch::new(self.session.er.api(), &binding.er, &binding.er_payer).await?;
        let instruction =
            REDLINE.batch().nonce(nonce).settle(binding.er_payer, &[self.key], mode).build();
        let phase = if undelegate { "undelegate" } else { "commit" };
        let signature = self.submit(phase, Chain::Er, instruction).await??;
        self.report.observe(None, None);

        self.report.stage("settlement_receipt", Some(Chain::Er), Some(self.key));
        self.report.signed(signature);
        let receipt = watch.receipt(&signature).await?;
        self.report.signed(receipt.signature);
        self.report.observe(None, None);
        check_receipt(&receipt, self.key, undelegate)?;
        for signature in receipt.base_signatures {
            self.report.stage(
                "settlement_base_confirmation",
                Some(Chain::Base),
                Some(self.key),
            );
            self.report.signed(signature);
            self.session.base.api().confirm(&signature).await?;
            self.report.observe(None, None);
        }
        Ok(())
    }

    async fn write(&mut self, chain: Chain, marker: u64) -> Result<Account> {
        self.submit("write", chain, REDLINE.write(marker, &[self.key])).await??;
        let account = self
            .session
            .sender(chain)
            .api()
            .await_account(&self.key, |account| {
                let actual = value(account)?;
                ensure!(
                    actual == marker,
                    "expected value {marker}, observed {actual}"
                );
                Ok(())
            })
            .await
            .context(Code::CheckFailed)?;
        self.report.observe(None, Some(marker));
        Ok(account)
    }

    async fn submit(
        &mut self,
        phase: &'static str,
        chain: Chain,
        instruction: Instruction,
    ) -> Result<std::result::Result<Signature, SendError>> {
        let journal = match self.probe {
            Probe::Mirror => Journal::Mirror(chain),
            Probe::Roundtrip => Journal::Roundtrip(chain),
        };
        self.report.stage(phase, Some(chain), Some(self.key));
        self.pool
            .submit(self.session, journal, self.key, &[instruction], self.report)
            .await
    }

    async fn read(&self, chain: Chain) -> Result<Account> {
        self.session
            .sender(chain)
            .api()
            .get_account(&self.key)
            .await?
            .context("fixture is absent")
            .context(Code::CheckFailed)
    }

    async fn wait_for_image(&self, chain: Chain, owner: Pubkey, expected: &Account) -> Result<()> {
        self.session
            .sender(chain)
            .api()
            .await_account(&self.key, |account| matches_image(account, owner, expected))
            .await
            .context(Code::CheckFailed)?;
        Ok(())
    }

    async fn wait_for_delegation(&self, delegated: bool, what: &str) -> Result<()> {
        self.session
            .er
            .api()
            .await_delegation(&self.key, delegated, what)
            .await
            .context(Code::CheckFailed)
    }
}

pub(crate) async fn watched_image(
    watch: &mut AccountWatch,
    check: impl Fn(&Account) -> Result<()>,
) -> Result<()> {
    watch
        .until(
            "watched ER account did not follow the base write",
            |images| check(images[0].as_ref().context("account absent")?),
        )
        .await
}

pub(crate) fn check_receipt(receipt: &CommitReceipt, cell: Pubkey, undelegate: bool) -> Result<()> {
    receipt.check_success("settlement").context(Code::CheckFailed)?;
    receipt.check_accounts(&[cell], undelegate).context(Code::CheckFailed)
}

fn value(account: &Account) -> Result<u64> {
    Ok(CellHeader::try_decode(&account.data)?.value)
}

fn matches_image(account: &Account, owner: Pubkey, expected: &Account) -> Result<()> {
    ensure!(
        account.owner == owner,
        "expected owner {owner}, observed {}",
        account.owner
    );
    if account.data != expected.data {
        let expected = CellHeader::try_decode(&expected.data)?;
        let actual = CellHeader::try_decode(&account.data)?;
        return Err(anyhow!(
            "expected value {} at revision {}, observed {} at revision {}; account bytes differ",
            expected.value,
            expected.revision,
            actual.value,
            actual.revision
        ));
    }
    Ok(())
}
