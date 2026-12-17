use std::future::Future;

use anyhow::{ensure, Context};
use keypair::Keypair;
use pubkey::Pubkey;
use signer::Signer;

use crate::{
    context::{BaseCtx, ChainCtx, ErCtx},
    dlp,
    random::Rng,
    system, Result,
};

pub const COMMIT_FREQUENCY_MS: u32 = 1_000_000_000;

const PREP_CONCURRENCY: usize = 32;

pub(crate) async fn bounded<T, F, Fut>(count: usize, what: &str, make: F) -> Result<Vec<T>>
where
    F: Fn(usize) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    use futures_util::{StreamExt, TryFutureExt, TryStreamExt};
    futures_util::stream::iter(0..count)
        .map(|index| {
            make(index)
                .map_err(move |error| error.context(format!("preparing {what} {index} of {count}")))
        })
        .buffered(PREP_CONCURRENCY)
        .try_collect()
        .await
}

pub fn payer_from_bytes(bytes: &[u8]) -> Keypair {
    Keypair::try_from(bytes).expect("payer bytes round-trip")
}

impl BaseCtx {
    pub async fn funded_payer(&self, lamports: u64) -> Result<Keypair> {
        let payer = Keypair::new();
        self.airdrop(&payer.pubkey(), lamports).await.context("funding payer")?;
        Ok(payer)
    }

    pub async fn seeded_payer(&self, rng: &mut impl Rng, lamports: u64) -> Result<Keypair> {
        let payer = crate::random::keypair(rng);
        ensure!(
            self.account(&payer.pubkey()).await?.is_none(),
            "seeded payer {} already exists on this stack: rerun with a fresh stack or another seed",
            payer.pubkey()
        );
        self.airdrop(&payer.pubkey(), lamports).await.context("funding seeded payer")?;
        Ok(payer)
    }

    pub async fn funded_payers(&self, count: usize, lamports: u64) -> Result<Vec<Keypair>> {
        bounded(count, "payer", |_| self.funded_payer(lamports)).await
    }

    pub async fn delegated_payer(
        &self,
        funder: &Keypair,
        validator: Pubkey,
        lamports: u64,
    ) -> Result<Keypair> {
        let delegatee = self.funded_payer(lamports).await?;
        self.delegate_payer(funder, &delegatee, validator).await?;
        Ok(delegatee)
    }

    pub async fn delegate_payer(
        &self,
        funder: &Keypair,
        delegatee: &Keypair,
        validator: Pubkey,
    ) -> Result<()> {
        let delegatee_pubkey = delegatee.pubkey();
        let delegate_setup = [
            system::assign(&delegatee_pubkey, &dlp::dlp_id()),
            dlp::delegate_account(&funder.pubkey(), &delegatee_pubkey, &validator),
        ];
        self.submit_and_confirm_with(funder, &[delegatee], &delegate_setup).await?;
        let on_chain = self
            .account(&delegatee_pubkey)
            .await?
            .context("delegated payer account missing after delegation")?;
        ensure!(on_chain.owner == dlp::dlp_id());
        Ok(())
    }
}

impl ErCtx {
    pub async fn await_delegated(&self, account: &Pubkey, what: &str) -> Result<()> {
        self.api().await_delegation(account, true, what).await
    }

    pub async fn await_clones(&self, pdas: &[Pubkey], space: usize) -> Result<()> {
        for pda in pdas {
            self.await_account(pda, |account| {
                ensure!(account.data.len() == space);
                Ok(())
            })
            .await?;
        }
        Ok(())
    }

    pub async fn await_program_clone(&self, program: &Pubkey) -> Result<()> {
        self.await_account(program, |account| {
            ensure!(account.executable);
            Ok(())
        })
        .await
        .map(|_| ())
    }
}
