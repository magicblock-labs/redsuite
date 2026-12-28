use std::{collections::BTreeMap, fs, fs::OpenOptions, io::ErrorKind, path::Path, time::Duration};

use anyhow::{ensure, Context};
use base64::{engine::general_purpose::STANDARD, Engine};
use keypair::Keypair;
use pubkey::Pubkey;
use signer::Signer;
use tokio::time;

use super::{config::DLP_ID, state};
use crate::{context::BaseCtx, ChainCtx, Result};

pub(super) const IDENTITY_POOL_SIZE: usize = 64;
const POOL_MAP_FILE: &str = "identity-pool.json";
const POOL_LOCK_FILE: &str = "identity-pool.lock";

const VAULT_SPACE: usize = 8;
const VAULT_LAMPORTS: u64 = 10_000_000;

const IDENTITY_FUNDING_LAMPORTS: u64 = 20 * 1_000_000_000;

pub fn identity_keypair(identity: &Pubkey) -> Result<Keypair> {
    let state =
        state::read_state().context("no shared stack state — boot the shared stack first")?;
    state
        .er_identity_pool
        .iter()
        .filter_map(|bytes| Keypair::try_from(&bytes[..]).ok())
        .find(|keypair| keypair.pubkey() == *identity)
        .context("identity not reserved by this stack")
}

fn vault_dump_json(vault: &Pubkey) -> String {
    let data = STANDARD.encode([0u8; VAULT_SPACE]);
    format!(
        r#"{{"pubkey":"{vault}","account":{{"lamports":{VAULT_LAMPORTS},"data":["{data}","base64"],"owner":"{DLP_ID}","executable":false,"rentEpoch":0,"space":{VAULT_SPACE}}}}}"#
    )
}

pub(super) fn write_vault_dump(dir: &Path, identity: &Pubkey) -> Result<()> {
    let vault = crate::dlp::validator_fees_vault_pda(identity);
    fs::write(dir.join(format!("{vault}.json")), vault_dump_json(&vault))?;
    Ok(())
}

// A fresh base is a fresh generation: previous label assignments are void.
pub(super) fn reset_pool(dir: &Path) {
    let _ = fs::remove_file(dir.join(POOL_MAP_FILE));
    let _ = fs::remove_file(dir.join(POOL_LOCK_FILE));
}

pub fn identity_for_label(label: &str) -> Result<Keypair> {
    let state =
        state::read_state().context("no shared stack state — boot the shared stack first")?;
    ensure!(
        !state.er_identity_pool.is_empty(),
        "this stack predates per-ER identities — run \
                    `redsuite stack down` and boot it again"
    );
    let dir = state::stack_dir();
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(POOL_LOCK_FILE))?;
    lock.lock()?;
    let map_path = dir.join(POOL_MAP_FILE);
    // Treating a damaged map as empty can assign a live validator's identity twice.
    let mut assignments: BTreeMap<String, usize> = match fs::read_to_string(&map_path) {
        Ok(raw) => json::from_str(&raw).context("invalid identity-pool.json")?,
        Err(error) if error.kind() == ErrorKind::NotFound => BTreeMap::new(),
        Err(error) => return Err(error).context("reading identity-pool.json"),
    };

    let slot = match assignments.get(label) {
        Some(slot) => *slot,
        None => {
            let slot = assignments.len();
            ensure!(
                slot < state.er_identity_pool.len(),
                "the stack reserved {} private-ER identities and all are \
                     bound; raise IDENTITY_POOL_SIZE and boot a fresh stack",
                state.er_identity_pool.len()
            );
            assignments.insert(label.to_owned(), slot);
            state::write_json(&map_path, &assignments)?;
            slot
        }
    };
    let bytes = state.er_identity_pool.get(slot).context("identity slot outside the pool")?;
    Keypair::try_from(bytes.as_slice())
        .with_context(|| format!("corrupt state.json: bad pool identity {slot}"))
}

// Identity initialization spends concurrently; wait for an absolute balance,
// and retry dropped faucet requests without requiring an exact increment.
pub(super) async fn ensure_identity_funded(base: &BaseCtx, identity: &Pubkey) -> Result<()> {
    if base.config().environment.is_some() {
        let balance = base.api().get_balance(identity).await?;
        let missing = IDENTITY_FUNDING_LAMPORTS.saturating_sub(balance);
        if missing > 0 {
            base.airdrop(identity, missing).await?;
        }
        return Ok(());
    }
    let timeout = Duration::from_secs(90);
    time::timeout(timeout, async {
        let events = base.api().events().await?;
        let mut account = events.account(identity).await?;
        let mut balance = base.api().get_balance(identity).await.unwrap_or(0);
        let mut requests = time::interval(Duration::from_secs(5));
        loop {
            if balance >= IDENTITY_FUNDING_LAMPORTS { return Ok(()); }
            tokio::select! {
                update = account.next() => { balance = update?.value.lamports; }
                _ = requests.tick() => { let _ = base.api().request_airdrop(identity, IDENTITY_FUNDING_LAMPORTS).await; }
            }
        }
    }).await.context("identity funding target not reached")?
}
