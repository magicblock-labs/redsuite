use std::{collections::BTreeMap, fs, path::PathBuf, rc::Rc};

use anyhow::{anyhow, ensure, Context};
use keypair::Keypair;
use pubkey::Pubkey;
use serde::{Deserialize, Serialize};
use serde_with::{serde_as, DisplayFromStr};
use signer::{EncodableKey, Signer};
use url::Url;

use redsuite_core::{
    programs::REDLINE,
    rpc_types::{request::RpcRequest, response::RpcIdentity},
    ErClient, Result, TxSender,
};

use crate::{
    report::{Chain, Report},
    Selection,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    targets: BTreeMap<String, Profile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    base_rpc: String,
    base_ws: String,
    er_rpc: String,
    er_ws: String,
    payer: PathBuf,
    er_payer: Option<PathBuf>,
}

pub(crate) struct Target {
    base_rpc: Url,
    base_ws: Url,
    er_rpc: Url,
    er_ws: Url,
    payer: Rc<Keypair>,
    er_payer: Rc<Keypair>,
}

impl Target {
    pub(crate) fn read(selection: &Selection) -> Result<Self> {
        let contents = fs::read_to_string(&selection.config)
            .with_context(|| format!("reading {}", selection.config.display()))?;
        let mut config: Config = toml::from_str(&contents).map_err(|error: toml::de::Error| {
            let offset = error.span().map_or(0, |span| span.start);
            let line = contents.as_bytes()[..offset.min(contents.len())]
                .iter()
                .filter(|&&b| b == b'\n')
                .count()
                + 1;
            anyhow!("invalid target config at line {line}; see the RedLine README example")
        })?;
        let profile =
            config.targets.remove(&selection.target).context("target profile not found")?;
        let directory = selection.config.parent().context("config has no parent directory")?;
        let keypair = |path: PathBuf| -> Result<Rc<Keypair>> {
            let path = directory.join(path);
            Keypair::read_from_file(&path)
                .map(Rc::new)
                .map_err(|_| anyhow!("cannot read keypair {}", path.display()))
        };
        let payer = keypair(profile.payer)?;
        let er_payer = profile.er_payer.map(keypair).transpose()?.unwrap_or_else(|| payer.clone());
        Ok(Self {
            base_rpc: endpoint("base_rpc", &profile.base_rpc, &["http", "https"])?,
            base_ws: endpoint("base_ws", &profile.base_ws, &["ws", "wss"])?,
            er_rpc: endpoint("er_rpc", &profile.er_rpc, &["http", "https"])?,
            er_ws: endpoint("er_ws", &profile.er_ws, &["ws", "wss"])?,
            payer,
            er_payer,
        })
    }

    pub(crate) fn redact(&self, message: &str) -> String {
        let mut message = message.to_owned();
        for (label, url) in [
            ("base RPC", &self.base_rpc),
            ("base WS", &self.base_ws),
            ("ER RPC", &self.er_rpc),
            ("ER WS", &self.er_ws),
        ] {
            message = message.replace(url.as_str(), label);
        }
        message
    }
}

fn endpoint(field: &str, value: &str, schemes: &[&str]) -> Result<Url> {
    let url = Url::parse(value).map_err(|_| anyhow!("invalid {field} URL"))?;
    ensure!(
        schemes.contains(&url.scheme()) && url.host().is_some() && url.fragment().is_none(),
        "invalid {field} endpoint; expected {}",
        schemes.join(" or ")
    );
    Ok(url)
}

#[serde_as]
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct Binding {
    pub(crate) genesis: String,
    #[serde_as(as = "DisplayFromStr")]
    pub(crate) er: Pubkey,
    #[serde_as(as = "DisplayFromStr")]
    pub(crate) payer: Pubkey,
    #[serde_as(as = "DisplayFromStr")]
    pub(crate) er_payer: Pubkey,
    #[serde_as(as = "DisplayFromStr")]
    pub(crate) program: Pubkey,
}

pub(crate) struct Session {
    pub(crate) base: TxSender,
    pub(crate) er: TxSender,
    pub(crate) binding: Binding,
}

impl Session {
    pub(crate) async fn connect(target: &Target, report: &mut Report) -> Result<Self> {
        let base = ErClient::base(target.base_rpc.clone(), target.base_ws.clone())
            .sender(target.payer.clone());
        let er = ErClient::new(target.er_rpc.clone(), target.er_ws.clone())
            .sender(target.er_payer.clone());
        report.stage("identify_base", Some(Chain::Base), None);
        let genesis = base.api().call(RpcRequest::GetGenesisHash, &[(); 0]).await?;
        report.stage("identify_er", Some(Chain::Er), None);
        let identity: RpcIdentity = er.api().call(RpcRequest::GetIdentity, &[(); 0]).await?;
        let binding = Binding {
            genesis,
            er: identity.identity.parse().context("invalid ER identity")?,
            payer: base.payer().pubkey(),
            er_payer: er.payer().pubkey(),
            program: REDLINE.id(),
        };
        report.binding = Some(binding.clone());
        Ok(Self { base, er, binding })
    }

    pub(crate) fn sender(&self, chain: Chain) -> &TxSender {
        match chain {
            Chain::Base => &self.base,
            Chain::Er => &self.er,
        }
    }

    pub(crate) async fn programs(&self) -> Result<()> {
        use redsuite_core::dlp::DELEGATION_PROGRAM_ID;

        for program in [REDLINE.id(), DELEGATION_PROGRAM_ID] {
            let account = self.base.api().get_account(&program).await?;
            ensure!(
                account.is_some_and(|account| account.executable),
                "program {program} is not deployed and executable on base"
            );
        }
        Ok(())
    }
}
