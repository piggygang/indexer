//! A `solana-test-validator` of the recorder's own, with the raffles program
//! from the program repository and the programs and accounts its tests load:
//! Token Metadata, mpl-core, Squads, and ORAO with its network state, whose
//! fulfillment authorities become keys the recorder holds.

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use anyhow::{bail, ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use serde_json::Value;
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use solana_rpc_client::rpc_client::RpcClient;
use solana_signer::Signer;

pub const URL: &str = "http://127.0.0.1:8899";

/// The program repository's files the validator loads.
pub struct Repo {
    pub root: PathBuf,
    pub commit: String,
}

impl Repo {
    /// A checkout at a clean commit whose IDL is the one `raffles-client` was
    /// pinned to, with the program built (`anchor build`).
    pub fn open(root: &Path) -> Result<Self> {
        let git = |args: &[&str]| -> Result<String> {
            let out = Command::new("git")
                .arg("-C")
                .arg(root)
                .args(args)
                .output()?;
            ensure!(
                out.status.success(),
                "git {args:?} failed in {}",
                root.display()
            );
            Ok(String::from_utf8(out.stdout)?.trim().to_owned())
        };
        let commit = git(&["rev-parse", "HEAD"])?;
        ensure!(
            git(&["status", "--porcelain"])?.is_empty(),
            "{} has uncommitted changes: the program would not be the commit's",
            root.display()
        );
        let idl = fs::read_to_string(root.join("idls/raffles.json")).context("reading the IDL")?;
        ensure!(
            idl == raffles_client::IDL,
            "{}'s IDL is not the one raffles-client is pinned to: check out that commit",
            root.display()
        );
        let repo = Repo {
            root: root.to_owned(),
            commit,
        };
        for file in [
            repo.program(),
            repo.fixture("mpl_token_metadata.so"),
            repo.fixture("mpl_core.so"),
            repo.fixture("squads_multisig.so"),
            repo.fixture("squads_program_config.json"),
            repo.fixture("orao/orao_vrf.so"),
            repo.fixture("orao/network_state.json"),
            repo.fixture("orao/treasury.json"),
        ] {
            ensure!(
                file.is_file(),
                "{} is missing (run `anchor build` there?)",
                file.display()
            );
        }
        Ok(repo)
    }

    pub fn program(&self) -> PathBuf {
        self.root.join("target/deploy/raffles.so")
    }

    pub fn fixture(&self, name: &str) -> PathBuf {
        self.root.join("programs/raffles/tests/fixtures").join(name)
    }
}

/// An account in the `solana account --output json` format: its address and
/// its data.
pub fn read_account(path: &Path) -> Result<(Pubkey, Vec<u8>, Value)> {
    let json: Value = serde_json::from_str(&fs::read_to_string(path)?)?;
    let address = json["pubkey"].as_str().context("no pubkey")?.parse()?;
    let data = BASE64.decode(json["account"]["data"][0].as_str().context("no data")?)?;
    Ok((address, data, json))
}

pub struct Validator {
    child: Child,
    work: PathBuf,
}

impl Validator {
    /// Starts the validator in `work` and waits until it answers.
    /// `upgrade_authority` can sign `init_config`; `orao_authorities` answer
    /// ORAO's requests.
    pub fn start(
        repo: &Repo,
        work: &Path,
        upgrade_authority: &Pubkey,
        orao_authorities: &[Keypair],
    ) -> Result<Self> {
        let rpc = RpcClient::new(URL.to_owned());
        if rpc.get_version().is_ok() {
            bail!("a validator already answers on {URL}: stop it first");
        }
        fs::create_dir_all(work)?;

        // ORAO's network state with the recorder's keys as its fulfillment
        // authorities, as many as it names: after the discriminator, ORAO's
        // authority, its treasury and the fee, a u32 count, then the keys.
        let (state, mut data, mut json) = read_account(&repo.fixture("orao/network_state.json"))?;
        let count = u32::from_le_bytes(data[80..84].try_into()?) as usize;
        ensure!(
            count == orao_authorities.len(),
            "ORAO names {count} fulfillment authorities"
        );
        for (i, authority) in orao_authorities.iter().enumerate() {
            let at = 84 + 32 * i;
            data[at..at + 32].copy_from_slice(authority.pubkey().as_ref());
        }
        json["account"]["data"][0] = Value::String(BASE64.encode(&data));
        let network_state = work.join("network_state.json");
        fs::write(&network_state, serde_json::to_vec(&json)?)?;
        let (treasury, ..) = read_account(&repo.fixture("orao/treasury.json"))?;
        let (squads_config, ..) = read_account(&repo.fixture("squads_program_config.json"))?;

        let path = |p: PathBuf| p.into_os_string();
        let mut command = Command::new("solana-test-validator");
        command
            .args(["--reset", "--quiet", "--ledger"])
            .arg(work.join("ledger"))
            .arg("--upgradeable-program")
            .arg(raffles_client::ID.to_string())
            .arg(path(repo.program()))
            .arg(upgrade_authority.to_string())
            .arg("--bpf-program")
            .arg(mpl_token_metadata::ID.to_string())
            .arg(path(repo.fixture("mpl_token_metadata.so")))
            .arg("--bpf-program")
            .arg(mpl_core::ID.to_string())
            .arg(path(repo.fixture("mpl_core.so")))
            .arg("--bpf-program")
            .arg(crate::squads::ID.to_string())
            .arg(path(repo.fixture("squads_multisig.so")))
            .arg("--bpf-program")
            .arg(orao_solana_vrf::ID.to_string())
            .arg(path(repo.fixture("orao/orao_vrf.so")))
            .arg("--account")
            .arg(state.to_string())
            .arg(&network_state)
            .arg("--account")
            .arg(treasury.to_string())
            .arg(path(repo.fixture("orao/treasury.json")))
            .arg("--account")
            .arg(squads_config.to_string())
            .arg(path(repo.fixture("squads_program_config.json")))
            .stdout(Stdio::null())
            .stderr(fs::File::create(work.join("validator.log"))?);
        let child = command.spawn().context("starting solana-test-validator")?;
        let mut validator = Validator {
            child,
            work: work.to_owned(),
        };

        let started = Instant::now();
        while rpc.get_version().is_err() {
            if let Some(status) = validator.child.try_wait()? {
                bail!(
                    "solana-test-validator exited ({status}):\n{}",
                    validator.log_tail(40)
                );
            }
            ensure!(
                started.elapsed() < Duration::from_secs(90),
                "the validator didn't answer"
            );
            thread::sleep(Duration::from_millis(500));
        }
        // A few slots in, so that SlotHashes has entries.
        while rpc.get_slot()? < 8 {
            thread::sleep(Duration::from_millis(200));
        }
        Ok(validator)
    }

    /// The last `lines` lines of the validator's log, which goes when the
    /// validator does.
    pub fn log_tail(&self, lines: usize) -> String {
        let log = fs::read_to_string(self.work.join("validator.log")).unwrap_or_default();
        let all: Vec<&str> = log.lines().collect();
        all[all.len().saturating_sub(lines)..].join("\n")
    }

    /// The `solana-test-validator --version` that recorded.
    pub fn version() -> Result<String> {
        let out = Command::new("solana-test-validator")
            .arg("--version")
            .output()?;
        Ok(String::from_utf8(out.stdout)?.trim().to_owned())
    }
}

impl Drop for Validator {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.work);
    }
}
