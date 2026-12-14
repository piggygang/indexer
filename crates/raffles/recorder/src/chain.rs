//! The validator as the recorder talks to it: transactions out, and the
//! node's own `getTransaction` answers in, written down verbatim.

use std::{
    fs,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use solana_commitment_config::CommitmentConfig;
use solana_instruction::Instruction;
use solana_keypair::Keypair;
use solana_message::{v0, AddressLookupTableAccount, VersionedMessage};
use solana_pubkey::Pubkey;
use solana_rpc_client::rpc_client::RpcClient;
use solana_rpc_client_api::{
    client_error::ErrorKind,
    config::RpcSendTransactionConfig,
    request::{RpcError, RpcRequest, RpcResponseErrorData},
};
use solana_signature::Signature;
use solana_signer::Signer;
use solana_transaction::{versioned::VersionedTransaction, Transaction};

use crate::validator::URL;

pub const SOL: u64 = 1_000_000_000;

/// What the indexer asks for (`crates/das`, `get_transaction`): the
/// recordings are the answers it gets.
const MAX_TRANSACTION_VERSION: u8 = 1;

pub struct Chain {
    pub rpc: RpcClient,
    /// Pays every fee and every rent that nobody else has to.
    pub payer: Keypair,
}

impl Chain {
    pub fn new() -> Result<Self> {
        let chain = Chain {
            rpc: RpcClient::new_with_commitment(URL.to_owned(), CommitmentConfig::confirmed()),
            payer: Keypair::new(),
        };
        chain.airdrop(&chain.payer.pubkey(), 500 * SOL)?;
        Ok(chain)
    }

    pub fn airdrop(&self, to: &Pubkey, lamports: u64) -> Result<()> {
        let signature = self.rpc.request_airdrop(to, lamports)?;
        let status = self.landed(&signature)?;
        ensure!(status.is_ok(), "the airdrop to {to} failed: {status:?}");
        Ok(())
    }

    /// Waits for `signature` to be confirmed, and returns how it went.
    fn landed(&self, signature: &Signature) -> Result<Result<(), String>> {
        let started = Instant::now();
        loop {
            if let Some(status) = self.rpc.get_signature_status(signature)? {
                return Ok(status.map_err(|e| e.to_string()));
            }
            ensure!(
                started.elapsed() < Duration::from_secs(60),
                "{signature} never landed"
            );
            thread::sleep(Duration::from_millis(250));
        }
    }

    /// The payer and `signers`, each once.
    fn signers<'a>(&'a self, signers: &[&'a Keypair]) -> Vec<&'a Keypair> {
        let mut all = vec![&self.payer];
        for signer in signers {
            if !all.iter().any(|known| known.pubkey() == signer.pubkey()) {
                all.push(signer);
            }
        }
        all
    }

    /// Sends `instructions` in a legacy transaction that the payer pays for
    /// and `signers` sign, and waits for it. Fails if the transaction does,
    /// with its logs.
    pub fn send(&self, instructions: &[Instruction], signers: &[&Keypair]) -> Result<Signature> {
        let transaction = Transaction::new_signed_with_payer(
            instructions,
            Some(&self.payer.pubkey()),
            &self.signers(signers),
            self.rpc.get_latest_blockhash()?,
        );
        self.rpc
            .send_and_confirm_transaction(&transaction)
            .map_err(explain)
    }

    /// The same as a version-0 transaction that takes accounts from `table`.
    pub fn send_v0(
        &self,
        instructions: &[Instruction],
        signers: &[&Keypair],
        table: &AddressLookupTableAccount,
    ) -> Result<Signature> {
        let message = v0::Message::try_compile(
            &self.payer.pubkey(),
            instructions,
            std::slice::from_ref(table),
            self.rpc.get_latest_blockhash()?,
        )?;
        ensure!(
            !message.address_table_lookups.is_empty(),
            "the message takes nothing from the table"
        );
        let transaction =
            VersionedTransaction::try_new(VersionedMessage::V0(message), &self.signers(signers))?;
        self.rpc
            .send_and_confirm_transaction(&transaction)
            .map_err(explain)
    }

    /// Sends a transaction that must fail, past the preflight that would
    /// otherwise keep it off the chain, and waits for it to land failed.
    pub fn send_failing(
        &self,
        instructions: &[Instruction],
        signers: &[&Keypair],
    ) -> Result<Signature> {
        let transaction = Transaction::new_signed_with_payer(
            instructions,
            Some(&self.payer.pubkey()),
            &self.signers(signers),
            self.rpc.get_latest_blockhash()?,
        );
        let signature = self.rpc.send_transaction_with_config(
            &transaction,
            RpcSendTransactionConfig {
                skip_preflight: true,
                ..RpcSendTransactionConfig::default()
            },
        )?;
        match self.landed(&signature)? {
            Err(_) => Ok(signature),
            Ok(()) => bail!("{signature} was meant to fail, and succeeded"),
        }
    }

    /// The cluster's time: the Clock sysvar's `unix_timestamp`.
    pub fn now(&self) -> Result<i64> {
        let clock = self
            .rpc
            .get_account_data(&solana_sdk_ids::sysvar::clock::ID)?;
        Ok(i64::from_le_bytes(clock[32..40].try_into()?))
    }

    /// Waits until the cluster's time is past `ts`.
    pub fn wait_past(&self, ts: i64) -> Result<()> {
        let started = Instant::now();
        while self.now()? <= ts {
            ensure!(
                started.elapsed() < Duration::from_secs(300),
                "the clock never passed {ts}"
            );
            thread::sleep(Duration::from_millis(500));
        }
        Ok(())
    }

    /// Waits until the confirmed slot is past `slot`.
    pub fn wait_for_slot(&self, slot: u64) -> Result<()> {
        while self.rpc.get_slot()? <= slot {
            thread::sleep(Duration::from_millis(200));
        }
        Ok(())
    }

    /// The newest entry of the SlotHashes sysvar: a recent slot and its hash.
    /// The sysvar is a `u64` count, then a slot and a hash each, newest first.
    pub fn newest_slot_hash(&self) -> Result<(u64, [u8; 32])> {
        let data = self
            .rpc
            .get_account_data(&solana_sdk_ids::sysvar::slot_hashes::ID)?;
        ensure!(
            u64::from_le_bytes(data[..8].try_into()?) > 0,
            "SlotHashes is empty"
        );
        Ok((
            u64::from_le_bytes(data[8..16].try_into()?),
            data[16..48].try_into()?,
        ))
    }
}

/// A client error with what it hides: a failed preflight's logs.
fn explain(error: solana_rpc_client_api::client_error::Error) -> anyhow::Error {
    if let ErrorKind::RpcError(RpcError::RpcResponseError {
        data: RpcResponseErrorData::SendTransactionPreflightFailure(result),
        ..
    }) = error.kind()
    {
        let logs = result.logs.clone().unwrap_or_default().join("\n  ");
        return anyhow::anyhow!("{error}\n  {logs}");
    }
    error.into()
}

/// The recordings, and the manifest that lists them.
pub struct Recorder {
    dir: PathBuf,
    entries: Vec<Value>,
}

impl Recorder {
    /// Records into `dir`, which loses the recordings of an earlier run: a
    /// rerun writes the whole set again.
    pub fn new(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir)?;
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            if path.extension().is_some_and(|ext| ext == "json") {
                fs::remove_file(&path)?;
            }
        }
        Ok(Recorder {
            dir: dir.to_owned(),
            entries: Vec::new(),
        })
    }

    /// Records the transaction `signature` as `name`, as the node answers
    /// `getTransaction` with the encoding the indexer asks for.
    pub fn record(&mut self, chain: &Chain, name: &str, signature: &Signature) -> Result<()> {
        self.record_as(chain, name, signature, "jsonParsed")
    }

    /// The same with `encoding`: `json` is the index form a raw webhook
    /// delivers.
    pub fn record_as(
        &mut self,
        chain: &Chain,
        name: &str,
        signature: &Signature,
        encoding: &str,
    ) -> Result<()> {
        let file = match encoding {
            "jsonParsed" => format!("{name}.json"),
            // Instructions that name their program and accounts by their
            // place in the message's keys.
            "json" => format!("{name}.index-form.json"),
            other => bail!("no file name for the encoding {other}"),
        };
        ensure!(
            !self
                .entries
                .iter()
                .any(|entry| entry["file"] == file.as_str()),
            "{file} is recorded twice"
        );
        let params = json!([
            signature.to_string(),
            {
                "encoding": encoding,
                "commitment": "confirmed",
                "maxSupportedTransactionVersion": MAX_TRANSACTION_VERSION,
            }
        ]);
        let started = Instant::now();
        let transaction = loop {
            let answer: Value = chain.rpc.send(RpcRequest::GetTransaction, params.clone())?;
            if !answer.is_null() {
                break answer;
            }
            ensure!(
                started.elapsed() < Duration::from_secs(30),
                "no transaction {signature}"
            );
            thread::sleep(Duration::from_millis(250));
        };
        let mut text = serde_json::to_string_pretty(&transaction)?;
        text.push('\n');
        fs::write(self.dir.join(&file), text).with_context(|| format!("writing {file}"))?;
        println!("recorded {file}");
        self.entries.push(json!({
            "name": name,
            "file": file,
            "signature": signature.to_string(),
            "encoding": encoding,
        }));
        Ok(())
    }

    /// Writes `manifest.json`: what was recorded, and with what.
    pub fn finish(self, program_commit: &str, validator: &str) -> Result<()> {
        let manifest = json!({
            "about": "Transactions of the PiggyGang Raffles program, recorded on a local validator by crates/raffles/recorder (PIG-119). Each file is the node's getTransaction answer, verbatim. Don't edit them: rerun the recorder.",
            "program_id": raffles_client::ID.to_string(),
            "idl_version": raffles_client::VERSION,
            "program_commit": program_commit,
            "validator": validator,
            "transactions": self.entries,
        });
        let mut text = serde_json::to_string_pretty(&manifest)?;
        text.push('\n');
        fs::write(self.dir.join("manifest.json"), text)?;
        Ok(())
    }
}
