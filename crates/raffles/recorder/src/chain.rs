//! The validator as the recorder talks to it: transactions out, and the
//! node's own `getTransaction` answers in, written down verbatim.

use std::{
    collections::BTreeSet,
    fs, io,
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

use crate::validator::{WorkDir, URL};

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

    /// Waits until the confirmed slot is past `slot`, for a minute at most.
    pub fn wait_for_slot(&self, slot: u64) -> Result<()> {
        let started = Instant::now();
        loop {
            let confirmed = self.rpc.get_slot()?;
            if confirmed > slot {
                return Ok(());
            }
            ensure!(
                started.elapsed() < Duration::from_secs(60),
                "the confirmed slot is still {confirmed} after a minute, waiting for one past {slot}"
            );
            thread::sleep(Duration::from_millis(200));
        }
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

const MANIFEST: &str = "manifest.json";

/// The manifest's `about`, which is also how a rerun knows a manifest for
/// its own: change it, and the recorder refuses its earlier runs'
/// directories until their files are removed by hand.
const ABOUT: &str = "Transactions of the PiggyGang Raffles program, recorded on a local validator by crates/raffles/recorder (PIG-119). Each file is the node's getTransaction answer, verbatim. Don't edit them: rerun the recorder.";

/// What [`Recorder::finish`] appends to a file's name while it puts the file
/// in place, and to an earlier run's file it has set aside.
const INCOMING: &str = ".incoming";
const EARLIER: &str = ".earlier";

/// The recordings, and the manifest that lists them.
pub struct Recorder {
    /// Where they go, once the run has them all.
    out: PathBuf,
    /// Where they are written until then.
    staging: WorkDir,
    /// An earlier run's files in `out`, which this run's replace: its
    /// manifest first, then its recordings.
    earlier: Vec<PathBuf>,
    entries: Vec<Value>,
}

impl Recorder {
    /// Records into `out`, which is new, empty, or an earlier run's: a
    /// `manifest.json` of this recorder's that lists every other `*.json`
    /// there. Any other directory with JSON in it is refused, so that an
    /// `--out` at the wrong place loses nothing, and so is one that holds
    /// files a run left under the names [`Recorder::finish`] works with.
    /// Nothing in `out` changes before [`Recorder::finish`], so a run that
    /// fails leaves it as it was.
    pub fn new(out: &Path) -> Result<Self> {
        let refused = "record into a new or empty directory, or one the recorder wrote";
        let manifest = out.join(MANIFEST);
        let listed = match fs::read_to_string(&manifest) {
            Ok(text) => listed_files(&text).with_context(|| {
                format!(
                    "{} is not a manifest this recorder wrote: {refused}",
                    manifest.display()
                )
            })?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => BTreeSet::new(),
            Err(e) => return Err(e).context(format!("reading {}", manifest.display())),
        };
        let entries = match fs::read_dir(out) {
            Ok(entries) => entries.collect::<io::Result<Vec<_>>>()?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e).context(format!("reading {}", out.display())),
        };
        let mut earlier = Vec::new();
        let mut strangers = Vec::new();
        let mut left = Vec::new();
        for entry in entries {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if [INCOMING, EARLIER]
                .iter()
                .any(|work| name.ends_with(&format!(".json{work}")))
            {
                left.push(name);
                continue;
            }
            if path.extension().is_none_or(|ext| ext != "json") {
                continue;
            }
            if name == MANIFEST {
                earlier.insert(0, path);
            } else if listed.contains(&name) {
                earlier.push(path);
            } else {
                strangers.push(name);
            }
        }
        // Before the JSON, which a run stopped halfway leaves unlisted; and
        // now, rather than when this run puts its recordings in place, which
        // would fail on them after the whole run.
        if !left.is_empty() {
            left.sort();
            bail!(
                "{} holds files a run left while putting its recordings in place ({}): \
                 see that the rest of it is as it should be, then remove them",
                out.display(),
                left.join(", ")
            );
        }
        if !strangers.is_empty() {
            strangers.sort();
            bail!(
                "{} holds JSON the recorder didn't write ({}): {refused}",
                out.display(),
                strangers.join(", ")
            );
        }
        Ok(Recorder {
            out: out.to_owned(),
            staging: WorkDir::new()?,
            earlier,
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
        fs::write(self.staging.path().join(&file), text)
            .with_context(|| format!("writing {file}"))?;
        println!("recorded {file}");
        self.entries.push(json!({
            "name": name,
            "file": file,
            "signature": signature.to_string(),
            "encoding": encoding,
        }));
        Ok(())
    }

    /// Writes `manifest.json`, what was recorded and with what, and puts this
    /// run's files in `out` in place of the earlier run's. They are copied in
    /// under names that nothing here reads, the earlier run's are set aside,
    /// and only then are this run's moved into place, the manifest last. An
    /// error on the way undoes what was done, so a run that fails here
    /// leaves `out` as it was too.
    ///
    /// Nothing here replaces a file: a file that is already at one of these
    /// names, or turns up at one during the run, is an error like any other.
    pub fn finish(self, program_commit: &str, validator: &str) -> Result<()> {
        let mut files = self
            .entries
            .iter()
            .map(|entry| entry["file"].as_str().context("an entry without its file"))
            .collect::<Result<Vec<_>>>()?;
        files.push(MANIFEST);
        let manifest = json!({
            "about": ABOUT,
            "program_id": raffles_client::ID.to_string(),
            "idl_version": raffles_client::VERSION,
            "program_commit": program_commit,
            "validator": validator,
            "transactions": self.entries,
        });
        let mut text = serde_json::to_string_pretty(&manifest)?;
        text.push('\n');
        fs::write(self.staging.path().join(MANIFEST), text)?;
        fs::create_dir_all(&self.out)
            .with_context(|| format!("creating {}", self.out.display()))?;

        // Each copied in, and where it goes; each set aside, and where it
        // was; and how many of the first are in place.
        let mut incoming = Vec::new();
        let mut aside = Vec::new();
        let mut placed = 0;
        let published = (|| -> Result<()> {
            for file in &files {
                let path = self.out.join(format!("{file}{INCOMING}"));
                copy_new(&self.staging.path().join(file), &path)
                    .with_context(|| format!("copying {file} to {}", path.display()))?;
                incoming.push((path, self.out.join(file)));
            }
            for path in &self.earlier {
                let to = path.with_extension(format!("json{EARLIER}"));
                move_new(path, &to).with_context(|| format!("setting {} aside", path.display()))?;
                aside.push((to, path));
            }
            for (from, to) in &incoming {
                move_new(from, to)
                    .with_context(|| format!("moving {} into place", to.display()))?;
                placed += 1;
            }
            Ok(())
        })();

        if let Err(error) = published {
            // Backwards: this run's out of the way, the earlier run's back.
            let mut failed = Vec::new();
            let mut undo = |done: io::Result<()>, path: &Path| {
                if let Err(e) = done {
                    failed.push(format!("{}: {e}", path.display()));
                }
            };
            for (_, path) in &incoming[..placed] {
                undo(fs::remove_file(path), path);
            }
            for (from, to) in aside.iter().rev() {
                undo(move_new(from, to), to);
            }
            for (path, _) in &incoming[placed..] {
                undo(fs::remove_file(path), path);
            }
            if failed.is_empty() {
                return Err(error);
            }
            return Err(error.context(format!(
                "and {} is not as it was: {}",
                self.out.display(),
                failed.join("; ")
            )));
        }
        for (path, _) in &aside {
            fs::remove_file(path).with_context(|| {
                format!(
                    "the recordings are in place, but {} is left over",
                    path.display()
                )
            })?;
        }
        Ok(())
    }
}

/// The files a manifest of this recorder's lists, or `None` if `text` is not
/// one: a manifest whose `about` isn't the recorder's is someone else's,
/// whatever it lists.
fn listed_files(text: &str) -> Option<BTreeSet<String>> {
    let manifest: Value = serde_json::from_str(text).ok()?;
    if manifest["about"] != ABOUT {
        return None;
    }
    manifest["transactions"]
        .as_array()?
        .iter()
        .map(|entry| entry["file"].as_str().map(str::to_owned))
        .collect()
}

/// Copies `from` to `to`, which must not exist yet.
fn copy_new(from: &Path, to: &Path) -> io::Result<()> {
    let mut source = fs::File::open(from)?;
    let mut target = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(to)?;
    if let Err(e) = io::copy(&mut source, &mut target) {
        // Made here, so it goes.
        let _ = fs::remove_file(to);
        return Err(e);
    }
    Ok(())
}

/// Moves `from` to `to`, which must not exist yet: a second link, then the
/// first goes. `fs::rename` would replace whatever is at `to`.
fn move_new(from: &Path, to: &Path) -> io::Result<()> {
    fs::hard_link(from, to)?;
    if let Err(e) = fs::remove_file(from) {
        let _ = fs::remove_file(to);
        return Err(e);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A manifest of the recorder's that lists `files`.
    fn manifest(files: &[&str]) -> String {
        let transactions: Vec<_> = files.iter().map(|file| json!({ "file": file })).collect();
        json!({ "about": ABOUT, "transactions": transactions }).to_string()
    }

    /// An earlier run's directory: `a.json` and `b.json`, and their manifest.
    fn earlier_run() -> WorkDir {
        let out = WorkDir::new().unwrap();
        fs::write(out.path().join(MANIFEST), manifest(&["a.json", "b.json"])).unwrap();
        fs::write(out.path().join("a.json"), "old").unwrap();
        fs::write(out.path().join("b.json"), "old").unwrap();
        out
    }

    /// Every file in `dir`, with what it holds.
    fn contents(dir: &Path) -> Vec<(String, String)> {
        names(dir)
            .into_iter()
            .map(|name| {
                let text = fs::read_to_string(dir.join(&name)).unwrap_or_default();
                (name, text)
            })
            .collect()
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    fn refusal(out: &Path) -> String {
        match Recorder::new(out) {
            Ok(_) => panic!("{} was taken", out.display()),
            Err(error) => format!("{error:#}"),
        }
    }

    #[test]
    fn a_new_or_empty_directory_is_taken() {
        let dir = WorkDir::new().unwrap();
        assert!(Recorder::new(&dir.path().join("new"))
            .unwrap()
            .earlier
            .is_empty());
        fs::write(dir.path().join("notes.txt"), "").unwrap();
        assert!(Recorder::new(dir.path()).unwrap().earlier.is_empty());
    }

    #[test]
    fn json_the_recorder_did_not_write_is_refused() {
        let dir = WorkDir::new().unwrap();
        fs::write(dir.path().join("notes.json"), "{}").unwrap();
        let error = refusal(dir.path());
        assert!(
            error.contains("holds JSON the recorder didn't write (notes.json)"),
            "{error}"
        );
        // Beside a manifest of the recorder's that doesn't list it, too.
        fs::write(dir.path().join(MANIFEST), manifest(&["a.json"])).unwrap();
        let error = refusal(dir.path());
        assert!(error.contains("(notes.json)"), "{error}");

        // A manifest that isn't the recorder's, even one that lists its
        // files the way the recorder's does.
        let other = WorkDir::new().unwrap();
        fs::write(other.path().join(MANIFEST), r#"{"name": "another tool's"}"#).unwrap();
        let error = refusal(other.path());
        assert!(
            error.contains("is not a manifest this recorder wrote"),
            "{error}"
        );
        let lookalike =
            json!({ "about": "another tool's", "transactions": [{ "file": "a.json" }] });
        fs::write(other.path().join(MANIFEST), lookalike.to_string()).unwrap();
        fs::write(other.path().join("a.json"), "{}").unwrap();
        let error = refusal(other.path());
        assert!(
            error.contains("is not a manifest this recorder wrote"),
            "{error}"
        );
    }

    #[test]
    fn a_finished_run_replaces_the_earlier_one_and_nothing_else() {
        let out = WorkDir::new().unwrap();
        let listed = manifest(&["kept.json", "dropped.json"]);
        fs::write(out.path().join(MANIFEST), listed).unwrap();
        fs::write(out.path().join("kept.json"), "old").unwrap();
        fs::write(out.path().join("dropped.json"), "old").unwrap();
        fs::write(out.path().join("notes.txt"), "mine").unwrap();
        let before = names(out.path());

        let mut recorder = Recorder::new(out.path()).unwrap();
        // What `record_as` leaves behind.
        fs::write(recorder.staging.path().join("kept.json"), "new").unwrap();
        recorder.entries.push(json!({ "file": "kept.json" }));
        assert_eq!(names(out.path()), before);
        let staging = recorder.staging.path().to_owned();
        recorder.finish("commit", "validator").unwrap();

        assert_eq!(names(out.path()), ["kept.json", MANIFEST, "notes.txt"]);
        assert_eq!(
            fs::read_to_string(out.path().join("kept.json")).unwrap(),
            "new"
        );
        assert_eq!(
            fs::read_to_string(out.path().join("notes.txt")).unwrap(),
            "mine"
        );
        let text = fs::read_to_string(out.path().join(MANIFEST)).unwrap();
        assert_eq!(
            listed_files(&text),
            Some(BTreeSet::from(["kept.json".into()]))
        );
        assert!(!staging.exists());
        // The next run takes what this one wrote.
        assert_eq!(Recorder::new(out.path()).unwrap().earlier.len(), 2);
    }

    #[test]
    fn a_copy_that_fails_leaves_the_earlier_run_as_it_was() {
        let out = earlier_run();
        let before = contents(out.path());
        let mut recorder = Recorder::new(out.path()).unwrap();
        fs::write(recorder.staging.path().join("a.json"), "new").unwrap();
        // Listed, and never written.
        recorder.entries.push(json!({ "file": "a.json" }));
        recorder.entries.push(json!({ "file": "lost.json" }));
        let error = format!("{:#}", recorder.finish("commit", "validator").unwrap_err());
        assert!(error.contains("copying lost.json"), "{error}");
        assert_eq!(contents(out.path()), before);
    }

    #[test]
    fn a_file_that_turns_up_where_one_goes_is_kept_and_the_earlier_run_put_back() {
        let out = earlier_run();
        let mut recorder = Recorder::new(out.path()).unwrap();
        for file in ["a.json", "z.json"] {
            fs::write(recorder.staging.path().join(file), "new").unwrap();
            recorder.entries.push(json!({ "file": file }));
        }
        // Someone else's file where `z.json` goes, after the check: `a.json`
        // is in place by the time `z.json` can't be.
        fs::write(out.path().join("z.json"), "theirs").unwrap();
        let before = contents(out.path());
        let error = format!("{:#}", recorder.finish("commit", "validator").unwrap_err());
        assert!(error.contains("moving"), "{error}");
        assert!(!error.contains("is not as it was"), "{error}");
        assert_eq!(contents(out.path()), before);
    }

    #[test]
    fn what_a_run_left_while_putting_its_recordings_in_place_is_refused() {
        for name in ["a.json.incoming", "manifest.json.earlier"] {
            let out = earlier_run();
            fs::write(out.path().join(name), "left").unwrap();
            let before = contents(out.path());
            let error = refusal(out.path());
            assert!(
                error.contains(&format!("putting its recordings in place ({name})")),
                "{error}"
            );
            assert_eq!(contents(out.path()), before, "{name}");
        }
        // Where a run stopped halfway: the manifest set aside, its JSON
        // unlisted.
        let out = earlier_run();
        fs::rename(
            out.path().join(MANIFEST),
            out.path().join("manifest.json.earlier"),
        )
        .unwrap();
        let error = refusal(out.path());
        assert!(error.contains("(manifest.json.earlier)"), "{error}");
    }

    #[test]
    fn files_that_turn_up_at_the_names_it_works_under_are_not_its_own() {
        for name in ["a.json.incoming", "a.json.earlier"] {
            let out = earlier_run();
            let mut recorder = Recorder::new(out.path()).unwrap();
            fs::write(recorder.staging.path().join("a.json"), "new").unwrap();
            recorder.entries.push(json!({ "file": "a.json" }));
            // After the check.
            fs::write(out.path().join(name), "theirs").unwrap();
            let before = contents(out.path());
            let error = format!("{:#}", recorder.finish("commit", "validator").unwrap_err());
            assert!(!error.contains("is not as it was"), "{error}");
            assert_eq!(contents(out.path()), before, "{name}");
        }
    }

    #[test]
    fn the_committed_recordings_are_an_earlier_run() {
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../tests/fixtures");
        let recorder = Recorder::new(&fixtures).unwrap();
        assert_eq!(recorder.earlier[0], fixtures.join(MANIFEST));
        let json = names(&fixtures)
            .iter()
            .filter(|name| name.ends_with(".json"))
            .count();
        assert_eq!(recorder.earlier.len(), json);
    }
}
