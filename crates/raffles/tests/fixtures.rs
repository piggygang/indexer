//! The decoder against transactions the program ran (PIG-119).
//!
//! `tests/fixtures` holds the node's `getTransaction` answers for a local
//! validator running the release `Cargo.toml` pins, every instruction of its
//! IDL at least once, written by `recorder/` (see its README) and never by
//! hand. The program's address is the one the recordings carry: their
//! manifest names it, and nothing here does.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use indexer_ingest::decode::{execution, invocations_json, Execution};
use indexer_ingest::{RawPayload, TransactionUpdate};
use indexer_raffles::events::{
    AuthorityAccepted, AuthorityProposed, ConfigInitialized, ConfigUpdated, EntriesClaimed,
    EntryAccountsClosed, PrizeClaimed, PrizeReclaimed, RaffleCreated, WinnerDrawn,
};
use indexer_raffles::instructions::{ClaimEntries, CreateCoreRaffle, CreateRaffle, InitConfig};
use indexer_raffles::{
    padded_text, pda, CancelReason, Decoded, DecodedInstruction, Decoder, EscrowKind, Event,
    Instruction, PrizeKind, Pubkey, RaffleState, RuleKind, SkipReason,
};
use serde_json::{json, Value};

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

fn read_json(name: &str) -> Value {
    let path = dir().join(name);
    let text = fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// One recording: what the manifest says of it, and the node's answer.
struct Recording {
    name: String,
    encoding: String,
    signature: String,
    payload: Value,
}

impl Recording {
    /// The update a transport hands the pipeline, from the answer.
    fn update(&self) -> TransactionUpdate {
        TransactionUpdate {
            filters: Vec::new(),
            slot: self.payload["slot"].as_u64().expect("a slot"),
            signature: self.signature.clone(),
            failed: !self.payload["meta"]["err"].is_null(),
            account_keys: Vec::new(),
            raw: RawPayload::Json(self.payload.clone()),
        }
    }
}

struct Fixtures {
    /// The manifest, read once: the one the recordings were loaded by.
    manifest: Value,
    program_id: Pubkey,
    decoder: Decoder,
    recordings: Vec<Recording>,
}

impl Fixtures {
    fn load() -> Self {
        let manifest = read_json("manifest.json");
        let program_id: Pubkey = manifest["program_id"]
            .as_str()
            .expect("the manifest names the program")
            .parse()
            .expect("a program id");
        let recordings = manifest["transactions"]
            .as_array()
            .expect("the manifest lists the transactions")
            .iter()
            .map(|entry| {
                let text = |key: &str| entry[key].as_str().expect(key).to_owned();
                let payload = read_json(&text("file"));
                // The manifest and the recording are one run's: the
                // signature it lists is the transaction's own.
                assert_eq!(
                    payload["transaction"]["signatures"][0].as_str(),
                    Some(text("signature").as_str()),
                    "{} is not the transaction the manifest lists",
                    text("file")
                );
                Recording {
                    name: text("name"),
                    encoding: text("encoding"),
                    signature: text("signature"),
                    payload,
                }
            })
            .collect();
        Fixtures {
            manifest,
            program_id,
            decoder: Decoder::new(program_id).expect("the pinned IDL"),
            recordings,
        }
    }

    /// The recording `name` in the form the indexer asks for, `jsonParsed`.
    fn get(&self, name: &str) -> &Recording {
        self.recordings
            .iter()
            .find(|r| r.name == name && r.encoding == "jsonParsed")
            .unwrap_or_else(|| panic!("no recording {name}"))
    }

    fn parsed(&self) -> impl Iterator<Item = &Recording> {
        self.recordings
            .iter()
            .filter(|r| r.encoding == "jsonParsed")
    }

    /// `name`, decoded: one instruction of the program and its one event,
    /// as every recording but the failed one has.
    fn one(&self, name: &str) -> (DecodedInstruction, Event) {
        let decoded = self.decoder.decode(&self.get(name).update());
        assert!(decoded.skipped.is_empty(), "{name}: {:?}", decoded.skipped);
        let [instruction] = <[_; 1]>::try_from(decoded.instructions.clone())
            .unwrap_or_else(|all| panic!("{name}: {} instructions", all.len()));
        let [event] = <[_; 1]>::try_from(decoded.events.clone())
            .unwrap_or_else(|all| panic!("{name}: {} events", all.len()));
        assert_eq!(decoded.instruction_of(&event), Some(&instruction), "{name}");
        (instruction, event.event)
    }

    fn pda(&self) -> &Pubkey {
        &self.program_id
    }
}

/// The event each instruction emits once it has succeeded.
fn event_of(instruction: &str) -> &'static str {
    match instruction {
        "init_config" => "ConfigInitialized",
        "update_config" => "ConfigUpdated",
        "set_authority" => "AuthorityProposed",
        "accept_authority" => "AuthorityAccepted",
        "creator_add" => "CreatorAdded",
        "creator_remove" => "CreatorRemoved",
        "allowlist_add" => "PrizeAllowlisted",
        "allowlist_remove" => "PrizeDelisted",
        "create_raffle" | "create_core_raffle" => "RaffleCreated",
        "claim_entries" => "EntriesClaimed",
        "request_draw" => "DrawRequested",
        "fulfill_draw" => "WinnerDrawn",
        "claim_prize" | "claim_core_prize" => "PrizeClaimed",
        "reclaim_prize" | "reclaim_core_prize" => "PrizeReclaimed",
        "cancel_raffle" => "RaffleCancelled",
        "close_entry_accounts" => "EntryAccountsClosed",
        "close_raffle" | "close_core_raffle" => "RaffleClosed",
        other => panic!("no instruction {other}"),
    }
}

/// The instruction a recording is named for: its name up to a `-`.
fn named_for(name: &str) -> &str {
    name.split('-').next().unwrap_or(name)
}

macro_rules! cast {
    ($value:expr, $path:path) => {
        match $value {
            $path(inner) => inner,
            other => panic!("expected {}, got {other:?}", stringify!($path)),
        }
    };
}

/// The commit the lockfile at `path` resolves `raffles-client` to: what
/// follows the `#` of its git source, for a `rev` and a tag alike.
fn locked_commit(path: &Path) -> String {
    let text = fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let lock: toml::Value = toml::from_str(&text).expect("a lockfile");
    let sources: Vec<&str> = lock
        .get("package")
        .and_then(toml::Value::as_array)
        .expect("locked packages")
        .iter()
        .filter(|package| {
            package.get("name").and_then(toml::Value::as_str) == Some("raffles-client")
        })
        .filter_map(|package| package.get("source").and_then(toml::Value::as_str))
        .collect();
    let [source] = sources[..] else {
        panic!(
            "{} locks raffles-client {} times",
            path.display(),
            sources.len()
        )
    };
    let (_, commit) = source
        .rsplit_once('#')
        .unwrap_or_else(|| panic!("{source} names no commit"));
    commit.to_owned()
}

#[test]
fn the_recordings_are_of_the_pinned_release() {
    let fixtures = Fixtures::load();
    // The manifest the recordings were loaded by, so that what is checked
    // here is the set the other tests read.
    let manifest = &fixtures.manifest;
    assert_eq!(manifest["idl_version"], fixtures.decoder.idl().version);
    assert_eq!(manifest["idl_version"], raffles_client::VERSION);
    assert!(!fixtures.recordings.is_empty());
    // The program that ran them is the commit both lockfiles pin, so a pin
    // that moves without a new recording fails here, even when the IDL's
    // version didn't change (the recorder's README).
    let recorded = manifest["program_commit"]
        .as_str()
        .expect("the manifest names the program's commit");
    let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for lockfile in ["../../Cargo.lock", "recorder/Cargo.lock"] {
        let locked = locked_commit(&crate_dir.join(lockfile));
        assert_eq!(
            locked, recorded,
            "{lockfile} pins another commit than the recordings'"
        );
    }
    let files: BTreeSet<String> = fs::read_dir(dir())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|file| file != "manifest.json")
        .collect();
    let listed: BTreeSet<String> = manifest["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["file"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        files, listed,
        "every file is listed, and every listed file is there"
    );
}

#[test]
fn every_instruction_and_event_of_the_idl_decodes_from_a_recording() {
    let fixtures = Fixtures::load();
    let mut instructions = BTreeSet::new();
    let mut events = BTreeSet::new();
    for recording in fixtures.parsed() {
        let decoded = fixtures.decoder.decode(&recording.update());
        assert!(
            decoded.skipped.is_empty(),
            "{}: {:?}",
            recording.name,
            decoded.skipped
        );
        instructions.extend(decoded.instructions.iter().map(|i| i.instruction.name()));
        events.extend(decoded.events.iter().map(|e| e.event.name()));
    }
    let idl = fixtures.decoder.idl();
    let all_instructions: BTreeSet<&str> =
        idl.instructions.iter().map(|i| i.name.as_str()).collect();
    let all_events: BTreeSet<&str> = idl.events.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(instructions, all_instructions);
    assert_eq!(events, all_events);
}

#[test]
fn each_recording_is_the_instruction_it_is_named_for_and_its_event() {
    let fixtures = Fixtures::load();
    for recording in fixtures.parsed() {
        let name = recording.name.as_str();
        if name == "claim_entries-failed" {
            continue;
        }
        let decoded = fixtures.decoder.decode(&recording.update());
        let instructions: Vec<_> = decoded
            .instructions
            .iter()
            .map(|i| i.instruction.name())
            .collect();
        let events: Vec<_> = decoded.events.iter().map(|e| e.event.name()).collect();
        assert_eq!(instructions, [named_for(name)], "{name}");
        assert_eq!(events, [event_of(named_for(name))], "{name}");
        let event = &decoded.events[0];
        assert_eq!((event.index, event.instruction), (0, Some(0)), "{name}");
        // The event is the program invoking itself, one level under the
        // instruction that emitted it.
        let instruction = &decoded.instructions[0];
        assert_eq!(event.position.outer, instruction.position.outer, "{name}");
        assert!(event.position.inner > instruction.position.inner, "{name}");
        // Every account the IDL names is there, or optional and left out.
        let idl = fixtures.decoder.idl();
        let declared = &idl
            .instructions
            .iter()
            .find(|i| i.name == instructions[0])
            .unwrap()
            .accounts;
        assert_eq!(instruction.accounts.named.len(), declared.len(), "{name}");
        for ((named, address), account) in instruction.accounts.named.iter().zip(declared) {
            assert_eq!(*named, account.name, "{name}");
            assert!(
                address.is_some() || account.optional,
                "{name}: {named} is missing"
            );
        }
        assert_eq!(
            instruction.accounts.get("event_authority"),
            Some(pda::event_authority(fixtures.pda()).0)
        );
        assert_eq!(
            instruction.accounts.get("program"),
            Some(fixtures.program_id)
        );
    }
}

/// The signature sweep (PIG-120) takes a reading only from an answer that is
/// all there, every instruction read whole, and stops at one that is not. So
/// every answer a node gave, in either form, has to be one it takes: a check
/// that refused a real answer would stop the sweep at the first transaction.
#[test]
fn every_recording_is_an_answer_that_is_all_there() {
    let fixtures = Fixtures::load();
    assert!(fixtures
        .recordings
        .iter()
        .any(|r| r.encoding != "jsonParsed"));
    for recording in &fixtures.recordings {
        let expected = if recording.payload["meta"]["err"].is_null() {
            Execution::Succeeded
        } else {
            Execution::Failed
        };
        assert_eq!(
            execution(&recording.update()),
            Some(expected),
            "{} ({})",
            recording.name,
            recording.encoding
        );
    }
}

#[test]
fn a_failed_transaction_decodes_to_nothing() {
    let fixtures = Fixtures::load();
    let recording = fixtures.get("claim_entries-failed");
    assert!(
        !recording.payload["meta"]["err"].is_null(),
        "the recording failed"
    );
    // It ran the program: the claim is in its message, and in its logs.
    let program = fixtures.program_id.to_string();
    let named = recording.payload["transaction"]["message"]["instructions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|ix| ix["programId"] == program.as_str());
    assert!(named, "the failed transaction calls the program");

    let update = recording.update();
    assert!(update.failed);
    assert!(fixtures.decoder.decode(&update).is_empty());
    // Also from a transport that doesn't flag it: the payload says.
    let unflagged = TransactionUpdate {
        failed: false,
        ..update
    };
    assert!(fixtures.decoder.decode(&unflagged).is_empty());
    assert!(invocations_json(&recording.payload).is_empty());
}

#[test]
fn the_index_form_decodes_as_the_parsed_form_does() {
    let fixtures = Fixtures::load();
    let mut twins = 0;
    for recording in fixtures.recordings.iter().filter(|r| r.encoding == "json") {
        let parsed = fixtures.get(&recording.name);
        assert_eq!(parsed.signature, recording.signature);
        let decoded = fixtures.decoder.decode(&recording.update());
        assert!(!decoded.is_empty(), "{}", recording.name);
        assert_eq!(
            decoded,
            fixtures.decoder.decode(&parsed.update()),
            "{}",
            recording.name
        );
        twins += 1;
    }
    // A legacy claim, a version-0 claim with a lookup table, and the
    // multisig's execute.
    assert_eq!(twins, 3);
}

#[test]
fn a_websocket_notification_decodes_as_get_transaction_does() {
    let fixtures = Fixtures::load();
    for recording in fixtures.parsed() {
        let payload = &recording.payload;
        let notification = json!({
            "signature": recording.signature,
            "slot": payload["slot"],
            "transaction": {
                "transaction": payload["transaction"],
                "meta": payload["meta"],
                "version": payload["version"],
            },
        });
        let update = TransactionUpdate {
            raw: RawPayload::Json(notification),
            ..recording.update()
        };
        assert_eq!(
            fixtures.decoder.decode(&update),
            fixtures.decoder.decode(&recording.update()),
            "{}",
            recording.name
        );
    }
}

#[test]
fn another_programs_decoder_finds_nothing() {
    let fixtures = Fixtures::load();
    let other = Decoder::new(Pubkey::new([7; 32])).unwrap();
    for recording in fixtures.parsed() {
        assert!(
            other.decode(&recording.update()).is_empty(),
            "{}",
            recording.name
        );
    }
}

#[test]
fn an_instruction_of_a_later_release_is_skipped_and_its_event_still_read() {
    let fixtures = Fixtures::load();
    let recording = fixtures.get("creator_add");
    let program = fixtures.program_id.to_string();
    let mut payload = recording.payload.clone();
    let instructions = payload["transaction"]["message"]["instructions"]
        .as_array_mut()
        .unwrap();
    let ix = instructions
        .iter_mut()
        .find(|ix| ix["programId"] == program.as_str())
        .unwrap();
    let mut data = bs58::decode(ix["data"].as_str().unwrap())
        .into_vec()
        .unwrap();
    data[..8].copy_from_slice(&[0xee; 8]);
    ix["data"] = Value::String(bs58::encode(&data).into_string());
    let update = TransactionUpdate {
        raw: RawPayload::Json(payload),
        ..recording.update()
    };

    let decoded = fixtures.decoder.decode(&update);
    assert!(decoded.instructions.is_empty());
    assert_eq!(decoded.skipped.len(), 1);
    assert_eq!(
        decoded.skipped[0].reason,
        SkipReason::UnknownInstruction {
            discriminator: vec![0xee; 8]
        }
    );
    let [event] = decoded.events.as_slice() else {
        panic!("{:?}", decoded.events)
    };
    assert_eq!(event.event.name(), "CreatorAdded");
    assert_eq!(event.instruction, None);
}

#[test]
fn the_config_and_its_authority() {
    let fixtures = Fixtures::load();
    let program = fixtures.pda();

    let (ix, event) = fixtures.one("init_config");
    let InitConfig { settings } = cast!(ix.instruction, Instruction::InitConfig);
    let ConfigInitialized {
        authority,
        paused,
        membership_rules,
        entry_cap,
        full_gang_bonus,
        min_duration,
        max_duration,
    } = cast!(event, Event::ConfigInitialized);
    assert_eq!(ix.accounts.get("authority"), Some(authority));
    assert_eq!(ix.accounts.get("config"), Some(pda::config(program).0));
    assert_eq!(
        (
            paused,
            membership_rules.clone(),
            entry_cap,
            full_gang_bonus,
            min_duration,
            max_duration
        ),
        (
            settings.paused,
            settings.membership_rules.clone(),
            settings.entry_cap,
            settings.full_gang_bonus,
            settings.min_duration,
            settings.max_duration
        )
    );
    let kinds: Vec<_> = membership_rules.iter().map(|rule| rule.kind).collect();
    assert_eq!(
        kinds,
        [
            RuleKind::TmCreator,
            RuleKind::TmCreator,
            RuleKind::CoreCollection
        ]
    );
    let symbols: Vec<_> = membership_rules
        .iter()
        .map(|rule| padded_text(&rule.symbol))
        .collect();
    assert_eq!(symbols, [Some("PSG"), Some("PGG"), Some("")]);

    let (ix, event) = fixtures.one("update_config");
    let update = cast!(ix.instruction, Instruction::UpdateConfig).update;
    let updated: ConfigUpdated = cast!(event, Event::ConfigUpdated);
    assert_eq!(
        (
            update.entry_cap,
            update.full_gang_bonus,
            update.max_duration
        ),
        (Some(8), Some(2), Some(3_600))
    );
    assert_eq!(
        (
            update.paused,
            update.membership_rules.as_ref(),
            update.min_duration
        ),
        (None, None, None)
    );
    // The event is the settings after the update, whole.
    assert_eq!(
        (
            updated.entry_cap,
            updated.full_gang_bonus,
            updated.max_duration
        ),
        (8, 2, 3_600)
    );
    assert_eq!(
        (updated.paused, updated.min_duration),
        (paused, min_duration)
    );
    assert_eq!(updated.membership_rules, membership_rules);
    assert_eq!(updated.authority, authority);

    let (ix, event) = fixtures.one("set_authority");
    let new_authority = cast!(ix.instruction, Instruction::SetAuthority).new_authority;
    let proposed: AuthorityProposed = cast!(event, Event::AuthorityProposed);
    assert_eq!(
        (proposed.authority, proposed.pending_authority),
        (authority, new_authority)
    );

    // The multisig's vault accepts, and pauses the program: the program runs
    // under the multisig's execute, and its event one level further down.
    for name in ["accept_authority-squads", "update_config-squads"] {
        let (ix, _) = fixtures.one(name);
        assert!(
            ix.position.inner.is_some(),
            "{name} runs as an inner instruction"
        );
        assert_eq!(ix.stack_height, Some(2), "{name}");
        let decoded = fixtures.decoder.decode(&fixtures.get(name).update());
        let event = &decoded.events[0];
        assert!(event.position.inner > ix.position.inner, "{name}");
    }
    let (ix, event) = fixtures.one("accept_authority-squads");
    let accepted: AuthorityAccepted = cast!(event, Event::AuthorityAccepted);
    assert_eq!(
        (accepted.old_authority, accepted.new_authority),
        (authority, new_authority)
    );
    assert_eq!(ix.accounts.get("new_authority"), Some(new_authority));
    let (_, event) = fixtures.one("update_config-squads");
    let paused: ConfigUpdated = cast!(event, Event::ConfigUpdated);
    assert!(paused.paused);
    assert_eq!(paused.authority, new_authority);
}

#[test]
fn the_registries() {
    let fixtures = Fixtures::load();
    let program = fixtures.pda();

    let (ix, event) = fixtures.one("creator_add");
    let args = cast!(ix.instruction, Instruction::CreatorAdd);
    let added = cast!(event, Event::CreatorAdded);
    assert_eq!((added.wallet, added.label), (args.wallet, args.label));
    assert_eq!(padded_text(&added.label), Some("Recorder creator"));
    assert_eq!(
        ix.accounts.get("creator_entry"),
        Some(pda::creator_entry(program, &args.wallet).0)
    );

    let (ix, event) = fixtures.one("creator_remove");
    let wallet = cast!(ix.instruction, Instruction::CreatorRemove).wallet;
    assert_eq!(cast!(event, Event::CreatorRemoved).wallet, wallet);
    assert_eq!(
        ix.accounts.get("creator_entry"),
        Some(pda::creator_entry(program, &wallet).0)
    );

    for (name, kind) in [
        ("allowlist_add-mint", PrizeKind::Mint),
        ("allowlist_add-core_collection", PrizeKind::CoreCollection),
    ] {
        let (ix, event) = fixtures.one(name);
        let args = cast!(ix.instruction, Instruction::AllowlistAdd);
        let allowlisted = cast!(event, Event::PrizeAllowlisted);
        assert_eq!(
            (args.kind, allowlisted.kind, allowlisted.address),
            (kind, kind, args.address),
            "{name}"
        );
        assert_eq!(ix.accounts.get("prize"), Some(args.address), "{name}");
        assert_eq!(
            ix.accounts.get("prize_entry"),
            Some(pda::prize_entry(program, kind, &args.address).0)
        );
    }

    let (ix, event) = fixtures.one("allowlist_remove");
    let args = cast!(ix.instruction, Instruction::AllowlistRemove);
    let delisted = cast!(event, Event::PrizeDelisted);
    assert_eq!(
        (delisted.kind, delisted.address),
        (PrizeKind::Mint, args.address)
    );
    assert_eq!(
        ix.accounts.get("prize_entry"),
        Some(pda::prize_entry(program, args.kind, &args.address).0)
    );
}

#[test]
fn a_raffle_from_create_to_close() {
    let fixtures = Fixtures::load();
    let program = fixtures.pda();

    // The token raffle a registered creator makes.
    let (ix, event) = fixtures.one("create_raffle");
    let CreateRaffle {
        nonce,
        prize_amount,
        terms,
    } = cast!(ix.instruction, Instruction::CreateRaffle);
    let created: RaffleCreated = cast!(event, Event::RaffleCreated);
    let creator = ix.accounts.get("creator").unwrap();
    let raffle = pda::raffle(program, &creator, nonce).0;
    assert_eq!(
        (created.raffle, created.creator, created.nonce),
        (raffle, creator, nonce)
    );
    assert_eq!(ix.accounts.get("raffle"), Some(raffle));
    assert_eq!(
        ix.accounts.get("vault"),
        Some(pda::vault(program, &raffle).0)
    );
    assert_eq!(
        ix.accounts.get("creator_entry"),
        Some(pda::creator_entry(program, &creator).0)
    );
    assert_eq!(
        ix.accounts.get("prize_metadata"),
        None,
        "an optional account left out"
    );
    assert!(!created.created_by_authority);
    assert_eq!(
        (created.escrow_kind, created.allowlist_kind),
        (EscrowKind::Token, PrizeKind::Mint)
    );
    assert_eq!(Some(created.prize_mint), ix.accounts.get("prize_mint"));
    assert_eq!(created.allowlist_address, created.prize_mint);
    assert_eq!(
        (created.prize_amount, created.end_ts),
        (prize_amount, terms.end_ts)
    );
    assert_eq!(
        (
            &created.title,
            &created.description,
            &created.rules_uri,
            created.rules_hash
        ),
        (
            &terms.title,
            &terms.description,
            &terms.rules_uri,
            terms.rules_hash
        )
    );
    assert_eq!(
        (created.entry_cap, created.full_gang_bonus),
        (terms.entry_cap, terms.full_gang_bonus)
    );
    assert!(created.start_ts < created.end_ts);

    // Its claims: the Full Gang, one of each rule, then another wallet's pig.
    let (ix, event) = fixtures.one("claim_entries-full_gang");
    let ClaimEntries { rule_indexes } = cast!(ix.instruction, Instruction::ClaimEntries);
    let claimed: EntriesClaimed = cast!(event, Event::EntriesClaimed);
    let wallet = ix.accounts.get("wallet").unwrap();
    assert_eq!(rule_indexes, [0, 1, 2]);
    assert_eq!((claimed.raffle, claimed.wallet), (raffle, wallet));
    assert_eq!(
        ix.accounts.get("entry_position"),
        Some(pda::entry_position(program, &raffle, &wallet).0)
    );
    assert_eq!(claimed.nfts.len(), 3);
    assert_eq!(
        (claimed.collections_seen, claimed.bonus_awarded),
        (0b111, true)
    );
    assert_eq!(claimed.bonus_entries, terms.full_gang_bonus);
    assert_eq!(
        (claimed.range.start, claimed.range.count),
        (0, 3 + terms.full_gang_bonus)
    );
    assert_eq!(claimed.total_entries, u32::from(claimed.range.count));
    // After the named accounts, each NFT's: a token account and metadata for
    // a Token Metadata NFT, the asset for a Core one, and then its receipt.
    let receipts: Vec<_> = claimed
        .nfts
        .iter()
        .map(|nft| pda::entry_receipt(program, &raffle, nft).0)
        .collect();
    let remaining = &ix.accounts.remaining;
    assert_eq!(remaining.len(), 3 + 3 + 2);
    assert_eq!([remaining[2], remaining[5], remaining[7]], receipts[..]);
    assert_eq!(
        remaining[6], claimed.nfts[2],
        "the Core asset is its own account"
    );
    let full_gang_total = claimed.total_entries;

    let (ix, event) = fixtures.one("claim_entries");
    let claimed: EntriesClaimed = cast!(event, Event::EntriesClaimed);
    assert_eq!(
        cast!(ix.instruction, Instruction::ClaimEntries).rule_indexes,
        [0]
    );
    assert_eq!((claimed.bonus_awarded, claimed.bonus_entries), (false, 0));
    assert_eq!(
        (claimed.range.start, claimed.range.count),
        (full_gang_total, 1)
    );
    assert_eq!(claimed.total_entries, full_gang_total + 1);
    let total_entries = claimed.total_entries;

    // The draw: the request, and the answer's winner.
    let (ix, event) = fixtures.one("request_draw");
    let slot = cast!(ix.instruction, Instruction::RequestDraw).slot;
    let requested = cast!(event, Event::DrawRequested);
    assert_eq!(
        (
            requested.raffle,
            requested.total_entries,
            requested.vrf_requests
        ),
        (raffle, total_entries, 1)
    );
    // The slot the request ran in, which the retry timeout counts from; the
    // argument names an earlier one, whose hash the seed mixes in.
    let ran_in = fixtures.get("request_draw").payload["slot"]
        .as_u64()
        .unwrap();
    assert_eq!(requested.vrf_requested_slot, ran_in);
    assert!(slot < ran_in);
    assert_eq!(ix.accounts.get("vrf_request"), Some(requested.vrf_request));
    assert_eq!(
        ix.accounts.get("vrf_previous_request"),
        None,
        "the first request has none"
    );

    let (ix, event) = fixtures.one("fulfill_draw");
    let drawn: WinnerDrawn = cast!(event, Event::WinnerDrawn);
    assert_eq!(
        (drawn.raffle, drawn.vrf_request, drawn.total_entries),
        (raffle, requested.vrf_request, total_entries)
    );
    assert_eq!(
        ix.accounts.get("entry_position"),
        Some(pda::entry_position(program, &raffle, &drawn.winner).0)
    );
    let first = u64::from_le_bytes(drawn.vrf_randomness[..8].try_into().unwrap());
    assert_eq!(
        u64::from(drawn.winner_index),
        first % u64::from(total_entries)
    );

    // The prize to the winner, the entry accounts closed, the raffle closed.
    let (_, event) = fixtures.one("claim_prize");
    let prize: PrizeClaimed = cast!(event, Event::PrizeClaimed);
    assert_eq!(
        (prize.raffle, prize.winner, prize.prize_mint),
        (raffle, drawn.winner, created.prize_mint)
    );
    assert_eq!(prize.amount, prize_amount);

    let (ix, event) = fixtures.one("close_entry_accounts");
    let closed: EntryAccountsClosed = cast!(event, Event::EntryAccountsClosed);
    assert_eq!((closed.raffle, closed.open_entry_accounts), (raffle, 0));
    assert_eq!(closed.wallets.len(), 2);
    assert_eq!(closed.nfts.len(), 4);
    // Each entry account with the wallet its rent goes back to.
    assert_eq!(ix.accounts.remaining.len(), 2 * (2 + 4));

    let (ix, event) = fixtures.one("close_raffle");
    let closed = cast!(event, Event::RaffleClosed);
    assert_eq!((closed.raffle, closed.creator), (raffle, creator));
    assert_eq!(
        ix.accounts.get("vault"),
        Some(pda::vault(program, &raffle).0)
    );
}

#[test]
fn a_core_raffle_the_authority_makes() {
    let fixtures = Fixtures::load();
    let program = fixtures.pda();

    let (ix, event) = fixtures.one("create_core_raffle-by_authority");
    let CreateCoreRaffle { nonce, .. } = cast!(ix.instruction, Instruction::CreateCoreRaffle);
    let created: RaffleCreated = cast!(event, Event::RaffleCreated);
    let creator = ix.accounts.get("creator").unwrap();
    assert!(created.created_by_authority);
    assert_eq!(
        ix.accounts.get("creator_entry"),
        None,
        "the authority needs no entry"
    );
    assert_eq!(created.raffle, pda::raffle(program, &creator, nonce).0);
    assert_eq!(
        (created.escrow_kind, created.allowlist_kind),
        (EscrowKind::Core, PrizeKind::CoreCollection)
    );
    assert_eq!(created.prize_amount, 1);
    assert_eq!(Some(created.prize_mint), ix.accounts.get("prize_asset"));
    assert_eq!(
        Some(created.allowlist_address),
        ix.accounts.get("prize_collection")
    );

    // A claim in a version-0 transaction, its accounts from a lookup table.
    let recording = fixtures.get("claim_entries-v0");
    assert_eq!(recording.payload["version"], 0);
    let lookups = recording.payload["transaction"]["message"]["addressTableLookups"]
        .as_array()
        .unwrap();
    assert!(!lookups.is_empty());
    let (ix, event) = fixtures.one("claim_entries-v0");
    let claimed = cast!(event, Event::EntriesClaimed);
    assert_eq!(claimed.raffle, created.raffle);
    assert_eq!(ix.accounts.get("raffle"), Some(created.raffle));
    assert_eq!(
        ix.accounts.remaining.last(),
        Some(&pda::entry_receipt(program, &created.raffle, &claimed.nfts[0]).0)
    );

    let (ix, event) = fixtures.one("claim_core_prize");
    let prize = cast!(event, Event::PrizeClaimed);
    assert_eq!(
        (prize.raffle, prize.prize_mint, prize.amount),
        (created.raffle, created.prize_mint, 1)
    );
    assert_eq!(
        ix.accounts.get("prize_collection"),
        Some(created.allowlist_address)
    );

    let (_, event) = fixtures.one("close_core_raffle");
    let closed = cast!(event, Event::RaffleClosed);
    assert_eq!((closed.raffle, closed.creator), (created.raffle, creator));
}

#[test]
fn raffles_that_end_without_a_draw() {
    let fixtures = Fixtures::load();

    // Cancelled by the authority before its end: the prize goes back.
    let (_, event) = fixtures.one("create_core_raffle");
    let created = cast!(event, Event::RaffleCreated);
    let (ix, event) = fixtures.one("cancel_raffle");
    let cancelled = cast!(event, Event::RaffleCancelled);
    assert_eq!(
        cast!(ix.instruction, Instruction::CancelRaffle).reason,
        CancelReason::PrizeDefect
    );
    assert_eq!(
        (cancelled.raffle, cancelled.cancel_reason),
        (created.raffle, CancelReason::PrizeDefect)
    );
    assert_eq!(
        ix.accounts.get("vrf_request"),
        None,
        "a cancel before the draw names no request"
    );

    let (ix, event) = fixtures.one("reclaim_core_prize");
    let reclaimed: PrizeReclaimed = cast!(event, Event::PrizeReclaimed);
    assert_eq!(
        (reclaimed.raffle, reclaimed.creator),
        (created.raffle, created.creator)
    );
    assert_eq!(
        (reclaimed.state, reclaimed.amount),
        (RaffleState::Cancelled, 1)
    );
    assert_eq!(Some(reclaimed.caller), ix.accounts.get("caller"));
    assert_ne!(reclaimed.caller, reclaimed.creator, "anyone may ask");
    let (_, event) = fixtures.one("close_core_raffle-cancelled");
    assert_eq!(cast!(event, Event::RaffleClosed).raffle, created.raffle);

    // Ended without an entry: the prize goes back, and the raffle settles.
    let (_, event) = fixtures.one("reclaim_prize");
    let reclaimed: PrizeReclaimed = cast!(event, Event::PrizeReclaimed);
    assert_eq!(
        (reclaimed.state, reclaimed.amount),
        (RaffleState::Settled, 500_000)
    );
    assert_eq!(reclaimed.caller, reclaimed.creator);
    let (_, event) = fixtures.one("close_raffle-unentered");
    assert_eq!(cast!(event, Event::RaffleClosed).raffle, reclaimed.raffle);
}

#[test]
fn an_event_is_the_one_its_instruction_reports_in_the_logs() {
    // Anchor logs each instruction's name; the decoder's agrees with it.
    let fixtures = Fixtures::load();
    for recording in fixtures.parsed() {
        let decoded: Decoded = fixtures.decoder.decode(&recording.update());
        let logs: Vec<&str> = recording.payload["meta"]["logMessages"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        for instruction in &decoded.instructions {
            let camel: String = instruction
                .instruction
                .name()
                .split('_')
                .map(|word| word[..1].to_uppercase() + &word[1..])
                .collect();
            let line = format!("Program log: Instruction: {camel}");
            assert!(
                logs.contains(&line.as_str()),
                "{}: no {line:?}",
                recording.name
            );
        }
    }
}
