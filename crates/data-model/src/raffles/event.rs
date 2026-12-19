//! The program's events as `raffle_events` stores them.
//!
//! One struct per event of the program (raffles-program, `docs/events.md`),
//! with the IDL's field names, so a row reads like the event. The JSON in
//! `raffle_events.data` is the struct, serialized: addresses in base58, byte
//! arrays in lowercase hex, enums by the program's snake_case names, and the
//! integers as numbers (JSON's are exact in `jsonb`).
//!
//! These are not the decoder's types. `indexer-raffles` holds those, and
//! this crate is a leaf that cannot depend on it, so `indexer-raffles` maps
//! its events into these, and the rebuild reads them back out of the log.
//! What either side has no name for (an enum byte a later release adds)
//! never gets here: the mapping refuses the event.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::types::{CancelReason, EscrowKind, PrizeKind, RaffleState, RuleKind};

/// Byte arrays as lowercase hex in JSON.
mod hex {
    use serde::{de::Error, Deserialize, Deserializer, Serializer};

    pub fn encode(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    pub fn decode(text: &str) -> Option<Vec<u8>> {
        if !text.len().is_multiple_of(2) {
            return None;
        }
        (0..text.len())
            .step_by(2)
            .map(|i| {
                let pair = text.get(i..i + 2)?;
                // `from_str_radix` alone would also take "+f" and "FF".
                if !pair.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
                    return None;
                }
                u8::from_str_radix(pair, 16).ok()
            })
            .collect()
    }

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(deserializer)?;
        decode(&text).ok_or_else(|| D::Error::custom("expected lowercase hex"))
    }
}

/// How the program recognises one Piggy collection: a record inside the
/// config and every raffle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MembershipRule {
    pub kind: RuleKind,
    /// The verified creator of a `tm_creator` rule, or the Core collection.
    pub address: String,
    /// A `tm_creator` rule's update authority; the zero address for a Core
    /// rule.
    pub update_authority: String,
    /// The symbol, without its zero padding: empty for a Core rule, and
    /// `None` where the bytes are not text padded with zeros.
    pub symbol: Option<String>,
}

/// `ConfigInitialized` and `ConfigUpdated`, which carry the same fields:
/// every setting as the instruction left it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigSettings {
    pub authority: String,
    pub paused: bool,
    pub membership_rules: [MembershipRule; 3],
    pub entry_cap: u8,
    pub full_gang_bonus: u8,
    pub min_duration: u32,
    pub max_duration: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorityProposed {
    pub authority: String,
    pub pending_authority: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorityAccepted {
    pub old_authority: String,
    pub new_authority: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreatorAdded {
    pub wallet: String,
    /// The label without its zero padding: `None` where the bytes are not
    /// text padded with zeros.
    pub label: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreatorRemoved {
    pub wallet: String,
}

/// `PrizeAllowlisted` and `PrizeDelisted`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrizeEntry {
    pub kind: PrizeKind,
    pub address: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaffleCreated {
    pub raffle: String,
    pub creator: String,
    pub nonce: u64,
    pub created_by_authority: bool,
    pub escrow_kind: EscrowKind,
    pub prize_mint: String,
    pub prize_amount: u64,
    pub allowlist_kind: PrizeKind,
    pub allowlist_address: String,
    /// Unix seconds, cluster time.
    pub start_ts: i64,
    pub end_ts: i64,
    pub draw_fee_lamports: u64,
    pub membership_rules: [MembershipRule; 3],
    pub entry_cap: u8,
    pub full_gang_bonus: u8,
    pub min_duration: u32,
    pub max_duration: u32,
    #[serde(with = "hex")]
    pub rules_hash: Vec<u8>,
    pub rules_uri: String,
    pub title: String,
    pub description: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryRange {
    pub start: u32,
    pub count: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntriesClaimed {
    pub raffle: String,
    pub wallet: String,
    pub range: EntryRange,
    pub bonus_entries: u8,
    pub entries_claimed: u8,
    pub collections_seen: u8,
    pub bonus_awarded: bool,
    pub total_entries: u32,
    pub nfts: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawRequested {
    pub raffle: String,
    pub total_entries: u32,
    /// Unix seconds: the first request's, in every request.
    pub draw_requested_at: i64,
    pub vrf_requests: u32,
    pub vrf_requested_slot: u64,
    #[serde(with = "hex")]
    pub vrf_seed: Vec<u8>,
    pub vrf_request: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WinnerDrawn {
    pub raffle: String,
    pub winner: String,
    pub winner_index: u32,
    pub total_entries: u32,
    /// Unix seconds.
    pub drawn_at: i64,
    pub vrf_request: String,
    #[serde(with = "hex")]
    pub vrf_randomness: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrizeClaimed {
    pub raffle: String,
    pub winner: String,
    pub prize_mint: String,
    pub amount: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrizeReclaimed {
    pub raffle: String,
    pub creator: String,
    pub caller: String,
    /// Settled, or Cancelled for a cancelled raffle's prize.
    pub state: RaffleState,
    pub prize_mint: String,
    pub amount: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaffleCancelled {
    pub raffle: String,
    pub authority: String,
    pub cancel_reason: CancelReason,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryAccountsClosed {
    pub raffle: String,
    pub open_entry_accounts: u32,
    pub wallets: Vec<String>,
    pub nfts: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaffleClosed {
    pub raffle: String,
    pub creator: String,
}

macro_rules! events {
    ($( $(#[$meta:meta])* $name:ident($ty:ty) ),* $(,)?) => {
        /// An event of the program, as the log stores it.
        // As in `indexer-raffles`: `RaffleCreated` is the large one, and
        // boxing it would keep readers from destructuring it.
        #[allow(clippy::large_enum_variant)]
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub enum Event {
            $( $(#[$meta])* $name($ty), )*
        }

        impl Event {
            /// Every event, by its IDL name: `raffle_events.name`'s CHECK.
            pub const NAMES: &'static [&'static str] = &[$(stringify!($name)),*];

            /// The event's IDL name.
            pub fn name(&self) -> &'static str {
                match self {
                    $( Event::$name(_) => stringify!($name), )*
                }
            }

            /// The event's fields, as `raffle_events.data` holds them.
            pub fn data(&self) -> Value {
                let data = match self {
                    $( Event::$name(event) => serde_json::to_value(event), )*
                };
                // Every field is a string, a number, a bool or a list of
                // them: nothing here can fail to serialize.
                data.expect("an event serializes")
            }

            /// The event a `raffle_events` row holds.
            pub fn from_stored(name: &str, data: Value) -> Result<Self, InvalidEvent> {
                let read = |e: serde_json::Error| InvalidEvent(format!("{name}: {e}"));
                match name {
                    $( stringify!($name) => serde_json::from_value(data).map(Event::$name).map_err(read), )*
                    _ => Err(InvalidEvent(format!("no event is called {name}"))),
                }
            }
        }
    };
}

events! {
    ConfigInitialized(ConfigSettings),
    ConfigUpdated(ConfigSettings),
    AuthorityProposed(AuthorityProposed),
    AuthorityAccepted(AuthorityAccepted),
    CreatorAdded(CreatorAdded),
    CreatorRemoved(CreatorRemoved),
    PrizeAllowlisted(PrizeEntry),
    PrizeDelisted(PrizeEntry),
    RaffleCreated(RaffleCreated),
    EntriesClaimed(EntriesClaimed),
    DrawRequested(DrawRequested),
    WinnerDrawn(WinnerDrawn),
    PrizeClaimed(PrizeClaimed),
    PrizeReclaimed(PrizeReclaimed),
    RaffleCancelled(RaffleCancelled),
    EntryAccountsClosed(EntryAccountsClosed),
    RaffleClosed(RaffleClosed),
}

/// An event the log can't hold or fold, and why.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct InvalidEvent(pub String);

impl Event {
    /// The raffle address the event is about: `None` for the config, the
    /// authority and the registries.
    pub fn raffle(&self) -> Option<&str> {
        match self {
            Event::ConfigInitialized(_)
            | Event::ConfigUpdated(_)
            | Event::AuthorityProposed(_)
            | Event::AuthorityAccepted(_)
            | Event::CreatorAdded(_)
            | Event::CreatorRemoved(_)
            | Event::PrizeAllowlisted(_)
            | Event::PrizeDelisted(_) => None,
            Event::RaffleCreated(e) => Some(&e.raffle),
            Event::EntriesClaimed(e) => Some(&e.raffle),
            Event::DrawRequested(e) => Some(&e.raffle),
            Event::WinnerDrawn(e) => Some(&e.raffle),
            Event::PrizeClaimed(e) => Some(&e.raffle),
            Event::PrizeReclaimed(e) => Some(&e.raffle),
            Event::RaffleCancelled(e) => Some(&e.raffle),
            Event::EntryAccountsClosed(e) => Some(&e.raffle),
            Event::RaffleClosed(e) => Some(&e.raffle),
        }
    }

    /// Where the rebuild puts the event among its slot's, whose order is
    /// unknown: a raffle's create before anything else of it, and its close
    /// after. The rest commute, so their order (signature, then index) is
    /// only there to be deterministic.
    pub(crate) fn rank_in_slot(&self) -> u8 {
        match self {
            Event::RaffleCreated(_) => 0,
            Event::RaffleClosed(_) => 2,
            _ => 1,
        }
    }

    /// Checks what the schema would otherwise refuse mid-transaction: every
    /// address is one, every time and every u64 that becomes a `bigint` fits,
    /// and every byte array has its length.
    pub fn validate(&self) -> Result<(), InvalidEvent> {
        let mut check = Check::default();
        match self {
            Event::ConfigInitialized(e) | Event::ConfigUpdated(e) => {
                check.pubkey("authority", &e.authority);
                check.rules(&e.membership_rules);
            }
            Event::AuthorityProposed(e) => {
                check.pubkey("authority", &e.authority);
                check.pubkey("pending_authority", &e.pending_authority);
            }
            Event::AuthorityAccepted(e) => {
                check.pubkey("old_authority", &e.old_authority);
                check.pubkey("new_authority", &e.new_authority);
            }
            Event::CreatorAdded(e) => {
                check.pubkey("wallet", &e.wallet);
                check.text("label", e.label.as_deref());
            }
            Event::CreatorRemoved(e) => check.pubkey("wallet", &e.wallet),
            Event::PrizeAllowlisted(e) | Event::PrizeDelisted(e) => {
                check.pubkey("address", &e.address)
            }
            Event::RaffleCreated(e) => {
                check.pubkey("raffle", &e.raffle);
                check.pubkey("creator", &e.creator);
                check.pubkey("prize_mint", &e.prize_mint);
                check.pubkey("allowlist_address", &e.allowlist_address);
                check.time("start_ts", e.start_ts);
                check.time("end_ts", e.end_ts);
                check.bigint("draw_fee_lamports", e.draw_fee_lamports);
                check.rules(&e.membership_rules);
                check.bytes("rules_hash", &e.rules_hash, 32);
                check.text("rules_uri", Some(&e.rules_uri));
                check.text("title", Some(&e.title));
                check.text("description", Some(&e.description));
            }
            Event::EntriesClaimed(e) => {
                check.pubkey("raffle", &e.raffle);
                check.pubkey("wallet", &e.wallet);
                for nft in &e.nfts {
                    check.pubkey("nfts", nft);
                }
                if e.bonus_entries > e.range.count {
                    check.fail(format!(
                        "bonus_entries {} is more than the range's {}",
                        e.bonus_entries, e.range.count
                    ));
                }
            }
            Event::DrawRequested(e) => {
                check.pubkey("raffle", &e.raffle);
                check.pubkey("vrf_request", &e.vrf_request);
                check.time("draw_requested_at", e.draw_requested_at);
                check.bigint("vrf_requested_slot", e.vrf_requested_slot);
                check.bytes("vrf_seed", &e.vrf_seed, 32);
                if e.vrf_requests == 0 {
                    check.fail("vrf_requests is 0: requests count from 1".into());
                }
            }
            Event::WinnerDrawn(e) => {
                check.pubkey("raffle", &e.raffle);
                check.pubkey("winner", &e.winner);
                check.pubkey("vrf_request", &e.vrf_request);
                check.time("drawn_at", e.drawn_at);
                check.bytes("vrf_randomness", &e.vrf_randomness, 64);
                if e.winner_index >= e.total_entries {
                    check.fail(format!(
                        "winner_index {} is not below total_entries {}",
                        e.winner_index, e.total_entries
                    ));
                }
            }
            Event::PrizeClaimed(e) => {
                check.pubkey("raffle", &e.raffle);
                check.pubkey("winner", &e.winner);
                check.pubkey("prize_mint", &e.prize_mint);
            }
            Event::PrizeReclaimed(e) => {
                check.pubkey("raffle", &e.raffle);
                check.pubkey("creator", &e.creator);
                check.pubkey("caller", &e.caller);
                check.pubkey("prize_mint", &e.prize_mint);
                if !matches!(e.state, RaffleState::Settled | RaffleState::Cancelled) {
                    check.fail(format!("a reclaim leaves a raffle {}", e.state.as_str()));
                }
            }
            Event::RaffleCancelled(e) => {
                check.pubkey("raffle", &e.raffle);
                check.pubkey("authority", &e.authority);
            }
            Event::EntryAccountsClosed(e) => {
                check.pubkey("raffle", &e.raffle);
                for wallet in &e.wallets {
                    check.pubkey("wallets", wallet);
                }
                for nft in &e.nfts {
                    check.pubkey("nfts", nft);
                }
            }
            Event::RaffleClosed(e) => {
                check.pubkey("raffle", &e.raffle);
                check.pubkey("creator", &e.creator);
            }
        }
        match check.0 {
            None => Ok(()),
            Some(problem) => Err(InvalidEvent(format!("{}: {problem}", self.name()))),
        }
    }
}

/// The first problem [`Event::validate`] finds.
#[derive(Default)]
struct Check(Option<String>);

impl Check {
    fn fail(&mut self, problem: String) {
        self.0.get_or_insert(problem);
    }

    fn pubkey(&mut self, field: &str, value: &str) {
        if !is_pubkey(value) {
            self.fail(format!("{field} {value:?} is not an address"));
        }
    }

    fn time(&mut self, field: &str, secs: i64) {
        if to_time(secs).is_none() {
            self.fail(format!("{field} {secs} is not a time"));
        }
    }

    fn bigint(&mut self, field: &str, value: u64) {
        if i64::try_from(value).is_err() {
            self.fail(format!("{field} {value} does not fit a bigint"));
        }
    }

    fn bytes(&mut self, field: &str, value: &[u8], len: usize) {
        if value.len() != len {
            self.fail(format!("{field} has {} bytes, not {len}", value.len()));
        }
    }

    fn rules(&mut self, rules: &[MembershipRule; 3]) {
        for rule in rules {
            self.pubkey("membership_rules.address", &rule.address);
            self.pubkey("membership_rules.update_authority", &rule.update_authority);
            self.text("membership_rules.symbol", rule.symbol.as_deref());
        }
    }

    /// Text Postgres can store: no U+0000, which neither `text` nor `jsonb`
    /// takes, escaped or not.
    fn text(&mut self, field: &str, value: Option<&str>) {
        if value.is_some_and(|text| text.contains('\0')) {
            self.fail(format!(
                "{field} holds a U+0000, which Postgres cannot store"
            ));
        }
    }
}

/// A base58 key of 32 bytes: what the schema's `is_pubkey` admits, and
/// stricter (it decodes).
pub(crate) fn is_pubkey(value: &str) -> bool {
    bs58::decode(value)
        .into_vec()
        .is_ok_and(|bytes| bytes.len() == 32)
}

/// Unix seconds as a time, where they are one.
pub(crate) fn to_time(secs: i64) -> Option<DateTime<Utc>> {
    DateTime::from_timestamp(secs, 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn key(seed: u8) -> String {
        bs58::encode([seed; 32]).into_string()
    }

    fn rule(seed: u8) -> MembershipRule {
        MembershipRule {
            kind: RuleKind::TmCreator,
            address: key(seed),
            update_authority: key(seed + 1),
            symbol: Some("PSG".into()),
        }
    }

    fn created() -> RaffleCreated {
        RaffleCreated {
            raffle: key(1),
            creator: key(2),
            nonce: u64::MAX,
            created_by_authority: false,
            escrow_kind: EscrowKind::Token,
            prize_mint: key(3),
            prize_amount: u64::MAX,
            allowlist_kind: PrizeKind::Mint,
            allowlist_address: key(3),
            start_ts: 1_800_000_000,
            end_ts: 1_800_086_400,
            draw_fee_lamports: 15_515_720,
            membership_rules: [rule(10), rule(20), rule(30)],
            entry_cap: 10,
            full_gang_bonus: 2,
            min_duration: 3_600,
            max_duration: 604_800,
            rules_hash: vec![0xab; 32],
            rules_uri: "ar://rules".into(),
            title: "A raffle".into(),
            description: String::new(),
        }
    }

    #[test]
    fn an_event_round_trips_through_its_stored_form() {
        let event = Event::RaffleCreated(created());
        let data = event.data();
        assert_eq!(data["rules_hash"], json!("ab".repeat(32)));
        assert_eq!(data["escrow_kind"], json!("token"));
        assert_eq!(data["nonce"], json!(u64::MAX), "a u64 stays exact");
        assert_eq!(data["membership_rules"][0]["kind"], json!("tm_creator"));
        assert_eq!(Event::from_stored(event.name(), data).unwrap(), event);
    }

    #[test]
    fn every_name_is_one_the_log_admits() {
        let migration = include_str!("../../migrations/20261217001100_raffles.sql");
        for name in Event::NAMES {
            assert!(migration.contains(&format!("'{name}'")), "{name}");
        }
        assert_eq!(Event::NAMES.len(), 17);
    }

    #[test]
    fn a_stored_form_that_is_not_the_event_is_refused() {
        let mut data = Event::RaffleCreated(created()).data();
        data["rules_hash"] = json!("AB".repeat(32));
        let error = Event::from_stored("RaffleCreated", data).unwrap_err();
        assert!(error.0.contains("lowercase hex"), "{error}");
        assert!(Event::from_stored("RaffleOpened", json!({})).is_err());
    }

    #[test]
    fn validation_names_what_the_schema_would_refuse() {
        assert_eq!(Event::RaffleCreated(created()).validate(), Ok(()));

        let mut short = created();
        short.rules_hash.pop();
        let error = Event::RaffleCreated(short).validate().unwrap_err();
        assert_eq!(error.0, "RaffleCreated: rules_hash has 31 bytes, not 32");

        let mut fee = created();
        fee.draw_fee_lamports = u64::MAX;
        assert!(Event::RaffleCreated(fee).validate().is_err());

        let mut late = created();
        late.end_ts = i64::MAX;
        assert!(Event::RaffleCreated(late).validate().is_err());

        let mut not_a_key = created();
        not_a_key.creator = "not-a-key".into();
        assert!(Event::RaffleCreated(not_a_key).validate().is_err());

        let claim = EntriesClaimed {
            raffle: key(1),
            wallet: key(4),
            range: EntryRange { start: 0, count: 1 },
            bonus_entries: 2,
            entries_claimed: 1,
            collections_seen: 1,
            bonus_awarded: false,
            total_entries: 1,
            nfts: vec![key(5)],
        };
        assert!(Event::EntriesClaimed(claim).validate().is_err());

        let reclaim = PrizeReclaimed {
            raffle: key(1),
            creator: key(2),
            caller: key(2),
            state: RaffleState::Drawn,
            prize_mint: key(3),
            amount: 1,
        };
        assert!(Event::PrizeReclaimed(reclaim).validate().is_err());
    }

    #[test]
    fn text_postgres_cannot_store_is_refused() {
        let mut title = created();
        title.title = "a\0b".into();
        let error = Event::RaffleCreated(title).validate().unwrap_err();
        assert_eq!(
            error.0,
            "RaffleCreated: title holds a U+0000, which Postgres cannot store"
        );
        for field in ["rules_uri", "description"] {
            let mut event = created();
            match field {
                "rules_uri" => event.rules_uri.push('\0'),
                _ => event.description.push('\0'),
            }
            let error = Event::RaffleCreated(event).validate().unwrap_err();
            assert!(error.0.contains(field), "{error}");
        }
        let mut symbol = created();
        symbol.membership_rules[2].symbol = Some("P\0G".into());
        assert!(Event::RaffleCreated(symbol).validate().is_err());
        let settings = |symbol: Option<&str>| {
            let mut rules = created().membership_rules;
            rules[0].symbol = symbol.map(str::to_owned);
            Event::ConfigUpdated(ConfigSettings {
                authority: key(9),
                paused: false,
                membership_rules: rules,
                entry_cap: 5,
                full_gang_bonus: 1,
                min_duration: 60,
                max_duration: 86_400,
            })
        };
        assert!(settings(Some("\0")).validate().is_err());
        let label = |label: Option<&str>| {
            Event::CreatorAdded(CreatorAdded {
                wallet: key(9),
                label: label.map(str::to_owned),
            })
        };
        assert!(label(Some("x\0")).validate().is_err());

        // Ordinary text, empty text and no text at all are fine.
        assert_eq!(settings(None).validate(), Ok(()));
        assert_eq!(settings(Some("PSG")).validate(), Ok(()));
        assert_eq!(label(None).validate(), Ok(()));
        assert_eq!(label(Some("Piggy ✨")).validate(), Ok(()));
        let mut empty = created();
        empty.description = String::new();
        assert_eq!(Event::RaffleCreated(empty).validate(), Ok(()));
    }

    #[test]
    fn hex_is_lowercase_both_ways() {
        assert_eq!(hex::encode(&[0x00, 0xff, 0x1a]), "00ff1a");
        assert_eq!(hex::decode("00ff1a"), Some(vec![0x00, 0xff, 0x1a]));
        assert_eq!(hex::decode("00FF"), None);
        assert_eq!(hex::decode("0"), None);
        assert_eq!(hex::decode("zz"), None);
        assert_eq!(hex::decode("+f"), None);
    }
}
