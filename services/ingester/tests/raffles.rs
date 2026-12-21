//! The raffles program through the live pipeline (PIG-149): its transactions,
//! in the shape either lane hands over, become the raffles projection's rows.
//!
//! No network. The WebSocket's notification carries no block time, so its
//! tests seed the cache as `getBlockTime` would; the webhook lane's
//! `getTransaction` answer carries its own, and its tests seed nothing. Every
//! address is a synthetic base58 key and the program's bytes are written from
//! the pinned IDL here (CLAUDE.md: `crates/raffles/tests/fixtures/` are an
//! input to that crate's tests alone).
//!
//! And the signature sweep (PIG-120), at the end: what the lanes dropped or
//! misread, mended from a finalized chain that a loopback node serves.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeZone, Utc};
use indexer_config::{
    Cluster, IngestConfig, RafflesConfig, RarityConfig, ReconcileConfig, Transport,
};
use indexer_das::DasClient;
use indexer_data_model::raffles::sweep as sweep_state;
use indexer_data_model::raffles_program::RafflesProgram;
use indexer_data_model::webhook_inbox::{self, Delivery};
use indexer_data_model::PgPool;
use indexer_ingest::decode::DecodeContext;
use indexer_ingest::{IngestEvent, IngestSource, MockSource, RawPayload, TransactionUpdate};
use indexer_ingester::consumer::{Consumer, Lane};
use indexer_ingester::inbox::WebhookInbox;
use indexer_ingester::pipeline::{Pipeline, RafflesOutcome};
use indexer_ingester::raffles::sweep::{self, Report};
use indexer_ingester::raffles::{self, Drained, Raffles};
use indexer_ingester::schedule::{self, Cadence};
use indexer_ingester::spec;
use indexer_raffles::idl::{Idl, IdlField, IdlFields, IdlType, IdlTypeDef, EVENT_TAG};
use indexer_raffles::{pda, Pubkey};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

fn pk(seed: u8) -> String {
    bs58::encode([seed; 32]).into_string()
}

fn sig(seed: u8) -> String {
    bs58::encode([seed; 64]).into_string()
}

/// The program these tests follow, and one they don't.
const PROGRAM: u8 = 77;
const OTHER_PROGRAM: u8 = 78;
const RAFFLE: u8 = 1;
const CREATOR: u8 = 2;
/// The prize, a Token Metadata NFT: its mint is the asset's address.
const PRIZE: u8 = 3;
/// The raffle's vault, which owns the escrow the prize moves into.
const VAULT: u8 = 4;
const WALLET: u8 = 20;
const CREATOR_TOKEN: u8 = 80;
const ESCROW: u8 = 81;
const TOKEN_PROGRAM: u8 = 90;

const T0: i64 = 1_800_000_000;
const SLOT: u64 = 450_000_000;

/// A slot's block time: one second per slot from `T0`.
fn at(slot: u64) -> DateTime<Utc> {
    Utc.timestamp_opt(T0 + (slot - SLOT) as i64, 0).unwrap()
}

fn program() -> Pubkey {
    pk(PROGRAM).parse().unwrap()
}

fn event_authority() -> String {
    pda::event_authority(&program()).0.to_string()
}

fn follower(program: u8) -> Raffles {
    Raffles::new(RafflesProgram {
        program_id: pk(program),
        deploy_slot: 1,
    })
    .unwrap()
}

/// A pipeline whose DAS endpoint is unroutable and tries once, so a block
/// time it would have to ask for is one it does not get.
fn pipeline(pool: &PgPool, source: &'static str, raffles: Option<Raffles>) -> Pipeline {
    let das = DasClient::with_endpoint("http://127.0.0.1:1", "")
        .unwrap()
        .with_max_attempts(1);
    Pipeline::new(pool.clone(), das, DecodeContext::default(), source).with_raffles(raffles)
}

// ---------------------------------------------------------------------------
// The program's bytes, from the pinned IDL
// ---------------------------------------------------------------------------

/// Borsh, as the IDL lays a value out: for the types these tests write.
fn encode(idl: &Idl, ty: &IdlType, value: &Value, out: &mut Vec<u8>) {
    let int = |value: &Value| {
        value
            .as_u64()
            .unwrap_or_else(|| panic!("{value} is no u64"))
    };
    match ty {
        IdlType::Bool => out.push(u8::from(value.as_bool().unwrap())),
        IdlType::U8 => out.push(u8::try_from(int(value)).unwrap()),
        IdlType::U32 => out.extend(u32::try_from(int(value)).unwrap().to_le_bytes()),
        IdlType::U64 => out.extend(int(value).to_le_bytes()),
        IdlType::I64 => out.extend(value.as_i64().unwrap().to_le_bytes()),
        IdlType::Pubkey => {
            let key = bs58::decode(value.as_str().unwrap()).into_vec().unwrap();
            assert_eq!(key.len(), 32, "{value} is no address");
            out.extend(key);
        }
        IdlType::String => {
            let text = value.as_str().unwrap();
            out.extend(u32::try_from(text.len()).unwrap().to_le_bytes());
            out.extend(text.as_bytes());
        }
        IdlType::Bytes => {
            let bytes = value.as_array().unwrap();
            out.extend(u32::try_from(bytes.len()).unwrap().to_le_bytes());
            for byte in bytes {
                encode(idl, &IdlType::U8, byte, out);
            }
        }
        IdlType::Vec(item) => {
            let items = value.as_array().unwrap();
            out.extend(u32::try_from(items.len()).unwrap().to_le_bytes());
            for value in items {
                encode(idl, item, value, out);
            }
        }
        IdlType::Array(item, len) => {
            let items = value.as_array().unwrap();
            assert_eq!(items.len(), *len, "{value} is not {len} long");
            for value in items {
                encode(idl, item, value, out);
            }
        }
        IdlType::Defined(name) => match &idl.types[name] {
            IdlTypeDef::Struct(IdlFields::Named(fields)) => encode_fields(idl, fields, value, out),
            other => panic!("{name}: {other:?} is not written by these tests"),
        },
        other => panic!("{other:?} is not written by these tests"),
    }
}

/// Every field the IDL names, in its order, and no other.
fn encode_fields(idl: &Idl, fields: &[IdlField], value: &Value, out: &mut Vec<u8>) {
    let object = value.as_object().unwrap();
    assert_eq!(
        object.len(),
        fields.len(),
        "{value} is not the IDL's {} field(s)",
        fields.len()
    );
    for field in fields {
        let value = object
            .get(&field.name)
            .unwrap_or_else(|| panic!("no {} in {value}", field.name));
        encode(idl, &field.ty, value, out);
    }
}

/// An event's data, as `emit_cpi!` hands it to the program.
fn event(name: &str, fields: Value) -> Vec<u8> {
    let idl = Idl::pinned().unwrap();
    let event = idl.events.iter().find(|e| e.name == name).unwrap();
    let mut data = [&EVENT_TAG[..], &event.discriminator].concat();
    encode_fields(idl, idl.event_fields(name).unwrap(), &fields, &mut data);
    data
}

/// An instruction of the program: its data, and its accounts in the IDL's
/// order — the named ones these tests care about, a synthetic key for the
/// rest.
fn instruction(name: &str, args: Value) -> (Vec<String>, Vec<u8>) {
    let idl = Idl::pinned().unwrap();
    let ix = idl.instructions.iter().find(|ix| ix.name == name).unwrap();
    let named = [
        ("raffle", pk(RAFFLE)),
        ("creator", pk(CREATOR)),
        ("prize_mint", pk(PRIZE)),
        ("vault", pk(VAULT)),
        ("wallet", pk(WALLET)),
        ("creator_token", pk(CREATOR_TOKEN)),
        ("escrow", pk(ESCROW)),
        ("token_program", pk(TOKEN_PROGRAM)),
        ("event_authority", event_authority()),
        ("program", pk(PROGRAM)),
    ];
    let accounts = ix
        .accounts
        .iter()
        .enumerate()
        .map(|(i, account)| {
            named
                .iter()
                .find(|(n, _)| *n == account.name)
                .map_or_else(|| pk(100 + i as u8), |(_, key)| key.clone())
        })
        .collect();
    let mut data = ix.discriminator.clone();
    encode_fields(idl, &ix.args, &args, &mut data);
    (accounts, data)
}

fn rule(seed: u8) -> Value {
    json!({"kind": 0, "address": pk(seed), "update_authority": pk(seed + 1), "symbol": vec![0_u8; 10]})
}

// ---------------------------------------------------------------------------
// Transactions
// ---------------------------------------------------------------------------

/// One of the program's instructions, the event it emitted, and whatever
/// else ran under it.
struct Tx {
    signature: String,
    slot: u64,
    program: String,
    accounts: Vec<String>,
    data: Vec<u8>,
    /// Inner instructions before the event, already in their JSON form.
    inner: Vec<Value>,
    event: Vec<u8>,
    pre: Vec<(u8, u8)>,
    post: Vec<(u8, u8)>,
}

impl Tx {
    fn new(seed: u8, slot: u64, (accounts, data): (Vec<String>, Vec<u8>), event: Vec<u8>) -> Self {
        Self {
            signature: sig(seed),
            slot,
            program: pk(PROGRAM),
            accounts,
            data,
            inner: Vec::new(),
            event,
            pre: Vec::new(),
            post: Vec::new(),
        }
    }

    /// The prize moving from the creator into the raffle's escrow inside the
    /// create, as the token program does it.
    fn escrowing_the_prize(mut self) -> Self {
        self.inner.push(json!({
            "program": "spl-token",
            "programId": pk(TOKEN_PROGRAM),
            "parsed": {"type": "transferChecked", "info": {
                "source": pk(CREATOR_TOKEN), "destination": pk(ESCROW), "mint": pk(PRIZE),
                "authority": pk(CREATOR),
            }},
            "stackHeight": 2,
        }));
        self.pre.push((CREATOR_TOKEN, CREATOR));
        self.post.push((ESCROW, VAULT));
        self
    }

    fn keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = Vec::new();
        for key in self.accounts.iter().cloned().chain([self.program.clone()]) {
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
        keys
    }

    fn message_and_meta(&self) -> (Value, Value) {
        let keys = self.keys();
        let index = |seed: u8| keys.iter().position(|k| *k == pk(seed)).unwrap();
        let balance = |&(account, owner): &(u8, u8)| {
            json!({
                "accountIndex": index(account), "mint": pk(PRIZE), "owner": pk(owner),
                "uiTokenAmount": {"amount": "1", "decimals": 0},
            })
        };
        let mut inner = self.inner.clone();
        inner.push(json!({
            "programId": self.program,
            "accounts": [event_authority()],
            "data": bs58::encode(&self.event).into_string(),
            "stackHeight": 2,
        }));
        let message = json!({
            "accountKeys": keys.iter().map(|k| json!({"pubkey": k})).collect::<Vec<_>>(),
            "instructions": [{
                "programId": self.program,
                "accounts": self.accounts,
                "data": bs58::encode(&self.data).into_string(),
                "stackHeight": 1,
            }],
        });
        let meta = json!({
            "err": null,
            "preTokenBalances": self.pre.iter().map(balance).collect::<Vec<_>>(),
            "postTokenBalances": self.post.iter().map(balance).collect::<Vec<_>>(),
            "innerInstructions": [{"index": 0, "instructions": inner}],
        });
        (message, meta)
    }

    /// One more event, emitted before the one the transaction was made with.
    fn emitting_first(mut self, event: Vec<u8>) -> Self {
        self.inner.insert(
            0,
            json!({
                "programId": self.program,
                "accounts": [event_authority()],
                "data": bs58::encode(&event).into_string(),
                "stackHeight": 2,
            }),
        );
        self
    }

    /// As the WebSocket lane delivers it: the notification, which carries no
    /// block time, from the raffles filter.
    fn notification(&self) -> TransactionUpdate {
        let (message, meta) = self.message_and_meta();
        TransactionUpdate {
            filters: vec![spec::RAFFLES.into()],
            slot: self.slot,
            signature: self.signature.clone(),
            failed: false,
            account_keys: self.keys(),
            raw: RawPayload::Json(json!({
                "signature": self.signature,
                "slot": self.slot,
                "transaction": {"transaction": {"message": message}, "meta": meta},
            })),
        }
    }

    /// `getTransaction`'s answer, which carries the block time.
    fn answer(&self) -> Value {
        let (message, meta) = self.message_and_meta();
        json!({
            "slot": self.slot,
            "blockTime": at(self.slot).timestamp(),
            "transaction": {"signatures": [self.signature], "message": message},
            "meta": meta,
        })
    }

    /// As the webhook lane hands it over: that answer, and no filter.
    fn fetched(&self) -> TransactionUpdate {
        TransactionUpdate {
            filters: Vec::new(),
            slot: self.slot,
            signature: self.signature.clone(),
            failed: false,
            account_keys: Vec::new(),
            raw: RawPayload::Json(self.answer()),
        }
    }
}

fn create(slot: u64) -> Tx {
    let rules_hash = vec![0xab_u8; 32];
    let terms = json!({
        "end_ts": T0 + 1_000, "entry_cap": 5, "full_gang_bonus": 1,
        "rules_hash": rules_hash, "rules_uri": "https://example.invalid/rules",
        "title": "Synthetic", "description": "",
    });
    Tx::new(
        1,
        slot,
        instruction(
            "create_raffle",
            json!({"nonce": 7, "prize_amount": 1, "terms": terms}),
        ),
        event(
            "RaffleCreated",
            json!({
                "raffle": pk(RAFFLE), "creator": pk(CREATOR), "nonce": 7,
                "created_by_authority": false, "escrow_kind": 0,
                "prize_mint": pk(PRIZE), "prize_amount": 1,
                "allowlist_kind": 1, "allowlist_address": pk(PRIZE),
                "start_ts": T0, "end_ts": T0 + 1_000, "draw_fee_lamports": 5_000,
                "membership_rules": [rule(10), rule(12), rule(14)],
                "entry_cap": 5, "full_gang_bonus": 1, "min_duration": 60, "max_duration": 86_400,
                "rules_hash": rules_hash, "rules_uri": "https://example.invalid/rules",
                "title": "Synthetic", "description": "",
            }),
        ),
    )
}

fn claim(slot: u64) -> Tx {
    Tx::new(
        2,
        slot,
        instruction("claim_entries", json!({"rule_indexes": [0]})),
        event(
            "EntriesClaimed",
            json!({
                "raffle": pk(RAFFLE), "wallet": pk(WALLET),
                "range": {"start": 0, "count": 1}, "bonus_entries": 0,
                "entries_claimed": 1, "collections_seen": 1, "bonus_awarded": false,
                "total_entries": 1, "nfts": [pk(30)],
            }),
        ),
    )
}

fn request_draw(slot: u64) -> Tx {
    Tx::new(
        3,
        slot,
        instruction("request_draw", json!({"slot": slot - 1})),
        event(
            "DrawRequested",
            json!({
                "raffle": pk(RAFFLE), "total_entries": 1, "draw_requested_at": T0 + 1_001,
                "vrf_requests": 1, "vrf_requested_slot": slot, "vrf_seed": vec![1_u8; 32],
                "vrf_request": pk(60),
            }),
        ),
    )
}

fn fulfill_draw(slot: u64) -> Tx {
    Tx::new(
        4,
        slot,
        instruction("fulfill_draw", json!({})),
        event(
            "WinnerDrawn",
            json!({
                "raffle": pk(RAFFLE), "winner": pk(WALLET), "winner_index": 0,
                "total_entries": 1, "drawn_at": T0 + 1_002, "vrf_request": pk(60),
                "vrf_randomness": vec![2_u8; 64],
            }),
        ),
    )
}

/// Another program's transaction, which moves the prize as a create does: to
/// the ingester an NFT transfer and nothing else.
fn another_programs_transfer(slot: u64) -> Tx {
    let mut tx = create(slot).escrowing_the_prize();
    tx.signature = sig(9);
    tx.program = pk(OTHER_PROGRAM);
    tx
}

/// A raffle created, entered, and drawn: one transaction a slot.
fn lifecycle() -> [Tx; 4] {
    [
        create(SLOT),
        claim(SLOT + 1),
        request_draw(SLOT + 2),
        fulfill_draw(SLOT + 3),
    ]
}

fn one_recorded() -> RafflesOutcome {
    RafflesOutcome {
        recorded: 1,
        ..RafflesOutcome::default()
    }
}

/// The raffle drawn, as `lifecycle` leaves it, every event from `source`.
async fn assert_drawn(pool: &PgPool, source: &str) {
    let (state, title, total): (String, String, i64) =
        sqlx::query_as("SELECT state, title, total_entries FROM raffles WHERE address = $1")
            .bind(pk(RAFFLE))
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(
        (state.as_str(), title.as_str(), total),
        ("drawn", "Synthetic", 1)
    );

    let (wallet, count): (String, i16) =
        sqlx::query_as("SELECT wallet, range_count FROM entry_ranges")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!((wallet, count), (pk(WALLET), 1));

    let winner: String = sqlx::query_scalar("SELECT winner FROM winners")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(winner, pk(WALLET));

    let events: Vec<(String, i64, DateTime<Utc>, String)> = sqlx::query_as(
        "SELECT name, slot, block_time, source FROM raffle_events ORDER BY slot, event_index",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    let expected: Vec<(String, i64, DateTime<Utc>, String)> = [
        "RaffleCreated",
        "EntriesClaimed",
        "DrawRequested",
        "WinnerDrawn",
    ]
    .iter()
    .zip(SLOT..)
    .map(|(name, slot)| (name.to_string(), slot as i64, at(slot), source.to_string()))
    .collect();
    assert_eq!(events, expected);
}

async fn dirty(pool: &PgPool) -> Option<bool> {
    sqlx::query_scalar("SELECT dirty FROM raffle_addresses WHERE address = $1")
        .bind(pk(RAFFLE))
        .fetch_optional(pool)
        .await
        .unwrap()
}

async fn total_entries(pool: &PgPool) -> Option<i64> {
    sqlx::query_scalar("SELECT total_entries FROM raffles WHERE address = $1")
        .bind(pk(RAFFLE))
        .fetch_optional(pool)
        .await
        .unwrap()
}

async fn count(pool: &PgPool, table: &str) -> i64 {
    sqlx::query_scalar(&format!("SELECT count(*) FROM {table}"))
        .fetch_one(pool)
        .await
        .unwrap()
}

/// The prize as an NFT of a tracked collection, held by the raffle's creator.
async fn track_the_prize(pool: &PgPool) -> i64 {
    let collection: i32 = sqlx::query_scalar(
        "INSERT INTO collections (slug, name, standard, verified_creator, symbol, enabled) \
         VALUES ('c', 'C', 'token_metadata', $1, 'SYN', true) RETURNING id",
    )
    .bind(pk(200))
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query_scalar(
        "INSERT INTO assets (address, collection_id, name, owner, owner_slot) \
         VALUES ($1, $2, '#1', $3, 1) RETURNING id",
    )
    .bind(pk(PRIZE))
    .bind(collection)
    .bind(pk(CREATOR))
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn owner(pool: &PgPool, asset: i64) -> Option<String> {
    sqlx::query_scalar("SELECT owner FROM assets WHERE id = $1")
        .bind(asset)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// The tries of one raffles write: the first, and one after each wait.
const TRIES: i64 = 3;

/// Makes the first `times` inserts into `table` fail. They are counted by a
/// sequence, which a rollback does not take back.
async fn fail_inserts(pool: &PgPool, table: &str, times: i64) {
    for statement in [
        format!("CREATE SEQUENCE {table}_tries"),
        format!(
            "CREATE FUNCTION {table}_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
               IF nextval('{table}_tries') <= {times} THEN \
                 RAISE EXCEPTION 'synthetic failure'; \
               END IF; \
               RETURN NEW; \
             END $$"
        ),
        format!(
            "CREATE TRIGGER {table}_fail BEFORE INSERT ON {table} \
               FOR EACH ROW EXECUTE FUNCTION {table}_fail()"
        ),
    ] {
        sqlx::query(&statement).execute(pool).await.unwrap();
    }
}

/// The inserts [`fail_inserts`] has seen into `table`.
async fn tries(pool: &PgPool, table: &str) -> i64 {
    sqlx::query_scalar(&format!(
        "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM {table}_tries"
    ))
    .fetch_one(pool)
    .await
    .unwrap()
}

/// A loopback RPC that knows these transactions and nothing else.
async fn rpc(transactions: &[&Tx]) -> DasClient {
    let answers: BTreeMap<String, Value> = transactions
        .iter()
        .map(|tx| (tx.signature.clone(), tx.answer()))
        .collect();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            // Until the body is whole: a read ends wherever a segment did.
            let mut received = Vec::new();
            let request: Value = loop {
                let body = String::from_utf8_lossy(&received)
                    .split_once("\r\n\r\n")
                    .and_then(|(_, body)| serde_json::from_str(body).ok());
                if let Some(body) = body {
                    break body;
                }
                if stream.read_buf(&mut received).await.unwrap_or(0) == 0 {
                    break Value::Null;
                }
            };
            let result = request["params"][0]
                .as_str()
                .filter(|_| request["method"] == "getTransaction")
                .and_then(|signature| answers.get(signature));
            let body = json!({"jsonrpc": "2.0", "id": "indexer", "result": result}).to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });
    DasClient::with_endpoint(&endpoint, "").unwrap()
}

/// A lane as the ingester runs it, following the program.
fn consumer(pool: &PgPool, lane: Lane, source: Arc<dyn IngestSource>) -> Consumer {
    Consumer {
        pool: pool.clone(),
        das: DasClient::with_endpoint("http://127.0.0.1:1", "")
            .unwrap()
            .with_max_attempts(1),
        nudge: Arc::default(),
        source,
        lane,
        raffles: Some(follower(PROGRAM)),
    }
}

/// The webhook lane whole, inbox and consumer, with these transactions filed for
/// it, `attempts` to make at each and a second's lease.
async fn webhook_lane(pool: &PgPool, transactions: &[&Tx], attempts: i16) -> Consumer {
    let deliveries: Vec<Delivery> = transactions
        .iter()
        .map(|tx| Delivery {
            signature: tx.signature.clone(),
            slot: tx.slot as i64,
            block_time: None,
            failed: false,
            body: json!({}),
        })
        .collect();
    webhook_inbox::enqueue(pool, &deliveries).await.unwrap();
    let config = IngestConfig {
        transports: vec![Transport::Webhook],
        webhook_poll_ms: 20,
        webhook_batch: 10,
        webhook_lease_secs: 1,
        webhook_max_attempts: attempts,
        webhook_grace_secs: 0,
        webhook_retain_days: 30,
    };
    let inbox = WebhookInbox::new(pool.clone(), rpc(transactions).await, config);
    consumer(pool, Lane::webhook(Cluster::Devnet), Arc::new(inbox))
}

/// The attempts a delivery took, once it is retired as written. Its row may say
/// otherwise until then: an attempt past the cap settles it in advance, as one
/// that nobody settled.
async fn written(pool: &PgPool, tx: &Tx) -> i16 {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (attempts, retired, error): (i16, bool, Option<String>) = sqlx::query_as(
            "SELECT attempts, processed_at IS NOT NULL, last_error \
               FROM webhook_inbox WHERE signature = $1",
        )
        .bind(&tx.signature)
        .fetch_one(pool)
        .await
        .unwrap();
        if retired && error.is_none() {
            return attempts;
        }
        assert!(
            Instant::now() < deadline,
            "{} not written: attempts {attempts}, retired {retired}, {error:?}",
            tx.signature
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// The WebSocket lane alone: create, claim and draw, dated from the cache.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_websocket_lane_records_a_raffle_created_entered_and_drawn(pool: PgPool) {
    let pipeline = pipeline(&pool, "live", Some(follower(PROGRAM)));
    for tx in lifecycle() {
        pipeline
            .block_times()
            .insert(tx.slot as i64, at(tx.slot))
            .await;
    }
    for tx in lifecycle() {
        let outcome = pipeline.handle(&tx.notification()).await.unwrap();
        assert_eq!(outcome.raffles, one_recorded(), "{}", tx.signature);
        // Nothing of an NFT's moved, and the raffles events are no part of
        // the ownership drift metric.
        assert!(outcome.is_noop());
    }
    assert_drawn(&pool, "live").await;
}

/// The webhook lane alone: the same, dated by `getTransaction`'s own block
/// time — nothing is seeded, and the DAS endpoint answers nothing.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_webhook_lane_records_a_raffle_created_entered_and_drawn(pool: PgPool) {
    let pipeline = pipeline(&pool, "webhook", Some(follower(PROGRAM)));
    for tx in lifecycle() {
        let outcome = pipeline.handle(&tx.fetched()).await.unwrap();
        assert_eq!(outcome.raffles, one_recorded(), "{}", tx.signature);
    }
    assert_drawn(&pool, "webhook").await;
}

/// Both lanes deliver every transaction: the second delivery is a no-op,
/// whichever lane it comes from.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_second_delivery_from_the_other_lane_writes_nothing(pool: PgPool) {
    let raffles = follower(PROGRAM);
    let ws = pipeline(&pool, "live", Some(raffles.clone()));
    let webhook = pipeline(&pool, "webhook", Some(raffles));
    for tx in lifecycle() {
        ws.block_times().insert(tx.slot as i64, at(tx.slot)).await;
        assert_eq!(
            ws.handle(&tx.notification()).await.unwrap().raffles,
            one_recorded()
        );
    }
    let updated: DateTime<Utc> = sqlx::query_scalar("SELECT updated_at FROM raffles")
        .fetch_one(&pool)
        .await
        .unwrap();

    for tx in lifecycle() {
        let outcome = webhook.handle(&tx.fetched()).await.unwrap();
        assert_eq!(
            outcome.raffles,
            RafflesOutcome {
                redelivered: 1,
                ..RafflesOutcome::default()
            },
            "{}",
            tx.signature
        );
    }
    // The same delivery on the same lane, too.
    let again = ws.handle(&lifecycle()[0].notification()).await.unwrap();
    assert_eq!(again.raffles.redelivered, 1);

    assert_drawn(&pool, "live").await;
    let unchanged: DateTime<Utc> = sqlx::query_scalar("SELECT updated_at FROM raffles")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(unchanged, updated);
}

/// A create whose prize is a tracked NFT is read twice, once each way: the
/// prize moving into escrow is NFT activity, exactly as before the pipeline
/// followed the program, and the raffle is the projection's.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_create_that_escrows_a_tracked_nft_is_read_both_ways(pool: PgPool) {
    let asset = track_the_prize(&pool).await;
    let pipeline = pipeline(&pool, "webhook", Some(follower(PROGRAM)));
    let outcome = pipeline
        .handle(&create(SLOT).escrowing_the_prize().fetched())
        .await
        .unwrap();
    assert_eq!(outcome.recorded, 1);
    assert_eq!(outcome.raffles, one_recorded());

    let (kind, from, to, source): (String, Option<String>, Option<String>, String) =
        sqlx::query_as(
            "SELECT kind, from_owner, to_owner, source FROM activity WHERE asset_id = $1",
        )
        .bind(asset)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(kind, "transfer");
    assert_eq!((from, to), (Some(pk(CREATOR)), Some(pk(VAULT))));
    assert_eq!(source, "webhook");
    assert_eq!(owner(&pool, asset).await, Some(pk(VAULT)));

    let prize: String = sqlx::query_scalar("SELECT prize_mint FROM raffles WHERE address = $1")
        .bind(pk(RAFFLE))
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(prize, pk(PRIZE));
}

/// A cluster without the program — mainnet-beta, until it is deployed there —
/// writes nothing of it, and nor does a pipeline following another program.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_pipeline_that_does_not_follow_the_program_writes_none_of_it(pool: PgPool) {
    for raffles in [None, Some(follower(OTHER_PROGRAM))] {
        let pipeline = pipeline(&pool, "webhook", raffles);
        for tx in lifecycle() {
            let outcome = pipeline.handle(&tx.fetched()).await.unwrap();
            assert_eq!(outcome.raffles, RafflesOutcome::default());
        }
    }
    assert_eq!(count(&pool, "raffle_events").await, 0);
    assert_eq!(count(&pool, "raffle_addresses").await, 0);
}

/// Every transaction is read for the program's events, so one with none must
/// cost nothing: no block time is asked for. Asking would take the client's
/// retries (more than three seconds against this endpoint) and still find
/// none.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_transaction_without_the_program_asks_for_no_block_time(pool: PgPool) {
    let pipeline = pipeline(&pool, "live", Some(follower(PROGRAM)));
    let mut other = create(SLOT);
    other.program = pk(OTHER_PROGRAM);
    let started = Instant::now();
    let outcome = pipeline.handle(&other.notification()).await.unwrap();
    assert_eq!(outcome.raffles, RafflesOutcome::default());
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "took {:?}",
        started.elapsed()
    );
}

/// `raffle_events.block_time` is NOT NULL and an invented one would stay in
/// the log for good: a transaction no time can be found for is counted, not
/// written, and handed back to the lane that delivered it.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn an_event_with_no_block_time_is_counted_and_not_written(pool: PgPool) {
    let pipeline = pipeline(&pool, "live", Some(follower(PROGRAM)));
    let outcome = pipeline.handle(&create(SLOT).notification()).await.unwrap();
    assert_eq!(
        outcome.raffles,
        RafflesOutcome {
            untimed: 1,
            ..RafflesOutcome::default()
        }
    );
    assert!(outcome.raffles.unfinished().is_some());
    assert_eq!(count(&pool, "raffle_events").await, 0);
}

/// A write that failed is tried again before anything else is asked to.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_raffles_write_that_fails_is_tried_again(pool: PgPool) {
    fail_inserts(&pool, "raffle_events", TRIES - 1).await;
    let pipeline = pipeline(&pool, "webhook", Some(follower(PROGRAM)));
    let outcome = pipeline.handle(&create(SLOT).fetched()).await.unwrap();
    assert_eq!(outcome.raffles, one_recorded());
    assert_eq!(tries(&pool, "raffle_events").await, TRIES);
    assert_eq!(total_entries(&pool).await, Some(0));
}

/// One transaction, both halves. The raffles write failing for good is a
/// count: the NFT half is written, and `handle` reports no error, which is
/// what would end the lane's run.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_failed_raffles_write_leaves_the_nft_half_written(pool: PgPool) {
    let asset = track_the_prize(&pool).await;
    fail_inserts(&pool, "raffle_events", i64::MAX).await;
    let pipeline = pipeline(&pool, "webhook", Some(follower(PROGRAM)));
    let outcome = pipeline
        .handle(&create(SLOT).escrowing_the_prize().fetched())
        .await
        .unwrap();
    assert_eq!(outcome.recorded, 1);
    assert_eq!(owner(&pool, asset).await, Some(pk(VAULT)));
    assert_eq!(
        outcome.raffles,
        RafflesOutcome {
            failed: 1,
            ..RafflesOutcome::default()
        }
    );
    assert!(outcome.raffles.unfinished().is_some());
    assert_eq!(tries(&pool, "raffle_events").await, TRIES);
    assert_eq!(count(&pool, "raffle_events").await, 0);
}

/// And the other way round: an NFT write that fails ends the lane's run, as it
/// always has, but the raffle in the same transaction is written first.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_failed_nft_write_leaves_the_raffles_half_written(pool: PgPool) {
    let asset = track_the_prize(&pool).await;
    fail_inserts(&pool, "activity", i64::MAX).await;
    let pipeline = pipeline(&pool, "webhook", Some(follower(PROGRAM)));
    let handled = pipeline
        .handle(&create(SLOT).escrowing_the_prize().fetched())
        .await;
    assert!(handled.is_err());
    assert_eq!(owner(&pool, asset).await, Some(pk(CREATOR)));
    assert_eq!(count(&pool, "raffle_events").await, 1);
    assert_eq!(total_entries(&pool).await, Some(0));
}

/// The webhook lane whole, inbox and consumer: a raffle that could not be
/// written holds up neither the NFT transfer behind it nor the lane, and its
/// delivery is kept and delivered again until it is written.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_webhook_lane_delivers_again_what_was_not_written(pool: PgPool) {
    let asset = track_the_prize(&pool).await;
    // Every try of the first delivery, and none of the second.
    fail_inserts(&pool, "raffle_events", TRIES).await;
    let (raffle, transfer) = (create(SLOT), another_programs_transfer(SLOT + 1));
    let lane = webhook_lane(&pool, &[&raffle, &transfer], 5).await;
    let (stop, shutdown) = watch::channel(false);
    let run = tokio::spawn(async move { lane.run(shutdown).await });
    assert_eq!(written(&pool, &transfer).await, 1);
    assert_eq!(written(&pool, &raffle).await, 2);
    stop.send(true).unwrap();
    // One run took all of it: nothing here restarts a consumer that ended.
    let stats = run.await.unwrap().unwrap();
    assert_eq!(stats.events, 3, "the raffle twice and the transfer once");
    assert_eq!(stats.outcome.recorded, 1);
    assert_eq!(
        stats.outcome.raffles,
        RafflesOutcome {
            recorded: 1,
            failed: 1,
            ..RafflesOutcome::default()
        }
    );

    assert_eq!(owner(&pool, asset).await, Some(pk(VAULT)));
    assert_eq!(total_entries(&pool).await, Some(0));
}

/// An NFT write that fails still ends the lane's run, in the middle of its
/// batch. That charges the raffle behind it for nothing: it is written at its
/// first attempt, whichever run that is.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_raffle_behind_a_failing_transfer_keeps_its_attempts(pool: PgPool) {
    write_behind_a_failing_transfer(&pool, 0).await;
}

/// The same two, left at the cap by an ingester that charged a claim's whole
/// batch: nobody had tried the raffle, so it is tried before it is given up on.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_raffle_charged_for_attempts_nobody_made_is_still_tried(pool: PgPool) {
    write_behind_a_failing_transfer(&pool, 1).await;
}

/// Has the lane write a raffle behind a transfer that fails every time, one
/// attempt being the cap and both charged with `charged` already.
async fn write_behind_a_failing_transfer(pool: &PgPool, charged: i16) {
    track_the_prize(pool).await;
    fail_inserts(pool, "activity", i64::MAX).await;
    let (transfer, raffle) = (another_programs_transfer(SLOT), create(SLOT + 1));
    let lane = webhook_lane(pool, &[&transfer, &raffle], 1).await;
    sqlx::query("UPDATE webhook_inbox SET attempts = $1")
        .bind(charged)
        .execute(pool)
        .await
        .unwrap();
    let (stop, shutdown) = watch::channel(false);
    // As its supervisor does, without the pauses.
    let runs = tokio::spawn(async move {
        let mut failed = 0;
        while lane.run(shutdown.clone()).await.is_err() {
            failed += 1;
        }
        failed
    });
    assert_eq!(written(pool, &raffle).await, charged + 1);
    stop.send(true).unwrap();
    assert!(runs.await.unwrap() > 0, "no run ended at the transfer");
    assert_eq!(total_entries(pool).await, Some(0));
}

/// A lane whose transport keeps no copy, as the WebSocket keeps none, goes on
/// past a raffle it could not write.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_lane_with_no_copy_goes_on_past_a_failed_raffles_write(pool: PgPool) {
    let asset = track_the_prize(&pool).await;
    fail_inserts(&pool, "raffle_events", i64::MAX).await;
    let source = MockSource::new(vec![
        IngestEvent::Transaction(create(SLOT).fetched()),
        IngestEvent::Transaction(another_programs_transfer(SLOT + 1).fetched()),
    ]);
    // `run` returns when the script ends, and with an error if a transaction
    // ended it before that.
    let (_stop, shutdown) = watch::channel(false);
    let stats = consumer(&pool, Lane::ws(Cluster::Devnet), Arc::new(source))
        .run(shutdown)
        .await
        .unwrap();
    assert_eq!((stats.events, stats.outcome.recorded), (2, 1));
    assert_eq!(stats.outcome.raffles.failed, 1);
    assert_eq!(owner(&pool, asset).await, Some(pk(VAULT)));
}

/// Out of order — the claim before its raffle's create — the events are
/// stored and their address flagged, and one look of the rebuild folds them.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn events_out_of_order_are_folded_by_a_rebuild(pool: PgPool) {
    let raffles = follower(PROGRAM);
    let pipeline = pipeline(&pool, "webhook", Some(raffles));

    let early = pipeline.handle(&claim(SLOT + 1).fetched()).await.unwrap();
    assert_eq!(
        early.raffles,
        RafflesOutcome {
            recorded: 1,
            deferred: 1,
            ..RafflesOutcome::default()
        }
    );
    let late = pipeline.handle(&create(SLOT).fetched()).await.unwrap();
    assert_eq!((late.raffles.recorded, late.raffles.deferred), (1, 1));
    assert_eq!(dirty(&pool).await, Some(true));
    assert_eq!(total_entries(&pool).await, None);

    assert_eq!(
        raffles::drain(&pool).await,
        Drained {
            rebuilt: 1,
            failed: 0
        }
    );
    assert_eq!(dirty(&pool).await, Some(false));
    assert_eq!(total_entries(&pool).await, Some(1));
    // Nothing is left for the next look.
    assert_eq!(raffles::drain(&pool).await, Drained::default());
}

/// An event that comes in late while its address is rebuilt flags it again,
/// and nothing wakes the task for that: the look that is at it goes on until
/// the address is folded with it.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_look_goes_on_until_a_late_event_is_folded(pool: PgPool) {
    let pipeline = pipeline(&pool, "webhook", Some(follower(PROGRAM)));
    let [create, claim, request, fulfill] = lifecycle();
    for tx in [&claim, &create, &fulfill] {
        pipeline.handle(&tx.fetched()).await.unwrap();
    }

    // Stops the fold at its claim while this transaction holds the lock.
    for statement in [
        "CREATE FUNCTION wait_there() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN PERFORM pg_advisory_xact_lock_shared(999, 0); RETURN NEW; END $$",
        "CREATE TRIGGER wait_there BEFORE INSERT ON entry_positions \
           FOR EACH ROW EXECUTE FUNCTION wait_there()",
    ] {
        sqlx::query(statement).execute(&pool).await.unwrap();
    }
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(999, 0)")
        .execute(&mut *gate)
        .await
        .unwrap();
    let look = tokio::spawn({
        let pool = pool.clone();
        async move { raffles::drain(&pool).await }
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                WHERE datname = current_database() AND wait_event = 'advisory')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        if waiting {
            break;
        }
        assert!(Instant::now() < deadline, "the rebuild never got there");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Older than the draw's fulfilment, which this look has read already.
    let outcome = pipeline.handle(&request.fetched()).await.unwrap();
    assert_eq!(outcome.raffles.deferred, 1);
    gate.rollback().await.unwrap();

    assert_eq!(
        look.await.unwrap(),
        Drained {
            rebuilt: 2,
            failed: 0
        }
    );
    assert_eq!(dirty(&pool).await, Some(false));
    assert_drawn(&pool, "webhook").await;
}

/// Addresses whose rebuild fails every time keep their place at the head of
/// the queue, more of them here than one listing holds: the address behind
/// them is rebuilt in the same look.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn addresses_that_keep_failing_hold_up_no_other(pool: PgPool) {
    let stuck = raffles::REBUILD_BATCH as usize + 1;
    let synthetic = |i: usize, len: usize| {
        let mut key = vec![0xee_u8; len];
        key[..2].copy_from_slice(&(i as u16).to_be_bytes());
        bs58::encode(key).into_string()
    };
    let addresses: Vec<String> = (0..stuck).map(|i| synthetic(i, 32)).collect();
    let signatures: Vec<String> = (0..stuck).map(|i| synthetic(i, 64)).collect();
    sqlx::query(
        "INSERT INTO raffle_addresses (address, dirty, flagged_at) \
         SELECT a, true, now() - interval '1 hour' FROM unnest($1::text[]) AS a",
    )
    .bind(&addresses)
    .execute(&pool)
    .await
    .unwrap();
    // An event no release can read back: it has none of its fields.
    sqlx::query(
        "INSERT INTO raffle_events \
            (signature, event_index, slot, block_time, name, raffle, data, source) \
         SELECT s, 0, 1, now(), 'RaffleClosed', a, '{}', 'live' \
           FROM unnest($1::text[], $2::text[]) AS t (s, a)",
    )
    .bind(&signatures)
    .bind(&addresses)
    .execute(&pool)
    .await
    .unwrap();

    let pipeline = pipeline(&pool, "webhook", Some(follower(PROGRAM)));
    pipeline.handle(&claim(SLOT + 1).fetched()).await.unwrap();
    pipeline.handle(&create(SLOT).fetched()).await.unwrap();
    assert_eq!(dirty(&pool).await, Some(true));

    assert_eq!(
        raffles::drain(&pool).await,
        Drained {
            rebuilt: 1,
            failed: stuck
        }
    );
    assert_eq!(dirty(&pool).await, Some(false));
    assert_eq!(total_entries(&pool).await, Some(1));
    // Still flagged, so the next look tries them again.
    assert_eq!(
        raffles::drain(&pool).await,
        Drained {
            rebuilt: 0,
            failed: stuck
        }
    );
}

/// The same through the task the ingester runs: the write that flags the
/// address wakes it, so the raffle is folded well inside its ten-second tick.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_rebuild_task_is_woken_by_the_write_that_flags(pool: PgPool) {
    let raffles = follower(PROGRAM);
    let (stop, shutdown) = watch::channel(false);
    let task = tokio::spawn(raffles::rebuild_dirty(
        pool.clone(),
        raffles.rebuild_signal(),
        shutdown,
    ));
    // Past its first look, which it takes at once.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let pipeline = pipeline(&pool, "webhook", Some(raffles));
    pipeline.handle(&claim(SLOT + 1).fetched()).await.unwrap();
    pipeline.handle(&create(SLOT).fetched()).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    while total_entries(&pool).await != Some(1) || dirty(&pool).await != Some(false) {
        assert!(Instant::now() < deadline, "not folded within 5 s");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the task stops on shutdown")
        .unwrap();
}

// ---------------------------------------------------------------------------
// The signature sweep (PIG-120)
// ---------------------------------------------------------------------------

/// A transaction the finalized chain has.
struct Listed {
    signature: String,
    slot: u64,
    failed: bool,
    answer: Value,
}

/// The finalized chain as a loopback node tells it, and all the node was
/// asked.
struct Chain {
    /// The program's transactions, oldest first.
    listed: Vec<Listed>,
    /// The cluster's finalized slot.
    tip: u64,
    /// `getTransaction`'s answer for a signature, where it is not the listed
    /// transaction itself: `null` for one the node does not serve.
    answers: BTreeMap<String, Value>,
    /// `getSignatureStatuses`' answer for a signature the listing lacks,
    /// which is `null` without one here.
    statuses: BTreeMap<String, Value>,
    /// The slot the node that is asked after signatures has seen, where it
    /// is not the finalized one: its statuses are given at it, and its
    /// blocks end there.
    status_slot: Option<u64>,
    /// The slots the node keeps nothing of, both included, where it does not
    /// keep everything: no transaction of them by either answer, and no
    /// block.
    lacks: Option<(u64, u64)>,
    /// Slots the chain took no block in: the block after them was built on
    /// the one before.
    skipped: BTreeSet<u64>,
    /// What a slot's block holds besides the listed transactions.
    in_blocks: BTreeMap<u64, Vec<String>>,
    /// The most signatures one page of the listing carries.
    page: usize,
    /// Whether the listing dates its entries.
    listing_times: bool,
    /// `getBlockTime`'s answer, for every slot.
    block_time: Option<i64>,
    /// Every request: its method, and its params.
    requests: Vec<(String, Value)>,
}

impl Chain {
    fn of(transactions: &[&Tx]) -> Self {
        let mut chain = Chain {
            listed: Vec::new(),
            tip: 0,
            answers: BTreeMap::new(),
            statuses: BTreeMap::new(),
            status_slot: None,
            lacks: None,
            skipped: BTreeSet::new(),
            in_blocks: BTreeMap::new(),
            page: 1_000,
            listing_times: true,
            block_time: None,
            requests: Vec::new(),
        };
        for tx in transactions {
            chain.finalize(tx);
        }
        chain
    }

    /// `tx` finalized, and the cluster 32 slots past it. Transactions of one
    /// slot keep the order they were finalized in.
    fn finalize(&mut self, tx: &Tx) {
        self.listed.push(Listed {
            signature: tx.signature.clone(),
            slot: tx.slot,
            failed: false,
            answer: tx.answer(),
        });
        self.listed.sort_by_key(|listed| listed.slot);
        self.tip = self.tip.max(tx.slot + 32);
    }

    /// `tx` finalized as a transaction that failed.
    fn finalize_failed(&mut self, tx: &Tx) {
        self.finalize(tx);
        let listed = self
            .listed
            .iter_mut()
            .find(|listed| listed.signature == tx.signature)
            .unwrap();
        listed.failed = true;
        listed.answer["meta"]["err"] = failure();
    }

    /// Whether the node keeps what the chain has in `slot`.
    fn keeps(&self, slot: u64) -> bool {
        self.lacks
            .is_none_or(|(from, through)| slot < from || slot > through)
    }

    /// The newest slot the node that is asked after signatures has seen.
    fn seen(&self) -> u64 {
        self.status_slot.unwrap_or(self.tip)
    }

    /// Whether the chain has a block in `slot`, as far as that node has seen.
    fn block_in(&self, slot: u64) -> bool {
        slot <= self.seen() && !self.skipped.contains(&slot)
    }

    fn result(&self, method: &str, params: &Value) -> Result<Value, &'static str> {
        let known = |signature: &str| {
            self.listed
                .iter()
                .find(|l| l.signature == signature && self.keeps(l.slot))
        };
        match method {
            "getSlot" => Ok(json!(self.tip)),
            "getBlockTime" => Ok(json!(self.block_time)),
            "getSignaturesForAddress" => {
                if params[0] != json!(pk(PROGRAM)) {
                    return Err("not the program's address");
                }
                let options = &params[1];
                let limit = options["limit"].as_u64().unwrap_or(1_000) as usize;
                let mut newest_first: Vec<&Listed> = self.listed.iter().rev().collect();
                if let Some(before) = options["before"].as_str() {
                    let at = newest_first
                        .iter()
                        .position(|l| l.signature == before)
                        .ok_or("before: no such signature")?;
                    newest_first.drain(..=at);
                }
                // A node lists on past an `until` it does not know.
                let until = options["until"].as_str();
                if let Some(at) = newest_first
                    .iter()
                    .position(|l| Some(l.signature.as_str()) == until)
                {
                    newest_first.truncate(at);
                }
                let entries: Vec<Value> = newest_first
                    .into_iter()
                    .take(limit.min(self.page))
                    .map(|l| {
                        json!({
                            "signature": l.signature,
                            "slot": l.slot,
                            "blockTime": self.listing_times.then(|| at(l.slot).timestamp()),
                            "err": if l.failed { failure() } else { Value::Null },
                            "confirmationStatus": "finalized",
                        })
                    })
                    .collect();
                Ok(json!(entries))
            }
            "getTransaction" => {
                let signature = params[0].as_str().ok_or("no signature")?;
                Ok(match self.answers.get(signature) {
                    Some(answer) => answer.clone(),
                    None => known(signature).map_or(Value::Null, |l| l.answer.clone()),
                })
            }
            "getSignatureStatuses" => {
                let statuses: Vec<Value> = params[0]
                    .as_array()
                    .ok_or("no signatures")?
                    .iter()
                    .map(|signature| {
                        let signature = signature.as_str().unwrap_or_default();
                        match self.statuses.get(signature) {
                            Some(status) => status.clone(),
                            None => known(signature).map_or(
                                Value::Null,
                                |l| json!({"slot": l.slot, "confirmationStatus": "finalized"}),
                            ),
                        }
                    })
                    .collect();
                Ok(json!({
                    "context": {"slot": self.seen()},
                    "value": statuses,
                }))
            }
            // The first blocks the node keeps from a slot on: a node that
            // does not have that slot's answers with a later one, as if
            // nothing lay between.
            "getBlocksWithLimit" => {
                let start = params[0].as_u64().ok_or("no slot")?;
                let limit = params[1].as_u64().ok_or("no limit")? as usize;
                if params[2]["commitment"] != "finalized" {
                    return Err("not at finalized");
                }
                let blocks: Vec<u64> = (start..=self.seen())
                    .filter(|slot| self.block_in(*slot) && self.keeps(*slot))
                    .take(limit)
                    .collect();
                Ok(json!(blocks))
            }
            "getBlock" => {
                let slot = params[0].as_u64().ok_or("no slot")?;
                let options = &params[1];
                if options["commitment"] != "finalized"
                    || options["transactionDetails"] != "signatures"
                {
                    return Err("not the block read the sweep makes");
                }
                if slot > self.seen() {
                    return Err("Block not available for slot");
                }
                // One answer for both, as a node gives it.
                if !self.block_in(slot) || !self.keeps(slot) {
                    return Err(
                        "Slot was skipped, or missing due to ledger jump to recent snapshot",
                    );
                }
                let parent = (0..slot)
                    .rev()
                    .find(|slot| !self.skipped.contains(slot))
                    .unwrap_or(0);
                let mut signatures: Vec<&str> = self
                    .listed
                    .iter()
                    .filter(|l| l.slot == slot)
                    .map(|l| l.signature.as_str())
                    .collect();
                if let Some(more) = self.in_blocks.get(&slot) {
                    signatures.extend(more.iter().map(String::as_str));
                }
                Ok(json!({
                    "blockHeight": slot, "blockTime": at(slot).timestamp(),
                    "parentSlot": parent, "signatures": signatures,
                }))
            }
            _ => Err("a method this node does not have"),
        }
    }
}

/// `meta.err` of a transaction that failed.
fn failure() -> Value {
    json!({"InstructionError": [0, {"Custom": 6000}]})
}

type Node = Arc<Mutex<Chain>>;

/// A loopback node that serves `chain`, and the client that asks it: once,
/// without retries, so a refusal is the test's at once.
async fn node(chain: Chain) -> (DasClient, Node) {
    let node = Arc::new(Mutex::new(chain));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn({
        let node = Arc::clone(&node);
        async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                // Until the body is whole: a read ends wherever a segment did.
                let mut received = Vec::new();
                let request: Value = loop {
                    let body = String::from_utf8_lossy(&received)
                        .split_once("\r\n\r\n")
                        .and_then(|(_, body)| serde_json::from_str(body).ok());
                    if let Some(body) = body {
                        break body;
                    }
                    if stream.read_buf(&mut received).await.unwrap_or(0) == 0 {
                        break Value::Null;
                    }
                };
                let method = request["method"].as_str().unwrap_or_default().to_owned();
                let body = {
                    let mut chain = node.lock().unwrap();
                    chain
                        .requests
                        .push((method.clone(), request["params"].clone()));
                    match chain.result(&method, &request["params"]) {
                        Ok(result) => json!({"jsonrpc": "2.0", "id": "indexer", "result": result}),
                        Err(message) => {
                            // The codes a node gives for a slot it has no
                            // block of; anything else is a refused request.
                            let code = if message.starts_with("Slot was skipped") {
                                -32007
                            } else if message.starts_with("Block not available") {
                                -32004
                            } else {
                                -32602
                            };
                            json!({
                                "jsonrpc": "2.0", "id": "indexer",
                                "error": {"code": code, "message": message},
                            })
                        }
                    }
                    .to_string()
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        }
    });
    let das = DasClient::with_endpoint(&endpoint, "")
        .unwrap()
        .with_max_attempts(1);
    (das, node)
}

/// The params of every `method` request the node got, in order.
fn asked(node: &Node, method: &str) -> Vec<Value> {
    let chain = node.lock().unwrap();
    chain
        .requests
        .iter()
        .filter(|(asked, _)| asked == method)
        .map(|(_, params)| params.clone())
        .collect()
}

/// The signatures the node was asked to fetch, in order.
fn fetched(node: &Node) -> Vec<String> {
    asked(node, "getTransaction")
        .iter()
        .map(|params| params[0].as_str().unwrap().to_owned())
        .collect()
}

/// A claim of one entry at `start`, by `wallet`, in a transaction of its own.
fn claim_by(seed: u8, slot: u64, wallet: u8, start: u32) -> Tx {
    Tx::new(
        seed,
        slot,
        instruction("claim_entries", json!({"rule_indexes": [0]})),
        event(
            "EntriesClaimed",
            json!({
                "raffle": pk(RAFFLE), "wallet": pk(wallet),
                "range": {"start": start, "count": 1}, "bonus_entries": 0,
                "entries_claimed": 1, "collections_seen": 1, "bonus_awarded": false,
                "total_entries": start + 1, "nfts": [pk(100 + seed)],
            }),
        ),
    )
}

/// The log and every projection row, as two ways of arriving at them must
/// agree on. `exact` keeps what only a no-op leaves alone: the timestamps,
/// and which lane or job stored each event.
async fn rows(pool: &PgPool, exact: bool) -> Vec<String> {
    let (raffle, logged, address) = if exact {
        ("'id'", "to_jsonb(e)", "to_jsonb(a)")
    } else {
        (
            "'id', 'updated_at'",
            "to_jsonb(e) - ARRAY['source', 'created_at']",
            "jsonb_build_object('address', address, 'applied_slot', applied_slot, \
                                'dirty', dirty, 'orphans', orphan_events)",
        )
    };
    let queries = [
        format!(
            "SELECT 'raffle ' || (to_jsonb(r) - ARRAY[{raffle}])::text \
               FROM raffles r ORDER BY created_signature, created_event_index"
        ),
        "SELECT 'position ' || (to_jsonb(p) - 'raffle_id')::text \
           FROM entry_positions p ORDER BY p.wallet"
            .into(),
        "SELECT 'range ' || (to_jsonb(g) - 'raffle_id')::text \
           FROM entry_ranges g ORDER BY g.range_start, g.wallet"
            .into(),
        "SELECT 'receipt ' || (to_jsonb(t) - 'raffle_id')::text \
           FROM entry_receipts t ORDER BY t.nft"
            .into(),
        "SELECT 'winner ' || (to_jsonb(w) - 'raffle_id')::text FROM winners w ORDER BY w.winner"
            .into(),
        format!(
            "SELECT 'event ' || ({logged})::text FROM raffle_events e \
              ORDER BY signature, event_index"
        ),
        format!("SELECT 'address ' || ({address})::text FROM raffle_addresses a ORDER BY address"),
    ];
    let mut rows = Vec::new();
    for query in queries {
        let lines: Vec<String> = sqlx::query_scalar(&query).fetch_all(pool).await.unwrap();
        rows.extend(lines);
    }
    rows
}

async fn clear(pool: &PgPool) {
    for statement in [
        "TRUNCATE raffle_events, raffle_addresses, raffles, entry_positions, entry_ranges, \
                  entry_receipts, winners RESTART IDENTITY CASCADE",
        "DELETE FROM raffle_job_state",
        "DELETE FROM raffle_sweep_pending",
    ] {
        sqlx::query(statement).execute(pool).await.unwrap();
    }
}

/// These transactions as a lane delivers them, in this order.
async fn deliver(pool: &PgPool, transactions: &[&Tx]) {
    let pipeline = pipeline(pool, "webhook", Some(follower(PROGRAM)));
    for tx in transactions {
        let outcome = pipeline.handle(&tx.fetched()).await.unwrap();
        assert_eq!(
            (outcome.raffles.failed, outcome.raffles.contradicted),
            (0, 0),
            "{}",
            tx.signature
        );
    }
}

/// What the complete log gives: every transaction delivered in order, and
/// the database left as it was found.
async fn complete_log(pool: &PgPool, transactions: &[&Tx]) -> Vec<String> {
    deliver(pool, transactions).await;
    assert_eq!(raffles::drain(pool).await, Drained::default());
    let complete = rows(pool, false).await;
    clear(pool).await;
    complete
}

/// The sweep's row.
async fn swept(pool: &PgPool) -> sweep_state::State {
    sweep_state::state(pool, &pk(PROGRAM))
        .await
        .unwrap()
        .expect("the sweep has run")
}

/// The signatures the sweep still has to ask after by name, by signature.
async fn to_ask_after(pool: &PgPool) -> Vec<String> {
    let pending = sweep_state::pending(pool).await.unwrap();
    let mut signatures: Vec<String> = pending.into_iter().map(|p| p.signature).collect();
    signatures.sort();
    signatures
}

/// `(event_index, name, slot)` of what the log holds of a signature.
async fn logged(pool: &PgPool, signature: &str) -> Vec<(i32, String, i64)> {
    sqlx::query_as(
        "SELECT event_index, name, slot FROM raffle_events WHERE signature = $1 \
          ORDER BY event_index",
    )
    .bind(signature)
    .fetch_all(pool)
    .await
    .unwrap()
}

/// An event neither lane delivered is recovered by the next sweep, which
/// reads every signature the finalized chain lists once, the ones the log has
/// included, and wakes the rebuild for what it stored out of order. The run
/// after it has nothing to read.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_sweep_recovers_an_event_no_lane_delivered(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let complete = complete_log(&pool, &all).await;

    // The claim was dropped.
    deliver(&pool, &[&create, &request, &fulfill]).await;
    raffles::drain(&pool).await;
    assert_ne!(rows(&pool, false).await, complete);

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&all)).await;
    let tip = node.lock().unwrap().tip as i64;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        report,
        Report {
            // The program's first slot: there was no checkpoint.
            from_slot: 1,
            through_slot: Some(tip),
            tip,
            signatures: 4,
            fetched: 4,
            unchanged: 3,
            recovered: 1,
            events_recovered: 1,
            ..Report::default()
        }
    );
    assert_eq!(report.corrections(), 1);
    assert_eq!(
        logged(&pool, &claim.signature).await,
        [(0, "EntriesClaimed".to_string(), (SLOT + 1) as i64)]
    );
    // Older than what is applied at its address, so it was left to the
    // rebuild, and the rebuild was told.
    assert_eq!(dirty(&pool).await, Some(true));
    tokio::time::timeout(Duration::from_secs(1), raffles.rebuild_signal().notified())
        .await
        .expect("the sweep wakes the rebuild task");
    assert_eq!(raffles::drain(&pool).await.rebuilt, 1);
    assert_eq!(rows(&pool, false).await, complete);

    // One `getTransaction` a signature, oldest first, and every read of the
    // chain at `finalized`.
    let signatures: Vec<String> = all.iter().map(|tx| tx.signature.clone()).collect();
    assert_eq!(fetched(&node), signatures);
    for (method, option) in [
        ("getSlot", 0),
        ("getSignaturesForAddress", 1),
        ("getTransaction", 1),
    ] {
        let requests = asked(&node, method);
        assert!(!requests.is_empty(), "{method}");
        for params in requests {
            assert_eq!(params[option]["commitment"], "finalized", "{method}");
        }
    }
    // Nothing in the log that the listing lacked, and every event dated by
    // its own transaction.
    assert!(asked(&node, "getSignatureStatuses").is_empty());
    assert!(asked(&node, "getBlockTime").is_empty());

    let state = swept(&pool).await;
    assert_eq!(state.status, "done");
    assert_eq!(
        state.checkpoint,
        Some(sweep_state::Checkpoint {
            signature: fulfill.signature.clone(),
            slot: (SLOT + 3) as i64,
        })
    );
    assert_eq!(state.progress["corrections"], 1);
    assert_eq!(state.progress["recovered"], 1);
    assert_eq!(state.last_error, None);
    assert!(to_ask_after(&pool).await.is_empty());
    // Due one interval after it ended, and no sooner.
    let program = pk(PROGRAM);
    assert!(!sweep::due(&pool, &program, Duration::from_secs(600)).await);
    assert!(sweep::due(&pool, &program, Duration::ZERO).await);

    // The next run asks for what is newer than the checkpoint: nothing.
    let before = rows(&pool, true).await;
    let again = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        again,
        Report {
            from_slot: (SLOT + 4) as i64,
            through_slot: Some(tip),
            tip,
            ..Report::default()
        }
    );
    assert!(again.is_noop());
    assert_eq!(rows(&pool, true).await, before);
    assert_eq!(fetched(&node).len(), 4);
    let listings = asked(&node, "getSignaturesForAddress");
    let [.., ended, next] = listings.as_slice() else {
        panic!("two requests for the listing: {listings:?}");
    };
    assert_eq!(ended[1]["until"], fulfill.signature);
    // And for the one entry from where that ended, which is the checkpoint's
    // own: the listing was read down to the slots already read.
    assert_eq!(
        (&next[1]["until"], &next[1]["limit"]),
        (&Value::Null, &json!(1))
    );
    assert_eq!(swept(&pool).await.progress["corrections"], 0);
}

/// A sweep over transactions the log already has in full changes nothing:
/// not a row, not a timestamp, not which lane an event came from, and no
/// address is flagged.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_sweep_over_a_log_that_has_everything_changes_nothing(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    deliver(&pool, &all).await;
    assert_drawn(&pool, "webhook").await;
    let before = rows(&pool, true).await;

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&all)).await;
    let tip = node.lock().unwrap().tip as i64;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        report,
        Report {
            from_slot: 1,
            through_slot: Some(tip),
            tip,
            signatures: 4,
            fetched: 4,
            unchanged: 4,
            ..Report::default()
        }
    );
    assert!(report.is_noop());
    assert_eq!(rows(&pool, true).await, before);
    assert_drawn(&pool, "webhook").await;
    assert_eq!(raffles::drain(&pool).await, Drained::default());
    assert_eq!(swept(&pool).await.progress["corrections"], 0);
}

/// A transaction stored without its first event has all of its events after
/// the next sweep, and once the rebuild has run its raffle's rows are those
/// the complete log gives. No delivery could have done it: the log refuses
/// the whole transaction, because the event it holds sits at another index.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_transaction_stored_without_its_first_event_gets_all_of_them(pool: PgPool) {
    // One transaction creates the raffle and enters it.
    let mut whole = create(SLOT);
    let created = std::mem::replace(&mut whole.event, claim(SLOT).event);
    let whole = whole.emitting_first(created);
    let (request, fulfill) = (request_draw(SLOT + 2), fulfill_draw(SLOT + 3));
    let all = [&whole, &request, &fulfill];
    let complete = complete_log(&pool, &all).await;

    // As a reader that missed the create stored it: the claim alone, at 0.
    let mut partial = create(SLOT);
    partial.event = claim(SLOT).event;
    deliver(&pool, &[&partial, &request, &fulfill]).await;
    raffles::drain(&pool).await;
    assert_eq!(total_entries(&pool).await, None);
    assert_eq!(
        logged(&pool, &whole.signature).await,
        [(0, "EntriesClaimed".to_string(), SLOT as i64)]
    );
    let lane = pipeline(&pool, "webhook", Some(follower(PROGRAM)));
    let refused = lane.handle(&whole.fetched()).await.unwrap();
    assert_eq!(refused.raffles.contradicted, 1);
    assert_eq!(logged(&pool, &whole.signature).await.len(), 1);

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&all)).await;
    let tip = node.lock().unwrap().tip as i64;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        report,
        Report {
            from_slot: 1,
            through_slot: Some(tip),
            tip,
            signatures: 3,
            fetched: 3,
            unchanged: 2,
            replaced: 1,
            events_deleted: 1,
            events_restored: 2,
            ..Report::default()
        }
    );
    // Replaced transactions are counted apart from recovered ones.
    assert_eq!((report.recovered, report.corrections()), (0, 1));
    assert_eq!(
        logged(&pool, &whole.signature).await,
        [
            (0, "RaffleCreated".to_string(), SLOT as i64),
            (1, "EntriesClaimed".to_string(), SLOT as i64),
        ]
    );
    let state = swept(&pool).await;
    assert_eq!(
        (&state.progress["replaced"], &state.progress["recovered"]),
        (&json!(1), &json!(0))
    );

    tokio::time::timeout(Duration::from_secs(1), raffles.rebuild_signal().notified())
        .await
        .expect("the sweep wakes the rebuild task");
    assert_eq!(raffles::drain(&pool).await.rebuilt, 1);
    assert_eq!(rows(&pool, false).await, complete);
    assert_eq!(total_entries(&pool).await, Some(1));
}

/// A failed transaction ran nothing. One the log holds nothing of is counted
/// and never fetched; one the log holds events of — a lane read it on a fork
/// where it succeeded — is fetched, and those events go.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_failed_transaction_is_fetched_only_where_the_log_holds_it(pool: PgPool) {
    let create = create(SLOT);
    let unknown = claim_by(5, SLOT + 1, 21, 0);
    let forked = claim_by(6, SLOT + 2, 22, 0);
    let complete = complete_log(&pool, &[&create]).await;

    deliver(&pool, &[&create, &forked]).await;
    assert_eq!(total_entries(&pool).await, Some(1));

    let mut chain = Chain::of(&[&create]);
    chain.finalize_failed(&unknown);
    chain.finalize_failed(&forked);
    let tip = chain.tip as i64;
    let raffles = follower(PROGRAM);
    let (das, node) = node(chain).await;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        report,
        Report {
            from_slot: 1,
            through_slot: Some(tip),
            tip,
            signatures: 3,
            failed: 1,
            fetched: 2,
            unchanged: 1,
            replaced: 1,
            events_deleted: 1,
            ..Report::default()
        }
    );
    assert_eq!(
        fetched(&node),
        [create.signature.clone(), forked.signature.clone()]
    );
    assert!(logged(&pool, &forked.signature).await.is_empty());
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);
    assert_eq!(total_entries(&pool).await, Some(0));
    // Failed or not, the slot is read: the checkpoint is past it.
    assert_eq!(
        swept(&pool).await.checkpoint.unwrap().slot,
        (SLOT + 2) as i64
    );
}

/// Events of a transaction the finalized chain does not have at all are
/// deleted, and counted apart — but only on the word of a node that has seen
/// the slot the run began at, given twice, and on the finalized block of the
/// slot the log holds them in, which does not hold the transaction. Short of
/// that the events stay and the signature is asked after again, although the
/// checkpoint has passed it.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn events_of_a_transaction_the_finalized_chain_lacks_are_removed(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let complete = complete_log(&pool, &all).await;
    // Read by a lane on a fork that was dropped.
    let stray = claim_by(7, SLOT + 1, 21, 1);
    deliver(&pool, &[&create, &claim, &stray, &request, &fulfill]).await;
    raffles::drain(&pool).await;
    assert_ne!(rows(&pool, false).await, complete);

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&all)).await;
    let left = |report: &Report| (report.pending, report.removed, report.corrections());
    let held = || async { !logged(&pool, &stray.signature).await.is_empty() };

    // The node has it, and it is not final: it may yet be.
    node.lock().unwrap().statuses.insert(
        stray.signature.clone(),
        json!({"slot": SLOT + 40, "confirmationStatus": "confirmed"}),
    );
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!((report.signatures, report.unchanged), (4, 4));
    assert_eq!(left(&report), (1, 0, 0));
    assert!(held().await);
    let state = swept(&pool).await;
    assert_eq!(
        to_ask_after(&pool).await,
        std::slice::from_ref(&stray.signature)
    );
    assert_eq!(state.progress["pending"], 1);
    assert_eq!(state.checkpoint.unwrap().slot, (SLOT + 3) as i64);

    // The node does not know it, and has not seen the slot the run began at.
    // The signature lies behind the checkpoint by now, and is asked after all
    // the same.
    {
        let mut chain = node.lock().unwrap();
        chain.statuses.clear();
        chain.status_slot = Some(chain.tip - 1);
    }
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(report.from_slot, (SLOT + 4) as i64);
    assert_eq!((report.signatures, left(&report)), (0, (1, 0, 0)));
    assert!(held().await);
    let statuses = asked(&node, "getSignatureStatuses");
    assert_eq!(statuses.len(), 2);
    for params in statuses {
        assert_eq!(params[0], json!([stray.signature]));
        assert_eq!(params[1]["searchTransactionHistory"], true);
    }
    // No block was read yet: a block is what a removal rests on, and no
    // answer so far has been "it is not there".
    assert!(asked(&node, "getBlock").is_empty());

    // Finalized by one answer, and not there by the next: no last word.
    {
        let mut chain = node.lock().unwrap();
        chain.status_slot = None;
        chain.statuses.insert(
            stray.signature.clone(),
            json!({"slot": SLOT + 1, "confirmationStatus": "finalized"}),
        );
    }
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!((left(&report), report.fetched), ((1, 0, 0), 0));
    assert!(held().await);
    assert_eq!(
        to_ask_after(&pool).await,
        std::slice::from_ref(&stray.signature)
    );

    // A node that is caught up knows nothing of it, by either answer, and
    // the finalized block of its slot holds the claim and not it.
    node.lock().unwrap().statuses.clear();
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(left(&report), (0, 1, 1));
    assert_eq!(
        asked(&node, "getBlocksWithLimit"),
        [json!([SLOT + 1, 1, {"commitment": "finalized"}])]
    );
    let blocks = asked(&node, "getBlock");
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0][0], json!(SLOT + 1));
    assert_eq!(blocks[0][1]["commitment"], "finalized");
    assert_eq!(blocks[0][1]["transactionDetails"], "signatures");
    assert_eq!(
        (report.events_deleted, report.replaced, report.recovered),
        (1, 0, 0)
    );
    assert!(!held().await);
    assert_eq!(fetched(&node).last(), Some(&stray.signature));
    let state = swept(&pool).await;
    assert!(to_ask_after(&pool).await.is_empty());
    assert_eq!(state.progress["removed"], 1);

    tokio::time::timeout(Duration::from_secs(1), raffles.rebuild_signal().notified())
        .await
        .expect("the sweep wakes the rebuild task");
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);

    // And nothing is asked after once nothing is left over.
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert!(report.is_noop());
    assert_eq!(asked(&node, "getSignatureStatuses").len(), 4);
}

/// What the listing lacks is not thereby gone. A transaction the chain
/// finalized in another slot than the lane read it in is settled where the
/// chain has it, and one the node serves after saying it does not know it is
/// left as it is.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_signature_the_listing_lacks_is_settled_by_its_transaction(pool: PgPool) {
    let create = create(SLOT);
    // Read on a fork in one slot, finalized four slots on.
    let (read, landed) = (claim(SLOT + 1), claim(SLOT + 5));
    // In the log and on the chain, and in neither the listing nor the
    // statuses of the node that is asked.
    let unlisted = claim_by(8, SLOT + 2, 22, 1);
    let complete = complete_log(&pool, &[&create, &unlisted, &landed]).await;
    deliver(&pool, &[&create, &read, &unlisted]).await;

    let mut chain = Chain::of(&[&create]);
    chain.tip = SLOT + 40;
    chain
        .answers
        .insert(landed.signature.clone(), landed.answer());
    chain.statuses.insert(
        landed.signature.clone(),
        json!({"slot": SLOT + 5, "confirmationStatus": "finalized"}),
    );
    chain
        .answers
        .insert(unlisted.signature.clone(), unlisted.answer());
    let raffles = follower(PROGRAM);
    let (das, _node) = node(chain).await;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        report,
        Report {
            from_slot: 1,
            through_slot: Some((SLOT + 40) as i64),
            tip: (SLOT + 40) as i64,
            signatures: 1,
            fetched: 3,
            unchanged: 2,
            replaced: 1,
            events_deleted: 1,
            events_restored: 1,
            ..Report::default()
        }
    );
    assert_eq!(
        logged(&pool, &landed.signature).await,
        [(0, "EntriesClaimed".to_string(), (SLOT + 5) as i64)]
    );
    assert_eq!(logged(&pool, &unlisted.signature).await.len(), 1);
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);
}

/// Nothing is skipped. A transaction the node does not serve whole — no
/// meta, no inner instructions, another slot than it was listed in, another
/// outcome than it was listed with, or not at all — ends the run with the
/// checkpoint before it, and the run says so in its row. The next one starts
/// from the same place.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_run_stops_at_what_it_cannot_read_and_begins_there_again(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let complete = complete_log(&pool, &all).await;

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&all)).await;
    let program = pk(PROGRAM);
    let unreadable = |change: &dyn Fn(&mut Value)| {
        let mut answer = request.answer();
        change(&mut answer);
        answer
    };
    let cases: [(&str, Value); 6] = [
        (
            "does not say what became of it",
            unreadable(&|answer| answer["meta"] = Value::Null),
        ),
        (
            "does not say what became of it",
            unreadable(&|answer| answer["meta"]["innerInstructions"] = Value::Null),
        ),
        (
            "listed in slot",
            unreadable(&|answer| answer["slot"] = json!(SLOT + 9)),
        ),
        (
            "listed as failed and fetched as succeeded",
            // The transaction as it is: the listing is what says otherwise.
            unreadable(&|answer| answer["meta"]["err"] = Value::Null),
        ),
        (
            "listed as succeeded and fetched as failed",
            // And the other way round.
            unreadable(&|answer| answer["meta"]["err"] = failure()),
        ),
        ("the node has no such transaction", Value::Null),
    ];
    for (index, (why, answer)) in cases.into_iter().enumerate() {
        {
            let mut chain = node.lock().unwrap();
            chain.answers.insert(request.signature.clone(), answer);
            // The fourth case needs a listing that calls it failed.
            let listed = chain
                .listed
                .iter_mut()
                .find(|l| l.signature == request.signature)
                .unwrap();
            listed.failed = why.starts_with("listed as failed");
        }
        if index == 3 {
            // A failed transaction is fetched only where the log holds it.
            deliver(&pool, &[&request]).await;
        }
        let error = sweep::run(&pool, &das, &raffles).await.unwrap_err();
        let error = format!("{error:#}");
        assert!(error.contains(why), "{why}: {error}");
        assert!(error.contains(&request.signature), "{why}: {error}");

        let state = swept(&pool).await;
        assert_eq!(state.status, "failed", "{why}");
        assert_eq!(state.last_error.as_deref(), Some(error.as_str()), "{why}");
        // The slot before it, and no further: not past the one it could not
        // read, though the listing went on to a transaction it could.
        assert_eq!(state.checkpoint.unwrap().slot, (SLOT + 1) as i64, "{why}");
        assert!(logged(&pool, &fulfill.signature).await.is_empty(), "{why}");
        // Tried again at the cadence, not on every tick.
        assert!(!sweep::due(&pool, &program, Duration::from_secs(600)).await);
        assert!(sweep::due(&pool, &program, Duration::ZERO).await);
        if index == 3 {
            sqlx::query("DELETE FROM raffle_events WHERE signature = $1")
                .bind(&request.signature)
                .execute(&pool)
                .await
                .unwrap();
        }
    }
    // What the first run read before it stopped is in the log, and counted.
    assert_eq!(count(&pool, "raffle_events").await, 2);

    {
        let mut chain = node.lock().unwrap();
        chain.answers.clear();
        chain.listed.iter_mut().for_each(|l| l.failed = false);
    }
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(report.from_slot, (SLOT + 2) as i64);
    assert_eq!((report.signatures, report.recovered), (2, 2));
    let state = swept(&pool).await;
    assert_eq!((state.status.as_str(), state.last_error), ("done", None));
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);
}

/// A backlog is read in turns of the budget, the oldest first, and a turn is
/// never cut inside a slot: the checkpoint can only stand between two. A run
/// that leaves signatures behind is due again at once.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_backlog_is_read_in_turns_and_never_cut_inside_a_slot(pool: PgPool) {
    let create = create(SLOT);
    let crowded = [
        claim_by(2, SLOT + 1, 20, 0),
        claim_by(5, SLOT + 1, 21, 1),
        claim_by(6, SLOT + 1, 22, 2),
    ];
    let (next, last) = (claim_by(7, SLOT + 2, 23, 3), claim_by(8, SLOT + 3, 24, 4));
    let all = [&create, &crowded[0], &crowded[1], &crowded[2], &next, &last];
    let complete = complete_log(&pool, &all).await;

    let mut chain = Chain::of(&all);
    // Two a page, so the listing is paged through as well.
    chain.page = 2;
    let tip = chain.tip as i64;
    let raffles = follower(PROGRAM);
    let (das, node) = node(chain).await;
    let program = pk(PROGRAM);

    // Two transactions a turn: the create and the first of its slot's three
    // claims, and so the other two with it.
    let first = sweep::run_with(&pool, &das, &raffles, 2).await.unwrap();
    assert_eq!(
        first,
        Report {
            from_slot: 1,
            through_slot: Some((SLOT + 1) as i64),
            tip,
            signatures: 4,
            fetched: 4,
            recovered: 4,
            events_recovered: 4,
            behind: true,
            ..Report::default()
        }
    );
    let read: Vec<String> = all[..4].iter().map(|tx| tx.signature.clone()).collect();
    assert_eq!(fetched(&node), read);
    let state = swept(&pool).await;
    assert_eq!(
        (state.status.as_str(), state.finished_at, state.last_error),
        ("running", None, None)
    );
    assert_eq!(state.progress["behind"], true);
    assert_eq!(
        state.checkpoint,
        Some(sweep_state::Checkpoint {
            signature: crowded[2].signature.clone(),
            slot: (SLOT + 1) as i64,
        })
    );
    assert!(sweep::due(&pool, &program, Duration::from_secs(3_600)).await);

    let second = sweep::run_with(&pool, &das, &raffles, 2).await.unwrap();
    assert_eq!(
        second,
        Report {
            from_slot: (SLOT + 2) as i64,
            through_slot: Some(tip),
            tip,
            signatures: 2,
            fetched: 2,
            recovered: 2,
            events_recovered: 2,
            ..Report::default()
        }
    );
    assert_eq!(swept(&pool).await.status, "done");
    assert!(!sweep::due(&pool, &program, Duration::from_secs(3_600)).await);
    // Each signature once, across both runs.
    let signatures: Vec<String> = all.iter().map(|tx| tx.signature.clone()).collect();
    assert_eq!(fetched(&node), signatures);
    assert_eq!(raffles::drain(&pool).await, Drained::default());
    assert_eq!(rows(&pool, false).await, complete);
}

/// Two ingesters overlap during a deploy, and each runs the sweep. The row is
/// the run's that began last: a run that began before it and ends while it is
/// under way does its work and leaves the row alone. Its outcome there would
/// read as the later run's end, and that one cut short would leave the job
/// waiting out its interval where it is due at once.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_run_that_ends_after_another_began_leaves_the_row_to_it(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    deliver(&pool, &all).await;
    raffles::drain(&pool).await;
    let raffles = follower(PROGRAM);
    let program = pk(PROGRAM);
    let (das, node) = node(Chain::of(&all)).await;
    let tip = node.lock().unwrap().tip as i64;
    let interval = Duration::from_secs(600);

    // Holds the run where its checkpoint first moves, for as long as this
    // transaction has the lock that move takes.
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1, 0)")
        .bind(sweep_state::LOCK_CLASS)
        .execute(&mut *gate)
        .await
        .unwrap();
    let first = tokio::spawn({
        let (pool, das, raffles) = (pool.clone(), das.clone(), raffles.clone());
        async move { sweep::run(&pool, &das, &raffles).await }
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                WHERE datname = current_database() AND wait_event = 'advisory')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        if waiting {
            break;
        }
        assert!(Instant::now() < deadline, "the run never got there");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // The other ingester's run begins, and the first one ends.
    let later = at(SLOT + 1_000);
    sweep_state::begin(&pool, &program, later).await.unwrap();
    gate.rollback().await.unwrap();
    let report = first.await.unwrap().unwrap();
    assert_eq!(
        (report.unchanged, report.through_slot, report.behind),
        (4, Some(tip), false)
    );

    // What it did stands, and the row is still the other run's, under way:
    // cut short now, the job is due at once.
    let state = swept(&pool).await;
    assert_eq!(
        state.checkpoint,
        Some(sweep_state::Checkpoint {
            signature: fulfill.signature.clone(),
            slot: (SLOT + 3) as i64,
        })
    );
    assert_eq!(
        (state.status.as_str(), state.started_at, state.finished_at),
        ("running", Some(later), None)
    );
    assert!(sweep::due(&pool, &program, interval).await);

    // The run that is the last to begin ends the row, as any run alone does.
    sweep::run(&pool, &das, &raffles).await.unwrap();
    let state = swept(&pool).await;
    assert_eq!(state.status, "done");
    assert!(state.finished_at.is_some());
    assert!(!sweep::due(&pool, &program, interval).await);
}

/// A run reads from the program's first slot to the slot the cluster had
/// finalized when it began: nothing older is the program's, and nothing newer
/// is taken up before a node has called it final.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_run_reads_from_the_programs_first_slot_to_the_finalized_one(pool: PgPool) {
    // The address was named by a transaction before the program was there.
    let before = claim_by(9, SLOT, 29, 9);
    let [_, claim, request, fulfill] = lifecycle();
    let mut chain = Chain::of(&[&before, &claim, &request, &fulfill]);
    // The node that is asked for the slot is behind the one that lists.
    chain.tip = SLOT + 2;
    let raffles = Raffles::new(RafflesProgram {
        program_id: pk(PROGRAM),
        deploy_slot: SLOT + 1,
    })
    .unwrap();
    let (das, node) = node(chain).await;

    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        (report.from_slot, report.through_slot, report.signatures),
        ((SLOT + 1) as i64, Some((SLOT + 2) as i64), 2)
    );
    assert_eq!(
        fetched(&node),
        [claim.signature.clone(), request.signature.clone()]
    );
    assert_eq!(
        swept(&pool).await.checkpoint.unwrap().slot,
        (SLOT + 2) as i64
    );

    node.lock().unwrap().tip = SLOT + 40;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        (report.from_slot, report.signatures, report.recovered),
        ((SLOT + 3) as i64, 1, 1)
    );
    assert_eq!(fetched(&node).last(), Some(&fulfill.signature));
    assert!(logged(&pool, &before.signature).await.is_empty());
}

/// A checkpoint put back by hand stands on a signature of the log's, in the
/// slot the log holds it in. That is a lane's reading, and the chain may
/// have finalized the transaction slots later, among the slots to be read
/// again. The node ends the listing at that signature wherever the chain has
/// it, so the run asks on from there and goes by the slot: what the chain
/// has between the two is read, a transaction no lane delivered included.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_checkpoint_on_a_signature_finalized_later_passes_nothing(pool: PgPool) {
    // README's statement for reading again from one slot on ("Moving the
    // checkpoint by hand"), as written there but for the slot, bound here.
    const FROM_ONE_SLOT_ON: &str = "UPDATE raffle_job_state \
           SET cursor = coalesce( \
                   (SELECT jsonb_build_object('signature', e.signature, 'slot', e.slot) \
                      FROM raffle_events e \
                     WHERE e.slot < $1 \
                     ORDER BY e.slot DESC LIMIT 1), \
                   '{}'::jsonb), \
               finished_at = NULL \
         WHERE kind = 'signature_sweep'";
    let create = create(SLOT);
    // Read on a fork in one slot, finalized three slots on.
    let (read, landed) = (claim(SLOT + 1), claim(SLOT + 4));
    // On the chain between the two, and delivered by no lane.
    let dropped = claim_by(8, SLOT + 2, 22, 1);
    let newest = claim_by(9, SLOT + 6, 23, 2);
    let finalized = [&create, &dropped, &landed, &newest];
    let complete = complete_log(&pool, &finalized).await;
    deliver(&pool, &[&create, &read, &newest]).await;

    // The checkpoint goes onto the newest transaction the log has from
    // before the slot to read again: the one a lane read on the fork.
    let program = pk(PROGRAM);
    sweep_state::begin(&pool, &program, at(SLOT)).await.unwrap();
    sqlx::query(FROM_ONE_SLOT_ON)
        .bind((SLOT + 2) as i64)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        swept(&pool).await.checkpoint,
        Some(sweep_state::Checkpoint {
            signature: read.signature.clone(),
            slot: (SLOT + 1) as i64,
        })
    );

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&finalized)).await;
    let tip = node.lock().unwrap().tip as i64;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        report,
        Report {
            from_slot: (SLOT + 2) as i64,
            through_slot: Some(tip),
            tip,
            signatures: 3,
            fetched: 3,
            unchanged: 1,
            recovered: 1,
            events_recovered: 1,
            replaced: 1,
            events_deleted: 1,
            events_restored: 1,
            ..Report::default()
        }
    );
    assert_eq!(
        fetched(&node),
        [
            dropped.signature.clone(),
            landed.signature.clone(),
            newest.signature.clone()
        ]
    );
    assert_eq!(
        logged(&pool, &dropped.signature).await,
        [(0, "EntriesClaimed".to_string(), (SLOT + 2) as i64)]
    );
    assert_eq!(
        logged(&pool, &landed.signature).await,
        [(0, "EntriesClaimed".to_string(), (SLOT + 4) as i64)]
    );

    // The node ended the listing at the checkpoint's signature, in the slot
    // the chain has it in. The run asked for the one entry from there on,
    // found it above the slots already read, and read on without it.
    let listings: Vec<(Value, Value, Value)> = asked(&node, "getSignaturesForAddress")
        .iter()
        .map(|params| {
            let options = &params[1];
            (
                options["before"].clone(),
                options["until"].clone(),
                options["limit"].clone(),
            )
        })
        .collect();
    assert_eq!(
        listings,
        [
            (Value::Null, json!(read.signature), json!(1_000)),
            (json!(newest.signature), json!(read.signature), json!(1_000)),
            (json!(newest.signature), Value::Null, json!(1)),
            (json!(landed.signature), Value::Null, json!(1_000)),
        ]
    );

    assert_eq!(
        swept(&pool).await.checkpoint,
        Some(sweep_state::Checkpoint {
            signature: newest.signature.clone(),
            slot: (SLOT + 6) as i64,
        })
    );
    assert!(to_ask_after(&pool).await.is_empty());
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);
}

/// An event is dated by the chain: its transaction's own block time, the
/// listing's, or the slot's. Where none of them has one the run stops, and
/// no time is made up.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn an_event_is_dated_by_the_chain_or_the_run_stops(pool: PgPool) {
    let create = create(SLOT);
    let mut undated = create.answer();
    undated.as_object_mut().unwrap().remove("blockTime");
    let mut chain = Chain::of(&[&create]);
    chain.answers.insert(create.signature.clone(), undated);
    let raffles = follower(PROGRAM);
    let (das, node) = node(chain).await;
    let stored = || async {
        let time: Option<DateTime<Utc>> =
            sqlx::query_scalar("SELECT block_time FROM raffle_events")
                .fetch_optional(&pool)
                .await
                .unwrap();
        time
    };

    // The listing's.
    sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(stored().await, Some(at(SLOT)));
    assert!(asked(&node, "getBlockTime").is_empty());

    // The slot's, where the listing has none either.
    clear(&pool).await;
    {
        let mut chain = node.lock().unwrap();
        chain.listing_times = false;
        chain.block_time = Some(T0 + 77);
    }
    sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(stored().await, Utc.timestamp_opt(T0 + 77, 0).single());
    assert_eq!(asked(&node, "getBlockTime"), [json!([SLOT])]);

    // Nobody's.
    clear(&pool).await;
    node.lock().unwrap().block_time = None;
    let error = sweep::run(&pool, &das, &raffles).await.unwrap_err();
    assert!(format!("{error:#}").contains("no block time"), "{error:#}");
    assert_eq!(stored().await, None);
    assert_eq!(swept(&pool).await.checkpoint, None);
}

/// The schedule runs the sweep where the cluster has the program, and that
/// alone decides it: with every NFT job turned off it is the one job left,
/// and without a program, or with its own knob at zero, there is none.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_schedule_sweeps_where_there_is_a_program(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let (das, node) = node(Chain::of(&all)).await;
    let cadence = |sweep_interval_secs: u64| Cadence {
        reconcile: ReconcileConfig {
            interval_secs: 0,
            deep_interval_secs: 0,
            rps: 10,
            tip_interval_secs: 0,
        },
        rarity: RarityConfig { interval_secs: 0 },
        raffles: RafflesConfig {
            sweep_interval_secs,
        },
    };
    let lane = Lane::webhook(Cluster::Devnet);

    // Nothing to run: the schedule ends at once, and asks the node nothing.
    for (interval, raffles) in [(600, None), (0, Some(follower(PROGRAM)))] {
        let (_stop, shutdown) = watch::channel(false);
        let idle = schedule::run(
            pool.clone(),
            das.clone(),
            lane,
            cadence(interval),
            raffles,
            Arc::default(),
            shutdown,
        );
        tokio::time::timeout(Duration::from_secs(1), idle)
            .await
            .expect("a schedule with no job returns");
    }
    assert!(node.lock().unwrap().requests.is_empty());

    let raffles = follower(PROGRAM);
    let nudge = Arc::new(tokio::sync::Notify::new());
    let (stop, shutdown) = watch::channel(false);
    let task = tokio::spawn(schedule::run(
        pool.clone(),
        das,
        lane,
        cadence(600),
        Some(raffles.clone()),
        nudge.clone(),
        shutdown,
    ));
    // A lane connected: the first pass does not wait for the tick. The sweep
    // never ran for this program, so it is due.
    nudge.notify_one();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let state = sweep_state::state(&pool, &pk(PROGRAM)).await.unwrap();
        if state.is_some_and(|state| state.status == "done") {
            break;
        }
        assert!(Instant::now() < deadline, "the schedule never swept");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(swept(&pool).await.progress["recovered"], 4);
    assert_drawn(&pool, "reconcile").await;
    // Not due again on the next connect: one run, one fetch a signature.
    nudge.notify_one();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(fetched(&node).len(), 4);

    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the schedule stops on shutdown")
        .unwrap();
}

/// The checkpoint passes nothing unasked. A run that ends past a slot — here
/// on a transaction the node does not serve — has already put the slot's
/// signatures it could not verify on the list, in the transaction that moved
/// the checkpoint. It asks after them before it ends, and where that comes
/// to nothing, here because the node that answers is behind, the next run
/// starts beyond that slot and asks after them by name all the same.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_run_that_ends_past_a_slot_leaves_its_signatures_to_be_asked_after(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let complete = complete_log(&pool, &all).await;
    // Read by a lane on a fork that was dropped, in a slot the run passes
    // before it ends.
    let stray = claim_by(7, SLOT + 1, 21, 1);
    deliver(&pool, &[&create, &claim, &stray, &request, &fulfill]).await;
    raffles::drain(&pool).await;

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&all)).await;
    {
        let mut chain = node.lock().unwrap();
        chain.answers.insert(request.signature.clone(), Value::Null);
        chain.status_slot = Some(chain.tip - 1);
    }
    let error = sweep::run(&pool, &das, &raffles).await.unwrap_err();
    assert!(
        format!("{error:#}").contains("the node has no such transaction"),
        "{error:#}"
    );
    // It asked, of a node that had no word to give, and fetched nothing on
    // that.
    assert_eq!(
        asked(&node, "getSignatureStatuses")[0][0],
        json!([stray.signature])
    );
    assert!(!fetched(&node).contains(&stray.signature));
    let state = swept(&pool).await;
    assert_eq!(state.status, "failed");
    assert_eq!(state.checkpoint.unwrap().slot, (SLOT + 1) as i64);
    assert_eq!(
        to_ask_after(&pool).await,
        std::slice::from_ref(&stray.signature)
    );
    assert!(!logged(&pool, &stray.signature).await.is_empty());

    // The node serves it again, and the one that answers has caught up. The
    // run reads from the slot after the checkpoint, which the stray is
    // behind.
    {
        let mut chain = node.lock().unwrap();
        chain.answers.clear();
        chain.status_slot = None;
    }
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(report.from_slot, (SLOT + 2) as i64);
    assert_eq!(
        (report.signatures, report.removed, report.pending),
        (2, 1, 0)
    );
    assert!(logged(&pool, &stray.signature).await.is_empty());
    assert!(to_ask_after(&pool).await.is_empty());
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);
}

/// A delivery that comes after the sweep has read its slot is asked after by
/// the next run, by name: the one the sweep removed and a lane wrote back,
/// which the chain still does not have, and one the chain has, which stays.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_delivery_behind_the_checkpoint_is_asked_after_by_the_next_run(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let complete = complete_log(&pool, &all).await;
    let stray = claim_by(7, SLOT + 1, 21, 1);
    // The request reaches no lane before the sweep, and the node's listing
    // lacks it too: nothing knows of it yet.
    deliver(&pool, &[&create, &claim, &stray, &fulfill]).await;
    raffles::drain(&pool).await;

    let raffles = follower(PROGRAM);
    let mut chain = Chain::of(&[&create, &claim, &fulfill]);
    chain
        .answers
        .insert(request.signature.clone(), request.answer());
    chain.statuses.insert(
        request.signature.clone(),
        json!({"slot": SLOT + 2, "confirmationStatus": "finalized"}),
    );
    let (das, node) = node(chain).await;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!((report.removed, report.pending), (1, 0));
    assert!(logged(&pool, &stray.signature).await.is_empty());
    let state = swept(&pool).await;
    assert_eq!(state.checkpoint.unwrap().slot, (SLOT + 3) as i64);
    assert!(to_ask_after(&pool).await.is_empty());

    // Both arrive now, minutes late, behind the checkpoint. A delivery only
    // adds to the log, so both are written, and both are on the list.
    deliver(&pool, &[&stray, &request]).await;
    assert!(!logged(&pool, &stray.signature).await.is_empty());
    let mut both = vec![stray.signature.clone(), request.signature.clone()];
    both.sort();
    assert_eq!(to_ask_after(&pool).await, both);
    // Delivered again, they store nothing and change nothing.
    deliver(&pool, &[&stray, &request]).await;
    assert_eq!(to_ask_after(&pool).await.len(), 2);

    // The next run lists nothing new and asks after the two. The chain does
    // not have the one and has the other as the log holds it.
    let before = fetched(&node).len();
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        (
            report.signatures,
            report.removed,
            report.unchanged,
            report.pending
        ),
        (0, 1, 1, 0)
    );
    assert_eq!(fetched(&node).len(), before + 2);
    assert!(logged(&pool, &stray.signature).await.is_empty());
    assert_eq!(logged(&pool, &request.signature).await.len(), 1);
    assert!(to_ask_after(&pool).await.is_empty());
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);

    // And then nothing is left to ask.
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert!(report.is_noop());
    assert_eq!(fetched(&node).len(), before + 2);
}

/// A node that has not seen the slot the log holds a signature in has no
/// word on it, whatever slot the run began at. A signature on the list is
/// behind the checkpoint, and a run whose first answer comes from a node
/// further behind than that begins at a finalized slot below it: an answer
/// given between the two is not "the chain does not have it".
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_node_behind_the_slot_a_signature_is_held_in_has_no_word_on_it(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    // Read by a lane on a fork that was dropped.
    let stray = claim_by(7, SLOT + 1, 21, 1);
    deliver(&pool, &[&create, &claim, &stray, &request, &fulfill]).await;
    raffles::drain(&pool).await;

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&all)).await;
    // The node has it, not final, so the first run leaves it on the list
    // with the checkpoint past its slot.
    node.lock().unwrap().statuses.insert(
        stray.signature.clone(),
        json!({"slot": SLOT + 1, "confirmationStatus": "confirmed"}),
    );
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!((report.pending, report.removed), (1, 0));
    assert_eq!(
        to_ask_after(&pool).await,
        std::slice::from_ref(&stray.signature)
    );
    assert_eq!(
        swept(&pool).await.checkpoint.unwrap().slot,
        (SLOT + 3) as i64
    );

    // The next run's finalized slot comes from a node that is behind the
    // stray's slot, and the statuses from one between the two, which does
    // not know the signature. It has not seen the slot it would be in.
    let fetches = fetched(&node).len();
    {
        let mut chain = node.lock().unwrap();
        chain.statuses.clear();
        chain.tip = SLOT - 5;
        chain.status_slot = Some(SLOT);
    }
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(report.tip, (SLOT - 5) as i64);
    assert_eq!(
        (report.signatures, report.pending, report.removed),
        (0, 1, 0)
    );
    assert_eq!(logged(&pool, &stray.signature).await.len(), 1);
    assert_eq!(
        to_ask_after(&pool).await,
        std::slice::from_ref(&stray.signature)
    );
    // Nor was the transaction asked for: there was no first word to confirm.
    assert_eq!(fetched(&node).len(), fetches);

    // Once the node that answers has seen that slot, its word counts.
    node.lock().unwrap().status_slot = Some(SLOT + 1);
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!((report.pending, report.removed), (0, 1));
    assert!(logged(&pool, &stray.signature).await.is_empty());
    assert!(to_ask_after(&pool).await.is_empty());
}

/// What a run asks after by name is fetched from the same budget as the
/// listing, after it, with a share of its own whatever the listing took: a
/// backlog of the listing does not leave a signature the sweep owes an answer
/// on waiting for as long as it lasts. Once the budget is spent the rest keep
/// their place on the list, untouched, and the run is due again at once —
/// unless it got a last word on none of what it fetched, when another turn at
/// once would go round the same list for nothing.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn what_is_asked_after_by_name_is_fetched_within_the_runs_budget(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let complete = complete_log(&pool, &all).await;
    // Four read by a lane on a fork that was dropped.
    let strays = [
        claim_by(7, SLOT + 1, 21, 1),
        claim_by(8, SLOT + 1, 22, 2),
        claim_by(9, SLOT + 1, 23, 3),
        claim_by(10, SLOT + 1, 24, 4),
    ];
    deliver(&pool, &all).await;
    deliver(&pool, &strays.iter().collect::<Vec<_>>()).await;
    raffles::drain(&pool).await;

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&all)).await;
    let program = pk(PROGRAM);
    let hour = Duration::from_secs(3_600);
    let held = || async {
        let mut held = 0;
        for stray in &strays {
            held += logged(&pool, &stray.signature).await.len();
        }
        held
    };

    // The listing takes all of the first run's four. The strays are on the
    // list, since the checkpoint has passed their slot, and one of them is
    // asked after all the same: that much is the list's own.
    let report = sweep::run_with(&pool, &das, &raffles, 4).await.unwrap();
    assert_eq!(
        (report.signatures, report.unchanged, report.fetched),
        (4, 4, 4)
    );
    assert_eq!(
        (report.pending, report.removed, report.behind),
        (3, 1, true)
    );
    assert_eq!(asked(&node, "getSignatureStatuses").len(), 1);
    assert_eq!(fetched(&node).len(), 5);
    assert_eq!((held().await, to_ask_after(&pool).await.len()), (3, 3));
    let state = swept(&pool).await;
    assert_eq!(
        (state.status.as_str(), state.finished_at),
        ("running", None)
    );
    assert!(sweep::due(&pool, &program, hour).await);

    // One transaction a run: one more is fetched and found absent, and the
    // other two are left as they are for the next.
    let report = sweep::run_with(&pool, &das, &raffles, 1).await.unwrap();
    assert_eq!(
        (
            report.signatures,
            report.pending,
            report.removed,
            report.behind
        ),
        (0, 2, 1, true)
    );
    assert_eq!(fetched(&node).len(), 6);
    assert_eq!((held().await, to_ask_after(&pool).await.len()), (2, 2));
    assert!(sweep::due(&pool, &program, hour).await);

    // A node that calls them final and does not serve them gives no last
    // word. A run that spends its budget on that is over, and waits for the
    // interval like any other.
    for stray in &strays {
        node.lock().unwrap().statuses.insert(
            stray.signature.clone(),
            json!({"slot": SLOT + 1, "confirmationStatus": "finalized"}),
        );
    }
    let report = sweep::run_with(&pool, &das, &raffles, 1).await.unwrap();
    assert_eq!(
        (report.pending, report.removed, report.behind),
        (2, 0, false)
    );
    assert_eq!(fetched(&node).len(), 7);
    assert_eq!((held().await, to_ask_after(&pool).await.len()), (2, 2));
    assert_eq!(swept(&pool).await.status, "done");
    assert!(!sweep::due(&pool, &program, hour).await);

    // With the budget for both, both get their turn. They were held in one
    // slot, and its block is read once for the two.
    node.lock().unwrap().statuses.clear();
    let blocks = asked(&node, "getBlock").len();
    let report = sweep::run_with(&pool, &das, &raffles, 5).await.unwrap();
    assert_eq!(
        (report.pending, report.removed, report.behind),
        (0, 2, false)
    );
    assert_eq!(fetched(&node).len(), 9);
    assert_eq!(asked(&node, "getBlock").len(), blocks + 1);
    assert_eq!(held().await, 0);
    assert!(to_ask_after(&pool).await.is_empty());
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);
}

/// The signatures asked after by name take turns. One the node gives no last
/// word on goes to the back once it was fetched for nothing, so with more of
/// them than a run's budget the runs still get to the ones behind — here to
/// the one the chain does not have, which is removed on the third run of one
/// transaction each, and would never have had a turn otherwise.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn signatures_with_no_last_word_do_not_keep_the_rest_from_their_turn(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let complete = complete_log(&pool, &all).await;
    let strays = [
        claim_by(7, SLOT + 1, 21, 1),
        claim_by(8, SLOT + 1, 22, 2),
        claim_by(9, SLOT + 1, 23, 3),
    ];
    deliver(&pool, &all).await;
    deliver(&pool, &strays.iter().collect::<Vec<_>>()).await;
    raffles::drain(&pool).await;
    // In the order a run takes signatures nobody has asked after: one slot,
    // so by signature.
    let mut order: Vec<String> = strays.iter().map(|tx| tx.signature.clone()).collect();
    order.sort();
    let [first, second, third] = [&order[0], &order[1], &order[2]];

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&all)).await;
    // The node calls the first two final and serves neither: no last word,
    // however often it is asked. The third it does not know at all.
    for stuck in [first, second] {
        node.lock().unwrap().statuses.insert(
            stuck.clone(),
            json!({"slot": SLOT + 1, "confirmationStatus": "finalized"}),
        );
    }
    let last_fetched = || fetched(&node).last().cloned().unwrap();

    // One transaction asked after by name in each run.
    let report = sweep::run_with(&pool, &das, &raffles, 4).await.unwrap();
    assert_eq!(
        (report.signatures, report.pending, report.removed),
        (4, 3, 0)
    );
    assert_eq!(&last_fetched(), first);
    let report = sweep::run_with(&pool, &das, &raffles, 1).await.unwrap();
    assert_eq!((report.pending, report.removed), (3, 0));
    assert_eq!(&last_fetched(), second);
    assert_eq!(fetched(&node).len(), 6);

    // The third has its turn before either of those is fetched again.
    let report = sweep::run_with(&pool, &das, &raffles, 1).await.unwrap();
    assert_eq!((report.pending, report.removed), (2, 1));
    assert_eq!(&last_fetched(), third);
    assert!(logged(&pool, third).await.is_empty());

    // And then they go round: the one fetched longest ago first.
    for stuck in [first, second, first] {
        let report = sweep::run_with(&pool, &das, &raffles, 1).await.unwrap();
        assert_eq!((report.pending, report.removed), (2, 0));
        assert_eq!(&last_fetched(), stuck);
        assert_eq!(logged(&pool, stuck).await.len(), 1);
    }
    let mut left = vec![first.clone(), second.clone()];
    left.sort();
    assert_eq!(to_ask_after(&pool).await, left);

    // Once the node disowns them they go, and the log is the chain's.
    node.lock().unwrap().statuses.clear();
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!((report.pending, report.removed), (0, 2));
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);
}

/// A node says "I do not know it" of a transaction the chain dropped, and in
/// the same words of one the chain has, in a part of its history the node
/// does not keep. Knowing older and newer transactions does not tell the two
/// apart, so nothing is removed on those words: only on the finalized block
/// of the slot the log holds the signature in. Here a transaction the chain
/// has, which a lane delivered behind the checkpoint, is kept through every
/// gap a node can have around it, and settled once the node has it back.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_node_without_the_block_of_a_signatures_slot_removes_nothing(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let complete = complete_log(&pool, &all).await;
    // The request reaches no lane before the sweep, and the node's listing
    // lacks it.
    deliver(&pool, &[&create, &claim, &fulfill]).await;
    raffles::drain(&pool).await;

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&[&create, &claim, &fulfill])).await;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!((report.signatures, report.unchanged), (3, 3));
    assert_eq!(
        swept(&pool).await.checkpoint.unwrap().slot,
        (SLOT + 3) as i64
    );

    // It arrives late, behind the checkpoint, and is to be asked after.
    deliver(&pool, &[&request]).await;
    let kept = || async {
        assert_eq!(logged(&pool, &request.signature).await.len(), 1);
        assert_eq!(
            to_ask_after(&pool).await,
            std::slice::from_ref(&request.signature)
        );
    };
    kept().await;
    let block_reads = |node: &Node| {
        (
            asked(node, "getBlocksWithLimit").last().cloned(),
            asked(node, "getBlock")
                .last()
                .map(|params| params[0].clone()),
        )
    };

    // The node is at the tip and knows the transactions before and after it,
    // which the sweep read from the finalized chain. It knows nothing of the
    // request's slot, by either answer, and does not have that slot's block:
    // the first block it has from there on was built on the very slot.
    let fetches = fetched(&node).len();
    node.lock().unwrap().lacks = Some((SLOT + 2, SLOT + 2));
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        (report.signatures, report.pending, report.removed),
        (0, 1, 0)
    );
    kept().await;
    // Asked for by name, and then for the blocks.
    assert_eq!(fetched(&node).len(), fetches + 1);
    assert_eq!(fetched(&node).last(), Some(&request.signature));
    assert_eq!(
        block_reads(&node),
        (
            Some(json!([SLOT + 2, 1, {"commitment": "finalized"}])),
            Some(json!(SLOT + 3))
        )
    );

    // A node that keeps nothing from before the checkpoint's slot answers
    // the same way, with the first block it keeps.
    node.lock().unwrap().lacks = Some((0, SLOT + 2));
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!((report.pending, report.removed), (1, 0));
    kept().await;
    assert_eq!(block_reads(&node).1, Some(json!(SLOT + 3)));

    // And one that serves the slot's block, with the request in it, while it
    // neither knows nor serves the request: its answers disagree.
    {
        let mut chain = node.lock().unwrap();
        chain.lacks = None;
        chain
            .in_blocks
            .insert(SLOT + 2, vec![request.signature.clone()]);
    }
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!((report.pending, report.removed), (1, 0));
    kept().await;
    assert_eq!(block_reads(&node).1, Some(json!(SLOT + 2)));

    // A node with its history, which has the request where the log holds it.
    {
        let mut chain = node.lock().unwrap();
        chain
            .answers
            .insert(request.signature.clone(), request.answer());
        chain.statuses.insert(
            request.signature.clone(),
            json!({"slot": SLOT + 2, "confirmationStatus": "finalized"}),
        );
    }
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        (report.pending, report.removed, report.unchanged),
        (0, 0, 1)
    );
    assert!(to_ask_after(&pool).await.is_empty());
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);
}

/// A fork that was dropped leaves its slots without a block, and a node has
/// one answer for a slot the chain skipped and for a block it does not keep.
/// What tells them apart is the first finalized block after the slot: built
/// on a block from before it, it says the chain did not take that slot.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_slot_the_chain_skipped_is_shown_by_the_block_built_past_it(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let complete = complete_log(&pool, &all).await;
    // Read by a lane on a fork of two slots, which the chain then skipped.
    let stray = claim_by(7, SLOT + 5, 21, 1);
    deliver(&pool, &[&create, &claim, &request, &fulfill, &stray]).await;
    raffles::drain(&pool).await;

    let raffles = follower(PROGRAM);
    let mut chain = Chain::of(&all);
    chain.skipped = BTreeSet::from([SLOT + 5, SLOT + 6]);
    // The node does not keep the two blocks after them either, so the first
    // one it has from there on says nothing of the slots in between.
    chain.lacks = Some((SLOT + 7, SLOT + 8));
    let (das, node) = node(chain).await;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        (report.signatures, report.pending, report.removed),
        (4, 1, 0)
    );
    assert_eq!(logged(&pool, &stray.signature).await.len(), 1);
    assert_eq!(asked(&node, "getBlock").last().unwrap()[0], json!(SLOT + 9));

    // With the block that was built past them, on the one before them.
    node.lock().unwrap().lacks = None;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!((report.pending, report.removed), (0, 1));
    assert!(logged(&pool, &stray.signature).await.is_empty());
    assert_eq!(
        asked(&node, "getBlocksWithLimit").last().unwrap()[0],
        json!(SLOT + 5)
    );
    assert_eq!(asked(&node, "getBlock").last().unwrap()[0], json!(SLOT + 7));
    assert!(to_ask_after(&pool).await.is_empty());
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);
}

/// Each signature is held against the block of its own slot. One in a part
/// of the chain's history the node does not keep stays where it is, and does
/// not keep a newer one, asked after in the same breath, from being removed
/// on a block the node does have.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_signature_the_node_cannot_decide_holds_back_no_other(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let complete = complete_log(&pool, &all).await;
    deliver(&pool, &all).await;
    raffles::drain(&pool).await;

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&all)).await;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert!(report.is_noop());

    // Two from a lane, minutes late, of forks that were dropped: behind the
    // checkpoint, so both are to be asked after.
    let (older, newer) = (claim_by(7, SLOT + 1, 21, 1), claim_by(8, SLOT + 3, 22, 2));
    deliver(&pool, &[&older, &newer]).await;
    assert_eq!(to_ask_after(&pool).await.len(), 2);

    // The node keeps nothing from before the newer one's slot.
    let statuses = asked(&node, "getSignatureStatuses").len();
    node.lock().unwrap().lacks = Some((0, SLOT + 2));
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        (report.signatures, report.pending, report.removed),
        (0, 1, 1)
    );
    assert_eq!(logged(&pool, &older.signature).await.len(), 1);
    assert!(logged(&pool, &newer.signature).await.is_empty());
    assert_eq!(
        to_ask_after(&pool).await,
        std::slice::from_ref(&older.signature)
    );
    // One request for the two, the older first.
    let asked_after = asked(&node, "getSignatureStatuses");
    assert_eq!(asked_after.len(), statuses + 1);
    assert_eq!(
        asked_after.last().unwrap()[0],
        json!([older.signature, newer.signature])
    );

    // Once the node has the older one's block, that one goes too.
    node.lock().unwrap().lacks = None;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!((report.pending, report.removed), (0, 1));
    assert!(to_ask_after(&pool).await.is_empty());
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);
}

/// A reading takes the place of what the log holds, and the events it has no
/// place for are deleted. So it is taken only from an answer every
/// instruction of which was read whole: one the reader had to pass over may
/// have been the event, and an answer short of it would delete an event the
/// chain has. The run stops there, with the log as it was.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn an_answer_with_an_instruction_that_cannot_be_read_deletes_nothing(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let complete = complete_log(&pool, &all).await;
    deliver(&pool, &all).await;
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&all)).await;
    // The claim's event, as the last inner instruction of its answer.
    let with_event = |change: &dyn Fn(&mut Value)| {
        let mut answer = claim.answer();
        let inner = answer["meta"]["innerInstructions"][0]["instructions"]
            .as_array_mut()
            .unwrap();
        change(inner.last_mut().unwrap());
        answer
    };
    let cases = [
        (
            // Passed over by the reader: the transaction reads as one that
            // emitted nothing.
            "does not say what became of it",
            with_event(&|event| {
                event.as_object_mut().unwrap().remove("programId");
            }),
        ),
        (
            // Read, and taken for something other than an event.
            "does not say what became of it",
            with_event(&|event| event["accounts"] = json!([7])),
        ),
        (
            "does not say what became of it",
            with_event(&|event| {
                event.as_object_mut().unwrap().remove("data");
            }),
        ),
        (
            // All there, by its shape, and an event without the account that
            // makes it one: read as something else, and not counted.
            "is not read as an event",
            with_event(&|event| event["accounts"] = json!([])),
        ),
        (
            "is not read as an event",
            with_event(&|event| event["accounts"] = json!([pk(WALLET)])),
        ),
        (
            // As a node gives an instruction of a program it knows: names,
            // and no bytes.
            "an instruction of the program without its data",
            with_event(&|event| {
                *event = json!({
                    "program": "raffles", "programId": pk(PROGRAM),
                    "parsed": {"type": "event", "info": {}}, "stackHeight": 2,
                })
            }),
        ),
    ];
    for (why, answer) in cases {
        node.lock()
            .unwrap()
            .answers
            .insert(claim.signature.clone(), answer);
        let error = sweep::run(&pool, &das, &raffles).await.unwrap_err();
        let error = format!("{error:#}");
        assert!(error.contains(why), "{why}: {error}");
        assert!(error.contains(&claim.signature), "{why}: {error}");
        // The slot before it, and the log as it was.
        let state = swept(&pool).await;
        assert_eq!(state.status, "failed", "{why}");
        assert_eq!(state.checkpoint.unwrap().slot, SLOT as i64, "{why}");
        assert_eq!(logged(&pool, &claim.signature).await.len(), 1, "{why}");
        raffles::drain(&pool).await;
        assert_eq!(rows(&pool, false).await, complete, "{why}");
    }

    node.lock().unwrap().answers.clear();
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert!(report.is_noop());
    assert_eq!((report.signatures, report.unchanged), (3, 3));
    assert_eq!(rows(&pool, false).await, complete);
}

/// A signature the run fails on goes to the back like one the node gave no
/// last word on, before the run ends. The next run would begin with it
/// otherwise, and a signature that fails every time would be all any run
/// ever asked after.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_signature_the_run_fails_on_does_not_keep_the_rest_from_their_turn(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let all = [&create, &claim, &request, &fulfill];
    let strays = [claim_by(7, SLOT + 1, 21, 1), claim_by(8, SLOT + 1, 22, 2)];
    deliver(&pool, &all).await;
    deliver(&pool, &strays.iter().collect::<Vec<_>>()).await;
    raffles::drain(&pool).await;
    // In the order a run takes signatures nobody has asked after.
    let mut order: Vec<&Tx> = strays.iter().collect();
    order.sort_by(|a, b| a.signature.cmp(&b.signature));
    let [first, second] = [order[0], order[1]];

    let raffles = follower(PROGRAM);
    let mut chain = Chain::of(&all);
    // The node serves the first one without its meta, every time.
    let mut unreadable = first.answer();
    unreadable["meta"] = Value::Null;
    chain.answers.insert(first.signature.clone(), unreadable);
    let (das, node) = node(chain).await;

    let error = sweep::run(&pool, &das, &raffles).await.unwrap_err();
    assert!(format!("{error:#}").contains(&first.signature));
    assert_eq!(fetched(&node).last(), Some(&first.signature));
    assert_eq!(swept(&pool).await.status, "failed");
    assert_eq!(to_ask_after(&pool).await.len(), 2);

    // The next run fails on it too, after the other has had its turn.
    let error = sweep::run(&pool, &das, &raffles).await.unwrap_err();
    assert!(format!("{error:#}").contains(&first.signature));
    let fetches = fetched(&node);
    assert_eq!(
        fetches[fetches.len() - 2..],
        [second.signature.clone(), first.signature.clone()]
    );
    assert!(logged(&pool, &second.signature).await.is_empty());
    assert_eq!(logged(&pool, &first.signature).await.len(), 1);
    assert_eq!(
        to_ask_after(&pool).await,
        std::slice::from_ref(&first.signature)
    );
}

/// A listed transaction the run cannot read ends the listing there, with the
/// checkpoint before it, run after run for as long as it stays that way.
/// What is already on the list of what is still to be asked after lies
/// behind the checkpoint and depends on none of that: it has its turn in the
/// same run, and the run ends as failed all the same.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_listing_that_cannot_be_read_does_not_keep_the_list_waiting(pool: PgPool) {
    let [create, claim, request, fulfill] = lifecycle();
    let complete = complete_log(&pool, &[&create, &claim, &request, &fulfill]).await;
    deliver(&pool, &[&create, &claim]).await;
    raffles::drain(&pool).await;

    let raffles = follower(PROGRAM);
    let (das, node) = node(Chain::of(&[&create, &claim])).await;
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert!(report.is_noop());
    assert_eq!(
        swept(&pool).await.checkpoint.unwrap().slot,
        (SLOT + 1) as i64
    );

    // A lane writes a transaction of a dropped fork behind the checkpoint,
    // and the last one of the raffle ahead of it. The chain goes on with a
    // transaction the node serves without its meta.
    let stray = claim_by(7, SLOT + 1, 21, 1);
    deliver(&pool, &[&stray, &fulfill]).await;
    assert_eq!(
        to_ask_after(&pool).await,
        std::slice::from_ref(&stray.signature)
    );
    {
        let mut chain = node.lock().unwrap();
        chain.finalize(&request);
        chain.finalize(&fulfill);
        let mut unreadable = request.answer();
        unreadable["meta"] = Value::Null;
        chain.answers.insert(request.signature.clone(), unreadable);
    }
    let statuses = asked(&node, "getSignatureStatuses").len();
    let error = sweep::run(&pool, &das, &raffles).await.unwrap_err();
    let error = format!("{error:#}");
    assert!(error.contains(&request.signature), "{error}");
    let state = swept(&pool).await;
    assert_eq!(state.status, "failed");
    assert_eq!(state.last_error.as_deref(), Some(error.as_str()));
    assert_eq!(state.checkpoint.unwrap().slot, (SLOT + 1) as i64);

    // The stray is gone all the same, and the run says so.
    assert!(logged(&pool, &stray.signature).await.is_empty());
    assert!(to_ask_after(&pool).await.is_empty());
    assert_eq!(state.progress["removed"], 1);
    assert_eq!(state.progress["pending"], 0);
    // Asked after alone: what the log holds above the checkpoint is not, by
    // a run that does not have the whole listing of those slots.
    let asked_after = asked(&node, "getSignatureStatuses");
    assert_eq!(asked_after.len(), statuses + 1);
    assert_eq!(asked_after.last().unwrap()[0], json!([stray.signature]));
    assert_eq!(logged(&pool, &fulfill.signature).await.len(), 1);

    // With nothing on the list the next run ends where this one did, and
    // asks after nothing.
    let error = sweep::run(&pool, &das, &raffles).await.unwrap_err();
    assert!(format!("{error:#}").contains(&request.signature));
    assert_eq!(asked(&node, "getSignatureStatuses").len(), statuses + 1);

    // Once the node serves it, the listing is read to its end.
    node.lock().unwrap().answers.clear();
    let report = sweep::run(&pool, &das, &raffles).await.unwrap();
    assert_eq!(
        (report.signatures, report.recovered, report.unchanged),
        (2, 1, 1)
    );
    assert_eq!(swept(&pool).await.status, "done");
    raffles::drain(&pool).await;
    assert_eq!(rows(&pool, false).await, complete);
}
