//! The raffles program through the live pipeline (PIG-149): its transactions,
//! in the shape either lane hands over, become the raffles projection's rows.
//!
//! No network. The WebSocket's notification carries no block time, so its
//! tests seed the cache as `getBlockTime` would; the webhook lane's
//! `getTransaction` answer carries its own, and its tests seed nothing. Every
//! address is a synthetic base58 key and the program's bytes are written from
//! the pinned IDL here (CLAUDE.md: `crates/raffles/tests/fixtures/` are an
//! input to that crate's tests alone).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeZone, Utc};
use indexer_config::{Cluster, IngestConfig, Transport};
use indexer_das::DasClient;
use indexer_data_model::raffles_program::RafflesProgram;
use indexer_data_model::webhook_inbox::{self, Delivery};
use indexer_data_model::PgPool;
use indexer_ingest::decode::DecodeContext;
use indexer_ingest::{IngestEvent, IngestSource, MockSource, RawPayload, TransactionUpdate};
use indexer_ingester::consumer::{Consumer, Lane};
use indexer_ingester::inbox::WebhookInbox;
use indexer_ingester::pipeline::{Pipeline, RafflesOutcome};
use indexer_ingester::raffles::{self, Drained, Raffles};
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
