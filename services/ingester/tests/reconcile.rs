//! Reconciliation end to end (ALG-624), against a fake Helius on loopback.
//!
//! The acceptance criterion is "artificially drop an event → reconciliation
//! fixes it on the next run and logs it", so that is what the first test does:
//! the database is left believing a stale owner, the transfer that moved the
//! asset is reachable only from the archival RPC, and one sweep has to notice,
//! recover and record it. The second run of the same sweep must then correct
//! nothing — the "trends to ~0" half, proved the way `--expect-unchanged`
//! proves the backfills.
//!
//! No API key and no network. Every address is a synthetic base58 key
//! (CLAUDE.md).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chrono::TimeZone;
use indexer_das::DasClient;
use indexer_data_model::activity;
use indexer_data_model::PgPool;
use indexer_ingest::decode::DecodeContext;
use indexer_ingester::pipeline::Pipeline;
use indexer_ingester::reconcile;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn pk(seed: u8) -> String {
    bs58::encode([seed; 32]).into_string()
}

fn sig(seed: u8) -> String {
    bs58::encode([seed; 64]).into_string()
}

/// What the fake Helius should answer.
#[derive(Clone, Default)]
struct Script {
    slot: i64,
    /// DAS assets, by id, as `getAssetBatch` and `searchAssets` return them.
    assets: BTreeMap<String, Value>,
    /// Signatures per address, for `getSignaturesForAddress`.
    signatures: BTreeMap<String, Vec<Value>>,
    /// Transactions by signature, for `getTransaction`.
    transactions: BTreeMap<String, Value>,
    /// Mint accounts by address, for `getMultipleAccounts`, as the RPC returns
    /// them (`Value::Null` for an address with no account). A mint that is not
    /// listed answers as a live NFT — supply 1 — so a test scripts only the
    /// mints it is about.
    mints: BTreeMap<String, Value>,
    /// Answer every `getMultipleAccounts` with a JSON-RPC error.
    mints_unreadable: bool,
    /// Methods answered with HTTP 429: the endpoint is there, and it is not
    /// answering. (A 429 is the one such status the client does not retry, so
    /// a test of "no answer" does not have to sit through its backoff.)
    throttled: BTreeSet<String>,
    /// Signatures `getTransaction` refuses with a JSON-RPC error — an answer,
    /// and the same one every time (-32015, a transaction version this client
    /// did not ask for).
    refused: BTreeSet<String>,
    /// Signatures `getTransaction` answers "not yet" for: also a JSON-RPC
    /// error, and about the node rather than the request (-32004, "Block not
    /// available for slot").
    not_yet: BTreeSet<String>,
}

/// A mint account as `getMultipleAccounts` returns it under `jsonParsed`.
fn mint_account(supply: &str) -> Value {
    json!({
        "data": {
            "parsed": {
                "info": {
                    "decimals": 0, "freezeAuthority": null, "isInitialized": true,
                    "mintAuthority": null, "supply": supply,
                },
                "type": "mint",
            },
            "program": "spl-token",
            "space": 82,
        },
        "executable": false,
        "lamports": 1_461_600,
        "owner": pk(90),
        "space": 82,
    })
}

fn das_asset(id: &str, owner: &str, burnt: bool) -> Value {
    json!({
        "id": id,
        "interface": "V1_NFT",
        "burnt": burnt,
        "content": {"metadata": {"name": "Syn #1", "symbol": "SYN"}},
        "ownership": {"owner": if burnt { "" } else { owner }},
    })
}

/// A `jsonParsed` transfer in the `getTransaction` nesting.
fn transfer_tx(mint: &str, from: &str, to: &str, slot: i64) -> Value {
    let (src, dst) = (pk(60), pk(61));
    let balance = |index: u64, owner: &str| {
        json!({
            "accountIndex": index, "mint": mint, "owner": owner,
            "uiTokenAmount": {"amount": "1", "decimals": 0},
        })
    };
    json!({
        "slot": slot,
        "transaction": {
            "message": {
                "accountKeys": [
                    {"pubkey": from}, {"pubkey": src}, {"pubkey": dst},
                ],
                "instructions": [{
                    "program": "spl-token",
                    "programId": pk(90),
                    "parsed": {"type": "transferChecked",
                               "info": {"source": src, "destination": dst, "mint": mint}},
                }],
            },
        },
        "meta": {
            "err": null,
            "fee": 5_000,
            "preTokenBalances": [balance(1, from)],
            "postTokenBalances": [balance(2, to)],
            "innerInstructions": [],
        },
    })
}

struct FakeHelius {
    base: String,
    listener: Option<TcpListener>,
    calls: Arc<AtomicUsize>,
    fetched: Arc<Mutex<Vec<String>>>,
}

impl FakeHelius {
    /// RPC calls served so far — how a test asserts that a cheap path really
    /// was cheap.
    fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }

    /// Signatures `getTransaction` was asked for, in order — how a test
    /// asserts which transactions a walk did *not* fetch.
    fn fetched(&self) -> Vec<String> {
        self.fetched.lock().unwrap().clone()
    }

    async fn bind() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        Self {
            base,
            listener: Some(listener),
            calls: Arc::new(AtomicUsize::new(0)),
            fetched: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn serve(&mut self, script: Script) {
        let listener = self.listener.take().unwrap();
        let calls = Arc::clone(&self.calls);
        let fetched = Arc::clone(&self.fetched);
        tokio::spawn(async move {
            let script = Arc::new(script);
            while let Ok((stream, _)) = listener.accept().await {
                let (script, calls) = (Arc::clone(&script), Arc::clone(&calls));
                let fetched = Arc::clone(&fetched);
                tokio::spawn(async move {
                    let _ = handle(stream, script, calls, fetched).await;
                });
            }
        });
    }

    fn client(&self) -> DasClient {
        DasClient::with_endpoint(&self.base, "").unwrap()
    }
}

async fn handle(
    mut stream: TcpStream,
    script: Arc<Script>,
    calls: Arc<AtomicUsize>,
    fetched: Arc<Mutex<Vec<String>>>,
) -> std::io::Result<()> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(start) = find(&buffer, b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buffer[..start]).to_lowercase();
            let length = head
                .split("content-length:")
                .nth(1)
                .and_then(|rest| rest.split("\r\n").next())
                .and_then(|value| value.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if buffer.len() >= start + 4 + length {
                break;
            }
        }
    }
    let start = find(&buffer, b"\r\n\r\n").map(|i| i + 4).unwrap_or(0);
    let body: Value = serde_json::from_slice(&buffer[start..]).unwrap_or(Value::Null);
    calls.fetch_add(1, Ordering::Relaxed);

    if script
        .throttled
        .contains(body["method"].as_str().unwrap_or_default())
    {
        stream
            .write_all(
                b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await?;
        return stream.flush().await;
    }

    let mut error: Option<(i64, &str)> = None;
    let result = match body["method"].as_str() {
        Some("getSlot") => json!(script.slot),
        Some("getMultipleAccounts") if script.mints_unreadable => {
            error = Some((
                -32601,
                "getMultipleAccounts is not available on this endpoint",
            ));
            Value::Null
        }
        Some("getMultipleAccounts") => {
            let addresses = body["params"][0].as_array().cloned().unwrap_or_default();
            json!({
                "context": {"slot": script.slot},
                "value": addresses
                    .iter()
                    .filter_map(|address| address.as_str())
                    .map(|address| {
                        script
                            .mints
                            .get(address)
                            .cloned()
                            .unwrap_or_else(|| mint_account("1"))
                    })
                    .collect::<Vec<_>>(),
            })
        }
        Some("getAssetBatch") => {
            let ids = body["params"]["ids"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            Value::Array(
                ids.iter()
                    .filter_map(|id| id.as_str())
                    .map(|id| script.assets.get(id).cloned().unwrap_or(Value::Null))
                    .collect(),
            )
        }
        Some("searchAssets") => json!({
            "items": script.assets.values().cloned().collect::<Vec<_>>(),
            "grand_total": script.assets.len(),
        }),
        Some("getSignaturesForAddress") => {
            let address = body["params"][0].as_str().unwrap_or_default();
            // `before` is honoured by returning nothing on the second page,
            // which is what a short page means to the caller.
            match body["params"][1].get("before") {
                Some(_) => json!([]),
                None => json!(script.signatures.get(address).cloned().unwrap_or_default()),
            }
        }
        Some("getTransaction") => {
            let signature = body["params"][0].as_str().unwrap_or_default();
            fetched.lock().unwrap().push(signature.to_string());
            if script.refused.contains(signature) {
                error = Some((
                    -32015,
                    "Transaction version (9) is not supported by the requesting client.",
                ));
            }
            if script.not_yet.contains(signature) {
                error = Some((-32004, "Block not available for slot 500"));
            }
            script
                .transactions
                .get(signature)
                .cloned()
                .unwrap_or(Value::Null)
        }
        _ => Value::Null,
    };

    let payload = match error {
        Some((code, message)) => json!({"jsonrpc": "2.0", "id": "indexer",
                                        "error": {"code": code, "message": message}}),
        None => json!({"jsonrpc": "2.0", "id": "indexer", "result": result}),
    }
    .to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

async fn allowlist_collection(pool: &PgPool, mints: &[String]) -> i32 {
    let id: i32 = sqlx::query_scalar(
        "INSERT INTO collections (slug, name, standard, verified_creator, symbol, enabled) \
         VALUES ('syn-gang', 'Syn Gang', 'token_metadata', $1, 'SYN', true) RETURNING id",
    )
    .bind(pk(200))
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO collection_mints (mint, collection_id) \
         SELECT m, $2 FROM unnest($1::text[]) AS m",
    )
    .bind(mints)
    .bind(id)
    .execute(pool)
    .await
    .unwrap();
    id
}

async fn core_collection(pool: &PgPool, address: &str) -> i32 {
    sqlx::query_scalar(
        "INSERT INTO collections (slug, name, standard, address, enabled) \
         VALUES ('syn-core', 'Syn Core', 'core', $1, true) RETURNING id",
    )
    .bind(address)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn insert_asset(pool: &PgPool, collection_id: i32, address: &str, owner: &str, slot: i64) {
    // `name` and `symbol` match what the fake reports, so a sweep over
    // agreeing state really is a no-op: any field the fixture leaves unset is
    // a genuine correction the first sweep would make.
    sqlx::query(
        "INSERT INTO assets (address, collection_id, name, symbol, owner, owner_slot) \
         VALUES ($1, $2, 'Syn #1', 'SYN', $3, $4)",
    )
    .bind(address)
    .bind(collection_id)
    .bind(owner)
    .bind(slot)
    .execute(pool)
    .await
    .unwrap();
}

fn pipeline(pool: &PgPool, das: &DasClient) -> Pipeline {
    Pipeline::new(
        pool.clone(),
        das.clone(),
        DecodeContext::default(),
        "reconcile",
    )
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_dropped_transfer_is_healed_and_the_next_run_corrects_nothing(pool: PgPool) {
    let (mint, stale, current) = (pk(1), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    // What the live pipeline believes, having missed the transfer.
    insert_asset(&pool, collection_id, &mint, &stale, 100).await;

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &current, false))]),
        signatures: BTreeMap::from([(
            mint.clone(),
            vec![
                json!({"signature": sig(1), "slot": 500, "blockTime": 1_700_000_000, "err": null}),
            ],
        )]),
        transactions: BTreeMap::from([(sig(1), transfer_tx(&mint, &stale, &current, 500))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1))
        .await
        .unwrap();
    report.log("test");

    assert_eq!(report.swept(), 1);
    assert_eq!(report.candidates(), 1, "the stale owner must be noticed");
    assert_eq!(
        report.recorded(),
        1,
        "the dropped transfer must be replayed"
    );
    assert!(report.corrections() > 0, "a correction happened");
    assert!(!report.overflowed);

    // The state is corrected …
    let owner: Option<String> = sqlx::query_scalar("SELECT owner FROM assets WHERE address = $1")
        .bind(&mint)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(owner.as_deref(), Some(current.as_str()));

    // … and the event is recorded as a reconciliation, not invented as live.
    let (source, from_owner, to_owner): (String, Option<String>, Option<String>) =
        sqlx::query_as("SELECT source, from_owner, to_owner FROM activity")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(source, "reconcile");
    assert_eq!(from_owner.as_deref(), Some(stale.as_str()));
    assert_eq!(to_owner.as_deref(), Some(current.as_str()));

    assert!(
        report.integrity.is_healthy(),
        "the integrity views must be empty afterwards: {:?}",
        report.integrity
    );

    // The drift metric is durable, not just logged.
    let progress: Value = sqlx::query_scalar(
        "SELECT progress FROM backfill_state WHERE collection_id = $1 AND kind = 'reconcile'",
    )
    .bind(collection_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(progress["candidates"], 1);
    assert_eq!(progress["recorded"], 1);
    assert_eq!(progress["owner_mismatch"], 0);

    // And the second run corrects nothing — the half that has to trend to 0.
    let again = reconcile::run(&pool, &das, &pipeline, Some(1))
        .await
        .unwrap();
    assert_eq!(again.candidates(), 0, "nothing disagrees any more");
    assert_eq!(
        again.corrections(),
        0,
        "a second sweep over unchanged state must correct nothing: {:?}",
        again.collections
    );
    assert!(again.is_noop());
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_core_asset_that_left_the_collection_is_flagged_not_deleted(pool: PgPool) {
    let (collection, stays, leaves) = (pk(5), pk(1), pk(2));
    let collection_id = core_collection(&pool, &collection).await;
    insert_asset(&pool, collection_id, &stays, &pk(10), 100).await;
    insert_asset(&pool, collection_id, &leaves, &pk(11), 100).await;

    // The enumeration no longer returns the second asset: its update authority
    // moved it out.
    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(stays.clone(), das_asset(&stays, &pk(10), false))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1))
        .await
        .unwrap();
    assert_eq!(
        report
            .collections
            .iter()
            .map(|c| c.membership_removed)
            .sum::<u64>(),
        1
    );

    let statuses: Vec<(String, String)> =
        sqlx::query_as("SELECT address, membership_status FROM assets ORDER BY address")
            .fetch_all(&pool)
            .await
            .unwrap();
    let by_address: BTreeMap<_, _> = statuses.into_iter().collect();
    assert_eq!(by_address[&stays], "member");
    assert_eq!(
        by_address[&leaves], "removed",
        "the row survives so its activity and intervals do too"
    );
    let removed_at: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT removed_at FROM assets WHERE address = $1")
            .bind(&leaves)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(removed_at.is_some(), "assets_removed_pair demands the pair");

    // Idempotent: flipping a status that already agrees writes nothing.
    let again = reconcile::run(&pool, &das, &pipeline, Some(1))
        .await
        .unwrap();
    assert_eq!(
        again
            .collections
            .iter()
            .map(|c| c.membership_removed)
            .sum::<u64>(),
        0
    );
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_sweep_over_agreeing_state_writes_nothing(pool: PgPool) {
    let (mint, owner) = (pk(1), pk(10));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &owner, 100).await;

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &owner, false))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let before: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT updated_at FROM assets WHERE address = $1")
            .bind(&mint)
            .fetch_one(&pool)
            .await
            .unwrap();

    let report = reconcile::run(&pool, &das, &pipeline, Some(1))
        .await
        .unwrap();
    assert_eq!(report.candidates(), 0);
    assert!(report.is_noop(), "{:?}", report.collections);

    let after: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT updated_at FROM assets WHERE address = $1")
            .bind(&mint)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(before, after, "a no-op sweep must not touch updated_at");
    // Still recorded as a run, so the schedule knows when it last happened.
    let finished: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT finished_at FROM backfill_state WHERE collection_id = $1 AND kind = 'reconcile'",
    )
    .bind(collection_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(finished.is_some());
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn an_asset_flagged_out_of_order_is_rebuilt_by_the_sweep(pool: PgPool) {
    use indexer_data_model::activity::{self, LiveEvent};
    use indexer_data_model::types::EventKind;

    let (mint, owner, later) = (pk(1), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &owner, 100).await;
    let asset_id: i64 = sqlx::query_scalar("SELECT id FROM assets WHERE address = $1")
        .bind(&mint)
        .fetch_one(&pool)
        .await
        .unwrap();

    // Newest first, which is how a redelivery after a gap arrives: the second
    // event predates the interval the first one opened, so the writer stores
    // it and flags the asset instead of manufacturing a false history.
    let write = |signature: String, slot: i64, from: Option<String>, to: String| {
        let pool = pool.clone();
        async move {
            let mut tx = pool.begin().await.unwrap();
            let applied = activity::record(
                &mut tx,
                &LiveEvent {
                    asset_id,
                    collection_id,
                    signature: &signature,
                    seq: 0,
                    slot,
                    block_time: chrono::Utc::now(),
                    kind: EventKind::Transfer,
                    from_owner: from.as_deref(),
                    to_owner: Some(&to),
                    price_lamports: None,
                    marketplace: None,
                    details: None,
                    source: "live",
                },
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
            applied
        }
    };
    write(sig(2), 300, Some(owner.clone()), later.clone()).await;
    let out_of_order = write(sig(1), 200, Some(pk(12)), owner.clone()).await;
    assert!(
        out_of_order.dirty,
        "the older event must be flagged, not applied"
    );
    assert_eq!(activity::dirty_count(&pool).await.unwrap(), 1);

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &later, false))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(400))
        .await
        .unwrap();
    assert_eq!(
        report.collections.iter().map(|c| c.rebuilt).sum::<u64>(),
        1,
        "the sweep re-derives the history the writer refused to guess at"
    );
    assert_eq!(
        activity::dirty_count(&pool).await.unwrap(),
        0,
        "and clears the flag"
    );
    assert!(report.corrections() > 0, "a rebuild is a correction");
    assert!(report.integrity.is_healthy(), "{:?}", report.integrity);
}

/// Seeds one already-recorded event through the real writer, so the asset gets
/// both a `last_activity_slot` (the recovery floor) and an open ownership
/// interval (what `integrity_owner_mismatch` compares against).
async fn record_prior_event(pool: &PgPool, collection_id: i32, address: &str, slot: i64) {
    let (asset_id, owner): (i64, Option<String>) =
        sqlx::query_as("SELECT id, owner FROM assets WHERE address = $1")
            .bind(address)
            .fetch_one(pool)
            .await
            .unwrap();
    let owner = owner.expect("the fixture asset has an owner");
    let mut tx = pool.begin().await.unwrap();
    activity::record(
        &mut tx,
        &activity::LiveEvent {
            asset_id,
            collection_id,
            signature: &sig(99),
            seq: 0,
            slot,
            block_time: chrono::Utc.timestamp_opt(1_700_000_000, 0).unwrap(),
            kind: indexer_data_model::types::EventKind::Mint,
            from_owner: None,
            to_owner: Some(&owner),
            price_lamports: None,
            marketplace: None,
            details: None,
            source: "backfill",
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_scheduled_sweep_recovers_a_transfer_older_than_the_live_cursor(pool: PgPool) {
    // The shape production was actually in. The hourly sweep passes the *live*
    // cursor, which on a healthy ingester is `now` — far ahead of the transfer
    // the WebSocket dropped. When the recovery floor was that cursor, the walk
    // returned on its first comparison and every scheduled sweep reported
    // `signatures=0 recorded=0` while tier 1 quietly patched the owner column.
    let (mint, stale, current) = (pk(1), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &stale, 100).await;
    record_prior_event(&pool, collection_id, &mint, 400).await;

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &current, false))]),
        signatures: BTreeMap::from([(
            mint.clone(),
            vec![
                json!({"signature": sig(1), "slot": 500, "blockTime": 1_700_000_000, "err": null}),
            ],
        )]),
        transactions: BTreeMap::from([(sig(1), transfer_tx(&mint, &stale, &current, 500))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    // The cursor is 500 slots PAST the transfer, exactly as a live stream that
    // kept checkpointing through the gap would leave it.
    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    report.log("test");

    assert_eq!(report.candidates(), 1, "the stale owner must be noticed");
    assert!(
        report.signatures() > 0,
        "the walk must look below the live cursor: {:?}",
        report.collections
    );
    assert_eq!(
        report.recorded(),
        1,
        "the dropped transfer must be recovered even though it predates the cursor"
    );

    let (source, slot): (String, i64) =
        sqlx::query_as("SELECT source, slot FROM activity WHERE signature = $1")
            .bind(sig(1))
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!((source.as_str(), slot), ("reconcile", 500));
    assert!(report.integrity.is_healthy(), "{:?}", report.integrity);

    // The prior event is the floor, so a second sweep walks nothing new.
    let again = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert_eq!(again.candidates(), 0);
    assert!(again.is_noop());
}
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_timeline_that_contradicts_the_owner_is_swept_back_in(pool: PgPool) {
    // The other half of the drift, and the one the DAS diff cannot see: an
    // earlier sweep already patched `assets.owner` to match DAS, so the asset
    // now agrees with DAS, disagrees with its own history, and would never be
    // a candidate again. `drifted_assets` is what puts it back in the sweep.
    let (mint, stale, current) = (pk(1), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &stale, 100).await;
    record_prior_event(&pool, collection_id, &mint, 400).await;
    // The owner column moves past the history, exactly as tier 1 leaves it.
    sqlx::query("UPDATE assets SET owner = $2, owner_slot = 999 WHERE address = $1")
        .bind(&mint)
        .bind(&current)
        .execute(&pool)
        .await
        .unwrap();
    let mismatched: i64 = sqlx::query_scalar("SELECT count(*) FROM integrity_owner_mismatch")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(mismatched, 1, "the fixture must actually disagree");

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        // DAS agrees with the database now, so tier 1 finds nothing.
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &current, false))]),
        signatures: BTreeMap::from([(
            mint.clone(),
            vec![
                json!({"signature": sig(1), "slot": 500, "blockTime": 1_700_000_000, "err": null}),
            ],
        )]),
        transactions: BTreeMap::from([(sig(1), transfer_tx(&mint, &stale, &current, 500))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    report.log("test");

    assert_eq!(
        report.candidates(),
        0,
        "the DAS state diff must find nothing — that is the whole point"
    );
    assert_eq!(
        report.recorded(),
        1,
        "the drift backlog must still put it in the sweep: {:?}",
        report.collections
    );

    // Repaired, so it leaves the backlog and the next sweep is a no-op.
    assert_eq!(
        indexer_data_model::activity::drifted_count(&pool)
            .await
            .unwrap(),
        0
    );
    assert!(report.integrity.is_healthy(), "{:?}", report.integrity);
    let again = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert!(again.is_noop());
}

/// A token account signed over from one wallet to another, which is how
/// marketplaces list and delist: the token stays in it. In the `getTransaction`
/// nesting, inside the marketplace's own instruction.
fn hand_over_tx(mint: &str, from: &str, to: &str, slot: i64) -> Value {
    let account = pk(60);
    let balance = |owner: &str| {
        json!([{
            "accountIndex": 1, "mint": mint, "owner": owner,
            "uiTokenAmount": {"amount": "1", "decimals": 0},
        }])
    };
    json!({
        "slot": slot,
        "transaction": {
            "message": {
                "accountKeys": [{"pubkey": from}, {"pubkey": account}],
                "instructions": [{"programId": pk(92), "accounts": [from, account, mint]}],
            },
        },
        "meta": {
            "err": null,
            "fee": 5_000,
            "preTokenBalances": balance(from),
            "postTokenBalances": balance(to),
            "innerInstructions": [{"index": 0, "instructions": [{
                "program": "spl-token",
                "programId": pk(90),
                "parsed": {"type": "setAuthority", "info": {
                    "account": account, "authority": from,
                    "authorityType": "accountOwner", "newAuthority": to,
                }},
            }]}],
        },
    })
}

/// PIG-187, the state 1 247 assets were in: listed on a marketplace, owned by
/// its escrow, and a timeline that ends on the seller because no event in
/// those transactions could be read. Every sweep walked them again and
/// recorded nothing. Now one does, whatever happened since: listed, delisted
/// and listed again, met newest first the way the walk goes.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_sweep_completes_the_timeline_of_an_asset_an_escrow_holds(pool: PgPool) {
    let (mint, seller, escrow) = (pk(1), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &seller, 100).await;
    record_prior_event(&pool, collection_id, &mint, 400).await;
    sqlx::query("UPDATE assets SET owner = $2, owner_slot = 999 WHERE address = $1")
        .bind(&mint)
        .bind(&escrow)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(activity::drifted_count(&pool).await.unwrap(), 1);

    let moves = [
        (sig(3), 700, &seller, &escrow),
        (sig(2), 600, &escrow, &seller),
        (sig(1), 500, &seller, &escrow),
    ];
    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &escrow, false))]),
        signatures: BTreeMap::from([(
            mint.clone(),
            moves
                .iter()
                .map(|(signature, slot, ..)| signature_at(signature, *slot))
                .collect(),
        )]),
        transactions: moves
            .iter()
            .map(|(signature, slot, from, to)| {
                (signature.clone(), hand_over_tx(&mint, from, to, *slot))
            })
            .collect(),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert_eq!(report.recorded(), 3, "{:?}", report.collections);
    assert_eq!(activity::drifted_count(&pool).await.unwrap(), 0);
    assert!(report.integrity.is_healthy(), "{:?}", report.integrity);
    let held: Vec<(String, i64, Option<i64>)> = sqlx::query_as(
        "SELECT owner, from_slot, to_slot FROM ownership_history ORDER BY from_slot",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        held,
        [
            (seller.clone(), 400, Some(500)),
            (escrow.clone(), 500, Some(600)),
            (seller, 600, Some(700)),
            (escrow, 700, None),
        ]
    );

    let again = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert!(again.is_noop());
    assert_eq!(again.signatures(), 0, "nothing left to walk for");
}

/// Listed and bought in one slot, and the stream delivered the listing alone.
/// The newest slot on record is then the one the purchase is in, so a walk
/// that takes that slot for done leaves the asset with the escrow for good. It
/// reads what has no event yet, and only that.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_purchase_in_the_slot_of_a_recorded_listing_is_recovered(pool: PgPool) {
    let (mint, seller, escrow, buyer) = (pk(1), pk(10), pk(11), pk(12));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &seller, 100).await;
    record_prior_event(&pool, collection_id, &mint, 400).await;

    let (listing, purchase, failed) = (sig(1), sig(2), sig(3));
    let mut too_late = signature_at(&failed, 500);
    too_late["err"] = json!({"InstructionError": [0, {"Custom": 1}]});
    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &buyer, false))]),
        signatures: BTreeMap::from([(
            mint.clone(),
            vec![
                too_late,
                signature_at(&purchase, 500),
                signature_at(&listing, 500),
                signature_at(&sig(99), 400),
            ],
        )]),
        transactions: BTreeMap::from([
            (listing.clone(), hand_over_tx(&mint, &seller, &escrow, 500)),
            (purchase.clone(), transfer_tx(&mint, &escrow, &buyer, 500)),
        ]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);
    let at = chrono::Utc.timestamp_opt(1_700_000_000, 0).unwrap();
    pipeline.block_times().insert(500, at).await;
    pipeline
        .replay(&listing, 500, &hand_over_tx(&mint, &seller, &escrow, 500))
        .await
        .unwrap();
    assert_eq!(asset_state(&pool, &mint).await.1, Some(escrow.clone()));

    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert_eq!(report.recorded(), 1, "{:?}", report.collections);
    assert_eq!(fake.fetched(), [purchase], "and nothing else was asked for");
    let held: Vec<(String, i64, Option<i64>)> =
        sqlx::query_as("SELECT owner, from_slot, to_slot FROM ownership_history ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        held,
        [
            (seller, 400, Some(500)),
            (escrow, 500, Some(500)),
            (buyer, 500, None),
        ]
    );
    assert_eq!(activity::drifted_count(&pool).await.unwrap(), 0);
}

/// Two moves in one transaction: into an account the marketplace opens for the
/// asset, and out of it to the buyer.
fn sale_through_escrow_tx(mint: &str, seller: &str, escrow: &str, buyer: &str, slot: i64) -> Value {
    let (from, passing, to) = (pk(60), pk(61), pk(62));
    let spl = |name: &str, info: Value| {
        json!({"program": "spl-token", "programId": pk(90),
               "parsed": {"type": name, "info": info}})
    };
    let balance = |index: u64, owner: &str| {
        json!([{
            "accountIndex": index, "mint": mint, "owner": owner,
            "uiTokenAmount": {"amount": "1", "decimals": 0},
        }])
    };
    json!({
        "slot": slot,
        "transaction": {"message": {
            "accountKeys": [{"pubkey": buyer}, {"pubkey": from}, {"pubkey": passing}, {"pubkey": to}],
            "instructions": [
                spl("initializeAccount3",
                    json!({"account": passing, "mint": mint, "owner": escrow})),
                spl("transfer", json!({"source": from, "destination": passing, "amount": "1"})),
                spl("transfer", json!({"source": passing, "destination": to, "amount": "1"})),
            ],
        }},
        "meta": {
            "err": null,
            "fee": 5_000,
            "preTokenBalances": balance(1, seller),
            "postTokenBalances": balance(3, buyer),
            "innerInstructions": [],
        },
    })
}

/// A transaction can move an asset twice, and the process can end between the
/// two. A walk does not read a transaction again that something of is on
/// record, so with the first move stored alone the asset would stay with the
/// marketplace for good. It is stored whole or not at all, and the next sweep
/// finds it.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_transaction_that_could_not_be_stored_whole_is_left_to_the_sweep(pool: PgPool) {
    let (mint, seller, escrow, buyer) = (pk(1), pk(10), pk(11), pk(12));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &seller, 100).await;
    record_prior_event(&pool, collection_id, &mint, 400).await;

    let sale = sale_through_escrow_tx(&mint, &seller, &escrow, &buyer, 500);
    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &buyer, false))]),
        signatures: BTreeMap::from([(
            mint.clone(),
            vec![signature_at(&sig(1), 500), signature_at(&sig(99), 400)],
        )]),
        transactions: BTreeMap::from([(sig(1), sale.clone())]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);
    let at = chrono::Utc.timestamp_opt(1_700_000_500, 0).unwrap();
    pipeline.block_times().insert(500, at).await;

    // The database is gone after the first of the two.
    for statement in [
        "CREATE FUNCTION gone() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'gone'; END $$",
        "CREATE TRIGGER gone BEFORE INSERT ON activity \
           FOR EACH ROW WHEN (NEW.seq = 1) EXECUTE FUNCTION gone()",
    ] {
        sqlx::query(statement).execute(&pool).await.unwrap();
    }
    assert!(pipeline.replay(&sig(1), 500, &sale).await.is_err());
    sqlx::query("DROP TRIGGER gone ON activity")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(asset_state(&pool, &mint).await.1, Some(seller.clone()));

    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert_eq!(report.recorded(), 2, "{:?}", report.collections);
    let held: Vec<(String, i64, Option<i64>)> =
        sqlx::query_as("SELECT owner, from_slot, to_slot FROM ownership_history ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        held,
        [
            (seller, 400, Some(500)),
            (escrow, 500, Some(500)),
            (buyer, 500, None),
        ]
    );
    assert_eq!(activity::drifted_count(&pool).await.unwrap(), 0);
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_probe_corrects_a_stale_owner_without_reading_every_asset(pool: PgPool) {
    // The tip probe's whole claim: find what moved with one query per
    // collection filter instead of re-reading the collection. Same fake, same
    // decoder, same writer as the sweep above — only the discovery is cheaper.
    let (mint, other, stale, current) = (pk(1), pk(2), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, &[mint.clone(), other.clone()]).await;
    insert_asset(&pool, collection_id, &mint, &stale, 100).await;
    insert_asset(&pool, collection_id, &other, &current, 100).await;

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([
            (mint.clone(), das_asset(&mint, &current, false)),
            // Already agrees — it must not become a correction.
            (other.clone(), das_asset(&other, &current, false)),
        ]),
        signatures: BTreeMap::from([(
            mint.clone(),
            vec![
                json!({"signature": sig(1), "slot": 500, "blockTime": 1_700_000_000, "err": null}),
            ],
        )]),
        transactions: BTreeMap::from([(sig(1), transfer_tx(&mint, &stale, &current, 500))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = indexer_ingester::probe::run(&pool, &das, &pipeline)
        .await
        .unwrap();
    report.log("test");

    assert_eq!(report.targets, 1, "one verified creator, one query");
    assert_eq!(report.tracked, 2);
    assert_eq!(report.stale, 1, "only the asset that moved");
    assert_eq!(report.updated, 1);
    assert_eq!(
        report.recovered_activity(),
        1,
        "and its timeline is rebuilt"
    );

    let owner: Option<String> = sqlx::query_scalar("SELECT owner FROM assets WHERE address = $1")
        .bind(&mint)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(owner.as_deref(), Some(current.as_str()));

    // Recorded as reconciliation, not invented as live.
    let source: String = sqlx::query_scalar("SELECT source FROM activity WHERE signature = $1")
        .bind(sig(1))
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(source, "reconcile");

    // The point of the probe: it did not enumerate the collection. One
    // searchAssets, one getSlot, then the recovery walk for the single asset
    // that moved — nowhere near a `getAssetBatch` sweep.
    assert!(
        fake.calls() <= 6,
        "the probe must not read the whole collection: {} calls",
        fake.calls()
    );

    // And a second pass corrects nothing.
    let again = indexer_ingester::probe::run(&pool, &das, &pipeline)
        .await
        .unwrap();
    assert!(again.is_noop(), "{again:?}");
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_probe_stops_once_the_answers_stop_being_news(pool: PgPool) {
    // `recent_action` is a tip, not a cursor: there is no "changed since"
    // bound, so the walk stops after enough consecutive assets already agree
    // rather than reading the page out. That bound is what keeps the probe at
    // three calls and ~1 s, and it is also why the full sweep stays as the
    // backstop — a change buried below the streak is the sweep's job. This
    // pins the boundary so nobody deletes the sweep believing the probe is
    // exhaustive.
    use indexer_ingester::probe::{AGREE_STREAK, PAGE};

    let mints: Vec<String> = (1..=AGREE_STREAK as u8 + 5).map(pk).collect();
    let collection_id = allowlist_collection(&pool, &mints).await;
    let owner = pk(11);
    let mut assets = BTreeMap::new();
    for mint in &mints {
        insert_asset(&pool, collection_id, mint, &owner, 100).await;
        assets.insert(mint.clone(), das_asset(mint, &owner, false));
    }
    assert!(
        mints.len() < PAGE as usize,
        "the page must not be the limit"
    );

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets,
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = indexer_ingester::probe::run(&pool, &das, &pipeline)
        .await
        .unwrap();
    assert_eq!(report.stale, 0);
    assert_eq!(
        report.scanned, AGREE_STREAK,
        "the walk stops at the streak instead of reading the page out"
    );
    assert!(report.scanned < mints.len(), "it really did stop early");
    assert!(report.is_noop());
}

// ---------------------------------------------------------------------------
// Burns read from the mint (PIG-343)
// ---------------------------------------------------------------------------

/// A plain SPL `burn` and `closeAccount` in the `getTransaction` nesting: the
/// shape a wallet-cleanup tool sends, and the one DAS never flags.
fn burn_tx(mint: &str, owner: &str, slot: i64) -> Value {
    let account = pk(62);
    json!({
        "slot": slot,
        "transaction": {
            "message": {
                "accountKeys": [{"pubkey": owner}, {"pubkey": account}, {"pubkey": mint}],
                "instructions": [
                    {
                        "program": "spl-token", "programId": pk(90),
                        "parsed": {"type": "burn", "info": {
                            "account": account, "mint": mint, "authority": owner, "amount": "1",
                        }},
                    },
                    {
                        "program": "spl-token", "programId": pk(90),
                        "parsed": {"type": "closeAccount", "info": {
                            "account": account, "destination": owner, "owner": owner,
                        }},
                    },
                ],
            },
        },
        "meta": {
            "err": null,
            "fee": 5_000,
            "preTokenBalances": [{
                "accountIndex": 1, "mint": mint, "owner": owner,
                "uiTokenAmount": {"amount": "1", "decimals": 0},
            }],
            "postTokenBalances": [],
            "innerInstructions": [],
        },
    })
}

/// The 2026-09-12 shape: the escrow program hands the token to an account
/// `burner` opened in this transaction, which is then burned from and closed.
/// No balance but the escrow's, before.
fn move_and_burn_tx(mint: &str, escrow: &str, burner: &str, slot: i64) -> Value {
    let (fresh, escrow_account, program) = (pk(63), pk(64), pk(92));
    let spl = |name: &str, info: Value| {
        json!({"program": "spl-token", "programId": pk(90),
               "parsed": {"type": name, "info": info}})
    };
    json!({
        "slot": slot,
        "transaction": {
            "message": {
                "accountKeys": [
                    {"pubkey": burner}, {"pubkey": fresh}, {"pubkey": mint},
                    {"pubkey": escrow_account}, {"pubkey": escrow}, {"pubkey": program},
                ],
                "instructions": [
                    spl("initializeAccount",
                        json!({"account": fresh, "mint": mint, "owner": burner})),
                    {"programId": program, "data": "SYNunlist",
                     "accounts": [burner, fresh, escrow_account, escrow, mint]},
                    spl("burn", json!({"account": fresh, "mint": mint,
                                       "authority": burner, "amount": "1"})),
                    spl("closeAccount",
                        json!({"account": fresh, "destination": burner, "owner": burner})),
                ],
            },
        },
        "meta": {
            "err": null,
            "fee": 15_000,
            "preTokenBalances": [{
                "accountIndex": 3, "mint": mint, "owner": escrow,
                "uiTokenAmount": {"amount": "1", "decimals": 0},
            }],
            "postTokenBalances": [],
            "innerInstructions": [{
                "index": 1,
                "instructions": [
                    spl("transfer", json!({
                        "source": escrow_account, "destination": fresh, "amount": "1",
                        "multisigAuthority": escrow, "signers": [escrow],
                    })),
                    spl("closeAccount", json!({
                        "account": escrow_account, "destination": burner,
                        "multisigOwner": escrow, "signers": [escrow],
                    })),
                ],
            }],
        },
    })
}

fn signature_at(signature: &str, slot: i64) -> Value {
    json!({"signature": signature, "slot": slot, "blockTime": 1_700_000_000 + slot, "err": null})
}

/// Until a statement in this test's own database waits for a lock.
async fn until_waiting(pool: &PgPool) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                WHERE datname = current_database() AND wait_event_type = 'Lock')",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        if waiting {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "nobody came to wait"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

async fn asset_state(pool: &PgPool, address: &str) -> (bool, Option<String>, Option<i64>) {
    sqlx::query_as("SELECT burned, owner, owner_slot FROM assets WHERE address = $1")
        .bind(address)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn progress(pool: &PgPool, collection_id: i32) -> Value {
    sqlx::query_scalar(
        "SELECT progress FROM backfill_state WHERE collection_id = $1 AND kind = 'reconcile'",
    )
    .bind(collection_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_burn_das_never_flags_is_read_from_the_mint_and_recorded(pool: PgPool) {
    // What production served for 685 pigs: a plain SPL burn nothing delivered.
    // DAS leaves the asset unflagged and goes on naming the holder it had, so
    // the state diff agrees with a database that is wrong, hour after hour.
    let (mint, holder) = (pk(1), pk(10));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &holder, 100).await;
    record_prior_event(&pool, collection_id, &mint, 400).await;

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &holder, false))]),
        signatures: BTreeMap::from([(mint.clone(), vec![signature_at(&sig(1), 500)])]),
        transactions: BTreeMap::from([(sig(1), burn_tx(&mint, &holder, 500))]),
        mints: BTreeMap::from([(mint.clone(), mint_account("0"))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    report.log("test");

    assert_eq!(report.candidates(), 0, "DAS shows nothing to correct");
    assert_eq!(report.burned_on_chain(), 1, "the mint does");
    assert_eq!(report.recorded(), 1, "and the burn becomes an activity row");
    assert!(report.corrections() > 0, "a missed burn is drift");

    assert_eq!(asset_state(&pool, &mint).await, (true, None, None));
    let (kind, source, from_owner, to_owner, slot): (
        String,
        String,
        Option<String>,
        Option<String>,
        i64,
    ) = sqlx::query_as(
        "SELECT kind, source, from_owner, to_owner, slot FROM activity WHERE signature = $1",
    )
    .bind(sig(1))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((kind.as_str(), source.as_str()), ("burn", "reconcile"));
    assert_eq!(from_owner.as_deref(), Some(holder.as_str()));
    assert_eq!((to_owner, slot), (None, 500));
    let open: i64 =
        sqlx::query_scalar("SELECT count(*) FROM ownership_history WHERE to_slot IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(open, 0, "the burn closes the holder's interval");
    assert!(report.integrity.is_healthy(), "{:?}", report.integrity);

    // Next to the drift metric, durable.
    let progress_json = progress(&pool, collection_id).await;
    assert_eq!(progress_json["burned_on_chain"], 1);
    assert_eq!(progress_json["burns_unrecorded"], 0);
    assert_eq!(progress_json["supply_read"], 1);
    assert_eq!(progress_json["supply_unread"], 0);

    // And it stays at zero. DAS still names the old holder for an asset the
    // database now holds as burned; the writer will never take that owner, so
    // the diff must not make a candidate of it every hour from here on.
    let again = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert_eq!(again.burned_on_chain(), 0);
    assert_eq!(
        again.candidates(),
        0,
        "a burned asset's old owner is not news"
    );
    assert!(again.is_noop(), "{:?}", again.collections);
    assert_eq!(
        progress(&pool, collection_id).await["supply_read"],
        0,
        "a burned asset's mint is not read again"
    );
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_burned_asset_with_no_history_gets_its_burn_and_nothing_older(pool: PgPool) {
    // A third of the catalogue had never been crawled when the 685 were
    // found, and some of them were burned in 2022. Such an asset has no floor
    // to walk back to, and this path prices nothing — so it takes the burn and
    // stops, leaving the sale below it for `backfill-activity` to store as a
    // sale.
    let (mint, holder, seller) = (pk(1), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &holder, 100).await;

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        // The other thing DAS says about a plain burn: an empty owner, which
        // the sweep has always, rightly, read as "not known".
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, "", false))]),
        signatures: BTreeMap::from([(
            mint.clone(),
            vec![signature_at(&sig(2), 500), signature_at(&sig(1), 300)],
        )]),
        transactions: BTreeMap::from([
            (sig(2), burn_tx(&mint, &holder, 500)),
            (sig(1), transfer_tx(&mint, &seller, &holder, 300)),
        ]),
        mints: BTreeMap::from([(mint.clone(), mint_account("0"))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    // The cursor is far past both transactions: it is not this walk's floor.
    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert_eq!(report.burned_on_chain(), 1);
    assert_eq!(report.recorded(), 1);
    assert_eq!(asset_state(&pool, &mint).await, (true, None, None));

    let kinds: Vec<String> = sqlx::query_scalar("SELECT kind FROM activity ORDER BY slot")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(kinds, vec!["burn"], "only the burn");
    assert_eq!(
        fake.fetched(),
        vec![sig(2)],
        "the transaction below the burn is not even fetched"
    );
    assert!(report.integrity.is_healthy(), "{:?}", report.integrity);

    let again = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert!(again.is_noop(), "{:?}", again.collections);
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_move_and_burn_is_recovered_as_a_transfer_and_a_burn(pool: PgPool) {
    // The 431: listed into an escrow years ago, taken out and burned in one
    // transaction. Until the decoder followed the token through the account
    // opened for it, replaying that transaction recorded nothing.
    let (mint, escrow, burner) = (pk(1), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &escrow, 100).await;
    record_prior_event(&pool, collection_id, &mint, 400).await;

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, "", false))]),
        signatures: BTreeMap::from([(mint.clone(), vec![signature_at(&sig(1), 500)])]),
        transactions: BTreeMap::from([(sig(1), move_and_burn_tx(&mint, &escrow, &burner, 500))]),
        mints: BTreeMap::from([(mint.clone(), mint_account("0"))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert_eq!(report.burned_on_chain(), 1);
    assert_eq!(report.recorded(), 2, "{:?}", report.collections);

    let events: Vec<(String, i16, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT kind, seq, from_owner, to_owner FROM activity WHERE signature = $1 ORDER BY seq",
    )
    .bind(sig(1))
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        events,
        vec![
            (
                "transfer".into(),
                0,
                Some(escrow.clone()),
                Some(burner.clone())
            ),
            ("burn".into(), 1, Some(burner.clone()), None),
        ]
    );
    assert_eq!(asset_state(&pool, &mint).await, (true, None, None));

    // Applied in order, so nothing was flagged and nothing needed a rebuild:
    // the escrow's interval ends where the burner's zero-length one begins.
    let intervals: Vec<(String, i64, Option<i64>)> = sqlx::query_as(
        "SELECT owner, from_slot, to_slot FROM ownership_history ORDER BY from_slot, id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        intervals,
        vec![(escrow, 400, Some(500)), (burner, 500, Some(500))]
    );
    assert_eq!(report.collections[0].rebuilt, 0);
    assert_eq!(report.collections[0].burns_unrecorded, 0);
    assert!(report.integrity.is_healthy(), "{:?}", report.integrity);
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_burn_left_behind_in_a_transaction_already_on_record_is_read_again(pool: PgPool) {
    // One transaction moved the token into an account that was already there,
    // empty, and burned it from that account. The decoder used to read the
    // move — the receiver has a post-balance — and not the burn, so the newest
    // event on record *is* that transaction, and a walk that stops at the
    // newest recorded slot would never open it again.
    let (mint, seller, burner) = (pk(1), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &burner, 500).await;
    let transfer_then_burn =
        half_recorded_transfer_and_burn(&pool, collection_id, &mint, &seller, &burner).await;

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &burner, false))]),
        signatures: BTreeMap::from([(mint.clone(), vec![signature_at(&sig(1), 500)])]),
        transactions: BTreeMap::from([(sig(1), transfer_then_burn)]),
        mints: BTreeMap::from([(mint.clone(), mint_account("0"))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert_eq!(
        fake.fetched(),
        vec![sig(1)],
        "the newest recorded transaction"
    );
    assert_eq!(report.recorded(), 1, "its burn");
    assert_eq!(
        report.collections[0].activity.redelivered, 1,
        "not its transfer again"
    );
    assert_eq!(report.collections[0].burns_unrecorded, 0);

    let events: Vec<(String, i16)> =
        sqlx::query_as("SELECT kind, seq FROM activity WHERE signature = $1 ORDER BY seq")
            .bind(sig(1))
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(events, vec![("transfer".into(), 0), ("burn".into(), 1)]);
    assert_eq!(asset_state(&pool, &mint).await, (true, None, None));
    assert!(report.integrity.is_healthy(), "{:?}", report.integrity);
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_burn_that_cannot_be_recorded_still_marks_the_asset_burned(pool: PgPool) {
    // The supply is zero whether or not the transaction can be found. The
    // asset is burned either way, and the run says which it could not explain.
    //
    // And it writes nothing else on the way. The burn is a signature the node
    // no longer has the transaction for; below it is a sale. A walk that only
    // stopped once a burn was *recorded* would never stop here, and would
    // store that sale — unpriced, as a transfer — which is the one thing a
    // walk over an asset with no recorded history is not to do.
    let (mint, holder, seller) = (pk(1), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &holder, 100).await;

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &holder, false))]),
        signatures: BTreeMap::from([(
            mint.clone(),
            vec![signature_at(&sig(2), 500), signature_at(&sig(1), 300)],
        )]),
        transactions: BTreeMap::from([(sig(1), transfer_tx(&mint, &seller, &holder, 300))]),
        mints: BTreeMap::from([(mint.clone(), mint_account("0"))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    report.log("test");
    assert_eq!(report.burned_on_chain(), 1);
    assert_eq!(report.recorded(), 0);
    assert_eq!(report.collections[0].burns_unrecorded, 1);
    assert_eq!(report.collections[0].burns_deferred, 0);
    assert_eq!(report.collections[0].state.updated, 1);
    assert_eq!(asset_state(&pool, &mint).await, (true, None, None));
    assert_eq!(progress(&pool, collection_id).await["burns_unrecorded"], 1);
    assert_eq!(
        fake.fetched(),
        vec![sig(2), sig(1)],
        "the walk looks further down for the burn"
    );
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM activity")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(rows, 0, "and writes none of what it passes");

    // Burned now, so the mint is not asked again and nothing is walked again.
    let calls = fake.calls();
    let again = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert_eq!(again.burned_on_chain(), 0);
    assert!(again.is_noop(), "{:?}", again.collections);
    assert_eq!(
        fake.calls() - calls,
        2,
        "getSlot and getAssetBatch, and nothing else"
    );
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_stored_burn_that_was_never_applied_is_settled_from_the_mint(pool: PgPool) {
    use indexer_data_model::activity::LiveEvent;
    use indexer_data_model::types::EventKind;

    // The burn was delivered and stored — but its sender contradicted the open
    // interval, because the transfer before it had been dropped. The writer
    // flags such an event instead of applying it, and the rebuild re-derives
    // intervals, not `burned`: the asset stayed live with a burn in its own
    // timeline, and no walk can fix that, because the row is already there.
    let (mint, holder, burner) = (pk(1), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &holder, 100).await;
    record_prior_event(&pool, collection_id, &mint, 400).await;
    let asset_id: i64 = sqlx::query_scalar("SELECT id FROM assets WHERE address = $1")
        .bind(&mint)
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    let applied = activity::record(
        &mut tx,
        &LiveEvent {
            asset_id,
            collection_id,
            signature: &sig(1),
            seq: 0,
            slot: 500,
            block_time: chrono::Utc.timestamp_opt(1_700_000_500, 0).unwrap(),
            kind: EventKind::Burn,
            from_owner: Some(&burner),
            to_owner: None,
            price_lamports: None,
            marketplace: None,
            details: None,
            source: "webhook",
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert!(applied.dirty, "the fixture's burn must be stored unapplied");
    assert_eq!(
        asset_state(&pool, &mint).await,
        (false, Some(holder.clone()), Some(100)),
        "and the asset must still read as live"
    );

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &holder, false))]),
        mints: BTreeMap::from([(mint.clone(), mint_account("0"))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    assert_eq!(report.burned_on_chain(), 1);
    assert_eq!(
        report.collections[0].burns_unrecorded, 0,
        "the burn is on record"
    );
    assert_eq!(
        report.collections[0].state.updated, 1,
        "the mint settles it"
    );
    assert_eq!(report.collections[0].rebuilt, 1);
    assert!(
        fake.fetched().is_empty(),
        "a stored burn needs no walk: {:?}",
        fake.fetched()
    );
    assert_eq!(asset_state(&pool, &mint).await, (true, None, None));
    assert!(report.integrity.is_healthy(), "{:?}", report.integrity);
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn only_a_mint_that_states_a_supply_of_zero_is_a_burn(pool: PgPool) {
    // A burn is never unwritten, so nothing short of the mint account saying
    // so may write one. On the wrong chain every mint is simply missing.
    let (live, gone, other, two, burned) = (pk(1), pk(2), pk(3), pk(4), pk(5));
    let holder = pk(10);
    let mints = [&live, &gone, &other, &two, &burned];
    let collection_id = allowlist_collection(&pool, &mints.map(|mint| mint.to_string())).await;
    let mut assets = BTreeMap::new();
    for mint in mints {
        insert_asset(&pool, collection_id, mint, &holder, 100).await;
        assets.insert(mint.clone(), das_asset(mint, &holder, false));
    }

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets,
        mints: BTreeMap::from([
            // `live` is not listed: supply 1.
            (gone.clone(), Value::Null),
            // An account the node could not parse as a mint.
            (
                other.clone(),
                json!({"data": ["c3lu", "base64"], "owner": pk(91), "lamports": 1, "space": 3}),
            ),
            (two.clone(), mint_account("2")),
            (burned.clone(), mint_account("0")),
        ]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    report.log("test");
    assert_eq!(report.burned_on_chain(), 1);
    assert_eq!(report.collections[0].supply_read, 3, "1, 2 and 0");
    assert_eq!(report.supply_unread(), 2, "no account, and not a mint");

    let rows: Vec<(String, bool)> = sqlx::query_as("SELECT address, burned FROM assets")
        .fetch_all(&pool)
        .await
        .unwrap();
    for (address, is_burned) in rows {
        assert_eq!(is_burned, address == burned, "{address}");
    }
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_supply_read_that_fails_is_reported_and_costs_the_sweep_nothing_else(pool: PgPool) {
    // An endpoint that refuses the call must not take the state pass down with
    // it — and must not read as "nothing was burned" either.
    let (mint, stale, current) = (pk(1), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &stale, 100).await;

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &current, false))]),
        signatures: BTreeMap::from([(mint.clone(), vec![signature_at(&sig(1), 500)])]),
        transactions: BTreeMap::from([(sig(1), transfer_tx(&mint, &stale, &current, 500))]),
        mints_unreadable: true,
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1))
        .await
        .unwrap();
    report.log("test");
    assert_eq!(report.recorded(), 1, "the dropped transfer is still healed");
    assert_eq!(report.burned_on_chain(), 0);
    assert_eq!(
        report.supply_unread(),
        1,
        "and the unread mint is on the record"
    );
    let progress_json = progress(&pool, collection_id).await;
    assert_eq!(progress_json["supply_read"], 0);
    assert_eq!(progress_json["supply_unread"], 1);
    assert!(
        !asset_state(&pool, &mint).await.0,
        "an unread mint is not a burn"
    );
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_probe_does_not_chase_the_last_owner_of_a_burned_asset(pool: PgPool) {
    // DAS keeps naming the holder a plain burn took the token from. To the
    // probe that read as a moved owner on every pass — a write that changes
    // nothing and a walk that finds nothing, every thirty seconds, for as long
    // as the asset stayed near the top of `recent_action`.
    let (mint, holder) = (pk(1), pk(10));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    sqlx::query(
        "INSERT INTO assets (address, collection_id, name, symbol, burned) \
         VALUES ($1, $2, 'Syn #1', 'SYN', true)",
    )
    .bind(&mint)
    .bind(collection_id)
    .execute(&pool)
    .await
    .unwrap();

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &holder, false))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = indexer_ingester::probe::run(&pool, &das, &pipeline)
        .await
        .unwrap();
    assert_eq!(report.tracked, 1);
    assert_eq!(report.stale, 0, "{report:?}");
    assert!(report.is_noop());
    assert_eq!(fake.calls(), 1, "one searchAssets and nothing after it");
}

// ---------------------------------------------------------------------------
// Review round on PIG-343: what a walk may leave behind, and what a second
// reading of a transaction may write
// ---------------------------------------------------------------------------

/// A token moved into an account that was already there, empty, and burned
/// from it, in one transaction — and the transfer of it already on record,
/// which is all the decoder used to read of that transaction. Returns the
/// `getTransaction` payload.
async fn half_recorded_transfer_and_burn(
    pool: &PgPool,
    collection_id: i32,
    mint: &str,
    seller: &str,
    burner: &str,
) -> Value {
    use indexer_data_model::activity::LiveEvent;
    use indexer_data_model::types::EventKind;

    let (src, dst) = (pk(60), pk(61));
    let asset_id: i64 = sqlx::query_scalar("SELECT id FROM assets WHERE address = $1")
        .bind(mint)
        .fetch_one(pool)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    activity::record(
        &mut tx,
        &LiveEvent {
            asset_id,
            collection_id,
            signature: &sig(1),
            seq: 0,
            slot: 500,
            block_time: chrono::Utc.timestamp_opt(1_700_000_500, 0).unwrap(),
            kind: EventKind::Transfer,
            from_owner: Some(seller),
            to_owner: Some(burner),
            price_lamports: None,
            marketplace: None,
            details: None,
            source: "webhook",
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let balance = |index: u64, owner: &str, amount: &str| {
        json!({
            "accountIndex": index, "mint": mint, "owner": owner,
            "uiTokenAmount": {"amount": amount, "decimals": 0},
        })
    };
    let spl = |name: &str, info: Value| {
        json!({"program": "spl-token", "programId": pk(90),
               "parsed": {"type": name, "info": info}})
    };
    json!({
        "slot": 500,
        "transaction": {"message": {
            "accountKeys": [{"pubkey": burner}, {"pubkey": src}, {"pubkey": dst}],
            "instructions": [
                spl("transfer", json!({"source": src, "destination": dst, "amount": "1"})),
                spl("burn", json!({"account": dst, "mint": mint,
                                   "authority": burner, "amount": "1"})),
            ],
        }},
        "meta": {
            "err": null,
            "fee": 5_000,
            "preTokenBalances": [balance(1, seller, "1"), balance(2, burner, "0")],
            "postTokenBalances": [balance(1, seller, "0"), balance(2, burner, "0")],
            "innerInstructions": [],
        },
    })
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn an_unanswered_walk_leaves_the_burn_for_the_next_sweep(pool: PgPool) {
    // The hardest burn to get back: it shares its transaction with the newest
    // event on record. Only this tier reads that transaction again — the
    // generic walk stops *at* the newest recorded slot — and this tier only
    // looks at assets not yet marked burned. So when the endpoint does not
    // answer for the walk, marking the asset burned anyway would put its burn
    // out of every later sweep's reach.
    let (mint, seller, burner) = (pk(1), pk(10), pk(11));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &burner, 500).await;
    let transfer_then_burn =
        half_recorded_transfer_and_burn(&pool, collection_id, &mint, &seller, &burner).await;
    let script = || Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &burner, false))]),
        signatures: BTreeMap::from([(mint.clone(), vec![signature_at(&sig(1), 500)])]),
        transactions: BTreeMap::from([(sig(1), transfer_then_burn.clone())]),
        mints: BTreeMap::from([(mint.clone(), mint_account("0"))]),
        ..Script::default()
    };

    // An endpoint that is throttling: the supply read gets through, the
    // transaction does not.
    let mut throttling = FakeHelius::bind().await;
    throttling.serve(Script {
        throttled: BTreeSet::from(["getTransaction".to_string()]),
        ..script()
    });
    let das = throttling.client();
    let report = reconcile::run(&pool, &das, &pipeline(&pool, &das), Some(1_000))
        .await
        .unwrap();
    report.log("test");
    assert_eq!(report.burned_on_chain(), 1, "the mint was read");
    assert_eq!(report.collections[0].burns_deferred, 1);
    assert_eq!(report.collections[0].burns_unrecorded, 0);
    assert_eq!(
        asset_state(&pool, &mint).await,
        (false, Some(burner.clone()), Some(500)),
        "nothing was settled, so nothing is closed off"
    );
    assert_eq!(progress(&pool, collection_id).await["burns_deferred"], 1);

    // The next sweep, against an endpoint that answers.
    let mut answering = FakeHelius::bind().await;
    answering.serve(script());
    let das = answering.client();
    let report = reconcile::run(&pool, &das, &pipeline(&pool, &das), Some(1_000))
        .await
        .unwrap();
    assert_eq!(report.burned_on_chain(), 1, "still there to be found");
    assert_eq!(report.recorded(), 1);
    assert_eq!(report.collections[0].burns_deferred, 0);
    let events: Vec<(String, i16)> =
        sqlx::query_as("SELECT kind, seq FROM activity WHERE signature = $1 ORDER BY seq")
            .bind(sig(1))
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(events, vec![("transfer".into(), 0), ("burn".into(), 1)]);
    assert_eq!(asset_state(&pool, &mint).await, (true, None, None));
    assert!(report.integrity.is_healthy(), "{:?}", report.integrity);
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_transaction_the_node_refuses_does_not_hold_the_burn_back(pool: PgPool) {
    // The other kind of failed walk. A refusal is an answer, and the same one
    // every hour — a transaction version this client does not ask for was
    // exactly that, for a month. Waiting on it would leave a burned asset
    // served as live for as long as nobody read the log.
    let (mint, holder) = (pk(1), pk(10));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &holder, 100).await;

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &holder, false))]),
        signatures: BTreeMap::from([(mint.clone(), vec![signature_at(&sig(1), 500)])]),
        transactions: BTreeMap::from([(sig(1), burn_tx(&mint, &holder, 500))]),
        mints: BTreeMap::from([(mint.clone(), mint_account("0"))]),
        refused: BTreeSet::from([sig(1)]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    report.log("test");
    assert_eq!(report.burned_on_chain(), 1);
    assert_eq!(report.collections[0].burns_deferred, 0);
    assert_eq!(report.collections[0].burns_unrecorded, 1);
    assert_eq!(asset_state(&pool, &mint).await, (true, None, None));
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_transaction_stored_under_an_older_reading_is_not_half_rewritten(pool: PgPool) {
    use indexer_data_model::activity::LiveEvent;
    use indexer_data_model::types::EventKind;

    // A token leaves its account, comes back and is burned, in one
    // transaction. The decoder used to read the burn alone — the account it
    // passed through has no balance on either side — and stored it as this
    // asset's event number 0. It now reads both moves first, so the burn is
    // number 2. Replayed through `ON CONFLICT DO NOTHING`, the first move
    // would be dropped as a redelivery of the stored burn and a second burn
    // inserted beside it.
    let (mint, holder, other) = (pk(1), pk(10), pk(11));
    let (account, passing) = (pk(60), pk(61));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &holder, 100).await;
    let asset_id: i64 = sqlx::query_scalar("SELECT id FROM assets WHERE address = $1")
        .bind(&mint)
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    activity::record(
        &mut tx,
        &LiveEvent {
            asset_id,
            collection_id,
            signature: &sig(1),
            seq: 0,
            slot: 500,
            block_time: chrono::Utc.timestamp_opt(1_700_000_500, 0).unwrap(),
            kind: EventKind::Burn,
            from_owner: Some(&holder),
            to_owner: None,
            price_lamports: None,
            marketplace: None,
            details: None,
            source: "webhook",
        },
    )
    .await
    .unwrap();

    let spl = |name: &str, info: Value| {
        json!({"program": "spl-token", "programId": pk(90),
               "parsed": {"type": name, "info": info}})
    };
    let round_trip_and_burn = json!({
        "slot": 500,
        "blockTime": 1_700_000_500,
        "transaction": {"message": {
            "accountKeys": [{"pubkey": holder}, {"pubkey": account}, {"pubkey": passing}],
            "instructions": [
                spl("initializeAccount3",
                    json!({"account": passing, "mint": mint, "owner": other})),
                spl("transfer",
                    json!({"source": account, "destination": passing, "amount": "1"})),
                spl("transfer",
                    json!({"source": passing, "destination": account, "amount": "1"})),
                spl("burn", json!({"account": account, "mint": mint,
                                   "authority": holder, "amount": "1"})),
            ],
        }},
        "meta": {
            "err": null,
            "fee": 5_000,
            "preTokenBalances": [{
                "accountIndex": 1, "mint": mint, "owner": holder,
                "uiTokenAmount": {"amount": "1", "decimals": 0},
            }],
            "postTokenBalances": [],
            "innerInstructions": [],
        },
    });

    let fake = FakeHelius::bind().await;
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);
    let signature = sig(1);
    let replay = || pipeline.replay(&signature, 500, &round_trip_and_burn);
    // The old reading is still being written when the new one gets there, as
    // in a rolling deploy, and is long on record the second time.
    let (racing, ()) = tokio::join!(replay(), async {
        until_waiting(&pool).await;
        tx.commit().await.unwrap();
    });
    for outcome in [racing.unwrap(), replay().await.unwrap()] {
        assert_eq!(outcome.contradicted, 3, "{outcome:?}");
        assert_eq!((outcome.recorded, outcome.redelivered), (0, 0));
        assert!(outcome.is_noop(), "nothing written is nothing corrected");
    }

    let rows: Vec<(String, i16)> =
        sqlx::query_as("SELECT kind, seq FROM activity WHERE asset_id = $1 ORDER BY seq")
            .bind(asset_id)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        rows,
        vec![("burn".into(), 0)],
        "the stored reading stands whole: no second burn, no stray transfer"
    );
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_burned_asset_das_still_names_an_owner_for_does_not_end_the_probe(pool: PgPool) {
    // Neither news nor agreement. Counted as agreement, it would be the
    // twentieth in a row here and end the walk one asset short of a real
    // change; counted as news, it was a wasted walk on every pass.
    use indexer_ingester::probe::AGREE_STREAK;

    // The fake serves assets in address order, so roles go by sorted position.
    let mut mints: Vec<String> = (1..=AGREE_STREAK as u8 + 1).map(pk).collect();
    mints.sort();
    let (agreeing, rest) = mints.split_at(AGREE_STREAK - 1);
    let (burned, moved) = (&rest[0], &rest[1]);
    let (holder, stale, current) = (pk(100), pk(101), pk(102));
    let collection_id = allowlist_collection(&pool, &mints).await;

    let mut assets = BTreeMap::new();
    for mint in agreeing {
        insert_asset(&pool, collection_id, mint, &holder, 100).await;
        assets.insert(mint.clone(), das_asset(mint, &holder, false));
    }
    sqlx::query(
        "INSERT INTO assets (address, collection_id, name, symbol, burned) \
         VALUES ($1, $2, 'Syn #1', 'SYN', true)",
    )
    .bind(burned)
    .bind(collection_id)
    .execute(&pool)
    .await
    .unwrap();
    assets.insert(burned.clone(), das_asset(burned, &holder, false));
    insert_asset(&pool, collection_id, moved, &stale, 100).await;
    assets.insert(moved.clone(), das_asset(moved, &current, false));

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets,
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = indexer_ingester::probe::run(&pool, &das, &pipeline)
        .await
        .unwrap();
    assert_eq!(report.scanned, AGREE_STREAK + 1, "{report:?}");
    assert_eq!(report.stale, 1, "the moved owner behind it is still found");
    assert_eq!(report.updated, 1);
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_node_that_says_not_yet_leaves_the_burn_for_the_next_sweep(pool: PgPool) {
    // A JSON-RPC error is an answer, but not always a refusal. "Block not
    // available for slot" is the node describing itself, and it will have the
    // block in a moment. Taken as final, it marked the asset burned with no
    // burn event — and for an asset with no recorded history nothing ever
    // walks it again.
    let (mint, holder) = (pk(1), pk(10));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &holder, 100).await;
    let script = || Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &holder, false))]),
        signatures: BTreeMap::from([(mint.clone(), vec![signature_at(&sig(1), 500)])]),
        transactions: BTreeMap::from([(sig(1), burn_tx(&mint, &holder, 500))]),
        mints: BTreeMap::from([(mint.clone(), mint_account("0"))]),
        ..Script::default()
    };

    let mut behind = FakeHelius::bind().await;
    behind.serve(Script {
        not_yet: BTreeSet::from([sig(1)]),
        ..script()
    });
    let das = behind.client();
    let report = reconcile::run(&pool, &das, &pipeline(&pool, &das), Some(1_000))
        .await
        .unwrap();
    report.log("test");
    assert_eq!(report.collections[0].burns_deferred, 1);
    assert_eq!(report.collections[0].burns_unrecorded, 0);
    assert_eq!(
        asset_state(&pool, &mint).await,
        (false, Some(holder.clone()), Some(100)),
        "not marked burned on a 'not yet'"
    );

    // The next sweep, once the node has caught up.
    let mut caught_up = FakeHelius::bind().await;
    caught_up.serve(script());
    let das = caught_up.client();
    let report = reconcile::run(&pool, &das, &pipeline(&pool, &das), Some(1_000))
        .await
        .unwrap();
    assert_eq!(report.recorded(), 1, "the burn event, an hour late");
    assert_eq!(report.collections[0].burns_deferred, 0);
    assert_eq!(asset_state(&pool, &mint).await, (true, None, None));
}

#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_database_failure_inside_the_walk_defers_the_burn_too(pool: PgPool) {
    // The walk commits each transaction it replays, so the database can fail
    // under one of them and still take the state write that follows. That
    // write would close the question with the burn event unwritten — so a
    // failure that is not the RPC's final answer leaves the asset alone.
    //
    // The failure here is forced: a burn whose token account names an owner
    // that is not a public key, which `activity`'s own CHECK refuses.
    let (mint, holder) = (pk(1), pk(10));
    let collection_id = allowlist_collection(&pool, std::slice::from_ref(&mint)).await;
    insert_asset(&pool, collection_id, &mint, &holder, 100).await;

    let mut fake = FakeHelius::bind().await;
    fake.serve(Script {
        slot: 1_000,
        assets: BTreeMap::from([(mint.clone(), das_asset(&mint, &holder, false))]),
        signatures: BTreeMap::from([(mint.clone(), vec![signature_at(&sig(1), 500)])]),
        transactions: BTreeMap::from([(sig(1), burn_tx(&mint, "not a public key", 500))]),
        mints: BTreeMap::from([(mint.clone(), mint_account("0"))]),
        ..Script::default()
    });
    let das = fake.client();
    let pipeline = pipeline(&pool, &das);

    let report = reconcile::run(&pool, &das, &pipeline, Some(1_000))
        .await
        .unwrap();
    report.log("test");
    assert_eq!(report.burned_on_chain(), 1);
    assert_eq!(report.collections[0].burns_deferred, 1);
    assert_eq!(report.collections[0].burns_unrecorded, 0);
    assert_eq!(
        asset_state(&pool, &mint).await,
        (false, Some(holder), Some(100))
    );
}
