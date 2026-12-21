//! The webhook drain as an `IngestSource`, against Postgres and a loopback RPC.
//!
//! No API key and no network beyond 127.0.0.1. Every address is a synthetic
//! base58 key (CLAUDE.md).
//!
//! Ignored without a database: `cargo test --workspace -- --include-ignored`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use indexer_config::{IngestConfig, Transport};
use indexer_das::DasClient;
use indexer_data_model::webhook_inbox::{self, Delivery};
use indexer_data_model::PgPool;
use indexer_ingest::{
    EventStream, IngestEvent, IngestSource, ResumeFrom, StreamStatus, SubscriptionSpec,
    TransactionFilter,
};
use indexer_ingester::inbox::{WebhookInbox, MAX_ADDRESSES};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

fn sig(seed: u8) -> String {
    bs58::encode([seed; 64]).into_string()
}

fn config() -> IngestConfig {
    IngestConfig {
        transports: vec![Transport::Webhook],
        // Tight, so the test is fast rather than patient.
        webhook_poll_ms: 20,
        webhook_batch: 10,
        webhook_lease_secs: 60,
        webhook_max_attempts: 2,
        // No settling window: the watermark should move as soon as a row is
        // retired, which is what these assertions are about.
        webhook_grace_secs: 0,
        webhook_retain_days: 30,
    }
}

fn delivery(seed: u8, slot: i64, failed: bool) -> Delivery {
    Delivery {
        signature: sig(seed),
        slot,
        block_time: None,
        failed,
        body: json!({ "slot": slot }),
    }
}

/// Scripted for a signature, answers its `getTransaction` with an HTTP 429.
const THROTTLED: Value = Value::Bool(false);
/// The same, and never answers it.
const SILENT: Value = Value::Bool(true);

/// A loopback JSON-RPC that answers `getTransaction` from a script and counts
/// how many times it was asked — so "this path spent no credits" is assertable.
struct FakeRpc {
    base: String,
    calls: Arc<AtomicUsize>,
}

impl FakeRpc {
    async fn start(transactions: BTreeMap<String, Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let served = Arc::clone(&calls);
        let script = Arc::new(transactions);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let (script, served) = (Arc::clone(&script), Arc::clone(&served));
                tokio::spawn(async move {
                    // One request per connection, read until its body is
                    // whole: a read ends wherever a segment did.
                    let mut buffer = Vec::new();
                    let request: Value = loop {
                        let body = String::from_utf8_lossy(&buffer)
                            .split_once("\r\n\r\n")
                            .and_then(|(_, b)| serde_json::from_str(b).ok());
                        if let Some(body) = body {
                            break body;
                        }
                        if stream.read_buf(&mut buffer).await.unwrap_or(0) == 0 {
                            break Value::Null;
                        }
                    };
                    let result = if request["method"] == "getTransaction" {
                        served.fetch_add(1, Ordering::Relaxed);
                        let signature = request["params"][0].as_str().unwrap_or_default();
                        script.get(signature).cloned().unwrap_or(Value::Null)
                    } else {
                        Value::Null
                    };
                    if result == SILENT {
                        std::future::pending::<()>().await;
                    }
                    let status = if result == THROTTLED {
                        "429 Too Many Requests"
                    } else {
                        "200 OK"
                    };
                    let payload =
                        json!({"jsonrpc": "2.0", "id": "indexer", "result": result}).to_string();
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                        payload.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.flush().await;
                });
            }
        });
        Self { base, calls }
    }

    fn client(&self) -> DasClient {
        DasClient::with_endpoint(&self.base, "").unwrap()
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

/// A `getTransaction` response, in the jsonParsed shape the decoder wants —
/// which is the whole reason the drain re-fetches instead of reading the body.
fn transaction(slot: i64) -> Value {
    json!({
        "slot": slot,
        "blockTime": 1_700_000_000i64 + slot,
        "transaction": {"message": {"accountKeys": [], "instructions": []}},
        "meta": {"err": null, "preTokenBalances": [], "postTokenBalances": []},
    })
}

fn spec() -> watch::Receiver<SubscriptionSpec> {
    watch::channel(SubscriptionSpec::default()).1
}

/// Collects up to `want` events, giving up after a deadline so a hang is a
/// failure rather than a stuck suite.
async fn take(stream: &mut indexer_ingest::EventStream, want: usize) -> Vec<IngestEvent> {
    let mut events = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while events.len() < want {
        match tokio::time::timeout_at(deadline, stream.next()).await {
            Ok(Some(Ok(event))) => events.push(event),
            Ok(Some(Err(error))) => panic!("terminal stream error: {error}"),
            Ok(None) => break,
            Err(_) => break,
        }
    }
    events
}

/// The signature of the next transaction, past whatever else comes before it.
async fn next_transaction(stream: &mut EventStream) -> String {
    let next = async {
        loop {
            match stream.next().await {
                Some(Ok(IngestEvent::Transaction(update))) => return update.signature,
                Some(Ok(_)) => {}
                other => panic!("the stream ended: {other:?}"),
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(10), next)
        .await
        .expect("a transaction within 10 s")
}

/// A row's attempts, whether it is claimed, whether it is retired, and why it
/// last failed.
async fn row(pool: &PgPool, seed: u8) -> (i16, bool, bool, Option<String>) {
    sqlx::query_as(
        "SELECT attempts, claimed_at IS NOT NULL, processed_at IS NOT NULL, last_error \
           FROM webhook_inbox WHERE signature = $1",
    )
    .bind(sig(seed))
    .fetch_one(pool)
    .await
    .unwrap()
}

/// A delivery the consumer hands back is not retired. It waits out its lease,
/// saying why, with the cursor held below it; it is fetched and delivered
/// again; and one that keeps coming back is given up on at the cap.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_delivery_handed_back_is_delivered_again_up_to_the_cap(pool: PgPool) {
    let rpc = FakeRpc::start(BTreeMap::from([(sig(1), transaction(100))])).await;
    webhook_inbox::enqueue(&pool, &[delivery(1, 100, false)])
        .await
        .unwrap();
    let mut config = config();
    config.webhook_lease_secs = 1;
    let source = WebhookInbox::new(pool.clone(), rpc.client(), config);
    assert!(!source.redeliver(&sig(1), "early"), "nothing delivered yet");
    let mut stream = source.subscribe(spec(), ResumeFrom::Latest);

    assert_eq!(next_transaction(&mut stream).await, sig(1));
    assert!(!source.redeliver(&sig(2), "another"), "not the one in hand");
    assert!(source.redeliver(&sig(1), "not written"));
    let after = take(&mut stream, 1).await;
    assert!(
        matches!(&after[..], [IngestEvent::SlotCheckpoint(c)] if c.slot == 99),
        "{after:?}"
    );
    assert_eq!(
        row(&pool, 1).await,
        (1, true, false, Some("not written".into()))
    );
    // The consumer is done with it: nothing is in hand to give back.
    assert!(!source.redeliver(&sig(1), "late"));

    // Two attempts are the cap here, so this one is the last.
    assert_eq!(next_transaction(&mut stream).await, sig(1));
    assert_eq!(rpc.calls(), 2);
    assert!(source.redeliver(&sig(1), "still not written"));
    take(&mut stream, 1).await;
    assert_eq!(
        row(&pool, 1).await,
        (2, true, true, Some("still not written".into()))
    );
}

/// The happy path: a queued delivery becomes a transaction event, is retired,
/// and the checkpoint follows it.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_queued_delivery_is_fetched_and_emitted(pool: PgPool) {
    let rpc = FakeRpc::start(BTreeMap::from([(sig(1), transaction(100))])).await;
    webhook_inbox::enqueue(&pool, &[delivery(1, 100, false)])
        .await
        .unwrap();

    let source = WebhookInbox::new(pool.clone(), rpc.client(), config());
    let mut stream = source.subscribe(spec(), ResumeFrom::Latest);
    let events = take(&mut stream, 3).await;

    // `Connected` exactly once and first — it is the consumer's reconcile
    // trigger, never a heartbeat.
    assert!(
        matches!(events[0], IngestEvent::Status(StreamStatus::Connected)),
        "first event was {:?}",
        events[0]
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, IngestEvent::Status(StreamStatus::Connected)))
            .count(),
        1
    );

    let update = events
        .iter()
        .find_map(|e| match e {
            IngestEvent::Transaction(update) => Some(update),
            _ => None,
        })
        .expect("a transaction event");
    assert_eq!(update.signature, sig(1));
    assert_eq!(update.slot, 100);
    assert!(!update.failed);
    assert_eq!(rpc.calls(), 1, "one fetch per delivery");

    drop(stream);
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM webhook_inbox WHERE processed_at IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(pending, 0, "the row is retired once emitted");
}

/// A failed transaction is retired **without** a fetch. The decoder drops
/// failed transactions anyway, so fetching one spends a credit to learn
/// nothing.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_failed_delivery_is_retired_without_spending_a_fetch(pool: PgPool) {
    let rpc = FakeRpc::start(BTreeMap::new()).await;
    webhook_inbox::enqueue(&pool, &[delivery(7, 300, true)])
        .await
        .unwrap();

    let source = WebhookInbox::new(pool.clone(), rpc.client(), config());
    let mut stream = source.subscribe(spec(), ResumeFrom::Latest);
    let events = take(&mut stream, 2).await;
    drop(stream);

    assert_eq!(rpc.calls(), 0, "a failed transaction is never fetched");
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, IngestEvent::Transaction(_))),
        "and never emitted"
    );
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM webhook_inbox WHERE processed_at IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(pending, 0, "but it is retired, so it cannot pin the cursor");
}

/// A signature `getTransaction` never returns must retire at the attempt cap.
/// Left pending it would be re-claimed every lease forever *and* pin the
/// watermark, freezing the cursor behind one bad delivery.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_poison_delivery_retires_at_the_cap(pool: PgPool) {
    // The script is empty, so every fetch answers null.
    let rpc = FakeRpc::start(BTreeMap::new()).await;
    webhook_inbox::enqueue(&pool, &[delivery(3, 500, false)])
        .await
        .unwrap();

    let source = WebhookInbox::new(pool.clone(), rpc.client(), config());
    let mut stream = source.subscribe(spec(), ResumeFrom::Latest);
    // Long enough for both attempts (max_attempts = 2) at a 20 ms poll.
    let _ = take(&mut stream, 6).await;
    drop(stream);

    let (pending, attempts, last_error): (i64, i16, Option<String>) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE processed_at IS NULL), max(attempts), max(last_error) \
           FROM webhook_inbox",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending, 0, "the poison row must not stay pending");
    assert_eq!(attempts, 2, "it is tried up to the cap, not once");
    assert!(
        last_error.is_some_and(|e| e.contains("null")),
        "and records why it was given up on"
    );
}

/// A run that ends at a delivery's last attempt leaves it given up on, and says
/// that nobody settled it. Left pending, it would hold the cursor below it, and
/// end the next run as well. While its lease lasts another drain can't tell
/// whether the attempt is still under way, so its checkpoints stay below it
/// until then.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_delivery_nobody_settled_stops_holding_the_cursor(pool: PgPool) {
    let script = [(1, 100), (2, 200), (3, 300)].map(|(seed, slot)| (sig(seed), transaction(slot)));
    let rpc = FakeRpc::start(BTreeMap::from(script)).await;
    webhook_inbox::enqueue(&pool, &[delivery(1, 100, false)])
        .await
        .unwrap();
    // Two attempts are the cap here, and the lease is a minute. The first two
    // runs ended at it.
    sqlx::query("UPDATE webhook_inbox SET attempts = 2, claimed_at = now() - interval '2 minutes'")
        .execute(&pool)
        .await
        .unwrap();

    // And so does the third: the consumer never comes back for more.
    let source = WebhookInbox::new(pool.clone(), rpc.client(), config());
    let mut stream = source.subscribe(spec(), ResumeFrom::Latest);
    assert_eq!(next_transaction(&mut stream).await, sig(1));
    drop(stream);
    let given_up = "nobody settled its last attempt".to_string();
    assert_eq!(row(&pool, 1).await, (3, true, true, Some(given_up)));

    webhook_inbox::enqueue(&pool, &[delivery(2, 200, false)])
        .await
        .unwrap();
    let source = WebhookInbox::new(pool.clone(), rpc.client(), config());
    let mut stream = source.subscribe(spec(), ResumeFrom::Latest);
    assert_eq!(next_transaction(&mut stream).await, sig(2));
    let during = take(&mut stream, 1).await;
    assert!(
        matches!(&during[..], [IngestEvent::SlotCheckpoint(c)] if c.slot == 99),
        "{during:?}"
    );

    // The lease runs out.
    sqlx::query("UPDATE webhook_inbox SET processed_at = processed_at - interval '1 minute'")
        .execute(&pool)
        .await
        .unwrap();
    webhook_inbox::enqueue(&pool, &[delivery(3, 300, false)])
        .await
        .unwrap();
    assert_eq!(next_transaction(&mut stream).await, sig(3));
    let after = take(&mut stream, 1).await;
    assert!(
        matches!(&after[..], [IngestEvent::SlotCheckpoint(c)] if c.slot == 300),
        "{after:?}"
    );
    assert_eq!(rpc.calls(), 3, "the first is not tried again");
}

/// A cap lowered below what a pending delivery has used up gives up on nothing
/// by itself. The count is from another cap, so the delivery gets an attempt
/// under this one, and what becomes of it decides.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_lower_cap_gives_up_on_nothing_untried(pool: PgPool) {
    let rpc = FakeRpc::start(BTreeMap::from([(sig(1), transaction(100))])).await;
    for (seed, slot) in [(1, 100), (2, 200)] {
        webhook_inbox::enqueue(&pool, &[delivery(seed, slot, false)])
            .await
            .unwrap();
    }
    // Two attempts are the cap here. The first was released after its fourth,
    // the second handed back.
    sqlx::query(
        "UPDATE webhook_inbox SET attempts = 4, last_error = 'not written', claimed_at = \
         CASE WHEN signature = $1 THEN NULL ELSE now() - interval '2 minutes' END",
    )
    .bind(sig(1))
    .execute(&pool)
    .await
    .unwrap();

    let source = WebhookInbox::new(pool.clone(), rpc.client(), config());
    let mut stream = source.subscribe(spec(), ResumeFrom::Latest);
    assert_eq!(next_transaction(&mut stream).await, sig(1));
    let after = take(&mut stream, 1).await;
    assert!(
        matches!(&after[..], [IngestEvent::SlotCheckpoint(c)] if c.slot == 200),
        "{after:?}"
    );
    assert_eq!(rpc.calls(), 2, "one attempt each");
    assert_eq!(row(&pool, 1).await, (5, true, true, None));
    let null = "getTransaction returned null".to_string();
    assert_eq!(row(&pool, 2).await, (5, true, true, Some(null)));
}

/// More addresses to watch than one webhook holds stop nothing here: the list
/// is the registration's, and what the registered one delivers is still to be
/// drained.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_list_no_webhook_holds_is_no_reason_to_stop_draining(pool: PgPool) {
    let rpc = FakeRpc::start(BTreeMap::from([(sig(1), transaction(100))])).await;
    webhook_inbox::enqueue(&pool, &[delivery(1, 100, false)])
        .await
        .unwrap();
    let filter = TransactionFilter {
        account_include: (0..=MAX_ADDRESSES).map(|i| i.to_string()).collect(),
        ..TransactionFilter::default()
    };
    let mut too_long = SubscriptionSpec::default();
    too_long.transactions.insert("tracked".into(), filter);
    let source = WebhookInbox::new(pool.clone(), rpc.client(), config());
    let mut stream = source.subscribe(watch::channel(too_long).1, ResumeFrom::Latest);
    assert_eq!(next_transaction(&mut stream).await, sig(1));
}

/// A drain that outlived its lease leaves alone what another has claimed since:
/// it neither delivers the row nor counts an attempt at it.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_drain_leaves_alone_what_another_has_claimed_since(pool: PgPool) {
    let script = BTreeMap::from([(sig(1), transaction(100)), (sig(2), transaction(200))]);
    let rpc = FakeRpc::start(script).await;
    webhook_inbox::enqueue(&pool, &[delivery(1, 100, false), delivery(2, 200, false)])
        .await
        .unwrap();
    let source = WebhookInbox::new(pool.clone(), rpc.client(), config());
    let mut stream = source.subscribe(spec(), ResumeFrom::Latest);
    assert_eq!(next_transaction(&mut stream).await, sig(1));
    sqlx::query("UPDATE webhook_inbox SET claimed_at = now() WHERE signature = $1")
        .bind(sig(2))
        .execute(&pool)
        .await
        .unwrap();

    let after = take(&mut stream, 1).await;
    assert!(
        matches!(&after[..], [IngestEvent::SlotCheckpoint(c)] if c.slot == 100),
        "{after:?}"
    );
    assert_eq!(row(&pool, 2).await, (0, true, false, None));
}

/// A rate limit ends the batch and costs no delivery an attempt: the one it hit
/// and the one behind it keep the count they had.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_throttled_drain_costs_no_delivery_an_attempt(pool: PgPool) {
    let rpc = FakeRpc::start(BTreeMap::from([(sig(1), THROTTLED)])).await;
    webhook_inbox::enqueue(&pool, &[delivery(1, 100, false), delivery(2, 200, false)])
        .await
        .unwrap();
    sqlx::query("UPDATE webhook_inbox SET attempts = 1 WHERE signature = $1")
        .bind(sig(2))
        .execute(&pool)
        .await
        .unwrap();

    let das = rpc.client().with_max_attempts(1);
    let source = WebhookInbox::new(pool.clone(), das, config());
    let mut stream = source.subscribe(spec(), ResumeFrom::Latest);
    let events = take(&mut stream, 2).await;
    assert!(
        matches!(&events[1], IngestEvent::SlotCheckpoint(c) if c.slot == 99),
        "{events:?}"
    );
    assert_eq!(rpc.calls(), 1, "nothing is asked for behind the first 429");
    for (seed, attempts) in [(1, 0), (2, 1)] {
        let (counted, claimed, retired, error) = row(&pool, seed).await;
        assert_eq!((counted, claimed, retired), (attempts, false, false));
        assert!(error.is_some(), "{seed} says why it waits");
    }
}

/// A delivery is charged nothing while its fetch is under way. Charged up front,
/// it would have to be given back what a rate limit is not worth, and a drain
/// that stopped before it could would leave the charge behind: at the cap, a
/// delivery given up on with nothing ever wrong with it.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_fetch_without_an_answer_costs_a_delivery_nothing(pool: PgPool) {
    webhook_inbox::enqueue(&pool, &[delivery(1, 100, false)])
        .await
        .unwrap();
    // Two attempts are the cap here, so the one it is on is its last.
    sqlx::query("UPDATE webhook_inbox SET attempts = 2")
        .execute(&pool)
        .await
        .unwrap();

    let silent = FakeRpc::start(BTreeMap::from([(sig(1), SILENT)])).await;
    let source = WebhookInbox::new(pool.clone(), silent.client(), config());
    let mut stream = source.subscribe(spec(), ResumeFrom::Latest);
    let asked = async {
        while silent.calls() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        signature = next_transaction(&mut stream) => panic!("{signature} was never sent"),
        () = asked => {}
    }
    drop(stream);
    let waiting = row(&pool, 1).await;

    // Its lease runs out, and Helius answers again.
    sqlx::query("UPDATE webhook_inbox SET claimed_at = now() - interval '2 minutes'")
        .execute(&pool)
        .await
        .unwrap();
    let rpc = FakeRpc::start(BTreeMap::from([(sig(1), transaction(100))])).await;
    let source = WebhookInbox::new(pool.clone(), rpc.client(), config());
    let mut stream = source.subscribe(spec(), ResumeFrom::Latest);
    assert_eq!(next_transaction(&mut stream).await, sig(1));
    assert_eq!(waiting, (2, true, false, None));
}

/// The checkpoint invariant, end to end: with a row still pending, the drain
/// must not claim a slot at or above it.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_checkpoint_never_passes_a_pending_delivery(pool: PgPool) {
    // 100 is fetchable; 200 is not scripted, so it stays pending after its
    // attempts — and must hold the cursor below itself the whole time.
    let rpc = FakeRpc::start(BTreeMap::from([(sig(1), transaction(100))])).await;
    webhook_inbox::enqueue(&pool, &[delivery(1, 100, false), delivery(2, 200, false)])
        .await
        .unwrap();

    // One attempt only, so signature 2 stays pending rather than retiring.
    let mut config = config();
    config.webhook_max_attempts = i16::MAX;
    let source = WebhookInbox::new(pool.clone(), rpc.client(), config);
    let mut stream = source.subscribe(spec(), ResumeFrom::Latest);
    let events = take(&mut stream, 4).await;
    drop(stream);

    let checkpoints: Vec<u64> = events
        .iter()
        .filter_map(|e| match e {
            IngestEvent::SlotCheckpoint(checkpoint) => Some(checkpoint.slot),
            _ => None,
        })
        .collect();
    assert!(!checkpoints.is_empty(), "the drain must checkpoint");
    for slot in &checkpoints {
        assert!(
            *slot < 200,
            "checkpointed {slot} while slot 200 was still pending"
        );
        assert!(*slot > 0, "0 would make seed_cursor walk all of history");
    }
}
