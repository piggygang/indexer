//! The archival crawl end to end, against a fake Helius served from loopback.
//!
//! No `HELIUS_API_KEY` and no network: CI runs `--include-ignored` without a
//! key, so nothing here may depend on one. Every address is a synthetic base58
//! key (CLAUDE.md), including the marketplace program — the venue registry is
//! built in memory rather than read from `config/`.
//!
//! The two scenarios are the two halves of the design: an asset whose history
//! is entirely visible on its own address (one call, no expansion), and one
//! whose sale is invisible there and only shows up on its token account —
//! which is what a pre-`transferChecked` escrow move actually looks like.

use std::collections::BTreeMap;
use std::sync::Arc;

use indexer_activity::classify::TimelineEvent;
use indexer_activity::{chain, Options, Venues};
use indexer_das::DasClient;
use indexer_data_model::activity::{self, in_timeline_order, LiveEvent};
use indexer_data_model::types::EventKind;
use indexer_data_model::{coverage, PgPool};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn pk(seed: u8) -> String {
    bs58::encode([seed; 32]).into_string()
}

fn sig(seed: u8) -> String {
    bs58::encode([seed; 64]).into_string()
}

/// A `getTransaction`-shaped transaction, which is exactly what
/// `getTransactionsForAddress` returns for `transactionDetails: "full"`.
struct Tx {
    signature: String,
    slot: i64,
    keys: Vec<String>,
    instructions: Vec<Value>,
    pre: Vec<Value>,
    post: Vec<Value>,
    lamports: Vec<(u64, u64)>,
}

impl Tx {
    fn value(&self) -> Value {
        let (pre_balances, post_balances): (Vec<u64>, Vec<u64>) =
            self.lamports.iter().copied().unzip();
        json!({
            "slot": self.slot,
            "blockTime": 1_700_000_000i64 + self.slot,
            "transaction": {
                "signatures": [self.signature],
                "message": {
                    "accountKeys": self.keys.iter().map(|k| json!({"pubkey": k})).collect::<Vec<_>>(),
                    "instructions": self.instructions,
                },
            },
            "meta": {
                "err": null,
                "fee": 5_000,
                "preBalances": pre_balances,
                "postBalances": post_balances,
                "preTokenBalances": self.pre,
                "postTokenBalances": self.post,
                "innerInstructions": [],
            },
        })
    }
}

fn balance(index: u64, mint: &str, owner: Option<&str>, amount: &str) -> Value {
    let mut entry = json!({
        "accountIndex": index, "mint": mint,
        "uiTokenAmount": {"amount": amount, "decimals": 0},
    });
    // Absent on pre-2022 transactions — the case the owner map exists for.
    if let Some(owner) = owner {
        entry["owner"] = json!(owner);
    }
    entry
}

fn spl(name: &str, info: Value) -> Value {
    json!({"program": "spl-token", "programId": pk(90), "parsed": {"type": name, "info": info}})
}

/// A minimal HTTP/1.1 server that answers `getTransactionsForAddress` from a
/// fixed per-address script. Hand-rolled for the same reason the DAS test's
/// fake is: one test does not justify a mock-server dependency.
struct FakeHelius {
    base: String,
    listener: Option<TcpListener>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

impl FakeHelius {
    async fn bind() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        Self {
            base,
            listener: Some(listener),
            calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    /// `script` maps an address to the transactions a query on it returns.
    fn serve(&mut self, script: BTreeMap<String, Vec<Value>>) {
        let listener = self.listener.take().unwrap();
        let calls = Arc::clone(&self.calls);
        tokio::spawn(async move {
            let script = Arc::new(script);
            while let Ok((stream, _)) = listener.accept().await {
                let (script, calls) = (Arc::clone(&script), Arc::clone(&calls));
                tokio::spawn(async move {
                    let _ = handle(stream, script, calls).await;
                });
            }
        });
    }

    /// How many archival queries were issued — the adaptive-crawl assertion.
    fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::Relaxed)
    }
}

async fn handle(
    mut stream: TcpStream,
    script: Arc<BTreeMap<String, Vec<Value>>>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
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

    let result = match body["method"].as_str() {
        Some("getTransactionsForAddress") => {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let address = body["params"][0].as_str().unwrap_or_default();
            let token = body["params"][1]["paginationToken"].as_str();
            let rows = script.get(address).cloned().unwrap_or_default();
            // Page 1 returns everything and still hands back a token — the
            // real endpoint does, which is why the crawl pages until empty.
            match token {
                None => json!({"data": rows, "paginationToken": "1:0"}),
                Some(_) => json!({"data": [], "paginationToken": null}),
            }
        }
        _ => Value::Null,
    };
    let payload = json!({"jsonrpc": "2.0", "id": "indexer", "result": result}).to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await
}

/// `(kind, from_owner, to_owner, price_lamports, marketplace)` — the five
/// columns the contract promises and the classifier decides.
type ActivityRow = (
    String,
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<String>,
);

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

async fn seed(pool: &PgPool, mint: &str, owner: &str) -> i32 {
    let collection_id: i32 = sqlx::query_scalar(
        "INSERT INTO collections (slug, name, standard, verified_creator, symbol, enabled) \
         VALUES ('syn-gang', 'Syn Gang', 'token_metadata', $1, 'SYN', true) RETURNING id",
    )
    .bind(pk(200))
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO assets (address, collection_id, name, owner, owner_slot) \
         VALUES ($1, $2, 'Syn #1', $3, 1)",
    )
    .bind(mint)
    .bind(collection_id)
    .bind(owner)
    .execute(pool)
    .await
    .unwrap();
    collection_id
}

/// mint -> A, then A sells to B through a marketplace program.
fn history(mint: &str, ata_a: &str, ata_b: &str, a: &str, b: &str, venue: &str) -> (Value, Value) {
    let mint_tx = Tx {
        signature: sig(1),
        slot: 100,
        keys: vec![a.to_string(), ata_a.to_string(), mint.to_string()],
        instructions: vec![
            json!({
                "program": "spl-associated-token-account",
                "programId": pk(91),
                "parsed": {"type": "create", "info": {"account": ata_a, "mint": mint, "wallet": a}},
            }),
            spl("mintTo", json!({"account": ata_a, "mint": mint})),
        ],
        pre: vec![],
        // No `owner`: a 2021 validator did not record it, so the receiver can
        // only come from the `create` instruction above.
        post: vec![balance(1, mint, None, "1")],
        lamports: vec![(2_000_000_000, 1_997_955_720), (0, 2_039_280), (0, 0)],
    };
    let sale_tx = Tx {
        signature: sig(2),
        slot: 200,
        keys: vec![
            b.to_string(),
            a.to_string(),
            ata_a.to_string(),
            ata_b.to_string(),
            venue.to_string(),
        ],
        instructions: vec![
            json!({"programId": venue, "accounts": [ata_a, ata_b]}),
            // The buyer's token account is created in the sale itself, which
            // is the only thing that names them: the balances below carry no
            // `owner`, and a plain `transfer` names no wallet.
            json!({
                "program": "spl-associated-token-account",
                "programId": pk(91),
                "parsed": {"type": "create", "info": {"account": ata_b, "mint": mint, "wallet": b}},
            }),
            spl(
                "transfer",
                json!({"source": ata_a, "destination": ata_b, "authority": a}),
            ),
        ],
        pre: vec![balance(2, mint, None, "1")],
        post: vec![balance(3, mint, None, "1")],
        // The buyer pays 0.58 SOL plus the fee; the seller nets it less a
        // royalty that goes nowhere we model.
        lamports: vec![
            (3_000_000_000, 2_419_995_000),
            (0, 545_200_000),
            (0, 0),
            (0, 0),
            (0, 0),
        ],
    };
    (mint_tx.value(), sale_tx.value())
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

async fn run(pool: &PgPool, das: &DasClient, venues: &Venues) -> indexer_activity::Report {
    indexer_activity::run(pool, das, venues, &Options::default(), |_| {})
        .await
        .unwrap()
}

#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_visible_history_is_crawled_in_one_call_and_is_idempotent(pool: PgPool) {
    let (mint, ata_a, ata_b) = (pk(1), pk(2), pk(3));
    let (a, b, venue) = (pk(10), pk(11), pk(92));
    seed(&pool, &mint, &b).await;

    let (mint_tx, sale_tx) = history(&mint, &ata_a, &ata_b, &a, &b, &venue);
    let mut fake = FakeHelius::bind().await;
    fake.serve(BTreeMap::from([(mint.clone(), vec![mint_tx, sale_tx])]));
    let das = DasClient::with_endpoint(&fake.base, "").unwrap();
    let venues: Venues = [(venue.clone(), "Synthetic Market".to_string())]
        .into_iter()
        .collect();

    let report = run(&pool, &das, &venues).await;
    let totals = report.totals();
    assert_eq!((totals.assets, totals.signatures, totals.events), (1, 2, 2));
    assert_eq!(totals.sales, 1);
    assert_eq!(totals.expanded, 0, "the asset's own address sufficed");
    assert_eq!(totals.mismatched, 0, "the derived owner agrees with DAS");
    assert_eq!(fake.calls(), 2, "one page plus the empty page that ends it");

    // The 2021 mint had no `owner` on its balance; only the map from the
    // `create` instruction makes it a mint at all.
    let rows: Vec<ActivityRow> = sqlx::query_as(
        "SELECT kind, from_owner, to_owner, price_lamports, marketplace \
               FROM activity ORDER BY slot",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(rows[0].0, "mint");
    assert_eq!(rows[0].2.as_deref(), Some(a.as_str()));
    assert_eq!(rows[1].0, "sale");
    assert_eq!(
        rows[1].3,
        Some(580_000_000),
        "the buyer's side, net of the fee"
    );
    assert_eq!(rows[1].4.as_deref(), Some("Synthetic Market"));

    let intervals: Vec<(String, i64, Option<i64>)> = sqlx::query_as(
        "SELECT owner, from_slot, to_slot FROM ownership_history ORDER BY from_slot",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        intervals,
        vec![(a, 100, Some(200)), (b, 200, None)],
        "ownership derived from the transfer chain, one open interval"
    );

    let before = fake.calls();
    let again = run(&pool, &das, &venues).await;
    assert!(
        again.is_noop(),
        "re-running a crawled collection must change nothing: {:?}",
        again.totals()
    );
    assert!(
        fake.calls() > before,
        "it re-reads the chain but writes nothing"
    );
}

#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_sale_invisible_on_the_mint_is_found_on_the_token_account(pool: PgPool) {
    let (mint, ata_a, ata_b) = (pk(1), pk(2), pk(3));
    let (a, b, venue) = (pk(10), pk(11), pk(92));
    seed(&pool, &mint, &b).await;

    // The escrow-era shape: a plain `transfer` names neither the mint nor the
    // wallets, so a query on the mint address never sees the sale.
    let (mint_tx, sale_tx) = history(&mint, &ata_a, &ata_b, &a, &b, &venue);
    let mut fake = FakeHelius::bind().await;
    fake.serve(BTreeMap::from([
        (mint.clone(), vec![mint_tx]),
        (ata_a.clone(), vec![sale_tx]),
    ]));
    let das = DasClient::with_endpoint(&fake.base, "").unwrap();
    let venues: Venues = [(venue.clone(), "Synthetic Market".to_string())]
        .into_iter()
        .collect();

    let totals = run(&pool, &das, &venues).await.totals();
    assert_eq!(
        totals.expanded, 1,
        "round 1 derived owner A while DAS says B, so the crawl expanded"
    );
    assert_eq!(
        totals.events, 2,
        "the mint and the sale the mint query missed"
    );
    assert_eq!(totals.sales, 1);
    assert_eq!(totals.mismatched, 0, "expansion closed the gap");

    let owner: Option<String> =
        sqlx::query_scalar("SELECT owner FROM ownership_history WHERE to_slot IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(owner.as_deref(), Some(b.as_str()));
}

#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_recrawl_does_not_write_a_new_reading_over_an_older_one(pool: PgPool) {
    use indexer_data_model::activity::{self, LiveEvent};
    use indexer_data_model::types::EventKind;

    // A crawl over an asset that already has rows decodes every transaction
    // behind them again — and since PIG-343 not always the way they were
    // decoded when they were stored. Here a token leaves its account, comes
    // back and is burned in one transaction. The old decoder read the burn
    // alone and stored it as this asset's event 0; the new one reads both
    // moves first, so the burn is event 2. Through `ON CONFLICT DO NOTHING`
    // that is the first move dropped as a "redelivery" of the stored burn,
    // and a second burn inserted beside it.
    let (mint, account, passing) = (pk(1), pk(2), pk(3));
    let (holder, other) = (pk(10), pk(11));
    let collection_id = seed(&pool, &mint, &holder).await;
    let asset_id: i64 = sqlx::query_scalar("SELECT id FROM assets WHERE address = $1")
        .bind(&mint)
        .fetch_one(&pool)
        .await
        .unwrap();
    let block_time = sqlx::types::chrono::DateTime::from_timestamp(1_700_000_300, 0).unwrap();
    let known = activity::CrawledSignature {
        signature: sig(5),
        slot: 300,
        block_time: Some(block_time),
        failed: false,
    };
    activity::record_signatures(&pool, asset_id, &[known])
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    activity::record(
        &mut tx,
        &LiveEvent {
            asset_id,
            collection_id,
            signature: &sig(5),
            seq: 0,
            slot: 300,
            block_time,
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

    let round_trip_and_burn = Tx {
        signature: sig(5),
        slot: 300,
        keys: vec![holder.clone(), account.clone(), passing.clone()],
        instructions: vec![
            spl(
                "initializeAccount3",
                json!({"account": passing, "mint": mint, "owner": other}),
            ),
            spl(
                "transfer",
                json!({"source": account, "destination": passing, "amount": "1"}),
            ),
            spl(
                "transfer",
                json!({"source": passing, "destination": account, "amount": "1"}),
            ),
            spl(
                "burn",
                json!({"account": account, "mint": mint, "authority": holder, "amount": "1"}),
            ),
        ],
        pre: vec![balance(1, &mint, Some(&holder), "1")],
        post: vec![],
        lamports: vec![(1_000_000_000, 999_995_000), (2_039_280, 2_039_280), (0, 0)],
    };
    let mut fake = FakeHelius::bind().await;
    fake.serve(BTreeMap::from([(
        mint.clone(),
        vec![round_trip_and_burn.value()],
    )]));
    let das = DasClient::with_endpoint(&fake.base, "").unwrap();
    let venues = Venues::default();
    let stored = || async {
        sqlx::query_as::<_, (String, i16)>(
            "SELECT kind, seq FROM activity WHERE asset_id = $1 ORDER BY seq",
        )
        .bind(asset_id)
        .fetch_all(&pool)
        .await
        .unwrap()
    };

    // A plain re-crawl: nothing of the new reading is written, and it says so,
    // even where the live pipeline is still writing the old one.
    let (report, ()) = tokio::join!(run(&pool, &das, &venues), async {
        until_waiting(&pool).await;
        tx.commit().await.unwrap();
    });
    let totals = report.totals();
    assert_eq!(totals.contradicted, 3, "{totals:?}");
    assert_eq!(totals.events, 0);
    assert_eq!(
        stored().await,
        vec![("burn".into(), 0)],
        "the stored reading stands whole: no second burn, no stray transfer"
    );
    assert!(
        report.collections[0]
            .warnings
            .iter()
            .any(|warning| warning.contains("--reclassify")),
        "{:?}",
        report.collections[0].warnings
    );

    // The remedy it names replaces the asset's rows as one set.
    let report = indexer_activity::run(
        &pool,
        &das,
        &venues,
        &Options {
            reclassify: true,
            ..Options::default()
        },
        |_| {},
    )
    .await
    .unwrap();
    let totals = report.totals();
    assert_eq!((totals.contradicted, totals.events), (0, 3), "{totals:?}");
    assert_eq!(
        stored().await,
        vec![
            ("transfer".into(), 0),
            ("transfer".into(), 1),
            ("burn".into(), 2)
        ]
    );
}

/// `--reclassify` replaces an asset's rows with what the crawl reads now, so
/// whatever it does not read has to survive it. Two things may be missing from
/// a crawl that finds a complete timeline: a round trip through an escrow that
/// only the token account shows, which it has to go and look for, and a
/// transfer the live pipeline recorded while the crawl was waiting, which no
/// archive has yet.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_reclassification_loses_nothing_that_was_stored(pool: PgPool) {
    let (mint, ata_a, ata_b, in_escrow) = (pk(1), pk(2), pk(3), pk(4));
    let (a, b, escrow, buyer, venue) = (pk(10), pk(11), pk(12), pk(13), pk(92));
    let collection_id = seed(&pool, &mint, &buyer).await;
    let (mint_tx, sale_tx) = history(&mint, &ata_a, &ata_b, &a, &b, &venue);
    // Plain transfers between two token accounts name neither the mint nor a
    // wallet, so a query on the mint does not return these.
    let step = |seed: u8, instructions: Vec<Value>, before: u64, after: u64| {
        Tx {
            signature: sig(seed),
            slot: i64::from(seed) * 100,
            keys: vec![b.clone(), ata_b.clone(), in_escrow.clone()],
            instructions,
            pre: vec![balance(before, &mint, None, "1")],
            post: vec![balance(after, &mint, None, "1")],
            lamports: vec![(0, 0); 3],
        }
        .value()
    };
    let to_the_escrow = vec![
        spl(
            "initializeAccount",
            json!({"account": in_escrow, "mint": mint, "owner": escrow}),
        ),
        spl(
            "transfer",
            json!({"source": ata_b, "destination": in_escrow}),
        ),
    ];
    let and_back = vec![spl(
        "transfer",
        json!({"source": in_escrow, "destination": ata_b}),
    )];
    let mut fake = FakeHelius::bind().await;
    fake.serve(BTreeMap::from([
        (mint.clone(), vec![mint_tx, sale_tx.clone()]),
        (
            ata_b.clone(),
            vec![
                sale_tx,
                step(3, to_the_escrow, 1, 2),
                step(4, and_back, 2, 1),
            ],
        ),
    ]));
    let das = DasClient::with_endpoint(&fake.base, "").unwrap();
    let venues = Venues::default();
    let crawl = |reclassify| {
        let (pool, das, venues) = (&pool, &das, &venues);
        async move {
            let options = Options {
                reclassify,
                ..Options::default()
            };
            let run = indexer_activity::run(pool, das, venues, &options, |_| {});
            run.await.unwrap().totals()
        }
    };

    // DAS already names the buyer, so the first crawl looks everywhere for the
    // transfer to them. It finds the round trip.
    let first = crawl(false).await;
    assert_eq!((first.events, first.expanded), (4, 1), "{first:?}");
    let stored = timeline(&pool).await;
    assert_eq!(stored.len(), 4);
    let owner: Option<String> = sqlx::query_scalar("SELECT owner FROM assets")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(owner, Some(b.clone()), "as far as the timeline goes");

    // Now nothing is missing between the mint and the owner. The round trip is
    // on record all the same, and so it is read again.
    let again = crawl(true).await;
    assert_eq!((again.events, again.kept), (4, 0), "{again:?}");
    assert_eq!(timeline(&pool).await, stored);

    // The transfer to the buyer arrives, live, and the archive lags behind.
    let asset_id: i64 = sqlx::query_scalar("SELECT id FROM assets")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    activity::record(
        &mut tx,
        &LiveEvent {
            asset_id,
            collection_id,
            signature: &sig(5),
            seq: 0,
            slot: 500,
            block_time: sqlx::types::chrono::DateTime::from_timestamp(1_700_000_500, 0).unwrap(),
            kind: EventKind::Transfer,
            from_owner: Some(&b),
            to_owner: Some(&buyer),
            price_lamports: None,
            marketplace: None,
            details: None,
            source: "webhook",
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let behind = crawl(true).await;
    assert_eq!((behind.events, behind.kept), (4, 1), "{behind:?}");
    assert_eq!((behind.rebuilt, behind.mismatched), (1, 0), "{behind:?}");
    let now = timeline(&pool).await;
    assert_eq!(now[..4], stored);
    assert_eq!(
        now[4..],
        [("transfer".into(), Some(b.clone()), Some(buyer.clone()))]
    );
    let holders: Vec<(String, i64, Option<i64>)> = sqlx::query_as(
        "SELECT owner, from_slot, to_slot FROM ownership_history ORDER BY from_slot",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        holders,
        [
            (a, 100, Some(200)),
            (b.clone(), 200, Some(300)),
            (escrow, 300, Some(400)),
            (b, 400, Some(500)),
            (buyer, 500, None),
        ]
    );
    // One transaction wrote the events and the owners, so nobody can read the
    // one without the other: owners that lack the transfer that was kept.
    let writes: i64 = sqlx::query_scalar(
        "SELECT count(DISTINCT written) FROM ( \
             SELECT xmin::text AS written FROM ownership_history \
             UNION ALL SELECT xmin::text FROM activity WHERE signature <> $1) rows",
    )
    .bind(sig(5))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(writes, 1);
    assert!(crawl(false).await.is_noop(), "and a plain crawl agrees");
}

/// An event cannot be written without a block time. Where the archive returns a
/// transaction without one, there is nothing to put in the place of what is
/// stored of it, so that stays.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_reclassification_keeps_what_it_cannot_date(pool: PgPool) {
    let (mint, ata_a, ata_b) = (pk(1), pk(2), pk(3));
    let (a, b, venue) = (pk(10), pk(11), pk(92));
    seed(&pool, &mint, &b).await;
    let (mint_tx, sale_tx) = history(&mint, &ata_a, &ata_b, &a, &b, &venue);
    let mut undated = sale_tx.clone();
    undated["blockTime"] = Value::Null;

    let crawl = |sale: Value, reclassify| {
        let (pool, mint) = (&pool, mint.clone());
        let transactions = vec![mint_tx.clone(), sale];
        async move {
            let mut fake = FakeHelius::bind().await;
            fake.serve(BTreeMap::from([(mint, transactions)]));
            let das = DasClient::with_endpoint(&fake.base, "").unwrap();
            let options = Options {
                reclassify,
                ..Options::default()
            };
            indexer_activity::run(pool, &das, &Venues::default(), &options, |_| {})
                .await
                .unwrap()
                .totals()
        }
    };
    let first = crawl(sale_tx, false).await;
    assert_eq!((first.events, first.undated), (2, 0), "{first:?}");
    let stored = timeline(&pool).await;

    let again = crawl(undated, true).await;
    assert_eq!(
        (again.events, again.undated, again.kept),
        (1, 1, 1),
        "{again:?}"
    );
    assert_eq!(again.mismatched, 0, "{again:?}");
    assert_eq!(timeline(&pool).await, stored);
}

/// `setAuthority` as the node parses it: `from` signs the token account, and
/// the token in it, over to `to`.
fn hand_over(account: &str, from: &str, to: &str) -> Value {
    spl(
        "setAuthority",
        json!({"account": account, "authority": from,
               "authorityType": "accountOwner", "newAuthority": to}),
    )
}

/// `(kind, from_owner, to_owner)` of everything stored, oldest first.
async fn timeline(pool: &PgPool) -> Vec<(String, Option<String>, Option<String>)> {
    sqlx::query_as("SELECT kind, from_owner, to_owner FROM activity ORDER BY slot, seq")
        .fetch_all(pool)
        .await
        .unwrap()
}

/// PIG-187 end to end. A pig is listed on a marketplace that takes the whole
/// token account into its escrow and moves nothing. Its timeline was crawled
/// while the decoder read only moves, so it ends on the seller while DAS names
/// the escrow. A plain re-crawl completes it: the reading of the stored
/// transactions has not changed, so nothing contradicts them and nothing has
/// to be reclassified.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_recrawl_adds_the_listing_an_older_decoder_could_not_read(pool: PgPool) {
    let (mint, ata_a, ata_b) = (pk(1), pk(2), pk(3));
    let (a, b, escrow, venue) = (pk(10), pk(11), pk(12), pk(92));
    seed(&pool, &mint, &escrow).await;
    // DAS named the escrow long after the last of these transactions.
    sqlx::query("UPDATE assets SET owner_slot = 999")
        .execute(&pool)
        .await
        .unwrap();
    let venues: Venues = [(venue.clone(), "Synthetic Market".to_string())]
        .into_iter()
        .collect();
    let (mint_tx, sale_tx) = history(&mint, &ata_a, &ata_b, &a, &b, &venue);
    let listing = |instruction: Value| {
        Tx {
            signature: sig(3),
            slot: 300,
            keys: vec![b.clone(), ata_b.clone(), pk(13), venue.clone()],
            instructions: vec![
                json!({"programId": venue, "accounts": [b, ata_b, mint]}),
                instruction,
            ],
            pre: vec![balance(1, &mint, Some(&b), "1")],
            post: vec![balance(1, &mint, Some(&escrow), "1")],
            // The seller funds the marketplace's record of the listing. That
            // rent is all the money there is, so this is not a sale.
            lamports: vec![
                (1_000_000_000, 997_760_840),
                (2_039_280, 2_039_280),
                (0, 2_234_160),
                (1, 1),
            ],
        }
        .value()
    };
    let crawl = |listing: Value| {
        let script = BTreeMap::from([(
            mint.clone(),
            vec![mint_tx.clone(), sale_tx.clone(), listing],
        )]);
        let (pool, venues) = (&pool, &venues);
        async move {
            let mut fake = FakeHelius::bind().await;
            fake.serve(script);
            let das = DasClient::with_endpoint(&fake.base, "").unwrap();
            run(pool, &das, venues).await.totals()
        }
    };

    // What the decoder used to see in the listing: an instruction it did not
    // know, and no event.
    let before = crawl(listing(spl("unknown", json!({"account": ata_b})))).await;
    assert_eq!((before.events, before.mismatched), (2, 1), "{before:?}");
    let lacking = coverage::incomplete(&pool, None).await.unwrap();
    assert_eq!(
        lacking
            .iter()
            .map(|asset| (
                asset.address.as_str(),
                asset.derived_owner.as_deref(),
                asset.observed_owner.as_deref()
            ))
            .collect::<Vec<_>>(),
        [(mint.as_str(), Some(b.as_str()), Some(escrow.as_str()))]
    );

    let after = crawl(listing(hand_over(&ata_b, &b, &escrow))).await;
    assert_eq!((after.events, after.sales), (1, 0), "{after:?}");
    assert_eq!((after.contradicted, after.mismatched), (0, 0), "{after:?}");
    let covered = &coverage::by_collection(&pool).await.unwrap()[0];
    assert_eq!((covered.assets, covered.complete), (1, 1), "{covered:?}");
    assert_eq!(
        timeline(&pool).await.last().unwrap(),
        &("transfer".into(), Some(b.clone()), Some(escrow.clone()))
    );
    let intervals: Vec<(String, i64, Option<i64>)> = sqlx::query_as(
        "SELECT owner, from_slot, to_slot FROM ownership_history ORDER BY from_slot",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        intervals[1..],
        [(b.clone(), 200, Some(300)), (escrow.clone(), 300, None)]
    );

    let again = crawl(listing(hand_over(&ata_b, &b, &escrow))).await;
    assert!(again.is_noop(), "{again:?}");
}

/// The same marketplace mechanics in 2021, when no balance named an owner. The
/// owner of each token account comes from the transactions around it, and has
/// to change where a hand-over changes it: the escrow holds the account after
/// the listing, so the token that goes back to the seller's other account is a
/// delisting. With one owner per account for all time it was the seller moving
/// their own token, which is no event, and the timeline ended on the escrow.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn an_account_handed_over_in_2021_belongs_to_the_escrow_from_then_on(pool: PgPool) {
    let (mint, listed, returned, sold) = (pk(1), pk(2), pk(3), pk(4));
    let (seller, escrow, buyer) = (pk(10), pk(12), pk(11));
    seed(&pool, &mint, &buyer).await;
    let opened = |account: &str, wallet: &str| {
        json!({
            "program": "spl-associated-token-account",
            "programId": pk(91),
            "parsed": {"type": "create",
                       "info": {"account": account, "mint": mint, "wallet": wallet}},
        })
    };
    let moved = |from: &str, to: &str| {
        spl(
            "transfer",
            json!({"source": from, "destination": to, "amount": "1"}),
        )
    };
    // Which account holds the token before and after, by its place in `keys`.
    let step = |seed: u8, instructions: Vec<Value>, before: Option<u64>, after: u64| {
        let held = |index: u64| balance(index, &mint, None, "1");
        Tx {
            signature: sig(seed),
            slot: i64::from(seed) * 100,
            keys: vec![
                pk(50),
                listed.clone(),
                returned.clone(),
                sold.clone(),
                mint.clone(),
            ],
            instructions,
            pre: before.map(held).into_iter().collect(),
            post: vec![held(after)],
            lamports: vec![(0, 0); 5],
        }
        .value()
    };
    let transactions = vec![
        // Nothing in this one says whose account that is. The first that does
        // is the listing, and it says whose it was until then.
        step(
            1,
            vec![spl("mintTo", json!({"account": listed, "mint": mint}))],
            None,
            1,
        ),
        step(2, vec![hand_over(&listed, &seller, &escrow)], Some(1), 1),
        step(
            3,
            vec![opened(&returned, &seller), moved(&listed, &returned)],
            Some(1),
            2,
        ),
        // Listed again from the other account, and sold out of it.
        step(4, vec![hand_over(&returned, &seller, &escrow)], Some(2), 2),
        step(
            5,
            vec![opened(&sold, &buyer), moved(&returned, &sold)],
            Some(2),
            3,
        ),
    ];

    let mut fake = FakeHelius::bind().await;
    fake.serve(BTreeMap::from([(mint.clone(), transactions)]));
    let das = DasClient::with_endpoint(&fake.base, "").unwrap();
    let totals = run(&pool, &das, &Venues::default()).await.totals();
    let hop = |kind: &str, from: Option<&String>, to: &String| {
        (kind.to_string(), from.cloned(), Some(to.clone()))
    };
    assert_eq!(
        timeline(&pool).await,
        vec![
            hop("mint", None, &seller),
            hop("transfer", Some(&seller), &escrow),
            hop("transfer", Some(&escrow), &seller),
            hop("transfer", Some(&seller), &escrow),
            hop("transfer", Some(&escrow), &buyer),
        ]
    );
    assert_eq!(
        (totals.expanded, totals.mismatched),
        (0, 0),
        "contiguous from the mint to the owner DAS names: {totals:?}"
    );
}

/// Listed, and bought in the slot it was listed in. The two transactions share
/// a slot and the sale's signature sorts first, so by `(slot, seq)` the pig
/// left the escrow before it got there, and its timeline ended in it. Only the
/// escrow could sell it, so it was listed first.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_listing_bought_in_its_own_slot_ends_on_the_buyer(pool: PgPool) {
    let (mint, listed, bought) = (pk(1), pk(2), pk(3));
    let (seller, buyer, escrow, venue) = (pk(10), pk(11), pk(12), pk(92));
    seed(&pool, &mint, &buyer).await;
    let keys = vec![buyer.clone(), listed.clone(), bought.clone(), venue.clone()];
    let step = |seed: u8, slot, instructions, pre, post| {
        Tx {
            signature: sig(seed),
            slot,
            keys: keys.clone(),
            instructions,
            pre,
            post,
            lamports: vec![(0, 0); 4],
        }
        .value()
    };
    let transactions = vec![
        step(
            9,
            100,
            vec![spl("mintTo", json!({"account": listed, "mint": mint}))],
            vec![],
            vec![balance(1, &mint, Some(&seller), "1")],
        ),
        step(
            8,
            200,
            vec![hand_over(&listed, &seller, &escrow)],
            vec![balance(1, &mint, Some(&seller), "1")],
            vec![balance(1, &mint, Some(&escrow), "1")],
        ),
        step(
            7,
            200,
            vec![spl(
                "transferChecked",
                json!({"source": listed, "destination": bought, "mint": mint,
                       "authority": escrow, "tokenAmount": {"amount": "1"}}),
            )],
            vec![balance(1, &mint, Some(&escrow), "1")],
            vec![balance(2, &mint, Some(&buyer), "1")],
        ),
    ];
    assert!(sig(7) < sig(8), "the sale sorts before the listing");

    let mut fake = FakeHelius::bind().await;
    fake.serve(BTreeMap::from([(mint.clone(), transactions)]));
    let das = DasClient::with_endpoint(&fake.base, "").unwrap();
    let totals = run(&pool, &das, &Venues::default()).await.totals();
    assert_eq!((totals.events, totals.expanded), (3, 0), "{totals:?}");
    assert_eq!((totals.mismatched, totals.rebuilt), (0, 0), "{totals:?}");
    let covered = &coverage::by_collection(&pool).await.unwrap()[0];
    assert_eq!((covered.gaps, covered.complete), (0, 1), "{covered:?}");
}

/// A gap is counted twice in this repository: by `chain::derive` over a crawl's
/// events, which decides whether the crawl goes on, and by `coverage` over the
/// stored intervals, which decides what gets reported. Every shape the two
/// could read differently is written here and counted both ways, starting from
/// events in no useful order.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn coverage_counts_the_gaps_the_crawl_counts(pool: PgPool) {
    use EventKind::{Burn, Mint, Transfer};
    const A: u8 = 50;
    const B: u8 = 51;
    const C: u8 = 52;
    const ESCROW: u8 = 60;
    /// `(slot, signature, kind, from, to)`
    type Step = (i64, u8, EventKind, Option<u8>, Option<u8>);
    let mint: Step = (10, 1, Mint, None, Some(A));
    let cases: [(&str, usize, Vec<Step>); 10] = [
        ("only minted", 0, vec![mint]),
        (
            "no mint, and whoever sent it first may have had it",
            0,
            vec![
                (30, 2, Transfer, None, Some(ESCROW)),
                (30, 3, Transfer, Some(A), Some(B)),
                (30, 4, Transfer, Some(B), Some(C)),
            ],
        ),
        (
            "sent by somebody it was not minted for, in the slot of the mint",
            1,
            vec![(10, 2, Transfer, Some(B), Some(C)), mint],
        ),
        (
            "contiguous",
            0,
            vec![(20, 2, Transfer, Some(A), Some(B)), mint],
        ),
        (
            "a listing is missing",
            1,
            vec![mint, (30, 3, Transfer, Some(ESCROW), Some(B))],
        ),
        (
            "two are missing",
            2,
            vec![
                (50, 5, Transfer, Some(ESCROW), Some(C)),
                (30, 3, Transfer, Some(ESCROW), Some(B)),
                mint,
            ],
        ),
        (
            "an unknown sender contradicts nobody",
            0,
            vec![mint, (30, 3, Transfer, None, Some(B))],
        ),
        (
            "burned by the holder",
            0,
            vec![(40, 4, Burn, Some(A), None), mint],
        ),
        (
            "burned out of an escrow it was never seen to enter",
            1,
            vec![mint, (40, 4, Burn, Some(ESCROW), None)],
        ),
        (
            "bought and sold on in one slot, the listing before it missing",
            1,
            vec![
                (30, 2, Transfer, Some(B), Some(C)),
                (30, 3, Transfer, Some(ESCROW), Some(B)),
                mint,
            ],
        ),
    ];
    seed(&pool, &pk(100), &pk(A)).await;
    let collection_id: i32 = sqlx::query_scalar("SELECT id FROM collections")
        .fetch_one(&pool)
        .await
        .unwrap();

    for (n, (name, expected, steps)) in cases.into_iter().enumerate() {
        let address = pk(101 + n as u8);
        let asset_id: i64 = sqlx::query_scalar(
            "INSERT INTO assets (address, collection_id) VALUES ($1, $2) RETURNING id",
        )
        .bind(&address)
        .bind(collection_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        let events: Vec<TimelineEvent> = steps
            .into_iter()
            .map(|(slot, signature, kind, from, to)| TimelineEvent {
                signature: sig(signature),
                slot,
                block_time: chrono::DateTime::from_timestamp(1_700_000_000 + slot, 0).unwrap(),
                seq: 0,
                kind,
                from_owner: from.map(pk),
                to_owner: to.map(pk),
                price_lamports: None,
                marketplace: None,
                details: json!({}),
            })
            .collect();

        for event in &events {
            let mut tx = pool.begin().await.unwrap();
            activity::record(
                &mut tx,
                &LiveEvent {
                    asset_id,
                    collection_id,
                    signature: &event.signature,
                    seq: event.seq,
                    slot: event.slot,
                    block_time: event.block_time,
                    kind: event.kind,
                    from_owner: event.from_owner.as_deref(),
                    to_owner: event.to_owner.as_deref(),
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
        let mut tx = pool.begin().await.unwrap();
        activity::rebuild_ownership(&mut tx, asset_id)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let derived = chain::derive(&in_timeline_order(events, TimelineEvent::hop));
        let stored = coverage::incomplete(&pool, None)
            .await
            .unwrap()
            .into_iter()
            .find(|asset| asset.address == address)
            .map_or(0, |asset| asset.gaps);
        assert_eq!(
            (derived.gaps, stored),
            (expected, expected as i64),
            "{name}"
        );
    }
}
