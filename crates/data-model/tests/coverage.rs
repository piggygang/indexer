//! The coverage counts (PIG-187), proven against Postgres with no network.
//! Every address is a synthetic base58 key (CLAUDE.md).
//! Ignored without a database: `cargo test --workspace -- --include-ignored`.

use chrono::{DateTime, TimeZone, Utc};
use indexer_data_model::activity::{self, CrawledSignature, LiveEvent};
use indexer_data_model::coverage::{self, Coverage, Incomplete};
use indexer_data_model::types::EventKind;
use indexer_data_model::PgPool;

fn pk(seed: u8) -> String {
    bs58::encode([seed; 32]).into_string()
}

/// A signature nobody else in the test uses, for this asset at this slot.
fn sig(asset: u8, slot: i64) -> String {
    let mut bytes = [asset; 64];
    bytes[56..].copy_from_slice(&slot.to_be_bytes());
    bs58::encode(bytes).into_string()
}

fn ts(secs: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_700_000_000 + secs, 0).unwrap()
}

async fn collection(pool: &PgPool, slug: &str, enabled: bool) -> i32 {
    sqlx::query_scalar(
        "INSERT INTO collections (slug, name, standard, verified_creator, symbol, enabled) \
         VALUES ($1, $1, 'token_metadata', $2, 'SYN', $3) RETURNING id",
    )
    .bind(slug)
    .bind(pk(200))
    .bind(enabled)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// What a test writes of one asset: `(slot, kind, from, to)`.
type Hop = (i64, EventKind, Option<u8>, Option<u8>);

/// An asset and its timeline, through the writer the pipeline and the crawl
/// use, so the intervals and the owner come about as they do in production.
/// Returns the asset and whether the writer flagged it for the rebuild.
async fn unsettled(pool: &PgPool, collection_id: i32, seed: u8, hops: &[Hop]) -> (i64, bool) {
    let id = sqlx::query_scalar(
        "INSERT INTO assets (address, collection_id, name) VALUES ($1, $2, $3) RETURNING id",
    )
    .bind(pk(seed))
    .bind(collection_id)
    .bind(format!("Synthetic #{seed}"))
    .fetch_one(pool)
    .await
    .unwrap();
    let mut dirty = false;
    for (slot, kind, from, to) in hops {
        let mut tx = pool.begin().await.unwrap();
        let applied = activity::record(
            &mut tx,
            &LiveEvent {
                asset_id: id,
                collection_id,
                signature: &sig(seed, *slot),
                seq: 0,
                slot: *slot,
                block_time: ts(*slot),
                kind: *kind,
                from_owner: from.map(pk).as_deref(),
                to_owner: to.map(pk).as_deref(),
                price_lamports: None,
                marketplace: None,
                details: None,
                source: "backfill",
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        assert!(applied.activity_id.is_some(), "every hop is a new row");
        dirty |= applied.dirty;
    }
    (id, dirty)
}

/// [`unsettled`], and then the rebuild a crawl or a sweep runs on what it left
/// flagged.
async fn asset(pool: &PgPool, collection_id: i32, seed: u8, hops: &[Hop]) -> i64 {
    let (id, dirty) = unsettled(pool, collection_id, seed, hops).await;
    if dirty {
        let mut tx = pool.begin().await.unwrap();
        activity::rebuild_ownership(&mut tx, id).await.unwrap();
        tx.commit().await.unwrap();
    }
    id
}

/// The observed owner moves with nothing recorded about how — what a DAS state
/// pass does to an asset whose event was never read.
async fn moved_unseen(pool: &PgPool, asset_id: i64, owner: u8) {
    sqlx::query("UPDATE assets SET owner = $2, owner_slot = 999 WHERE id = $1")
        .bind(asset_id)
        .bind(pk(owner))
        .execute(pool)
        .await
        .unwrap();
}

const A: u8 = 50;
const B: u8 = 51;
const ESCROW: u8 = 60;

#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn every_way_a_timeline_falls_short_is_counted_once_where_it_belongs(pool: PgPool) {
    use EventKind::{Burn, Mint, Transfer};
    let c = collection(&pool, "c", true).await;

    // Complete: held, moved, or burned, and the timeline says so.
    asset(&pool, c, 1, &[(10, Mint, None, Some(A))]).await;
    asset(
        &pool,
        c,
        2,
        &[(10, Mint, None, Some(A)), (20, Transfer, Some(A), Some(B))],
    )
    .await;
    asset(
        &pool,
        c,
        3,
        &[(10, Mint, None, Some(A)), (20, Burn, Some(A), None)],
    )
    .await;
    // A sender nobody could name is unknown, not a contradiction.
    asset(
        &pool,
        c,
        4,
        &[(10, Mint, None, Some(A)), (20, Transfer, None, Some(B))],
    )
    .await;

    // Nothing has looked at it yet.
    asset(&pool, c, 5, &[]).await;
    // Something has, and read no event out of it.
    let unread = asset(&pool, c, 6, &[]).await;
    activity::record_signatures(
        &pool,
        unread,
        &[CrawledSignature {
            signature: sig(6, 10),
            slot: 10,
            block_time: Some(ts(10)),
            failed: false,
        }],
    )
    .await
    .unwrap();
    // The live lane saw it move once; nobody has fetched what came before.
    asset(&pool, c, 7, &[(20, Transfer, Some(A), Some(B))]).await;
    // The timeline ends on A and the asset is B's.
    let drifted = asset(&pool, c, 8, &[(10, Mint, None, Some(A))]).await;
    moved_unseen(&pool, drifted, B).await;
    // Ends on the right owner, and the listing before the sale is missing.
    asset(
        &pool,
        c,
        9,
        &[
            (10, Mint, None, Some(A)),
            (30, Transfer, Some(ESCROW), Some(B)),
        ],
    )
    .await;
    // Two holes in one asset, and it ends on the wrong owner as well.
    let worst = asset(
        &pool,
        c,
        10,
        &[
            (10, Mint, None, Some(A)),
            (30, Transfer, Some(ESCROW), Some(B)),
            (50, Transfer, Some(ESCROW), Some(A)),
        ],
    )
    .await;
    moved_unseen(&pool, worst, B).await;
    // An event is stored and the intervals do not know it yet: nothing they
    // say about this asset can be called complete, whatever it is.
    let (_, dirty) = unsettled(
        &pool,
        c,
        11,
        &[
            (10, Mint, None, Some(A)),
            (30, Transfer, Some(ESCROW), Some(B)),
        ],
    )
    .await;
    assert!(dirty);

    assert_eq!(
        coverage::by_collection(&pool).await.unwrap(),
        vec![Coverage {
            slug: "c".into(),
            assets: 11,
            burned: 1,
            no_mint: 3,
            never_crawled: 1,
            unverifiable: 1,
            owner_mismatch: 2,
            gapped: 2,
            gaps: 3,
            dirty: 1,
            complete: 4,
        }]
    );

    // And the list names exactly the seven the table does not call complete,
    // each with its reason.
    let listed = coverage::incomplete(&pool, Some("c")).await.unwrap();
    let row = |seed: u8| Incomplete {
        slug: "c".into(),
        address: pk(seed),
        name: Some(format!("Synthetic #{seed}")),
        recorded: true,
        crawled: false,
        minted: true,
        gaps: 0,
        dirty: false,
        mismatched: false,
        observed_owner: None,
        derived_owner: None,
    };
    assert_eq!(
        listed,
        vec![
            Incomplete {
                recorded: false,
                minted: false,
                ..row(5)
            },
            Incomplete {
                recorded: false,
                crawled: true,
                minted: false,
                ..row(6)
            },
            Incomplete {
                minted: false,
                ..row(7)
            },
            Incomplete {
                mismatched: true,
                observed_owner: Some(pk(B)),
                derived_owner: Some(pk(A)),
                ..row(8)
            },
            Incomplete { gaps: 1, ..row(9) },
            Incomplete {
                gaps: 2,
                mismatched: true,
                observed_owner: Some(pk(B)),
                derived_owner: Some(pk(A)),
                ..row(10)
            },
            Incomplete {
                dirty: true,
                ..row(11)
            },
        ]
    );
}

/// The population is the one everything else is served from: members of the
/// enabled collections. An empty collection is a row of zeroes, because one
/// that was left out would look like one that was fine.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn only_members_of_enabled_collections_are_counted(pool: PgPool) {
    let first = collection(&pool, "first", true).await;
    let hidden = collection(&pool, "hidden", false).await;
    collection(&pool, "empty", true).await;
    asset(&pool, first, 1, &[]).await;
    asset(&pool, hidden, 2, &[]).await;
    let removed = asset(&pool, first, 3, &[]).await;
    sqlx::query(
        "UPDATE assets SET membership_status = 'removed', removed_at = now() WHERE id = $1",
    )
    .bind(removed)
    .execute(&pool)
    .await
    .unwrap();

    let rows = coverage::by_collection(&pool).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| (r.slug.as_str(), r.assets, r.never_crawled, r.complete))
            .collect::<Vec<_>>(),
        vec![("first", 1, 1, 0), ("empty", 0, 0, 0)]
    );

    let addresses = |rows: Vec<Incomplete>| rows.into_iter().map(|r| r.address).collect::<Vec<_>>();
    assert_eq!(
        addresses(coverage::incomplete(&pool, None).await.unwrap()),
        vec![pk(1)],
        "every enabled collection, without the removed asset"
    );
    assert!(coverage::incomplete(&pool, Some("hidden"))
        .await
        .unwrap()
        .is_empty());
}
