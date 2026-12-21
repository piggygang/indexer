//! The webhook inbox's queue semantics, proven against Postgres with no
//! network. Every address is a synthetic base58 key (CLAUDE.md).
//! Ignored without a database: `cargo test --workspace -- --include-ignored`.

use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use indexer_data_model::webhook_inbox::{self, Delivery};
use indexer_data_model::PgPool;
use serde_json::json;

fn sig(seed: u8) -> String {
    bs58::encode([seed; 64]).into_string()
}

fn ts(secs: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_700_000_000 + secs, 0).unwrap()
}

fn delivery(seed: u8, slot: i64) -> Delivery {
    Delivery {
        signature: sig(seed),
        slot,
        block_time: Some(ts(slot)),
        failed: false,
        body: json!({ "slot": slot, "meta": { "err": null } }),
    }
}

const LEASE: Duration = Duration::from_secs(60);
const NO_GRACE: Duration = Duration::from_secs(0);
const MAX_ATTEMPTS: i16 = 5;

async fn pending(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM webhook_inbox WHERE processed_at IS NULL")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Helius warns that it redelivers, and its own FAQ says a duplicate is
/// expected rather than exceptional. One signature, one row — which is what
/// lets the receiver answer 200 to a retry without thinking about it.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_redelivered_signature_is_absorbed(pool: PgPool) {
    let first = webhook_inbox::enqueue(&pool, &[delivery(1, 100), delivery(2, 101)])
        .await
        .unwrap();
    assert_eq!(first, 2);

    // The same batch again, plus one genuinely new row.
    let second = webhook_inbox::enqueue(
        &pool,
        &[delivery(1, 100), delivery(2, 101), delivery(3, 102)],
    )
    .await
    .unwrap();
    assert_eq!(second, 1, "only the new signature counts");
    assert_eq!(pending(&pool).await, 3);
}

/// A claim is exclusive for the length of its lease, and expires so a process
/// killed mid-batch cannot strand its rows.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_claim_is_exclusive_until_its_lease_expires(pool: PgPool) {
    webhook_inbox::enqueue(&pool, &[delivery(1, 100), delivery(2, 101)])
        .await
        .unwrap();

    let claimed = webhook_inbox::claim(&pool, 10, LEASE).await.unwrap();
    assert_eq!(claimed.len(), 2);

    // A second drain (the overlapping container during a rolling deploy) sees
    // nothing while the lease holds.
    let concurrent = webhook_inbox::claim(&pool, 10, LEASE).await.unwrap();
    assert!(
        concurrent.is_empty(),
        "a live claim must not be handed out twice"
    );

    // A zero-length lease is the expired case: the rows come back.
    let after_expiry = webhook_inbox::claim(&pool, 10, Duration::from_secs(0))
        .await
        .unwrap();
    assert_eq!(after_expiry.len(), 2);
}

/// An attempt is counted for the row it was made at, not when that row is
/// claimed: a run that ends in the middle of its batch charges the rows behind
/// for nothing, however often it does. The row it ends at has the attempts of
/// the cap and one more, since nobody says how the last one went. None is
/// counted for a row that is another worker's by then, or done.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn an_attempt_counts_for_the_row_it_was_made_at(pool: PgPool) {
    webhook_inbox::enqueue(&pool, &[delivery(1, 100), delivery(2, 101)])
        .await
        .unwrap();
    let claim = || async {
        let mut claimed = webhook_inbox::claim(&pool, 10, Duration::ZERO)
            .await
            .unwrap();
        claimed.sort_by_key(|row| row.slot);
        claimed
    };
    // Every run ends at the first row, until it is no longer claimed.
    for attempt in 1..=MAX_ATTEMPTS + 1 {
        let mut claimed = claim().await;
        assert_eq!(claimed.len(), 2);
        assert!(
            webhook_inbox::count_attempt(&pool, &mut claimed[0], MAX_ATTEMPTS, LEASE)
                .await
                .unwrap()
        );
        assert_eq!((claimed[0].attempts, claimed[1].attempts), (attempt, 0));
    }
    let mut former = claim().await;
    let mut current = claim().await;
    assert_eq!((former.len(), current.len()), (1, 1), "the first is spent");
    let (former, current) = (&mut former[0], &mut current[0]);
    assert_eq!((&current.signature, current.attempts), (&sig(2), 0));

    assert!(
        !webhook_inbox::count_attempt(&pool, former, MAX_ATTEMPTS, LEASE)
            .await
            .unwrap()
    );
    assert!(
        webhook_inbox::count_attempt(&pool, current, MAX_ATTEMPTS, LEASE)
            .await
            .unwrap()
    );
    webhook_inbox::mark_processed(&pool, current.id)
        .await
        .unwrap();
    assert!(
        !webhook_inbox::count_attempt(&pool, current, MAX_ATTEMPTS, LEASE)
            .await
            .unwrap()
    );
    assert_eq!((former.attempts, current.attempts), (0, 1));
    let counted: i16 = sqlx::query_scalar("SELECT attempts FROM webhook_inbox WHERE id = $1")
        .bind(current.id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(counted, 1);
}

/// What was fetched has a whole lease to be written in, however long the rows
/// ahead of it in the batch took: counted after the claim's own ran out, the row
/// is still no other worker's to claim.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn an_attempt_renews_the_lease(pool: PgPool) {
    webhook_inbox::enqueue(&pool, &[delivery(1, 100)])
        .await
        .unwrap();
    let mut row = webhook_inbox::claim(&pool, 1, LEASE)
        .await
        .unwrap()
        .remove(0);
    let late = "UPDATE webhook_inbox SET claimed_at = claimed_at - interval '1 hour' \
                RETURNING claimed_at";
    row.claimed_at = sqlx::query_scalar(late).fetch_one(&pool).await.unwrap();

    assert!(
        webhook_inbox::count_attempt(&pool, &mut row, MAX_ATTEMPTS, LEASE)
            .await
            .unwrap()
    );
    let another = webhook_inbox::claim(&pool, 1, LEASE).await.unwrap();
    assert!(another.is_empty(), "{another:?}");
    // And it is still this claim's to settle.
    webhook_inbox::release(&pool, &row, "not fetched")
        .await
        .unwrap();
    let next = webhook_inbox::claim(&pool, 1, LEASE).await.unwrap();
    assert_eq!(next.len(), 1);
}

/// Claiming is oldest-first, so a backlog drains in arrival order rather than
/// starving its own tail.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn claiming_is_oldest_first_and_bounded(pool: PgPool) {
    let batch: Vec<Delivery> = (1..=5).map(|i| delivery(i, 100 + i as i64)).collect();
    webhook_inbox::enqueue(&pool, &batch).await.unwrap();

    let first = webhook_inbox::claim(&pool, 2, LEASE).await.unwrap();
    assert_eq!(first.len(), 2, "the limit is honoured");
    assert_eq!(first[0].signature, sig(1));
    assert_eq!(first[1].signature, sig(2));
}

/// A row that ends every run it is handed to, before anybody can settle it, must
/// not be re-claimed forever — it would also pin the watermark forever, freezing
/// the cursor behind one bad delivery.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_poison_row_stops_being_claimed_at_the_cap(pool: PgPool) {
    webhook_inbox::enqueue(&pool, &[delivery(1, 100)])
        .await
        .unwrap();

    // The attempts of the cap, and one past it, which settles the row.
    for attempt in 1..=MAX_ATTEMPTS + 1 {
        assert_eq!(pending(&pool).await, 1, "before attempt {attempt}");
        let mut claimed = webhook_inbox::claim(&pool, 10, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            claimed.len(),
            1,
            "attempt {attempt} should still be claimable"
        );
        webhook_inbox::count_attempt(&pool, &mut claimed[0], MAX_ATTEMPTS, LEASE)
            .await
            .unwrap();
    }

    assert_eq!(pending(&pool).await, 0);
    let over = webhook_inbox::claim(&pool, 10, Duration::ZERO)
        .await
        .unwrap();
    assert!(over.is_empty(), "the cap stops the retry loop");
}

/// A held row keeps its claim, so its next try waits out the lease, where a
/// released one goes to the next poll. Written at last, it carries no error.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_held_row_waits_out_its_lease(pool: PgPool) {
    webhook_inbox::enqueue(&pool, &[delivery(1, 100), delivery(2, 101)])
        .await
        .unwrap();
    let mut claimed = webhook_inbox::claim(&pool, 10, LEASE).await.unwrap();
    for row in &mut claimed {
        webhook_inbox::count_attempt(&pool, row, MAX_ATTEMPTS, LEASE)
            .await
            .unwrap();
    }
    let row = |seed: u8| claimed.iter().find(|c| c.signature == sig(seed)).unwrap();
    webhook_inbox::hold(&pool, row(1), "not written")
        .await
        .unwrap();
    webhook_inbox::release(&pool, row(2), "not fetched")
        .await
        .unwrap();
    let (held, released) = (row(1).id, row(2).id);

    let next = webhook_inbox::claim(&pool, 10, LEASE).await.unwrap();
    assert_eq!(next.iter().map(|c| c.id).collect::<Vec<_>>(), [released]);

    let error = || async {
        sqlx::query_scalar::<_, Option<String>>(
            "SELECT last_error FROM webhook_inbox WHERE id = $1",
        )
        .bind(held)
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    assert_eq!(error().await.as_deref(), Some("not written"));
    let expired = webhook_inbox::claim(&pool, 10, Duration::ZERO)
        .await
        .unwrap();
    let again = expired.iter().find(|c| c.id == held).unwrap();
    assert_eq!(again.attempts, 1, "the held attempt counts");
    webhook_inbox::mark_processed(&pool, held).await.unwrap();
    assert_eq!(error().await, None);
}

/// An attempt past the cap settles its row before it is made, as of the end of
/// its lease. Its success takes that back, and its failure puts its own reason
/// in. If nobody says how it went — the run ended at it, the process was killed
/// — the row is given up on as it stands. Until then it may be under way, in
/// this drain or another, and the watermark stays below it. An attempt up to the
/// cap settles nothing.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn an_attempt_past_the_cap_settles_its_row_in_advance(pool: PgPool) {
    // Each row's slot, the attempts made at it, and what it last said.
    for (seed, slot, attempts, error) in [
        (1, 100, MAX_ATTEMPTS, Some("not written")),
        (2, 101, MAX_ATTEMPTS, Some("not written")),
        // Under a higher cap than this one.
        (3, 102, MAX_ATTEMPTS + 4, Some("not written")),
        // As many as the column holds.
        (4, 103, i16::MAX, None),
        (5, 200, MAX_ATTEMPTS - 1, Some("not written")),
    ] {
        webhook_inbox::enqueue(&pool, &[delivery(seed, slot)])
            .await
            .unwrap();
        sqlx::query("UPDATE webhook_inbox SET attempts = $2, last_error = $3 WHERE signature = $1")
            .bind(sig(seed))
            .bind(attempts)
            .bind(error)
            .execute(&pool)
            .await
            .unwrap();
    }
    let watermark = || async { webhook_inbox::watermark(&pool, NO_GRACE).await.unwrap() };
    // Every row's attempts, whether it is settled, and what it says.
    let rows = || async {
        sqlx::query_as::<_, (i16, bool, Option<String>)>(
            "SELECT attempts, processed_at IS NOT NULL, last_error \
               FROM webhook_inbox ORDER BY slot",
        )
        .fetch_all(&pool)
        .await
        .unwrap()
    };
    let is = |attempts: i16, settled: bool, error: Option<&str>| {
        (attempts, settled, error.map(str::to_owned))
    };

    let mut claimed = webhook_inbox::claim(&pool, 10, LEASE).await.unwrap();
    claimed.sort_by_key(|row| row.slot);
    assert_eq!(watermark().await, Some(99), "a claim settles nothing");
    for row in &mut claimed {
        assert!(
            webhook_inbox::count_attempt(&pool, row, MAX_ATTEMPTS, LEASE)
                .await
                .unwrap()
        );
    }
    let nobody = "nobody settled its last attempt";
    let nobody_since = "nobody settled its last attempt; the error before it: not written";
    assert_eq!(
        rows().await,
        [
            is(MAX_ATTEMPTS + 1, true, Some(nobody_since)),
            is(MAX_ATTEMPTS + 1, true, Some(nobody_since)),
            is(MAX_ATTEMPTS + 5, true, Some(nobody_since)),
            is(i16::MAX, true, Some(nobody)),
            is(MAX_ATTEMPTS, false, Some("not written")),
        ]
    );
    assert_eq!(watermark().await, Some(99), "all four may be under way");
    let queue = || async {
        let coverage = webhook_inbox::coverage(&pool, LEASE).await.unwrap();
        (coverage.pending, coverage.gave_up)
    };
    assert_eq!(queue().await, (5, 0), "so none is given up on yet");

    // The first is written, the second is not, and of the rest nothing is heard.
    webhook_inbox::mark_processed(&pool, claimed[0].id)
        .await
        .unwrap();
    assert_eq!(watermark().await, Some(100));
    webhook_inbox::give_up(&pool, &claimed[1], "not written again")
        .await
        .unwrap();
    assert_eq!(watermark().await, Some(101));
    assert_eq!(queue().await, (3, 1));
    assert_eq!(
        rows().await,
        [
            is(MAX_ATTEMPTS + 1, true, None),
            is(MAX_ATTEMPTS + 1, true, Some("not written again")),
            is(MAX_ATTEMPTS + 5, true, Some(nobody_since)),
            is(i16::MAX, true, Some(nobody)),
            is(MAX_ATTEMPTS, false, Some("not written")),
        ]
    );

    // The lease runs out.
    sqlx::query("UPDATE webhook_inbox SET processed_at = processed_at - $1::interval")
        .bind(LEASE)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(watermark().await, Some(103), "it moves past all four");
    assert_eq!(queue().await, (1, 3));
    let next = webhook_inbox::claim(&pool, 10, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        next.iter().map(|c| &c.signature).collect::<Vec<_>>(),
        [&sig(5)]
    );
}

/// A worker that outlived its lease may still be at a row another has claimed
/// since. Its failure changes nothing of that claim, nor of what came of it.
/// Its success settles the row: the event is written, whoever wrote it.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_former_worker_settles_nothing_but_what_it_wrote(pool: PgPool) {
    async fn fail_every_way(pool: &PgPool, row: &webhook_inbox::Claimed) {
        webhook_inbox::release(pool, row, "released").await.unwrap();
        webhook_inbox::hold(pool, row, "held").await.unwrap();
        webhook_inbox::give_up(pool, row, "given up").await.unwrap();
    }
    let row = |id: i64| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, serde_json::Value>(
                "SELECT to_jsonb(w) FROM webhook_inbox w WHERE id = $1",
            )
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    for seed in [1, 2] {
        webhook_inbox::enqueue(&pool, &[delivery(seed, 100)])
            .await
            .unwrap();
        let claim = || async {
            let mut claimed = webhook_inbox::claim(&pool, 1, Duration::ZERO)
                .await
                .unwrap();
            let mut row = claimed.remove(0);
            assert!(
                webhook_inbox::count_attempt(&pool, &mut row, MAX_ATTEMPTS, LEASE)
                    .await
                    .unwrap()
            );
            row
        };
        let (former, current) = (claim().await, claim().await);
        assert_eq!((former.id, current.attempts), (current.id, 2));

        let claimed = row(current.id).await;
        fail_every_way(&pool, &former).await;
        assert_eq!(row(current.id).await, claimed, "the row is another's now");

        // Written by the one that holds it, and then by the one that did.
        let wrote = [&current, &former][usize::from(seed) - 1];
        webhook_inbox::mark_processed(&pool, wrote.id)
            .await
            .unwrap();
        let written = row(current.id).await;
        assert!(!written["processed_at"].is_null() && written["last_error"].is_null());
        fail_every_way(&pool, &former).await;
        fail_every_way(&pool, &current).await;
        assert_eq!(row(current.id).await, written, "and it stays written");
    }
}

/// A delivery reopened by hand is fetched again. Workers may still be at the
/// attempts from before, the last one's lease included. However those end, and
/// whichever count they made, they change nothing of the reopened row: not
/// before it is claimed again, nor while it is fetched, nor after.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_reopened_row_is_out_of_reach_of_the_attempts_before(pool: PgPool) {
    webhook_inbox::enqueue(&pool, &[delivery(1, 100), delivery(2, 101)])
        .await
        .unwrap();
    let claim = || async {
        let mut claimed = webhook_inbox::claim(&pool, 1, Duration::ZERO)
            .await
            .unwrap();
        claimed.remove(0)
    };
    // One attempt is the cap here, so the second is past it.
    let count = |row: webhook_inbox::Claimed| {
        let pool = pool.clone();
        async move {
            let mut row = row;
            let counted = webhook_inbox::count_attempt(&pool, &mut row, 1, LEASE)
                .await
                .unwrap();
            assert!(counted, "the claim stands");
            row
        }
    };
    let before = [count(claim().await).await, count(claim().await).await];
    assert_eq!(before.each_ref().map(|row| row.attempts), [1, 2]);

    // The README's, for whatever was retired since some time.
    let reopened = sqlx::query(
        "UPDATE webhook_inbox \
            SET id = DEFAULT, processed_at = NULL, claimed_at = NULL, attempts = 0 \
          WHERE processed_at >= now() - interval '1 hour'",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(reopened.rows_affected(), 1);

    let unchanged = || async {
        let row = || async {
            sqlx::query_scalar::<_, serde_json::Value>(
                "SELECT to_jsonb(w) FROM webhook_inbox w WHERE signature = $1",
            )
            .bind(sig(1))
            .fetch_one(&pool)
            .await
            .unwrap()
        };
        let reopened = row().await;
        for former in &before {
            webhook_inbox::release(&pool, former, "released")
                .await
                .unwrap();
            webhook_inbox::hold(&pool, former, "held").await.unwrap();
            webhook_inbox::give_up(&pool, former, "given up")
                .await
                .unwrap();
            webhook_inbox::mark_processed(&pool, former.id)
                .await
                .unwrap();
        }
        assert_eq!(row().await, reopened);
    };
    unchanged().await;
    // It waits behind what was there already.
    let waiting = claim().await;
    assert_eq!(waiting.signature, sig(2));
    webhook_inbox::mark_processed(&pool, waiting.id)
        .await
        .unwrap();
    let current = claim().await;
    unchanged().await;
    let current = count(current).await;
    assert_eq!(current.attempts, 1);
    unchanged().await;
    assert_eq!(pending(&pool).await, 1);
    webhook_inbox::mark_processed(&pool, current.id)
        .await
        .unwrap();
    assert_eq!(pending(&pool).await, 0);
}

/// The checkpoint invariant: "no events with a lower slot will follow".
///
/// The watermark must never pass a row we still owe, and must say nothing at
/// all rather than say `0` — a persisted `0` would make `seed_cursor` return
/// `Some(0)` and turn every candidate recovery into a full archival crawl.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_watermark_never_passes_a_pending_row(pool: PgPool) {
    // Nothing at all: no claim to make.
    assert_eq!(
        webhook_inbox::watermark(&pool, NO_GRACE).await.unwrap(),
        None,
        "an empty inbox says nothing rather than 0"
    );

    webhook_inbox::enqueue(
        &pool,
        &[delivery(1, 100), delivery(2, 200), delivery(3, 300)],
    )
    .await
    .unwrap();

    // All pending: the highest safe claim is below the oldest one we owe.
    assert_eq!(
        webhook_inbox::watermark(&pool, NO_GRACE).await.unwrap(),
        Some(99)
    );

    // Retire the middle one only. The oldest is still pending, so the
    // watermark must not move past it even though a *higher* slot is done.
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM webhook_inbox ORDER BY slot")
        .fetch_all(&pool)
        .await
        .unwrap();
    webhook_inbox::mark_processed(&pool, ids[1]).await.unwrap();
    assert_eq!(
        webhook_inbox::watermark(&pool, NO_GRACE).await.unwrap(),
        Some(99),
        "a processed higher slot cannot pull the cursor past a pending lower one"
    );

    // Once everything is retired, the watermark is the highest settled slot.
    for id in &ids {
        webhook_inbox::mark_processed(&pool, *id).await.unwrap();
    }
    assert_eq!(
        webhook_inbox::watermark(&pool, NO_GRACE).await.unwrap(),
        Some(300)
    );
}

/// The grace window is the margin against a delivery that has not arrived at
/// all yet — the case `min(pending)` cannot see. Under a grace longer than the
/// rows' age, nothing counts as settled.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_grace_window_holds_the_watermark_back(pool: PgPool) {
    webhook_inbox::enqueue(&pool, &[delivery(1, 100)])
        .await
        .unwrap();
    let id: i64 = sqlx::query_scalar("SELECT id FROM webhook_inbox")
        .fetch_one(&pool)
        .await
        .unwrap();
    webhook_inbox::mark_processed(&pool, id).await.unwrap();

    assert_eq!(
        webhook_inbox::watermark(&pool, Duration::from_secs(3600))
            .await
            .unwrap(),
        None,
        "a just-processed row is not settled yet, so there is nothing to claim"
    );
    assert_eq!(
        webhook_inbox::watermark(&pool, NO_GRACE).await.unwrap(),
        Some(100),
        "and with no grace it is"
    );
}

/// Pruning drops retired rows and leaves the queue alone.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn pruning_only_touches_retired_rows(pool: PgPool) {
    webhook_inbox::enqueue(&pool, &[delivery(1, 100), delivery(2, 101)])
        .await
        .unwrap();
    let id: i64 = sqlx::query_scalar("SELECT min(id) FROM webhook_inbox")
        .fetch_one(&pool)
        .await
        .unwrap();
    webhook_inbox::mark_processed(&pool, id).await.unwrap();

    // Retention outlasting the row's age is the dual-run setting: the evidence
    // stays.
    assert_eq!(
        webhook_inbox::prune(&pool, Duration::from_secs(3600))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        webhook_inbox::prune(&pool, Duration::from_secs(0))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        pending(&pool).await,
        1,
        "the unprocessed row survives any retention"
    );
}

/// `activity.source` had to admit the new lane before it could write, and the
/// old members must still be accepted — the constraint is widened, not replaced.
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_activity_source_check_admits_webhook_and_keeps_the_rest(pool: PgPool) {
    let collection_id: i32 = sqlx::query_scalar(
        "INSERT INTO collections (slug, name, standard, verified_creator, symbol, enabled) \
         VALUES ('c', 'C', 'token_metadata', $1, 'SYN', true) RETURNING id",
    )
    .bind(bs58::encode([200u8; 32]).into_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    let asset_id: i64 = sqlx::query_scalar(
        "INSERT INTO assets (address, collection_id, name) VALUES ($1, $2, '#1') RETURNING id",
    )
    .bind(bs58::encode([1u8; 32]).into_string())
    .bind(collection_id)
    .fetch_one(&pool)
    .await
    .unwrap();

    for (seed, source) in [
        (10u8, "backfill"),
        (11, "live"),
        (12, "reconcile"),
        (13, "manual"),
        (14, "webhook"),
    ] {
        sqlx::query(
            "INSERT INTO activity \
               (asset_id, collection_id, signature, slot, block_time, kind, to_owner, source) \
             VALUES ($1, $2, $3, $4, now(), 'mint', $5, $6)",
        )
        .bind(asset_id)
        .bind(collection_id)
        .bind(sig(seed))
        .bind(i64::from(seed))
        .bind(bs58::encode([99u8; 32]).into_string())
        .bind(source)
        .execute(&pool)
        .await
        .unwrap_or_else(|e| panic!("source '{source}' must be accepted: {e}"));
    }

    let rejected = sqlx::query(
        "INSERT INTO activity \
           (asset_id, collection_id, signature, slot, block_time, kind, to_owner, source) \
         VALUES ($1, $2, $3, 99, now(), 'mint', $4, 'nonsense')",
    )
    .bind(asset_id)
    .bind(collection_id)
    .bind(sig(20))
    .bind(bs58::encode([99u8; 32]).into_string())
    .execute(&pool)
    .await;
    assert!(rejected.is_err(), "the set is still closed");
}

/// The retirement criterion.
///
/// The asymmetry is the point and it is easy to measure the wrong way round:
/// the WebSocket wins nearly every *race* (sub-second, against a poll plus a
/// re-fetch), so `written_by_webhook` stays small even when webhooks are
/// perfect. What decides the cutover is `missed_by_webhook` — events the
/// WebSocket recorded that the webhook never even delivered — and its raffles
/// twin, since a raffle's events are in a log of their own (PIG-149).
#[sqlx::test(migrations = "../../crates/data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn coverage_counts_what_the_webhook_never_delivered(pool: PgPool) {
    let collection_id: i32 = sqlx::query_scalar(
        "INSERT INTO collections (slug, name, standard, verified_creator, symbol, enabled) \
         VALUES ('c', 'C', 'token_metadata', $1, 'SYN', true) RETURNING id",
    )
    .bind(bs58::encode([200u8; 32]).into_string())
    .fetch_one(&pool)
    .await
    .unwrap();
    let asset_id: i64 = sqlx::query_scalar(
        "INSERT INTO assets (address, collection_id, name) VALUES ($1, $2, '#1') RETURNING id",
    )
    .bind(bs58::encode([1u8; 32]).into_string())
    .bind(collection_id)
    .fetch_one(&pool)
    .await
    .unwrap();

    let write = |seed: u8, source: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query(
                "INSERT INTO activity \
                   (asset_id, collection_id, signature, slot, block_time, kind, to_owner, source) \
                 VALUES ($1, $2, $3, $4, now(), 'mint', $5, $6)",
            )
            .bind(asset_id)
            .bind(collection_id)
            .bind(sig(seed))
            .bind(i64::from(seed))
            .bind(bs58::encode([99u8; 32]).into_string())
            .bind(source)
            .execute(&pool)
            .await
            .unwrap();
        }
    };

    // Two the WebSocket recorded; the webhook only ever delivered one of them.
    write(1, "live").await;
    write(2, "live").await;
    webhook_inbox::enqueue(&pool, &[delivery(1, 1)])
        .await
        .unwrap();
    // One the webhook lane wrote itself, and one delivery still queued.
    write(3, "webhook").await;
    webhook_inbox::enqueue(&pool, &[delivery(4, 4)])
        .await
        .unwrap();
    // The same of the raffles program's: of the WebSocket's three, one was
    // delivered — and given up on, so it was never processed.
    for (seed, source) in [(5_u8, "live"), (6, "live"), (7, "live"), (8, "webhook")] {
        sqlx::query(
            "INSERT INTO raffle_events \
               (signature, event_index, slot, block_time, name, data, source) \
             VALUES ($1, 0, $2, now(), 'ConfigUpdated', '{}', $3)",
        )
        .bind(sig(seed))
        .bind(i64::from(seed))
        .bind(source)
        .execute(&pool)
        .await
        .unwrap();
    }
    webhook_inbox::enqueue(&pool, &[delivery(5, 5)])
        .await
        .unwrap();
    let claimed = webhook_inbox::claim(&pool, 10, LEASE).await.unwrap();
    let given_up = claimed.iter().find(|c| c.signature == sig(5)).unwrap();
    webhook_inbox::give_up(&pool, given_up, "not written")
        .await
        .unwrap();

    let window = Duration::from_secs(3600);
    let coverage = webhook_inbox::coverage(&pool, window).await.unwrap();
    assert_eq!(
        coverage.missed_by_webhook, 1,
        "signature 2 reached the WebSocket and never reached the inbox"
    );
    assert_eq!(
        coverage.raffles_missed_by_webhook, 2,
        "and so did the raffles program's signatures 6 and 7"
    );
    assert_eq!(coverage.written_by_webhook, 1);
    assert_eq!(coverage.pending, 2);
    assert_eq!(coverage.gave_up, 1);

    // A window that predates everything must not accuse the webhook of misses
    // it was never given a chance at.
    let narrow = webhook_inbox::coverage(&pool, Duration::from_secs(0))
        .await
        .unwrap();
    assert_eq!(narrow.missed_by_webhook, 0);
    assert_eq!(narrow.raffles_missed_by_webhook, 0);
    assert_eq!(narrow.written_by_webhook, 0);
}
