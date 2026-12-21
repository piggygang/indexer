//! The projection against transactions the program ran (PIG-78).
//!
//! The recordings in `tests/fixtures` (PIG-119) are written to a Postgres of
//! their own, in the order they ran, twice, in both encodings, and in other
//! orders. They are a scenario rather than a complete history, which makes
//! them a test of the out-of-order path as well: the recorder sent a create,
//! a claim, a draw and a close it did not record, so some events arrive with
//! no raffle to belong to, and one raffle is missing its draw.
//!
//! The program's address and every other one come from the recordings:
//! nothing here names one. Ignored without a database:
//! `cargo test --workspace -- --include-ignored`.

use std::fs;
use std::path::PathBuf;

use chrono::DateTime;
use indexer_data_model::raffles::{self as store, Rebuilt};
use indexer_data_model::PgPool;
use indexer_ingest::decode;
use indexer_ingest::{RawPayload, TransactionUpdate};
use indexer_raffles::projection::{self, ProjectError, Projected, Settlement};
use indexer_raffles::{Decoder, Event, Pubkey, SkipReason};
use serde_json::Value;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

fn read_json(name: &str) -> Value {
    let path = dir().join(name);
    let text = fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

struct Recording {
    name: String,
    encoding: String,
    update: TransactionUpdate,
}

struct Fixtures {
    program_id: Pubkey,
    decoder: Decoder,
    /// In the order they ran: the manifest's.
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
                Recording {
                    name: text("name"),
                    encoding: text("encoding"),
                    update: TransactionUpdate {
                        filters: Vec::new(),
                        slot: payload["slot"].as_u64().expect("a slot"),
                        signature: text("signature"),
                        failed: !payload["meta"]["err"].is_null(),
                        account_keys: Vec::new(),
                        raw: RawPayload::Json(payload),
                    },
                }
            })
            .collect();
        Fixtures {
            program_id,
            decoder: Decoder::new(program_id).expect("the pinned IDL"),
            recordings,
        }
    }

    /// The recordings in the form the indexer asks for, `jsonParsed`.
    fn parsed(&self) -> Vec<&Recording> {
        self.recordings
            .iter()
            .filter(|r| r.encoding == "jsonParsed")
            .collect()
    }

    fn get(&self, name: &str) -> &Recording {
        self.recordings
            .iter()
            .find(|r| r.name == name && r.encoding == "jsonParsed")
            .unwrap_or_else(|| panic!("no recording {name}"))
    }

    /// The one event `name` emitted.
    fn event(&self, name: &str) -> Event {
        let decoded = self.decoder.decode(&self.get(name).update);
        let [event] = <[_; 1]>::try_from(decoded.events)
            .unwrap_or_else(|all| panic!("{name}: {} events", all.len()));
        event.event
    }

    /// The raffle address `name`'s event is about.
    fn raffle(&self, name: &str) -> String {
        self.event(name)
            .raffle()
            .unwrap_or_else(|| panic!("{name} names no raffle"))
            .to_string()
    }

    async fn record(&self, pool: &PgPool, recording: &Recording) -> Projected {
        let update = &recording.update;
        let secs = decode::block_time(update).expect("a recording has its block time");
        let block_time = DateTime::from_timestamp(secs, 0).expect("a time");
        projection::record(pool, &self.decoder, update, block_time, "live")
            .await
            .unwrap_or_else(|e| panic!("{}: {e}", recording.name))
    }

    async fn record_all<'a>(
        &self,
        pool: &PgPool,
        recordings: impl IntoIterator<Item = &'a Recording>,
    ) -> Vec<Projected> {
        let mut projected = Vec::new();
        for recording in recordings {
            projected.push(self.record(pool, recording).await);
        }
        projected
    }

    /// The recording as the signature sweep writes it: the node's finalized
    /// answer, which every recording is.
    async fn finalize(&self, pool: &PgPool, recording: &Recording) -> Settlement {
        let update = &recording.update;
        let secs = decode::block_time(update).expect("a recording has its block time");
        let decoded = self.decoder.decode(update);
        projection::settle(
            pool,
            &decoded,
            &update.signature,
            update.slot,
            DateTime::from_timestamp(secs, 0),
            "reconcile",
        )
        .await
        .unwrap_or_else(|e| panic!("{}: {e}", recording.name))
    }
}

/// Rebuilds until no address waits for one.
async fn settle(pool: &PgPool) -> Vec<Rebuilt> {
    let mut all = Vec::new();
    loop {
        let rebuilt = store::rebuild_dirty(pool, 100).await.unwrap();
        if rebuilt.is_empty() {
            return all;
        }
        all.extend(rebuilt);
    }
}

async fn clear(pool: &PgPool) {
    sqlx::query(
        "TRUNCATE raffle_events, raffle_addresses, raffles, entry_positions, entry_ranges, \
                  entry_receipts, winners RESTART IDENTITY CASCADE",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE raffle_mirror SET dirty = false, flagged_slot = NULL, flagged_at = NULL, \
                read_slot = NULL, read_at = NULL",
    )
    .execute(pool)
    .await
    .unwrap();
}

/// Every projection row, keyed by what identifies it on the chain rather than
/// by the ids one run happened to assign: what two runs must agree on.
/// `with_times` keeps `updated_at`, which only a no-op can leave alone.
async fn snapshot(pool: &PgPool, with_times: bool) -> Vec<String> {
    let raffle_drop = if with_times {
        "'id'"
    } else {
        "'id', 'updated_at'"
    };
    let queries = [
        format!(
            "SELECT 'raffle ' || created_signature || ' ' || \
                    (to_jsonb(r) - ARRAY[{raffle_drop}])::text \
               FROM raffles r ORDER BY created_signature"
        ),
        "SELECT 'position ' || r.created_signature || ' ' || (to_jsonb(p) - 'raffle_id')::text \
           FROM entry_positions p JOIN raffles r ON r.id = p.raffle_id \
          ORDER BY r.created_signature, p.wallet"
            .into(),
        "SELECT 'range ' || r.created_signature || ' ' || (to_jsonb(g) - 'raffle_id')::text \
           FROM entry_ranges g JOIN raffles r ON r.id = g.raffle_id \
          ORDER BY r.created_signature, g.range_start"
            .into(),
        "SELECT 'receipt ' || r.created_signature || ' ' || (to_jsonb(t) - 'raffle_id')::text \
           FROM entry_receipts t JOIN raffles r ON r.id = t.raffle_id \
          ORDER BY r.created_signature, t.nft"
            .into(),
        "SELECT 'winner ' || r.created_signature || ' ' || (to_jsonb(w) - 'raffle_id')::text \
           FROM winners w JOIN raffles r ON r.id = w.raffle_id ORDER BY r.created_signature"
            .into(),
        "SELECT 'address ' || address || ' ' || \
                jsonb_build_object('applied_slot', applied_slot, 'dirty', dirty, \
                                   'orphans', orphan_events)::text \
           FROM raffle_addresses ORDER BY address"
            .into(),
        "SELECT 'event ' || signature || ' ' || event_index || ' ' || name \
           FROM raffle_events ORDER BY signature, event_index"
            .into(),
        "SELECT 'mirror ' || jsonb_build_object('dirty', dirty, 'flagged_slot', flagged_slot)::text \
           FROM raffle_mirror"
            .into(),
    ];
    let mut rows = Vec::new();
    for query in queries {
        let lines: Vec<String> = sqlx::query_scalar(&query).fetch_all(pool).await.unwrap();
        rows.extend(lines);
    }
    rows
}

async fn scalar_i64(pool: &PgPool, query: &str, address: &str) -> i64 {
    sqlx::query_scalar(query)
        .bind(address)
        .fetch_one(pool)
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

/// The program reads no text, so a title can hold what Postgres can't store:
/// the raffle is kept, with the character replaced, rather than refused.
#[test]
fn a_create_with_a_nul_in_its_text_is_kept() {
    let fixtures = Fixtures::load();
    let Event::RaffleCreated(mut created) = fixtures.event("create_raffle") else {
        panic!("create_raffle emits RaffleCreated");
    };
    created.title.push('\0');
    created.description = "\0".into();
    let stored = projection::event(&Event::RaffleCreated(created)).unwrap();
    assert_eq!(stored.validate(), Ok(()));
    let indexer_data_model::raffles::Event::RaffleCreated(stored) = stored else {
        panic!("a create");
    };
    assert_eq!(stored.title.chars().last(), Some('\u{FFFD}'));
    assert_eq!(stored.description, "\u{FFFD}");
}

/// A prize event names the prize mint its raffle was created with, and pays
/// out all its escrow, so never less than the raffle put in: the writer tells
/// the two raffles of the slot that reuses an address apart by both.
#[test]
fn a_prize_event_is_its_raffles_prize_and_all_its_escrow() {
    let fixtures = Fixtures::load();
    let unentered = fixtures.raffle("close_raffle-unentered");
    let mut prizes = std::collections::HashMap::new();
    let mut checked = Vec::new();
    for recording in fixtures.parsed() {
        for logged in fixtures.decoder.decode(&recording.update).events {
            let (raffle, paid) = match logged.event {
                Event::RaffleCreated(e) => {
                    prizes.insert(e.raffle, (e.prize_mint, e.prize_amount));
                    continue;
                }
                Event::PrizeClaimed(e) => (e.raffle, (e.prize_mint, e.amount)),
                Event::PrizeReclaimed(e) => (e.raffle, (e.prize_mint, e.amount)),
                _ => continue,
            };
            // The raffle nobody entered: its create was not recorded.
            if raffle.to_string() == unentered {
                continue;
            }
            let (paid_mint, paid) = paid;
            let (escrowed_mint, escrowed) = prizes[&raffle];
            assert_eq!(paid_mint, escrowed_mint, "{}", recording.name);
            assert!(paid >= escrowed, "{}: {paid} < {escrowed}", recording.name);
            checked.push(recording.name.as_str());
        }
    }
    // A token prize and a Core asset claimed, and a Core asset reclaimed.
    assert_eq!(
        checked,
        ["reclaim_core_prize", "claim_prize", "claim_core_prize"]
    );
}

/// The scenario, in the order it ran: every raffle where it should be, and
/// the draw verifiable from the rows alone.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_recordings_in_order_project_the_scenario(pool: PgPool) {
    let fixtures = Fixtures::load();
    let projected = fixtures.record_all(&pool, fixtures.parsed()).await;
    for (recording, projected) in fixtures.parsed().iter().zip(&projected) {
        assert_eq!(projected.skipped, 0, "{}", recording.name);
        assert!(projected.unprojectable.is_empty(), "{}", recording.name);
        assert_eq!(projected.recorded.contradicted, None, "{}", recording.name);
        assert_eq!(projected.recorded.redelivered, 0, "{}", recording.name);
    }
    let failed = fixtures
        .parsed()
        .iter()
        .position(|r| r.name == "claim_entries-failed")
        .unwrap();
    assert_eq!(projected[failed].recorded, store::Recorded::default());

    // The raffle nobody entered: its create was sent but not recorded, so
    // its reclaim and its close are stored with no raffle to belong to.
    let unentered = fixtures.raffle("close_raffle-unentered");
    let reclaim = fixtures
        .parsed()
        .iter()
        .position(|r| r.name == "reclaim_prize");
    let reclaim = &projected[reclaim.unwrap()].recorded;
    assert_eq!(
        (reclaim.inserted, reclaim.applied, reclaim.deferred),
        (1, 0, 1)
    );
    assert_eq!(reclaim.flagged, std::slice::from_ref(&unentered));
    let rebuilt = settle(&pool).await;
    assert_eq!(rebuilt.len(), 1, "{rebuilt:?}");
    assert_eq!(rebuilt[0].address, unentered);
    assert_eq!(
        (rebuilt[0].events, rebuilt[0].raffles, rebuilt[0].orphans),
        (2, 0, 2)
    );

    // The drawn token raffle, whole: entered, drawn, claimed, closed.
    let token = fixtures.raffle("create_raffle");
    let row: (String, Option<String>, Option<String>, bool, i64, i64) = sqlx::query_as(
        "SELECT state, prize_out, prize_out_to, closed_signature IS NOT NULL, \
                total_entries, vrf_requests \
           FROM raffles WHERE address = $1",
    )
    .bind(&token)
    .fetch_one(&pool)
    .await
    .unwrap();
    let Event::WinnerDrawn(drawn) = fixtures.event("fulfill_draw") else {
        panic!("fulfill_draw emits WinnerDrawn");
    };
    let winner = drawn.winner.to_string();
    assert_eq!(
        row,
        (
            "settled".to_owned(),
            Some("claimed".to_owned()),
            Some(winner.clone()),
            true,
            i64::from(drawn.total_entries),
            1
        )
    );
    // The ranges cover every entry once, end to end from 0, and the winning
    // entry is in one of the winner's: the draw, checked from the projection.
    let ranges: Vec<(i64, i16)> = sqlx::query_as(
        "SELECT g.range_start, g.range_count FROM entry_ranges g \
           JOIN raffles r ON r.id = g.raffle_id \
          WHERE r.address = $1 ORDER BY g.range_start",
    )
    .bind(&token)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert!(ranges.len() > 1, "{ranges:?}");
    let end = ranges.iter().fold(0, |next, &(start, count)| {
        assert_eq!(
            start, next,
            "a gap or an overlap before {start}: {ranges:?}"
        );
        start + i64::from(count)
    });
    assert_eq!(end, i64::from(drawn.total_entries));
    let holder: String = sqlx::query_scalar(
        "SELECT g.wallet FROM entry_ranges g JOIN raffles r ON r.id = g.raffle_id \
          WHERE r.address = $1 AND g.range_start <= $2 AND $2 < g.range_start + g.range_count",
    )
    .bind(&token)
    .bind(i64::from(drawn.winner_index))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(holder, winner);
    // Each position holds what its ranges count, and the close reached
    // every position and every receipt.
    let mismatched = scalar_i64(
        &pool,
        "SELECT count(*) FROM entry_positions p JOIN raffles r ON r.id = p.raffle_id \
          WHERE r.address = $1 AND p.entries <> \
                (SELECT coalesce(sum(range_count), 0) FROM entry_ranges g \
                  WHERE g.raffle_id = p.raffle_id AND g.wallet = p.wallet)",
        &token,
    )
    .await;
    assert_eq!(mismatched, 0);
    let Event::EntryAccountsClosed(closed) = fixtures.event("close_entry_accounts") else {
        panic!("close_entry_accounts emits EntryAccountsClosed");
    };
    let open = scalar_i64(
        &pool,
        "SELECT (SELECT count(*) FROM entry_positions p JOIN raffles r ON r.id = p.raffle_id \
                  WHERE r.address = $1 AND p.closed_signature IS NULL) \
              + (SELECT count(*) FROM entry_receipts t JOIN raffles r ON r.id = t.raffle_id \
                  WHERE r.address = $1 AND (t.closed_signature IS NULL OR t.wallet IS NULL))",
        &token,
    )
    .await;
    assert_eq!(open, 0);
    let receipts = scalar_i64(
        &pool,
        "SELECT count(*) FROM entry_receipts t JOIN raffles r ON r.id = t.raffle_id \
          WHERE r.address = $1",
        &token,
    )
    .await;
    assert_eq!(receipts, closed.nfts.len() as i64);
    let full_gang: (i16, bool) = sqlx::query_as(
        "SELECT p.collections_seen, p.bonus_awarded FROM entry_positions p \
           JOIN raffles r ON r.id = p.raffle_id \
          WHERE r.address = $1 AND p.wallet = $2",
    )
    .bind(&token)
    .bind(match fixtures.event("claim_entries-full_gang") {
        Event::EntriesClaimed(claim) => claim.wallet.to_string(),
        other => panic!("{other:?}"),
    })
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(full_gang, (0b111, true));
    let winners: (String, i64) = sqlx::query_as(
        "SELECT w.winner, w.winner_index FROM winners w JOIN raffles r ON r.id = w.raffle_id \
          WHERE r.address = $1",
    )
    .bind(&token)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(winners, (winner, i64::from(drawn.winner_index)));

    // The cancelled Core raffle: its reason, its prize back, its close.
    let cancelled = fixtures.raffle("cancel_raffle");
    let row: (String, Option<String>, Option<String>, bool) = sqlx::query_as(
        "SELECT state, cancel_reason, prize_out, closed_signature IS NOT NULL \
           FROM raffles WHERE address = $1",
    )
    .bind(&cancelled)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        row,
        (
            "cancelled".to_owned(),
            Some("prize_defect".to_owned()),
            Some("reclaimed".to_owned()),
            true
        )
    );

    // The authority's Core raffle: its draw was not recorded, so it has no
    // winner row, and still reads Settled from the claim of its prize.
    let core = fixtures.raffle("create_core_raffle-by_authority");
    let row: (String, bool, String, bool) = sqlx::query_as(
        "SELECT state, created_by_authority, escrow_kind, closed_signature IS NOT NULL \
           FROM raffles WHERE address = $1",
    )
    .bind(&core)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row, ("settled".to_owned(), true, "core".to_owned(), true));
    let winners = scalar_i64(
        &pool,
        "SELECT count(*) FROM winners w JOIN raffles r ON r.id = w.raffle_id WHERE r.address = $1",
        &core,
    )
    .await;
    assert_eq!(winners, 0);

    // The config and registry events flag the mirror at the newest of them,
    // and nothing writes a lane's cursor.
    let newest_admin = fixtures.get("update_config-squads").update.slot as i64;
    let mirror = store::mirror::state(&pool).await.unwrap();
    assert!(mirror.dirty);
    assert_eq!(mirror.flagged_slot, Some(newest_admin));
    let cursors: i64 = sqlx::query_scalar("SELECT count(*) FROM ingest_state")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(cursors, 0);
}

/// At-least-once delivery from either lane: every recording again, and the
/// index-form twins of three of them, change nothing at all.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn delivering_a_transaction_again_is_a_no_op(pool: PgPool) {
    let fixtures = Fixtures::load();
    fixtures.record_all(&pool, fixtures.parsed()).await;
    settle(&pool).await;
    let before = snapshot(&pool, true).await;

    let again = fixtures.record_all(&pool, &fixtures.recordings).await;
    for (recording, projected) in fixtures.recordings.iter().zip(&again) {
        let recorded = &projected.recorded;
        assert_eq!(
            (recorded.inserted, recorded.applied, recorded.deferred),
            (0, 0, 0),
            "{} ({})",
            recording.name,
            recording.encoding
        );
        assert_eq!(recorded.contradicted, None, "{}", recording.name);
        assert!(recorded.flagged.is_empty(), "{}", recording.name);
    }
    let twins = fixtures
        .recordings
        .iter()
        .zip(&again)
        .filter(|(r, p)| r.encoding == "json" && p.recorded.redelivered > 0)
        .count();
    assert_eq!(
        twins, 3,
        "every index-form twin decodes to the events already stored"
    );
    assert_eq!(snapshot(&pool, true).await, before);
}

/// The same transactions give the same projections whatever order they
/// arrive in: reversed, interleaved, and each twice, once the flagged
/// addresses are rebuilt. And a rebuild of every address changes nothing.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn any_order_of_arrival_folds_to_the_same_projection(pool: PgPool) {
    let fixtures = Fixtures::load();
    let in_order = fixtures.parsed();
    fixtures.record_all(&pool, in_order.iter().copied()).await;
    settle(&pool).await;
    let expected = snapshot(&pool, false).await;
    assert!(expected.iter().any(|row| row.starts_with("winner ")));

    let addresses: Vec<String> = sqlx::query_scalar("SELECT address FROM raffle_addresses")
        .fetch_all(&pool)
        .await
        .unwrap();
    for address in &addresses {
        store::rebuild(&pool, address).await.unwrap();
    }
    assert_eq!(
        snapshot(&pool, false).await,
        expected,
        "a rebuild of everything"
    );

    let reversed: Vec<&Recording> = in_order.iter().rev().copied().collect();
    let interleaved: Vec<&Recording> = in_order
        .iter()
        .step_by(2)
        .chain(in_order.iter().skip(1).step_by(2).rev())
        .copied()
        .collect();
    let doubled: Vec<&Recording> = reversed
        .iter()
        .zip(&in_order)
        .flat_map(|(a, b)| [*a, *b])
        .collect();
    for (name, order) in [
        ("reversed", reversed),
        ("interleaved", interleaved),
        ("doubled", doubled),
    ] {
        clear(&pool).await;
        let projected = fixtures.record_all(&pool, order).await;
        assert!(
            projected.iter().any(|p| p.recorded.deferred > 0),
            "{name}: some event arrives out of order"
        );
        settle(&pool).await;
        assert_eq!(snapshot(&pool, false).await, expected, "{name}");
    }
}

/// The signature sweep reads what the lanes read, at finalized, and writes it
/// through `settle`: alone it builds what the deliveries built, and over a log
/// that already has every event it changes nothing, not even a timestamp.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn the_finalized_readings_project_what_the_deliveries_did(pool: PgPool) {
    let fixtures = Fixtures::load();
    fixtures.record_all(&pool, fixtures.parsed()).await;
    settle(&pool).await;
    let expected = snapshot(&pool, false).await;
    let source_of = |pool: PgPool| async move {
        let sources: Vec<String> =
            sqlx::query_scalar("SELECT DISTINCT source FROM raffle_events ORDER BY source")
                .fetch_all(&pool)
                .await
                .unwrap();
        sources
    };
    assert_eq!(source_of(pool.clone()).await, ["live"]);

    // Over the complete log: every reading agrees and brings nothing.
    let before = snapshot(&pool, true).await;
    for recording in &fixtures.recordings {
        let settlement = fixtures.finalize(&pool, recording).await;
        let store::Settled::Recorded(recorded) = &settlement.settled else {
            panic!("{}: {:?}", recording.name, settlement.settled);
        };
        assert_eq!(
            (recorded.inserted, recorded.applied, recorded.deferred),
            (0, 0, 0),
            "{} ({})",
            recording.name,
            recording.encoding
        );
        assert!(recorded.flagged.is_empty(), "{}", recording.name);
    }
    assert_eq!(snapshot(&pool, true).await, before);
    assert!(settle(&pool).await.is_empty(), "nothing was flagged");

    // Alone, on an empty log: what the lanes never delivered is recovered.
    clear(&pool).await;
    for recording in fixtures.parsed() {
        let settlement = fixtures.finalize(&pool, recording).await;
        assert!(
            matches!(settlement.settled, store::Settled::Recorded(_)),
            "{}: {:?}",
            recording.name,
            settlement.settled
        );
        assert_eq!(settlement.skipped, 0, "{}", recording.name);
        assert!(settlement.unprojectable.is_empty(), "{}", recording.name);
    }
    settle(&pool).await;
    assert_eq!(snapshot(&pool, false).await, expected);
    assert_eq!(source_of(pool.clone()).await, ["reconcile"]);
}

/// Two readings a delivery can leave that it can never mend itself: a
/// transaction read on a fork that was dropped, stored at the slot it ran in
/// there, and an event stored at an index the transaction never emitted.
/// The finalized reading replaces both, and the rebuild that follows gives the
/// rows the complete log gives.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_reading_the_finalized_chain_contradicts_is_replaced(pool: PgPool) {
    let fixtures = Fixtures::load();
    fixtures.record_all(&pool, fixtures.parsed()).await;
    settle(&pool).await;
    let expected = snapshot(&pool, false).await;
    clear(&pool).await;

    let on_a_fork = fixtures.get("claim_entries");
    let misnumbered = fixtures.get("request_draw");
    for recording in fixtures.parsed() {
        let update = &recording.update;
        let secs = decode::block_time(update).unwrap();
        let block_time = DateTime::from_timestamp(secs, 0).unwrap();
        let mut decoded = fixtures.decoder.decode(update);
        let mut slot = update.slot;
        if recording.name == on_a_fork.name {
            slot += 1;
        }
        if recording.name == misnumbered.name {
            // As a decoder that counted an event the program did not emit.
            decoded.events[0].index = 1;
        }
        projection::record_decoded(&pool, &decoded, &update.signature, slot, block_time, "live")
            .await
            .unwrap();
    }
    settle(&pool).await;

    // A delivery of the true reading is refused, as PIG-78 has it.
    let refused = fixtures.record(&pool, on_a_fork).await;
    assert_eq!(refused.recorded.contradicted, Some(0));

    for (recording, raffle) in [
        (on_a_fork, fixtures.raffle("claim_entries")),
        (misnumbered, fixtures.raffle("request_draw")),
    ] {
        let settlement = fixtures.finalize(&pool, recording).await;
        let store::Settled::Replaced(replaced) = &settlement.settled else {
            panic!("{}: {:?}", recording.name, settlement.settled);
        };
        assert_eq!(
            (replaced.removed, replaced.inserted),
            (1, 1),
            "{}",
            recording.name
        );
        assert_eq!(replaced.flagged, [raffle], "{}", recording.name);
        assert!(!replaced.mirror_flagged);
        // Once more, and the log has it as the chain does.
        let again = fixtures.finalize(&pool, recording).await;
        assert!(
            matches!(&again.settled, store::Settled::Recorded(r) if r.inserted == 0),
            "{}: {:?}",
            recording.name,
            again.settled
        );
    }
    settle(&pool).await;
    assert_eq!(snapshot(&pool, false).await, expected);
}

/// The log's `block_time` is the chain's or nothing: a reading with an event
/// to store and no time writes nothing, and one with no event needs none.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_finalized_reading_without_a_block_time_stores_no_event(pool: PgPool) {
    let fixtures = Fixtures::load();
    let create = fixtures.get("create_raffle");
    let decoded = fixtures.decoder.decode(&create.update);
    let untimed = projection::settle(
        &pool,
        &decoded,
        &create.update.signature,
        create.update.slot,
        None,
        "reconcile",
    )
    .await;
    assert!(
        matches!(untimed, Err(ProjectError::Untimed { .. })),
        "{untimed:?}"
    );
    assert!(snapshot(&pool, false)
        .await
        .iter()
        .all(|row| row.starts_with("mirror ")));

    // A failed transaction emitted nothing, whatever the log holds of it:
    // here, events a delivery stored under its signature.
    let failed = fixtures.get("claim_entries-failed");
    assert!(failed.update.failed);
    let nothing = fixtures.decoder.decode(&failed.update);
    assert_eq!((nothing.events.len(), nothing.emitted), (0, 0));
    let block_time = DateTime::from_timestamp(decode::block_time(&create.update).unwrap(), 0);
    projection::record_decoded(
        &pool,
        &decoded,
        &failed.update.signature,
        failed.update.slot,
        block_time.unwrap(),
        "live",
    )
    .await
    .unwrap();
    let settlement = projection::settle(
        &pool,
        &nothing,
        &failed.update.signature,
        failed.update.slot,
        None,
        "reconcile",
    )
    .await
    .unwrap();
    let store::Settled::Replaced(replaced) = settlement.settled else {
        panic!("{:?}", settlement.settled);
    };
    assert_eq!((replaced.removed, replaced.inserted), (1, 0));
    assert_eq!(replaced.flagged, [fixtures.raffle("create_raffle")]);
    assert!(!store::holds(&pool, &failed.update.signature).await.unwrap());
}

/// A reading takes the place of what the log holds, by the number of events
/// it says the transaction emitted. One in which an event's bytes are there
/// and the instruction is not read as an event, here because the answer lost
/// the event's accounts, counts that event out. The program takes those
/// bytes only from itself, so no transaction that succeeded has such an
/// instruction: the reading is refused, and the log keeps the event.
#[sqlx::test(migrations = "../data-model/migrations")]
#[ignore = "needs DATABASE_URL"]
async fn a_finalized_reading_that_miscounts_its_events_is_refused(pool: PgPool) {
    let fixtures = Fixtures::load();
    let create = fixtures.get("create_raffle");
    let claim = fixtures.get("claim_entries");
    fixtures.record_all(&pool, [create, claim]).await;
    settle(&pool).await;
    let before = snapshot(&pool, true).await;

    // The claim's answer, with the accounts gone from every instruction the
    // program ran under it: the event authority among them.
    let RawPayload::Json(mut payload) = claim.update.raw.clone() else {
        panic!("a recording is JSON");
    };
    let program = fixtures.program_id.to_string();
    let mut emptied = 0;
    for group in payload["meta"]["innerInstructions"]
        .as_array_mut()
        .expect("inner instructions")
    {
        for instruction in group["instructions"].as_array_mut().expect("a list") {
            if instruction["programId"] == program.as_str() {
                instruction["accounts"] = serde_json::json!([]);
                emptied += 1;
            }
        }
    }
    assert_eq!(emptied, 1, "the claim's one event");
    let update = TransactionUpdate {
        raw: RawPayload::Json(payload),
        ..claim.update.clone()
    };
    // All there, as far as its shape goes: every instruction names a program
    // and carries its accounts and its data.
    assert_eq!(
        decode::execution(&update),
        Some(decode::Execution::Succeeded)
    );
    let decoded = fixtures.decoder.decode(&update);
    assert_eq!((decoded.events.len(), decoded.emitted), (0, 0));
    assert!(decoded
        .skipped
        .iter()
        .any(|skipped| skipped.reason == SkipReason::NotAnEvent));

    let secs = decode::block_time(&update).expect("a recording has its block time");
    let refused = projection::settle(
        &pool,
        &decoded,
        &update.signature,
        update.slot,
        DateTime::from_timestamp(secs, 0),
        "reconcile",
    )
    .await;
    assert!(
        matches!(refused, Err(ProjectError::Miscounted { .. })),
        "{refused:?}"
    );
    assert_eq!(snapshot(&pool, true).await, before);

    // An event of a later release is another matter: read as an event and
    // counted, it takes nothing from the log.
    let settlement = fixtures.finalize(&pool, claim).await;
    assert!(matches!(&settlement.settled, store::Settled::Recorded(r) if r.inserted == 0));
    assert_eq!(snapshot(&pool, true).await, before);
}
