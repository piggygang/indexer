//! The raffles writer contract (PIG-78), proven against Postgres with no
//! network: redelivery, arrival order, address reuse, contradictions and the
//! mirror. Every address is a synthetic base58 key (CLAUDE.md); the
//! recorded transactions are `crates/raffles/tests/projection.rs`'s.
//! Ignored without a database: `cargo test --workspace -- --include-ignored`.

use chrono::{DateTime, TimeZone, Utc};
use indexer_data_model::raffles::event::{
    ConfigSettings, CreatorAdded, CreatorRemoved, DrawRequested, EntriesClaimed,
    EntryAccountsClosed, EntryRange, MembershipRule, PrizeClaimed, PrizeEntry, PrizeReclaimed,
    RaffleCancelled, RaffleClosed, RaffleCreated, WinnerDrawn,
};
use indexer_data_model::raffles::mirror::{self, Config, Creator, Prize, Replaced, Snapshot};
use indexer_data_model::raffles::{self, Event, LoggedEvent, RecordError, Recorded, Transaction};
use indexer_data_model::types::{CancelReason, EscrowKind, PrizeKind, RaffleState, RuleKind};
use indexer_data_model::PgPool;

fn pk(seed: u8) -> String {
    bs58::encode([seed; 32]).into_string()
}

fn sig(seed: u8) -> String {
    bs58::encode([seed; 64]).into_string()
}

const T0: i64 = 1_800_000_000;

fn at(slot: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(T0 + slot, 0).unwrap()
}

/// The raffle address the tests use, and its creator.
const RAFFLE: u8 = 1;
const CREATOR: u8 = 2;

fn rules() -> [MembershipRule; 3] {
    [10u8, 12, 14].map(|seed| MembershipRule {
        kind: RuleKind::TmCreator,
        address: pk(seed),
        update_authority: pk(seed + 1),
        symbol: None,
    })
}

fn created(title: &str) -> Event {
    created_for(RAFFLE, title)
}

/// A raffle created at `raffle`'s address.
fn created_for(raffle: u8, title: &str) -> Event {
    Event::RaffleCreated(RaffleCreated {
        raffle: pk(raffle),
        creator: pk(CREATOR),
        nonce: 7,
        created_by_authority: false,
        escrow_kind: EscrowKind::Token,
        prize_mint: pk(3),
        prize_amount: 1,
        allowlist_kind: PrizeKind::Mint,
        allowlist_address: pk(3),
        start_ts: T0,
        end_ts: T0 + 1_000,
        draw_fee_lamports: 5_000,
        membership_rules: rules(),
        entry_cap: 5,
        full_gang_bonus: 1,
        min_duration: 60,
        max_duration: 86_400,
        rules_hash: vec![0xab; 32],
        rules_uri: "https://example.invalid/rules".into(),
        title: title.into(),
        description: String::new(),
    })
}

/// `wallet` claims `count` entries from `start` with `nft`.
fn claimed(wallet: u8, start: u32, count: u8, nft: u8) -> Event {
    Event::EntriesClaimed(EntriesClaimed {
        raffle: pk(RAFFLE),
        wallet: pk(wallet),
        range: EntryRange { start, count },
        bonus_entries: 0,
        entries_claimed: count,
        collections_seen: 1,
        bonus_awarded: false,
        total_entries: start + u32::from(count),
        nfts: vec![pk(nft)],
    })
}

fn draw_requested(total: u32) -> Event {
    Event::DrawRequested(DrawRequested {
        raffle: pk(RAFFLE),
        total_entries: total,
        draw_requested_at: T0 + 1_001,
        vrf_requests: 1,
        vrf_requested_slot: 40,
        vrf_seed: vec![1; 32],
        vrf_request: pk(60),
    })
}

fn winner_drawn(winner: u8, index: u32, total: u32) -> Event {
    Event::WinnerDrawn(WinnerDrawn {
        raffle: pk(RAFFLE),
        winner: pk(winner),
        winner_index: index,
        total_entries: total,
        drawn_at: T0 + 1_002,
        vrf_request: pk(60),
        vrf_randomness: vec![2; 64],
    })
}

fn prize_claimed(winner: u8) -> Event {
    Event::PrizeClaimed(PrizeClaimed {
        raffle: pk(RAFFLE),
        winner: pk(winner),
        prize_mint: pk(3),
        amount: 1,
    })
}

fn cancelled() -> Event {
    Event::RaffleCancelled(RaffleCancelled {
        raffle: pk(RAFFLE),
        authority: pk(50),
        cancel_reason: CancelReason::PrizeDefect,
    })
}

fn reclaimed(state: RaffleState) -> Event {
    Event::PrizeReclaimed(PrizeReclaimed {
        raffle: pk(RAFFLE),
        creator: pk(CREATOR),
        caller: pk(CREATOR),
        state,
        prize_mint: pk(3),
        amount: 1,
    })
}

fn cancelled_because(cancel_reason: CancelReason) -> Event {
    Event::RaffleCancelled(RaffleCancelled {
        raffle: pk(RAFFLE),
        authority: pk(51),
        cancel_reason,
    })
}

/// `event` with another prize: its `mint`, and `amount` of it.
fn with_prize(event: Event, mint: u8, amount: u64) -> Event {
    match event {
        Event::RaffleCreated(mut e) => {
            e.prize_mint = pk(mint);
            e.allowlist_address = pk(mint);
            e.prize_amount = amount;
            Event::RaffleCreated(e)
        }
        Event::PrizeReclaimed(mut e) => {
            e.prize_mint = pk(mint);
            e.amount = amount;
            Event::PrizeReclaimed(e)
        }
        other => panic!("no prize: {other:?}"),
    }
}

fn entries_closed(wallets: &[u8], nfts: &[u8]) -> Event {
    Event::EntryAccountsClosed(EntryAccountsClosed {
        raffle: pk(RAFFLE),
        open_entry_accounts: 0,
        wallets: wallets.iter().map(|&w| pk(w)).collect(),
        nfts: nfts.iter().map(|&n| pk(n)).collect(),
    })
}

fn closed() -> Event {
    Event::RaffleClosed(RaffleClosed {
        raffle: pk(RAFFLE),
        creator: pk(CREATOR),
    })
}

fn creator_added(wallet: u8) -> Event {
    Event::CreatorAdded(CreatorAdded {
        wallet: pk(wallet),
        label: Some("synthetic".into()),
    })
}

/// One transaction: its events at indexes 0, 1, ….
fn tx(signature: u8, slot: i64, events: Vec<Event>) -> Transaction {
    Transaction {
        signature: sig(signature),
        slot,
        block_time: at(slot),
        source: "live".into(),
        events: events
            .into_iter()
            .enumerate()
            .map(|(index, event)| LoggedEvent {
                index: index as u32,
                instruction: None,
                accounts: None,
                event,
            })
            .collect(),
    }
}

async fn record(pool: &PgPool, transaction: &Transaction) -> Recorded {
    raffles::record(pool, transaction).await.unwrap()
}

async fn record_all(pool: &PgPool, transactions: &[&Transaction]) -> Vec<Recorded> {
    let mut all = Vec::new();
    for transaction in transactions {
        all.push(record(pool, transaction).await);
    }
    all
}

async fn settle(pool: &PgPool) {
    while !raffles::rebuild_dirty(pool, 100).await.unwrap().is_empty() {}
}

async fn clear(pool: &PgPool) {
    sqlx::query(
        "TRUNCATE raffle_events, raffle_addresses, raffles, entry_positions, entry_ranges, \
                  entry_receipts, winners RESTART IDENTITY CASCADE",
    )
    .execute(pool)
    .await
    .unwrap();
}

/// The projections, keyed by what identifies a row on the chain rather than
/// by the ids a run assigned. `with_times` keeps `updated_at`, which only a
/// no-op leaves alone.
async fn snapshot(pool: &PgPool, with_times: bool) -> Vec<String> {
    let drop = if with_times {
        "'id'"
    } else {
        "'id', 'updated_at'"
    };
    let queries = [
        format!(
            "SELECT 'raffle ' || (to_jsonb(r) - ARRAY[{drop}])::text \
               FROM raffles r ORDER BY created_signature, created_event_index"
        ),
        "SELECT 'position ' || r.created_signature || '#' || r.created_event_index || ' ' || (to_jsonb(p) - 'raffle_id')::text \
           FROM entry_positions p JOIN raffles r ON r.id = p.raffle_id \
          ORDER BY r.created_signature, r.created_event_index, p.wallet"
            .into(),
        "SELECT 'range ' || r.created_signature || '#' || r.created_event_index || ' ' || (to_jsonb(g) - 'raffle_id')::text \
           FROM entry_ranges g JOIN raffles r ON r.id = g.raffle_id \
          ORDER BY r.created_signature, r.created_event_index, g.range_start"
            .into(),
        "SELECT 'receipt ' || r.created_signature || '#' || r.created_event_index || ' ' || (to_jsonb(t) - 'raffle_id')::text \
           FROM entry_receipts t JOIN raffles r ON r.id = t.raffle_id \
          ORDER BY r.created_signature, r.created_event_index, t.nft"
            .into(),
        "SELECT 'winner ' || r.created_signature || '#' || r.created_event_index || ' ' || (to_jsonb(w) - 'raffle_id')::text \
           FROM winners w JOIN raffles r ON r.id = w.raffle_id \
          ORDER BY r.created_signature, r.created_event_index"
            .into(),
    ];
    let mut rows = Vec::new();
    for query in queries {
        let lines: Vec<String> = sqlx::query_scalar(&query).fetch_all(pool).await.unwrap();
        rows.extend(lines);
    }
    rows
}

/// `(state, total_entries, closed)` of each raffle at the address, oldest
/// first.
async fn raffles_at(pool: &PgPool) -> Vec<(String, i64, bool)> {
    sqlx::query_as(
        "SELECT state, total_entries, closed_signature IS NOT NULL FROM raffles \
          WHERE address = $1 ORDER BY created_slot, created_signature, created_event_index",
    )
    .bind(pk(RAFFLE))
    .fetch_all(pool)
    .await
    .unwrap()
}

/// A raffle's whole life: entered by two wallets, drawn, claimed, closed.
fn drawn_raffle() -> Vec<Transaction> {
    vec![
        tx(1, 10, vec![created("drawn")]),
        tx(2, 11, vec![claimed(20, 0, 2, 30)]),
        tx(3, 12, vec![claimed(21, 2, 1, 31)]),
        tx(4, 20, vec![draw_requested(3)]),
        tx(5, 21, vec![winner_drawn(21, 2, 3)]),
        tx(6, 22, vec![prize_claimed(21)]),
        tx(7, 23, vec![entries_closed(&[20, 21], &[30, 31])]),
        tx(8, 24, vec![closed()]),
    ]
}

#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_raffle_in_order_is_applied_as_it_arrives(pool: PgPool) {
    let life = drawn_raffle();
    for (transaction, recorded) in life
        .iter()
        .zip(record_all(&pool, &life.iter().collect::<Vec<_>>()).await)
    {
        assert_eq!(
            recorded,
            Recorded {
                inserted: 1,
                applied: 1,
                ..Recorded::default()
            },
            "{}",
            transaction.slot
        );
    }
    let row: (String, Option<String>, Option<String>, i64, bool) = sqlx::query_as(
        "SELECT state, prize_out, prize_out_to, total_entries, closed_signature IS NOT NULL \
           FROM raffles WHERE address = $1",
    )
    .bind(pk(RAFFLE))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        row,
        (
            "settled".into(),
            Some("claimed".into()),
            Some(pk(21)),
            3,
            true
        )
    );
    let positions: Vec<(String, i64, bool)> = sqlx::query_as(
        "SELECT wallet, entries, closed_signature IS NOT NULL FROM entry_positions ORDER BY wallet",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let mut expected = vec![(pk(20), 2, true), (pk(21), 1, true)];
    expected.sort();
    assert_eq!(positions, expected);
    let addresses: (Option<i64>, bool) =
        sqlx::query_as("SELECT applied_slot, dirty FROM raffle_addresses WHERE address = $1")
            .bind(pk(RAFFLE))
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(addresses, (Some(24), false));
    // A rebuild of an address in order changes nothing.
    let before = snapshot(&pool, false).await;
    let rebuilt = raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
    assert_eq!(
        (rebuilt.events, rebuilt.raffles, rebuilt.orphans),
        (8, 1, 0)
    );
    assert_eq!(snapshot(&pool, false).await, before);
}

/// Either lane delivering a transaction again, alone or beside one it has
/// not seen, writes nothing twice and touches no row.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_transaction_delivered_again_is_a_no_op(pool: PgPool) {
    let life = drawn_raffle();
    record_all(&pool, &life.iter().collect::<Vec<_>>()).await;
    let before = snapshot(&pool, true).await;
    for transaction in &life {
        let mut again = transaction.clone();
        again.source = "webhook".into();
        let recorded = record(&pool, &again).await;
        assert_eq!(
            recorded,
            Recorded {
                redelivered: 1,
                ..Recorded::default()
            }
        );
    }
    assert_eq!(snapshot(&pool, true).await, before);
    // The lane that delivered first keeps the row.
    let sources: Vec<String> = sqlx::query_scalar("SELECT DISTINCT source FROM raffle_events")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(sources, ["live"]);
    // Nothing here moves a lane's cursor.
    let cursors: i64 = sqlx::query_scalar("SELECT count(*) FROM ingest_state")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(cursors, 0);
}

/// An event older than what the address has applied, or with no raffle to
/// belong to yet, is stored and flags the address; the rebuild folds it in,
/// and the result is the one the events in order give.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn events_out_of_order_wait_for_the_rebuild(pool: PgPool) {
    let life = drawn_raffle();
    record_all(&pool, &life.iter().collect::<Vec<_>>()).await;
    let expected = snapshot(&pool, false).await;

    for order in [
        vec![7usize, 6, 5, 4, 3, 2, 1, 0],
        vec![1, 0, 3, 2, 5, 4, 7, 6],
        vec![0, 2, 4, 6, 1, 3, 5, 7],
    ] {
        clear(&pool).await;
        let arrivals: Vec<&Transaction> = order.iter().map(|&i| &life[i]).collect();
        let recorded = record_all(&pool, &arrivals).await;
        let deferred: usize = recorded.iter().map(|r| r.deferred).sum();
        assert!(deferred > 0, "{order:?}");
        let flagged: Vec<&String> = recorded.iter().flat_map(|r| &r.flagged).collect();
        assert_eq!(flagged, [&pk(RAFFLE)], "{order:?}: flagged once");
        settle(&pool).await;
        assert_eq!(snapshot(&pool, false).await, expected, "{order:?}");
        let dirty: bool = sqlx::query_scalar("SELECT dirty FROM raffle_addresses")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(!dirty);
    }
}

/// Events of one slot arrive in either order and are applied as they come:
/// the fold commutes within a slot, so no order is wrong and none waits.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn events_of_one_slot_commute(pool: PgPool) {
    let create = tx(1, 10, vec![created("one slot")]);
    // Two claims and a cancel, all in slot 20.
    let cancelling = [
        tx(2, 20, vec![claimed(20, 0, 2, 30)]),
        tx(3, 20, vec![claimed(21, 2, 1, 31)]),
        tx(4, 20, vec![cancelled()]),
    ];
    // A draw to its close, all in slot 30.
    let drawing = [
        tx(5, 20, vec![claimed(20, 0, 2, 30)]),
        tx(6, 30, vec![draw_requested(2)]),
        tx(7, 30, vec![winner_drawn(20, 1, 2)]),
        tx(8, 30, vec![prize_claimed(20)]),
        tx(9, 30, vec![entries_closed(&[20], &[30])]),
        tx(10, 30, vec![closed()]),
    ];
    // Every event of the cancelling group is in one slot, so all of it turns
    // around; the drawing group's claim is a slot earlier and stays first.
    for (life, fixed) in [(&cancelling[..], 0), (&drawing[..], 1)] {
        let mut snapshots = Vec::new();
        for reversed in [false, true] {
            clear(&pool).await;
            record(&pool, &create).await;
            let mut arrivals: Vec<&Transaction> = life.iter().collect();
            if reversed {
                arrivals[fixed..].reverse();
            }
            let recorded = record_all(&pool, &arrivals).await;
            assert!(recorded.iter().all(|r| r.deferred == 0 && r.applied == 1));
            snapshots.push(snapshot(&pool, false).await);
            // And the rebuild, which sorts them its own way, agrees.
            raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
            assert_eq!(snapshot(&pool, false).await, snapshots[snapshots.len() - 1]);
        }
        assert_eq!(snapshots[0], snapshots[1]);
    }
    // The last life left: a draw that settled and closed.
    assert_eq!(raffles_at(&pool).await, [("settled".into(), 2, true)]);
}

/// A closed raffle's address is free for the same creator and nonce: the
/// second raffle is a row of its own, the first keeps its history, and the
/// close goes to the oldest open one, whatever arrives first.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_reused_address_is_another_raffle(pool: PgPool) {
    let life = [
        tx(1, 10, vec![created("first")]),
        tx(2, 11, vec![claimed(20, 0, 1, 30)]),
        tx(3, 12, vec![cancelled()]),
        tx(4, 13, vec![reclaimed(RaffleState::Cancelled)]),
        tx(5, 14, vec![entries_closed(&[20], &[30])]),
        tx(6, 15, vec![closed()]),
        // The second raffle, at the address the first one freed.
        tx(7, 17, vec![created("second")]),
        tx(8, 18, vec![claimed(21, 0, 3, 30)]),
    ];
    let in_order: Vec<&Transaction> = life.iter().collect();
    let recorded = record_all(&pool, &in_order).await;
    assert!(recorded.iter().all(|r| r.applied == 1 && r.deferred == 0));
    let expected = vec![
        ("cancelled".to_owned(), 1, true),
        ("active".to_owned(), 3, false),
    ];
    assert_eq!(raffles_at(&pool).await, expected);
    // The same NFT entered both, once each.
    let receipts: i64 = sqlx::query_scalar("SELECT count(*) FROM entry_receipts WHERE nft = $1")
        .bind(pk(30))
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(receipts, 2);
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM raffles ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    let expected_rows = snapshot(&pool, false).await;

    // A rebuild keeps both raffles, and their ids.
    let rebuilt = raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
    assert_eq!((rebuilt.raffles, rebuilt.orphans), (2, 0));
    let after: Vec<i64> = sqlx::query_scalar("SELECT id FROM raffles ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(after, ids);
    assert_eq!(snapshot(&pool, false).await, expected_rows);

    // Backwards, then rebuilt.
    clear(&pool).await;
    record_all(&pool, &in_order.iter().rev().copied().collect::<Vec<_>>()).await;
    settle(&pool).await;
    assert_eq!(snapshot(&pool, false).await, expected_rows);
}

/// One slot closes a raffle and creates the next at its address, and their
/// order in it is unknown. Whatever order the slot's events arrive in, the
/// result is the rebuild's: a create that would move events already folded
/// waits for it.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_slot_that_closes_a_raffle_and_creates_the_next_folds_one_way(pool: PgPool) {
    let before = [
        tx(1, 10, vec![created("first")]),
        tx(2, 11, vec![claimed(20, 0, 1, 30)]),
        tx(3, 12, vec![cancelled()]),
        tx(4, 13, vec![reclaimed(RaffleState::Cancelled)]),
    ];
    let slot = [
        tx(5, 20, vec![entries_closed(&[20], &[30])]),
        tx(6, 20, vec![closed()]),
        tx(7, 20, vec![created("second")]),
        tx(8, 20, vec![claimed(21, 0, 3, 31)]),
    ];
    let mut orders = Vec::new();
    for a in 0..4 {
        for b in 0..4 {
            for c in 0..4 {
                for d in 0..4 {
                    let order = [a, b, c, d];
                    if (0..4).all(|i| order.contains(&i)) {
                        orders.push(order);
                    }
                }
            }
        }
    }
    assert_eq!(orders.len(), 24);
    let mut expected = None;
    for order in orders {
        clear(&pool).await;
        record_all(&pool, &before.iter().collect::<Vec<_>>()).await;
        record_all(&pool, &order.map(|i| &slot[i])).await;
        settle(&pool).await;
        let rows = snapshot(&pool, false).await;
        let raffles = raffles_at(&pool).await;
        assert_eq!(raffles.len(), 2, "{order:?}");
        assert_eq!(raffles[0], ("cancelled".into(), 1, true), "{order:?}");
        match &expected {
            None => expected = Some(rows),
            Some(expected) => assert_eq!(&rows, expected, "{order:?}"),
        }
    }
}

/// A raffle whose close never arrived is still open in the projection, but
/// nothing of the next raffle's goes to it: the raffles at an address follow
/// one another, so an event belongs to the newest. That holds whichever order
/// the next raffle's cleanup and close arrive in, and an event after the
/// newest raffle closed waits for its own create. When the missing close does
/// arrive, the rebuild puts it where the chain did.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_missing_close_takes_nothing_from_the_next_raffle(pool: PgPool) {
    let first_close = tx(6, 15, vec![closed()]);
    let before = [
        tx(1, 10, vec![created("first")]),
        tx(2, 11, vec![claimed(20, 0, 1, 30)]),
        tx(3, 12, vec![cancelled()]),
        tx(4, 13, vec![reclaimed(RaffleState::Cancelled)]),
        tx(5, 14, vec![entries_closed(&[20], &[30])]),
        // The second raffle, after a close (slot 15) that is not delivered.
        tx(7, 20, vec![created("second")]),
        tx(8, 21, vec![claimed(21, 0, 3, 31)]),
        tx(9, 22, vec![cancelled()]),
        tx(10, 23, vec![reclaimed(RaffleState::Cancelled)]),
    ];
    // The second raffle's cleanup and close, in one slot.
    let ending = [
        tx(11, 25, vec![entries_closed(&[21], &[31])]),
        tx(12, 25, vec![closed()]),
    ];
    let closes = || async {
        let rows: Vec<(String, Option<i64>)> =
            sqlx::query_as("SELECT title, closed_slot FROM raffles ORDER BY created_slot")
                .fetch_all(&pool)
                .await
                .unwrap();
        rows
    };
    // The positions and receipts each raffle's cleanup closed.
    let cleaned = || async {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT r.title, p.wallet FROM entry_positions p JOIN raffles r ON r.id = p.raffle_id \
              WHERE p.closed_signature IS NOT NULL \
             UNION ALL \
             SELECT r.title, t.nft FROM entry_receipts t JOIN raffles r ON r.id = t.raffle_id \
              WHERE t.closed_signature IS NOT NULL \
             ORDER BY 1, 2",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        rows
    };
    let mut expected_cleanup = vec![
        ("first".to_owned(), pk(20)),
        ("first".to_owned(), pk(30)),
        ("second".to_owned(), pk(21)),
        ("second".to_owned(), pk(31)),
    ];
    expected_cleanup.sort();

    let mut in_either_order = Vec::new();
    for close_first in [false, true] {
        clear(&pool).await;
        let mut arrivals: Vec<&Transaction> = before.iter().chain(&ending).collect();
        if close_first {
            let last = arrivals.len() - 1;
            arrivals.swap(last - 1, last);
        }
        let recorded = record_all(&pool, &arrivals).await;
        assert!(
            recorded.iter().all(|r| r.applied == 1 && r.deferred == 0),
            "close first: {close_first}"
        );
        assert_eq!(
            closes().await,
            [("first".into(), None), ("second".into(), Some(25))],
            "close first: {close_first}"
        );
        assert_eq!(
            cleaned().await,
            expected_cleanup,
            "close first: {close_first}"
        );
        in_either_order.push(snapshot(&pool, false).await);
        // The rebuild agrees.
        let rebuilt = raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
        assert_eq!((rebuilt.raffles, rebuilt.orphans), (2, 0));
        assert_eq!(
            snapshot(&pool, false).await,
            in_either_order[in_either_order.len() - 1]
        );
    }
    assert_eq!(in_either_order[0], in_either_order[1]);

    // A claim after the second raffle closed is a third raffle's: it waits
    // for that create, and the first raffle, still open, takes none of it.
    let third_claim = tx(14, 31, vec![claimed(22, 0, 2, 32)]);
    let recorded = record(&pool, &third_claim).await;
    assert_eq!((recorded.applied, recorded.deferred), (0, 1));
    settle(&pool).await;
    assert_eq!(raffles_at(&pool).await[0], ("cancelled".into(), 1, false));
    let third_create = tx(13, 30, vec![created("third")]);
    let recorded = record(&pool, &third_create).await;
    assert_eq!(recorded.deferred, 1);
    settle(&pool).await;
    assert_eq!(
        raffles_at(&pool).await,
        [
            ("cancelled".into(), 1, false),
            ("cancelled".into(), 3, true),
            ("active".into(), 2, false),
        ]
    );

    // The missing close, delivered late, is the first raffle's.
    let recorded = record(&pool, &first_close).await;
    assert_eq!(recorded.deferred, 1);
    settle(&pool).await;
    let settled = snapshot(&pool, false).await;
    let mut closed_slots = closes().await;
    closed_slots.truncate(2);
    assert_eq!(
        closed_slots,
        [("first".into(), Some(15)), ("second".into(), Some(25))]
    );
    // And that is what the whole history, in order, gives.
    clear(&pool).await;
    let mut whole: Vec<&Transaction> = before.iter().chain(&ending).collect();
    whole.insert(5, &first_close);
    whole.extend([&third_create, &third_claim]);
    record_all(&pool, &whole).await;
    assert_eq!(snapshot(&pool, false).await, settled);
}

/// A claim from a later slot than the close of its entry accounts opened
/// them again, so it clears that close and the raffle's own cleanup is the
/// one that counts. A raffle sees a close before a claim in one case: the
/// slot that closes one raffle and creates the next, whose cleanup goes to
/// the new raffle whatever order the slot arrives in.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_claim_after_its_accounts_closed_opens_them_again(pool: PgPool) {
    let before = [
        tx(1, 10, vec![created("first")]),
        tx(2, 11, vec![claimed(20, 0, 1, 30)]),
        tx(3, 12, vec![cancelled()]),
        tx(4, 13, vec![reclaimed(RaffleState::Cancelled)]),
    ];
    let slot = [
        tx(5, 25, vec![entries_closed(&[20], &[30])]),
        tx(6, 25, vec![closed()]),
        tx(7, 25, vec![created("second")]),
    ];
    // The same wallet enters the second raffle with the same NFT.
    let after = [
        tx(8, 26, vec![claimed(20, 0, 2, 30)]),
        tx(9, 27, vec![cancelled()]),
        tx(10, 28, vec![reclaimed(RaffleState::Cancelled)]),
        tx(11, 35, vec![entries_closed(&[20], &[30])]),
        tx(12, 36, vec![closed()]),
    ];
    // Where the second raffle's position and receipt were closed.
    let second_closes = || async {
        let rows: Vec<(String, Option<i64>)> = sqlx::query_as(
            "SELECT 'position', p.closed_slot FROM entry_positions p \
               JOIN raffles r ON r.id = p.raffle_id WHERE r.title = 'second' \
             UNION ALL \
             SELECT 'receipt', t.closed_slot FROM entry_receipts t \
               JOIN raffles r ON r.id = t.raffle_id WHERE r.title = 'second' \
             ORDER BY 1",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        rows
    };
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let mut expected = None;
    for order in orders {
        clear(&pool).await;
        record_all(&pool, &before.iter().collect::<Vec<_>>()).await;
        record_all(&pool, &order.map(|i| &slot[i])).await;
        settle(&pool).await;
        // In order, so the writer folds the rest as it arrives.
        let recorded = record_all(&pool, &after.iter().collect::<Vec<_>>()).await;
        assert!(
            recorded.iter().all(|r| r.applied == 1 && r.deferred == 0),
            "{order:?}"
        );
        assert_eq!(
            second_closes().await,
            [("position".into(), Some(35)), ("receipt".into(), Some(35))],
            "{order:?}"
        );
        assert_eq!(
            raffles_at(&pool).await,
            [("cancelled".into(), 1, true), ("cancelled".into(), 2, true),],
            "{order:?}"
        );
        let rows = snapshot(&pool, false).await;
        // The rebuild agrees.
        raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
        assert_eq!(snapshot(&pool, false).await, rows, "{order:?}");
        match &expected {
            None => expected = Some(rows),
            Some(expected) => assert_eq!(&rows, expected, "{order:?}"),
        }
    }
}

/// A claim and the close of the same entry accounts in one slot leave them
/// closed in that slot, whichever arrives first, even over a close from an
/// earlier slot: the program closes a raffle's entry accounts only once it
/// has ended, so in the claim's slot the close came after it.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_slot_that_claims_and_closes_an_entry_folds_one_way(pool: PgPool) {
    // As in `a_claim_after_its_accounts_closed_opens_them_again`: the second
    // raffle's rows for wallet 20 and NFT 30 carry a close from slot 25.
    let before = [
        tx(1, 10, vec![created("first")]),
        tx(2, 11, vec![claimed(20, 0, 1, 30)]),
        tx(3, 12, vec![cancelled()]),
        tx(4, 13, vec![reclaimed(RaffleState::Cancelled)]),
        tx(5, 25, vec![entries_closed(&[20], &[30])]),
        tx(6, 25, vec![closed()]),
        tx(7, 25, vec![created("second")]),
    ];
    // The second raffle is entered, cancelled and cleaned up in one slot.
    let slot = [
        tx(8, 26, vec![claimed(20, 0, 2, 30)]),
        tx(9, 26, vec![cancelled()]),
        tx(10, 26, vec![entries_closed(&[20], &[30])]),
    ];
    let second_closes = || async {
        let rows: Vec<(String, Option<i64>)> = sqlx::query_as(
            "SELECT 'position', p.closed_slot FROM entry_positions p \
               JOIN raffles r ON r.id = p.raffle_id WHERE r.title = 'second' \
             UNION ALL \
             SELECT 'receipt', t.closed_slot FROM entry_receipts t \
               JOIN raffles r ON r.id = t.raffle_id WHERE r.title = 'second' \
             ORDER BY 1",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        rows
    };
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let mut expected = None;
    for order in orders {
        clear(&pool).await;
        record_all(&pool, &before.iter().collect::<Vec<_>>()).await;
        settle(&pool).await;
        // The writer folds the slot in the order it arrives.
        let recorded = record_all(&pool, &order.map(|i| &slot[i])).await;
        assert!(
            recorded.iter().all(|r| r.applied == 1 && r.deferred == 0),
            "{order:?}"
        );
        assert_eq!(
            second_closes().await,
            [("position".into(), Some(26)), ("receipt".into(), Some(26))],
            "{order:?}"
        );
        let rows = snapshot(&pool, false).await;
        // The rebuild agrees.
        raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
        assert_eq!(snapshot(&pool, false).await, rows, "{order:?}");
        match &expected {
            None => expected = Some(rows),
            Some(expected) => assert_eq!(&rows, expected, "{order:?}"),
        }
    }
}

/// Each way a raffle ends holds the next raffle's events back on its own:
/// a cancel with the prize still in escrow, and a prize claimed with no
/// cancel. A reclaim that settles its raffle is a live raffle's, so a
/// cancelled one does not take it either. Each case's first event of the
/// next raffle is the one its guard decides: after it, the orphan holds the
/// rest back whatever they are.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn each_way_a_raffle_ends_holds_back_the_next_ones_events(pool: PgPool) {
    let second_create = tx(8, 20, vec![created("second")]);
    let cases = [
        (
            "cancelled, prize not yet back",
            vec![
                tx(1, 10, vec![created("first")]),
                tx(2, 11, vec![claimed(20, 0, 1, 30)]),
                tx(3, 12, vec![cancelled()]),
            ],
            vec![
                tx(9, 30, vec![claimed(21, 0, 3, 31)]),
                tx(10, 31, vec![draw_requested(3)]),
            ],
            [
                ("cancelled".to_owned(), 1, false),
                ("drawing".to_owned(), 3, false),
            ],
        ),
        (
            "cancelled, the next raffle settles with no entries",
            vec![
                tx(1, 10, vec![created("first")]),
                tx(2, 11, vec![claimed(20, 0, 1, 30)]),
                tx(3, 12, vec![cancelled()]),
            ],
            vec![tx(9, 31, vec![reclaimed(RaffleState::Settled)])],
            [
                ("cancelled".to_owned(), 1, false),
                ("settled".to_owned(), 0, false),
            ],
        ),
        (
            "prize claimed, never cancelled",
            vec![
                tx(1, 10, vec![created("first")]),
                tx(2, 11, vec![claimed(20, 0, 1, 30)]),
                tx(3, 12, vec![draw_requested(1)]),
                tx(4, 13, vec![winner_drawn(20, 0, 1)]),
                tx(5, 14, vec![prize_claimed(20)]),
            ],
            vec![
                tx(9, 30, vec![claimed(21, 0, 3, 31)]),
                tx(10, 31, vec![draw_requested(3)]),
                tx(11, 32, vec![cancelled()]),
                tx(12, 33, vec![reclaimed(RaffleState::Cancelled)]),
            ],
            [
                ("settled".to_owned(), 1, false),
                ("cancelled".to_owned(), 3, false),
            ],
        ),
    ];
    for (case, first, second, placed) in cases {
        clear(&pool).await;
        for recorded in record_all(&pool, &first.iter().collect::<Vec<_>>()).await {
            assert_eq!((recorded.applied, recorded.deferred), (1, 0), "{case}");
        }
        let before: Vec<String> = snapshot(&pool, false).await;
        // The second raffle's events, its create (and the first's close)
        // not delivered: each waits.
        for recorded in record_all(&pool, &second.iter().collect::<Vec<_>>()).await {
            assert_eq!((recorded.applied, recorded.deferred), (0, 1), "{case}");
        }
        settle(&pool).await;
        assert_eq!(snapshot(&pool, false).await, before, "{case}");
        // The create, late, places them.
        record(&pool, &second_create).await;
        settle(&pool).await;
        assert_eq!(raffles_at(&pool).await, placed, "{case}");
        let settled = snapshot(&pool, false).await;
        // As the history in order does.
        clear(&pool).await;
        let mut whole: Vec<&Transaction> = first.iter().collect();
        whole.push(&second_create);
        whole.extend(&second);
        record_all(&pool, &whole).await;
        assert_eq!(snapshot(&pool, false).await, settled, "{case}");
    }
}

/// An orphan shows a raffle whose create has not arrived, live in its slot:
/// every event of a later slot is that raffle's, so its cleanup and close do
/// not go to the raffle before it, which only looks open because its own
/// close is missing. The writer holds to that on a clean address, after the
/// rebuild that found the orphan.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_next_raffles_cleanup_waits_for_its_create(pool: PgPool) {
    let first = [
        tx(1, 10, vec![created("first")]),
        tx(2, 11, vec![claimed(20, 0, 1, 30)]),
        tx(3, 12, vec![cancelled()]),
        tx(4, 13, vec![reclaimed(RaffleState::Cancelled)]),
        tx(5, 14, vec![entries_closed(&[20], &[30])]),
    ];
    // Neither is delivered yet.
    let first_close = tx(6, 15, vec![closed()]);
    let second_create = tx(7, 20, vec![created("second")]);
    let second = [
        tx(8, 30, vec![claimed(21, 0, 3, 31)]),
        tx(9, 33, vec![cancelled()]),
        tx(10, 34, vec![reclaimed(RaffleState::Cancelled)]),
        tx(11, 35, vec![entries_closed(&[21], &[31])]),
        tx(12, 36, vec![closed()]),
    ];
    let unseen = || async {
        let row: (i32, Option<i64>) =
            sqlx::query_as("SELECT orphan_events, unseen_raffle_slot FROM raffle_addresses")
                .fetch_one(&pool)
                .await
                .unwrap();
        row
    };
    for recorded in record_all(&pool, &first.iter().collect::<Vec<_>>()).await {
        assert_eq!((recorded.applied, recorded.deferred), (1, 0));
    }
    let before = snapshot(&pool, false).await;
    // Each of the second raffle's events reaches the writer on a clean
    // address, and waits.
    for transaction in &second {
        let recorded = record(&pool, transaction).await;
        assert_eq!(
            (recorded.applied, recorded.deferred),
            (0, 1),
            "{}",
            transaction.slot
        );
        settle(&pool).await;
    }
    assert_eq!(snapshot(&pool, false).await, before);
    assert_eq!(unseen().await, (5, Some(30)));

    // The create, late, places them, and nothing is unseen.
    record(&pool, &second_create).await;
    settle(&pool).await;
    assert_eq!(
        raffles_at(&pool).await,
        [
            ("cancelled".into(), 1, false),
            ("cancelled".into(), 3, true),
        ]
    );
    assert_eq!(unseen().await, (0, None));
    // And the missing close is the first raffle's.
    record(&pool, &first_close).await;
    settle(&pool).await;
    assert_eq!(
        raffles_at(&pool).await,
        [("cancelled".into(), 1, true), ("cancelled".into(), 3, true),]
    );
    let settled = snapshot(&pool, false).await;
    // That is what the whole history, in order, gives.
    clear(&pool).await;
    let mut whole: Vec<&Transaction> = first.iter().collect();
    whole.extend([&first_close, &second_create]);
    whole.extend(&second);
    for recorded in record_all(&pool, &whole).await {
        assert_eq!((recorded.applied, recorded.deferred), (1, 0));
    }
    assert_eq!(snapshot(&pool, false).await, settled);
}

/// The next raffle's cleanup or close can arrive before anything of its
/// own that is older. Nothing in either tells it from the ended raffle's own
/// late cleanup or close without refusing some of those (a claim of its that
/// is missing, or the slot that reused the address), so the ended raffle
/// takes it; the next raffle's older events, when they arrive, flag the
/// address, and the rebuild gives it back.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_next_raffles_cleanup_or_close_arriving_first_is_given_back(pool: PgPool) {
    let first = [
        tx(1, 10, vec![created("first")]),
        tx(2, 11, vec![claimed(20, 0, 1, 30)]),
        tx(3, 12, vec![cancelled()]),
        tx(4, 13, vec![reclaimed(RaffleState::Cancelled)]),
        tx(5, 14, vec![entries_closed(&[20], &[30])]),
    ];
    // Delivered last, or not at all.
    let first_close = tx(6, 15, vec![closed()]);
    let second_create = tx(7, 20, vec![created("second")]);
    // Wallet 20 enters both raffles; wallet 21 only the second.
    let second_claims = [
        tx(8, 30, vec![claimed(20, 0, 1, 32)]),
        tx(9, 31, vec![claimed(21, 1, 2, 31)]),
    ];
    let second_end = [
        tx(10, 33, vec![cancelled()]),
        tx(11, 34, vec![reclaimed(RaffleState::Cancelled)]),
    ];
    // Each names an account the first raffle does not hold open: wallet 20's
    // position there closed at 14, and the NFTs it never had.
    let cleanups = [
        tx(12, 35, vec![entries_closed(&[20], &[])]),
        tx(13, 35, vec![entries_closed(&[], &[31, 32])]),
    ];
    let second_close = tx(14, 36, vec![closed()]);
    let history = || {
        let mut whole: Vec<&Transaction> = first.iter().collect();
        whole.extend([&first_close, &second_create]);
        whole.extend(&second_claims);
        whole.extend(&second_end);
        whole.extend(&cleanups);
        whole.push(&second_close);
        whole
    };
    for recorded in record_all(&pool, &history()).await {
        assert_eq!((recorded.applied, recorded.deferred), (1, 0));
    }
    let expected = snapshot(&pool, false).await;

    // Cleanup first: the first raffle takes it, as it would its own, until
    // the next raffle's claim, older, flags the address.
    for cleanup in &cleanups {
        clear(&pool).await;
        record_all(&pool, &first.iter().collect::<Vec<_>>()).await;
        let before = snapshot(&pool, false).await;
        let recorded = record(&pool, cleanup).await;
        assert_eq!(
            (recorded.applied, recorded.deferred),
            (1, 0),
            "{}",
            cleanup.signature
        );
        assert_ne!(snapshot(&pool, false).await, before);
        let recorded = record(&pool, &second_claims[0]).await;
        assert_eq!(recorded.flagged, [pk(RAFFLE)]);
        settle(&pool).await;
        assert_eq!(snapshot(&pool, false).await, before);
        // The rest, late, settles to the history in order.
        let mut rest: Vec<&Transaction> = vec![&first_close, &second_create];
        rest.push(&second_claims[1]);
        rest.extend(&second_end);
        rest.extend(cleanups.iter().filter(|c| c.signature != cleanup.signature));
        rest.push(&second_close);
        record_all(&pool, &rest).await;
        settle(&pool).await;
        assert_eq!(snapshot(&pool, false).await, expected);
    }

    // Close first: the first raffle takes it, as it would its own.
    clear(&pool).await;
    record_all(&pool, &first.iter().collect::<Vec<_>>()).await;
    let recorded = record(&pool, &second_close).await;
    assert_eq!((recorded.applied, recorded.deferred), (1, 0));
    assert_eq!(raffles_at(&pool).await, [("cancelled".into(), 1, true)]);
    // Any older event of the next raffle flags the address, and the rebuild
    // gives the close back: here the reclaim, which the first raffle, its
    // prize back at 13, cannot take.
    let recorded = record(&pool, &second_end[1]).await;
    assert_eq!(recorded.deferred, 1);
    assert_eq!(recorded.flagged, [pk(RAFFLE)]);
    settle(&pool).await;
    assert_eq!(raffles_at(&pool).await, [("cancelled".into(), 1, false)]);
    let mut rest: Vec<&Transaction> = vec![&first_close, &second_create];
    rest.extend(&second_claims);
    rest.push(&second_end[0]);
    rest.extend(&cleanups);
    record_all(&pool, &rest).await;
    settle(&pool).await;
    assert_eq!(snapshot(&pool, false).await, expected);
}

/// A raffle whose claim is missing still takes its own cleanup and close,
/// so a gap costs only that claim until it arrives.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_missing_claim_holds_back_nothing_else_of_its_raffle(pool: PgPool) {
    let missing = tx(3, 12, vec![claimed(22, 1, 1, 32)]);
    let rest = [
        tx(1, 10, vec![created("first")]),
        tx(2, 11, vec![claimed(20, 0, 1, 30)]),
        tx(4, 13, vec![cancelled()]),
        tx(5, 14, vec![reclaimed(RaffleState::Cancelled)]),
        tx(6, 15, vec![entries_closed(&[20, 22], &[30, 32])]),
        tx(7, 16, vec![closed()]),
    ];
    for recorded in record_all(&pool, &rest.iter().collect::<Vec<_>>()).await {
        assert_eq!((recorded.applied, recorded.deferred), (1, 0));
    }
    assert_eq!(raffles_at(&pool).await, [("cancelled".into(), 1, true)]);
    // The claim, late, is placed by the rebuild, as the history in order has
    // it.
    let recorded = record(&pool, &missing).await;
    assert_eq!(recorded.flagged, [pk(RAFFLE)]);
    settle(&pool).await;
    assert_eq!(raffles_at(&pool).await, [("cancelled".into(), 2, true)]);
    let settled = snapshot(&pool, false).await;
    clear(&pool).await;
    let mut whole: Vec<&Transaction> = rest.iter().collect();
    whole.insert(2, &missing);
    record_all(&pool, &whole).await;
    assert_eq!(snapshot(&pool, false).await, settled);
}

/// `(account kind, closed_slot)` of the entry accounts of the raffle titled
/// `title`.
async fn entry_closes(pool: &PgPool, title: &str) -> Vec<(String, Option<i64>)> {
    sqlx::query_as(
        "SELECT 'position', p.closed_slot FROM entry_positions p \
           JOIN raffles r ON r.id = p.raffle_id WHERE r.title = $1 \
         UNION ALL \
         SELECT 'receipt', t.closed_slot FROM entry_receipts t \
           JOIN raffles r ON r.id = t.raffle_id WHERE r.title = $1 \
         ORDER BY 1",
    )
    .bind(title)
    .fetch_all(pool)
    .await
    .unwrap()
}

/// The slot that closes one raffle and creates the next gives that slot's
/// cleanup to the raffle before: it closes that raffle's accounts, which
/// had to be closed before its close, and the new raffle, not cancelled
/// there, could close none. A claim of the new raffle in that slot stays
/// open, and the new raffle's own cleanup and close, later, count.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_reuse_slots_cleanup_leaves_the_new_raffles_own_to_count(pool: PgPool) {
    let before = [
        tx(1, 10, vec![created("first")]),
        tx(2, 11, vec![claimed(20, 0, 1, 30)]),
        tx(3, 12, vec![cancelled()]),
        tx(4, 13, vec![reclaimed(RaffleState::Cancelled)]),
    ];
    let slot = [
        tx(5, 25, vec![entries_closed(&[20], &[30])]),
        tx(6, 25, vec![closed()]),
        tx(7, 25, vec![created("second")]),
        tx(8, 25, vec![claimed(20, 0, 2, 30)]),
    ];
    let after = [
        tx(9, 27, vec![cancelled()]),
        tx(10, 28, vec![reclaimed(RaffleState::Cancelled)]),
        tx(11, 35, vec![entries_closed(&[20], &[30])]),
        tx(12, 36, vec![closed()]),
    ];
    let mut orders = Vec::new();
    for a in 0..4 {
        for b in 0..4 {
            for c in 0..4 {
                for d in 0..4 {
                    let order = [a, b, c, d];
                    if (0..4).all(|i| order.contains(&i)) {
                        orders.push(order);
                    }
                }
            }
        }
    }
    assert_eq!(orders.len(), 24);
    let mut expected = None;
    for order in orders {
        clear(&pool).await;
        record_all(&pool, &before.iter().collect::<Vec<_>>()).await;
        record_all(&pool, &order.map(|i| &slot[i])).await;
        settle(&pool).await;
        // The claim in the slot keeps that slot's close.
        assert_eq!(
            entry_closes(&pool, "first").await,
            [("position".into(), Some(25)), ("receipt".into(), Some(25))],
            "{order:?}"
        );
        assert_eq!(
            entry_closes(&pool, "second").await,
            [("position".into(), None), ("receipt".into(), None)],
            "{order:?}"
        );
        let recorded = record_all(&pool, &after.iter().collect::<Vec<_>>()).await;
        assert!(
            recorded.iter().all(|r| r.applied == 1 && r.deferred == 0),
            "{order:?}"
        );
        assert_eq!(
            entry_closes(&pool, "second").await,
            [("position".into(), Some(35)), ("receipt".into(), Some(35))],
            "{order:?}"
        );
        assert_eq!(
            raffles_at(&pool).await,
            [("cancelled".into(), 1, true), ("cancelled".into(), 2, true),],
            "{order:?}"
        );
        let rows = snapshot(&pool, false).await;
        raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
        assert_eq!(snapshot(&pool, false).await, rows, "{order:?}");
        match &expected {
            None => expected = Some(rows),
            Some(expected) => assert_eq!(&rows, expected, "{order:?}"),
        }
    }
}

/// Every order of `0..n`.
fn permutations(n: usize) -> Vec<Vec<usize>> {
    if n == 0 {
        return vec![Vec::new()];
    }
    let mut all = Vec::new();
    for rest in permutations(n - 1) {
        for at in 0..=rest.len() {
            let mut order = rest.clone();
            order.insert(at, n - 1);
            all.push(order);
        }
    }
    all
}

/// The slot that closes one raffle and creates the next can also end the
/// old one: it had to be cancelled or give its prize back before it could
/// close. Its cancel and prize events there are its own, in any order, so
/// the new raffle stays live and takes its claims.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_reuse_slots_end_of_the_old_raffle_is_its_own(pool: PgPool) {
    let cases = [
        (
            "no entries, its prize settled back",
            vec![tx(1, 10, vec![created("first")])],
            vec![
                tx(3, 25, vec![reclaimed(RaffleState::Settled)]),
                tx(4, 25, vec![closed()]),
                tx(5, 25, vec![created("second")]),
            ],
            [
                ("settled".to_owned(), 0, true),
                ("active".to_owned(), 3, false),
            ],
        ),
        (
            "cancelled, its prize back",
            vec![
                tx(1, 10, vec![created("first")]),
                tx(2, 11, vec![claimed(20, 0, 1, 30)]),
            ],
            vec![
                tx(3, 25, vec![cancelled()]),
                tx(4, 25, vec![reclaimed(RaffleState::Cancelled)]),
                tx(5, 25, vec![closed()]),
                tx(6, 25, vec![created("second")]),
            ],
            [
                ("cancelled".to_owned(), 1, true),
                ("active".to_owned(), 3, false),
            ],
        ),
    ];
    let claim = tx(9, 26, vec![claimed(21, 0, 3, 31)]);
    for (case, before, slot, placed) in cases {
        let mut expected = None;
        for order in permutations(slot.len()) {
            clear(&pool).await;
            record_all(&pool, &before.iter().collect::<Vec<_>>()).await;
            record_all(&pool, &order.iter().map(|&i| &slot[i]).collect::<Vec<_>>()).await;
            settle(&pool).await;
            let recorded = record(&pool, &claim).await;
            assert_eq!(
                (recorded.applied, recorded.deferred),
                (1, 0),
                "{case} {order:?}"
            );
            assert_eq!(raffles_at(&pool).await, placed, "{case} {order:?}");
            let rows = snapshot(&pool, false).await;
            raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
            assert_eq!(snapshot(&pool, false).await, rows, "{case} {order:?}");
            match &expected {
                None => expected = Some(rows),
                Some(expected) => assert_eq!(&rows, expected, "{case} {order:?}"),
            }
        }
    }
}

/// `(title, state, cancel_reason, cancelled_by, prize_out_amount, closed,
/// end_ambiguous)` of a raffle.
type End = (
    String,
    String,
    Option<String>,
    Option<String>,
    Option<i64>,
    bool,
    bool,
);

fn end(
    title: &str,
    state: &str,
    cancel: Option<(&str, u8)>,
    out: Option<i64>,
    closed: bool,
    guessed: bool,
) -> End {
    (
        title.into(),
        state.into(),
        cancel.map(|(reason, _)| reason.into()),
        cancel.map(|(_, by)| pk(by)),
        out,
        closed,
        guessed,
    )
}

/// `(title, nft, closed)` of each entry receipt, oldest raffle first.
async fn receipts(pool: &PgPool) -> Vec<(String, String, bool)> {
    sqlx::query_as(
        "SELECT r.title, t.nft, t.closed_slot IS NOT NULL \
           FROM entry_receipts t JOIN raffles r ON r.id = t.raffle_id \
          ORDER BY r.created_slot, r.created_signature, r.created_event_index, t.nft",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

/// Each rotation of `0..n`, in order and reversed: arrival orders enough to
/// put every transaction first and last, for a slot too long to permute.
fn rotations(n: usize) -> Vec<Vec<usize>> {
    (0..n)
        .flat_map(|k| {
            let rotated: Vec<usize> = (0..n).map(|i| (i + k) % n).collect();
            [rotated.clone(), rotated.into_iter().rev().collect()]
        })
        .collect()
}

/// `(title, wallet, closed)` of each entry position, oldest raffle first.
async fn positions(pool: &PgPool) -> Vec<(String, String, bool)> {
    sqlx::query_as(
        "SELECT r.title, p.wallet, p.closed_slot IS NOT NULL \
           FROM entry_positions p JOIN raffles r ON r.id = p.raffle_id \
          ORDER BY r.created_slot, r.created_signature, r.created_event_index, p.wallet",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

/// `(title, state, cancel_reason, cancelled_by, prize_out_amount, closed,
/// end_ambiguous)` of each raffle, oldest first.
async fn ends(pool: &PgPool) -> Vec<End> {
    sqlx::query_as(
        "SELECT title, state, cancel_reason, cancelled_by, prize_out_amount::bigint, \
                closed_signature IS NOT NULL, end_ambiguous \
           FROM raffles ORDER BY created_slot, created_signature, created_event_index",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

fn entered() -> Vec<Transaction> {
    vec![
        tx(1, 10, vec![created("first")]),
        tx(2, 11, vec![claimed(20, 0, 1, 30)]),
    ]
}

/// The old raffle, nobody entered.
fn unentered() -> Vec<Transaction> {
    vec![tx(1, 10, vec![created("first")])]
}

/// The old raffle, cancelled before the slot that reuses its address.
fn cancelled_before() -> Vec<Transaction> {
    vec![
        tx(1, 10, vec![created("first")]),
        tx(2, 20, vec![cancelled()]),
    ]
}

/// The old raffle, entered and drawing when the slot that reuses its
/// address begins.
fn drawing() -> Vec<Transaction> {
    [entered(), vec![tx(9, 12, vec![draw_requested(1)])]].concat()
}

fn second(mint: u8, amount: u64) -> Event {
    with_prize(created("second"), mint, amount)
}

fn returned(mint: u8, amount: u64) -> Event {
    with_prize(reclaimed(RaffleState::Cancelled), mint, amount)
}

fn other() -> Event {
    cancelled_because(CancelReason::Other)
}

/// Both raffles of the slot that reuses an address can end in it: the old
/// one before it closed, the new one after it was created. A transaction is
/// one raffle's, except the new raffle's create, which splits its own; what
/// a raffle cannot do in the slot that created it, the prize mint and amount
/// and that a raffle ends and closes once decide the rest, so the old
/// raffle's draw, cleanup, cancel and prize stay its own. Only transactions
/// none of it tells apart are a guess, dealt in signature order and marked
/// on both raffles. Every history is one the program can run (a raffle
/// returns its prize between its cancel and its close, and closes its entry
/// accounts before itself); in every case the transaction that would mislead
/// sorts first, and every order of arrival gives the same rows.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn both_raffles_ending_in_the_reuse_slot_keep_their_own_ends(pool: PgPool) {
    let cleaned = || vec![(String::from("first"), pk(20), true)];
    let cases = [
        (
            "the new raffle's cancel follows its create",
            unentered(),
            vec![
                tx(3, 25, vec![second(4, 2), other()]),
                tx(4, 25, vec![cancelled()]),
                tx(5, 25, vec![reclaimed(RaffleState::Cancelled), closed()]),
                tx(6, 25, vec![returned(4, 2)]),
            ],
            [
                end(
                    "first",
                    "cancelled",
                    Some(("prize_defect", 50)),
                    Some(1),
                    true,
                    false,
                ),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    Some(2),
                    false,
                    false,
                ),
            ],
            Vec::new(),
        ),
        (
            "one transaction ends the old raffle and starts the new one",
            unentered(),
            vec![tx(
                3,
                25,
                vec![
                    cancelled(),
                    reclaimed(RaffleState::Cancelled),
                    closed(),
                    second(3, 1),
                    other(),
                    returned(3, 1),
                ],
            )],
            [
                end(
                    "first",
                    "cancelled",
                    Some(("prize_defect", 50)),
                    Some(1),
                    true,
                    false,
                ),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    Some(1),
                    false,
                    false,
                ),
            ],
            Vec::new(),
        ),
        (
            "the old raffle's cancel precedes its close",
            unentered(),
            vec![
                tx(3, 25, vec![other(), returned(4, 2)]),
                tx(
                    4,
                    25,
                    vec![cancelled(), reclaimed(RaffleState::Cancelled), closed()],
                ),
                tx(5, 25, vec![second(4, 2)]),
            ],
            [
                end(
                    "first",
                    "cancelled",
                    Some(("prize_defect", 50)),
                    Some(1),
                    true,
                    false,
                ),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    Some(2),
                    false,
                    false,
                ),
            ],
            Vec::new(),
        ),
        (
            "a cancel goes with the prize of its transaction",
            unentered(),
            vec![
                tx(3, 25, vec![other(), returned(4, 2)]),
                tx(4, 25, vec![cancelled(), reclaimed(RaffleState::Cancelled)]),
                tx(5, 25, vec![closed()]),
                tx(6, 25, vec![second(4, 2)]),
            ],
            [
                end(
                    "first",
                    "cancelled",
                    Some(("prize_defect", 50)),
                    Some(1),
                    true,
                    false,
                ),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    Some(2),
                    false,
                    false,
                ),
            ],
            Vec::new(),
        ),
        (
            "nothing orders the two cancels",
            unentered(),
            vec![
                tx(3, 25, vec![other()]),
                tx(4, 25, vec![cancelled()]),
                tx(5, 25, vec![reclaimed(RaffleState::Cancelled), closed()]),
                tx(6, 25, vec![second(4, 2)]),
            ],
            [
                end(
                    "first",
                    "cancelled",
                    Some(("other", 51)),
                    Some(1),
                    true,
                    true,
                ),
                end(
                    "second",
                    "cancelled",
                    Some(("prize_defect", 50)),
                    None,
                    false,
                    true,
                ),
            ],
            Vec::new(),
        ),
        (
            "a raffle that settles takes no cancel",
            unentered(),
            vec![
                tx(3, 25, vec![other()]),
                tx(4, 25, vec![reclaimed(RaffleState::Settled), closed()]),
                tx(5, 25, vec![second(3, 1)]),
            ],
            [
                end("first", "settled", None, Some(1), true, false),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    None,
                    false,
                    false,
                ),
            ],
            Vec::new(),
        ),
        (
            "a raffle that settles takes no prize of its mint back",
            unentered(),
            vec![
                tx(3, 25, vec![other()]),
                tx(4, 25, vec![returned(3, 3)]),
                tx(5, 25, vec![reclaimed(RaffleState::Settled), closed()]),
                tx(6, 25, vec![second(3, 1)]),
            ],
            [
                end("first", "settled", None, Some(1), true, false),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    Some(3),
                    false,
                    false,
                ),
            ],
            Vec::new(),
        ),
        (
            "the amount tells two prizes of one mint apart",
            cancelled_before(),
            vec![
                tx(3, 25, vec![second(3, 2), other()]),
                tx(4, 25, vec![returned(3, 2)]),
                tx(5, 25, vec![reclaimed(RaffleState::Cancelled)]),
                tx(6, 25, vec![closed()]),
            ],
            [
                end(
                    "first",
                    "cancelled",
                    Some(("prize_defect", 50)),
                    Some(1),
                    true,
                    false,
                ),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    Some(2),
                    false,
                    false,
                ),
            ],
            Vec::new(),
        ),
        (
            "nothing orders two prizes of one mint going back",
            cancelled_before(),
            vec![
                tx(3, 25, vec![second(3, 1), other()]),
                tx(4, 25, vec![returned(3, 2)]),
                tx(5, 25, vec![reclaimed(RaffleState::Cancelled)]),
                tx(6, 25, vec![closed()]),
            ],
            [
                end(
                    "first",
                    "cancelled",
                    Some(("prize_defect", 50)),
                    Some(2),
                    true,
                    true,
                ),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    Some(1),
                    false,
                    true,
                ),
            ],
            Vec::new(),
        ),
        (
            "the new raffle's own close marks nothing of the old one's",
            drawing(),
            vec![
                tx(3, 25, vec![cancelled(), returned(4, 2), closed()]),
                tx(4, 25, vec![cancelled_because(CancelReason::DrawStuck)]),
                tx(
                    5,
                    25,
                    vec![
                        reclaimed(RaffleState::Cancelled),
                        entries_closed(&[20], &[30]),
                        closed(),
                    ],
                ),
                tx(6, 25, vec![second(4, 2)]),
            ],
            [
                end(
                    "first",
                    "cancelled",
                    Some(("draw_stuck", 51)),
                    Some(1),
                    true,
                    false,
                ),
                end(
                    "second",
                    "cancelled",
                    Some(("prize_defect", 50)),
                    Some(2),
                    true,
                    false,
                ),
            ],
            cleaned(),
        ),
        (
            "the old raffle's draw is its own",
            drawing(),
            vec![
                tx(3, 25, vec![winner_drawn(20, 0, 1)]),
                tx(4, 25, vec![prize_claimed(20)]),
                tx(5, 25, vec![entries_closed(&[20], &[30]), closed()]),
                tx(6, 25, vec![second(4, 2)]),
            ],
            [
                end("first", "settled", None, Some(1), true, false),
                end("second", "active", None, None, false, false),
            ],
            cleaned(),
        ),
        (
            "the old raffle's cleanup before its close is its own",
            entered(),
            vec![
                tx(3, 25, vec![second(4, 2)]),
                tx(
                    4,
                    25,
                    vec![
                        cancelled(),
                        reclaimed(RaffleState::Cancelled),
                        entries_closed(&[20], &[30]),
                        closed(),
                    ],
                ),
                tx(5, 25, vec![claimed(21, 0, 1, 31)]),
            ],
            [
                end(
                    "first",
                    "cancelled",
                    Some(("prize_defect", 50)),
                    Some(1),
                    true,
                    false,
                ),
                end("second", "active", None, None, false, false),
            ],
            vec![
                ("first".into(), pk(20), true),
                ("second".into(), pk(21), false),
            ],
        ),
    ];
    for (case, before, slot, want, held) in cases {
        let mut expected = None;
        for order in permutations(slot.len()) {
            clear(&pool).await;
            record_all(&pool, &before.iter().collect::<Vec<_>>()).await;
            record_all(&pool, &order.iter().map(|&i| &slot[i]).collect::<Vec<_>>()).await;
            settle(&pool).await;
            assert_eq!(ends(&pool).await, want, "{case} {order:?}");
            assert_eq!(positions(&pool).await, held, "{case} {order:?}");
            let rows = snapshot(&pool, false).await;
            raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
            assert_eq!(snapshot(&pool, false).await, rows, "{case} {order:?}");
            match &expected {
                None => expected = Some(rows),
                Some(expected) => assert_eq!(&rows, expected, "{case} {order:?}"),
            }
        }
    }
}

/// A close read late, at its place in a transaction of the slot that reused
/// its address, shows which raffle that transaction was. The writer leaves it
/// to the rebuild, which places the slot again: the guess the first reading
/// left is gone, as if the transaction had been read whole.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_close_read_late_in_the_reuse_slot_places_the_slot_again(pool: PgPool) {
    let slot = |closes: bool| {
        let fifth = if closes {
            vec![reclaimed(RaffleState::Cancelled), closed()]
        } else {
            vec![reclaimed(RaffleState::Cancelled)]
        };
        vec![
            tx(3, 25, vec![second(3, 1), other()]),
            tx(4, 25, vec![returned(3, 2)]),
            tx(5, 25, fifth),
        ]
    };
    let before = cancelled_before();
    record_all(&pool, &before.iter().collect::<Vec<_>>()).await;
    record_all(&pool, &slot(false).iter().collect::<Vec<_>>()).await;
    settle(&pool).await;
    assert_eq!(
        ends(&pool).await,
        [
            end(
                "first",
                "cancelled",
                Some(("prize_defect", 50)),
                Some(2),
                false,
                true
            ),
            end(
                "second",
                "cancelled",
                Some(("other", 51)),
                Some(1),
                false,
                true
            ),
        ]
    );

    let recorded = record(&pool, &slot(true)[2]).await;
    assert_eq!(
        (recorded.inserted, recorded.applied, recorded.deferred),
        (1, 0, 1)
    );
    settle(&pool).await;
    let placed = [
        end(
            "first",
            "cancelled",
            Some(("prize_defect", 50)),
            Some(1),
            true,
            false,
        ),
        end(
            "second",
            "cancelled",
            Some(("other", 51)),
            Some(2),
            false,
            false,
        ),
    ];
    assert_eq!(ends(&pool).await, placed);
    let rows = snapshot(&pool, false).await;

    clear(&pool).await;
    record_all(&pool, &before.iter().collect::<Vec<_>>()).await;
    record_all(&pool, &slot(true).iter().collect::<Vec<_>>()).await;
    settle(&pool).await;
    assert_eq!(snapshot(&pool, false).await, rows);
}

/// A raffle can be cancelled in the slot that created it, give its prize
/// back and close, and its address take a third raffle in that slot. The
/// slot is placed between its last two raffles only, so all three are
/// marked, in every order of arrival, and the newest does not end there: a
/// claim of its in a later slot still counts. Which raffle was created last
/// the signatures do not say, so that claim goes to the newest by
/// signature, marked like the rest.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn an_address_reused_twice_in_a_slot_marks_all_its_raffles(pool: PgPool) {
    let third = || with_prize(created("third"), 5, 1);
    let cases = [
        (
            "each create in the transaction that closes the raffle before",
            "third",
            vec![
                tx(
                    3,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(4, 25, vec![other(), returned(4, 2), closed(), third()]),
            ],
        ),
        (
            "the later create sorts first",
            "second",
            vec![
                tx(
                    4,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(3, 25, vec![other(), returned(4, 2), closed(), third()]),
            ],
        ),
        (
            "every cancel in a transaction of its own",
            "third",
            vec![
                tx(3, 25, vec![other()]),
                tx(
                    4,
                    25,
                    vec![reclaimed(RaffleState::Cancelled), closed(), second(4, 2)],
                ),
                tx(5, 25, vec![other(), returned(4, 2)]),
                tx(6, 25, vec![closed(), third()]),
            ],
        ),
    ];
    let marked = |all: Vec<End>| {
        let mut marked: Vec<(String, bool)> = all.into_iter().map(|e| (e.0, e.6)).collect();
        marked.sort();
        marked
    };
    let all = [
        ("first".to_owned(), true),
        ("second".to_owned(), true),
        ("third".to_owned(), true),
    ];
    for (case, holder, slot) in cases {
        let mut expected = None;
        for order in permutations(slot.len()) {
            clear(&pool).await;
            record_all(&pool, &unentered().iter().collect::<Vec<_>>()).await;
            record_all(&pool, &order.iter().map(|&i| &slot[i]).collect::<Vec<_>>()).await;
            settle(&pool).await;
            assert_eq!(marked(ends(&pool).await), all, "{case} {order:?}");
            let later = record(&pool, &tx(9, 26, vec![claimed(21, 0, 1, 31)])).await;
            assert_eq!((later.applied, later.deferred), (1, 0), "{case} {order:?}");
            assert_eq!(
                positions(&pool).await,
                [(holder.into(), pk(21), false)],
                "{case} {order:?}"
            );
            let rows = snapshot(&pool, false).await;
            raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
            assert_eq!(snapshot(&pool, false).await, rows, "{case} {order:?}");
            match &expected {
                None => expected = Some(rows),
                Some(expected) => assert_eq!(&rows, expected, "{case} {order:?}"),
            }
        }
    }
}

/// In a slot that reused its address twice, where every raffle closed, the
/// two the slot is placed between are still the slot's own: a claim there
/// at a start the newest's claim takes is the raffle before's, not shut out
/// as if that raffle had closed in an earlier slot.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_claim_in_a_slot_that_reused_its_address_twice_is_its_own_raffles(pool: PgPool) {
    let slot = [
        tx(
            3,
            25,
            vec![
                other(),
                reclaimed(RaffleState::Cancelled),
                closed(),
                second(4, 2),
            ],
        ),
        tx(4, 25, vec![claimed(22, 0, 1, 32)]),
        tx(
            5,
            25,
            vec![
                other(),
                entries_closed(&[22], &[32]),
                returned(4, 2),
                closed(),
                with_prize(created("third"), 5, 1),
                claimed(21, 0, 1, 31),
            ],
        ),
        tx(
            6,
            25,
            vec![
                other(),
                returned(5, 1),
                entries_closed(&[21], &[31]),
                closed(),
            ],
        ),
    ];
    let mut expected = None;
    for order in permutations(slot.len()) {
        clear(&pool).await;
        record_all(&pool, &unentered().iter().collect::<Vec<_>>()).await;
        record_all(&pool, &order.iter().map(|&i| &slot[i]).collect::<Vec<_>>()).await;
        settle(&pool).await;
        assert_eq!(
            positions(&pool).await,
            [
                ("second".into(), pk(22), true),
                ("third".into(), pk(21), true),
            ],
            "{order:?}"
        );
        let rows = snapshot(&pool, false).await;
        raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
        assert_eq!(snapshot(&pool, false).await, rows, "{order:?}");
        match &expected {
            None => expected = Some(rows),
            Some(expected) => assert_eq!(&rows, expected, "{order:?}"),
        }
    }
}

/// The newest raffle of a slot that reused its address twice ends there
/// only when the slot holds a close for every raffle that lived in it: then
/// it takes the slot's last cancel, prize going back and close, and a later
/// raffle's events are that raffle's own, a close in a transaction of its
/// own or a prize either could have escrowed included, and nothing of it is
/// a guess. Otherwise the newest is kept open, and a raffle created after it
/// is marked too, since it may have ended before; with no close in that
/// later slot, it did, and takes nothing of it.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_raffle_after_a_slot_that_reused_its_address_twice_takes_its_own_events(pool: PgPool) {
    let third = || with_prize(created("third"), 5, 1);
    let crowded = |third_closes: bool| {
        let mut third_ends = vec![other(), returned(5, 1)];
        if third_closes {
            third_ends.push(closed());
        }
        vec![
            tx(
                3,
                25,
                vec![
                    other(),
                    reclaimed(RaffleState::Cancelled),
                    closed(),
                    second(4, 2),
                ],
            ),
            tx(4, 25, vec![other(), returned(4, 2), closed(), third()]),
            tx(5, 25, third_ends),
        ]
    };
    let fourth = |mint| with_prize(created("fourth"), mint, 1);
    let ended = end(
        "third",
        "cancelled",
        Some(("other", 51)),
        Some(1),
        true,
        true,
    );
    let kept = end("third", "active", None, None, false, true);
    let cancelled = |marked| {
        end(
            "fourth",
            "cancelled",
            Some(("other", 51)),
            None,
            false,
            marked,
        )
    };
    let closed_fourth = end(
        "fourth",
        "cancelled",
        Some(("other", 51)),
        Some(1),
        true,
        false,
    );
    let cases = [
        (
            "every raffle closes, then a cancel alone",
            true,
            vec![tx(6, 30, vec![fourth(6)]), tx(7, 30, vec![other()])],
            vec![ended.clone(), cancelled(false)],
        ),
        (
            "every raffle closes, then a cancel, a prize either could hold and a close",
            true,
            vec![
                tx(6, 30, vec![fourth(5)]),
                tx(7, 30, vec![other(), returned(5, 1), closed()]),
            ],
            vec![ended.clone(), closed_fourth.clone()],
        ),
        (
            "every raffle closes, then a close in a transaction of its own",
            true,
            vec![
                tx(6, 30, vec![fourth(5)]),
                tx(7, 30, vec![other(), returned(5, 1)]),
                tx(8, 30, vec![closed()]),
            ],
            vec![ended.clone(), closed_fourth.clone()],
        ),
        (
            "every raffle closes, then the next slot reuses the address too",
            true,
            vec![
                tx(6, 30, vec![fourth(6)]),
                tx(
                    7,
                    30,
                    vec![
                        other(),
                        returned(6, 1),
                        closed(),
                        with_prize(created("fifth"), 7, 1),
                    ],
                ),
                tx(8, 30, vec![other(), returned(7, 1), closed()]),
                tx(9, 35, vec![with_prize(created("sixth"), 7, 1)]),
                tx(10, 35, vec![other(), returned(7, 1), closed()]),
            ],
            vec![
                ended.clone(),
                closed_fourth.clone(),
                end(
                    "fifth",
                    "cancelled",
                    Some(("other", 51)),
                    Some(1),
                    true,
                    false,
                ),
                end(
                    "sixth",
                    "cancelled",
                    Some(("other", 51)),
                    Some(1),
                    true,
                    false,
                ),
            ],
        ),
        (
            "the newest outlives the slot, and the next slot holds no close",
            false,
            vec![tx(6, 30, vec![fourth(6)]), tx(7, 30, vec![other()])],
            vec![kept, cancelled(true)],
        ),
    ];
    for (case, third_closes, later, want) in cases {
        let crowded = crowded(third_closes);
        // Every order of each slot; a longer tail in order and reversed.
        let later_orders = if later.len() <= 3 {
            permutations(later.len())
        } else {
            vec![(0..later.len()).collect(), (0..later.len()).rev().collect()]
        };
        let mut expected = None;
        for order in permutations(crowded.len()) {
            for later_order in &later_orders {
                clear(&pool).await;
                record_all(&pool, &unentered().iter().collect::<Vec<_>>()).await;
                record_all(
                    &pool,
                    &order.iter().map(|&i| &crowded[i]).collect::<Vec<_>>(),
                )
                .await;
                record_all(
                    &pool,
                    &later_order.iter().map(|&i| &later[i]).collect::<Vec<_>>(),
                )
                .await;
                settle(&pool).await;
                let ends = ends(&pool).await;
                let marked: Vec<bool> = ends[..2].iter().map(|e| e.6).collect();
                assert_eq!(marked, [true, true], "{case} {order:?} {later_order:?}");
                assert_eq!(ends[2..], want[..], "{case} {order:?} {later_order:?}");
                let rows = snapshot(&pool, false).await;
                raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
                assert_eq!(
                    snapshot(&pool, false).await,
                    rows,
                    "{case} {order:?} {later_order:?}"
                );
                match &expected {
                    None => expected = Some(rows),
                    Some(expected) => {
                        assert_eq!(&rows, expected, "{case} {order:?} {later_order:?}")
                    }
                }
            }
        }
    }
}

/// After a slot that reused its address twice and closed every raffle that
/// lived in it, a claim that arrives before its raffle's create is no
/// raffle's yet: the newest of that slot closed there, so it waits for the
/// create instead of landing on it.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_claim_after_a_slot_that_closed_every_raffle_waits_for_its_create(pool: PgPool) {
    let crowded = [
        tx(
            3,
            25,
            vec![
                other(),
                reclaimed(RaffleState::Cancelled),
                closed(),
                second(4, 2),
            ],
        ),
        tx(
            4,
            25,
            vec![
                other(),
                returned(4, 2),
                closed(),
                with_prize(created("third"), 5, 1),
            ],
        ),
        tx(5, 25, vec![other(), returned(5, 1), closed()]),
    ];
    record_all(&pool, &unentered().iter().collect::<Vec<_>>()).await;
    record_all(&pool, &crowded.iter().collect::<Vec<_>>()).await;
    settle(&pool).await;

    let claim = record(&pool, &tx(6, 30, vec![claimed(21, 0, 1, 31)])).await;
    assert_eq!((claim.applied, claim.deferred), (0, 1));
    assert_eq!(positions(&pool).await, []);

    record(&pool, &tx(7, 30, vec![created("fourth")])).await;
    settle(&pool).await;
    assert_eq!(positions(&pool).await, [("fourth".into(), pk(21), false)]);
    let rows = snapshot(&pool, false).await;
    raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
    assert_eq!(snapshot(&pool, false).await, rows);
}

/// The claims and the closes of entry accounts in the slot that reused an
/// address go by their entries. A raffle's claims follow one another from
/// its total as the slot began, the new raffle's from 0; the raffle before
/// closed there, so what a claim of its opened is closed there too. A close
/// of entry accounts closes the accounts of the raffle that opened them,
/// and only a cancelled raffle closes any, so a cleanup the old raffle made
/// there makes the one claim that opened what it closes the old raffle's.
/// A claim either raffle could have made is the new raffle's, marked on
/// both, and a cleanup of its accounts goes with it. Every order of arrival
/// gives the same rows.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_reuse_slots_entries_go_by_their_ranges_and_accounts(pool: PgPool) {
    let entered_five = || {
        vec![
            tx(1, 10, vec![created("first")]),
            tx(2, 11, vec![claimed(20, 0, 5, 30)]),
        ]
    };
    let first = |guessed| {
        end(
            "first",
            "cancelled",
            Some(("other", 51)),
            Some(1),
            true,
            guessed,
        )
    };
    let cases = [
        (
            "the old raffle's claim continues its entries",
            entered_five(),
            vec![
                tx(3, 25, vec![claimed(22, 5, 1, 32)]),
                tx(
                    4,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        entries_closed(&[20, 22], &[30, 32]),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(5, 25, vec![claimed(21, 0, 1, 31)]),
            ],
            vec![
                first(false),
                end("second", "active", None, None, false, false),
            ],
            vec![
                ("first".into(), pk(20), true),
                ("first".into(), pk(22), true),
                ("second".into(), pk(21), false),
            ],
        ),
        (
            "a cleanup before the new raffle's create closes what the old raffle opened there",
            unentered(),
            vec![
                tx(3, 25, vec![claimed(22, 0, 1, 32)]),
                tx(
                    4,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        entries_closed(&[22], &[32]),
                        closed(),
                        second(4, 2),
                    ],
                ),
            ],
            vec![
                first(false),
                end("second", "active", None, None, false, false),
            ],
            vec![("first".into(), pk(22), true)],
        ),
        (
            "nothing tells the two raffles' claims apart, and the cleanup follows its claim",
            unentered(),
            vec![
                tx(3, 25, vec![claimed(22, 0, 1, 32)]),
                tx(
                    4,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(5, 25, vec![entries_closed(&[22], &[32])]),
                tx(6, 25, vec![other()]),
            ],
            vec![
                first(true),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    None,
                    false,
                    true,
                ),
            ],
            vec![("second".into(), pk(22), true)],
        ),
        (
            "a claim the old raffle never closed is the new raffle's",
            unentered(),
            vec![
                tx(3, 25, vec![claimed(21, 0, 1, 31)]),
                tx(
                    4,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        closed(),
                        second(4, 2),
                    ],
                ),
            ],
            vec![
                first(false),
                end("second", "active", None, None, false, false),
            ],
            vec![("second".into(), pk(21), false)],
        ),
        (
            "two closes of the same entry accounts are one of each raffle's",
            entered(),
            vec![
                tx(3, 25, vec![other()]),
                tx(4, 25, vec![entries_closed(&[20], &[30])]),
                tx(
                    5,
                    25,
                    vec![
                        reclaimed(RaffleState::Cancelled),
                        closed(),
                        second(4, 2),
                        claimed(20, 0, 1, 30),
                        other(),
                    ],
                ),
                tx(6, 25, vec![entries_closed(&[20], &[30])]),
            ],
            vec![
                first(true),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    None,
                    false,
                    true,
                ),
            ],
            vec![
                ("first".into(), pk(20), true),
                ("second".into(), pk(20), true),
            ],
        ),
        (
            "a close of entry accounts the new raffle could not make",
            entered(),
            vec![
                tx(3, 25, vec![other()]),
                tx(4, 25, vec![entries_closed(&[20], &[30])]),
                tx(
                    5,
                    25,
                    vec![reclaimed(RaffleState::Cancelled), closed(), second(4, 2)],
                ),
                tx(6, 25, vec![claimed(20, 0, 1, 30)]),
            ],
            vec![
                first(false),
                end("second", "active", None, None, false, false),
            ],
            vec![
                ("first".into(), pk(20), true),
                ("second".into(), pk(20), false),
            ],
        ),
        (
            "a close of entry accounts the new raffle never opened",
            entered(),
            vec![
                tx(3, 25, vec![other()]),
                tx(4, 25, vec![entries_closed(&[20], &[30])]),
                tx(
                    5,
                    25,
                    vec![
                        reclaimed(RaffleState::Cancelled),
                        closed(),
                        second(4, 2),
                        other(),
                    ],
                ),
            ],
            vec![
                first(false),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    None,
                    false,
                    false,
                ),
            ],
            vec![("first".into(), pk(20), true)],
        ),
        (
            "a claim at a start the new raffle has taken is the old raffle's",
            unentered(),
            vec![
                tx(3, 25, vec![claimed(22, 0, 1, 32)]),
                tx(
                    4,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        entries_closed(&[22], &[32]),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(5, 25, vec![claimed(21, 0, 1, 31)]),
            ],
            vec![
                first(false),
                end("second", "active", None, None, false, false),
            ],
            vec![
                ("first".into(), pk(22), true),
                ("second".into(), pk(21), false),
            ],
        ),
        (
            "a claim in the new raffle's create keeps its start from the other",
            unentered(),
            vec![
                tx(
                    3,
                    25,
                    vec![
                        claimed(22, 0, 1, 32),
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        entries_closed(&[22], &[32]),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(5, 25, vec![claimed(21, 0, 1, 31)]),
                tx(6, 25, vec![other(), entries_closed(&[21], &[31])]),
            ],
            vec![
                first(false),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    None,
                    false,
                    false,
                ),
            ],
            vec![
                ("first".into(), pk(22), true),
                ("second".into(), pk(21), true),
            ],
        ),
        (
            "a claim only the new raffle's cleanup closes is the new raffle's",
            unentered(),
            vec![
                tx(3, 25, vec![claimed(22, 0, 1, 32)]),
                tx(
                    4,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        entries_closed(&[22], &[32]),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(5, 25, vec![claimed(21, 0, 1, 31)]),
                tx(6, 25, vec![other(), entries_closed(&[21], &[31])]),
            ],
            vec![
                first(false),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    None,
                    false,
                    false,
                ),
            ],
            vec![
                ("first".into(), pk(22), true),
                ("second".into(), pk(21), true),
            ],
        ),
        (
            "a claim beside the new raffle's cancel keeps its start from the other",
            unentered(),
            vec![
                tx(3, 25, vec![claimed(22, 0, 1, 32)]),
                tx(4, 25, vec![entries_closed(&[22], &[32])]),
                tx(
                    5,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(6, 25, vec![claimed(21, 0, 1, 31), other()]),
                tx(7, 25, vec![entries_closed(&[21], &[31])]),
            ],
            vec![
                first(false),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    None,
                    false,
                    false,
                ),
            ],
            vec![
                ("first".into(), pk(22), true),
                ("second".into(), pk(21), true),
            ],
        ),
        (
            "a claim the new raffle's claims cannot reach is the old raffle's",
            unentered(),
            vec![
                tx(3, 25, vec![claimed(22, 0, 1, 32)]),
                tx(4, 25, vec![claimed(23, 1, 1, 33)]),
                tx(
                    5,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        entries_closed(&[22, 23], &[32, 33]),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(6, 25, vec![claimed(21, 0, 2, 31)]),
            ],
            vec![
                first(false),
                end("second", "active", None, None, false, false),
            ],
            vec![
                ("first".into(), pk(22), true),
                ("first".into(), pk(23), true),
                ("second".into(), pk(21), false),
            ],
        ),
        (
            "accounts the old raffle closed before the slot are not its own there",
            [
                entered(),
                vec![
                    tx(3, 20, vec![other()]),
                    tx(4, 24, vec![entries_closed(&[20], &[30])]),
                ],
            ]
            .concat(),
            vec![
                tx(
                    5,
                    25,
                    vec![reclaimed(RaffleState::Cancelled), closed(), second(4, 2)],
                ),
                tx(6, 25, vec![claimed(20, 0, 1, 30)]),
                tx(7, 25, vec![other()]),
                tx(8, 25, vec![entries_closed(&[20], &[30])]),
            ],
            vec![
                first(false),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    None,
                    false,
                    false,
                ),
            ],
            vec![
                ("first".into(), pk(20), true),
                ("second".into(), pk(20), true),
            ],
        ),
        (
            "the new raffle's own close of entry accounts",
            entered(),
            vec![
                tx(
                    3,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        entries_closed(&[20], &[30]),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(4, 25, vec![claimed(21, 0, 1, 31)]),
                tx(5, 25, vec![other()]),
                tx(6, 25, vec![entries_closed(&[21], &[31])]),
            ],
            vec![
                first(false),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    None,
                    false,
                    false,
                ),
            ],
            vec![
                ("first".into(), pk(20), true),
                ("second".into(), pk(21), true),
            ],
        ),
    ];
    for (case, before, slot, want, held) in cases {
        let mut expected = None;
        for order in permutations(slot.len()) {
            clear(&pool).await;
            record_all(&pool, &before.iter().collect::<Vec<_>>()).await;
            record_all(&pool, &order.iter().map(|&i| &slot[i]).collect::<Vec<_>>()).await;
            settle(&pool).await;
            assert_eq!(ends(&pool).await, want, "{case} {order:?}");
            assert_eq!(positions(&pool).await, held, "{case} {order:?}");
            // Every claim here enters wallet n with NFT n + 10, and every
            // cleanup closes both: each receipt is where its position is.
            let mut by_wallet: Vec<_> = receipts(&pool)
                .await
                .into_iter()
                .map(|(title, nft, closed)| {
                    let wallet = (20..30)
                        .find(|&w| pk(w + 10) == nft)
                        .expect("an NFT n + 10");
                    (title, pk(wallet), closed)
                })
                .collect();
            let mut want_held = held.clone();
            by_wallet.sort();
            want_held.sort();
            assert_eq!(by_wallet, want_held, "{case} {order:?}");
            let rows = snapshot(&pool, false).await;
            raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
            assert_eq!(snapshot(&pool, false).await, rows, "{case} {order:?}");
            match &expected {
                None => expected = Some(rows),
                Some(expected) => assert_eq!(&rows, expected, "{case} {order:?}"),
            }
        }
    }
}

/// A guess that would leave another claim of the slot that reused the
/// address to neither raffle goes the other way: the new raffle's second
/// claim follows on only from its first, so the claim at that start is the
/// old raffle's, and both raffles keep a continuous run of ranges.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_guess_that_leaves_a_claim_to_neither_raffle_goes_the_other_way(pool: PgPool) {
    let slot = [
        tx(3, 25, vec![claimed(22, 0, 2, 32)]),
        tx(
            4,
            25,
            vec![
                other(),
                reclaimed(RaffleState::Cancelled),
                entries_closed(&[22], &[32]),
                closed(),
                second(4, 2),
            ],
        ),
        // The same wallet and NFT again, now the new raffle's: the old
        // raffle's claim above or this one could each be the new raffle's
        // first, but only this one is followed by the claim at 1.
        tx(6, 25, vec![claimed(22, 0, 1, 32)]),
        tx(7, 25, vec![claimed(21, 1, 1, 31)]),
    ];
    for order in permutations(slot.len()) {
        clear(&pool).await;
        record_all(&pool, &unentered().iter().collect::<Vec<_>>()).await;
        record_all(&pool, &order.iter().map(|&i| &slot[i]).collect::<Vec<_>>()).await;
        settle(&pool).await;
        let ranges: Vec<(String, i64, i16)> = sqlx::query_as(
            "SELECT r.title, g.range_start, g.range_count \
               FROM entry_ranges g JOIN raffles r ON r.id = g.raffle_id \
              ORDER BY r.created_slot, r.created_signature, g.range_start",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            ranges,
            [
                ("first".into(), 0, 2),
                ("second".into(), 0, 1),
                ("second".into(), 1, 1),
            ],
            "{order:?}"
        );
        assert_eq!(
            ends(&pool).await,
            [
                end(
                    "first",
                    "cancelled",
                    Some(("other", 51)),
                    Some(1),
                    true,
                    true
                ),
                end("second", "active", None, None, false, true),
            ],
            "{order:?}"
        );
        let rows = snapshot(&pool, false).await;
        raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
        assert_eq!(snapshot(&pool, false).await, rows, "{order:?}");
    }
}

/// The claims of one transaction are one raffle's: two in one transaction
/// either raffle could have made go together, so the claims of the other
/// transactions keep a continuous run of their own, and each cleanup goes
/// with the claims whose accounts it closes.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_claims_of_one_transaction_in_the_reuse_slot_are_one_raffles(pool: PgPool) {
    let slot = [
        tx(3, 25, vec![claimed(21, 0, 1, 31)]),
        tx(
            4,
            25,
            vec![
                other(),
                reclaimed(RaffleState::Cancelled),
                closed(),
                second(4, 2),
            ],
        ),
        tx(5, 25, vec![claimed(22, 0, 1, 32), claimed(23, 1, 1, 33)]),
        tx(6, 25, vec![claimed(24, 1, 1, 34)]),
        tx(7, 25, vec![entries_closed(&[21, 24], &[31, 34])]),
        tx(8, 25, vec![entries_closed(&[22, 23], &[32, 33])]),
        tx(9, 25, vec![other()]),
    ];
    let mut expected = None;
    for order in rotations(slot.len()) {
        clear(&pool).await;
        record_all(&pool, &unentered().iter().collect::<Vec<_>>()).await;
        record_all(&pool, &order.iter().map(|&i| &slot[i]).collect::<Vec<_>>()).await;
        settle(&pool).await;
        let held = positions(&pool).await;
        let of = |wallet: u8| {
            held.iter()
                .find(|(_, held, _)| *held == pk(wallet))
                .map(|(title, _, closed)| (title.clone(), *closed))
        };
        assert_eq!(of(22), of(23), "{order:?}");
        assert_eq!(of(21), of(24), "{order:?}");
        assert_ne!(of(21), of(22), "{order:?}");
        assert_eq!(held.len(), 4, "{order:?}");
        assert!(held.iter().all(|(_, _, closed)| *closed), "{order:?}");
        // Each receipt is closed on the raffle its claim went to.
        let receipts = receipts(&pool).await;
        assert_eq!(receipts.len(), 4, "{order:?}");
        for (nft, wallet) in [(31, 21), (32, 22), (33, 23), (34, 24)] {
            let receipt = receipts
                .iter()
                .find(|(_, held, _)| *held == pk(nft))
                .map(|(title, _, closed)| (title.clone(), *closed));
            assert_eq!(receipt, of(wallet), "{nft} {order:?}");
        }
        let ranges: Vec<(String, i64, i16)> = sqlx::query_as(
            "SELECT r.title, g.range_start, g.range_count \
               FROM entry_ranges g JOIN raffles r ON r.id = g.raffle_id \
              ORDER BY r.created_slot, r.created_signature, g.range_start",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            ranges,
            [
                ("first".into(), 0, 1),
                ("first".into(), 1, 1),
                ("second".into(), 0, 1),
                ("second".into(), 1, 1),
            ],
            "{order:?}"
        );
        assert_eq!(
            ends(&pool).await,
            [
                end(
                    "first",
                    "cancelled",
                    Some(("other", 51)),
                    Some(1),
                    true,
                    true
                ),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    None,
                    false,
                    true
                ),
            ],
            "{order:?}"
        );
        let rows = snapshot(&pool, false).await;
        raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
        assert_eq!(snapshot(&pool, false).await, rows, "{order:?}");
        match &expected {
            None => expected = Some(rows),
            Some(expected) => assert_eq!(&rows, expected, "{order:?}"),
        }
    }
}

/// A raffle closes only entry accounts it opened: the old raffle's still
/// open as the slot began, or one a claim of its opened here. So the claims
/// of one transaction that could have opened an account its cleanup closed
/// are its, an account closed twice was opened by each raffle, and a guess
/// that would leave such an account to no claim of the raffle that closed it
/// goes the other way.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_cleanup_needs_its_raffle_to_have_opened_what_it_closes(pool: PgPool) {
    let ended = |guessed| {
        end(
            "first",
            "cancelled",
            Some(("other", 51)),
            Some(1),
            true,
            guessed,
        )
    };
    let cancelled = end(
        "second",
        "cancelled",
        Some(("other", 51)),
        None,
        false,
        true,
    );
    let cases = [
        (
            "the old raffle's cleanup closes a position two claims of one transaction opened",
            unentered(),
            vec![
                tx(3, 25, vec![claimed(22, 0, 1, 32), claimed(22, 1, 1, 33)]),
                tx(
                    4,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        entries_closed(&[22], &[]),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(5, 25, vec![entries_closed(&[], &[32, 33])]),
                // The new raffle cancelled too, so either could have closed
                // the receipts.
                tx(6, 25, vec![other()]),
            ],
            vec![
                ended(false),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    None,
                    false,
                    false,
                ),
            ],
            vec![("first".to_string(), pk(22), true)],
            vec![
                ("first".to_string(), pk(32), true),
                ("first".into(), pk(33), true),
            ],
        ),
        (
            // The first claim sorts first: guessed the new raffle's, it would
            // leave the position the old raffle closed to the new one.
            "a guess that leaves the old raffle's closed position to no claim of its",
            unentered(),
            vec![
                tx(3, 25, vec![claimed(21, 0, 1, 31)]),
                tx(
                    4,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        entries_closed(&[22], &[]),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(5, 25, vec![claimed(22, 1, 1, 32)]),
                tx(6, 25, vec![claimed(22, 2, 1, 33)]),
                tx(7, 25, vec![entries_closed(&[21], &[31])]),
                tx(8, 25, vec![entries_closed(&[], &[32, 33])]),
                tx(9, 25, vec![other()]),
            ],
            vec![ended(true), cancelled.clone()],
            vec![
                ("first".to_string(), pk(21), true),
                ("first".into(), pk(22), true),
            ],
            vec![
                ("first".to_string(), pk(31), true),
                ("first".into(), pk(32), true),
                ("first".into(), pk(33), true),
            ],
        ),
        (
            "a position closed twice was opened by each raffle",
            entered(),
            vec![
                tx(
                    3,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(4, 25, vec![claimed(22, 0, 1, 32)]),
                tx(5, 25, vec![claimed(22, 1, 1, 33)]),
                tx(6, 25, vec![entries_closed(&[22], &[])]),
                tx(7, 25, vec![entries_closed(&[22], &[])]),
                tx(8, 25, vec![entries_closed(&[20], &[30])]),
                tx(9, 25, vec![entries_closed(&[], &[33])]),
                tx(10, 25, vec![other()]),
            ],
            vec![ended(true), cancelled.clone()],
            vec![
                ("first".to_string(), pk(20), true),
                ("first".into(), pk(22), true),
                ("second".into(), pk(22), true),
            ],
            vec![
                ("first".to_string(), pk(30), true),
                ("first".into(), pk(33), true),
                ("second".into(), pk(32), false),
            ],
        ),
    ];
    for (case, before, slot, want, held, kept) in cases {
        let mut expected = None;
        for order in rotations(slot.len()) {
            clear(&pool).await;
            record_all(&pool, &before.iter().collect::<Vec<_>>()).await;
            record_all(&pool, &order.iter().map(|&i| &slot[i]).collect::<Vec<_>>()).await;
            settle(&pool).await;
            assert_eq!(ends(&pool).await, want, "{case} {order:?}");
            assert_eq!(positions(&pool).await, held, "{case} {order:?}");
            assert_eq!(receipts(&pool).await, kept, "{case} {order:?}");
            let rows = snapshot(&pool, false).await;
            raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
            assert_eq!(snapshot(&pool, false).await, rows, "{case} {order:?}");
            match &expected {
                None => expected = Some(rows),
                Some(expected) => assert_eq!(&rows, expected, "{case} {order:?}"),
            }
        }
    }
}

/// A raffle has one range at each start. A guess that would give a raffle
/// two is not taken, and two that the log itself leaves, because it is
/// missing an event, mark both raffles rather than pass as sure.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn two_ranges_of_one_raffle_at_one_start_are_never_unmarked(pool: PgPool) {
    let cases = [
        (
            // Signature order guesses the old raffle's claim at 0 first:
            // taken for the new raffle, it would leave the old raffle two
            // claims at 1.
            "a guess that would give a raffle two ranges at one start",
            vec![
                tx(
                    3,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        entries_closed(&[23], &[32, 34]),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(4, 25, vec![entries_closed(&[22], &[])]),
                tx(5, 25, vec![claimed(23, 0, 1, 34)]),
                tx(6, 25, vec![claimed(23, 1, 1, 32)]),
                tx(7, 25, vec![other()]),
                tx(8, 25, vec![claimed(22, 1, 1, 34)]),
                tx(9, 25, vec![claimed(22, 0, 1, 32)]),
            ],
            vec![
                ("first".to_string(), 0, 1),
                ("first".into(), 1, 1),
                ("second".into(), 0, 1),
                ("second".into(), 1, 1),
            ],
            vec![
                ("first".to_string(), pk(23), true),
                ("second".into(), pk(22), true),
            ],
            vec![
                ("first".to_string(), pk(32), true),
                ("first".into(), pk(34), true),
                ("second".into(), pk(32), false),
                ("second".into(), pk(34), false),
            ],
            [
                end(
                    "first",
                    "cancelled",
                    Some(("other", 51)),
                    Some(1),
                    true,
                    true,
                ),
                end(
                    "second",
                    "cancelled",
                    Some(("other", 51)),
                    None,
                    false,
                    true,
                ),
            ],
        ),
        (
            // The old raffle's cleanup is missing, so neither claim can be
            // its: both are the new raffle's, which keeps one range at 0.
            "a log missing the old raffle's cleanup",
            vec![
                tx(
                    3,
                    25,
                    vec![
                        other(),
                        reclaimed(RaffleState::Cancelled),
                        closed(),
                        second(4, 2),
                    ],
                ),
                tx(4, 25, vec![claimed(21, 0, 1, 31)]),
                tx(5, 25, vec![claimed(22, 0, 1, 32)]),
            ],
            vec![("second".to_string(), 0, 1)],
            vec![
                ("second".to_string(), pk(21), false),
                ("second".into(), pk(22), false),
            ],
            vec![
                ("second".to_string(), pk(31), false),
                ("second".into(), pk(32), false),
            ],
            [
                end(
                    "first",
                    "cancelled",
                    Some(("other", 51)),
                    Some(1),
                    true,
                    true,
                ),
                end("second", "active", None, None, false, true),
            ],
        ),
    ];
    for (case, slot, ranges, held, kept, want) in cases {
        let mut expected = None;
        for order in rotations(slot.len()) {
            clear(&pool).await;
            record_all(&pool, &unentered().iter().collect::<Vec<_>>()).await;
            record_all(&pool, &order.iter().map(|&i| &slot[i]).collect::<Vec<_>>()).await;
            settle(&pool).await;
            let stored: Vec<(String, i64, i16)> = sqlx::query_as(
                "SELECT r.title, g.range_start, g.range_count \
                   FROM entry_ranges g JOIN raffles r ON r.id = g.raffle_id \
                  ORDER BY r.created_slot, r.created_signature, g.range_start",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            assert_eq!(stored, ranges, "{case} {order:?}");
            assert_eq!(positions(&pool).await, held, "{case} {order:?}");
            assert_eq!(receipts(&pool).await, kept, "{case} {order:?}");
            assert_eq!(ends(&pool).await, want, "{case} {order:?}");
            let rows = snapshot(&pool, false).await;
            raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
            assert_eq!(snapshot(&pool, false).await, rows, "{case} {order:?}");
            match &expected {
                None => expected = Some(rows),
                Some(expected) => assert_eq!(&rows, expected, "{case} {order:?}"),
            }
        }
    }
}

/// The cleanup missing from the log above, delivered late, gives the old
/// raffle back the range its absence left doubled: the rebuild places both
/// claims as the complete log has them, and nothing stays marked for it.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_late_cleanup_gives_back_the_range_its_absence_doubled(pool: PgPool) {
    let slot = [
        tx(
            3,
            25,
            vec![
                other(),
                reclaimed(RaffleState::Cancelled),
                closed(),
                second(4, 2),
            ],
        ),
        tx(4, 25, vec![claimed(21, 0, 1, 31)]),
        tx(5, 25, vec![claimed(22, 0, 1, 32)]),
    ];
    let cleanup = tx(6, 25, vec![entries_closed(&[21], &[31])]);
    clear(&pool).await;
    record_all(&pool, &unentered().iter().collect::<Vec<_>>()).await;
    record_all(&pool, &[&slot[0], &slot[1], &slot[2], &cleanup]).await;
    settle(&pool).await;
    let complete = snapshot(&pool, false).await;
    for order in rotations(slot.len()) {
        clear(&pool).await;
        record_all(&pool, &unentered().iter().collect::<Vec<_>>()).await;
        record_all(&pool, &order.iter().map(|&i| &slot[i]).collect::<Vec<_>>()).await;
        settle(&pool).await;
        assert!(ends(&pool).await.iter().all(|end| end.6), "{order:?}");
        record(&pool, &cleanup).await;
        settle(&pool).await;
        let stored: Vec<(String, i64, i16)> = sqlx::query_as(
            "SELECT r.title, g.range_start, g.range_count \
               FROM entry_ranges g JOIN raffles r ON r.id = g.raffle_id \
              ORDER BY r.created_slot, r.created_signature, g.range_start",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            stored,
            [("first".to_string(), 0, 1), ("second".into(), 0, 1)],
            "{order:?}"
        );
        assert_eq!(
            positions(&pool).await,
            [
                ("first".to_string(), pk(21), true),
                ("second".into(), pk(22), false),
            ],
            "{order:?}"
        );
        assert_eq!(
            receipts(&pool).await,
            [
                ("first".to_string(), pk(31), true),
                ("second".into(), pk(32), false),
            ],
            "{order:?}"
        );
        assert_eq!(
            ends(&pool).await,
            [
                end(
                    "first",
                    "cancelled",
                    Some(("other", 51)),
                    Some(1),
                    true,
                    false,
                ),
                end("second", "active", None, None, false, false),
            ],
            "{order:?}"
        );
        assert_eq!(snapshot(&pool, false).await, complete, "{order:?}");
    }
}

/// A claim of the reuse slot taken for the new raffle, because the old
/// raffle's cleanup is missing, meets the new raffle's own first claim at
/// the same start in a later slot: the range written first keeps the start,
/// and both raffles are marked, since either could be missing a claim. The
/// late cleanup places both again.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_claim_that_meets_its_start_taken_in_a_later_slot_marks_both_raffles(pool: PgPool) {
    let log = [
        tx(
            3,
            25,
            vec![
                other(),
                reclaimed(RaffleState::Cancelled),
                closed(),
                second(4, 2),
            ],
        ),
        tx(4, 25, vec![claimed(21, 0, 1, 31)]),
        tx(5, 27, vec![claimed(22, 0, 1, 32)]),
    ];
    let cleanup = tx(6, 25, vec![entries_closed(&[21], &[31])]);
    let ranges = |pool: PgPool| async move {
        sqlx::query_as::<_, (String, i64, String)>(
            "SELECT r.title, g.range_start, g.wallet \
               FROM entry_ranges g JOIN raffles r ON r.id = g.raffle_id \
              ORDER BY r.created_slot, r.created_signature, g.range_start",
        )
        .fetch_all(&pool)
        .await
        .unwrap()
    };
    let mut expected = None;
    for order in rotations(log.len()) {
        clear(&pool).await;
        record_all(&pool, &unentered().iter().collect::<Vec<_>>()).await;
        record_all(&pool, &order.iter().map(|&i| &log[i]).collect::<Vec<_>>()).await;
        settle(&pool).await;
        assert_eq!(
            ranges(pool.clone()).await,
            [("second".to_string(), 0, pk(21))],
            "{order:?}"
        );
        assert_eq!(
            ends(&pool).await,
            [
                end(
                    "first",
                    "cancelled",
                    Some(("other", 51)),
                    Some(1),
                    true,
                    true,
                ),
                end("second", "active", None, None, false, true),
            ],
            "{order:?}"
        );
        let rows = snapshot(&pool, false).await;
        raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
        assert_eq!(snapshot(&pool, false).await, rows, "{order:?}");
        match &expected {
            None => expected = Some(rows),
            Some(expected) => assert_eq!(&rows, expected, "{order:?}"),
        }
        record(&pool, &cleanup).await;
        settle(&pool).await;
        assert_eq!(
            ranges(pool.clone()).await,
            [
                ("first".to_string(), 0, pk(21)),
                ("second".into(), 0, pk(22)),
            ],
            "{order:?}"
        );
        assert!(ends(&pool).await.iter().all(|end| !end.6), "{order:?}");
    }
}

/// A raffle kept open by a slot that reused its address twice, with no
/// close in the slot that reuses it again, closed earlier, and its entry
/// accounts with it: a cleanup there of an account it held open in the log
/// is the new raffle's, which claimed that account again, a position and a
/// receipt each on their own.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_raffle_that_closed_earlier_keeps_no_entry_account_open_after(pool: PgPool) {
    let crowded = [
        tx(
            3,
            25,
            vec![
                other(),
                reclaimed(RaffleState::Cancelled),
                closed(),
                second(4, 2),
            ],
        ),
        tx(
            4,
            25,
            vec![
                other(),
                returned(4, 2),
                closed(),
                with_prize(created("third"), 5, 1),
            ],
        ),
        // The third raffle's claim, and then its cancel and its prize going
        // back; its cleanup and close are not in the log.
        tx(11, 27, vec![claimed(22, 0, 1, 32)]),
        tx(5, 28, vec![other(), returned(5, 1)]),
    ];
    // The new raffle claims the same position or the same receipt again,
    // and cleans up only that one.
    let later = |claim: Event, close: Event| {
        vec![
            tx(6, 30, vec![with_prize(created("fourth"), 6, 1)]),
            tx(7, 30, vec![claim, other()]),
            tx(8, 30, vec![close]),
        ]
    };
    let cases = [
        (
            "a position",
            later(claimed(22, 0, 1, 33), entries_closed(&[22], &[])),
            [("position".to_string(), Some(30)), ("receipt".into(), None)],
        ),
        (
            "a receipt",
            later(claimed(21, 0, 1, 32), entries_closed(&[], &[32])),
            [("position".to_string(), None), ("receipt".into(), Some(30))],
        ),
    ];
    for (case, later, fourth) in cases {
        let mut expected = None;
        for order in permutations(later.len()) {
            clear(&pool).await;
            record_all(&pool, &unentered().iter().collect::<Vec<_>>()).await;
            record_all(&pool, &crowded.iter().collect::<Vec<_>>()).await;
            record_all(&pool, &order.iter().map(|&i| &later[i]).collect::<Vec<_>>()).await;
            settle(&pool).await;
            assert_eq!(
                entry_closes(&pool, "third").await,
                [("position".into(), None), ("receipt".into(), None)],
                "{case} {order:?}"
            );
            assert_eq!(
                entry_closes(&pool, "fourth").await,
                fourth,
                "{case} {order:?}"
            );
            let rows = snapshot(&pool, false).await;
            raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
            assert_eq!(snapshot(&pool, false).await, rows, "{case} {order:?}");
            match &expected {
                None => expected = Some(rows),
                Some(expected) => assert_eq!(&rows, expected, "{case} {order:?}"),
            }
        }
    }
}

/// An entry account the old raffle closed in an earlier slot is not its
/// own in the slot that reuses its address, a position and a receipt each
/// on their own: the new raffle's close of it there is the new raffle's, and
/// the old raffle keeps its earlier close.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn an_entry_account_closed_before_the_reuse_slot_is_not_the_old_raffles_there(pool: PgPool) {
    let before = [
        entered(),
        vec![
            tx(3, 20, vec![other()]),
            tx(4, 24, vec![entries_closed(&[20], &[30])]),
        ],
    ]
    .concat();
    let reuse = |claim: Event, close: Event| {
        vec![
            tx(
                5,
                25,
                vec![reclaimed(RaffleState::Cancelled), closed(), second(4, 2)],
            ),
            tx(6, 25, vec![claim]),
            tx(7, 25, vec![other()]),
            tx(8, 25, vec![close]),
        ]
    };
    let cases = [
        (
            "a position",
            reuse(claimed(20, 0, 1, 31), entries_closed(&[20], &[])),
            [("position".to_string(), Some(25)), ("receipt".into(), None)],
        ),
        (
            "a receipt",
            reuse(claimed(21, 0, 1, 30), entries_closed(&[], &[30])),
            [("position".to_string(), None), ("receipt".into(), Some(25))],
        ),
    ];
    for (case, slot, second) in cases {
        for order in permutations(slot.len()) {
            clear(&pool).await;
            record_all(&pool, &before.iter().collect::<Vec<_>>()).await;
            record_all(&pool, &order.iter().map(|&i| &slot[i]).collect::<Vec<_>>()).await;
            settle(&pool).await;
            assert_eq!(
                entry_closes(&pool, "first").await,
                [("position".into(), Some(24)), ("receipt".into(), Some(24))],
                "{case} {order:?}"
            );
            assert_eq!(
                entry_closes(&pool, "second").await,
                second,
                "{case} {order:?}"
            );
            assert_eq!(
                ends(&pool).await,
                [
                    end(
                        "first",
                        "cancelled",
                        Some(("other", 51)),
                        Some(1),
                        true,
                        false
                    ),
                    end(
                        "second",
                        "cancelled",
                        Some(("other", 51)),
                        None,
                        false,
                        false
                    ),
                ],
                "{case} {order:?}"
            );
            let rows = snapshot(&pool, false).await;
            raffles::rebuild(&pool, &pk(RAFFLE)).await.unwrap();
            assert_eq!(snapshot(&pool, false).await, rows, "{case} {order:?}");
        }
    }
}

/// A raffle that ended in an earlier slot, by its cancel or by its prize
/// leaving, takes nothing that needs it live, even while its close is
/// missing: a claim, draw, cancel or reclaim after it is the next raffle's,
/// and waits for that create. Its own slot can still claim, since order
/// inside a slot is unknown.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn an_ended_raffle_takes_nothing_from_a_later_slot(pool: PgPool) {
    let first = [
        tx(1, 10, vec![created("first")]),
        tx(2, 11, vec![claimed(20, 0, 1, 30)]),
        tx(3, 12, vec![cancelled()]),
        // Delivered after the cancel, and of its slot: it may have run first.
        tx(4, 12, vec![claimed(22, 1, 1, 32)]),
        tx(5, 13, vec![reclaimed(RaffleState::Cancelled)]),
        tx(6, 14, vec![entries_closed(&[20, 22], &[30, 32])]),
    ];
    // Neither is delivered yet.
    let first_close = tx(7, 15, vec![closed()]);
    let second_create = tx(8, 20, vec![created("second")]);
    let second = [
        tx(9, 30, vec![claimed(21, 0, 3, 31)]),
        tx(10, 40, vec![draw_requested(3)]),
        tx(11, 43, vec![cancelled()]),
        tx(12, 44, vec![reclaimed(RaffleState::Cancelled)]),
    ];
    for recorded in record_all(&pool, &first.iter().collect::<Vec<_>>()).await {
        assert_eq!((recorded.applied, recorded.deferred), (1, 0));
    }
    for recorded in record_all(&pool, &second.iter().collect::<Vec<_>>()).await {
        assert_eq!((recorded.applied, recorded.deferred), (0, 1));
    }
    settle(&pool).await;
    assert_eq!(raffles_at(&pool).await, [("cancelled".into(), 2, false)]);
    let orphans: i32 = sqlx::query_scalar("SELECT orphan_events FROM raffle_addresses")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(orphans, 4);

    // The second create, late, places them.
    let recorded = record(&pool, &second_create).await;
    assert_eq!(recorded.deferred, 1);
    settle(&pool).await;
    assert_eq!(
        raffles_at(&pool).await,
        [
            ("cancelled".into(), 2, false),
            ("cancelled".into(), 3, false),
        ]
    );
    // And the missing close is the first raffle's.
    record(&pool, &first_close).await;
    settle(&pool).await;
    let settled = snapshot(&pool, false).await;
    assert_eq!(
        raffles_at(&pool).await,
        [
            ("cancelled".into(), 2, true),
            ("cancelled".into(), 3, false),
        ]
    );
    // That is what the whole history, in order, gives.
    clear(&pool).await;
    let mut whole: Vec<&Transaction> = first.iter().collect();
    whole.extend([&first_close, &second_create]);
    whole.extend(&second);
    for recorded in record_all(&pool, &whole).await {
        assert_eq!((recorded.applied, recorded.deferred), (1, 0));
    }
    assert_eq!(snapshot(&pool, false).await, settled);
}

/// A claim that arrived before its create, with a rebuild between the two:
/// the create, in the claim's slot, still places it.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_create_arriving_after_a_rebuild_places_its_orphans(pool: PgPool) {
    let recorded = record(&pool, &tx(2, 100, vec![claimed(20, 0, 2, 30)])).await;
    assert_eq!((recorded.deferred, recorded.flagged.len()), (1, 1));
    settle(&pool).await;
    let orphans: i32 = sqlx::query_scalar("SELECT orphan_events FROM raffle_addresses")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(orphans, 1);

    let recorded = record(&pool, &tx(1, 100, vec![created("late")])).await;
    assert_eq!(recorded.deferred, 1);
    assert_eq!(recorded.flagged, [pk(RAFFLE)]);
    settle(&pool).await;
    assert_eq!(raffles_at(&pool).await, [("active".into(), 2, false)]);
    let orphans: i32 = sqlx::query_scalar("SELECT orphan_events FROM raffle_addresses")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(orphans, 0);

    // With nothing left over, a create folds as it arrives.
    let other = created_for(5, "elsewhere");
    let recorded = record(&pool, &tx(3, 101, vec![other])).await;
    assert_eq!((recorded.applied, recorded.deferred), (1, 0));
}

/// A transaction may create more than one raffle: each is a raffle of its
/// own, kept apart by its event, and a rebuild of either address keeps both.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn two_creates_in_one_transaction_are_two_raffles(pool: PgPool) {
    let claim_at = |raffle: u8, wallet: u8| {
        let Event::EntriesClaimed(mut claim) = claimed(wallet, 0, 1, wallet + 10) else {
            unreachable!()
        };
        claim.raffle = pk(raffle);
        Event::EntriesClaimed(claim)
    };
    let both = tx(1, 10, vec![created_for(5, "five"), created_for(6, "six")]);
    let recorded = record(&pool, &both).await;
    assert_eq!((recorded.inserted, recorded.applied), (2, 2));
    record(&pool, &tx(2, 11, vec![claim_at(5, 20)])).await;
    record(&pool, &tx(3, 11, vec![claim_at(6, 21)])).await;

    let rows: Vec<(String, i32, i64)> = sqlx::query_as(
        "SELECT address, created_event_index, total_entries FROM raffles ORDER BY address",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let mut expected = vec![(pk(5), 0, 1), (pk(6), 1, 1)];
    expected.sort();
    assert_eq!(rows, expected);
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM raffles ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    let before = snapshot(&pool, false).await;

    for raffle in [5, 6] {
        let rebuilt = raffles::rebuild(&pool, &pk(raffle)).await.unwrap();
        assert_eq!((rebuilt.raffles, rebuilt.orphans), (1, 0));
    }
    let after: Vec<i64> = sqlx::query_scalar("SELECT id FROM raffles ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(after, ids);
    assert_eq!(snapshot(&pool, false).await, before);
    // And delivering it again is still a redelivery of both.
    let recorded = record(&pool, &both).await;
    assert_eq!((recorded.redelivered, recorded.inserted), (2, 0));
}

/// Two writers of one signature that share no raffle: the second reads the
/// log before the first commits, and its insert waits for that commit. A
/// different event there, or the same one at another slot, is still a
/// contradiction, and nothing of the second reading is written; the same
/// event at the same slot is a redelivery.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_reading_racing_another_is_held_to_it(pool: PgPool) {
    for (seed, event, slot) in [(1u8, false, 50), (2, true, 50), (3, true, 51)] {
        let same = event && slot == 50;
        let first = tx(seed, 50, vec![creator_added(40)]);
        let mut held = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO raffle_events \
                (signature, event_index, slot, block_time, name, data, source) \
             VALUES ($1, 0, 50, $2, $3, $4, 'live')",
        )
        .bind(sig(seed))
        .bind(at(50))
        .bind(first.events[0].event.name())
        .bind(first.events[0].event.data())
        .execute(&mut *held)
        .await
        .unwrap();

        let index_0 = if event { 40 } else { 41 };
        let second = tx(seed, slot, vec![creator_added(index_0), creator_added(42)]);
        let racing = tokio::spawn({
            let pool = pool.clone();
            async move { raffles::record(&pool, &second).await }
        });
        // Until the second writer, having read the log without the row,
        // waits on its insert for this transaction to end.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                    WHERE datname = current_database() \
                      AND wait_event_type = 'Lock' AND wait_event = 'transactionid')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if waiting {
                break;
            }
            assert!(
                !racing.is_finished() && tokio::time::Instant::now() < deadline,
                "the racing writer never reached its insert"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        held.commit().await.unwrap();
        let recorded = racing.await.unwrap().unwrap();

        let stored: i64 =
            sqlx::query_scalar("SELECT count(*) FROM raffle_events WHERE signature = $1")
                .bind(sig(seed))
                .fetch_one(&pool)
                .await
                .unwrap();
        if same {
            assert_eq!((recorded.redelivered, recorded.inserted), (1, 1));
            assert_eq!(stored, 2);
        } else {
            assert_eq!(
                recorded,
                Recorded {
                    contradicted: Some(0),
                    ..Recorded::default()
                }
            );
            assert_eq!(stored, 1);
        }
    }
}

/// Two readings of one signature that share no raffle and no event index
/// take turns on the signature: the second waits for the first to commit,
/// reads what it stored and, at another slot, is refused instead of stored
/// beside it.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn readings_of_one_signature_take_turns(pool: PgPool) {
    let seed = 9u8;
    let first = tx(seed, 50, vec![creator_added(40)]);
    // A writer of the first reading, between its lock and its commit.
    let mut held = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(raffles::SIGNATURE_LOCK_CLASS)
        .bind(sig(seed))
        .execute(&mut *held)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO raffle_events \
            (signature, event_index, slot, block_time, name, data, source) \
         VALUES ($1, 0, 50, $2, $3, $4, 'live')",
    )
    .bind(sig(seed))
    .bind(at(50))
    .bind(first.events[0].event.name())
    .bind(first.events[0].event.data())
    .execute(&mut *held)
    .await
    .unwrap();

    // Another execution, at another slot, holding only the event at 1.
    let mut second = tx(seed, 51, vec![creator_added(41), creator_added(42)]);
    second.events.remove(0);
    let racing = tokio::spawn({
        let pool = pool.clone();
        async move { raffles::record(&pool, &second).await }
    });
    // Until that writer waits on the signature's lock, here in this
    // test's own database.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_locks \
                WHERE locktype = 'advisory' AND NOT granted \
                  AND classid = $1::oid AND objid = hashtext($2)::oid AND objsubid = 2 \
                  AND database = (SELECT oid FROM pg_database \
                                   WHERE datname = current_database()))",
        )
        .bind(raffles::SIGNATURE_LOCK_CLASS)
        .bind(sig(seed))
        .fetch_one(&pool)
        .await
        .unwrap();
        if waiting {
            break;
        }
        assert!(
            !racing.is_finished() && tokio::time::Instant::now() < deadline,
            "the racing writer never waited on the signature's lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    held.commit().await.unwrap();
    let recorded = racing.await.unwrap().unwrap();
    assert_eq!(
        recorded,
        Recorded {
            contradicted: Some(0),
            ..Recorded::default()
        }
    );
    let slots: Vec<i64> =
        sqlx::query_scalar("SELECT slot FROM raffle_events WHERE signature = $1 ORDER BY slot")
            .bind(sig(seed))
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(slots, [50]);
}

/// Stops a fold at `wallet`'s claim until the transaction returned here ends:
/// a trigger waits there for the lock that transaction holds.
async fn hold_the_claim_of(
    pool: &PgPool,
    wallet: u8,
) -> sqlx::Transaction<'static, sqlx::Postgres> {
    for statement in [
        "CREATE OR REPLACE FUNCTION wait_there() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN PERFORM pg_advisory_xact_lock_shared(999, hashtext(NEW.wallet)); RETURN NEW; END $$",
        "CREATE OR REPLACE TRIGGER wait_there BEFORE INSERT ON entry_positions \
           FOR EACH ROW EXECUTE FUNCTION wait_there()",
    ] {
        sqlx::query(statement).execute(pool).await.unwrap();
    }
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(999, hashtext($1))")
        .bind(pk(wallet))
        .execute(&mut *gate)
        .await
        .unwrap();
    gate
}

/// Until `query`, which takes `text`, is true.
async fn until(pool: &PgPool, query: &str, text: &str) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while !sqlx::query_scalar::<_, bool>(query)
        .bind(text)
        .fetch_one(pool)
        .await
        .unwrap()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "nothing waits at {text:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Until a fold stands where [`hold_the_claim_of`] `wallet` stops it.
async fn until_folding_the_claim_of(pool: &PgPool, wallet: u8) {
    until(
        pool,
        "SELECT EXISTS (SELECT 1 FROM pg_locks \
            WHERE locktype = 'advisory' AND NOT granted \
              AND classid = 999 AND objid = hashtext($1)::oid \
              AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))",
        &pk(wallet),
    )
    .await;
}

/// Until a statement that contains `text` waits for a lock, here in this
/// test's own database.
async fn until_waiting(pool: &PgPool, text: &str) {
    until(
        pool,
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
            WHERE datname = current_database() AND pid <> pg_backend_pid() \
              AND wait_event_type = 'Lock' AND strpos(query, $1) > 0)",
        text,
    )
    .await;
}

/// `transaction` recorded while a rebuild is at the address: stored there and
/// left to it, without waiting for it.
async fn record_beside_the_rebuild(pool: &PgPool, transaction: &Transaction) {
    let write = raffles::record(pool, transaction);
    let recorded = tokio::time::timeout(std::time::Duration::from_secs(5), write)
        .await
        .expect("the write waits for the rebuild")
        .unwrap();
    assert_eq!(
        recorded,
        Recorded {
            inserted: 1,
            deferred: 1,
            ..Recorded::default()
        }
    );
}

/// `(applied_slot, dirty)` of the address.
async fn address(pool: &PgPool) -> (Option<i64>, bool) {
    sqlx::query_as("SELECT applied_slot, dirty FROM raffle_addresses WHERE address = $1")
        .bind(pk(RAFFLE))
        .fetch_one(pool)
        .await
        .unwrap()
}

/// A flagged address is folded beside its writers. One that comes by while it
/// is stores its event and goes on, though the fold holds the raffle it
/// created, and the fold takes that event in at its end: the address comes out
/// clean, with what the same events give in order.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_live_write_does_not_wait_for_a_rebuild(pool: PgPool) {
    let life = drawn_raffle();
    record_all(&pool, &life[..4].iter().collect::<Vec<_>>()).await;
    let expected = snapshot(&pool, false).await;
    clear(&pool).await;

    // The claim before the create: the raffle is in no projection yet.
    record_all(&pool, &[&life[1], &life[0]]).await;
    let gate = hold_the_claim_of(&pool, 20).await;
    let rebuild = tokio::spawn({
        let pool = pool.clone();
        async move { raffles::rebuild_flagged(&pool, &pk(RAFFLE)).await }
    });
    until_folding_the_claim_of(&pool, 20).await;
    for transaction in &life[2..4] {
        record_beside_the_rebuild(&pool, transaction).await;
    }
    gate.rollback().await.unwrap();

    let rebuilt = rebuild.await.unwrap().unwrap().unwrap();
    assert_eq!((rebuilt.events, rebuilt.flagged), (4, false));
    assert_eq!(address(&pool).await, (Some(20), false));
    assert_eq!(snapshot(&pool, false).await, expected);
}

/// However long the log, writers wait for its last reading alone: what came in
/// while the rebuild folded a long one is folded beside them as well.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_long_rebuild_catches_up_beside_its_writers(pool: PgPool) {
    let claim = |i: u8| {
        let entry = claimed(20 + i, u32::from(i), 1, 100 + i);
        tx(10 + i, 11 + i64::from(i), vec![entry])
    };
    let mut life = vec![tx(1, 10, vec![created("long")])];
    life.extend((0..30).map(claim));
    record_all(&pool, &life.iter().collect::<Vec<_>>()).await;
    let expected = snapshot(&pool, false).await;
    clear(&pool).await;

    // The first claim before the create, and all but the last two.
    record_all(&pool, &[&life[1], &life[0]]).await;
    record_all(&pool, &life[2..29].iter().collect::<Vec<_>>()).await;
    let (first, second) = (
        hold_the_claim_of(&pool, 20).await,
        hold_the_claim_of(&pool, 48).await,
    );
    let rebuild = tokio::spawn({
        let pool = pool.clone();
        async move { raffles::rebuild_flagged(&pool, &pk(RAFFLE)).await }
    });
    until_folding_the_claim_of(&pool, 20).await;
    record_beside_the_rebuild(&pool, &life[29]).await;
    first.rollback().await.unwrap();
    // Now at what came in during the first reading.
    until_folding_the_claim_of(&pool, 48).await;
    record_beside_the_rebuild(&pool, &life[30]).await;
    second.rollback().await.unwrap();

    let rebuilt = rebuild.await.unwrap().unwrap().unwrap();
    assert_eq!((rebuilt.events, rebuilt.flagged), (31, false));
    assert_eq!(address(&pool).await, (Some(40), false));
    assert_eq!(snapshot(&pool, false).await, expected);
}

/// What changes the part of the log a rebuild has folded cannot be added at its
/// end: an event older than its newest, one of the same slot, or another
/// reading of a folded one, as the signature sweep writes it (PIG-120). What
/// was folded stands, and the address stays flagged for the next rebuild, which
/// places it: behind the addresses flagged meanwhile, so that one busy raffle
/// holds up no other.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn an_event_that_comes_in_late_during_a_rebuild_takes_another(pool: PgPool) {
    let create = tx(1, 10, vec![created("late")]);
    let folded = tx(3, 12, vec![claimed(21, 2, 1, 31)]);
    for (what, late, replaces) in [
        ("older", tx(4, 11, vec![claimed(20, 0, 2, 30)]), false),
        ("same slot", tx(4, 12, vec![claimed(20, 0, 2, 30)]), false),
        ("replaced", tx(3, 13, vec![claimed(21, 2, 1, 31)]), true),
    ] {
        clear(&pool).await;
        let life: &[&Transaction] = if replaces {
            &[&create, &late]
        } else {
            &[&create, &late, &folded]
        };
        record_all(&pool, life).await;
        let expected = snapshot(&pool, false).await;
        clear(&pool).await;

        record_all(&pool, &[&folded, &create]).await;
        let gate = hold_the_claim_of(&pool, 21).await;
        let rebuild = tokio::spawn({
            let pool = pool.clone();
            async move { raffles::rebuild_flagged(&pool, &pk(RAFFLE)).await }
        });
        until_folding_the_claim_of(&pool, 21).await;
        // Nothing but the one it replaces has its signature.
        sqlx::query("DELETE FROM raffle_events WHERE signature = $1")
            .bind(&late.signature)
            .execute(&pool)
            .await
            .unwrap();
        record_beside_the_rebuild(&pool, &late).await;
        sqlx::query(
            "INSERT INTO raffle_addresses (address, dirty, flagged_at) VALUES ($1, true, now())",
        )
        .bind(pk(9))
        .execute(&pool)
        .await
        .unwrap();
        gate.rollback().await.unwrap();

        let rebuilt = rebuild.await.unwrap().unwrap().unwrap();
        assert_eq!((rebuilt.events, rebuilt.flagged), (2, true), "{what}");
        assert_eq!(address(&pool).await, (Some(12), true), "{what}");
        let queue = raffles::dirty_addresses(&pool, 10, &[]).await.unwrap();
        assert_eq!(queue, [pk(9), pk(RAFFLE)], "{what}");
        let ranges: Vec<i64> = sqlx::query_scalar("SELECT range_start FROM entry_ranges")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(ranges, [2], "{what}: what it folded is there");

        settle(&pool).await;
        assert!(!address(&pool).await.1, "{what}");
        assert_eq!(snapshot(&pool, false).await, expected, "{what}");
    }
}

/// The writers of an address that is not flagged apply their events, so a
/// rebuild of one has them wait for all of it: a claim applied to rows being
/// folded again would count twice, or not at all.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_rebuild_of_an_address_not_flagged_holds_its_writers(pool: PgPool) {
    let life = drawn_raffle();
    record_all(&pool, &life[..3].iter().collect::<Vec<_>>()).await;
    let expected = snapshot(&pool, false).await;
    clear(&pool).await;

    record_all(&pool, &[&life[0], &life[1]]).await;
    assert_eq!(address(&pool).await, (Some(11), false));
    let gate = hold_the_claim_of(&pool, 20).await;
    let rebuild = tokio::spawn({
        let pool = pool.clone();
        async move { raffles::rebuild(&pool, &pk(RAFFLE)).await }
    });
    until_folding_the_claim_of(&pool, 20).await;
    let write = tokio::spawn({
        let (pool, claim) = (pool.clone(), life[2].clone());
        async move { raffles::record(&pool, &claim).await }
    });
    until_waiting(&pool, "FROM raffle_addresses").await;
    gate.rollback().await.unwrap();

    let rebuilt = rebuild.await.unwrap().unwrap();
    assert_eq!((rebuilt.events, rebuilt.flagged), (2, false));
    assert_eq!(write.await.unwrap().unwrap().applied, 1);
    assert_eq!(snapshot(&pool, false).await, expected);
}

/// Two rebuilds of one address, two processes' during a deploy, never fold it
/// at once: the second waits its turn, and finds nothing left to do.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn rebuilds_of_one_address_take_turns(pool: PgPool) {
    let life = drawn_raffle();
    record_all(&pool, &[&life[1], &life[0]]).await;
    let gate = hold_the_claim_of(&pool, 20).await;
    let rebuild = || {
        let pool = pool.clone();
        tokio::spawn(async move { raffles::rebuild_flagged(&pool, &pk(RAFFLE)).await })
    };
    let first = rebuild();
    until_folding_the_claim_of(&pool, 20).await;
    let second = rebuild();
    until_waiting(&pool, "SELECT pg_advisory_xact_lock").await;
    gate.rollback().await.unwrap();

    assert_eq!(first.await.unwrap().unwrap().unwrap().events, 2);
    assert_eq!(second.await.unwrap().unwrap(), None);
    assert_eq!(raffles_at(&pool).await, [("active".into(), 2, false)]);
}

/// A raffle's state only moves forward, and the once-only events keep the
/// first: an event the program would refuse to emit twice changes nothing
/// the second time, even under another signature.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_state_never_moves_back(pool: PgPool) {
    record_all(
        &pool,
        &[
            &tx(1, 10, vec![created("forward")]),
            &tx(2, 11, vec![claimed(20, 0, 2, 30)]),
            // The winner first, then its request, in one slot.
            &tx(4, 20, vec![winner_drawn(20, 1, 2)]),
            &tx(3, 20, vec![draw_requested(2)]),
        ],
    )
    .await;
    let row: (String, i64, Option<i64>) =
        sqlx::query_as("SELECT state, total_entries, vrf_requests FROM raffles")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row, ("drawn".into(), 2, Some(1)));

    // A settled raffle is not cancelled.
    record(&pool, &tx(5, 21, vec![prize_claimed(20)])).await;
    record(&pool, &tx(6, 22, vec![cancelled()])).await;
    let row: (String, Option<String>, Option<String>) =
        sqlx::query_as("SELECT state, cancel_reason, prize_out FROM raffles")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row, ("settled".into(), None, Some("claimed".into())));
}

/// The log may only grow: another reading of a stored event is refused
/// whole, and so is a transaction with an event the schema can't hold.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_log_only_grows(pool: PgPool) {
    record(&pool, &tx(1, 10, vec![created("log")])).await;
    record(&pool, &tx(2, 11, vec![claimed(20, 0, 2, 30)])).await;
    let before = snapshot(&pool, true).await;

    // The same signature read another way, a different event at index 0 and
    // one more after it: nothing of it is written. Nor is it when the one
    // after is the stored event, which is how a whole reading looks beside
    // one that was short of its first event. That event isn't stored twice.
    for events in [
        vec![claimed(21, 0, 2, 30), claimed(22, 2, 1, 31)],
        vec![claimed(21, 2, 1, 31), claimed(20, 0, 2, 30)],
    ] {
        let recorded = record(&pool, &tx(2, 11, events)).await;
        assert_eq!(recorded.contradicted, Some(0));
        assert_eq!((recorded.inserted, recorded.applied), (0, 0));
        let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM raffle_events")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stored, 2);
        assert_eq!(snapshot(&pool, true).await, before);
    }

    // A reading that only adds to the stored one is a redelivery and more.
    let more = tx(2, 11, vec![claimed(20, 0, 2, 30), claimed(22, 2, 1, 31)]);
    let recorded = record(&pool, &more).await;
    assert_eq!((recorded.redelivered, recorded.inserted), (1, 1));

    // The same events in another slot are another execution, and so is one
    // that only adds an event there: refused whole, never stored beside the
    // first.
    let stored = snapshot(&pool, true).await;
    for events in [
        vec![claimed(20, 0, 2, 30), claimed(22, 2, 1, 31)],
        vec![
            claimed(20, 0, 2, 30),
            claimed(22, 2, 1, 31),
            claimed(23, 3, 1, 32),
        ],
    ] {
        let recorded = record(&pool, &tx(2, 12, events)).await;
        assert_eq!(
            recorded,
            Recorded {
                contradicted: Some(0),
                ..Recorded::default()
            }
        );
        let count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM raffle_events WHERE signature = $1")
                .bind(sig(2))
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(count, 2);
        assert_eq!(snapshot(&pool, true).await, stored);
    }

    // An event that is not its own layout is refused before anything is
    // written, the valid one beside it included.
    let Event::EntriesClaimed(mut bad) = claimed(23, 3, 1, 32) else {
        unreachable!()
    };
    bad.bonus_entries = 2;
    let invalid = tx(
        3,
        12,
        vec![claimed(24, 4, 1, 33), Event::EntriesClaimed(bad)],
    );
    let err = raffles::record(&pool, &invalid).await.unwrap_err();
    assert!(
        matches!(err, RecordError::Invalid { index: 1, .. }),
        "{err}"
    );
    let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM raffle_events WHERE signature = $1")
        .bind(sig(3))
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored, 0);

    // And the table refuses an update outright.
    let update = sqlx::query("UPDATE raffle_events SET source = 'manual'")
        .execute(&pool)
        .await;
    assert!(update.is_err());
}

/// Config and registry events flag the mirror; only a read from their slot
/// or later replaces it, and it replaces it whole.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_mirror_is_replaced_by_a_read_no_older_than_its_events(pool: PgPool) {
    assert!(!mirror::state(&pool).await.unwrap().dirty);
    let recorded = record(&pool, &tx(1, 50, vec![creator_added(40)])).await;
    assert!(recorded.mirror_flagged);
    assert!(recorded.flagged.is_empty());
    let state = mirror::state(&pool).await.unwrap();
    assert_eq!((state.dirty, state.flagged_slot), (true, Some(50)));

    let creator = |wallet: u8| Creator {
        wallet: pk(wallet),
        label: Some("synthetic".into()),
        added_at: at(wallet.into()),
    };
    let config = Config {
        authority: pk(50),
        pending_authority: None,
        paused: false,
        membership_rules: rules(),
        entry_cap: 5,
        full_gang_bonus: 1,
        min_duration: 60,
        max_duration: 86_400,
    };
    let read = |slot: i64, creators: Vec<Creator>| Snapshot {
        read_slot: slot,
        config: Some(config.clone()),
        creators,
        prizes: vec![Prize {
            kind: PrizeKind::Mint,
            address: pk(3),
            added_at: at(0),
        }],
    };

    // A read older than the event would undo it.
    let stale = mirror::replace(&pool, &read(49, vec![])).await.unwrap();
    assert_eq!(
        stale,
        Replaced::Stale {
            read_slot: 49,
            needed: 50
        }
    );
    assert!(mirror::state(&pool).await.unwrap().dirty);

    let written = mirror::replace(&pool, &read(50, vec![creator(40), creator(41)]))
        .await
        .unwrap();
    assert_eq!(written, Replaced::Written);
    let state = mirror::state(&pool).await.unwrap();
    assert_eq!((state.dirty, state.read_slot), (false, Some(50)));

    // An event the held read already reflects leaves it clean; a newer one
    // does not.
    record(&pool, &tx(2, 50, vec![creator_added(41)])).await;
    assert!(!mirror::state(&pool).await.unwrap().dirty);
    let removed = Event::CreatorRemoved(CreatorRemoved { wallet: pk(40) });
    record(&pool, &tx(3, 60, vec![removed])).await;
    let state = mirror::state(&pool).await.unwrap();
    assert_eq!((state.dirty, state.flagged_slot), (true, Some(60)));

    // The next read replaces the registry whole: the removed wallet goes,
    // and the config is the read's.
    let mut paused = read(61, vec![creator(41)]);
    paused.config.as_mut().unwrap().paused = true;
    paused.prizes.clear();
    assert_eq!(
        mirror::replace(&pool, &paused).await.unwrap(),
        Replaced::Written
    );
    let creators: Vec<String> = sqlx::query_scalar("SELECT wallet FROM raffle_creators")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(creators, [pk(41)]);
    let prizes: i64 = sqlx::query_scalar("SELECT count(*) FROM raffle_prize_allowlist")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(prizes, 0);
    let is_paused: bool = sqlx::query_scalar("SELECT paused FROM raffle_config")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(is_paused);
    assert!(!mirror::state(&pool).await.unwrap().dirty);

    // A read older than the one held is refused too.
    let older = mirror::replace(&pool, &read(55, vec![])).await.unwrap();
    assert_eq!(
        older,
        Replaced::Stale {
            read_slot: 55,
            needed: 61
        }
    );

    // A config event stores its settings in the log, never in the mirror.
    let settings = ConfigSettings {
        authority: pk(51),
        paused: false,
        membership_rules: rules(),
        entry_cap: 5,
        full_gang_bonus: 1,
        min_duration: 60,
        max_duration: 86_400,
    };
    record(&pool, &tx(4, 70, vec![Event::ConfigUpdated(settings)])).await;
    let authority: String = sqlx::query_scalar("SELECT authority FROM raffle_config")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(authority, pk(50));
    let allowlisted = Event::PrizeAllowlisted(PrizeEntry {
        kind: PrizeKind::CoreCollection,
        address: pk(4),
    });
    let recorded = record(&pool, &tx(5, 71, vec![allowlisted])).await;
    assert!(recorded.mirror_flagged);
    assert_eq!(mirror::state(&pool).await.unwrap().flagged_slot, Some(71));
}

// ---------------------------------------------------------------------------
// The signature sweep's writer (PIG-120): `settle`, `remove` and its state.
// The contract is in `migrations/20261221001200_raffle_sweep.sql`.
// ---------------------------------------------------------------------------

/// `transaction` as the finalized chain has it, having emitted `emitted`
/// events.
fn finalized(transaction: &Transaction, emitted: u32) -> raffles::Finalized {
    let mut transaction = transaction.clone();
    transaction.source = "reconcile".into();
    raffles::Finalized {
        transaction,
        emitted,
    }
}

/// Settles `transaction` as a reading of all it emitted.
async fn finalize(pool: &PgPool, transaction: &Transaction) -> raffles::Settled {
    let emitted = transaction.events.len() as u32;
    raffles::settle(pool, &finalized(transaction, emitted))
        .await
        .unwrap()
        .settled
}

/// `(event_index, name, slot, source)` of what the log holds of a signature.
async fn logged(pool: &PgPool, signature: u8) -> Vec<(i32, String, i64, String)> {
    sqlx::query_as(
        "SELECT event_index, name, slot, source FROM raffle_events \
          WHERE signature = $1 ORDER BY event_index",
    )
    .bind(sig(signature))
    .fetch_all(pool)
    .await
    .unwrap()
}

/// An event a lane dropped is recovered: the finalized reading of a
/// transaction the log lacks is written as a delivery of it would have been,
/// and the raffle's rows are those the complete log gives. And every reading
/// the log already has changes nothing, not even a timestamp.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_finalized_reading_the_log_lacks_is_recovered(pool: PgPool) {
    let life = drawn_raffle();
    record_all(&pool, &life.iter().collect::<Vec<_>>()).await;
    let expected = snapshot(&pool, false).await;
    clear(&pool).await;

    // The second claim never arrived.
    let delivered: Vec<&Transaction> = life.iter().filter(|t| t.signature != sig(3)).collect();
    record_all(&pool, &delivered).await;
    settle(&pool).await;
    assert_ne!(snapshot(&pool, false).await, expected);

    let before = snapshot(&pool, true).await;
    for transaction in &delivered {
        let settled = finalize(&pool, transaction).await;
        assert_eq!(
            settled,
            raffles::Settled::Recorded(Recorded {
                redelivered: 1,
                ..Recorded::default()
            }),
            "{}",
            transaction.signature
        );
    }
    assert_eq!(
        snapshot(&pool, true).await,
        before,
        "what the log has is left alone"
    );
    assert_eq!(logged(&pool, 1).await[0].3, "live");

    let raffles::Settled::Recorded(recovered) = finalize(&pool, &life[2]).await else {
        panic!("the log had nothing to contradict");
    };
    // Older than what is applied at its address: stored, and left to the
    // rebuild, as a late delivery is.
    assert_eq!(
        (recovered.inserted, recovered.applied, recovered.deferred),
        (1, 0, 1)
    );
    assert_eq!(recovered.flagged, [pk(RAFFLE)]);
    assert_eq!(
        logged(&pool, 3).await,
        [(0, "EntriesClaimed".to_string(), 12, "reconcile".to_string())]
    );
    settle(&pool).await;
    assert_eq!(snapshot(&pool, false).await, expected);

    // In order, on a log with nothing in it, a reading is applied as it comes.
    clear(&pool).await;
    for transaction in &life {
        let raffles::Settled::Recorded(recorded) = finalize(&pool, transaction).await else {
            panic!("nothing stored to contradict");
        };
        assert_eq!((recorded.inserted, recorded.applied), (1, 1));
    }
    assert_eq!(snapshot(&pool, false).await, expected);
}

/// A transaction first read without its first event has its later ones at the
/// wrong indexes for good: a delivery of the whole of it is refused. The
/// finalized reading replaces what is stored, all of it, and after the rebuild
/// the raffle's rows are those the complete log gives.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_transaction_stored_without_its_first_event_is_replaced_whole(pool: PgPool) {
    // One transaction creates the raffle and enters it; another enters later.
    let whole = tx(1, 10, vec![created("whole"), claimed(20, 0, 2, 30)]);
    let later = tx(2, 11, vec![claimed(21, 2, 1, 31)]);
    record_all(&pool, &[&whole, &later]).await;
    let expected = snapshot(&pool, false).await;
    assert_eq!(raffles_at(&pool).await, [("active".to_string(), 3, false)]);
    clear(&pool).await;

    // As a reader that missed the create stored it: the claim alone, at 0.
    let partial = tx(1, 10, vec![claimed(20, 0, 2, 30)]);
    record_all(&pool, &[&partial, &later]).await;
    settle(&pool).await;
    assert_eq!(raffles_at(&pool).await, []);

    let refused = record(&pool, &whole).await;
    assert_eq!(refused.contradicted, Some(0));
    assert_eq!(logged(&pool, 1).await.len(), 1);

    let settled = finalize(&pool, &whole).await;
    assert_eq!(
        settled,
        raffles::Settled::Replaced(raffles::Replacement {
            removed: 1,
            inserted: 2,
            flagged: vec![pk(RAFFLE)],
            mirror_flagged: false,
        })
    );
    assert_eq!(
        logged(&pool, 1).await,
        [
            (0, "RaffleCreated".to_string(), 10, "reconcile".to_string()),
            (1, "EntriesClaimed".to_string(), 10, "reconcile".to_string()),
        ]
    );
    // Stored and not applied: the rebuild is what puts them in the rows.
    assert!(address(&pool).await.1);
    settle(&pool).await;
    assert_eq!(snapshot(&pool, false).await, expected);

    // And now the log has it as the chain does.
    let before = snapshot(&pool, true).await;
    assert!(matches!(
        finalize(&pool, &whole).await,
        raffles::Settled::Recorded(Recorded {
            inserted: 0,
            redelivered: 2,
            ..
        })
    ));
    assert_eq!(snapshot(&pool, true).await, before);
}

/// What "contradicts" means for a finalized reading: the signature at another
/// slot, another event at an index, or an event at an index the transaction
/// never emitted. An index it did emit, which this release cannot read, says
/// nothing against the event a later release stored there.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_finalized_reading_replaces_only_what_it_contradicts(pool: PgPool) {
    let create = tx(1, 10, vec![created("held")]);
    let two = tx(2, 11, vec![claimed(20, 0, 2, 30), claimed(21, 2, 1, 31)]);
    record_all(&pool, &[&create, &two]).await;
    let before = snapshot(&pool, true).await;

    // This release reads the first claim only, of the two that were emitted.
    let first_only = tx(2, 11, vec![claimed(20, 0, 2, 30)]);
    let settled = raffles::settle(&pool, &finalized(&first_only, 2))
        .await
        .unwrap()
        .settled;
    assert!(
        matches!(&settled, raffles::Settled::Recorded(r) if r.inserted == 0),
        "{settled:?}"
    );
    // Nor does a reading of nothing at all, of a transaction that emitted two.
    let unread = tx(2, 11, vec![]);
    let settled = raffles::settle(&pool, &finalized(&unread, 2))
        .await
        .unwrap()
        .settled;
    assert!(
        matches!(&settled, raffles::Settled::Recorded(r) if *r == Recorded::default()),
        "{settled:?}"
    );
    assert_eq!(snapshot(&pool, true).await, before);
    assert_eq!(logged(&pool, 2).await.len(), 2);

    // A reading that claims an event past what was emitted is no reading.
    let err = raffles::settle(&pool, &finalized(&two, 1))
        .await
        .unwrap_err();
    assert!(
        matches!(err, RecordError::Invalid { index: 1, .. }),
        "{err}"
    );
    assert_eq!(snapshot(&pool, true).await, before);

    // The transaction emitted one event: the one stored at index 1 is none
    // of this execution's.
    let settled = raffles::settle(&pool, &finalized(&first_only, 1))
        .await
        .unwrap()
        .settled;
    assert_eq!(
        settled,
        raffles::Settled::Replaced(raffles::Replacement {
            removed: 2,
            inserted: 1,
            flagged: vec![pk(RAFFLE)],
            mirror_flagged: false,
        })
    );
    settle(&pool).await;
    assert_eq!(raffles_at(&pool).await, [("active".to_string(), 2, false)]);

    // Another event at the index it has.
    let other = tx(2, 11, vec![claimed(22, 0, 2, 32)]);
    let raffles::Settled::Replaced(replaced) = finalize(&pool, &other).await else {
        panic!("another event at index 0");
    };
    assert_eq!((replaced.removed, replaced.inserted), (1, 1));

    // The same event, in another slot: the fork it was read on did not last.
    let moved = tx(2, 13, vec![claimed(22, 0, 2, 32)]);
    let raffles::Settled::Replaced(replaced) = finalize(&pool, &moved).await else {
        panic!("the signature at another slot");
    };
    assert_eq!((replaced.removed, replaced.inserted), (1, 1));
    assert_eq!(
        logged(&pool, 2).await,
        [(0, "EntriesClaimed".to_string(), 13, "reconcile".to_string())]
    );

    settle(&pool).await;
    let rebuilt = snapshot(&pool, false).await;
    clear(&pool).await;
    record_all(&pool, &[&create, &moved]).await;
    assert_eq!(rebuilt, snapshot(&pool, false).await);
}

/// The two readings need not be of one raffle: every address either names is
/// flagged, the one whose rows hold what was deleted and the one the stored
/// events now belong to.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_replacement_flags_the_addresses_of_both_readings(pool: PgPool) {
    const OTHER: u8 = 5;
    let here = tx(1, 10, vec![created("here")]);
    let there = tx(2, 10, vec![created_for(OTHER, "there")]);
    let mut claim_there = claimed(20, 0, 2, 30);
    let Event::EntriesClaimed(claim) = &mut claim_there else {
        unreachable!()
    };
    claim.raffle = pk(OTHER);
    let stored = tx(3, 11, vec![claimed(20, 0, 2, 30)]);
    let read = tx(3, 11, vec![claim_there]);

    record_all(&pool, &[&here, &there, &read]).await;
    let expected = snapshot(&pool, false).await;
    clear(&pool).await;

    record_all(&pool, &[&here, &there, &stored]).await;
    let raffles::Settled::Replaced(replaced) = finalize(&pool, &read).await else {
        panic!("another event at index 0");
    };
    let mut both = vec![pk(RAFFLE), pk(OTHER)];
    both.sort();
    assert_eq!(replaced.flagged, both);
    let dirty: Vec<String> = raffles::dirty_addresses(&pool, 10, &[]).await.unwrap();
    assert_eq!(dirty.len(), 2);
    settle(&pool).await;
    assert_eq!(snapshot(&pool, false).await, expected);
}

/// A signature the finalized chain does not have emitted nothing: its events
/// go, and the rebuild takes what they did out of the rows.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_signature_the_chain_does_not_have_is_removed(pool: PgPool) {
    let life = drawn_raffle();
    record_all(&pool, &[&life[0], &life[1]]).await;
    let expected = snapshot(&pool, false).await;
    let before = address(&pool).await;
    record(&pool, &life[2]).await;
    assert_eq!(raffles_at(&pool).await, [("active".to_string(), 3, false)]);
    assert!(address(&pool).await.0 > before.0);

    assert!(raffles::holds(&pool, &sig(3)).await.unwrap());
    let removed = raffles::remove(&pool, &sig(3), Some(12)).await.unwrap();
    assert_eq!(
        removed,
        raffles::Removal::Removed(raffles::Replacement {
            removed: 1,
            inserted: 0,
            flagged: vec![pk(RAFFLE)],
            mirror_flagged: false,
        })
    );
    assert!(!raffles::holds(&pool, &sig(3)).await.unwrap());
    // The rows still show the claim until the address is folded again.
    assert_eq!(raffles_at(&pool).await, [("active".to_string(), 3, false)]);
    settle(&pool).await;
    assert_eq!(snapshot(&pool, false).await, expected);
    // The address too is where the log without it leaves it: an event of a
    // slot between the two is in order again.
    assert_eq!(address(&pool).await, before);

    // Nothing held, nothing done: not a row touched, not an address flagged.
    let before = snapshot(&pool, true).await;
    for unknown in [sig(3), sig(99)] {
        for seen_at in [None, Some(12)] {
            assert_eq!(
                raffles::remove(&pool, &unknown, seen_at).await.unwrap(),
                raffles::Removal::NotHeld
            );
        }
    }
    assert!(!address(&pool).await.1);
    assert_eq!(snapshot(&pool, true).await, before);

    // A failed transaction is the same thing to the log: a reading of no
    // event, of a transaction that emitted none.
    record(&pool, &life[2]).await;
    let failed = tx(3, 12, vec![]);
    let settled = raffles::settle(&pool, &finalized(&failed, 0))
        .await
        .unwrap()
        .settled;
    assert!(
        matches!(&settled, raffles::Settled::Replaced(r) if (r.removed, r.inserted) == (1, 0)),
        "{settled:?}"
    );
    settle(&pool).await;
    assert_eq!(snapshot(&pool, false).await, expected);
    // And one the log holds nothing of takes no lock and writes no row.
    let settled = raffles::settle(&pool, &finalized(&tx(9, 30, vec![]), 0))
        .await
        .unwrap()
        .settled;
    assert_eq!(settled, raffles::Settled::Recorded(Recorded::default()));
}

/// A config or registry event that is replaced or removed flags the mirror
/// again, even one read after the event's slot: that read may have been of
/// the fork the event ran on.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_replaced_registry_event_flags_the_mirror_whatever_it_was_read_at(pool: PgPool) {
    record(&pool, &tx(1, 50, vec![creator_added(40)])).await;
    let read = |slot: i64| Snapshot {
        read_slot: slot,
        config: None,
        creators: vec![],
        prizes: vec![],
    };
    assert_eq!(
        mirror::replace(&pool, &read(60)).await.unwrap(),
        Replaced::Written
    );
    assert!(!mirror::state(&pool).await.unwrap().dirty);

    // The finalized chain has it two slots on.
    let raffles::Settled::Replaced(replaced) =
        finalize(&pool, &tx(1, 52, vec![creator_added(40)])).await
    else {
        panic!("the signature at another slot");
    };
    assert!(replaced.mirror_flagged);
    assert!(replaced.flagged.is_empty());
    let state = mirror::state(&pool).await.unwrap();
    assert_eq!(
        (state.dirty, state.flagged_slot, state.read_slot),
        (true, Some(52), Some(60))
    );

    assert_eq!(
        mirror::replace(&pool, &read(61)).await.unwrap(),
        Replaced::Written
    );
    assert!(!mirror::state(&pool).await.unwrap().dirty);

    // Or does not have it at all.
    let raffles::Removal::Removed(removed) =
        raffles::remove(&pool, &sig(1), Some(52)).await.unwrap()
    else {
        panic!("the log holds it in slot 52");
    };
    assert!(removed.mirror_flagged);
    assert_eq!(removed.removed, 1);
    let state = mirror::state(&pool).await.unwrap();
    assert_eq!((state.dirty, state.flagged_slot), (true, Some(52)));
}

/// What the sweep asks the log after a run: the signatures it holds in the
/// slots the run covered, both ends included.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_log_lists_its_signatures_by_slot(pool: PgPool) {
    let life = drawn_raffle();
    record_all(&pool, &life.iter().collect::<Vec<_>>()).await;
    // One signature with two events is one signature.
    record(
        &pool,
        &tx(9, 12, vec![creator_added(40), creator_added(41)]),
    )
    .await;

    let mut at_twelve = vec![(sig(3), 12), (sig(9), 12)];
    at_twelve.sort();
    let mut expected = vec![(sig(2), 11)];
    expected.extend(at_twelve);
    expected.push((sig(4), 20));
    assert_eq!(
        raffles::signatures_between(&pool, 11, 20).await.unwrap(),
        expected
    );
    assert_eq!(
        raffles::signatures_between(&pool, 25, 99).await.unwrap(),
        []
    );
    assert_eq!(
        raffles::signatures_between(&pool, 24, 24).await.unwrap(),
        [(sig(8), 24)]
    );
}

/// The sweep's row: due until a run says how it ended, and a checkpoint that
/// never moves back, whichever of two ingesters writes it last.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_sweeps_checkpoint_only_moves_forward(pool: PgPool) {
    use raffles::sweep::{self, Checkpoint, Finished, LastRun};
    let program = pk(77);
    let checkpoint = |signature: u8, slot: i64| Checkpoint {
        signature: sig(signature),
        slot,
    };
    let held = |pool: PgPool| {
        let program = program.clone();
        async move {
            let state = sweep::state(&pool, &program).await.unwrap().unwrap();
            state.checkpoint
        }
    };

    assert_eq!(
        sweep::last_run(&pool, &program).await.unwrap(),
        LastRun::Never
    );
    assert_eq!(sweep::state(&pool, &program).await.unwrap(), None);
    // Nothing to move before a run began.
    sweep::advance(&pool, &program, &checkpoint(1, 10), 1, &[])
        .await
        .unwrap();
    assert_eq!(sweep::state(&pool, &program).await.unwrap(), None);

    let started = at(1);
    sweep::begin(&pool, &program, started).await.unwrap();
    assert_eq!(
        sweep::last_run(&pool, &program).await.unwrap(),
        LastRun::Unfinished
    );
    let state = sweep::state(&pool, &program).await.unwrap().unwrap();
    assert_eq!(
        (
            state.checkpoint.clone(),
            state.status.as_str(),
            state.started_at
        ),
        (None, "running", Some(started))
    );

    sweep::advance(&pool, &program, &checkpoint(1, 10), 1, &[])
        .await
        .unwrap();
    assert_eq!(held(pool.clone()).await, Some(checkpoint(1, 10)));
    // Later in the same slot.
    sweep::advance(&pool, &program, &checkpoint(2, 10), 10, &[])
        .await
        .unwrap();
    assert_eq!(held(pool.clone()).await, Some(checkpoint(2, 10)));
    // The ingester that is behind does not take it back.
    sweep::advance(&pool, &program, &checkpoint(3, 9), 1, &[])
        .await
        .unwrap();
    assert_eq!(held(pool.clone()).await, Some(checkpoint(2, 10)));

    let ended = at(2);
    let finished = Finished {
        status: "done",
        progress: serde_json::json!({"corrections": 0}),
        last_error: None,
        finished_at: Some(ended),
    };
    assert!(sweep::finish(&pool, &program, started, &finished)
        .await
        .unwrap());
    assert_eq!(
        sweep::last_run(&pool, &program).await.unwrap(),
        LastRun::Finished(ended)
    );
    let state = sweep::state(&pool, &program).await.unwrap().unwrap();
    assert_eq!(state.status, "done");
    assert_eq!(state.progress["corrections"], 0);

    // The next run starts from where the last one got to.
    sweep::begin(&pool, &program, at(3)).await.unwrap();
    assert_eq!(
        sweep::last_run(&pool, &program).await.unwrap(),
        LastRun::Unfinished
    );
    assert_eq!(held(pool.clone()).await, Some(checkpoint(2, 10)));
    // One that was cut short, or failed, leaves the checkpoint where it was.
    let failed = Finished {
        status: "failed",
        progress: serde_json::json!({}),
        last_error: Some("no answer".into()),
        finished_at: Some(at(4)),
    };
    assert!(sweep::finish(&pool, &program, at(3), &failed)
        .await
        .unwrap());
    let state = sweep::state(&pool, &program).await.unwrap().unwrap();
    assert_eq!(state.last_error.as_deref(), Some("no answer"));
    assert_eq!(state.checkpoint, Some(checkpoint(2, 10)));

    // An empty log has nothing for the checkpoint to pass unasked.
    assert!(pending(&pool).await.is_empty());
    let unverified = sweep::advance(&pool, &program, &checkpoint(4, 11), 11, &[])
        .await
        .unwrap();
    assert!(unverified.is_empty());
    let cursor: serde_json::Value = sqlx::query_scalar("SELECT cursor FROM raffle_job_state")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(cursor, serde_json::json!({"signature": sig(4), "slot": 11}));

    // Another program's row is another sweep's.
    assert_eq!(
        sweep::last_run(&pool, &pk(78)).await.unwrap(),
        LastRun::Never
    );

    // A cursor that is no checkpoint is an error, never "start from the
    // program's first slot" — and the schedule can still read the row.
    sqlx::query("UPDATE raffle_job_state SET cursor = '{\"slot\": \"ten\"}'::jsonb")
        .execute(&pool)
        .await
        .unwrap();
    let err = sweep::state(&pool, &program).await.unwrap_err();
    assert!(format!("{err:#}").contains("is no checkpoint"), "{err:#}");
    // Half of one, or a field the sweep never wrote, is no checkpoint either.
    for cursor in [
        serde_json::json!({"slot": 10}),
        serde_json::json!({"signature": sig(1)}),
        serde_json::json!({"signature": sig(1), "slot": 10, "until": sig(2)}),
        serde_json::json!({"signature": sig(1), "slot": 10, "pending": [sig(2)]}),
    ] {
        sqlx::query("UPDATE raffle_job_state SET cursor = $1")
            .bind(&cursor)
            .execute(&pool)
            .await
            .unwrap();
        let err = sweep::state(&pool, &program).await.unwrap_err();
        assert!(format!("{err:#}").contains("is no checkpoint"), "{cursor}");
    }
    // An empty one is no checkpoint yet, and no error: what a reset by hand
    // leaves.
    sqlx::query("UPDATE raffle_job_state SET cursor = '{}'::jsonb")
        .execute(&pool)
        .await
        .unwrap();
    let state = sweep::state(&pool, &program).await.unwrap().unwrap();
    assert_eq!(state.checkpoint, None);
    assert_eq!(
        sweep::last_run(&pool, &program).await.unwrap(),
        LastRun::Finished(at(4))
    );
}

/// What the sweep still has to ask after by name, as a set.
async fn pending(pool: &PgPool) -> std::collections::BTreeSet<String> {
    raffles::sweep::pending(pool)
        .await
        .unwrap()
        .into_iter()
        .map(|pending| pending.signature)
        .collect()
}

/// A signature a run held against the chain, with `events` of it in the log.
fn verified(signature: u8, events: usize) -> raffles::sweep::Verified {
    raffles::sweep::Verified {
        signature: sig(signature),
        events,
    }
}

/// An event of `signature` in `slot`, stored by a writer that does nothing
/// but insert it: no lock, no look at the sweep. Any release's, the ones
/// from before the sweep included.
async fn insert_as_any_writer(pool: &PgPool, signature: u8, index: i32, slot: i64) {
    sqlx::query(
        "INSERT INTO raffle_events \
            (signature, event_index, slot, block_time, name, raffle, data, source) \
         SELECT $1, $2, $3, block_time, name, raffle, data, source FROM raffle_events LIMIT 1",
    )
    .bind(sig(signature))
    .bind(index)
    .bind(slot)
    .execute(pool)
    .await
    .unwrap();
}

/// The signatures of `seeds`, as [`pending`] gives them.
fn sigs(seeds: &[u8]) -> std::collections::BTreeSet<String> {
    seeds.iter().map(|seed| sig(*seed)).collect()
}

/// No run reads a slot the checkpoint has passed. So the checkpoint passes a
/// slot only with every signature the log holds there either just verified or
/// on the list, a delivery that stores an event behind it puts itself on the
/// list, and a signature leaves the list only in the transaction that settles
/// or removes it — whichever of two runs gets there.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_checkpoint_passes_no_signature_unasked(pool: PgPool) {
    use raffles::sweep::{self, Checkpoint};
    let program = pk(77);
    let checkpoint = |signature: u8, slot: i64| Checkpoint {
        signature: sig(signature),
        slot,
    };
    let create = tx(1, 10, vec![created("asked")]);
    let stray = tx(2, 11, vec![claimed(20, 0, 2, 30)]);
    let above = tx(3, 12, vec![claimed(21, 2, 1, 31)]);
    record_all(&pool, &[&create, &stray, &above]).await;
    sweep::begin(&pool, &program, at(1)).await.unwrap();
    // Before a run has read a slot nothing is behind anything.
    assert!(pending(&pool).await.is_empty());

    // The create was held against the chain; the claim in slot 11 was in no
    // listing. Slot 12 is not passed, and its signature is not asked after.
    let unverified = sweep::advance(&pool, &program, &checkpoint(2, 11), 1, &[verified(1, 1)])
        .await
        .unwrap();
    assert_eq!(unverified, [sig(2)]);
    assert_eq!(pending(&pool).await, sigs(&[2]));

    // A delivery that stores an event behind the checkpoint is on the list
    // by the time it commits.
    let late = tx(4, 11, vec![claimed(22, 3, 1, 32)]);
    assert_eq!(record(&pool, &late).await.inserted, 1);
    assert_eq!(pending(&pool).await, sigs(&[2, 4]));
    // One that stores nothing is not, and neither is one ahead of it.
    assert_eq!(record(&pool, &create).await.inserted, 0);
    record(&pool, &tx(5, 12, vec![claimed(23, 4, 1, 33)])).await;
    assert_eq!(pending(&pool).await, sigs(&[2, 4]));

    // A run that is behind — another ingester's, during a deploy — moves
    // nothing back and drops nothing from the list. What it could not verify
    // itself goes on it, which costs a look.
    let unverified = sweep::advance(&pool, &program, &checkpoint(9, 10), 1, &[])
        .await
        .unwrap();
    assert_eq!(unverified, [sig(1)]);
    assert_eq!(
        sweep::state(&pool, &program)
            .await
            .unwrap()
            .unwrap()
            .checkpoint,
        Some(checkpoint(2, 11))
    );
    assert_eq!(pending(&pool).await, sigs(&[1, 2, 4]));

    // Settled: off the list, in the transaction that held it against the
    // chain. Here the chain has what the log has.
    let settled = finalize(&pool, &create).await;
    assert!(matches!(&settled, raffles::Settled::Recorded(r) if r.inserted == 0));
    assert_eq!(pending(&pool).await, sigs(&[2, 4]));

    // Removed: only the execution the caller asked the chain about. The log
    // holding it in another slot than that, or where the caller saw nothing,
    // is another writer's since, and it stays, on the list too.
    for seen_at in [Some(10), None] {
        assert_eq!(
            raffles::remove(&pool, &sig(2), seen_at).await.unwrap(),
            raffles::Removal::Moved
        );
    }
    assert!(raffles::holds(&pool, &sig(2)).await.unwrap());
    assert_eq!(pending(&pool).await, sigs(&[2, 4]));
    assert!(matches!(
        raffles::remove(&pool, &sig(2), Some(11)).await.unwrap(),
        raffles::Removal::Removed(r) if r.removed == 1
    ));
    assert_eq!(pending(&pool).await, sigs(&[4]));

    // The chain has the late one without events: they go, and so does its
    // place on the list.
    let settled = raffles::settle(&pool, &finalized(&tx(4, 11, vec![]), 0))
        .await
        .unwrap()
        .settled;
    assert!(matches!(&settled, raffles::Settled::Replaced(r) if r.removed == 1));
    assert!(pending(&pool).await.is_empty());

    // And it is written back by a delivery that comes after all that: on the
    // list again, for the next run.
    assert_eq!(record(&pool, &late).await.inserted, 1);
    assert_eq!(pending(&pool).await, sigs(&[4]));
    // A signature on the list that the log no longer holds has nothing to
    // be held against the chain: either writer takes it off.
    sqlx::query("DELETE FROM raffle_events WHERE signature = $1")
        .bind(sig(4))
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        raffles::remove(&pool, &sig(4), None).await.unwrap(),
        raffles::Removal::NotHeld
    );
    assert!(pending(&pool).await.is_empty());
    assert_eq!(record(&pool, &late).await.inserted, 1);
    sqlx::query("DELETE FROM raffle_events WHERE signature = $1")
        .bind(sig(4))
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(pending(&pool).await, sigs(&[4]));
    let settled = raffles::settle(&pool, &finalized(&tx(4, 11, vec![]), 0))
        .await
        .unwrap()
        .settled;
    assert_eq!(settled, raffles::Settled::Recorded(Recorded::default()));
    assert!(pending(&pool).await.is_empty());
}

/// The checkpoint's move and the look an insert takes at it take turns. An
/// insert that has not committed when the checkpoint is about to pass its
/// slot is waited for, and then its signature is found in the log. The insert
/// is a bare one, so the lock is the trigger's: the class it names is the one
/// `advance` takes.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_checkpoint_waits_for_a_delivery_under_way(pool: PgPool) {
    use raffles::sweep::{self, Checkpoint};
    let program = pk(77);
    sweep::begin(&pool, &program, at(1)).await.unwrap();
    record(&pool, &tx(1, 10, vec![created("turns")])).await;

    // A delivery whose event is in the slot the checkpoint is about to pass,
    // and which has not committed.
    let mut delivery = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO raffle_events (signature, event_index, slot, block_time, name, raffle, data, source) \
         SELECT $1, 0, 11, block_time, name, raffle, data, source FROM raffle_events LIMIT 1",
    )
    .bind(sig(2))
    .execute(&mut *delivery)
    .await
    .unwrap();

    let moving = tokio::spawn({
        let (pool, program) = (pool.clone(), program.clone());
        async move {
            let reached = Checkpoint {
                signature: sig(1),
                slot: 11,
            };
            sweep::advance(&pool, &program, &reached, 1, &[verified(1, 1)])
                .await
                .unwrap()
        }
    });
    until_waiting(&pool, "pg_advisory_xact_lock($1, 0)").await;
    assert!(!moving.is_finished());
    delivery.commit().await.unwrap();

    assert_eq!(moving.await.unwrap(), [sig(2)]);
    assert_eq!(pending(&pool).await, sigs(&[2]));
}

/// A writer that knows nothing of the sweep is held to it all the same: the
/// release from before it runs beside this one for the length of a deploy,
/// and in its place after a rollback, and what it stores behind the
/// checkpoint is asked after like anything else. The list is the log's own
/// doing, by a trigger, and not the writer's.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_writer_from_before_the_sweep_is_asked_after_too(pool: PgPool) {
    use raffles::sweep::{self, Checkpoint};
    let program = pk(77);
    record(&pool, &tx(1, 10, vec![created("any writer")])).await;
    // Before there is a sweep there is nothing to be behind.
    insert_as_any_writer(&pool, 2, 0, 10).await;
    assert!(pending(&pool).await.is_empty());

    sweep::begin(&pool, &program, at(1)).await.unwrap();
    // Nor before its first run has passed a slot.
    insert_as_any_writer(&pool, 3, 0, 10).await;
    assert!(pending(&pool).await.is_empty());
    let reached = Checkpoint {
        signature: sig(3),
        slot: 11,
    };
    let all = [verified(1, 1), verified(2, 1), verified(3, 1)];
    sweep::advance(&pool, &program, &reached, 1, &all)
        .await
        .unwrap();
    assert!(pending(&pool).await.is_empty());

    // Behind the checkpoint, and in its slot: on the list, once, however
    // many events. Ahead of it: the next run's to read.
    insert_as_any_writer(&pool, 4, 0, 9).await;
    insert_as_any_writer(&pool, 5, 0, 11).await;
    insert_as_any_writer(&pool, 5, 1, 11).await;
    insert_as_any_writer(&pool, 6, 0, 12).await;
    assert_eq!(pending(&pool).await, sigs(&[4, 5]));

    // An insert that is rolled back leaves nothing on it.
    let mut undone = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO raffle_events (signature, event_index, slot, block_time, name, raffle, data, source) \
         SELECT $1, 0, 11, block_time, name, raffle, data, source FROM raffle_events LIMIT 1",
    )
    .bind(sig(7))
    .execute(&mut *undone)
    .await
    .unwrap();
    undone.rollback().await.unwrap();
    assert_eq!(pending(&pool).await, sigs(&[4, 5]));

    // A cursor nobody can read has passed every slot, as far as a writer can
    // tell: a look too many, and nothing lost while it is mended.
    sqlx::query("UPDATE raffle_job_state SET cursor = '{\"slot\": \"ten\"}'::jsonb")
        .execute(&pool)
        .await
        .unwrap();
    insert_as_any_writer(&pool, 8, 0, 1_000).await;
    assert_eq!(pending(&pool).await, sigs(&[4, 5, 8]));
    // And one with no checkpoint has passed none.
    sqlx::query("UPDATE raffle_job_state SET cursor = '{}'::jsonb")
        .execute(&pool)
        .await
        .unwrap();
    insert_as_any_writer(&pool, 9, 0, 1).await;
    assert_eq!(pending(&pool).await, sigs(&[4, 5, 8]));
}

/// A signature the run verified can still gain an event before the
/// checkpoint passes its slot: a delivery may add one at an index the
/// finalized reading had none at, and the checkpoint is not past the slot
/// yet, so nothing tells the sweep of it. The checkpoint takes a signature as
/// verified only while the log holds as many events of it as were verified;
/// otherwise it is asked after, and the finalized reading settles it.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_signature_added_to_since_it_was_verified_is_asked_after(pool: PgPool) {
    use raffles::sweep::{self, Checkpoint};
    let program = pk(77);
    let reached = |signature: u8, slot: i64| Checkpoint {
        signature: sig(signature),
        slot,
    };
    sweep::begin(&pool, &program, at(1)).await.unwrap();
    record(&pool, &tx(1, 10, vec![created("counted")])).await;

    // The chain has one claim in each of two transactions, and the run holds
    // both against it.
    let first = tx(2, 11, vec![claimed(20, 0, 2, 30)]);
    let second = tx(3, 11, vec![claimed(21, 2, 1, 31)]);
    let mut held = Vec::new();
    for transaction in [&first, &second] {
        let settlement = raffles::settle(&pool, &finalized(transaction, 1))
            .await
            .unwrap();
        assert!(matches!(&settlement.settled, raffles::Settled::Recorded(r) if r.inserted == 1));
        held.push(settlement.held);
    }
    assert_eq!(held, [1, 1]);

    // Before the checkpoint moves, a delivery adds an event to the second:
    // one the finalized reading did not have. It is not behind the
    // checkpoint, so it is not on the list by its own doing.
    let more = tx(3, 11, vec![claimed(21, 2, 1, 31), claimed(22, 3, 1, 32)]);
    assert_eq!(record(&pool, &more).await.inserted, 1);
    assert!(pending(&pool).await.is_empty());

    // The name alone would pass it. The number does not: the one left as it
    // was verified is passed, the other is asked after.
    let unverified = sweep::advance(
        &pool,
        &program,
        &reached(3, 11),
        11,
        &[verified(2, held[0]), verified(3, held[1])],
    )
    .await
    .unwrap();
    assert_eq!(unverified, [sig(3)]);
    assert_eq!(pending(&pool).await, sigs(&[3]));

    // Asked after, the finalized reading stands: the transaction emitted one
    // event, and the one at index 1 is none of its.
    let settlement = raffles::settle(&pool, &finalized(&second, 1))
        .await
        .unwrap();
    assert!(
        matches!(&settlement.settled, raffles::Settled::Replaced(r) if (r.removed, r.inserted) == (2, 1)),
        "{settlement:?}"
    );
    assert_eq!(settlement.held, 1);
    assert_eq!(logged(&pool, 3).await.len(), 1);
    assert!(pending(&pool).await.is_empty());

    // What the reading says nothing against is counted with it: a stored
    // event of a later release's, below the number the transaction emitted.
    let settlement = raffles::settle(&pool, &finalized(&tx(3, 11, vec![]), 1))
        .await
        .unwrap();
    assert_eq!(settlement.held, 1);
    // And of a signature the log holds nothing of there is nothing to count.
    let settlement = raffles::settle(&pool, &finalized(&tx(9, 11, vec![]), 0))
        .await
        .unwrap();
    assert_eq!(settlement.held, 0);
}

/// README's two statements for moving the sweep's checkpoint back by hand
/// ("Moving the checkpoint by hand"), as written there but for the slot,
/// which is bound here. Both move the checkpoint alone: what is still to be
/// asked after names signatures behind wherever it is put, and is not theirs
/// to touch. And the second one starts from the program's first slot where
/// the log has nothing from before the slot asked for, where it would
/// otherwise change nothing.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_checkpoint_is_moved_back_by_hand_without_losing_the_list(pool: PgPool) {
    use raffles::sweep::{self, Checkpoint, Finished, LastRun};
    const FROM_THE_FIRST_SLOT: &str = "UPDATE raffle_job_state \
           SET cursor = '{}'::jsonb, finished_at = NULL \
         WHERE kind = 'signature_sweep'";
    const FROM_ONE_SLOT_ON: &str = "UPDATE raffle_job_state \
           SET cursor = coalesce( \
                   (SELECT jsonb_build_object('signature', e.signature, 'slot', e.slot) \
                      FROM raffle_events e \
                     WHERE e.slot < $1 \
                     ORDER BY e.slot DESC LIMIT 1), \
                   '{}'::jsonb), \
               finished_at = NULL \
         WHERE kind = 'signature_sweep'";
    let program = pk(77);
    let reached = |signature: u8, slot: i64| Checkpoint {
        signature: sig(signature),
        slot,
    };
    let state = |pool: PgPool| {
        let program = program.clone();
        async move {
            let state = sweep::state(&pool, &program).await.unwrap().unwrap();
            (state.checkpoint, pending(&pool).await)
        }
    };
    let done = Finished {
        status: "done",
        progress: serde_json::json!({}),
        last_error: None,
        finished_at: Some(at(2)),
    };

    record_all(
        &pool,
        &[
            &tx(1, 10, vec![created("by hand")]),
            &tx(2, 11, vec![claimed(20, 0, 2, 30)]),
            &tx(3, 12, vec![claimed(21, 2, 1, 31)]),
        ],
    )
    .await;
    let seen = [verified(1, 1), verified(3, 1)];
    sweep::begin(&pool, &program, at(1)).await.unwrap();
    sweep::advance(&pool, &program, &reached(3, 12), 1, &seen)
        .await
        .unwrap();
    assert!(sweep::finish(&pool, &program, at(1), &done).await.unwrap());
    assert_eq!(
        state(pool.clone()).await,
        (Some(reached(3, 12)), sigs(&[2]))
    );

    // From slot 12 on: onto the newest transaction the log has before it.
    sqlx::query(FROM_ONE_SLOT_ON)
        .bind(12_i64)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        state(pool.clone()).await,
        (Some(reached(2, 11)), sigs(&[2]))
    );
    // Due at once.
    assert_eq!(
        sweep::last_run(&pool, &program).await.unwrap(),
        LastRun::Unfinished
    );

    // From a slot the log has nothing before: the program's first slot, and
    // not the checkpoint left where it was.
    sqlx::query(FROM_ONE_SLOT_ON)
        .bind(10_i64)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(state(pool.clone()).await, (None, sigs(&[2])));

    sweep::advance(&pool, &program, &reached(3, 12), 1, &seen)
        .await
        .unwrap();
    assert!(sweep::finish(&pool, &program, at(1), &done).await.unwrap());
    sqlx::query(FROM_THE_FIRST_SLOT)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(state(pool.clone()).await, (None, sigs(&[2])));
    assert_eq!(
        sweep::last_run(&pool, &program).await.unwrap(),
        LastRun::Unfinished
    );
}

/// Two ingesters sweep side by side during a deploy, and the row is the run's
/// that began last. One that began before it does not end the row, well or
/// badly: the job stays due at once, as it is while a run is under way, so
/// the later run cut short is never taken for one that ended.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn a_run_ends_the_row_only_while_it_is_the_last_that_began(pool: PgPool) {
    use raffles::sweep::{self, Finished, LastRun};
    let program = pk(77);
    let ended = |status: &'static str, when: i64| Finished {
        status,
        progress: serde_json::json!({ "ended": status }),
        last_error: (status == "failed").then(|| "no answer".to_string()),
        finished_at: Some(at(when)),
    };
    let row = || async {
        let state = sweep::state(&pool, &program).await.unwrap().unwrap();
        (
            state.status,
            state.progress,
            state.last_error,
            state.started_at,
            state.finished_at,
        )
    };

    // No run began, so there is no row to end.
    assert!(!sweep::finish(&pool, &program, at(1), &ended("done", 2))
        .await
        .unwrap());
    assert_eq!(sweep::state(&pool, &program).await.unwrap(), None);

    sweep::begin(&pool, &program, at(1)).await.unwrap();
    sweep::begin(&pool, &program, at(2)).await.unwrap();
    let under_way = row().await;
    assert_eq!(
        (under_way.0.as_str(), under_way.3, under_way.4),
        ("running", Some(at(2)), None)
    );
    for outcome in [ended("done", 3), ended("failed", 3)] {
        assert!(!sweep::finish(&pool, &program, at(1), &outcome)
            .await
            .unwrap());
        assert_eq!(row().await, under_way);
        assert_eq!(
            sweep::last_run(&pool, &program).await.unwrap(),
            LastRun::Unfinished
        );
    }

    // The one that began last ends it.
    assert!(sweep::finish(&pool, &program, at(2), &ended("done", 4))
        .await
        .unwrap());
    assert_eq!(
        sweep::last_run(&pool, &program).await.unwrap(),
        LastRun::Finished(at(4))
    );
    // And the other one, ending after that, still changes nothing.
    let ended_by_the_last = row().await;
    assert!(!sweep::finish(&pool, &program, at(1), &ended("failed", 5))
        .await
        .unwrap());
    assert_eq!(row().await, ended_by_the_last);
}

/// README's statement for the addresses a rollback past the sweep leaves with
/// an `applied_slot` ahead of their log ("After a rollback past the sweep"),
/// as written there. The rebuild of a release from before the sweep keeps the
/// greater slot, the log having only grown until then, so an address the
/// sweep took the newest event from comes out of it clean with that event's
/// slot. That is a delay and no loss: an event arriving at a slot below it is
/// stored and folded by one more rebuild. And the statement flags such an
/// address, and no other, for the rebuild that puts it right, after which an
/// event of a slot in between is applied as it arrives.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn an_applied_slot_left_ahead_of_the_log_is_put_right_by_a_rebuild(pool: PgPool) {
    const FLAG_THE_ONES_AHEAD: &str = "UPDATE raffle_addresses a \
           SET dirty = true, flagged_at = now() \
         WHERE NOT a.dirty \
           AND a.applied_slot > coalesce( \
                   (SELECT max(e.slot) FROM raffle_events e WHERE e.raffle = a.address), \
                   -1)";
    // As the older release's rebuild leaves the address: clean, at the slot
    // of the event the sweep removed.
    let left_ahead = |slot: i64| {
        let pool = pool.clone();
        async move {
            sqlx::query("UPDATE raffle_addresses SET applied_slot = $2 WHERE address = $1")
                .bind(pk(RAFFLE))
                .bind(slot)
                .execute(&pool)
                .await
                .unwrap();
        }
    };
    let flag = || async {
        sqlx::query(FLAG_THE_ONES_AHEAD)
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected()
    };

    // What the rows come to with the log in order.
    let life = drawn_raffle();
    record_all(&pool, &[&life[0], &life[1], &life[2]]).await;
    let in_order = snapshot(&pool, false).await;
    clear(&pool).await;

    // A claim at slot 20 that the chain does not have, removed and rebuilt.
    let stray = tx(9, 20, vec![claimed(22, 3, 1, 32)]);
    record_all(&pool, &[&life[0], &life[1], &stray]).await;
    assert_eq!(address(&pool).await, (Some(20), false));
    raffles::remove(&pool, &sig(9), Some(20)).await.unwrap();
    settle(&pool).await;
    assert_eq!(address(&pool).await, (Some(11), false));
    // Nothing is ahead of its log, so the statement flags nothing.
    assert_eq!(flag().await, 0);

    // Left ahead, the address sends an event of a slot in between to a
    // rebuild, where it would have been applied. Nothing of it is lost.
    left_ahead(20).await;
    let late = record(&pool, &life[2]).await;
    assert_eq!((late.applied, late.deferred), (0, 1));
    assert_eq!(late.flagged, [pk(RAFFLE)]);
    settle(&pool).await;
    assert_eq!(snapshot(&pool, false).await, in_order);
    assert_eq!(address(&pool).await, (Some(12), false));

    // The statement, before any such event comes: the address is flagged and
    // rebuilt, and the next event of a slot in between is applied as it
    // arrives.
    left_ahead(20).await;
    assert_eq!(flag().await, 1);
    assert_eq!(address(&pool).await, (Some(20), true));
    // One already flagged has its rebuild due and is left as it is.
    assert_eq!(flag().await, 0);
    settle(&pool).await;
    assert_eq!(address(&pool).await, (Some(12), false));
    let next = record(&pool, &tx(10, 15, vec![claimed(22, 3, 1, 32)])).await;
    assert_eq!((next.applied, next.deferred), (1, 0));
    assert_eq!(address(&pool).await, (Some(15), false));
}

/// What is still to be asked after is asked in turns. A signature fetched for
/// nothing goes to the back, behind every one not asked after since, so the
/// ones a node gives no last word on cannot keep a run's budget from the
/// rest.
#[sqlx::test]
#[ignore = "needs DATABASE_URL"]
async fn the_list_is_asked_in_turns(pool: PgPool) {
    use raffles::sweep::{self, Checkpoint};
    let program = pk(77);
    let turns = || async {
        let pending = sweep::pending(&pool).await.unwrap();
        pending
            .into_iter()
            .map(|p| (p.signature, p.asked_at.is_some()))
            .collect::<Vec<_>>()
    };
    record_all(
        &pool,
        &[
            &tx(1, 10, vec![created("turns")]),
            &tx(2, 11, vec![claimed(20, 0, 2, 30)]),
            &tx(3, 12, vec![claimed(21, 2, 1, 31)]),
            &tx(4, 13, vec![claimed(22, 3, 1, 32)]),
        ],
    )
    .await;
    sweep::begin(&pool, &program, at(1)).await.unwrap();
    let reached = Checkpoint {
        signature: sig(3),
        slot: 12,
    };
    sweep::advance(
        &pool,
        &program,
        &reached,
        1,
        &[verified(1, 1), verified(3, 1)],
    )
    .await
    .unwrap();
    assert_eq!(turns().await, [(sig(2), false)]);

    // Two more behind the checkpoint, from a lane: on the list in the order
    // they came, none of them asked after yet.
    insert_as_any_writer(&pool, 5, 0, 11).await;
    insert_as_any_writer(&pool, 6, 0, 11).await;
    assert_eq!(
        turns().await,
        [(sig(2), false), (sig(5), false), (sig(6), false)]
    );
    // Fetched for nothing: to the back, each behind the one before it.
    sweep::asked(&pool, &sig(2)).await.unwrap();
    assert_eq!(
        turns().await,
        [(sig(5), false), (sig(6), false), (sig(2), true)]
    );
    sweep::asked(&pool, &sig(5)).await.unwrap();
    assert_eq!(
        turns().await,
        [(sig(6), false), (sig(2), true), (sig(5), true)]
    );
    sweep::asked(&pool, &sig(2)).await.unwrap();
    assert_eq!(
        turns().await,
        [(sig(6), false), (sig(5), true), (sig(2), true)]
    );
    // One above the checkpoint, asked after from the log, has a turn to keep
    // too: it is on the list from then on.
    sweep::asked(&pool, &sig(4)).await.unwrap();
    assert_eq!(
        turns().await,
        [
            (sig(6), false),
            (sig(5), true),
            (sig(2), true),
            (sig(4), true)
        ]
    );
    // A delivery of one that is on the list leaves it where it is.
    insert_as_any_writer(&pool, 5, 1, 11).await;
    assert_eq!(turns().await[1], (sig(5), true));

    // Settled, it is off the list; and written behind the checkpoint again,
    // it is one nobody has asked after.
    let settled = finalize(&pool, &tx(2, 11, vec![claimed(20, 0, 2, 30)])).await;
    assert!(matches!(&settled, raffles::Settled::Recorded(r) if r.inserted == 0));
    assert_eq!(
        turns().await,
        [(sig(6), false), (sig(5), true), (sig(4), true)]
    );
    assert!(matches!(
        raffles::remove(&pool, &sig(5), Some(11)).await.unwrap(),
        raffles::Removal::Removed(_)
    ));
    insert_as_any_writer(&pool, 5, 0, 11).await;
    assert_eq!(
        turns().await,
        [(sig(6), false), (sig(5), false), (sig(4), true)]
    );
}
