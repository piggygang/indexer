//! The fold: what one event does to the projections of its address.
//!
//! The writer runs it for an event that arrives in order, and the rebuild
//! for every event of an address, so the two cannot disagree. Order inside a
//! slot is unknown, so each step commutes with every other of its slot:
//!
//! - counts that only grow keep the greatest, and `collections_seen` ORs;
//! - the state only moves forward ([`RaffleState::rank`]), so a claim of the
//!   prize applied before the draw it follows still leaves the raffle
//!   Settled;
//! - a claim and the close of its entry accounts write disjoint columns of
//!   one row, whichever creates it. The row keeps the newest close no older
//!   than its last claim: the program closes a raffle's entry accounts only
//!   once it has ended, so in a claim's own slot the close came after it,
//!   and a claim from a later slot opened them again;
//! - what happens once (the draw, the prize leaving, the cancel, the close)
//!   keeps the first that is applied, and on the chain there is only one.
//!
//! What does not commute is the boundary between two raffles at one address.
//! A raffle's create is placed before the rest of its slot and its close
//! after (the rebuild's order). On the chain the raffles at an address follow
//! one another, so an event belongs to the newest one there: if it is open,
//! or closed in the event's own slot (the event ran before that close). The
//! slot that created the newest is the exception while the raffle before it
//! is still open there: that one had to end, give its prize back and close
//! first, and the whole slot decides which raffle each of its events is
//! ([`owners`]). A transaction is one raffle's, except the create's, which
//! splits at the create; what the new raffle cannot do yet, the prize mint
//! and amount, and that a raffle is cancelled, lets its prize go and closes
//! once decide the rest. Transactions none of it tells apart go to the raffle
//! before first, in signature order, and mark both raffles `end_ambiguous`. A
//! claim goes by its range, which follows on from its raffle's entries, and a
//! close of entry accounts by whose accounts it closes ([`entries`]); one
//! either raffle could have made marks both, a claim going to the new raffle
//! and a close to the raffle the claims went to, or else the one before. A
//! transaction that does none of these things is the new raffle's. A slot
//! that reused the address twice is placed between its last two raffles and
//! marks all of them. The newest ends there only when the slot holds a close
//! for every raffle that lived in it, with the slot's last cancel, prize
//! going back and close (created there, it cannot settle); otherwise it is
//! kept open, so that its later events still count, the next raffle created
//! there is marked too, since that newest may have ended before it, and with
//! no close in that later slot the newest closed earlier, with its entry
//! accounts, and takes nothing of it. A close that never arrives therefore
//! leaves its raffle open and takes nothing from the next one, whatever order
//! the next one's events arrive in, but for one: a close missing from a slot
//! that reused the address twice leaves the newest kept open there to take
//! the close of the next slot that reuses the address, which may have been
//! the next raffle's. The same log is also a complete one in which that close
//! was the newest's, so a rebuild of it gives the same answer; the missing
//! close, once it arrives, places it again. Nor does a raffle that ended in
//! an earlier slot take what needs it live: once cancelled or once its prize
//! has left, no claim, draw, cancel or prize claim, and once its prize has
//! left, no reclaim. On the chain those are the next raffle's, whose create
//! has not arrived. (A cleanup or a close it takes, as it would its own late
//! one: nothing in either tells the two raffles apart without refusing some
//! of its own, and the next raffle's older events, arriving after it, flag
//! the address, so the rebuild gives it back.) An event the newest raffle
//! cannot take (it closed or ended in an earlier slot, or there is none) is
//! an orphan: the caller flags the address, and the rebuild that follows
//! places it once its create is in the log. An orphan also shows that a
//! raffle not yet seen was live in its slot, so every event of a later slot
//! is an orphan too until a create is folded: the next raffle's cleanup and
//! close do not go to the one before it either. (The writer leaves every
//! event of the slot that reused an address to the rebuild, as it does a
//! create there and a create at an address holding orphans, so that the
//! answer never depends on the order the events arrived in.)

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgConnection;

use super::event::{to_time, EntriesClaimed, EntryAccountsClosed, Event};
use crate::types::{CancelReason, RaffleState};

/// Where an event sits on the chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct At {
    pub signature: String,
    pub event_index: i32,
    pub slot: i64,
    pub block_time: DateTime<Utc>,
}

/// A raffle at one address, in the order they were created.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Instance {
    pub id: i64,
    pub created_slot: i64,
    /// The slot of its close, once applied.
    pub closed_slot: Option<i64>,
}

pub(crate) enum Applied {
    /// The event changed the raffle it belongs to, or created one.
    Applied,
    /// No raffle at its address is open to take it.
    Orphan,
}

/// The raffles at `address`, oldest first.
pub(crate) async fn instances(
    conn: &mut PgConnection,
    address: &str,
) -> sqlx::Result<Vec<Instance>> {
    let rows: Vec<(i64, i64, Option<i64>)> = sqlx::query_as(
        "SELECT id, created_slot, closed_slot \
           FROM raffles WHERE address = $1 \
          ORDER BY created_slot, created_signature, created_event_index",
    )
    .bind(address)
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(id, created_slot, closed_slot)| Instance {
            id,
            created_slot,
            closed_slot,
        })
        .collect())
}

/// What the fold knows of one address.
#[derive(Debug, Default)]
pub(crate) struct Known {
    /// Its raffles, oldest first.
    pub instances: Vec<Instance>,
    /// The slot of the first event none of them could take since the newest
    /// was created: a raffle whose create is not in the log was live there.
    pub unseen_since: Option<i64>,
}

/// Applies `event`, at `address`, to the raffle it belongs to, and keeps
/// `known` up to date: a create adds a raffle, a close closes one, and an
/// orphan shows a raffle not yet seen.
pub(crate) async fn apply(
    conn: &mut PgConnection,
    address: &str,
    at: &At,
    event: &Event,
    known: &mut Known,
) -> sqlx::Result<Applied> {
    if let Event::RaffleCreated(created) = event {
        let id = create(conn, address, at, created).await?;
        known.instances.push(Instance {
            id,
            created_slot: at.slot,
            closed_slot: None,
        });
        // The unseen raffle, live in an earlier slot, was gone by this one.
        known.unseen_since = None;
        return Ok(Applied::Applied);
    }
    // A raffle whose create is missing was live in an earlier slot, so this
    // event is that one's or a later one's: never one created before it.
    if known.unseen_since.is_some_and(|slot| slot < at.slot) {
        return Ok(Applied::Orphan);
    }
    let applied = place(conn, address, at, event, &mut known.instances).await?;
    if let Applied::Orphan = applied {
        known.unseen_since.get_or_insert(at.slot);
    }
    Ok(applied)
}

/// Applies a non-create `event` to the raffle of `instances` it is, if that
/// one can take it: the newest, or in the slot that reused the address the
/// one the slot shows.
async fn place(
    conn: &mut PgConnection,
    address: &str,
    at: &At,
    event: &Event,
    instances: &mut [Instance],
) -> sqlx::Result<Applied> {
    // A raffle that ended in an earlier slot, by its cancel or by its prize
    // leaving, takes no event that needs it live: that event is a later
    // raffle's, whose create (and the ended one's close) has not arrived.
    // The same slot can: its order is unknown, and the fold commutes there.
    let guard = match event {
        Event::EntriesClaimed(_)
        | Event::DrawRequested(_)
        | Event::WinnerDrawn(_)
        | Event::PrizeClaimed(_)
        | Event::RaffleCancelled(_) => Some(Guard::Live),
        // A cancelled raffle's prize goes back after the cancel, so only the
        // prize leaving ends that reclaim's raffle. A reclaim that settles
        // its raffle is a live one's.
        Event::PrizeReclaimed(e) if e.state == RaffleState::Cancelled => Some(Guard::PrizeOut),
        Event::PrizeReclaimed(_) => Some(Guard::Live),
        _ => None,
    };
    let Some(newest) = instances.len().checked_sub(1) else {
        return Ok(Applied::Orphan);
    };
    // An address reused twice in one slot had three raffles there, and the
    // slot is placed between its last two only: every one of them is marked,
    // since nothing here decides how each ended. Nor does the newest end
    // there: an end it took would refuse its later events.
    let twice = match crowded(instances, at.slot) {
        Some(lived) => {
            let ids: Vec<i64> = lived.iter().map(|instance| instance.id).collect();
            mark(conn, &ids).await?;
            Some(lived.len())
        }
        None => None,
    };
    // Unless the slot holds a close for every raffle that lived in it: then
    // none outlived it, so nothing of a later slot is taken for the newest.
    // Created here, it could not settle, so it was cancelled and its prize
    // went back before it closed: of each of those, the slot's last is its.
    let ends_the_newest = match twice {
        Some(lived) if newest_ends(event) => {
            let rows: Vec<(String, i32, String, Value)> = sqlx::query_as(
                "SELECT signature, event_index, name, data FROM raffle_events \
                  WHERE raffle = $1 AND slot = $2 \
                    AND name IN ('RaffleCancelled', 'PrizeReclaimed', 'RaffleClosed') \
                  ORDER BY signature DESC, event_index DESC",
            )
            .bind(address)
            .bind(at.slot)
            .fetch_all(&mut *conn)
            .await?;
            let mut ends = Vec::with_capacity(rows.len());
            for (signature, index, name, data) in rows {
                let logged = Event::from_stored(&name, data)
                    .map_err(|e| sqlx::Error::Decode(Box::new(e)))?;
                if newest_ends(&logged) {
                    ends.push(((signature, index), logged));
                }
            }
            let closes = ends
                .iter()
                .filter(|(_, logged)| matches!(logged, Event::RaffleClosed(_)))
                .count();
            let key = (at.signature.clone(), at.event_index);
            closes >= lived
                && ends
                    .iter()
                    .find(|(_, logged)| once(logged) == once(event))
                    .is_some_and(|(last, _)| *last == key)
        }
        _ => false,
    };
    // Only one raffle exists at an address at a time, so an older one still
    // open has a close that is missing, or that is in the newest one's
    // creating slot. There the raffle before had to end, give its prize back
    // and close before the address was reused, and which of the two each
    // event of that slot is, the whole slot decides (`reuse_owner`).
    let open = |i: usize| instances[i].closed_slot.is_none();
    let reuse = if reuse_slot(instances, at.slot) {
        let (before, newest) = (instances[newest - 1], instances[newest]);
        // The newest of a slot that reused the address twice, still open:
        // kept open there, since that slot did not close every raffle that
        // lived in it, though it may have closed.
        let kept_open = crowded(instances, before.created_slot).is_some();
        Some(reuse_owner(conn, address, at, event, before, newest, kept_open).await?)
    } else {
        None
    };
    let ends_the_one_before = !ends_the_newest
        && (matches!(reuse, Some((Owner::Before, _)))
            || (twice.is_some() && once(event).is_some()));
    let pair = reuse.map(|_| [instances[newest - 1].id, instances[newest].id]);
    let index = match event {
        _ if ends_the_one_before => Some(newest - 1),
        Event::RaffleClosed(_) if !open(newest) => None,
        Event::RaffleClosed(_) => Some(newest),
        _ if open(newest) || instances[newest].closed_slot == Some(at.slot) => Some(newest),
        _ => None,
    };
    let Some(index) = index else {
        return Ok(Applied::Orphan);
    };
    let target = &mut instances[index];
    let id = target.id;
    match guard {
        None => {
            if let Event::RaffleClosed(_) = event {
                target.closed_slot = Some(at.slot);
            }
        }
        Some(guard) => {
            if !ends_the_one_before && !takes(conn, id, guard, at.slot).await? {
                return Ok(Applied::Orphan);
            }
        }
    }
    let taken = apply_to(conn, id, at, event).await?;
    // A guess leaves either raffle possibly wrong: both are marked.
    if let (Some((_, true)), Some(pair)) = (reuse, pair) {
        mark(conn, &pair).await?;
    }
    // Two claims of one raffle at one start, which only a log missing an
    // event leaves: the raffle is marked, and so is the one before it when
    // either claim is of the slot that reused the address, since there it
    // could have been that one's.
    if let Some(slot) = taken {
        let created = instances[index].created_slot;
        let mut ids = vec![id];
        if index > 0 && (slot == created || at.slot == created) {
            ids.push(instances[index - 1].id);
        }
        mark(conn, &ids).await?;
    }
    Ok(Applied::Applied)
}

/// Marks raffles `ids` `end_ambiguous`.
async fn mark(conn: &mut PgConnection, ids: &[i64]) -> sqlx::Result<()> {
    sqlx::query("UPDATE raffles SET end_ambiguous = true WHERE id = ANY($1)")
        .bind(ids)
        .execute(conn)
        .await?;
    Ok(())
}

/// What a raffle must be to take an event that needs it.
#[derive(Debug, Clone, Copy)]
enum Guard {
    /// Neither cancelled nor its prize gone, before the event's slot.
    Live,
    /// Its prize not gone before the event's slot.
    PrizeOut,
}

/// Whether `slot` created the newest of `instances` while the one before it
/// was still open there: the slot that reused the address.
fn reuse_slot(instances: &[Instance], slot: i64) -> bool {
    match instances {
        [.., before, newest] => {
            newest.created_slot == slot && before.closed_slot.is_none_or(|closed| closed == slot)
        }
        _ => false,
    }
}

/// The raffles of `instances` that lived in `slot`, when they are more than
/// two: those created there and the one open when it began. The program
/// allows it (a raffle can be cancelled in the slot that created it, give
/// its prize back and close), and `reuse_owner` places a slot between two.
fn crowded(instances: &[Instance], slot: i64) -> Option<&[Instance]> {
    let first = instances.iter().position(|i| i.created_slot == slot)?;
    let last = instances.iter().rposition(|i| i.created_slot == slot)?;
    let start = match first.checked_sub(1) {
        Some(before) if instances[before].closed_slot.is_none_or(|c| c == slot) => before,
        _ => first,
    };
    let lived = &instances[start..=last];
    (lived.len() > 2).then_some(lived)
}

/// Whether `event` is left to the rebuild: an event of the slot that reused
/// its address, whose raffle only that whole slot decides, and only the
/// rebuild sees it whole.
pub(crate) fn left_to_rebuild(known: &Known, slot: i64, event: &Event) -> bool {
    !matches!(event, Event::RaffleCreated(_)) && reuse_slot(&known.instances, slot)
}

/// Which of the two raffles of the slot that reused an address an event
/// there is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Owner {
    /// The raffle before, which had to end and close before the create.
    Before,
    /// The raffle the slot created.
    Newest,
}

/// An event's signature and its index in that transaction.
type Key = (String, i32);

/// What the slot that reused an address knows of its two raffles.
#[derive(Debug)]
struct ReuseSlot {
    /// Each raffle's prize mint, and what it escrowed of it.
    before_mint: String,
    before_amount: u64,
    newest_mint: String,
    newest_amount: u64,
    /// Whether the raffle before was live when the slot began: neither
    /// cancelled nor its prize gone.
    before_live: bool,
    /// Whether its prize was still in escrow when the slot began.
    before_prize: bool,
    /// Its entries when the slot began: where its next claim starts.
    before_total: u32,
    /// The entry accounts it opened before the slot: wallets and NFTs.
    before_accounts: HashSet<String>,
    /// The newest's create.
    created: Key,
}

/// Which raffle `event`, in the slot that reused `address`, is, and whether
/// that is a guess, from every event of the slot in the log. Only the
/// rebuild gets here: the writer leaves these events to it
/// (`left_to_rebuild`), so the log is whole.
async fn reuse_owner(
    conn: &mut PgConnection,
    address: &str,
    at: &At,
    event: &Event,
    before: Instance,
    newest: Instance,
    kept_open: bool,
) -> sqlx::Result<(Owner, bool)> {
    let (before_mint, before_amount, before_ended, before_prize_out, before_unsure): (
        String,
        String,
        Option<i64>,
        Option<i64>,
        bool,
    ) = sqlx::query_as(
        "SELECT prize_mint, prize_amount::text, LEAST(cancelled_slot, prize_out_slot), \
                prize_out_slot, end_ambiguous \
           FROM raffles WHERE id = $1",
    )
    .bind(before.id)
    .fetch_one(&mut *conn)
    .await?;
    let (newest_mint, newest_amount, created_signature, created_index): (
        String,
        String,
        String,
        i32,
    ) = sqlx::query_as(
        "SELECT prize_mint, prize_amount::text, created_signature, created_event_index \
           FROM raffles WHERE id = $1",
    )
    .bind(newest.id)
    .fetch_one(&mut *conn)
    .await?;
    let amount = |text: String| {
        text.parse::<u64>()
            .map_err(|e| sqlx::Error::Decode(Box::new(e)))
    };
    // Ranges follow one another from 0, so the last one's end is the total.
    let (before_total,): (i64,) = sqlx::query_as(
        "SELECT COALESCE(MAX(range_start + range_count), 0) FROM entry_ranges \
          WHERE raffle_id = $1 AND slot < $2",
    )
    .bind(before.id)
    .bind(at.slot)
    .fetch_one(&mut *conn)
    .await?;
    // Those still open as the slot began: one closed earlier is not closed
    // again, while this slot's own close of it may already be folded.
    let before_accounts: Vec<(String,)> = sqlx::query_as(
        "SELECT wallet FROM entry_positions \
          WHERE raffle_id = $1 AND first_claim_slot < $2 \
            AND (closed_slot IS NULL OR closed_slot >= $2) \
         UNION \
         SELECT nft FROM entry_receipts \
          WHERE raffle_id = $1 AND claim_slot < $2 \
            AND (closed_slot IS NULL OR closed_slot >= $2)",
    )
    .bind(before.id)
    .bind(at.slot)
    .fetch_all(&mut *conn)
    .await?;
    let rows: Vec<(String, i32, String, Value)> = sqlx::query_as(
        "SELECT signature, event_index, name, data FROM raffle_events \
          WHERE raffle = $1 AND slot = $2 ORDER BY signature, event_index",
    )
    .bind(address)
    .bind(at.slot)
    .fetch_all(&mut *conn)
    .await?;
    let mut events = Vec::with_capacity(rows.len() + 1);
    for (signature, index, name, data) in rows {
        let logged =
            Event::from_stored(&name, data).map_err(|e| sqlx::Error::Decode(Box::new(e)))?;
        events.push(((signature, index), logged));
    }
    let key = (at.signature.clone(), at.event_index);
    if !events.iter().any(|(logged, _)| *logged == key) {
        events.push((key.clone(), event.clone()));
        events.sort_by(|(a, _), (b, _)| a.cmp(b));
    }
    // The raffle before closed here or earlier: kept open by a slot that
    // reused the address twice, with no close here, it closed in that slot
    // and takes nothing of this one.
    let closed_earlier = kept_open
        && !events
            .iter()
            .any(|(_, logged)| matches!(logged, Event::RaffleClosed(_)));
    let slot = ReuseSlot {
        before_mint,
        before_amount: amount(before_amount)?,
        newest_mint,
        newest_amount: amount(newest_amount)?,
        before_live: !closed_earlier && before_ended.is_none_or(|ended| ended >= at.slot),
        before_prize: !closed_earlier && before_prize_out.is_none_or(|out| out >= at.slot),
        before_total: u32::try_from(before_total).map_err(|e| sqlx::Error::Decode(Box::new(e)))?,
        // A raffle before that closed earlier closed its accounts there.
        before_accounts: before_accounts
            .into_iter()
            .filter(|_| !closed_earlier)
            .map(|(account,)| account)
            .collect(),
        created: (created_signature, created_index),
    };
    // A raffle before already marked may have ended before this slot
    // (a slot that reused its address twice keeps its newest open), so
    // nothing here is sure.
    let (owner, guess) = owners(&slot, &events)
        .remove(&key)
        .unwrap_or((Owner::Newest, false));
    Ok((owner, guess || before_unsure))
}

/// What a raffle does once: be cancelled, let its prize go, close.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Once {
    Cancel,
    Prize,
    Close,
}

fn once(event: &Event) -> Option<Once> {
    match event {
        Event::RaffleCancelled(_) => Some(Once::Cancel),
        Event::PrizeClaimed(_) | Event::PrizeReclaimed(_) => Some(Once::Prize),
        Event::RaffleClosed(_) => Some(Once::Close),
        _ => None,
    }
}

/// An end the newest raffle of a slot can take there, having been created
/// in it: a cancel for any reason but a stuck draw, its prize going back from
/// a cancelled raffle, and its close.
fn newest_ends(event: &Event) -> bool {
    match event {
        Event::RaffleCancelled(e) => e.cancel_reason != CancelReason::DrawStuck,
        Event::PrizeReclaimed(e) => e.state == RaffleState::Cancelled,
        Event::RaffleClosed(_) => true,
        _ => false,
    }
}

/// A prize that leaves a settled raffle.
fn settles(event: &Event) -> bool {
    match event {
        Event::PrizeClaimed(_) => true,
        Event::PrizeReclaimed(e) => e.state != RaffleState::Cancelled,
        _ => false,
    }
}

/// The events of one raffle: a transaction, or its part before or after the
/// newest's create.
struct Group<'a> {
    events: Vec<(&'a Key, &'a Event)>,
    owner: Option<Owner>,
    guess: bool,
}

impl Group<'_> {
    fn does(&self, what: Once) -> bool {
        self.events
            .iter()
            .any(|(_, event)| once(event) == Some(what))
    }

    fn does_any(&self) -> bool {
        self.events.iter().any(|(_, event)| once(event).is_some())
    }

    fn open(&self) -> bool {
        self.owner.is_none() && self.does_any()
    }
}

/// Which raffle each of `events`, the slot that reused an address, is, and
/// whether that is a guess.
///
/// On the chain the raffle before ended, gave its prize back and closed, and
/// only then was the newest created; after a close nothing touches the
/// address until a create. So the events of one transaction are one
/// raffle's, except in the newest's create, where those before it are the
/// raffle before's and those after it the newest's. A raffle created in this
/// slot ends before its `end_ts`, which is at least `min_duration` (never 0)
/// away: it cannot be drawn or settle here, so a draw, a prize claimed, a
/// prize reclaimed from a settled raffle and a cancel for a stuck draw are
/// the raffle before's. A prize goes back to the raffle that escrowed its
/// mint, with all the escrow held, so never less than that raffle put in. A
/// raffle is cancelled, lets its prize go and closes once each, and one that
/// settles is never cancelled; the raffle before closes here, after its
/// prize left, and a newest that closes or lets its prize go was cancelled.
/// A claim and a close of entry accounts go by their entries ([`entries`]),
/// read again once every transaction that ends a raffle is placed, so the
/// claims and closes left are weighed against all of those. What none of it
/// decides goes to the raffle before first, in signature order, and is
/// marked when another transaction could have been it; a claim or a close of
/// entry accounts either raffle could have made is marked too, a claim the
/// newest's and a close the raffle before's. A transaction that does none of
/// these is the newest's. Two of a raffle's ranges at one start, which only
/// a log missing an event leaves, mark the transactions that hold them.
fn owners(slot: &ReuseSlot, events: &[(Key, Event)]) -> HashMap<Key, (Owner, bool)> {
    let mut groups: Vec<Group> = Vec::new();
    let mut found: HashMap<(&str, Option<Owner>), usize> = HashMap::new();
    for (key, event) in events {
        if let Event::RaffleCreated(_) = event {
            continue;
        }
        let side = (key.0 == slot.created.0).then_some(if key.1 < slot.created.1 {
            Owner::Before
        } else {
            Owner::Newest
        });
        let i = *found.entry((key.0.as_str(), side)).or_insert_with(|| {
            groups.push(Group {
                events: Vec::new(),
                owner: side,
                guess: false,
            });
            groups.len() - 1
        });
        groups[i].events.push((key, event));
    }
    for group in groups.iter_mut().filter(|g| g.owner.is_none()) {
        group.owner = group.events.iter().find_map(|(_, event)| pin(slot, event));
    }
    // Which transaction each event is in: one raffle's, all of it.
    let ties: HashMap<&Key, usize> = groups
        .iter()
        .enumerate()
        .flat_map(|(i, g)| g.events.iter().map(move |(key, _)| (*key, i)))
        .collect();
    // What a transaction is already, the entries take as given.
    let first = entries(slot, events, &given(&groups), &ties);
    for group in groups.iter_mut().filter(|g| g.owner.is_none()) {
        group.owner = group
            .events
            .iter()
            .find_map(|(key, _)| match first.get(key) {
                Some(Placed::Shown(owner)) => Some(*owner),
                _ => None,
            });
    }
    while let Some((i, owner, rivals)) = next(slot, &groups) {
        groups[i].owner = Some(owner);
        if !rivals.is_empty() {
            groups[i].guess = true;
            for rival in rivals {
                groups[rival].guess = true;
            }
        }
    }
    // The claims and closes of entry accounts left go by their entries
    // again, against every transaction that is placed now: one either raffle
    // could have made goes where `entries` guessed.
    let again = entries(slot, events, &given(&groups), &ties);
    for group in groups.iter_mut().filter(|g| g.owner.is_none()) {
        for (key, _) in &group.events {
            match again.get(key) {
                Some(Placed::Shown(owner)) => group.owner = Some(*owner),
                Some(Placed::Guessed(owner)) => {
                    group.owner = Some(*owner);
                    group.guess = true;
                }
                _ => continue,
            }
            break;
        }
    }
    // Two of a raffle's ranges at one start: the log is missing something,
    // whatever placed them, so both raffles are marked.
    let mut starts: HashMap<(Owner, u32), usize> = HashMap::new();
    let mut doubled = Vec::new();
    for (i, group) in groups.iter().enumerate() {
        let owner = group.owner.unwrap_or(Owner::Newest);
        for (_, event) in &group.events {
            if let Event::EntriesClaimed(e) = event {
                if e.range.count > 0 {
                    if let Some(other) = starts.insert((owner, e.range.start), i) {
                        doubled.extend([i, other]);
                    }
                }
            }
        }
    }
    for i in doubled {
        groups[i].guess = true;
    }
    let mut owners = HashMap::new();
    for group in &groups {
        let owner = group.owner.unwrap_or(Owner::Newest);
        for (key, _) in &group.events {
            owners.insert((*key).clone(), (owner, group.guess));
        }
    }
    owners
}

/// The raffle each event of a placed transaction is.
fn given<'a>(groups: &[Group<'a>]) -> HashMap<&'a Key, Owner> {
    groups
        .iter()
        .filter_map(|g| g.owner.map(|owner| (g, owner)))
        .flat_map(|(g, owner)| g.events.iter().map(move |(key, _)| (*key, owner)))
        .collect()
}

/// Which of the two raffles each claim and each close of entry accounts in
/// the slot that reused an address is, by what the entries show.
///
/// A raffle's claims follow one another, each starting at the total the one
/// before left: the raffle before's from its total as the slot began, the
/// newest's from 0, and no two of one raffle's ranges at one start. So a
/// claim can be a raffle's only if that raffle's own claims reach its start,
/// and every claim placed narrows what the others can be. The claims of one
/// transaction are one raffle's. The raffle before closed in this slot, and
/// a raffle closes only once every entry account it opened is closed, so a
/// claim of its here has its accounts closed here too, by a close that is
/// not the newest's.
/// A close of entry accounts closes one raffle's: the raffle before's still
/// open as the slot began or opened by a claim it made, the newest's by a
/// claim it made, and the newest closes them only once cancelled. An entry
/// account is opened once by a raffle and closed once, so no raffle closes
/// one account twice, and one closed twice was opened by each. So the claims
/// that could have opened an account a raffle closed, when they are one
/// transaction's, are that raffle's, and a guess that leaves it none, or
/// leaves a raffle two ranges at one start, is not taken. The raffle before,
/// live as the slot began, needed a cancel of the slot's unless it settled.
///
/// What all of that leaves open is guessed one event at a time, each guess
/// narrowing the rest: a claim the newest's, which is open, unless that
/// leaves another claim to neither, and a close the raffle before's, which
/// had to close here, unless the claims went, guessed, to the raffle that
/// opened what it closes.
fn entries<'a>(
    slot: &ReuseSlot,
    events: &'a [(Key, Event)],
    fixed: &HashMap<&Key, Owner>,
    ties: &HashMap<&Key, usize>,
) -> HashMap<&'a Key, Placed> {
    let claims: Vec<(&Key, &EntriesClaimed)> = events
        .iter()
        .filter_map(|(key, event)| match event {
            Event::EntriesClaimed(e) => Some((key, e)),
            _ => None,
        })
        .collect();
    let closes: Vec<(&Key, &EntryAccountsClosed)> = events
        .iter()
        .filter_map(|(key, event)| match event {
            Event::EntryAccountsClosed(e) => Some((key, e)),
            _ => None,
        })
        .collect();
    let opened = |e: &'a EntriesClaimed| std::iter::once(&e.wallet).chain(&e.nfts);
    // Closed by a close that can be the raffle before's.
    let cleaned: HashSet<&str> = closes
        .iter()
        .filter(|(key, _)| fixed.get(key) != Some(&Owner::Newest))
        .flat_map(|(_, e)| e.wallets.iter().chain(&e.nfts))
        .map(String::as_str)
        .collect();
    let cleans =
        |e: &'a EntriesClaimed| opened(e).all(|account| cleaned.contains(account.as_str()));

    let claim_ties: Vec<usize> = claims.iter().map(|(key, _)| ties[key]).collect();
    // A close its transaction places closes accounts that raffle opened, and
    // an account closed twice was opened by each raffle: the raffle before's
    // still open as the slot began, or by one of the claims here.
    let closed_by = |account: &String| {
        closes
            .iter()
            .filter(|(_, e)| e.wallets.iter().chain(&e.nfts).any(|a| a == account))
            .count()
    };
    let needs: Vec<(Owner, Vec<usize>)> = closes
        .iter()
        .flat_map(|(key, e)| {
            let placed = fixed.get(key).copied();
            e.wallets.iter().chain(&e.nfts).flat_map(move |account| {
                let owners: &[Owner] = match placed {
                    _ if closed_by(account) > 1 => &[Owner::Before, Owner::Newest],
                    Some(Owner::Before) => &[Owner::Before],
                    Some(Owner::Newest) => &[Owner::Newest],
                    None => &[],
                };
                owners.iter().map(move |owner| (*owner, account))
            })
        })
        .filter(|(owner, account)| {
            *owner == Owner::Newest || !slot.before_accounts.contains(*account)
        })
        .map(|(owner, account)| {
            let openers = claims
                .iter()
                .enumerate()
                .filter(|(_, (_, claim))| opened(claim).any(|a| a == account))
                .map(|(i, _)| i)
                .collect();
            (owner, openers)
        })
        .collect();
    let tied = Tied {
        claims: &claim_ties,
        needs: &needs,
    };
    let mut could: Vec<Could> = claims
        .iter()
        .map(|(key, e)| match fixed.get(key) {
            Some(owner) => only(*owner),
            None => (slot.before_live && cleans(e), true),
        })
        .collect();
    follow_on(slot, &claims, &tied, &mut could);
    let shown = could.clone();
    while let Some(i) = could.iter().position(|c| *c == BOTH) {
        let tries = [Owner::Newest, Owner::Before].map(|owner| {
            let mut tried = could.clone();
            tried[i] = only(owner);
            follow_on(slot, &claims, &tied, &mut tried);
            tried
        });
        // A guess that leaves a claim to neither raffle, an account a raffle
        // closed to none of its claims, or two of a raffle's ranges at one
        // start contradicts the entries, and the other one is taken if it
        // does not.
        let keeps = |tried: &[Could]| {
            tried
                .iter()
                .zip(&could)
                .all(|(after, before)| *after != NEITHER || *before == NEITHER)
                && tied.unmet(tried) <= tied.unmet(&could)
                && doubled(&claims, tried) <= doubled(&claims, &could)
        };
        let [newest, before] = tries;
        could = if keeps(&newest) || !keeps(&before) {
            newest
        } else {
            before
        };
    }

    let mut placed = HashMap::new();
    for ((key, _), (shown, guessed)) in claims.iter().zip(shown.iter().zip(&could)) {
        placed.insert(*key, placement(*shown, *guessed, Owner::Newest));
    }
    // The accounts each raffle opened: by what the claims show, and by where
    // they went, guessed or not, a claim left to neither counted for each
    // raffle it could be.
    let went: Vec<Could> = shown
        .iter()
        .zip(&could)
        .map(|(shown, guessed)| {
            if *guessed == NEITHER {
                *shown
            } else {
                *guessed
            }
        })
        .collect();
    let opened_by = |sides: &[Could]| {
        let mut before: HashSet<&str> = slot.before_accounts.iter().map(String::as_str).collect();
        let mut newest = HashSet::new();
        for ((_, e), side) in claims.iter().zip(sides) {
            if side.0 {
                before.extend(opened(e).map(String::as_str));
            }
            if side.1 {
                newest.extend(opened(e).map(String::as_str));
            }
        }
        (before, newest)
    };
    let (shown_open, went_open) = (opened_by(&shown), opened_by(&went));

    let cancels = events
        .iter()
        .filter(|(_, event)| matches!(event, Event::RaffleCancelled(_)))
        .count();
    let settled = events.iter().any(|(_, event)| settles(event));
    let newest_cancelled = cancels > usize::from(slot.before_live && !settled);
    let closing = |e: &EntryAccountsClosed, (before, newest): &(HashSet<&str>, HashSet<&str>)| {
        let mut closed = e.wallets.iter().chain(&e.nfts).map(String::as_str);
        (
            closed.clone().all(|account| before.contains(account)),
            newest_cancelled && closed.all(|account| newest.contains(account)),
        )
    };
    let given: Vec<bool> = closes
        .iter()
        .map(|(key, _)| fixed.contains_key(key))
        .collect();
    let mut could: Vec<Could> = closes
        .iter()
        .map(|(key, e)| match fixed.get(key) {
            Some(owner) => only(*owner),
            None => closing(e, &shown_open),
        })
        .collect();
    once_each(&closes, &given, &mut could);
    let shown = could.clone();
    // What that leaves open goes where the claims went: to the raffle that
    // opened what it closes.
    for ((_, e), c) in closes.iter().zip(could.iter_mut()) {
        if *c == BOTH {
            *c = match closing(e, &went_open) {
                NEITHER => BOTH,
                went => went,
            };
        }
    }
    once_each(&closes, &given, &mut could);
    while let Some(i) = could.iter().position(|c| *c == BOTH) {
        could[i] = only(Owner::Before);
        once_each(&closes, &given, &mut could);
    }
    for (((key, _), shown), guessed) in closes.iter().zip(&shown).zip(&could) {
        placed.insert(*key, placement(*shown, *guessed, Owner::Before));
    }
    placed
}

/// Whether an event can be the raffle before's, and whether the newest's.
type Could = (bool, bool);
const BOTH: Could = (true, true);
const NEITHER: Could = (false, false);

fn only(owner: Owner) -> Could {
    (owner == Owner::Before, owner == Owner::Newest)
}

/// Where an event goes: `shown` is what the entries alone allow, `guessed`
/// what is left once the guesses are made, and `default` the owner of a
/// guess that found no consistent choice.
fn placement(shown: Could, guessed: Could, default: Owner) -> Placed {
    match shown {
        NEITHER => Placed::Unknown,
        BOTH => Placed::Guessed(owner_of(guessed).unwrap_or(default)),
        _ => Placed::Shown(owner_of(shown).expect("one owner")),
    }
}

/// How many claims that add entries start where another of their raffle's
/// does, among those placed.
fn doubled(claims: &[(&Key, &EntriesClaimed)], could: &[Could]) -> usize {
    let mut starts = HashSet::new();
    claims
        .iter()
        .zip(could)
        .filter(|((_, e), c)| {
            e.range.count > 0
                && owner_of(**c).is_some_and(|owner| !starts.insert((owner, e.range.start)))
        })
        .count()
}

/// The one raffle `could` allows, if it allows one.
fn owner_of(could: Could) -> Option<Owner> {
    match could {
        (true, false) => Some(Owner::Before),
        (false, true) => Some(Owner::Newest),
        _ => None,
    }
}

/// What ties claims together beyond their ranges: the transaction each is
/// in, and the accounts a raffle closed that it had to open here (by a close
/// its transaction places, or closed twice and so once by each raffle),
/// each with the claims that opened it.
struct Tied<'t> {
    claims: &'t [usize],
    needs: &'t [(Owner, Vec<usize>)],
}

impl Tied<'_> {
    /// The claims among `openers` that can still be `owner`'s.
    fn can(&self, owner: Owner, openers: &[usize], could: &[Could]) -> Vec<usize> {
        let side = |c: &Could| match owner {
            Owner::Before => c.0,
            Owner::Newest => c.1,
        };
        openers
            .iter()
            .copied()
            .filter(|&i| side(&could[i]))
            .collect()
    }

    /// How many accounts a raffle closed none of its claims can have opened.
    fn unmet(&self, could: &[Could]) -> usize {
        self.needs
            .iter()
            .filter(|(owner, openers)| self.can(*owner, openers, could).is_empty())
            .count()
    }
}

/// Narrows the events of one transaction to what all of them can be.
fn tie(ties: &[usize], could: &mut [Could]) -> bool {
    let mut together: HashMap<usize, Could> = HashMap::new();
    for (tie, c) in ties.iter().zip(could.iter()) {
        let all = together.entry(*tie).or_insert(BOTH);
        *all = (all.0 && c.0, all.1 && c.1);
    }
    let mut changed = false;
    for (tie, c) in ties.iter().zip(could.iter_mut()) {
        let all = together[tie];
        changed |= *c != all;
        *c = all;
    }
    changed
}

/// Narrows what each claim can be until nothing changes: a raffle takes a
/// claim only at a start its own possible claims reach from where its
/// entries stood, and a start one raffle's placed claim takes is the other's
/// in a claim either could have made. (A claim of no entries takes no
/// range.) A claim its transaction places is narrowed too: one its raffle's
/// claims no longer reach is left to neither, which is how a guess that
/// contradicts it shows.
fn follow_on(
    slot: &ReuseSlot,
    claims: &[(&Key, &EntriesClaimed)],
    tied: &Tied,
    could: &mut [Could],
) {
    let takes = |e: &EntriesClaimed| e.range.count > 0;
    loop {
        let reach = |from: u32, side: fn(&Could) -> bool| {
            let mut starts = HashSet::from([from]);
            loop {
                let known = starts.len();
                for ((_, e), c) in claims.iter().zip(could.iter()) {
                    if side(c) && starts.contains(&e.range.start) {
                        starts.insert(e.total_entries);
                    }
                }
                if starts.len() == known {
                    return starts;
                }
            }
        };
        let before_starts = if slot.before_live {
            reach(slot.before_total, |c| c.0)
        } else {
            HashSet::new()
        };
        let newest_starts = reach(0, |c| c.1);
        let taken = |by: Could| -> HashSet<u32> {
            claims
                .iter()
                .zip(could.iter())
                .filter(|((_, e), c)| takes(e) && **c == by)
                .map(|((_, e), _)| e.range.start)
                .collect()
        };
        let before_taken = taken(only(Owner::Before));
        let newest_taken = taken(only(Owner::Newest));
        let mut changed = false;
        for ((_, e), c) in claims.iter().zip(could.iter_mut()) {
            let was = *c;
            c.0 &= before_starts.contains(&e.range.start);
            c.1 &= newest_starts.contains(&e.range.start);
            if *c == BOTH && takes(e) {
                if newest_taken.contains(&e.range.start) {
                    c.1 = false;
                } else if before_taken.contains(&e.range.start) {
                    c.0 = false;
                }
            }
            changed |= *c != was;
        }
        changed |= tie(tied.claims, could);
        // The claims that can have opened an account its raffle closed, all
        // in one transaction, are that raffle's.
        for (owner, openers) in tied.needs {
            let can = tied.can(*owner, openers, could);
            let Some(&first) = can.first() else {
                continue;
            };
            if can.iter().all(|&i| tied.claims[i] == tied.claims[first]) {
                for i in can {
                    if could[i] == BOTH {
                        could[i] = only(*owner);
                        changed = true;
                    }
                }
            }
        }
        if !changed {
            return;
        }
    }
}

/// Narrows what each close not `given` can be until nothing changes: a close
/// that shares an account with one placed for a raffle is not that raffle's,
/// since a raffle closes each of its entry accounts once.
fn once_each(closes: &[(&Key, &EntryAccountsClosed)], given: &[bool], could: &mut [Could]) {
    fn accounts(e: &EntryAccountsClosed) -> HashSet<&str> {
        e.wallets
            .iter()
            .chain(&e.nfts)
            .map(String::as_str)
            .collect()
    }
    loop {
        let mut changed = false;
        for i in 0..closes.len() {
            if given[i] || could[i] != BOTH {
                continue;
            }
            let mine = accounts(closes[i].1);
            for j in (0..closes.len()).filter(|&j| j != i) {
                if accounts(closes[j].1).is_disjoint(&mine) {
                    continue;
                }
                match could[j] {
                    (true, false) => could[i].0 = false,
                    (false, true) => could[i].1 = false,
                    _ => continue,
                }
                changed = true;
                break;
            }
        }
        if !changed {
            return;
        }
    }
}

/// Where the entries put a claim or a close of entry accounts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Placed {
    /// Only this raffle could have made it.
    Shown(Owner),
    /// Either could have; this one is the guess.
    Guessed(Owner),
    /// Neither could have, as far as the slot shows.
    Unknown,
}

/// The raffle one event alone shows its transaction is: a draw, a prize
/// claimed, a prize reclaimed from a settled raffle and a cancel for a stuck
/// draw are the raffle before's, and a prize going back is the one whose
/// escrow could hold it. One the raffle before cannot take is the newest's.
fn pin(slot: &ReuseSlot, event: &Event) -> Option<Owner> {
    let owner = match event {
        Event::DrawRequested(_) | Event::WinnerDrawn(_) | Event::PrizeClaimed(_) => Owner::Before,
        Event::PrizeReclaimed(e) if e.state != RaffleState::Cancelled => Owner::Before,
        Event::RaffleCancelled(e) if e.cancel_reason == CancelReason::DrawStuck => Owner::Before,
        Event::PrizeReclaimed(e) => {
            // All the escrow goes back: at least what its raffle put in.
            let could = |mint: &str, amount: u64| e.prize_mint == mint && e.amount >= amount;
            match (
                could(&slot.before_mint, slot.before_amount),
                could(&slot.newest_mint, slot.newest_amount),
            ) {
                (true, true) => return None,
                (true, false) => Owner::Before,
                (false, _) => Owner::Newest,
            }
        }
        _ => return None,
    };
    Some(match owner {
        Owner::Before if !before_takes(slot, event) => Owner::Newest,
        owner => owner,
    })
}

/// Whether the raffle before could take `event`, as the slot began.
fn before_takes(slot: &ReuseSlot, event: &Event) -> bool {
    match event {
        Event::PrizeReclaimed(e) if e.state == RaffleState::Cancelled => slot.before_prize,
        Event::RaffleCancelled(_)
        | Event::DrawRequested(_)
        | Event::WinnerDrawn(_)
        | Event::PrizeClaimed(_)
        | Event::PrizeReclaimed(_) => slot.before_live,
        _ => true,
    }
}

/// The next group to place, the raffle it is, and the other groups that
/// could as well have been it.
fn next(slot: &ReuseSlot, groups: &[Group]) -> Option<(usize, Owner, Vec<usize>)> {
    let has = |owner: Owner, what: Once| {
        groups
            .iter()
            .any(|g| g.owner == Some(owner) && g.does(what))
    };
    let settled = groups
        .iter()
        .any(|g| g.owner == Some(Owner::Before) && g.events.iter().any(|(_, e)| settles(e)));
    let takes = |owner: Owner, group: &Group| {
        group.events.iter().all(|(_, event)| {
            let Some(what) = once(event) else {
                return true;
            };
            !has(owner, what)
                && (owner == Owner::Newest
                    || (before_takes(slot, event) && !(what == Once::Cancel && settled)))
        })
    };
    let open: Vec<usize> = (0..groups.len()).filter(|&i| groups[i].open()).collect();
    // A group only one of the two can take is that one's.
    for &i in &open {
        match (
            takes(Owner::Before, &groups[i]),
            takes(Owner::Newest, &groups[i]),
        ) {
            (true, true) => {}
            (true, false) => return Some((i, Owner::Before, Vec::new())),
            (false, _) => return Some((i, Owner::Newest, Vec::new())),
        }
    }
    // What a raffle still has to do here, the one group left to do it does.
    let needs = |owner: Owner, what: Once| {
        match (owner, what) {
        (Owner::Before, Once::Close) => true,
        (Owner::Before, Once::Prize) => slot.before_prize,
        (Owner::Before, Once::Cancel) => {
            slot.before_live
                && groups.iter().any(|g| {
                    g.owner == Some(Owner::Before)
                        && g.events.iter().any(|(_, e)| {
                            matches!(e, Event::PrizeReclaimed(r) if r.state == RaffleState::Cancelled)
                        })
                })
        }
        (Owner::Newest, Once::Cancel) => has(Owner::Newest, Once::Prize) || has(Owner::Newest, Once::Close),
        (Owner::Newest, Once::Prize) => has(Owner::Newest, Once::Close),
        (Owner::Newest, Once::Close) => false,
    }
    };
    for owner in [Owner::Before, Owner::Newest] {
        for what in [Once::Close, Once::Prize, Once::Cancel] {
            if !needs(owner, what) || has(owner, what) {
                continue;
            }
            let can: Vec<usize> = open
                .iter()
                .copied()
                .filter(|&i| groups[i].does(what))
                .collect();
            if let [i] = can[..] {
                return Some((i, owner, Vec::new()));
            }
        }
    }
    // Nothing decides: the first in signature order is the raffle before's,
    // a guess when another could have been.
    let (&first, rest) = open.split_first()?;
    let rivals = rest
        .iter()
        .copied()
        .filter(|&i| {
            [Once::Cancel, Once::Prize, Once::Close]
                .into_iter()
                .any(|what| groups[first].does(what) && groups[i].does(what))
        })
        .collect();
    Some((first, Owner::Before, rivals))
}

/// Whether raffle `id` is what `guard` asks of it in `slot`.
async fn takes(conn: &mut PgConnection, id: i64, guard: Guard, slot: i64) -> sqlx::Result<bool> {
    let (ended, prize_out): (Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT LEAST(cancelled_slot, prize_out_slot), prize_out_slot FROM raffles WHERE id = $1",
    )
    .bind(id)
    .fetch_one(conn)
    .await?;
    let gone = match guard {
        Guard::Live => ended,
        Guard::PrizeOut => prize_out,
    };
    Ok(gone.is_none_or(|gone| gone >= slot))
}

/// Applies a non-create `event` to the raffle `id`. Returns the slot of
/// another claim's range that a claim found at its start, which keeps it.
async fn apply_to(
    conn: &mut PgConnection,
    id: i64,
    at: &At,
    event: &Event,
) -> sqlx::Result<Option<i64>> {
    let mut taken = None;
    match event {
        Event::RaffleCreated(_) => unreachable!("handled above"),
        Event::EntriesClaimed(e) => {
            sqlx::query(
                "INSERT INTO entry_positions \
                    (raffle_id, wallet, entries_claimed, collections_seen, bonus_awarded, \
                     entries, first_claim_slot, last_claim_slot) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $7) \
                 ON CONFLICT (raffle_id, wallet) DO UPDATE SET \
                    entries_claimed = GREATEST(entry_positions.entries_claimed, EXCLUDED.entries_claimed), \
                    collections_seen = entry_positions.collections_seen | EXCLUDED.collections_seen, \
                    bonus_awarded = entry_positions.bonus_awarded OR EXCLUDED.bonus_awarded, \
                    entries = entry_positions.entries + EXCLUDED.entries, \
                    first_claim_slot = LEAST(entry_positions.first_claim_slot, EXCLUDED.first_claim_slot), \
                    last_claim_slot = GREATEST(entry_positions.last_claim_slot, EXCLUDED.last_claim_slot), \
                    closed_signature = CASE WHEN entry_positions.closed_slot < EXCLUDED.last_claim_slot \
                                            THEN NULL ELSE entry_positions.closed_signature END, \
                    closed_at = CASE WHEN entry_positions.closed_slot < EXCLUDED.last_claim_slot \
                                     THEN NULL ELSE entry_positions.closed_at END, \
                    closed_slot = CASE WHEN entry_positions.closed_slot < EXCLUDED.last_claim_slot \
                                       THEN NULL ELSE entry_positions.closed_slot END",
            )
            .bind(id)
            .bind(&e.wallet)
            .bind(i16::from(e.entries_claimed))
            .bind(i16::from(e.collections_seen))
            .bind(e.bonus_awarded)
            .bind(i64::from(e.range.count))
            .bind(at.slot)
            .execute(&mut *conn)
            .await?;
            // A claim that added no entry has no range. One whose start is
            // another claim's leaves that one there, and says so.
            if e.range.count > 0 {
                taken = sqlx::query_scalar(
                    "WITH added AS ( \
                        INSERT INTO entry_ranges \
                            (raffle_id, range_start, wallet, range_count, bonus_entries, \
                             signature, event_index, slot) \
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
                        ON CONFLICT (raffle_id, range_start) DO NOTHING \
                        RETURNING 1) \
                     SELECT slot FROM entry_ranges \
                      WHERE raffle_id = $1 AND range_start = $2 \
                        AND (signature <> $6 OR event_index <> $7) \
                        AND NOT EXISTS (SELECT 1 FROM added)",
                )
                .bind(id)
                .bind(i64::from(e.range.start))
                .bind(&e.wallet)
                .bind(i16::from(e.range.count))
                .bind(i16::from(e.bonus_entries))
                .bind(&at.signature)
                .bind(at.event_index)
                .bind(at.slot)
                .fetch_optional(&mut *conn)
                .await?;
            }
            sqlx::query(
                "INSERT INTO entry_receipts \
                    (raffle_id, nft, wallet, claim_signature, claim_event_index, claim_slot, claimed_at) \
                 SELECT DISTINCT $1::bigint, nft, $2, $3, $4::integer, $5::bigint, $6::timestamptz \
                   FROM unnest($7::text[]) AS nft \
                 ON CONFLICT (raffle_id, nft) DO UPDATE SET \
                    wallet = EXCLUDED.wallet, \
                    claim_signature = EXCLUDED.claim_signature, \
                    claim_event_index = EXCLUDED.claim_event_index, \
                    claim_slot = EXCLUDED.claim_slot, \
                    claimed_at = EXCLUDED.claimed_at, \
                    closed_signature = CASE WHEN entry_receipts.closed_slot < EXCLUDED.claim_slot \
                                            THEN NULL ELSE entry_receipts.closed_signature END, \
                    closed_at = CASE WHEN entry_receipts.closed_slot < EXCLUDED.claim_slot \
                                     THEN NULL ELSE entry_receipts.closed_at END, \
                    closed_slot = CASE WHEN entry_receipts.closed_slot < EXCLUDED.claim_slot \
                                       THEN NULL ELSE entry_receipts.closed_slot END \
                  WHERE entry_receipts.claim_signature IS NULL",
            )
            .bind(id)
            .bind(&e.wallet)
            .bind(&at.signature)
            .bind(at.event_index)
            .bind(at.slot)
            .bind(at.block_time)
            .bind(&e.nfts)
            .execute(&mut *conn)
            .await?;
            grow_total(conn, id, e.total_entries).await?;
        }
        Event::DrawRequested(e) => {
            // The request with the highest number is the latest, whichever
            // arrives last; every request states the first one's time.
            sqlx::query(
                "UPDATE raffles SET \
                    state = CASE WHEN raffle_state_rank($2) > raffle_state_rank(state) \
                                 THEN $2 ELSE state END, \
                    total_entries = GREATEST(total_entries, $3), \
                    draw_requested_at = COALESCE(draw_requested_at, $4), \
                    vrf_requests = GREATEST(vrf_requests, $5), \
                    vrf_requested_slot = CASE WHEN $5 > vrf_requests THEN $6 ELSE vrf_requested_slot END, \
                    vrf_seed = CASE WHEN $5 > vrf_requests THEN $7 ELSE vrf_seed END, \
                    vrf_request = CASE WHEN $5 > vrf_requests THEN $8 ELSE vrf_request END \
                  WHERE id = $1",
            )
            .bind(id)
            .bind(RaffleState::Drawing.as_str())
            .bind(i64::from(e.total_entries))
            .bind(time(e.draw_requested_at))
            .bind(i64::from(e.vrf_requests))
            .bind(bigint(e.vrf_requested_slot))
            .bind(&e.vrf_seed)
            .bind(&e.vrf_request)
            .execute(&mut *conn)
            .await?;
        }
        Event::WinnerDrawn(e) => {
            advance(conn, id, RaffleState::Drawn).await?;
            grow_total(conn, id, e.total_entries).await?;
            sqlx::query(
                "INSERT INTO winners \
                    (raffle_id, winner, winner_index, total_entries, drawn_at, vrf_request, \
                     vrf_randomness, signature, event_index, slot) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
                 ON CONFLICT (raffle_id) DO NOTHING",
            )
            .bind(id)
            .bind(&e.winner)
            .bind(i64::from(e.winner_index))
            .bind(i64::from(e.total_entries))
            .bind(time(e.drawn_at))
            .bind(&e.vrf_request)
            .bind(&e.vrf_randomness)
            .bind(&at.signature)
            .bind(at.event_index)
            .bind(at.slot)
            .execute(&mut *conn)
            .await?;
        }
        Event::PrizeClaimed(e) => {
            prize_out(
                conn,
                id,
                at,
                PrizeOut {
                    how: "claimed",
                    to: &e.winner,
                    amount: e.amount,
                    reclaimed_by: None,
                    state: RaffleState::Settled,
                },
            )
            .await?;
        }
        Event::PrizeReclaimed(e) => {
            prize_out(
                conn,
                id,
                at,
                PrizeOut {
                    how: "reclaimed",
                    to: &e.creator,
                    amount: e.amount,
                    reclaimed_by: Some(&e.caller),
                    state: e.state,
                },
            )
            .await?;
        }
        Event::RaffleCancelled(e) => {
            // Only a raffle that can still be, or already is, Cancelled: one
            // that settled cannot be both.
            sqlx::query(
                "UPDATE raffles SET \
                    state = 'cancelled', cancel_reason = $2, cancelled_by = $3, cancelled_at = $4, \
                    cancelled_slot = $5 \
                  WHERE id = $1 AND cancel_reason IS NULL \
                    AND (state = 'cancelled' OR raffle_state_rank(state) < raffle_state_rank('cancelled'))",
            )
            .bind(id)
            .bind(e.cancel_reason)
            .bind(&e.authority)
            .bind(at.block_time)
            .bind(at.slot)
            .execute(&mut *conn)
            .await?;
        }
        Event::EntryAccountsClosed(e) => {
            sqlx::query(
                "INSERT INTO entry_positions (raffle_id, wallet, closed_signature, closed_slot, closed_at) \
                 SELECT DISTINCT $1::bigint, wallet, $2, $3::bigint, $4::timestamptz \
                   FROM unnest($5::text[]) AS wallet \
                 ON CONFLICT (raffle_id, wallet) DO UPDATE SET \
                    closed_signature = EXCLUDED.closed_signature, \
                    closed_slot = EXCLUDED.closed_slot, \
                    closed_at = EXCLUDED.closed_at \
                  WHERE (entry_positions.closed_slot IS NULL \
                         OR (entry_positions.closed_slot, entry_positions.closed_signature) \
                          < (EXCLUDED.closed_slot, EXCLUDED.closed_signature)) \
                    AND (entry_positions.last_claim_slot IS NULL \
                         OR entry_positions.last_claim_slot <= EXCLUDED.closed_slot)",
            )
            .bind(id)
            .bind(&at.signature)
            .bind(at.slot)
            .bind(at.block_time)
            .bind(&e.wallets)
            .execute(&mut *conn)
            .await?;
            sqlx::query(
                "INSERT INTO entry_receipts (raffle_id, nft, closed_signature, closed_slot, closed_at) \
                 SELECT DISTINCT $1::bigint, nft, $2, $3::bigint, $4::timestamptz \
                   FROM unnest($5::text[]) AS nft \
                 ON CONFLICT (raffle_id, nft) DO UPDATE SET \
                    closed_signature = EXCLUDED.closed_signature, \
                    closed_slot = EXCLUDED.closed_slot, \
                    closed_at = EXCLUDED.closed_at \
                  WHERE (entry_receipts.closed_slot IS NULL \
                         OR (entry_receipts.closed_slot, entry_receipts.closed_signature) \
                          < (EXCLUDED.closed_slot, EXCLUDED.closed_signature)) \
                    AND (entry_receipts.claim_slot IS NULL \
                         OR entry_receipts.claim_slot <= EXCLUDED.closed_slot)",
            )
            .bind(id)
            .bind(&at.signature)
            .bind(at.slot)
            .bind(at.block_time)
            .bind(&e.nfts)
            .execute(&mut *conn)
            .await?;
        }
        Event::RaffleClosed(_) => {
            sqlx::query(
                "UPDATE raffles SET closed_signature = $2, closed_slot = $3, closed_at = $4 \
                  WHERE id = $1 AND closed_signature IS NULL",
            )
            .bind(id)
            .bind(&at.signature)
            .bind(at.slot)
            .bind(at.block_time)
            .execute(&mut *conn)
            .await?;
        }
        Event::ConfigInitialized(_)
        | Event::ConfigUpdated(_)
        | Event::AuthorityProposed(_)
        | Event::AuthorityAccepted(_)
        | Event::CreatorAdded(_)
        | Event::CreatorRemoved(_)
        | Event::PrizeAllowlisted(_)
        | Event::PrizeDelisted(_) => unreachable!("the caller folds raffle events only"),
    }
    Ok(taken)
}

/// The raffle `created` describes, as it is before anything happens to it.
/// The rebuild creates it again under its existing id: everything after the
/// create goes back to its start, and the events after it set it again.
async fn create(
    conn: &mut PgConnection,
    address: &str,
    at: &At,
    e: &super::event::RaffleCreated,
) -> sqlx::Result<i64> {
    sqlx::query_scalar(
        "INSERT INTO raffles \
            (address, created_signature, created_event_index, created_slot, created_block_time, \
             creator, nonce, created_by_authority, escrow_kind, prize_mint, prize_amount, \
             allowlist_kind, allowlist_address, start_ts, end_ts, draw_fee_lamports, \
             membership_rules, entry_cap, full_gang_bonus, min_duration, max_duration, \
             rules_hash, rules_uri, title, description) \
         VALUES ($1, $2, $3, $4, $5, $6, $7::numeric, $8, $9, $10, $11::numeric, $12, $13, \
                 $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25) \
         ON CONFLICT (created_signature, created_event_index) DO UPDATE SET \
            address = EXCLUDED.address, \
            created_slot = EXCLUDED.created_slot, \
            created_block_time = EXCLUDED.created_block_time, \
            creator = EXCLUDED.creator, \
            nonce = EXCLUDED.nonce, \
            created_by_authority = EXCLUDED.created_by_authority, \
            escrow_kind = EXCLUDED.escrow_kind, \
            prize_mint = EXCLUDED.prize_mint, \
            prize_amount = EXCLUDED.prize_amount, \
            allowlist_kind = EXCLUDED.allowlist_kind, \
            allowlist_address = EXCLUDED.allowlist_address, \
            start_ts = EXCLUDED.start_ts, \
            end_ts = EXCLUDED.end_ts, \
            draw_fee_lamports = EXCLUDED.draw_fee_lamports, \
            membership_rules = EXCLUDED.membership_rules, \
            entry_cap = EXCLUDED.entry_cap, \
            full_gang_bonus = EXCLUDED.full_gang_bonus, \
            min_duration = EXCLUDED.min_duration, \
            max_duration = EXCLUDED.max_duration, \
            rules_hash = EXCLUDED.rules_hash, \
            rules_uri = EXCLUDED.rules_uri, \
            title = EXCLUDED.title, \
            description = EXCLUDED.description, \
            state = 'active', total_entries = 0, draw_requested_at = NULL, vrf_requests = 0, \
            vrf_requested_slot = NULL, vrf_seed = NULL, vrf_request = NULL, \
            cancel_reason = NULL, cancelled_by = NULL, cancelled_at = NULL, cancelled_slot = NULL, \
            prize_out = NULL, prize_out_to = NULL, prize_out_amount = NULL, \
            prize_reclaimed_by = NULL, prize_out_signature = NULL, prize_out_at = NULL, \
            prize_out_slot = NULL, \
            closed_signature = NULL, closed_slot = NULL, closed_at = NULL, \
            end_ambiguous = false \
         RETURNING id",
    )
    .bind(address)
    .bind(&at.signature)
    .bind(at.event_index)
    .bind(at.slot)
    .bind(at.block_time)
    .bind(&e.creator)
    .bind(e.nonce.to_string())
    .bind(e.created_by_authority)
    .bind(e.escrow_kind)
    .bind(&e.prize_mint)
    .bind(e.prize_amount.to_string())
    .bind(e.allowlist_kind)
    .bind(&e.allowlist_address)
    .bind(time(e.start_ts))
    .bind(time(e.end_ts))
    .bind(bigint(e.draw_fee_lamports))
    .bind(serde_json::to_value(&e.membership_rules).expect("rules serialize"))
    .bind(i16::from(e.entry_cap))
    .bind(i16::from(e.full_gang_bonus))
    .bind(i64::from(e.min_duration))
    .bind(i64::from(e.max_duration))
    .bind(&e.rules_hash)
    .bind(&e.rules_uri)
    .bind(&e.title)
    .bind(&e.description)
    .fetch_one(conn)
    .await
}

/// Moves a raffle forward to `state`, and never back.
async fn advance(conn: &mut PgConnection, id: i64, state: RaffleState) -> sqlx::Result<()> {
    sqlx::query(
        "UPDATE raffles SET state = $2 \
          WHERE id = $1 AND raffle_state_rank($2) > raffle_state_rank(state)",
    )
    .bind(id)
    .bind(state.as_str())
    .execute(conn)
    .await?;
    Ok(())
}

async fn grow_total(conn: &mut PgConnection, id: i64, total: u32) -> sqlx::Result<()> {
    sqlx::query("UPDATE raffles SET total_entries = $2 WHERE id = $1 AND total_entries < $2")
        .bind(id)
        .bind(i64::from(total))
        .execute(conn)
        .await?;
    Ok(())
}

struct PrizeOut<'a> {
    how: &'static str,
    to: &'a str,
    amount: u64,
    reclaimed_by: Option<&'a str>,
    /// The state the event leaves the raffle in.
    state: RaffleState,
}

/// The prize left escrow: once, so the first that is applied stays.
async fn prize_out(
    conn: &mut PgConnection,
    id: i64,
    at: &At,
    out: PrizeOut<'_>,
) -> sqlx::Result<()> {
    sqlx::query(
        "UPDATE raffles SET \
            state = CASE WHEN raffle_state_rank($2) > raffle_state_rank(state) THEN $2 ELSE state END, \
            prize_out = $3, prize_out_to = $4, prize_out_amount = $5::numeric, \
            prize_reclaimed_by = $6, prize_out_signature = $7, prize_out_at = $8, \
            prize_out_slot = $9 \
          WHERE id = $1 AND prize_out IS NULL",
    )
    .bind(id)
    .bind(out.state.as_str())
    .bind(out.how)
    .bind(out.to)
    .bind(out.amount.to_string())
    .bind(out.reclaimed_by)
    .bind(&at.signature)
    .bind(at.block_time)
    .bind(at.slot)
    .execute(conn)
    .await?;
    Ok(())
}

/// Unix seconds as a time. [`Event::validate`] has made sure they are one
/// before anything is folded.
fn time(secs: i64) -> DateTime<Utc> {
    to_time(secs).expect("a validated time")
}

/// A u64 that [`Event::validate`] has made sure fits a `bigint`.
fn bigint(value: u64) -> i64 {
    i64::try_from(value).expect("a validated bigint")
}

#[cfg(test)]
mod tests {
    //! The reuse slot's placement over random histories the program can
    //! run: the raffle before, live as the slot began, claims, is cancelled,
    //! cleans up and closes there; the newest is created there, claims, and
    //! may be cancelled and clean up. Transactions are signed in random order.

    use super::*;
    use crate::raffles::event::{EntryRange, RaffleCancelled, RaffleClosed};

    /// xorshift64: the same histories on every run.
    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }
    }

    fn claim(start: u32, wallet: &str, nft: &str) -> Event {
        Event::EntriesClaimed(EntriesClaimed {
            raffle: "r".into(),
            wallet: wallet.into(),
            range: EntryRange { start, count: 1 },
            bonus_entries: 0,
            entries_claimed: 1,
            collections_seen: 0,
            bonus_awarded: false,
            total_entries: start + 1,
            nfts: vec![nft.into()],
        })
    }

    fn cleanup(accounts: &[String]) -> Event {
        let of = |kind: char| {
            accounts
                .iter()
                .filter(move |a| a.starts_with(kind))
                .cloned()
        };
        Event::EntryAccountsClosed(EntryAccountsClosed {
            raffle: "r".into(),
            open_entry_accounts: 0,
            wallets: of('w').collect(),
            nfts: of('n').collect(),
        })
    }

    fn cancel() -> Event {
        Event::RaffleCancelled(RaffleCancelled {
            raffle: "r".into(),
            authority: "a".into(),
            cancel_reason: CancelReason::Other,
        })
    }

    /// Up to two claims of one raffle from `from`, each NFT entered once,
    /// and the entry accounts they open.
    fn claims(rng: &mut Rng, from: u32) -> (Vec<Event>, Vec<String>) {
        let mut nfts = vec!["n1", "n2", "n3", "n4"];
        let (mut events, mut accounts) = (Vec::new(), Vec::<String>::new());
        for start in from..from + rng.below(3) as u32 {
            let wallet = ["w1", "w2", "w3"][rng.below(3)];
            let nft = nfts.remove(rng.below(nfts.len()));
            events.push(claim(start, wallet, nft));
            for account in [wallet, nft] {
                if !accounts.iter().any(|a| a == account) {
                    accounts.push(account.into());
                }
            }
        }
        (events, accounts)
    }

    /// `accounts` closed by one cleanup or two.
    fn cleanups(rng: &mut Rng, accounts: &[String]) -> Vec<Event> {
        match accounts.len() {
            0 => vec![],
            1 => vec![cleanup(accounts)],
            n => match rng.below(n) {
                0 => vec![cleanup(accounts)],
                cut => vec![cleanup(&accounts[..cut]), cleanup(&accounts[cut..])],
            },
        }
    }

    /// One history: the slot as it began, and every event with the raffle
    /// it was, in signature order.
    fn history(rng: &mut Rng) -> (ReuseSlot, Vec<(Key, Event, Owner)>) {
        let total = rng.below(2) as u32;
        let open: Vec<String> = match total {
            0 => vec![],
            _ => vec!["w9".into(), "n9".into()],
        };
        let (before_claims, mut before_accounts) = claims(rng, total);
        before_accounts.extend(open.iter().cloned());
        let mut before_cleanups = cleanups(rng, &before_accounts);
        let (newest_claims, newest_accounts) = claims(rng, 0);
        let newest_cancelled = rng.below(2) == 0;
        let newest_cleanups = match newest_cancelled && rng.below(2) == 0 {
            true => {
                let some: Vec<String> = newest_accounts
                    .into_iter()
                    .filter(|_| rng.below(2) == 0)
                    .collect();
                cleanups(rng, &some)
            }
            false => vec![],
        };

        let mut signed = HashSet::new();
        let mut sign = |rng: &mut Rng| loop {
            let signature = format!("s{:06}", rng.below(1_000_000));
            if signed.insert(signature.clone()) {
                return signature;
            }
        };
        // The newest's create carries the raffle before's cancel, maybe a
        // cleanup of its, and its close.
        let created = sign(rng);
        let mut events = vec![((created.clone(), 0), cancel(), Owner::Before)];
        if !before_cleanups.is_empty() && rng.below(2) == 0 {
            let first = before_cleanups.remove(0);
            events.push(((created.clone(), 1), first, Owner::Before));
        }
        let close = Event::RaffleClosed(RaffleClosed {
            raffle: "r".into(),
            creator: "c".into(),
        });
        events.push(((created.clone(), 2), close, Owner::Before));
        let mut newest_events = newest_claims;
        if newest_cancelled {
            newest_events.push(cancel());
        }
        newest_events.extend(newest_cleanups);
        for (owner, mut raffle_events) in [
            (Owner::Before, [before_claims, before_cleanups].concat()),
            (Owner::Newest, newest_events),
        ] {
            while !raffle_events.is_empty() {
                // Sometimes a transaction of two claims.
                let two = raffle_events.len() > 1
                    && raffle_events[..2]
                        .iter()
                        .all(|e| matches!(e, Event::EntriesClaimed(_)))
                    && rng.below(3) == 0;
                let signature = sign(rng);
                for index in 0..if two { 2 } else { 1 } {
                    events.push(((signature.clone(), index), raffle_events.remove(0), owner));
                }
            }
        }
        events.sort_by(|a, b| a.0.cmp(&b.0));
        let slot = ReuseSlot {
            before_mint: "m1".into(),
            before_amount: 1,
            newest_mint: "m2".into(),
            newest_amount: 1,
            before_live: true,
            before_prize: true,
            before_total: total,
            before_accounts: open.into_iter().collect(),
            created: (created, 3),
        };
        (slot, events)
    }

    /// Whether two of one raffle's ranges start at one start, as placed.
    fn doubled(events: &[(Key, Event, Owner)], placed: &HashMap<Key, (Owner, bool)>) -> bool {
        let mut starts = HashSet::new();
        events.iter().any(|(key, event, _)| match event {
            Event::EntriesClaimed(e) => !starts.insert((placed[key].0, e.range.start)),
            _ => false,
        })
    }

    /// On a complete log, what is not marked is placed as it happened, and
    /// no raffle has two ranges at one start. With an event missing, two
    /// ranges at one start are marked.
    #[test]
    fn the_reuse_slot_is_placed_as_it_happened_or_marked() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        for run in 0..20_000 {
            let (slot, mut events) = history(&mut rng);
            let logged: Vec<(Key, Event)> = events
                .iter()
                .map(|(k, e, _)| (k.clone(), e.clone()))
                .collect();
            let placed = owners(&slot, &logged);
            let marked = placed.values().any(|(_, guess)| *guess);
            for (key, event, owner) in &events {
                assert!(
                    marked || placed[key].0 == *owner,
                    "run {run}: {key:?} {event:?} placed {:?}, was {owner:?}",
                    placed[key]
                );
            }
            assert!(
                !doubled(&events, &placed),
                "run {run}: two ranges at one start"
            );

            let missing: Vec<usize> = (0..events.len())
                .filter(|&i| events[i].0 .0 != slot.created.0)
                .collect();
            if missing.is_empty() {
                continue;
            }
            events.remove(missing[rng.below(missing.len())]);
            let logged: Vec<(Key, Event)> = events
                .iter()
                .map(|(k, e, _)| (k.clone(), e.clone()))
                .collect();
            let placed = owners(&slot, &logged);
            let marked = placed.values().any(|(_, guess)| *guess);
            assert!(
                marked || !doubled(&events, &placed),
                "run {run}, one event missing: two ranges at one start, unmarked"
            );
        }
    }
}
