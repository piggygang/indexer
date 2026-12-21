//! The raffles projection (PIG-78): the program's event log and what is
//! folded from it. The contract is stated once, in
//! `migrations/20261217001100_raffles.sql`; this is its implementation.
//!
//! - [`record`] writes one transaction's events, in one Postgres transaction:
//!   it locks their raffle addresses, inserts the events, and applies the new
//!   ones that are in order. A transaction delivered again, by either lane,
//!   inserts nothing and applies nothing.
//! - An event that is not in order is stored and flags its address;
//!   [`rebuild`] and [`rebuild_dirty`] fold the address's events again, with
//!   the same fold ([`fold`]), whatever order they arrived in. They fold a
//!   flagged address beside its writers, which wait only for the last step.
//! - A config or registry event flags the mirror; [`mirror::replace`] writes
//!   it from a read of the accounts.
//! - [`settle`] writes a transaction as the finalized chain has it (PIG-120):
//!   like [`record`] where that only adds to the log, and in place of the
//!   stored events where it contradicts them. [`remove`] deletes the events
//!   of a signature the finalized chain has nothing for. [`sweep`] keeps the
//!   checkpoint of the job that calls them, and the list of signatures that
//!   job still has to ask after: an event stored in a slot the checkpoint has
//!   passed puts its signature there, by a trigger on the log, so by every
//!   writer and not only by this release's [`record`].
//!
//! Nothing here writes `ingest_state`: the lanes' cursors move only on a
//! `SlotCheckpoint`, in the consumer.

pub mod event;
mod fold;
pub mod mirror;
mod settle;
pub mod sweep;

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgConnection, PgPool};

pub use event::{Event, InvalidEvent};
pub use settle::{
    holds, remove, settle, signatures_between, slots_of, witness, Finalized, Removal, Replacement,
    Settled, Settlement,
};

use crate::types::RaffleState;
use fold::{Applied, At, Known};

/// One transaction's events, ready to write.
#[derive(Debug, Clone)]
pub struct Transaction {
    pub signature: String,
    pub slot: i64,
    pub block_time: DateTime<Utc>,
    /// `'live' | 'webhook' | 'reconcile' | 'backfill' | 'manual'`: the lane or
    /// job delivering it.
    pub source: String,
    /// The events the decoder read, in any order. An event it could not read
    /// is absent, and its index with it.
    pub events: Vec<LoggedEvent>,
}

#[derive(Debug, Clone)]
pub struct LoggedEvent {
    /// Its place among the program's events in the transaction, the ones the
    /// decoder could not read included: with the signature, its identity.
    pub index: u32,
    /// The instruction that emitted it, by its IDL name.
    pub instruction: Option<String>,
    /// That instruction's accounts by the IDL's names, `{name: address}`.
    pub accounts: Option<Value>,
    pub event: Event,
}

/// What [`record`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Recorded {
    /// Events new to the log.
    pub inserted: usize,
    /// Events the log already had: a redelivery.
    pub redelivered: usize,
    /// New events the projections show.
    pub applied: usize,
    /// New events stored and not applied, their addresses flagged for a
    /// rebuild: out of order, with no raffle to belong to yet, or a create
    /// that changes where stored events belong (orphans at its address, or
    /// another raffle's events in its slot).
    pub deferred: usize,
    /// Addresses this call flagged for a rebuild.
    pub flagged: Vec<String>,
    /// A config or registry event flagged the mirror.
    pub mirror_flagged: bool,
    /// The log holds another event at this index of the signature, or
    /// holds the signature at another slot (this index is then the first
    /// stored one): a different execution, on a fork that did not last, or
    /// a decoder that disagrees with the one that stored it. Nothing was
    /// written. Replacing a signature's events is the signature sweep's call
    /// (PIG-120), never a delivery's.
    pub contradicted: Option<u32>,
}

/// What [`rebuild`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rebuilt {
    pub address: String,
    /// The address's events, all folded again.
    pub events: usize,
    /// Its raffles, closed ones included.
    pub raffles: usize,
    /// Events with no raffle to belong to: a create that is still missing.
    pub orphans: usize,
    /// The address is still flagged: an event that belongs among the ones
    /// folded was stored while this ran, and the next rebuild places it. What
    /// was folded stands.
    pub flagged: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum RecordError {
    #[error("{signature}, event {index}: {source}")]
    Invalid {
        signature: String,
        index: u32,
        source: InvalidEvent,
    },
    #[error("{signature}: event {index} appears twice")]
    DuplicateIndex { signature: String, index: u32 },
    #[error("raffle_events {signature}, event {index}: {source}")]
    Stored {
        signature: String,
        index: i32,
        source: InvalidEvent,
    },
    /// An event of the signature was stored while [`settle`] held its lock:
    /// by a writer that does not take it. Nothing was written.
    #[error("{signature}: event {index} was stored by a writer outside the signature's lock")]
    Raced { signature: String, index: u32 },
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

/// The advisory-lock class of a signature's writers (PIG-78), its key the
/// signature's `hashtext`: a collision only makes two signatures take turns.
/// Transaction-scoped, so it cannot leak across a pooled connection.
pub const SIGNATURE_LOCK_CLASS: i32 = 78;

/// The advisory-lock class of an address's rebuilds (PIG-149), keyed the same
/// way by the address.
pub const REBUILD_LOCK_CLASS: i32 = 149;

/// Writes `transaction`'s events and applies the new ones that are in order.
pub async fn record(pool: &PgPool, transaction: &Transaction) -> Result<Recorded, RecordError> {
    let events = checked(transaction)?;
    if events.is_empty() {
        return Ok(Recorded::default());
    }

    let mut tx = pool.begin().await?;

    // Lock the addresses first, in one order for every writer, so two
    // transactions that share raffles can't deadlock.
    let mut states = lock(&mut tx, &addresses_of(&events)).await?;
    // Then the signature, so that readings of one transaction take turns even
    // when they share no raffle (a config or registry event has none): each
    // reads what the one before it wrote, and one at another slot is refused
    // rather than stored beside it. Taken after the addresses by every
    // writer, it adds no cycle to their order.
    lock_signature(&mut tx, &transaction.signature).await?;

    // The new reading may only add to what the log holds, at the slot the
    // log holds it: the same signature in another slot is another execution,
    // and its events would sort into another place.
    let stored = stored_events(&mut tx, &transaction.signature).await?;
    if let Some(index) = contradiction(&stored, transaction, &events, None) {
        return Ok(Recorded {
            contradicted: Some(index),
            ..Recorded::default()
        });
    }

    let recorded = append(&mut tx, transaction, &events, &stored, &mut states).await?;
    if recorded.contradicted.is_none() {
        // A delivery is one reading at `confirmed`. Where the signature sweep
        // has already passed this slot, nothing reads it at `finalized` again
        // unless the sweep is told of the signature by name (PIG-120): the
        // trigger on `raffle_events` has done that for every event inserted
        // above, in this transaction.
        tx.commit().await?;
    }
    Ok(recorded)
}

/// `transaction`'s events in index order, each one checked: what a writer
/// may store.
fn checked(transaction: &Transaction) -> Result<Vec<&LoggedEvent>, RecordError> {
    let mut events: Vec<&LoggedEvent> = transaction.events.iter().collect();
    events.sort_by_key(|e| e.index);
    for pair in events.windows(2) {
        if pair[0].index == pair[1].index {
            return Err(RecordError::DuplicateIndex {
                signature: transaction.signature.clone(),
                index: pair[0].index,
            });
        }
    }
    for logged in &events {
        logged
            .event
            .validate()
            .map_err(|source| RecordError::Invalid {
                signature: transaction.signature.clone(),
                index: logged.index,
                source,
            })?;
        if i32::try_from(logged.index).is_err() {
            return Err(RecordError::Invalid {
                signature: transaction.signature.clone(),
                index: logged.index,
                source: InvalidEvent("the index does not fit an integer".into()),
            });
        }
    }
    Ok(events)
}

/// The raffle addresses `events` name, in the order every writer locks them.
fn addresses_of<'a>(events: &[&'a LoggedEvent]) -> Vec<&'a str> {
    let mut addresses: Vec<&str> = events.iter().filter_map(|e| e.event.raffle()).collect();
    addresses.sort_unstable();
    addresses.dedup();
    addresses
}

/// Takes the signature's lock, for the rest of the transaction.
async fn lock_signature(conn: &mut PgConnection, signature: &str) -> sqlx::Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(SIGNATURE_LOCK_CLASS)
        .bind(signature)
        .execute(conn)
        .await?;
    Ok(())
}

/// An event of the log, as a writer compares a reading with it.
#[derive(Debug, sqlx::FromRow)]
struct StoredEvent {
    event_index: i32,
    name: String,
    data: Value,
    slot: i64,
    raffle: Option<String>,
}

/// The events the log holds of `signature`, in index order.
async fn stored_events(conn: &mut PgConnection, signature: &str) -> sqlx::Result<Vec<StoredEvent>> {
    sqlx::query_as(
        "SELECT event_index, name, data, slot, raffle FROM raffle_events \
          WHERE signature = $1 ORDER BY event_index",
    )
    .bind(signature)
    .fetch_all(conn)
    .await
}

/// The first index at which a reading contradicts what the log holds of its
/// signature: the log has the signature at another slot (the index is then
/// the first stored one), or another event at an index the reading has.
///
/// `emitted` is for a reading that knows how many events the transaction
/// emitted, the ones it could not read included ([`Finalized::emitted`]):
/// a stored event at that index or a later one is then no event of this
/// execution. A reading that does not know leaves every index it lacks alone.
fn contradiction(
    stored: &[StoredEvent],
    transaction: &Transaction,
    events: &[&LoggedEvent],
    emitted: Option<u32>,
) -> Option<u32> {
    if let Some(elsewhere) = stored.iter().find(|s| s.slot != transaction.slot) {
        return Some(elsewhere.event_index as u32);
    }
    let differs = events.iter().find(|logged| {
        stored
            .iter()
            .find(|s| s.event_index == logged.index as i32)
            .is_some_and(|s| s.name != logged.event.name() || s.data != logged.event.data())
    });
    if let Some(logged) = differs {
        return Some(logged.index);
    }
    let emitted = emitted?;
    stored
        .iter()
        .map(|s| s.event_index as u32)
        .find(|index| *index >= emitted)
}

/// Inserts the events of `transaction` the log lacks and applies the ones in
/// order, for a writer that holds the locks and has found no contradiction
/// among `stored`. Nothing is to be committed if it reports one.
async fn append(
    tx: &mut PgConnection,
    transaction: &Transaction,
    events: &[&LoggedEvent],
    stored: &[StoredEvent],
    states: &mut BTreeMap<String, AddressState>,
) -> Result<Recorded, RecordError> {
    let mut recorded = Recorded::default();
    let at = |index: u32| At {
        signature: transaction.signature.clone(),
        event_index: index as i32,
        slot: transaction.slot,
        block_time: transaction.block_time,
    };
    // The raffles at each address, read once its first event is applied.
    let mut raffles: HashMap<&str, Known> = HashMap::new();
    for logged in events {
        let inserted: Option<i32> = sqlx::query_scalar(
            "INSERT INTO raffle_events \
                (signature, event_index, slot, block_time, name, raffle, instruction, \
                 accounts, data, source) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
             ON CONFLICT (signature, event_index) DO NOTHING \
             RETURNING event_index",
        )
        .bind(&transaction.signature)
        .bind(logged.index as i32)
        .bind(transaction.slot)
        .bind(transaction.block_time)
        .bind(logged.event.name())
        .bind(logged.event.raffle())
        .bind(&logged.instruction)
        .bind(&logged.accounts)
        .bind(logged.event.data())
        .bind(&transaction.source)
        .fetch_optional(&mut *tx)
        .await?;
        if inserted.is_none() {
            // Not in the read above: a writer of the same signature stored it
            // since, and the insert waited for it to commit. The same event at
            // the same slot is a redelivery; anything else is a
            // contradiction, and nothing of this reading is written.
            if !stored.iter().any(|s| s.event_index == logged.index as i32) {
                let (name, data, slot): (String, Value, i64) = sqlx::query_as(
                    "SELECT name, data, slot FROM raffle_events \
                      WHERE signature = $1 AND event_index = $2",
                )
                .bind(&transaction.signature)
                .bind(logged.index as i32)
                .fetch_one(&mut *tx)
                .await?;
                if name != logged.event.name()
                    || data != logged.event.data()
                    || slot != transaction.slot
                {
                    return Ok(Recorded {
                        contradicted: Some(logged.index),
                        ..Recorded::default()
                    });
                }
            }
            recorded.redelivered += 1;
            continue;
        }
        recorded.inserted += 1;

        let Some(address) = logged.event.raffle() else {
            recorded.mirror_flagged = true;
            continue;
        };
        let state = states.get_mut(address).expect("every address is locked");
        // In order: the address waits for no rebuild, and the event is no
        // older than anything applied there. The same slot is in order: the
        // fold commutes within a slot.
        let in_order = !state.dirty && state.applied_slot.is_none_or(|s| transaction.slot >= s);
        let applied = if in_order {
            if !raffles.contains_key(address) {
                let known = Known {
                    instances: fold::instances(&mut *tx, address).await?,
                    unseen_since: state.unseen_since,
                };
                raffles.insert(address, known);
            }
            let known = raffles.get_mut(address).expect("just read");
            // A create the rebuild has to place, because it changes where
            // events already stored belong: the address holds orphans it may
            // be theirs, or another raffle there has events applied in this
            // slot, whose order against the create is unknown. And so every
            // event of the slot that reused the address: which raffle it is
            // turns on the rest of the slot. Folding either here would make
            // the result depend on the order of arrival.
            let create_moves = matches!(logged.event, Event::RaffleCreated(_))
                && (state.orphans > 0
                    || (!known.instances.is_empty()
                        && state.applied_slot == Some(transaction.slot)));
            if create_moves || fold::left_to_rebuild(known, transaction.slot, &logged.event) {
                Applied::Orphan
            } else {
                fold::apply(&mut *tx, address, &at(logged.index), &logged.event, known).await?
            }
        } else {
            // Stored, and left for the rebuild like an orphan.
            Applied::Orphan
        };
        match applied {
            Applied::Applied => {
                recorded.applied += 1;
                state.applied_slot = state.applied_slot.max(Some(transaction.slot));
                state.advanced = true;
            }
            Applied::Orphan => {
                recorded.deferred += 1;
                if !state.dirty {
                    state.dirty = true;
                    recorded.flagged.push(address.to_owned());
                }
            }
        }
    }

    for (address, state) in states.iter() {
        if state.advanced || recorded.flagged.iter().any(|a| a == address) {
            sqlx::query(
                "UPDATE raffle_addresses SET \
                    applied_slot = GREATEST(applied_slot, $2), \
                    dirty = $3, \
                    flagged_at = CASE WHEN $3 AND NOT dirty THEN now() ELSE flagged_at END \
                  WHERE address = $1",
            )
            .bind(address)
            .bind(state.applied_slot)
            .bind(state.dirty)
            .execute(&mut *tx)
            .await?;
        }
    }
    if recorded.mirror_flagged {
        // A read at a slot reflects every transaction up to it, so an event
        // the held read is not older than leaves the mirror clean.
        sqlx::query(
            "UPDATE raffle_mirror SET \
                flagged_slot = GREATEST(flagged_slot, $1), \
                dirty = dirty OR read_slot IS NULL OR read_slot < $1, \
                flagged_at = CASE WHEN NOT dirty AND (read_slot IS NULL OR read_slot < $1) \
                                  THEN now() ELSE flagged_at END",
        )
        .bind(transaction.slot)
        .execute(&mut *tx)
        .await?;
    }
    Ok(recorded)
}

/// An address as a writer holds it, locked.
#[derive(Debug)]
struct AddressState {
    applied_slot: Option<i64>,
    dirty: bool,
    /// Events the last rebuild found no raffle for.
    orphans: i32,
    /// The slot from which the last rebuild saw a raffle not yet created.
    unseen_since: Option<i64>,
    /// An event was applied, so `applied_slot` moved.
    advanced: bool,
}

/// Creates the addresses' rows where they are new and locks them, in address
/// order.
///
/// `NO KEY`, because nobody changes the key and a rebuild that folds a create
/// new to the projections holds the key share its foreign key takes on the
/// address until it commits: a plain `FOR UPDATE` would wait for that.
async fn lock(
    conn: &mut PgConnection,
    addresses: &[&str],
) -> sqlx::Result<BTreeMap<String, AddressState>> {
    for address in addresses {
        sqlx::query("INSERT INTO raffle_addresses (address) VALUES ($1) ON CONFLICT DO NOTHING")
            .bind(address)
            .execute(&mut *conn)
            .await?;
    }
    let rows: Vec<AddressRow> = sqlx::query_as(
        "SELECT address, applied_slot, dirty, orphan_events, unseen_raffle_slot \
           FROM raffle_addresses \
          WHERE address = ANY($1::text[]) ORDER BY address FOR NO KEY UPDATE",
    )
    .bind(addresses)
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let state = AddressState {
                applied_slot: row.applied_slot,
                dirty: row.dirty,
                orphans: row.orphan_events,
                unseen_since: row.unseen_raffle_slot,
                advanced: false,
            };
            (row.address, state)
        })
        .collect())
}

#[derive(sqlx::FromRow)]
struct AddressRow {
    address: String,
    applied_slot: Option<i64>,
    dirty: bool,
    orphan_events: i32,
    unseen_raffle_slot: Option<i64>,
}

/// Folds every event of `address` again, in one transaction: its projection
/// rows are deleted and derived from `raffle_events`, whatever order the
/// events arrived in, and the address is no longer flagged. A raffle keeps
/// its id; one whose create is no longer in the log is gone.
///
/// The fold is several statements an event, seconds for a raffle of a
/// thousand claims, and a live lane behind one write waits as long as the
/// write does. So a flagged address is folded beside its writers: they store
/// their events there and apply none, which leaves its projection rows to this
/// alone. It reads the log again for what came in meanwhile, and they wait only
/// for the last of those readings. An event that belongs among the ones already
/// folded cannot be added to them, and leaves the address flagged
/// ([`Rebuilt::flagged`]).
///
/// The writers of an address that is *not* flagged apply their events, so they
/// wait for the whole of it. A caller with no reason to rebuild one of those
/// uses [`rebuild_flagged`].
pub async fn rebuild(pool: &PgPool, address: &str) -> Result<Rebuilt, RecordError> {
    let mut tx = pool.begin().await?;
    let flagged = take_turn(&mut tx, address).await?;
    if !flagged {
        lock(&mut tx, &[address]).await?;
    }
    refold(tx, address, !flagged).await
}

/// [`rebuild`] for an address that is still flagged when its turn comes:
/// `None` if another rebuild, in this process or another, has folded it since
/// the caller saw the flag.
pub async fn rebuild_flagged(pool: &PgPool, address: &str) -> Result<Option<Rebuilt>, RecordError> {
    let mut tx = pool.begin().await?;
    if !take_turn(&mut tx, address).await? {
        return Ok(None);
    }
    refold(tx, address, false).await.map(Some)
}

/// Waits for any other rebuild of `address`, and says whether it is flagged.
/// Only a rebuild takes a flag back, so one that is set stays set from here to
/// the end of the transaction, and every writer that comes by finds it.
async fn take_turn(conn: &mut PgConnection, address: &str) -> sqlx::Result<bool> {
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(REBUILD_LOCK_CLASS)
        .bind(address)
        .execute(&mut *conn)
        .await?;
    let flagged: Option<bool> =
        sqlx::query_scalar("SELECT dirty FROM raffle_addresses WHERE address = $1")
            .bind(address)
            .fetch_optional(conn)
            .await?;
    Ok(flagged.unwrap_or(false))
}

/// A reading of the log that brings no more new events than this makes the next
/// one the last, which the address's writers wait for: folding one takes a few
/// milliseconds.
const FEW: usize = 20;

/// The rest of a rebuild, once nothing else writes the address's projection
/// rows. `locked` says whether its writers wait already.
async fn refold(
    mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
    address: &str,
    mut locked: bool,
) -> Result<Rebuilt, RecordError> {
    for table in [
        "entry_ranges",
        "entry_receipts",
        "entry_positions",
        "winners",
    ] {
        sqlx::query(&format!(
            "DELETE FROM {table} \
              WHERE raffle_id IN (SELECT id FROM raffles WHERE address = $1)"
        ))
        .bind(address)
        .execute(&mut *tx)
        .await?;
    }

    let mut known = Known::default();
    let mut orphans = 0;
    let mut log: Vec<(At, Event)> = Vec::new();
    let mut came_in = usize::MAX;
    let flagged = loop {
        let now = read_log(&mut tx, address).await?;
        // What came in since the last reading goes on from where the fold
        // stopped, exactly as if it had been read with the rest, if all of it
        // is of later slots: the fold takes the slots in order, and reads of
        // the log only the slot it is at.
        let newest = log.last().map(|(at, _)| at.slot);
        let fits = now.starts_with(&log)
            && now
                .get(log.len())
                .is_none_or(|(at, _)| Some(at.slot) > newest);
        if !fits {
            break true;
        }
        let more = now.len() - log.len();
        orphans += fold_all(&mut tx, address, &now[log.len()..], &mut known).await?;
        log = now;
        if locked {
            break false;
        }
        // Once a reading brings few, or no fewer than the one before it, the
        // next is the last: the address's writers wait for that one, so the
        // log stands still.
        if more <= FEW || more >= came_in {
            lock(&mut tx, &[address]).await?;
            locked = true;
        }
        came_in = more;
    };

    // The creates folded, by their events: what the raffles kept are.
    let (created_signatures, created_indexes): (Vec<&str>, Vec<i32>) = log
        .iter()
        .filter(|(_, event)| matches!(event, Event::RaffleCreated(_)))
        .map(|(at, _)| (at.signature.as_str(), at.event_index))
        .unzip();
    sqlx::query(
        "DELETE FROM raffles r WHERE address = $1 \
            AND NOT EXISTS (SELECT 1 FROM unnest($2::text[], $3::integer[]) AS c (signature, index) \
                             WHERE c.signature = r.created_signature \
                               AND c.index = r.created_event_index)",
    )
    .bind(address)
    .bind(&created_signatures)
    .bind(&created_indexes)
    .execute(&mut *tx)
    .await?;

    // Still flagged, it goes to the back of the queue: the clock, since
    // `now()` is when this transaction began. Clean, it has folded the whole
    // log with its writers waiting, so the newest slot applied is the log's
    // newest, which is an older one than before where the sweep took events
    // out of the log (PIG-120). Left where it was, it would send every event
    // that arrives at a slot in between to another rebuild.
    sqlx::query(
        "UPDATE raffle_addresses SET \
            applied_slot = CASE WHEN $5 THEN GREATEST(applied_slot, $2) ELSE $2 END, \
            dirty = $5, \
            flagged_at = CASE WHEN $5 THEN clock_timestamp() ELSE flagged_at END, \
            orphan_events = $3, unseen_raffle_slot = $4, rebuilt_at = now() \
          WHERE address = $1",
    )
    .bind(address)
    .bind(log.last().map(|(at, _)| at.slot))
    .bind(i32::try_from(orphans).unwrap_or(i32::MAX))
    .bind(known.unseen_since)
    .bind(flagged)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    Ok(Rebuilt {
        address: address.to_owned(),
        events: log.len(),
        raffles: known.instances.len(),
        orphans,
        flagged,
    })
}

/// Every event of `address` in the log, in the order the fold takes them.
async fn read_log(conn: &mut PgConnection, address: &str) -> Result<Vec<(At, Event)>, RecordError> {
    let rows: Vec<(String, i32, i64, DateTime<Utc>, String, Value)> = sqlx::query_as(
        "SELECT signature, event_index, slot, block_time, name, data \
           FROM raffle_events WHERE raffle = $1",
    )
    .bind(address)
    .fetch_all(conn)
    .await?;
    let mut events = Vec::with_capacity(rows.len());
    for (signature, index, slot, block_time, name, data) in rows {
        let stored = |source| RecordError::Stored {
            signature: signature.clone(),
            index,
            source,
        };
        let event = Event::from_stored(&name, data).map_err(stored)?;
        event.validate().map_err(stored)?;
        let at = At {
            signature: signature.clone(),
            event_index: index,
            slot,
            block_time,
        };
        events.push((at, event));
    }
    events.sort_by(|(a, x), (b, y)| {
        (a.slot, x.rank_in_slot(), &a.signature, a.event_index).cmp(&(
            b.slot,
            y.rank_in_slot(),
            &b.signature,
            b.event_index,
        ))
    });
    Ok(events)
}

/// Folds `events`, in the order given, after what `known` already holds.
/// Returns how many of them have no raffle to belong to.
async fn fold_all(
    conn: &mut PgConnection,
    address: &str,
    events: &[(At, Event)],
    known: &mut Known,
) -> sqlx::Result<usize> {
    let mut orphans = 0;
    for (at, event) in events {
        if let Applied::Orphan = fold::apply(conn, address, at, event, known).await? {
            orphans += 1;
        }
    }
    Ok(orphans)
}

/// Up to `limit` addresses flagged for a rebuild and not in `except`, the
/// longest-waiting first.
///
/// For a caller that rebuilds them one by one and carries on past one that
/// fails, as the ingester's rebuild task does (PIG-149; [`rebuild_dirty`]
/// stops at the first error). An address that failed keeps its flag and its
/// place in this order, so without `except` enough of them would be all this
/// ever lists.
pub async fn dirty_addresses(
    pool: &PgPool,
    limit: i64,
    except: &[String],
) -> sqlx::Result<Vec<String>> {
    sqlx::query_scalar(
        "SELECT address FROM raffle_addresses WHERE dirty AND address <> ALL($2) \
          ORDER BY flagged_at NULLS FIRST, address LIMIT $1",
    )
    .bind(limit)
    .bind(except)
    .fetch_all(pool)
    .await
}

/// Rebuilds up to `limit` flagged addresses, the longest-waiting first, each
/// in a transaction of its own.
pub async fn rebuild_dirty(pool: &PgPool, limit: i64) -> Result<Vec<Rebuilt>, RecordError> {
    let addresses = dirty_addresses(pool, limit, &[]).await?;
    let mut rebuilt = Vec::with_capacity(addresses.len());
    for address in addresses {
        rebuilt.extend(rebuild_flagged(pool, &address).await?);
    }
    Ok(rebuilt)
}

/// A raffle as its page shows it: its state, with "ended" for an Active
/// raffle whose entries have closed. No instruction ends a raffle, so no
/// row stores it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
    Active,
    Ended,
    Drawing,
    Drawn,
    Settled,
    Cancelled,
}

pub fn phase(state: RaffleState, end_ts: DateTime<Utc>, now: DateTime<Utc>) -> Phase {
    match state {
        RaffleState::Active if now >= end_ts => Phase::Ended,
        RaffleState::Active => Phase::Active,
        RaffleState::Drawing => Phase::Drawing,
        RaffleState::Drawn => Phase::Drawn,
        RaffleState::Settled => Phase::Settled,
        RaffleState::Cancelled => Phase::Cancelled,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn a_raffle_has_ended_from_its_end_on_while_it_is_active() {
        let end = Utc.timestamp_opt(1_800_000_000, 0).unwrap();
        let before = end - chrono::Duration::seconds(1);
        assert_eq!(phase(RaffleState::Active, end, before), Phase::Active);
        assert_eq!(phase(RaffleState::Active, end, end), Phase::Ended);
        // Past its end, a raffle in any other state is that state.
        let after = end + chrono::Duration::days(1);
        assert_eq!(phase(RaffleState::Drawing, end, after), Phase::Drawing);
        assert_eq!(phase(RaffleState::Cancelled, end, after), Phase::Cancelled);
    }

    #[test]
    fn the_state_ranks_match_the_migration() {
        let migration = include_str!("../../migrations/20261217001100_raffles.sql");
        for state in RaffleState::ALL {
            let line = format!("WHEN '{}' THEN {}", state.as_str(), state.rank());
            assert!(migration.contains(&line), "{line}");
        }
    }
}
