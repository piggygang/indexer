//! What the finalized chain has of a signature, written over what a delivery
//! left (PIG-120). The contract is in
//! `migrations/20261221001200_raffle_sweep.sql`.
//!
//! A delivery ([`super::record`]) may only add to the log, and refuses a
//! reading that contradicts it. That is right for a delivery, which is one
//! reading at `confirmed` among several, and it leaves two things nobody
//! mends: a transaction first read without one of its events, whose later
//! events sit at the wrong indexes for good, and a transaction that ran again
//! in another slot once its fork was dropped. [`settle`] is for the one reader
//! whose reading stands, the signature sweep's at `finalized`.

use std::collections::{BTreeMap, BTreeSet};

use sqlx::{PgConnection, PgPool, Postgres};

use super::{
    addresses_of, append, checked, contradiction, lock, lock_signature, stored_events, sweep,
    AddressState, InvalidEvent, LoggedEvent, RecordError, Recorded, StoredEvent, Transaction,
};

/// A transaction as the finalized chain has it.
#[derive(Debug, Clone)]
pub struct Finalized {
    /// Its events, as this release reads them: none for one that emitted
    /// none.
    pub transaction: Transaction,
    /// How many events the program emitted in it, the ones this release
    /// cannot read included. An index below it that `transaction` lacks is
    /// an event this reading says nothing about; one at or past it is no
    /// event of this execution.
    pub emitted: u32,
}

/// What [`settle`] did, and what the log holds of the signature for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settlement {
    pub settled: Settled,
    /// The events the log holds of the signature now, counted under its
    /// lock: the finalized reading's, and with them the stored ones it says
    /// nothing against. A delivery can only add to them, so the log holding
    /// another number later is the log holding something this reading was
    /// not held against (`sweep::advance`).
    pub held: usize,
}

/// What [`settle`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Settled {
    /// The reading agreed with the log, and was written as a delivery's is.
    /// Nothing inserted means the log already had all of it.
    Recorded(Recorded),
    /// The log held another reading of the signature, which this one
    /// replaced.
    Replaced(Replacement),
}

/// A signature's stored events, deleted for what the finalized chain has.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Replacement {
    /// Stored events deleted.
    pub removed: usize,
    /// The finalized reading's events, stored in their place and not applied.
    pub inserted: usize,
    /// Every raffle address either reading names: all flagged for a rebuild.
    pub flagged: Vec<String>,
    /// Either reading held a config or registry event, so the mirror is
    /// flagged.
    pub mirror_flagged: bool,
}

/// What [`remove`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Removal {
    /// The log held the signature where the caller saw it, and its events are
    /// deleted.
    Removed(Replacement),
    /// The log holds nothing of the signature.
    NotHeld,
    /// The log holds the signature somewhere the caller did not see it: in
    /// another slot, or where it saw none. That is another execution than the
    /// one found absent, so nothing was deleted, and the signature stays on
    /// the sweep's list if it was there.
    Moved,
}

/// Writes a transaction as the finalized chain has it.
///
/// Where the reading agrees with what the log holds of the signature, this is
/// [`super::record`]: the events the log lacks are inserted and applied in
/// order. Where it does not — the log has the signature at another slot,
/// another event at one of its indexes, or an event at an index the
/// transaction never emitted — the stored events are deleted and the
/// reading's stored in their place, in one Postgres transaction under a
/// delivery's locks, and every address either reading names is flagged for
/// the rebuild that takes the deleted events out of the projections.
///
/// Either way the signature is the chain's word now, and in the same
/// transaction it leaves the list of what the sweep still has to ask after
/// ([`sweep::pending`]).
pub async fn settle(pool: &PgPool, finalized: &Finalized) -> Result<Settlement, RecordError> {
    let transaction = &finalized.transaction;
    let events = checked(transaction)?;
    if let Some(beyond) = events.iter().find(|e| e.index >= finalized.emitted) {
        return Err(RecordError::Invalid {
            signature: transaction.signature.clone(),
            index: beyond.index,
            source: InvalidEvent(format!(
                "the transaction emitted {} event(s)",
                finalized.emitted
            )),
        });
    }

    let named = stored_addresses(pool, &transaction.signature).await?;
    if events.is_empty()
        && named.is_empty()
        && !sweep::is_pending(pool, &transaction.signature).await?
    {
        // Nothing read, nothing stored, and nobody waiting to hear of it:
        // almost every transaction that names the program and emits nothing,
        // and not worth a lock.
        return Ok(Settlement {
            settled: Settled::Recorded(Recorded::default()),
            held: 0,
        });
    }
    let (mut tx, mut states, stored) =
        lock_both(pool, &transaction.signature, &addresses_of(&events), named).await?;

    if contradiction(&stored, transaction, &events, Some(finalized.emitted)).is_none() {
        let recorded = append(&mut tx, transaction, &events, &stored, &mut states).await?;
        // Every writer of the signature takes its lock, so no event of it can
        // have been stored since `stored` was read.
        if let Some(index) = recorded.contradicted {
            return Err(RecordError::Raced {
                signature: transaction.signature.clone(),
                index,
            });
        }
        sweep::settled(&mut tx, &transaction.signature).await?;
        tx.commit().await?;
        return Ok(Settlement {
            held: stored.len() + recorded.inserted,
            settled: Settled::Recorded(recorded),
        });
    }

    let replaced = replace(
        &mut tx,
        &transaction.signature,
        &stored,
        Some((transaction, &events)),
    )
    .await?;
    sweep::settled(&mut tx, &transaction.signature).await?;
    tx.commit().await?;
    Ok(Settlement {
        held: replaced.inserted,
        settled: Settled::Replaced(replaced),
    })
}

/// Deletes the events the log holds of `signature`, which the finalized chain
/// has nothing for: it is not there. Under the same locks as [`settle`], with
/// the same flags, and off the sweep's list in the same transaction.
///
/// `seen_at` is the slot the caller saw the signature stored at when it asked
/// the chain, `None` if it saw nothing stored. The chain's "not there" is
/// about that execution: if the log holds the signature in another slot by
/// now, another writer has stored another execution of it since — the one the
/// transaction got once its fork was dropped — and deleting that would take
/// out what the chain does have, behind a checkpoint that has moved past it.
/// So only what the caller saw is deleted ([`Removal::Moved`] otherwise).
pub async fn remove(
    pool: &PgPool,
    signature: &str,
    seen_at: Option<i64>,
) -> Result<Removal, RecordError> {
    let named = stored_addresses(pool, signature).await?;
    if named.is_empty() && !sweep::is_pending(pool, signature).await? {
        return Ok(Removal::NotHeld);
    }
    let (mut tx, _, stored) = lock_both(pool, signature, &[], named).await?;
    if stored.is_empty() {
        // Nothing to hold against the chain, so nothing to ask after.
        sweep::settled(&mut tx, signature).await?;
        tx.commit().await?;
        return Ok(Removal::NotHeld);
    }
    if stored.iter().any(|event| Some(event.slot) != seen_at) {
        return Ok(Removal::Moved);
    }
    let replaced = replace(&mut tx, signature, &stored, None).await?;
    sweep::settled(&mut tx, signature).await?;
    tx.commit().await?;
    Ok(Removal::Removed(replaced))
}

/// Does the log hold an event of `signature`?
pub async fn holds(pool: &PgPool, signature: &str) -> sqlx::Result<bool> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM raffle_events WHERE signature = $1)")
        .bind(signature)
        .fetch_one(pool)
        .await
}

/// The signatures the log holds in the slots `from` to `through`, both
/// included, each with the slot it is stored at, oldest first.
pub async fn signatures_between(
    pool: &PgPool,
    from: i64,
    through: i64,
) -> sqlx::Result<Vec<(String, i64)>> {
    sqlx::query_as(
        "SELECT DISTINCT signature, slot FROM raffle_events \
          WHERE slot >= $1 AND slot <= $2 ORDER BY slot, signature",
    )
    .bind(from)
    .bind(through)
    .fetch_all(pool)
    .await
}

/// The slot the log holds each of `signatures` at, for the ones it holds: a
/// signature's events are all of one slot, since a reading at another is
/// refused or replaces them.
pub async fn slots_of(pool: &PgPool, signatures: &[String]) -> sqlx::Result<Vec<(String, i64)>> {
    sqlx::query_as(
        "SELECT DISTINCT signature, slot FROM raffle_events WHERE signature = ANY($1::text[])",
    )
    .bind(signatures)
    .fetch_all(pool)
    .await
}

/// A transaction the sweep has read from the finalized chain, to hold a node's
/// answer about another one against: `(signature, slot)`.
///
/// A node says "I do not know it" of a transaction that was dropped with its
/// fork, and of every transaction older than the history it keeps. Only the
/// first is a reason to delete, and the answer alone does not tell them
/// apart. An answer that also knows a transaction which is on the finalized
/// chain, in the slot the log holds the other in or an earlier one, comes
/// from a history that reaches that slot.
///
/// Such a transaction is one the log holds in the slots `since..=behind`,
/// from the program's first to the one the checkpoint has passed, and which
/// is not on the list of what is still to be asked after: every signature
/// there was either read from the finalized listing or put on that list
/// (`sweep::advance`). The newest at or below `slot` is the one, as near the
/// asked-after slot as there is. Where the log has none that old, its oldest:
/// good for the signatures from its slot on, which the caller has to check,
/// and for nothing older. `None` where the sweep has vouched for nothing yet.
pub async fn witness(
    pool: &PgPool,
    slot: i64,
    since: i64,
    behind: i64,
) -> sqlx::Result<Option<(String, i64)>> {
    const VOUCHED: &str = "FROM raffle_events e \
        WHERE e.slot >= $1 AND e.slot <= $2 \
          AND NOT EXISTS (SELECT 1 FROM raffle_sweep_pending p WHERE p.signature = e.signature)";
    let nearest: Option<(String, i64)> = sqlx::query_as(&format!(
        "SELECT e.signature, e.slot {VOUCHED} ORDER BY e.slot DESC, e.signature DESC LIMIT 1"
    ))
    .bind(since)
    .bind(behind.min(slot))
    .fetch_optional(pool)
    .await?;
    if nearest.is_some() {
        return Ok(nearest);
    }
    sqlx::query_as(&format!(
        "SELECT e.signature, e.slot {VOUCHED} ORDER BY e.slot, e.signature LIMIT 1"
    ))
    .bind(since)
    .bind(behind)
    .fetch_optional(pool)
    .await
}

/// The raffle of each event the log holds of `signature`, `None` for a config
/// or registry event's: read with no lock held, to know what to lock.
async fn stored_addresses(pool: &PgPool, signature: &str) -> sqlx::Result<Vec<Option<String>>> {
    sqlx::query_scalar("SELECT raffle FROM raffle_events WHERE signature = $1")
        .bind(signature)
        .fetch_all(pool)
        .await
}

/// Begins a transaction that holds a writer's locks for both readings of
/// `signature`: the addresses `reading` names and those of the events stored
/// for it, in address order, and then the signature. Returns the stored
/// events as they stand under those locks.
///
/// The stored events' addresses have to be known before the signature's lock
/// is taken, since every writer locks addresses first, and nothing holds them
/// still until then. So they are read ahead (`named`), and read again once the
/// signature is locked: if a delivery stored an event at another address in
/// between, the transaction is given up and begun again with that address.
async fn lock_both<'p>(
    pool: &'p PgPool,
    signature: &str,
    reading: &[&str],
    named: Vec<Option<String>>,
) -> sqlx::Result<(
    sqlx::Transaction<'p, Postgres>,
    BTreeMap<String, AddressState>,
    Vec<StoredEvent>,
)> {
    let mut wanted: BTreeSet<String> = reading.iter().map(|a| (*a).to_owned()).collect();
    wanted.extend(named.into_iter().flatten());
    loop {
        let mut tx = pool.begin().await?;
        let addresses: Vec<&str> = wanted.iter().map(String::as_str).collect();
        let states = lock(&mut tx, &addresses).await?;
        lock_signature(&mut tx, signature).await?;
        let stored = stored_events(&mut tx, signature).await?;
        let unlocked: Vec<String> = stored
            .iter()
            .filter_map(|s| s.raffle.clone())
            .filter(|address| !wanted.contains(address))
            .collect();
        if unlocked.is_empty() {
            return Ok((tx, states, stored));
        }
        // Each round locks at least one address more, of the few one
        // transaction's events can name.
        tx.rollback().await?;
        wanted.extend(unlocked);
    }
}

/// Deletes `stored`, the events the log holds of `signature`, and stores
/// `reading`'s in their place, for a writer that holds the locks of both.
async fn replace(
    tx: &mut PgConnection,
    signature: &str,
    stored: &[StoredEvent],
    reading: Option<(&Transaction, &[&LoggedEvent])>,
) -> Result<Replacement, RecordError> {
    let mut flagged: BTreeSet<&str> = stored.iter().filter_map(|s| s.raffle.as_deref()).collect();
    // The newest slot of a config or registry event in either reading.
    let mut mirror_slot = stored
        .iter()
        .filter(|s| s.raffle.is_none())
        .map(|s| s.slot)
        .max();

    let removed = sqlx::query("DELETE FROM raffle_events WHERE signature = $1")
        .bind(signature)
        .execute(&mut *tx)
        .await?
        .rows_affected() as usize;

    let mut inserted = 0;
    if let Some((transaction, events)) = reading {
        for logged in events {
            // No `ON CONFLICT`: the index is free, and anything else is an
            // error that leaves the log as it was.
            sqlx::query(
                "INSERT INTO raffle_events \
                    (signature, event_index, slot, block_time, name, raffle, instruction, \
                     accounts, data, source) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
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
            .execute(&mut *tx)
            .await?;
            inserted += 1;
            match logged.event.raffle() {
                Some(address) => {
                    flagged.insert(address);
                }
                None => mirror_slot = mirror_slot.max(Some(transaction.slot)),
            }
        }
    }

    let flagged: Vec<String> = flagged.into_iter().map(str::to_owned).collect();
    // Flagged, the addresses' writers apply nothing, and the rebuild folds
    // what the log holds now: what was applied of the deleted events goes
    // with the rows it deletes.
    sqlx::query(
        "UPDATE raffle_addresses SET dirty = true, \
            flagged_at = CASE WHEN dirty THEN flagged_at ELSE now() END \
          WHERE address = ANY($1::text[])",
    )
    .bind(&flagged)
    .execute(&mut *tx)
    .await?;
    if let Some(slot) = mirror_slot {
        // Whatever the mirror was last read at: that read may have been of
        // the fork the deleted events ran on.
        sqlx::query(
            "UPDATE raffle_mirror SET \
                flagged_slot = GREATEST(flagged_slot, $1), dirty = true, \
                flagged_at = CASE WHEN dirty THEN flagged_at ELSE now() END",
        )
        .bind(slot)
        .execute(&mut *tx)
        .await?;
    }
    Ok(Replacement {
        removed,
        inserted,
        flagged,
        mirror_flagged: mirror_slot.is_some(),
    })
}
