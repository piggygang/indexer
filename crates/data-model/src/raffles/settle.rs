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
    addresses_of, append, checked, contradiction, lock, lock_signature, stored_events,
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
pub async fn settle(pool: &PgPool, finalized: &Finalized) -> Result<Settled, RecordError> {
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
    if events.is_empty() && named.is_empty() {
        // Nothing read and nothing stored: almost every transaction that
        // names the program and emits nothing, and not worth a lock.
        return Ok(Settled::Recorded(Recorded::default()));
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
        tx.commit().await?;
        return Ok(Settled::Recorded(recorded));
    }

    let replaced = replace(
        &mut tx,
        &transaction.signature,
        &stored,
        Some((transaction, &events)),
    )
    .await?;
    tx.commit().await?;
    Ok(Settled::Replaced(replaced))
}

/// Deletes the events the log holds of `signature`, which the finalized chain
/// has nothing for: it is not there, or it failed there. Under the same locks
/// as [`settle`], and with the same flags. Nothing removed means the log held
/// none.
pub async fn remove(pool: &PgPool, signature: &str) -> Result<Replacement, RecordError> {
    let named = stored_addresses(pool, signature).await?;
    if named.is_empty() {
        return Ok(Replacement::default());
    }
    let (mut tx, _, stored) = lock_both(pool, signature, &[], named).await?;
    if stored.is_empty() {
        return Ok(Replacement::default());
    }
    let replaced = replace(&mut tx, signature, &stored, None).await?;
    tx.commit().await?;
    Ok(replaced)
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
