//! The signature sweep's durable state (PIG-120): its checkpoint, when its
//! last run ended and what that run did. One row of `raffle_job_state`, which
//! `migrations/20261221001200_raffle_sweep.sql` describes.
//!
//! The sweep itself is the ingester's (`services/ingester/src/raffles/sweep.rs`);
//! this is its SQL, which stays in this crate like every other statement.

use anyhow::Context;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{PgConnection, PgPool};

/// `raffle_job_state.kind` for the signature sweep.
pub const KIND: &str = "signature_sweep";

/// The advisory lock between the checkpoint's move and the look an insert
/// into the log takes at it (PIG-120), transaction-scoped like the writer's
/// own.
///
/// The checkpoint may pass a slot only once every signature the log holds
/// there is either verified against the finalized chain or on the list of
/// what is still to be asked after ([`advance`]), and an event stored in a
/// slot the checkpoint has passed puts its signature on that list — by the
/// trigger on `raffle_events`, whoever the writer is. Each reads what the
/// other writes, so they take turns: [`advance`] holds this exclusively from
/// before it reads the log until it commits, and an insert holds it shared
/// from before it reads the checkpoint until its transaction ends. Without it
/// an insert could read the old checkpoint, and commit after the log was read
/// without its event.
///
/// The trigger names the class by its number, and a test holds the two
/// together. One key for every program: an event does not say which
/// program's sweep it is behind, and a database holds one program's log.
pub const LOCK_CLASS: i32 = 120;

/// How far the sweep has read: every signature the finalized chain lists for
/// the program in this slot or an earlier one has been settled, and the next
/// run reads the slots after it.
///
/// It moves a whole slot at a time, once the slot's last transaction is
/// settled. A run can stop between two transactions of one slot, and the
/// order of a slot's transactions in the listing is the node's own, so "what
/// comes after this signature" is not something to stake a missed event on:
/// a slot the run did not finish is read again in full.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Checkpoint {
    /// The newest signature the listing had in that slot. The next listing
    /// is asked to stop before it, which shortens the answer and decides
    /// nothing: the slot does.
    pub signature: String,
    pub slot: i64,
}

/// When the sweep last ended, which is all its schedule asks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LastRun {
    /// No run was ever begun for the program.
    Never,
    /// One is under way, or stopped with more to read, or never got to say
    /// how it ended.
    Unfinished,
    Finished(DateTime<Utc>),
}

/// [`LastRun`] for `program_id`. It does not read the cursor: a row whose
/// cursor is no checkpoint still has a schedule, and the run that fails on it
/// says so in `last_error`.
pub async fn last_run(pool: &PgPool, program_id: &str) -> sqlx::Result<LastRun> {
    let row: Option<(Option<DateTime<Utc>>,)> = sqlx::query_as(
        "SELECT finished_at FROM raffle_job_state WHERE program_id = $1 AND kind = $2",
    )
    .bind(program_id)
    .bind(KIND)
    .fetch_optional(pool)
    .await?;
    Ok(match row {
        None => LastRun::Never,
        Some((None,)) => LastRun::Unfinished,
        Some((Some(finished),)) => LastRun::Finished(finished),
    })
}

/// `raffle_job_state.cursor` as the sweep writes it. Strict, so that a cursor
/// some other hand wrote is an error and never half a checkpoint.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    signature: Option<String>,
    slot: Option<i64>,
}

/// The sweep's row.
#[derive(Debug, Clone, PartialEq)]
pub struct State {
    /// `None` until a run has read a slot.
    pub checkpoint: Option<Checkpoint>,
    /// `running`, `done` or `failed`.
    pub status: String,
    /// The last run's counters.
    pub progress: Value,
    pub last_error: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    /// When the last run ended. `None` while one is under way, and after one
    /// that was cut short or stopped with more to read: the job is due.
    pub finished_at: Option<DateTime<Utc>>,
}

/// How a run ended.
#[derive(Debug, Clone)]
pub struct Finished {
    /// `done`, `failed`, or `running` for a run that stopped with more to
    /// read.
    pub status: &'static str,
    pub progress: Value,
    pub last_error: Option<String>,
    /// `None` leaves the job due at once.
    pub finished_at: Option<DateTime<Utc>>,
}

/// The sweep's state for `program_id`: `None` before its first run.
///
/// A cursor that is there and is not a checkpoint is an error, never "no
/// checkpoint": that would send the sweep back to the program's first slot.
pub async fn state(pool: &PgPool, program_id: &str) -> anyhow::Result<Option<State>> {
    type Row = (
        Value,
        String,
        Value,
        Option<String>,
        Option<DateTime<Utc>>,
        Option<DateTime<Utc>>,
    );
    let row: Option<Row> = sqlx::query_as(
        "SELECT cursor, status, progress, last_error, started_at, finished_at \
           FROM raffle_job_state WHERE program_id = $1 AND kind = $2",
    )
    .bind(program_id)
    .bind(KIND)
    .fetch_optional(pool)
    .await?;
    let Some((cursor, status, progress, last_error, started_at, finished_at)) = row else {
        return Ok(None);
    };
    let no_checkpoint = || {
        format!("raffle_job_state: the {KIND} cursor of {program_id} is no checkpoint: {cursor}")
    };
    let read: Cursor = serde_json::from_value(cursor.clone()).with_context(no_checkpoint)?;
    let checkpoint = match (read.signature, read.slot) {
        (Some(signature), Some(slot)) => Some(Checkpoint { signature, slot }),
        (None, None) => None,
        // Half of one: which half to believe is not this function's call.
        _ => anyhow::bail!(no_checkpoint()),
    };
    Ok(Some(State {
        checkpoint,
        status,
        progress,
        last_error,
        started_at,
        finished_at,
    }))
}

/// Marks a run as under way. `finished_at` is cleared, so a run that never
/// reaches [`finish`] — a shutdown, a crash — leaves the job due at once.
///
/// `started_at` is also what the run is known by when it ends: the row is the
/// run's that began last, and only that one's outcome is written to it.
pub async fn begin(pool: &PgPool, program_id: &str, started_at: DateTime<Utc>) -> sqlx::Result<()> {
    sqlx::query(
        "INSERT INTO raffle_job_state (program_id, kind, status, started_at) \
         VALUES ($1, $2, 'running', $3) \
         ON CONFLICT (program_id, kind) DO UPDATE \
            SET status = 'running', started_at = EXCLUDED.started_at, finished_at = NULL, \
                updated_at = now()",
    )
    .bind(program_id)
    .bind(KIND)
    .bind(started_at)
    .execute(pool)
    .await?;
    Ok(())
}

/// A signature a run has just held against the finalized chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verified {
    pub signature: String,
    /// The events the log held of it when that was done, under its lock
    /// (`raffles::Settlement::held`).
    pub events: usize,
}

/// Moves the checkpoint to `checkpoint`, past the slots `from` to its own,
/// and returns the signatures the log holds in those slots that it does not
/// hold as `verified` has them: they are on the list of what is still to be
/// asked after ([`pending`]) by the time the checkpoint has passed them, in
/// one transaction with its move.
///
/// `verified` are the signatures of those slots the caller has just held
/// against the finalized chain and left with events in the log, each with how
/// many. Anything else the log holds there is not the chain's word: a
/// signature the listing did not carry, one the chain has without events and
/// a delivery stored some for since — and one a delivery has added an event
/// to since it was verified, which is why the number is held against the log
/// and the name alone is not enough. A delivery may only add, so a signature
/// with as many events as were verified has the ones that were. No run reads
/// the slot again, so the list is what brings one back to it.
///
/// The checkpoint does not move back: two ingesters sweep side by side during
/// a deploy, and the one that is behind must not take the other's back. Its
/// signatures are put on the list all the same, which costs a look at each.
pub async fn advance(
    pool: &PgPool,
    program_id: &str,
    checkpoint: &Checkpoint,
    from: i64,
    verified: &[Verified],
) -> sqlx::Result<Vec<String>> {
    let signatures: Vec<&str> = verified.iter().map(|v| v.signature.as_str()).collect();
    let events: Vec<i64> = verified.iter().map(|v| v.events as i64).collect();
    let mut tx = pool.begin().await?;
    // Before the log is read: every insert that looked at the old checkpoint
    // has committed, and the next one sees the new.
    sqlx::query("SELECT pg_advisory_xact_lock($1, 0)")
        .bind(LOCK_CLASS)
        .execute(&mut *tx)
        .await?;
    let unverified: Vec<String> = sqlx::query_scalar(
        "SELECT stored.signature            FROM (SELECT signature, count(*) AS events FROM raffle_events                   WHERE slot >= $1 AND slot <= $2 GROUP BY signature) stored           WHERE NOT EXISTS (                     SELECT 1 FROM unnest($3::text[], $4::bigint[]) AS verified(signature, events)                      WHERE verified.signature = stored.signature                        AND verified.events = stored.events)           ORDER BY stored.signature",
    )
    .bind(from)
    .bind(checkpoint.slot)
    .bind(&signatures)
    .bind(&events)
    .fetch_all(&mut *tx)
    .await?;
    if !unverified.is_empty() {
        sqlx::query(
            "INSERT INTO raffle_sweep_pending (signature) SELECT unnest($1::text[])              ON CONFLICT (signature) DO NOTHING",
        )
        .bind(&unverified)
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query(
        "UPDATE raffle_job_state SET cursor = $3, updated_at = now()           WHERE program_id = $1 AND kind = $2             AND (NOT cursor ? 'slot' OR (cursor->>'slot')::bigint <= $4)",
    )
    .bind(program_id)
    .bind(KIND)
    .bind(sqlx::types::Json(checkpoint))
    .bind(checkpoint.slot)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(unverified)
}

/// What is still to be asked after by name: the signatures the log holds, or
/// held, in slots the checkpoint has passed, which nothing has held against
/// the finalized chain since. The ones the checkpoint passed unverified
/// ([`advance`]) and the ones stored behind it afterwards, which the trigger
/// on `raffle_events` puts here in the transaction that stores them —
/// whichever release the writer is, so one from before the sweep, beside this
/// one during a deploy or in its place after a rollback, leaves nothing
/// behind the checkpoint unasked either.
///
/// No run reads those slots again, so each run asks after these, and one
/// leaves the list only in the transaction that settles or removes it
/// (`raffles::settle`, `raffles::remove`).
///
/// In the order they take their turns in: the ones no run has fetched yet,
/// then the ones a run fetched for nothing, longest ago first ([`asked`]).
pub async fn pending(pool: &PgPool) -> sqlx::Result<Vec<Pending>> {
    sqlx::query_as(
        "SELECT signature, asked_at FROM raffle_sweep_pending \
          ORDER BY asked_at NULLS FIRST, flagged_at, signature",
    )
    .fetch_all(pool)
    .await
}

/// A signature still to be asked after.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Pending {
    pub signature: String,
    /// When a run last fetched its transaction and got no last word on it.
    pub asked_at: Option<DateTime<Utc>>,
}

/// Records that a run fetched `signature`'s transaction and got no last word
/// on it: it goes to the back of the list, behind every signature not asked
/// after since. A run fetches only so many, and one the node will neither
/// finalize nor disown would otherwise be fetched first by every run, with
/// the ones behind it never reached.
///
/// It is put on the list if it was not there: a signature above the
/// checkpoint, asked after from the log, has a turn to keep as well. That
/// costs nothing it did not owe. It is asked after anyway while it is above
/// the checkpoint, and goes on the list when the checkpoint passes it.
pub async fn asked(pool: &PgPool, signature: &str) -> sqlx::Result<()> {
    // The clock's time and not the transaction's: two of one run are in the
    // order they were asked in.
    sqlx::query(
        "INSERT INTO raffle_sweep_pending (signature, asked_at) VALUES ($1, clock_timestamp()) \
         ON CONFLICT (signature) DO UPDATE SET asked_at = clock_timestamp()",
    )
    .bind(signature)
    .execute(pool)
    .await?;
    Ok(())
}

/// Takes `signature` off the list, for the writer that has just settled or
/// removed it, in its transaction and under the signature's lock. A delivery
/// of it that comes after waits for that lock, and puts it back.
pub(super) async fn settled(conn: &mut PgConnection, signature: &str) -> sqlx::Result<()> {
    sqlx::query("DELETE FROM raffle_sweep_pending WHERE signature = $1")
        .bind(signature)
        .execute(conn)
        .await?;
    Ok(())
}

/// Is `signature` on the list?
pub(super) async fn is_pending(pool: &PgPool, signature: &str) -> sqlx::Result<bool> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM raffle_sweep_pending WHERE signature = $1)")
        .bind(signature)
        .fetch_one(pool)
        .await
}

/// Records how the run that began at `started_at` ended, and its counters,
/// and says whether it did: `false` where another run has begun since, and
/// the row is that one's.
///
/// Two ingesters sweep side by side during a deploy. The outcome of the run
/// that began first, written over the row of one still under way, would read
/// as that one's end: cut short after it, the job would wait out an interval
/// where it is due at once, and the row would say `done` of work that is not.
/// So a run ends the row only while it is the last that began. What it did
/// is in the log, the checkpoint and the list whichever way that goes; only
/// its counters are not kept, which is why the caller is told.
pub async fn finish(
    pool: &PgPool,
    program_id: &str,
    started_at: DateTime<Utc>,
    finished: &Finished,
) -> sqlx::Result<bool> {
    let ended = sqlx::query(
        "UPDATE raffle_job_state \
            SET status = $3, progress = $4, last_error = $5, finished_at = $6, updated_at = now() \
          WHERE program_id = $1 AND kind = $2 AND started_at = $7",
    )
    .bind(program_id)
    .bind(KIND)
    .bind(finished.status)
    .bind(&finished.progress)
    .bind(&finished.last_error)
    .bind(finished.finished_at)
    .bind(started_at)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(ended > 0)
}
