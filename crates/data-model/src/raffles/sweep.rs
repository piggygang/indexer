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

/// The advisory lock between the checkpoint's move and a delivery's look at
/// it (PIG-120), transaction-scoped like the writer's own.
///
/// The checkpoint may pass a slot only once every signature the log holds
/// there is either verified against the finalized chain or on the `pending`
/// list ([`advance`]), and a delivery that stores an event in a slot the
/// checkpoint has passed puts its signature on that list itself
/// ([`flag_behind`]). Each reads what the other writes, so they take turns:
/// [`advance`] holds this exclusively from before it reads the log until it
/// commits, and a delivery holds it shared from before it reads the checkpoint
/// until it commits. Without it a delivery could read the old checkpoint,
/// and commit after the log was read without its event.
///
/// One key for every program: a delivery does not know which program's sweep
/// it is behind, and a database holds one program's log.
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
    #[serde(default)]
    pending: Vec<String>,
}

/// The sweep's row.
#[derive(Debug, Clone, PartialEq)]
pub struct State {
    /// `None` until a run has read a slot.
    pub checkpoint: Option<Checkpoint>,
    /// Signatures the log holds, or held, in slots the checkpoint has passed,
    /// which nothing has held against the finalized chain yet: the ones the
    /// checkpoint passed unverified ([`advance`]) and the ones a delivery
    /// wrote behind it. No run reads those slots again, so each run asks
    /// after these by name, and one leaves the list only in the transaction
    /// that settles or removes it (`raffles::settle`, `raffles::remove`).
    pub pending: Vec<String>,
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
        pending: read.pending,
        status,
        progress,
        last_error,
        started_at,
        finished_at,
    }))
}

/// Marks a run as under way. `finished_at` is cleared, so a run that never
/// reaches [`finish`] — a shutdown, a crash — leaves the job due at once.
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

/// Moves the checkpoint to `checkpoint`, past the slots `from` to its own,
/// and returns the signatures the log holds in those slots that are not among
/// `verified`: they are on the `pending` list by the time the checkpoint has
/// passed them, in one transaction with its move.
///
/// `verified` are the signatures of those slots the caller has just held
/// against the finalized chain and left with events in the log: a delivery can
/// add nothing to one of them that the chain does not have. Anything else the
/// log holds there — a signature the listing did not carry, or one the chain
/// has without events and a delivery stored some for since — is not the
/// chain's word yet, and no run reads the slot again, so the list is what
/// brings one back to it.
///
/// The checkpoint does not move back: two ingesters sweep side by side during
/// a deploy, and the one that is behind must not take the other's back. Its
/// signatures are put on the list all the same, which costs a look at each.
pub async fn advance(
    pool: &PgPool,
    program_id: &str,
    checkpoint: &Checkpoint,
    from: i64,
    verified: &[String],
) -> sqlx::Result<Vec<String>> {
    let mut tx = pool.begin().await?;
    // Before the log is read: every delivery that looked at the old
    // checkpoint has committed, and the next one sees the new.
    sqlx::query("SELECT pg_advisory_xact_lock($1, 0)")
        .bind(LOCK_CLASS)
        .execute(&mut *tx)
        .await?;
    let unverified: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT signature FROM raffle_events \
          WHERE slot >= $1 AND slot <= $2 AND signature <> ALL($3::text[]) \
          ORDER BY signature",
    )
    .bind(from)
    .bind(checkpoint.slot)
    .bind(verified)
    .fetch_all(&mut *tx)
    .await?;
    if !unverified.is_empty() {
        sqlx::query(
            "UPDATE raffle_job_state SET cursor = jsonb_set(cursor, '{pending}', ( \
                    SELECT jsonb_agg(DISTINCT s) FROM ( \
                        SELECT jsonb_array_elements_text( \
                                   coalesce(cursor->'pending', '[]'::jsonb)) AS s \
                        UNION SELECT unnest($3::text[])) both_lists)), \
                    updated_at = now() \
              WHERE program_id = $1 AND kind = $2",
        )
        .bind(program_id)
        .bind(KIND)
        .bind(&unverified)
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query(
        // Merged in: the pending signatures stay as they are.
        "UPDATE raffle_job_state SET cursor = cursor || $3, updated_at = now() \
          WHERE program_id = $1 AND kind = $2 \
            AND (NOT cursor ? 'slot' OR (cursor->>'slot')::bigint <= $4)",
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

/// For a delivery that has just stored an event of `signature`, in its
/// transaction: where the sweep's checkpoint has passed `slot`, the signature
/// goes on the `pending` list.
///
/// The sweep reads a slot once, so what a lane writes there afterwards —
/// minutes late, or delivered again by hand — is held against the finalized
/// chain only if the sweep is told of it by name. That matters for one
/// delivery in particular: a reading of a transaction on a fork that was
/// dropped, which the sweep would otherwise never see, or see, remove and
/// have written back.
pub(super) async fn flag_behind(
    conn: &mut PgConnection,
    signature: &str,
    slot: i64,
) -> sqlx::Result<()> {
    // See [`LOCK_CLASS`]: held to the end of the delivery's transaction.
    sqlx::query("SELECT pg_advisory_xact_lock_shared($1, 0)")
        .bind(LOCK_CLASS)
        .execute(&mut *conn)
        .await?;
    sqlx::query(
        "UPDATE raffle_job_state \
            SET cursor = jsonb_set(cursor, '{pending}', \
                    coalesce(cursor->'pending', '[]'::jsonb) || to_jsonb($2::text)), \
                updated_at = now() \
          WHERE kind = $1 AND (cursor->>'slot')::bigint >= $3 \
            AND NOT coalesce(cursor->'pending', '[]'::jsonb) ? $2::text",
    )
    .bind(KIND)
    .bind(signature)
    .bind(slot)
    .execute(conn)
    .await?;
    Ok(())
}

/// Takes `signature` off the `pending` list, for the writer that has just
/// settled or removed it, in its transaction and under the signature's lock.
/// A delivery of it that comes after waits for that lock, and puts it back.
pub(super) async fn settled(conn: &mut PgConnection, signature: &str) -> sqlx::Result<()> {
    sqlx::query(
        "UPDATE raffle_job_state \
            SET cursor = CASE WHEN (cursor->'pending') - $2::text = '[]'::jsonb \
                              THEN cursor - 'pending' \
                              ELSE jsonb_set(cursor, '{pending}', \
                                             (cursor->'pending') - $2::text) END, \
                updated_at = now() \
          WHERE kind = $1 AND cursor->'pending' ? $2::text",
    )
    .bind(KIND)
    .bind(signature)
    .execute(conn)
    .await?;
    Ok(())
}

/// Is `signature` on the `pending` list?
pub(super) async fn is_pending(pool: &PgPool, signature: &str) -> sqlx::Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM raffle_job_state \
                         WHERE kind = $1 AND cursor->'pending' ? $2::text)",
    )
    .bind(KIND)
    .bind(signature)
    .fetch_one(pool)
    .await
}

/// Records how a run ended, and its counters.
pub async fn finish(pool: &PgPool, program_id: &str, finished: &Finished) -> sqlx::Result<()> {
    sqlx::query(
        "UPDATE raffle_job_state \
            SET status = $3, progress = $4, last_error = $5, finished_at = $6, updated_at = now() \
          WHERE program_id = $1 AND kind = $2",
    )
    .bind(program_id)
    .bind(KIND)
    .bind(finished.status)
    .bind(&finished.progress)
    .bind(&finished.last_error)
    .bind(finished.finished_at)
    .execute(pool)
    .await?;
    Ok(())
}
