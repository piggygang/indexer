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
use sqlx::PgPool;

/// `raffle_job_state.kind` for the signature sweep.
pub const KIND: &str = "signature_sweep";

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
    /// Signatures the log holds that the last run could get no last word
    /// on: the finalized listing lacked them, and no node said they were
    /// finalized or unknown to it. They may lie behind the checkpoint, where
    /// no run looks again, so the next one asks after these by name.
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

/// Moves the checkpoint to `checkpoint`, unless the row holds one of a later
/// slot: two ingesters sweep side by side during a deploy, and the one that
/// is behind must not take the other's back.
pub async fn advance(pool: &PgPool, program_id: &str, checkpoint: &Checkpoint) -> sqlx::Result<()> {
    sqlx::query(
        // Merged in: the pending signatures are another call's to write.
        "UPDATE raffle_job_state SET cursor = cursor || $3, updated_at = now() \
          WHERE program_id = $1 AND kind = $2 \
            AND (NOT cursor ? 'slot' OR (cursor->>'slot')::bigint <= $4)",
    )
    .bind(program_id)
    .bind(KIND)
    .bind(sqlx::types::Json(checkpoint))
    .bind(checkpoint.slot)
    .execute(pool)
    .await?;
    Ok(())
}

/// Replaces the signatures the next run asks after by name ([`State::pending`])
/// with what this run could get no last word on.
pub async fn set_pending(pool: &PgPool, program_id: &str, pending: &[String]) -> sqlx::Result<()> {
    sqlx::query(
        "UPDATE raffle_job_state \
            SET cursor = CASE WHEN jsonb_array_length($3) = 0 THEN cursor - 'pending' \
                              ELSE jsonb_set(cursor, '{pending}', $3) END, \
                updated_at = now() \
          WHERE program_id = $1 AND kind = $2",
    )
    .bind(program_id)
    .bind(KIND)
    .bind(sqlx::types::Json(pending))
    .execute(pool)
    .await?;
    Ok(())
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
