//! The raffles signature sweep (PIG-120): what the lanes missed or misread
//! for the program, mended from the finalized chain.
//!
//! A lane reads a transaction once, at `confirmed`, and neither lane delivers
//! every one: the WebSocket has no replay, a webhook delivery can run out of
//! attempts, and a write that failed every try is handed back to a transport
//! that may keep no copy. What a lane did deliver may not be what stands
//! either. A transaction on a fork that was dropped can run again in another
//! slot, or never, and a decoder that read less left a transaction's later
//! events at indexes a better reading has to move — which a delivery, that
//! may only add to the log, is refused for good.
//!
//! So, on the schedule, this reads **every signature the finalized chain
//! lists for the program since the checkpoint, the ones the log already has
//! included**, one `getTransaction` each, and writes each reading through
//! `indexer_raffles::projection::settle`: added where the log lacks it, left
//! alone where the log has it, and put in the place of what the log holds
//! where the two disagree. Then it asks after what the listing did not carry:
//! a signature the log holds in the slots the run covered, which the
//! finalized chain does not have, is deleted.
//!
//! - **The checkpoint is a slot, and it moves a whole slot at a time.** The
//!   listing is read from the newest signature down to the slot after the
//!   checkpoint's, settled oldest first, and the checkpoint moves once a
//!   slot's last transaction is settled. So nothing depends on the order of a
//!   slot's transactions in the listing, and a run that stops inside a slot
//!   reads that slot again. A finalized slot gains no transaction later, so
//!   each signature is read once.
//! - **The checkpoint passes nothing unasked.** No run reads a slot behind
//!   it again. So in the transaction that moves it past a slot, every
//!   signature the log holds there that this run did not just verify — or
//!   holds more events of than it verified, a delivery having added one
//!   since — goes on the list of what is still to be asked after
//!   (`sweep::advance`, `raffle_sweep_pending`), and an event stored behind
//!   it afterwards puts its signature there. That is a trigger on the log,
//!   so it holds for a writer of a release from before the sweep too, beside
//!   this one during a deploy or in its place after a rollback. The run asks
//!   after that list by name at its end, and so does every later one: a run
//!   that fails, or is stopped, between the move and the asking loses
//!   nothing.
//! - **Only what was already final is taken up.** The run reads the
//!   cluster's finalized slot first and leaves anything the listing has above
//!   it for the next run: a slot is never read while a node may still be
//!   filling it in.
//! - **Nothing is skipped.** A transaction that cannot be fetched, a payload
//!   that does not say what became of it, an event without a block time: the
//!   run ends there, with the checkpoint before it, and the next one starts
//!   from the same place. Its row says `failed` and why. A sweep that passes
//!   over what it cannot read has an event missing behind its checkpoint,
//!   where nothing looks again.
//! - **"Emitted nothing" is only ever the node's word.** The stored events of
//!   a transaction are deleted when its finalized reading has none, so a
//!   reading is taken only from a payload that is all there
//!   (`indexer_ingest::decode::execution`), and a signature is given up as
//!   absent only when a node that has seen the run's finalized slot, and
//!   the slot the log holds the signature in, says it does not know it, twice
//!   over: by `getSignatureStatuses` with its history searched, and by
//!   `getTransaction` at `finalized`.
//! - **And only the word of a node whose history reaches that far back.** A
//!   node that keeps no history older than some slot does not know anything
//!   before it either, and says so in the same words. So the answer that does
//!   not know a signature has to know another one, in the same breath: a
//!   transaction the sweep has already read from the finalized chain, in that
//!   slot or an earlier one (`raffles::witness`). Without it nothing is
//!   removed, and the signature keeps its place on the list.
//! - **What gets no last word is asked after again.** A signature the node
//!   knows and has not finalized, or one asked of a node that was behind,
//!   keeps its events and its place on the list. It leaves the list only in
//!   the transaction that settles or removes it, so two runs side by side —
//!   two ingesters overlap during a deploy — cannot drop each other's.
//! - **Only what was asked after is removed.** The chain's "not there" is
//!   about the execution the log held when the run asked. If another writer
//!   has stored the signature in another slot since, that is the execution
//!   the transaction got once its fork was dropped, and it stays
//!   (`Removal::Moved`).
//! - **A run is bounded.** At most [`BUDGET`] transactions fetched, the
//!   listing's oldest first and never cut inside a slot, and then, with what
//!   is left of the budget, the ones asked after by name. Those have a tenth
//!   of it whatever the listing took, so a backlog of the one cannot keep the
//!   other waiting, and they take turns: the ones never asked after first,
//!   then the ones asked longest ago, so the ones a node gives no last word
//!   on cannot hold up the rest. A run that leaves some of either behind says
//!   so (`behind`) and is due again at once, so a backlog is read in turns
//!   with the schedule's other jobs.
//! - **It does not read NFTs.** The transactions go to the raffles decoder
//!   alone: an NFT's own gaps are the reconcile's, by other means.
//!
//! Its state is one row of `raffle_job_state`
//! (`indexer_data_model::raffles::sweep`), and `progress.corrections` is the
//! drift metric: transactions recovered, replaced or removed by the run. On a
//! healthy deployment it stays at 0.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context};
use chrono::{DateTime, Utc};
use indexer_das::{DasClient, SignatureInfo, SignatureStatus, MAX_SIGNATURE_STATUSES};
use indexer_data_model::raffles::sweep::{self as state, Checkpoint, Finished, LastRun, Verified};
use indexer_data_model::raffles::{self as store, Removal, Settled};
use indexer_data_model::PgPool;
use indexer_ingest::decode::{self, Execution};
use indexer_ingest::{RawPayload, TransactionUpdate};
use indexer_raffles::{projection, Decoded};
use serde_json::{json, Value};

use super::Raffles;

/// Transactions one run fetches at most, the listed ones and the ones it asks
/// after by name together, before it yields to the schedule's other jobs.
/// They share one rate budget, so this is about 25 s of it. Two things take a
/// run past it: a slot's listed transactions are never split between two
/// runs, and the ones asked after by name have their share ([`reserve`])
/// even when the listing took all of it.
pub const BUDGET: usize = 250;

/// Of a run's budget, what the asking by name may fetch whatever the listing
/// took: a tenth, and never nothing. The listing comes first, and a backlog of
/// it would otherwise take every run's whole budget for as long as it lasts,
/// with signatures the sweep already owes an answer on left in the log
/// meanwhile.
fn reserve(budget: usize) -> usize {
    (budget / 10).max(1)
}

/// Signatures asked for at a time: the most `getSignaturesForAddress` gives.
const PAGE: u32 = 1_000;

/// `raffle_events.source` for what the sweep writes.
const SOURCE: &str = "reconcile";

/// What one run did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    /// The slot the run read from: the checkpoint's, or the program's first.
    pub from_slot: i64,
    /// The newest slot the log is now held against the finalized chain
    /// through. `None` for a run that ended before it got that far.
    pub through_slot: Option<i64>,
    /// The cluster's finalized slot when the run began.
    pub tip: i64,
    /// Signatures the finalized chain listed, taken up by this run.
    pub signatures: u64,
    /// Of those, failed transactions the log holds nothing of: not fetched.
    pub failed: u64,
    /// Transactions fetched and read.
    pub fetched: u64,
    /// Transactions whose reading the log already had in full.
    pub unchanged: u64,
    /// Transactions the log lacked an event of, which it now has: what a lane
    /// dropped.
    pub recovered: u64,
    /// Transactions whose stored events gave way to the finalized reading.
    pub replaced: u64,
    /// Signatures the log held that the finalized chain does not have: their
    /// events deleted.
    pub removed: u64,
    /// Events added by `recovered`.
    pub events_recovered: u64,
    /// Events deleted by `replaced` and `removed`.
    pub events_deleted: u64,
    /// Events stored by `replaced`, in place of the deleted ones.
    pub events_restored: u64,
    /// Signatures the run had to ask after by name and got no last word on:
    /// the node has not finalized them, or it was behind, or its history was
    /// not shown to reach them, or the log holds another execution than the
    /// one asked after, or the run's budget was spent before their turn. Left
    /// as they are, and asked after again by the next run.
    pub pending: u64,
    /// Invocations of the program the decoder could not read.
    pub skipped: u64,
    /// Events it read that the projection cannot take.
    pub unprojectable: u64,
    /// The run stopped at its budget, with listed signatures unread or with
    /// signatures it did not get to ask after: it is due again at once.
    pub behind: bool,
}

impl Report {
    /// The drift metric: transactions this run had to mend. The same word
    /// every other periodic job's `progress` uses.
    pub fn corrections(&self) -> u64 {
        self.recovered + self.replaced + self.removed
    }

    pub fn is_noop(&self) -> bool {
        self.corrections() == 0
    }

    fn progress(&self, elapsed: Duration) -> Value {
        json!({
            "from_slot": self.from_slot,
            "through_slot": self.through_slot,
            "tip": self.tip,
            "signatures": self.signatures,
            "failed": self.failed,
            "fetched": self.fetched,
            "unchanged": self.unchanged,
            "recovered": self.recovered,
            "replaced": self.replaced,
            "removed": self.removed,
            "events_recovered": self.events_recovered,
            "events_deleted": self.events_deleted,
            "events_restored": self.events_restored,
            "pending": self.pending,
            "skipped": self.skipped,
            "unprojectable": self.unprojectable,
            "corrections": self.corrections(),
            "behind": self.behind,
            "duration_ms": elapsed.as_millis() as u64,
        })
    }

    pub fn log(&self, label: &str) {
        log::info!(
            "{label}: slots {}..={} signatures={} failed={} fetched={} unchanged={} recovered={} \
             replaced={} removed={} pending={} corrections={}{}",
            self.from_slot,
            self.through_slot
                .map_or_else(|| "?".to_owned(), |slot| slot.to_string()),
            self.signatures,
            self.failed,
            self.fetched,
            self.unchanged,
            self.recovered,
            self.replaced,
            self.removed,
            self.pending,
            self.corrections(),
            if self.behind {
                "; more to read or to ask after, due again at once"
            } else {
                ""
            }
        );
    }
}

/// Is the sweep due for `program_id`?
///
/// At once where it never ran — a program that was just turned on has the
/// whole of its history unread — and where the last run did not finish: it
/// was cut short by a shutdown, or stopped with more to read. Otherwise one
/// `interval` after the last run ended, however it ended, so a run that fails
/// is tried again at the cadence and not on every tick.
pub async fn due(pool: &PgPool, program_id: &str, interval: Duration) -> bool {
    match state::last_run(pool, program_id).await {
        Ok(LastRun::Never | LastRun::Unfinished) => true,
        Ok(LastRun::Finished(finished)) => {
            let elapsed = Utc::now().signed_duration_since(finished);
            elapsed.to_std().map(|e| e >= interval).unwrap_or(false)
        }
        Err(error) => {
            log::warn!("could not read the raffles sweep's schedule: {error}");
            false
        }
    }
}

/// One run of the sweep, of at most [`BUDGET`] transactions.
///
/// Safe to abandon at any await: every signature is settled in a transaction
/// of its own, and the checkpoint moves past a slot in one transaction with
/// listing what is still to be asked after there, so a run cut short leaves
/// the next one to start where this one was, with nothing behind it unasked.
/// Safe beside another run, too — two ingesters overlap during a deploy: a
/// reading settled twice changes nothing the second time, the checkpoint
/// never moves back, a signature leaves the list of what is still to be
/// asked after only in the transaction that settles it, and a removal deletes
/// only the execution its run asked the chain about.
pub async fn run(pool: &PgPool, das: &DasClient, raffles: &Raffles) -> anyhow::Result<Report> {
    run_with(pool, das, raffles, BUDGET).await
}

/// [`run`], with another budget.
pub async fn run_with(
    pool: &PgPool,
    das: &DasClient,
    raffles: &Raffles,
    budget: usize,
) -> anyhow::Result<Report> {
    let program_id = &raffles.program().program_id;
    let clock = Instant::now();
    state::begin(pool, program_id, Utc::now())
        .await
        .context("marking the raffles sweep as under way")?;

    let mut report = Report::default();
    let outcome = sweep(pool, das, raffles, budget.max(1), &mut report).await;
    let finished = match &outcome {
        // Unfinished on purpose: the job is due on the next tick.
        Ok(()) if report.behind => Finished {
            status: "running",
            progress: report.progress(clock.elapsed()),
            last_error: None,
            finished_at: None,
        },
        Ok(()) => Finished {
            status: "done",
            progress: report.progress(clock.elapsed()),
            last_error: None,
            finished_at: Some(Utc::now()),
        },
        // What it did before it failed is in the log all the same, and in
        // the counters.
        Err(error) => Finished {
            status: "failed",
            progress: report.progress(clock.elapsed()),
            last_error: Some(format!("{error:#}")),
            finished_at: Some(Utc::now()),
        },
    };
    if let Err(error) = state::finish(pool, program_id, &finished).await {
        // The row still says `running` with no end, so the job is due at once.
        log::warn!("raffles sweep: its outcome was not recorded: {error}");
    }
    outcome.map(|()| report)
}

async fn sweep(
    pool: &PgPool,
    das: &DasClient,
    raffles: &Raffles,
    budget: usize,
    report: &mut Report,
) -> anyhow::Result<()> {
    let program = raffles.program();
    let program_id = &program.program_id;
    let checkpoint = state::state(pool, program_id)
        .await?
        .and_then(|row| row.checkpoint);
    // The first slot not read yet. Nothing the program did is older than its
    // first deployment.
    let floor = match &checkpoint {
        Some(checkpoint) => checkpoint.slot + 1,
        None => i64::try_from(program.deploy_slot).context("deploy_slot does not fit a bigint")?,
    };
    report.from_slot = floor;

    // Read before the listing: whatever the listing then lacks at or below
    // this slot, the finalized chain lacks.
    let tip = das
        .get_finalized_slot()
        .await
        .context("reading the finalized slot")?;
    report.tip = tip;

    let read = Unread {
        floor,
        tip,
        // Asks the node to stop where the last run did. The floor is what
        // decides; this keeps a run that has nothing to read from being
        // handed a page of history each time.
        until: checkpoint.as_ref().map(|c| c.signature.as_str()),
    };
    let listing = list(das, program_id, &read, budget).await?;
    report.behind = listing.behind;

    // The newest slot the checkpoint has passed, as far as this run took it.
    let mut passed = floor - 1;
    // The signatures of the slot being read that the log now holds as the
    // finalized chain has them, each with how many events that is.
    let mut verified: Vec<Verified> = Vec::new();
    let mut oldest_first = listing.newest_first.iter().rev().peekable();
    while let Some(entry) = oldest_first.next() {
        report.signatures += 1;
        if entry.failed() && !store::holds(pool, &entry.signature).await? {
            // It ran nothing and the log holds nothing of it: nothing a
            // fetch could change.
            report.failed += 1;
        } else {
            match settle(pool, das, raffles, &entry.signature, Some(entry), report).await? {
                Reading::Missing => bail!(
                    "{}: the finalized chain lists it in slot {} and the node has no such \
                     transaction",
                    entry.signature,
                    entry.slot
                ),
                // With nothing of it in the log there is nothing to vouch
                // for: if a delivery stores some after this, the checkpoint
                // finds a signature nobody verified.
                Reading::Settled { held: 0 } => {}
                Reading::Settled { held } => verified.push(Verified {
                    signature: entry.signature.clone(),
                    events: held,
                }),
            }
        }
        // The slot is read once its last transaction is, and not before: a
        // run that ends inside it reads all of it again.
        if oldest_first
            .peek()
            .is_none_or(|next| next.slot != entry.slot)
        {
            let reached = Checkpoint {
                signature: entry.signature.clone(),
                slot: entry.slot,
            };
            // What the log holds in the slots being passed that was not just
            // verified, or is not what was verified any more, is on the list
            // before the checkpoint is past it, in one transaction: asked
            // after below, or by the next run if this one does not get that
            // far.
            state::advance(pool, program_id, &reached, passed + 1, &verified)
                .await
                .context("moving the raffles sweep's checkpoint")?;
            passed = entry.slot;
            verified.clear();
        }
    }

    // The slots this run has the whole listing of: up to the newest one it
    // took up when it left some behind, and up to the finalized slot it began
    // at when it did not.
    let through = if listing.behind { passed } else { tip };
    let asked = Unlisted {
        slots: (passed + 1, through),
        tip,
        since: i64::try_from(program.deploy_slot).context("deploy_slot does not fit a bigint")?,
        // What the listing left of the run's allowance, and its own share
        // of it where that is more.
        budget: budget
            .saturating_sub(report.fetched as usize)
            .max(reserve(budget)),
    };
    let after = unlisted(pool, das, raffles, &asked, report).await?;
    report.pending = after.left;
    report.behind |= after.more;
    report.through_slot = Some(through);
    Ok(())
}

/// What a run has to read of the listing.
struct Unread<'a> {
    /// The first slot not read yet.
    floor: i64,
    /// The cluster's finalized slot when the run began: nothing above it is
    /// taken up.
    tip: i64,
    /// The newest signature of the slot before `floor`, where there is one.
    until: Option<&'a str>,
}

/// The part of the finalized listing a run takes up.
struct Listing {
    /// As listed, newest first.
    newest_first: Vec<SignatureInfo>,
    /// The listing had more than the budget, and the newest were left for
    /// the next run.
    behind: bool,
}

/// The program's finalized signatures in the slots `floor..=tip`, of which
/// the oldest `budget` are kept, and with them the rest of the newest slot
/// kept: a run is never cut inside a slot, since the checkpoint can only
/// stand between two.
async fn list(
    das: &DasClient,
    program_id: &str,
    unread: &Unread<'_>,
    budget: usize,
) -> anyhow::Result<Listing> {
    let mut kept: Vec<SignatureInfo> = Vec::new();
    let mut behind = false;
    let mut before: Option<String> = None;
    let mut newer_slot = i64::MAX;
    loop {
        let page = das
            .get_finalized_signatures(program_id, before.as_deref(), unread.until, PAGE)
            .await
            .context("listing the program's finalized signatures")?;
        // Paged until a page is empty, never until one is short: a node may
        // give fewer than it was asked for with more to come.
        let Some(last) = page.last() else {
            break;
        };
        ensure!(
            before.as_deref() != Some(last.signature.as_str()),
            "the listing before {} ends on that signature again",
            last.signature
        );
        before = Some(last.signature.clone());

        let mut below_floor = false;
        for entry in page {
            // Both the floor and the cut below go by this.
            ensure!(
                entry.slot <= newer_slot,
                "the listing is not newest first: {} in slot {} after slot {newer_slot}",
                entry.signature,
                entry.slot
            );
            newer_slot = entry.slot;
            if entry.slot < unread.floor {
                below_floor = true;
                break;
            }
            // Final on the node that listed it, and not yet on the one that
            // was asked first: the next run's.
            if entry.slot > unread.tip {
                continue;
            }
            kept.push(entry);
        }
        if kept.len() > budget {
            let mut cut = kept.len() - budget;
            while cut > 0 && kept[cut - 1].slot == kept[cut].slot {
                cut -= 1;
            }
            if cut > 0 {
                kept.drain(..cut);
                behind = true;
            }
        }
        if below_floor {
            break;
        }
    }
    Ok(Listing {
        newest_first: kept,
        behind,
    })
}

/// What the node had of a signature that was fetched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reading {
    /// The node has no such transaction at `finalized`. Nothing was written.
    Missing,
    /// It was served, and its reading written over what the log held of it.
    Settled {
        /// The events the log holds of it now, as the finalized chain has
        /// them. A delivery can still add one at an index the reading had
        /// none at, which nothing has held against the chain: the number is
        /// what tells (`sweep::advance`).
        held: usize,
    },
}

/// Fetches `signature` at `finalized` and writes its reading over what the
/// log holds of it.
///
/// `listed` is the listing's entry for it, when it has one: what the
/// transaction says is held against it.
async fn settle(
    pool: &PgPool,
    das: &DasClient,
    raffles: &Raffles,
    signature: &str,
    listed: Option<&SignatureInfo>,
    report: &mut Report,
) -> anyhow::Result<Reading> {
    let Some(payload) = das
        .get_finalized_transaction(signature)
        .await
        .with_context(|| format!("fetching {signature}"))?
    else {
        return Ok(Reading::Missing);
    };
    report.fetched += 1;

    let slot = payload
        .get("slot")
        .and_then(Value::as_u64)
        .with_context(|| format!("{signature}: the node's answer names no slot"))?;
    if let Some(listed) = listed {
        ensure!(
            i64::try_from(slot).ok() == Some(listed.slot),
            "{signature}: listed in slot {} and fetched from slot {slot}",
            listed.slot
        );
    }
    let update = TransactionUpdate {
        filters: Vec::new(),
        slot,
        signature: signature.to_owned(),
        failed: false,
        account_keys: Vec::new(),
        raw: RawPayload::Json(payload),
    };
    // Its events are about to be held against the log, and the log's deleted
    // where it has more: only a payload that is all there may say how many
    // there were.
    let decoded = match decode::execution(&update) {
        None => bail!("{signature}: the node's answer does not say what became of it"),
        Some(Execution::Failed) => {
            // A failed transaction's events are deleted on this, so the two
            // answers have to agree on it.
            if let Some(listed) = listed {
                ensure!(
                    listed.failed(),
                    "{signature}: listed as succeeded and fetched as failed"
                );
            }
            Decoded::default()
        }
        Some(Execution::Succeeded) => {
            if let Some(listed) = listed {
                ensure!(
                    !listed.failed(),
                    "{signature}: listed as failed and fetched as succeeded"
                );
            }
            raffles.decoder().decode(&update)
        }
    };

    let known = decode::block_time(&update).or(listed.and_then(|entry| entry.block_time));
    let block_time = match known {
        Some(secs) => DateTime::from_timestamp(secs, 0),
        // Nothing to store, so nothing to date.
        None if decoded.events.is_empty() => None,
        None => das
            .get_block_time(i64::try_from(slot).context("slot out of range")?)
            .await
            .with_context(|| format!("{signature}: asking for the time of slot {slot}"))?,
    };

    let settlement = projection::settle(pool, &decoded, signature, slot, block_time, SOURCE)
        .await
        .with_context(|| format!("settling {signature}"))?;
    report.skipped += settlement.skipped as u64;
    report.unprojectable += settlement.unprojectable.len() as u64;
    let held = settlement.held;
    match settlement.settled {
        Settled::Recorded(recorded) => {
            if recorded.inserted > 0 {
                report.recovered += 1;
                report.events_recovered += recorded.inserted as u64;
                log::info!(
                    "raffles sweep: {signature} (slot {slot}): {} event(s) the lanes did not \
                     deliver, {} applied",
                    recorded.inserted,
                    recorded.applied
                );
            } else {
                report.unchanged += 1;
            }
            if !recorded.flagged.is_empty() {
                raffles.flagged();
            }
        }
        Settled::Replaced(replaced) => {
            report.replaced += 1;
            report.events_deleted += replaced.removed as u64;
            report.events_restored += replaced.inserted as u64;
            log::warn!(
                "raffles sweep: {signature} (slot {slot}): the log held another reading; its {} \
                 event(s) deleted for the finalized {}, and {} address(es) flagged for a rebuild",
                replaced.removed,
                replaced.inserted,
                replaced.flagged.len()
            );
            raffles.flagged();
        }
    }
    Ok(Reading::Settled { held })
}

/// What a run asks after once it has settled the listing.
struct Unlisted {
    /// The slots above the checkpoint that it has the whole finalized listing
    /// of, both included: none of the listing's signatures are in them.
    slots: (i64, i64),
    /// The cluster's finalized slot when the run began.
    tip: i64,
    /// The program's first slot.
    since: i64,
    /// Transactions it may still fetch.
    budget: usize,
}

/// What became of the asking.
struct AskedAfter {
    /// Signatures left without a last word.
    left: u64,
    /// The budget was spent before every one had its turn, and another run
    /// would get further.
    more: bool,
}

/// A signature to ask after.
struct Candidate {
    signature: String,
    /// The slot the log holds it at: the execution the node is asked about.
    slot: i64,
    /// When a run last fetched it for nothing, which is its place in the
    /// order: `None`, never, comes first.
    asked_at: Option<DateTime<Utc>>,
}

/// Asks after every signature on the list of what is still to be asked after
/// (`sweep::pending`), and after every one the log holds in the slots above
/// the checkpoint that the run has the whole listing of.
///
/// The log has such a signature from a lane, which read it at `confirmed`.
/// Either the chain finalized it — it ran again in a later slot, the listing
/// was a node's that had not caught up, or it was a delivery that came after
/// the sweep had read its slot — and then the transaction is fetched and
/// settled like a listed one; or the chain does not have it, and its events
/// are deleted. If it runs later after all, that execution is listed and read
/// like any other.
///
/// Deleted only on a node's word that it is not there, given twice by one
/// that has seen the slot the run began at and the slot the log holds the
/// signature in, whose history is shown to reach that slot by the same answer
/// knowing an older transaction of the finalized chain (`raffles::witness`),
/// and only where the log still holds what it held when the node was asked.
/// Anything short of that — the node has it and it is not final, the node is
/// behind, it does not know the older transaction either, the two answers
/// disagree — leaves the events where they are. A signature on the list stays
/// there, and one above the checkpoint is in the next run's slots, or goes on
/// the list when the checkpoint passes it.
///
/// Each transaction it fetches is one of the run's budget, and they are
/// fetched in turns: the signatures no run has fetched yet, oldest slot
/// first, and then the ones fetched for nothing, longest ago first
/// (`sweep::asked`). So the ones a node will give no last word on go to the
/// back, and cannot take every run's budget ahead of the ones it would. Once
/// the budget is spent the rest keep their place, untouched, and the run is
/// due again at once — if this one got a last word on any: a node that gives
/// none on a whole run's worth is asked again an interval later, not in a
/// loop.
async fn unlisted(
    pool: &PgPool,
    das: &DasClient,
    raffles: &Raffles,
    asked: &Unlisted,
    report: &mut Report,
) -> anyhow::Result<AskedAfter> {
    // Read now, and not when the run began: what the checkpoint passed in
    // this run is on it, and so is what a lane wrote behind it meanwhile.
    let listed = state::pending(pool).await?;
    let names: Vec<String> = listed.iter().map(|p| p.signature.clone()).collect();
    // Each with the slot the log holds it at, as of now: the execution the
    // node is about to be asked about.
    let held: HashMap<String, i64> = store::slots_of(pool, &names).await?.into_iter().collect();
    let mut left = 0;
    let mut candidates: Vec<Candidate> = Vec::new();
    for pending in listed {
        match held.get(&pending.signature) {
            Some(slot) => candidates.push(Candidate {
                slot: *slot,
                signature: pending.signature,
                asked_at: pending.asked_at,
            }),
            // Nothing of it is in the log any more, so there is nothing to
            // hold against the chain: off the list, unless a delivery has
            // stored it again by the time its lock is had.
            None => {
                let signature = &pending.signature;
                let removal = store::remove(pool, signature, None)
                    .await
                    .with_context(|| format!("taking {signature} off the pending list"))?;
                if removal == Removal::Moved {
                    left += 1;
                }
            }
        }
    }
    let (from, through) = asked.slots;
    if from <= through {
        for (signature, slot) in store::signatures_between(pool, from, through).await? {
            if !held.contains_key(&signature) {
                candidates.push(Candidate {
                    signature,
                    slot,
                    asked_at: None,
                });
            }
        }
    }
    // `None` sorts first: never fetched, then fetched longest ago.
    candidates.sort_by(|a, b| {
        (a.asked_at, a.slot, &a.signature).cmp(&(b.asked_at, b.slot, &b.signature))
    });

    let mut budget = asked.budget;
    // A transaction was fetched and the node had a last word on it.
    let mut resolved = false;
    let mut waiting = candidates.len() as u64;
    let mut unvouched = false;
    // One place in each request is the witness's.
    'asking: for chunk in candidates.chunks(MAX_SIGNATURE_STATUSES - 1) {
        if budget == 0 {
            break;
        }
        // A transaction the finalized chain has, as old as the oldest one
        // asked after here or older: what the answer has to know for its
        // "I do not know it" to be about the chain and not about how far
        // back the node's history goes.
        let oldest = chunk.iter().map(|c| c.slot).min().unwrap_or(i64::MAX);
        let witness = store::witness(pool, oldest, asked.since, from - 1).await?;
        let mut signatures: Vec<String> = chunk.iter().map(|c| c.signature.clone()).collect();
        signatures.extend(witness.iter().map(|(signature, _)| signature.clone()));
        let answer = das
            .get_signature_statuses(&signatures)
            .await
            .context("asking after signatures the finalized listing lacks")?;
        // The slot from which the node's "I do not know it" counts.
        let reaches = match (&witness, answer.statuses.get(chunk.len())) {
            (Some((_, at)), Some(SignatureStatus::Finalized { slot })) if slot == at => Some(*at),
            _ => None,
        };
        for (candidate, status) in chunk.iter().zip(answer.statuses) {
            let Candidate {
                signature, slot, ..
            } = candidate;
            match status {
                SignatureStatus::Pending => {
                    waiting -= 1;
                    left += 1;
                    continue;
                }
                // A node that has not seen the slot the run began at has not
                // seen what it says it does not know — and neither has one
                // that has not seen the slot the log holds the signature in,
                // which is above that slot when the run's first answer came
                // from a node further behind than the one that settled it.
                SignatureStatus::Unknown if answer.context_slot < asked.tip.max(*slot) => {
                    waiting -= 1;
                    left += 1;
                    continue;
                }
                // And one that does not know a transaction the finalized
                // chain has from that slot or before it does not keep its
                // history that far back.
                SignatureStatus::Unknown if reaches.is_none_or(|at| at > *slot) => {
                    unvouched = true;
                    waiting -= 1;
                    left += 1;
                    continue;
                }
                SignatureStatus::Unknown | SignatureStatus::Finalized { .. } => {}
            }
            if budget == 0 {
                break 'asking;
            }
            budget -= 1;
            waiting -= 1;
            // Either way the transaction itself is the last word, and where
            // there is one it is settled.
            if settle(pool, das, raffles, signature, None, report).await? != Reading::Missing {
                resolved = true;
                continue;
            }
            if status != SignatureStatus::Unknown {
                // Finalized by one answer and not there by the next: no last
                // word, so nothing is done on it but to let the others go
                // first next time.
                state::asked(pool, signature).await?;
                left += 1;
                continue;
            }
            let removal = store::remove(pool, signature, Some(*slot))
                .await
                .with_context(|| format!("removing {signature}"))?;
            match removal {
                Removal::Removed(gone) => {
                    resolved = true;
                    report.removed += 1;
                    report.events_deleted += gone.removed as u64;
                    log::warn!(
                        "raffles sweep: {signature}: the log held {} event(s) of it in slot \
                         {slot} and the finalized chain has no such transaction; deleted, and {} \
                         address(es) flagged for a rebuild",
                        gone.removed,
                        gone.flagged.len()
                    );
                    raffles.flagged();
                }
                Removal::NotHeld => resolved = true,
                Removal::Moved => {
                    // Another writer stored another execution of it while
                    // the node was asked about this one.
                    log::info!(
                        "raffles sweep: {signature}: no longer in slot {slot} of the log; left \
                         for the next run"
                    );
                    state::asked(pool, signature).await?;
                    left += 1;
                }
            }
        }
    }
    if unvouched {
        log::warn!(
            "raffles sweep: the node does not know a signature the log holds, and does not know \
             an older transaction of the finalized chain either: taken for a history that does \
             not reach that far back, and nothing removed on it"
        );
    }
    // Whoever is still waiting for a turn was not asked, or was not fetched.
    Ok(AskedAfter {
        left: left + waiting,
        more: waiting > 0 && resolved,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corrections_are_the_transactions_a_run_mended() {
        let report = Report {
            signatures: 9,
            failed: 1,
            fetched: 8,
            unchanged: 4,
            recovered: 2,
            replaced: 1,
            removed: 1,
            events_recovered: 5,
            pending: 3,
            ..Report::default()
        };
        assert_eq!(report.corrections(), 4);
        assert!(!report.is_noop());
        let progress = report.progress(Duration::from_millis(1_250));
        assert_eq!(progress["corrections"], 4);
        assert_eq!(progress["duration_ms"], 1_250);
        assert_eq!(progress["through_slot"], Value::Null);
        assert_eq!(progress["behind"], false);

        // What it read and found in place is no correction, and neither is
        // what it left for the next run.
        let quiet = Report {
            signatures: 3,
            fetched: 3,
            unchanged: 3,
            pending: 1,
            ..Report::default()
        };
        assert!(quiet.is_noop());
    }
}
