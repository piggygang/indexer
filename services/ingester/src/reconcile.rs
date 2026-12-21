//! Closing the gap after a disconnect.
//!
//! This transport has **no replay** — `fromSlot` is a LaserStream gRPC
//! feature — so a durable cursor plus reconciliation is the only gap
//! mechanism there is. The consumer therefore reconciles on *every*
//! `Connected`, which makes cold start, crash restart and mid-run reconnect
//! one code path instead of three.
//!
//! Three tiers:
//!
//! 1. **State sweep, always.** `getAssetBatch` over every tracked address
//!    (~18 calls, ~200 credits) through the backfill's own `upsert_batch`,
//!    whose `EXCLUDED.owner_slot > assets.owner_slot` guard means a sweep can
//!    never clobber a newer live observation. Recovers current owner/burned
//!    and discovers Core assets minted during the gap. It does **not** recover
//!    activity.
//! 2. **Targeted activity recovery.** For assets the sweep disagreed with,
//!    `getSignaturesForAddress` back to the cursor and `getTransaction` for
//!    each — fed through the *same* decoder and the *same* writer as the live
//!    path, tagged `source = 'reconcile'`. Identical semantics is what makes
//!    the acceptance criterion checkable.
//! 3. **Burns, read from the mint.** The one thing the first two cannot see,
//!    because both start from DAS. DAS calls an NFT `burnt` when its
//!    *metadata* account is closed, and a plain SPL `burn` closes nothing but
//!    the token account. DAS goes on reporting such an NFT unflagged — with an
//!    empty owner, which tier 1 rightly reads as "not known" and keeps the
//!    stored one, or with the owner it had before the burn, which tier 1
//!    agrees with. Either way there was nothing to correct, and on 2026-11-28
//!    the API was serving 685 burned pigs as live, each with an owner, some of
//!    them burned in 2022 (PIG-343). So for every Token Metadata asset not
//!    marked burned the sweep reads the mint account itself:
//!    `getMultipleAccounts`, 100 a call, about 150 calls. A supply of zero is
//!    a burn. The transaction that did it is then replayed by the walk tier 2
//!    uses, so the burn becomes an activity row, and the asset is marked
//!    burned whether or not that row could be written — unless the walk
//!    ended without a final answer, in which case the next sweep starts over
//!    rather than this one closing the question half-asked.
//!
//! What this cannot recover, stated rather than papered over: an ownership
//! round-trip inside one gap (the state diff sees no change), and a
//! transaction that never names the asset. Neither invents an activity row.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use anyhow::Context;
use futures_util::StreamExt;
use indexer_das::backfill::merge;
use indexer_das::{DasClient, DasError, MintSupply, MAX_ACCOUNTS};
use indexer_data_model::activity::{self, AssetRef};
use indexer_data_model::assets::{self, AssetInput, BatchCounts};
use indexer_data_model::integrity::{self, Integrity};
use indexer_data_model::types::MembershipRule;
use indexer_data_model::{ingest_state, registry, PgPool};
use indexer_ingest::decode::DecodeContext;
use serde_json::{json, Value};

use crate::pipeline::{Outcome, Pipeline};

/// Signatures fetched per asset per page.
const SIGNATURE_PAGE: u32 = 1_000;

/// Concurrent `getAssetBatch` calls during enumeration.
///
/// The Developer plan allows 10 DAS requests/second — a separate bucket from
/// RPC's 50/s — and `RECONCILE_RPS` already caps the client. Six in flight
/// turns ~30 s of serial round trips into ~5 s without approaching the limit.
const FETCH_CONCURRENCY: usize = 6;

/// Beyond this many disagreeing assets a targeted recovery stops being
/// meaningful. The sweep is still written and the overflow is flagged
/// `ownership_dirty` so the rebuild and the activity backfill can pick it up.
///
/// The cursor keeps advancing on purpose. Holding it back — which an earlier
/// version of this message claimed to do, and did not — would make every
/// reconnect replay an ever-growing span of history without ever catching up.
/// An overflow is a spike in the drift metric and an operator's problem, not
/// something to paper over by refusing to make progress.
const MAX_CANDIDATES: usize = 2_000;

/// Signatures one burned asset's walk may replay.
///
/// The transaction that burned a mint is at or near the top of what names it:
/// the mint is an account of the `burn` instruction, and little names a mint
/// with no tokens afterwards. Of 83 burned pigs sampled on mainnet on
/// 2026-11-30 it was the newest signature for 38, the second newest for 44 —
/// under a Token Metadata resize of August 2025, which names the mint — and
/// the third for one. So this is a ceiling for the odd asset, not a working
/// budget: one whose burn sits deeper is marked burned all the same, and
/// reported as a burn that could not be recorded.
const BURN_WALK_BUDGET: u64 = 100;

/// `backfill_state.kind` for the periodic state sweep.
pub const KIND: &str = "reconcile";

/// `backfill_state.kind` for the weekly deep pass.
pub const DEEP_KIND: &str = "reconcile_deep";

/// What one collection's reconciliation corrected.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CollectionReport {
    pub collection_id: i32,
    pub slug: String,
    /// Assets DAS returned for this collection.
    pub swept: u64,
    /// Assets whose stored state disagreed with DAS.
    pub candidates: u64,
    /// Mint accounts read for their supply: the Token Metadata assets not
    /// marked burned when the run started.
    pub supply_read: u64,
    /// Mint accounts that could not be read as a mint — the call failed, or
    /// the address holds no account or something else. Never a burn, and never
    /// a pass: while this is not zero, `burned_on_chain` speaks for fewer
    /// assets than the collection has.
    pub supply_unread: u64,
    /// Assets not marked burned whose mint supply is zero when the run reads
    /// it: a mismatch of *state*, and nothing more specific than that. The
    /// burn's event may be missing, or stored and never applied — which of the
    /// two is what the next fields say. On a live lane that delivers, zero.
    pub burned_on_chain: u64,
    /// Of those, the ones marked burned with no burn event in their timeline:
    /// the walk found no transaction it could read a burn from, or failed on
    /// an answer that asking again will not change. A missing *event*.
    pub burns_unrecorded: u64,
    /// Of those, the ones left as they are for the next sweep: their walk
    /// ended without a final answer — the endpoint silent, a node saying "not
    /// yet", the database failing — so neither half was settled.
    pub burns_deferred: u64,
    /// Signatures the targeted recovery walked.
    pub signatures: u64,
    /// What the state sweep actually wrote.
    pub state: BatchCounts,
    /// What the targeted recovery wrote.
    pub activity: Outcome,
    /// Core assets that left the collection.
    pub membership_removed: u64,
    /// Assets whose ownership intervals were re-derived from stored activity.
    pub rebuilt: u64,
}

impl CollectionReport {
    /// The drift metric: how much this run had to correct.
    ///
    /// Deliberately the same definition the backfills use for
    /// `--expect-unchanged` — `BatchCounts::is_noop` plus the activity the
    /// recovery had to write — so "corrections trend to zero" and "re-running
    /// changes nothing" are the same claim measured the same way.
    pub fn corrections(&self) -> u64 {
        self.state.inserted
            + self.state.updated
            + self.state.attributes_written
            + self.state.attributes_removed
            + self.state.documents
            + self.activity.recorded
            + self.activity.dirty
            + self.activity.parked
            + self.membership_removed
            + self.rebuilt
    }

    fn progress(
        &self,
        elapsed_ms: u128,
        phases: &Phases,
        overflowed: bool,
        integrity: &Integrity,
    ) -> Value {
        json!({
            "swept": self.swept,
            "candidates": self.candidates,
            "corrections": self.corrections(),
            // Next to the drift metric, because it is the other half of it:
            // `corrections` counts what a run had to fix, and this counts the
            // one kind of miss DAS cannot show it. Both read 0 on a healthy
            // stream. `supply_unread` says how far that 0 can be trusted.
            "burned_on_chain": self.burned_on_chain,
            "burns_unrecorded": self.burns_unrecorded,
            "burns_deferred": self.burns_deferred,
            "supply_read": self.supply_read,
            "supply_unread": self.supply_unread,
            "signatures": self.signatures,
            "inserted": self.state.inserted,
            "updated": self.state.updated,
            "unchanged": self.state.unchanged,
            "attributes_written": self.state.attributes_written,
            "attributes_removed": self.state.attributes_removed,
            "documents": self.state.documents,
            "recorded": self.activity.recorded,
            "redelivered": self.activity.redelivered,
            "dirty": self.activity.dirty,
            "parked": self.activity.parked,
            "hydrated": self.activity.hydrated,
            // Events a walk decoded and did not write, because the rows stored
            // for their signature are another reading of it.
            "contradicted": self.activity.contradicted,
            "membership_removed": self.membership_removed,
            "rebuilt": self.rebuilt,
            "overflowed": overflowed,
            "owner_mismatch": integrity.owner_mismatch,
            "allowlist_violation": integrity.allowlist_violation,
            "symbol_mismatch": integrity.symbol_mismatch,
            "ownership_dirty": integrity.ownership_dirty,
            "duration_ms": elapsed_ms,
            // Where the run's wall clock went. Run-level, not per collection,
            // and recorded because "the sweep is slow" is otherwise
            // unanswerable after the fact: the state pass and the recovery walk
            // have completely different cost drivers, and only one of them is
            // fixed by reading fewer assets.
            "enumerate_ms": phases.enumerate.as_millis(),
            "supply_ms": phases.supply.as_millis(),
            "write_ms": phases.write.as_millis(),
            "recover_ms": phases.recover.as_millis(),
        })
    }
}

/// Wall clock per phase of one run.
#[derive(Debug, Default, Clone, Copy)]
struct Phases {
    /// Asking DAS what exists and what it owns.
    enumerate: Duration,
    /// Reading the mint accounts for their supply.
    supply: Duration,
    /// Writing the state back.
    write: Duration,
    /// Walking each candidate's signatures and replaying what is missing.
    recover: Duration,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    pub collections: Vec<CollectionReport>,
    /// More disagreeing assets than [`MAX_CANDIDATES`] — the spike an alert
    /// should fire on.
    pub overflowed: bool,
    /// How healthy the database was when the run finished. All zeroes is the
    /// acceptance criterion.
    pub integrity: Integrity,
}

impl Report {
    pub fn swept(&self) -> u64 {
        self.collections.iter().map(|c| c.swept).sum()
    }

    pub fn candidates(&self) -> u64 {
        self.collections.iter().map(|c| c.candidates).sum()
    }

    pub fn signatures(&self) -> u64 {
        self.collections.iter().map(|c| c.signatures).sum()
    }

    /// Assets not marked burned whose mint supply is zero, across every
    /// collection. Zero on a stream that delivers. See
    /// [`CollectionReport::burned_on_chain`] for what it does not say.
    pub fn burned_on_chain(&self) -> u64 {
        self.collections.iter().map(|c| c.burned_on_chain).sum()
    }

    /// Mint accounts the run could not read. See
    /// [`CollectionReport::supply_unread`].
    pub fn supply_unread(&self) -> u64 {
        self.collections.iter().map(|c| c.supply_unread).sum()
    }

    pub fn recorded(&self) -> u64 {
        self.collections.iter().map(|c| c.activity.recorded).sum()
    }

    /// Corrections across every collection — the number that should trend to
    /// zero on a healthy stream.
    pub fn corrections(&self) -> u64 {
        self.collections.iter().map(|c| c.corrections()).sum()
    }

    pub fn is_noop(&self) -> bool {
        self.corrections() == 0
    }

    /// Emits the run as one counter bundle, and names every collection that
    /// actually corrected something.
    ///
    /// The migration asks reconciliation to "diff and log"; this is the log
    /// half, and `corrections` is the number ALG-628 should alert on when it
    /// stops trending to zero.
    pub fn log(&self, label: &str) {
        log::info!(
            "{label} finished: swept={} candidates={} burned_on_chain={} corrections={} \
             signatures={} recorded={} dirty={} parked={} removed={} rebuilt={} overflowed={} \
             integrity(owner={} allowlist={} symbol={} dirty={})",
            self.swept(),
            self.candidates(),
            self.burned_on_chain(),
            self.corrections(),
            self.signatures(),
            self.recorded(),
            self.collections
                .iter()
                .map(|c| c.activity.dirty)
                .sum::<u64>(),
            self.collections
                .iter()
                .map(|c| c.activity.parked)
                .sum::<u64>(),
            self.collections
                .iter()
                .map(|c| c.membership_removed)
                .sum::<u64>(),
            self.collections.iter().map(|c| c.rebuilt).sum::<u64>(),
            self.overflowed,
            self.integrity.owner_mismatch,
            self.integrity.allowlist_violation,
            self.integrity.symbol_mismatch,
            self.integrity.ownership_dirty,
        );
        for collection in self.collections.iter().filter(|c| c.corrections() > 0) {
            log::info!(
                "{label} corrected {}: {} change(s) — inserted={} updated={} \
                 attributes=+{}/-{} activity={} removed={} rebuilt={}",
                collection.slug,
                collection.corrections(),
                collection.state.inserted,
                collection.state.updated,
                collection.state.attributes_written,
                collection.state.attributes_removed,
                collection.activity.recorded,
                collection.membership_removed,
                collection.rebuilt,
            );
        }
        for collection in self.collections.iter().filter(|c| c.burned_on_chain > 0) {
            // A statement about state. Whether the *event* was missing is the
            // second number: a burn can be on record and never have been
            // applied, and that sends an operator somewhere else entirely.
            log::warn!(
                "{label}: {} asset(s) of {} were not marked burned although their mint supply \
                 is 0 — {} of them now burned with no burn event on record, {} left for the \
                 next sweep",
                collection.burned_on_chain,
                collection.slug,
                collection.burns_unrecorded,
                collection.burns_deferred,
            );
        }
        if self.supply_unread() > 0 {
            log::warn!(
                "{label}: {} mint account(s) could not be read, so burned_on_chain={} does \
                 not speak for them",
                self.supply_unread(),
                self.burned_on_chain(),
            );
        }
        if !self.integrity.is_healthy() {
            log::warn!(
                "integrity views are not empty after {label}: {:?}",
                self.integrity
            );
        }
    }
}

/// Runs both tiers and records what it corrected.
///
/// `from` is the durable cursor, recorded in `backfill_state.cursor.from_slot`
/// so a run says what it resumed from. It is **not** the recovery floor —
/// tier 2 walks each candidate back to that asset's own `last_activity_slot`.
/// Those two were the same value once, and it made the scheduled sweep a
/// no-op: the cursor is always ahead of anything the stream missed. Do not
/// re-couple them.
///
/// Every collection's outcome is persisted to `backfill_state` under [`KIND`],
/// so a run is readable after the fact without scrollback — the same
/// discipline both backfills follow.
pub async fn run(
    pool: &PgPool,
    das: &DasClient,
    pipeline: &Pipeline,
    from: Option<u64>,
) -> anyhow::Result<Report> {
    let started = Instant::now();
    let started_at = chrono::Utc::now();
    let mut report = Report::default();
    let mut candidates: Vec<AssetRef> = Vec::new();
    // Assets whose mint says they are burned and whose row says they are not.
    let mut burned_on_chain: Vec<AssetRef> = Vec::new();
    let mut phases = Phases::default();

    // One slot for the whole sweep, read BEFORE any data call so it stays a
    // conservative lower bound on every observation it stamps — exactly as
    // `assets.owner_slot` documents. Per-collection reads bought nothing: a
    // later collection got a *higher* floor for data of the same age, which is
    // the direction that loses a write, and each one was a round trip.
    let slot = das.get_slot().await.context("getSlot")?;

    for collection in registry::list_enabled(pool).await? {
        let Some(rule) = collection.membership_rule else {
            continue;
        };
        let mut counts = CollectionReport {
            collection_id: collection.id,
            slug: collection.slug.clone(),
            ..CollectionReport::default()
        };
        let stored: BTreeMap<String, AssetRef> = current_state(pool, collection.id)
            .await?
            .into_iter()
            .map(|r| (r.address.clone(), r))
            .collect();

        let enumerating = Instant::now();
        let found = enumerate(pool, das, &collection, rule, &stored).await?;
        phases.enumerate += enumerating.elapsed();

        // Core assets can leave a collection when the update authority moves
        // them. Enumeration is authoritative for that rule and only that rule:
        // an allowlist is a closed list, and a `tm_collection` sweep is built
        // from what we already store, so neither can observe a departure.
        if rule == MembershipRule::CoreCollection {
            let present: BTreeSet<&str> = found.iter().map(|a| a.id.as_str()).collect();
            let gone: Vec<String> = stored
                .keys()
                .filter(|address| !present.contains(address.as_str()))
                .cloned()
                .collect();
            if !gone.is_empty() {
                log::warn!(
                    "{}: {} asset(s) left the collection: {}",
                    collection.slug,
                    gone.len(),
                    gone.iter().take(5).cloned().collect::<Vec<_>>().join(", ")
                );
            }
            // Membership moves the population every trait frequency is
            // measured against, so both directions re-rank the collection —
            // and this is the one such write with no other trace, since the
            // "came back" call's return value is deliberately discarded.
            let mut tx = pool.begin().await?;
            counts.membership_removed =
                assets::set_membership_and_flag(&mut tx, collection.id, &gone, true).await?;
            // An asset that came back is a member again. The writer's guard
            // makes the common case (nothing changed) a true no-op.
            let back: Vec<String> = found.iter().map(|a| a.id.clone()).collect();
            assets::set_membership_and_flag(&mut tx, collection.id, &back, false).await?;
            tx.commit().await?;
        }

        // Assets we already have take the state-only path; only the ones this
        // sweep is *discovering* need a full row.
        //
        // That split is what removed the sweep's largest read. It used to load
        // every stored document — 17 820 JSONB blobs a pass — purely so
        // `merge` would not hand `upsert_batch` a `None` document and blank the
        // operator's re-hosted metadata. `apply_state` cannot touch those
        // columns at all, so for an asset we already know the question does not
        // arise; and a genuinely new asset (a Core mint) is rare enough that
        // reading documents for just those few costs nothing.
        let fresh: Vec<&indexer_das::Asset> = found
            .iter()
            .filter(|asset| !stored.contains_key(&asset.id))
            .collect();
        let mut documents: BTreeMap<String, (String, Value)> = BTreeMap::new();
        if !fresh.is_empty() {
            let addresses: Vec<String> = fresh.iter().map(|a| a.id.clone()).collect();
            for (address, uri, json) in
                assets::stored_documents(pool, collection.id, &addresses).await?
            {
                documents.insert(address, (uri, json));
            }
        }

        let mut inserts: Vec<AssetInput> = Vec::new();
        let mut updates: Vec<assets::StateInput> = Vec::new();
        for asset in &found {
            counts.swept += 1;
            let owner = (!asset.burnt)
                .then(|| asset.owner().map(str::to_string))
                .flatten();

            // The diff must mirror the writer's own policy, or an asset it
            // refuses to change becomes a permanent candidate and burns a
            // `getSignaturesForAddress` call on every reconnect forever.
            // Three asymmetries matter:
            //   * `owner == None` means DAS does not know, not that the asset
            //     has no owner — and neither writer will clobber a known owner
            //     with unknown.
            //   * burning is monotone, so only DAS asserting a burn we
            //     have not recorded is news.
            //   * and for the same reason an owner DAS names for an asset we
            //     hold as burned is not news either. It does name one: an NFT
            //     burned with a plain SPL `burn` stays unflagged in DAS, often
            //     with the owner it last had, and the writer will never give a
            //     burned asset an owner again.
            match stored.get(&asset.id) {
                Some(known) => {
                    let owner_moved = !known.burned && owner.is_some() && known.owner != owner;
                    let newly_burned = asset.burnt && !known.burned;
                    if owner_moved || newly_burned {
                        log::debug!(
                            "candidate {}: db(owner={:?} burned={}) das(owner={:?} burned={})",
                            known.address,
                            known.owner.as_deref(),
                            known.burned,
                            owner.as_deref(),
                            asset.burnt
                        );
                        counts.candidates += 1;
                        candidates.push(known.clone());
                    }
                    updates.push(assets::StateInput {
                        address: asset.id.clone(),
                        owner,
                        burned: asset.burnt,
                    });
                }
                None => {
                    let document = documents
                        .get(&asset.id)
                        .map(|(uri, json)| (uri.as_str(), json));
                    inserts.push(merge(asset, document));
                }
            }
        }

        let writing = Instant::now();
        for chunk in inserts.chunks(500) {
            let mut tx = pool.begin().await?;
            counts
                .state
                .add(assets::upsert_batch(&mut tx, collection.id, slot, chunk).await?);
            tx.commit().await?;
        }
        for chunk in updates.chunks(2_000) {
            let mut tx = pool.begin().await?;
            counts.state.updated +=
                assets::apply_state(&mut tx, collection.id, slot, chunk).await?;
            tx.commit().await?;
        }
        phases.write += writing.elapsed();

        // Tier 3: burned is a fact about the mint, so the mint is asked. Every
        // asset still unburned after what DAS just said — the ones it flagged
        // are already being written, and are candidates above.
        let reading = Instant::now();
        let supplies = match rule {
            MembershipRule::TmAllowlist | MembershipRule::TmCollection => {
                let flagged: BTreeSet<&str> = found
                    .iter()
                    .filter(|asset| asset.burnt)
                    .map(|asset| asset.id.as_str())
                    .collect();
                let unburned: Vec<AssetRef> = stored
                    .values()
                    .filter(|known| !known.burned && !flagged.contains(known.address.as_str()))
                    .cloned()
                    .collect();
                read_supplies(das, &collection.slug, unburned).await
            }
            // A Core asset has no mint: it is one account, the burn closes it,
            // and Core's own `BurnV1` and DAS's flag both say so.
            MembershipRule::CoreCollection => Supplies::default(),
        };
        phases.supply += reading.elapsed();
        counts.supply_read = supplies.read;
        counts.supply_unread = supplies.unread;
        counts.burned_on_chain = supplies.burned.len() as u64;
        burned_on_chain.extend(supplies.burned);

        report.collections.push(counts);
    }

    // The burns first, and on their own: not through the candidate list below.
    // That list is capped, and what falls off its end is flagged for an
    // ownership rebuild — the wrong thing to do to an asset whose only fault is
    // a burn nothing recorded. When this was written production had 685 of
    // them to add to a list that already stood at some 1 850 of its 2 000.
    let settling = Instant::now();
    let mut settled: BTreeSet<i64> = BTreeSet::new();
    for asset in &burned_on_chain {
        // Settled or not, this run is done with it: one left for the next
        // sweep is left for *this* tier of the next sweep, which re-reads the
        // newest recorded transaction, and not for the generic walk below,
        // which does not.
        settled.insert(asset.id);
        let repair = match settle_burn(pool, das, pipeline, asset, slot).await {
            Ok(repair) => repair,
            Err(error) => {
                // The database, not the chain. An asset whose row was not
                // marked is still unburned, so the next sweep finds it again.
                log::warn!("settling the burn of {}: {error:#}", asset.address);
                continue;
            }
        };
        if let Some(counts) = report
            .collections
            .iter_mut()
            .find(|c| c.collection_id == asset.collection_id)
        {
            counts.signatures += repair.signatures;
            counts.activity.add(repair.activity);
            counts.state.updated += repair.marked;
            counts.burns_unrecorded += u64::from(repair.unrecorded);
            counts.burns_deferred += u64::from(repair.deferred);
        }
    }
    // Their walk is done: a second one from the generic loop below would
    // fetch the same transactions to learn they are already stored.
    candidates.retain(|candidate| !settled.contains(&candidate.id));
    phases.recover += settling.elapsed();

    // Assets already flagged by an out-of-order live event are candidates too.
    for dirty in activity::dirty_assets(pool, MAX_CANDIDATES as i64).await? {
        if !settled.contains(&dirty.id) && !candidates.iter().any(|c| c.id == dirty.id) {
            candidates.push(dirty);
        }
    }

    // …and so are assets whose ownership is right but whose timeline is not.
    //
    // The state diff above cannot find these: it compares `assets.owner` with
    // DAS, and a previous sweep already patched the owner to match. The
    // transfer that moved it stayed missing, so the asset agrees with DAS,
    // disagrees with its own history, and would never be looked at again.
    // `drifted_assets` is the standing backlog of exactly that, and folding it
    // in here is what makes the sweep converge instead of plateauing.
    for drifted in activity::drifted_assets(pool, MAX_CANDIDATES as i64).await? {
        if !settled.contains(&drifted.id) && !candidates.iter().any(|c| c.id == drifted.id) {
            candidates.push(drifted);
        }
    }

    if candidates.len() > MAX_CANDIDATES {
        report.overflowed = true;
        log::error!(
            "{} assets disagree with DAS, over the {MAX_CANDIDATES} cap — the sweep is \
             written, the first {MAX_CANDIDATES} are recovered and the rest are flagged \
             ownership_dirty; run `indexer-admin rebuild-ownership` or \
             `backfill-activity --reclassify` to clear them",
            candidates.len()
        );
        // Flagged rather than forgotten: `ownership_dirty` is the queue both
        // the rebuild and the next reconcile already read.
        for overflow in &candidates[MAX_CANDIDATES..] {
            activity::mark_dirty(pool, overflow.id).await?;
        }
        candidates.truncate(MAX_CANDIDATES);
    }

    let recovering = Instant::now();
    for candidate in &candidates {
        // The floor is per asset: the newest slot we already have an event
        // for. This is the bug this module shipped with — `from` is the live
        // cursor, which on a healthy ingester is *now*, so a transfer the
        // WebSocket dropped was by definition below it. `recover_asset`
        // returned on its first comparison and every scheduled sweep reported
        // `signatures=0 recorded=0` while tier 1 quietly patched the owner
        // column. The gap between the two is the whole failure.
        //
        // An asset we have never recorded anything for falls back to the
        // cursor rather than to 0. That is not timidity: a collection the
        // archival backfill has not been over yet is nothing but such assets
        // (and 35% of the catalogue was when this was written), and walking
        // each one's full history inline would turn an hourly sweep into an
        // archival crawl. `backfill-activity` owns that; this owns the gap
        // between what we recorded and what moved.
        let floor = candidate
            .last_activity_slot
            .unwrap_or(from.unwrap_or(0) as i64);
        // Unbounded, deliberately and visibly: the sweep's own MAX_CANDIDATES
        // cap is what bounds it today, and a per-asset budget without a resume
        // cursor would re-buy the same newest N every run instead of making
        // progress. Both belong with the repair watermark, not here.
        let (signatures, outcome) = recover_asset(
            pool,
            das,
            pipeline,
            candidate,
            floor,
            u64::MAX,
            Stop::AtFloor,
        )
        .await
        .unwrap_or_else(|error| {
            log::warn!("recovering {}: {error:#}", candidate.address);
            (0, Outcome::default())
        });
        if let Some(counts) = report
            .collections
            .iter_mut()
            .find(|c| c.collection_id == candidate.collection_id)
        {
            counts.signatures += signatures;
            counts.activity.add(outcome);
        }
    }
    phases.recover += recovering.elapsed();

    // Self-heal, after the recovery has had its chance to supply the missing
    // events: re-derive intervals for every asset an out-of-order write
    // flagged. That is the other half of the writer contract — an event stored
    // but not applied needs something to rebuild the history — and until now
    // only `indexer-admin rebuild-ownership` ever did it.
    //
    // An asset whose stored activity is genuinely incomplete stays mismatched
    // and is reported rather than papered over; ALG-622's crawl is the fix for
    // those, and the integrity counters are how they surface.
    for dirty in activity::dirty_assets(pool, MAX_CANDIDATES as i64).await? {
        let mut tx = pool.begin().await?;
        let rebuilt = activity::rebuild_ownership(&mut tx, dirty.id).await?;
        tx.commit().await?;
        if rebuilt.was_dirty {
            if let Some(counts) = report
                .collections
                .iter_mut()
                .find(|c| c.collection_id == dirty.collection_id)
            {
                counts.rebuilt += 1;
            }
        }
    }

    report.integrity = integrity::snapshot(pool).await?;

    let elapsed = started.elapsed();
    for counts in &report.collections {
        let state = ingest_state::BackfillState {
            collection_id: counts.collection_id,
            kind: KIND.to_string(),
            status: "done".into(),
            cursor: json!({"mode": "reconcile", "from_slot": from}),
            progress: counts.progress(
                elapsed.as_millis(),
                &phases,
                report.overflowed,
                &report.integrity,
            ),
            last_error: None,
            started_at: Some(started_at),
            finished_at: Some(chrono::Utc::now()),
            updated_at: chrono::Utc::now(),
        };
        ingest_state::put_backfill_state(pool, &state).await?;
    }

    Ok(report)
}

/// Asks DAS what the collection looks like now, one arm per membership rule.
///
/// A Core collection grows on its own, so it must be *enumerated* rather than
/// re-read by id: a mint during the gap is invisible to a list built from what
/// we already store.
async fn enumerate(
    pool: &PgPool,
    das: &DasClient,
    collection: &registry::CollectionRow,
    rule: MembershipRule,
    stored: &BTreeMap<String, AssetRef>,
) -> anyhow::Result<Vec<indexer_das::Asset>> {
    match rule {
        MembershipRule::TmAllowlist | MembershipRule::TmCollection => {
            let addresses: Vec<String> = match rule {
                MembershipRule::TmAllowlist => registry::allowlist(pool, collection.id).await?,
                _ => stored.keys().cloned().collect(),
            };
            // Concurrent, because the sweep's wall clock was almost entirely
            // serial round trips: 18 sequential `getAssetBatch` calls, each
            // returning a 1 000-asset payload, is ~30 s of mostly waiting.
            // `FETCH_CONCURRENCY` is well inside the Developer plan's 10 DAS
            // requests/second, and the client's own rate limiter enforces the
            // ceiling regardless.
            let batches: Vec<Vec<String>> =
                addresses.chunks(1_000).map(<[String]>::to_vec).collect();
            let results: Vec<_> = futures_util::stream::iter(batches)
                .map(|chunk| async move { das.get_asset_batch(&chunk).await })
                .buffer_unordered(FETCH_CONCURRENCY)
                .collect()
                .await;

            let mut found = Vec::new();
            for result in results {
                found.extend(result.context("getAssetBatch")?.found);
            }
            Ok(found)
        }
        MembershipRule::CoreCollection => {
            let Some(address) = collection.address.as_deref() else {
                return Ok(Vec::new());
            };
            let mut found = Vec::new();
            let mut page = 1u32;
            loop {
                let result = das
                    .search_assets(address, page, 1_000, false)
                    .await
                    .context("searchAssets")?;
                let count = result.items.len();
                found.extend(result.items);
                if count < 1_000 {
                    break;
                }
                page += 1;
            }
            Ok(found)
        }
    }
}

/// What ends a recovery walk before its floor or its budget does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stop {
    /// Nothing. Every signature down to the floor is replayed: the walk is
    /// closing the gap between what is recorded and what happened.
    AtFloor,
    /// The transaction that burned the asset — and it is the only one written.
    ///
    /// For a burned asset with no recorded history at all. It has no floor, so
    /// a walk "to the floor" is a walk through its whole life — and unlike the
    /// archival crawl, this path prices nothing: every sale it passed would be
    /// stored as a plain transfer, under the very `(signature, seq)` the crawl
    /// would later want for the priced row. The walk is newest first and the
    /// burn is the last thing that happened to the token, so it takes the one
    /// event the sweep is after and leaves the rest of the history to
    /// `backfill-activity`, whose it is.
    ///
    /// Each transaction is therefore *decoded* before anything is written, and
    /// replayed only if it burns this asset. Stopping after the burn was
    /// recorded is not the same thing: a burn the node no longer has, or one
    /// the decoder cannot read, is then never recorded, and such a walk would
    /// go on down the history writing exactly the rows this mode exists to
    /// keep out — until its budget ran out.
    AtBurn,
}

/// What the mint accounts of one collection's unburned assets said.
#[derive(Debug, Default)]
struct Supplies {
    /// Mints that answered with a supply.
    read: u64,
    /// Mints that did not: the call failed, or the address is not a mint.
    unread: u64,
    /// Supply zero — burned on chain, and not in the database.
    burned: Vec<AssetRef>,
}

/// Reads the mint account of every asset given, [`MAX_ACCOUNTS`] a call.
///
/// Never an error. A call that fails leaves its hundred mints *unread*, which
/// the run reports and the next run retries; failing the sweep instead would
/// throw away the state pass that has already been written, and — because a
/// run that does not finish stays due — repeat all of it ten seconds later.
///
/// And never a guess: only a mint account stating a supply of zero is a burn.
/// An address with no account behind it is the wrong chain or a wrong address
/// (on the wrong chain *every* mint is missing, which read as a burn would
/// empty the catalogue), so it is counted as unread too.
async fn read_supplies(das: &DasClient, slug: &str, assets: Vec<AssetRef>) -> Supplies {
    // Owned chunks, like `enumerate`'s: this runs inside a spawned task, and a
    // stream of futures that borrow their input is not `Send` for it.
    let chunks: Vec<Vec<AssetRef>> = assets.chunks(MAX_ACCOUNTS).map(<[_]>::to_vec).collect();
    let answers: Vec<_> = futures_util::stream::iter(chunks)
        .map(|chunk| async move {
            let mints: Vec<String> = chunk.iter().map(|asset| asset.address.clone()).collect();
            (das.get_mint_supplies(&mints).await, chunk)
        })
        .buffer_unordered(FETCH_CONCURRENCY)
        .collect()
        .await;

    let mut out = Supplies::default();
    let mut not_mints: Vec<String> = Vec::new();
    for (answer, chunk) in answers {
        let supplies = match answer {
            Ok(supplies) => supplies,
            Err(error) => {
                log::warn!("{slug}: {} mint account(s) not read: {error}", chunk.len());
                out.unread += chunk.len() as u64;
                continue;
            }
        };
        for (asset, supply) in chunk.into_iter().zip(supplies) {
            match supply {
                MintSupply::Supply(0) => {
                    out.read += 1;
                    out.burned.push(asset);
                }
                // One, for an NFT. More than one is not an NFT at all, and not
                // this pass's business either way: it is not burned.
                MintSupply::Supply(_) => out.read += 1,
                MintSupply::Missing | MintSupply::NotAMint => {
                    out.unread += 1;
                    not_mints.push(asset.address);
                }
            }
        }
    }
    if !not_mints.is_empty() {
        log::warn!(
            "{slug}: {} tracked address(es) are not token mints on this endpoint, e.g. {}",
            not_mints.len(),
            not_mints
                .iter()
                .take(5)
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    out
}

/// What settling one burn did.
#[derive(Debug, Default)]
struct BurnRepair {
    /// Signatures the walk considered.
    signatures: u64,
    /// What replaying them wrote.
    activity: Outcome,
    /// 1 when the asset row had to be marked burned here — no event had.
    marked: u64,
    /// The asset is burned and its timeline still holds no burn.
    unrecorded: bool,
    /// Nothing was settled: the walk ended without a final answer, and the
    /// next sweep starts over.
    deferred: bool,
}

/// Brings one asset whose mint supply is zero into line with that: its burn
/// in the timeline if the chain will give it up, and the row marked burned
/// either way.
///
/// **The event first.** A recorded burn already does everything — it closes
/// the open ownership interval, sets `burned` and clears the owner — and it
/// does so in order, where a row marked burned beforehand would make every
/// earlier event the same walk turns up look late. So the walk runs first,
/// back to the asset's own newest recorded event like any other recovery —
/// and *through* it: the others do not read a transaction again that something
/// of is on record, and this one does. It was only ever as much as the decoder
/// of the day could read, and a transfer and a burn in one transaction is
/// precisely what it could read half of. An asset with no recorded history has
/// no floor at all; it gets [`Stop::AtBurn`] instead.
///
/// **Then the fact — once the chain has been heard.** The supply is zero
/// whether or not a transaction could be found, fetched and decoded, and
/// three things can stop the event from doing the job: the walk finds nothing
/// it can read a burn from; it fails on a *final answer* (a transaction the
/// node refuses to serve will be refused again); or the burn was stored long
/// ago but never *applied* — the writer flags an event whose sender
/// contradicts the open interval instead of applying it, and the rebuild that
/// follows re-derives intervals, not `burned`. In all three the row is marked
/// burned here; `apply_state` is a no-op when the event got there first.
///
/// **One case is left alone: the walk was [`inconclusive`]** — no answer from
/// the endpoint, a node saying "not yet", or the database failing under it.
/// Nothing final has been learned about the asset's history then, and marking
/// it burned would close the only door a later sweep has. A burned asset is no
/// longer read by this tier; the generic walk does not read a transaction
/// again that something of is on record, so a burn left behind in one is
/// beyond it for good, and an asset with no recorded history is not in its
/// backlog at all. So the asset stays as the supply read found it, counted and
/// logged, and the next sweep does the whole of this again. It costs the API an
/// hour of an already wrong answer, on a run in which something was failing
/// anyway.
///
/// An asset marked burned with no burn in its timeline is logged by address
/// and counted, never left to be noticed. One that *has* recorded history then
/// contradicts it — an open interval on a burned asset — which is exactly
/// `integrity_owner_mismatch`, so the drift backlog retries its walk every
/// sweep. One that has none is `backfill-activity --address`'s to complete.
async fn settle_burn(
    pool: &PgPool,
    das: &DasClient,
    pipeline: &Pipeline,
    asset: &AssetRef,
    slot: i64,
) -> anyhow::Result<BurnRepair> {
    let mut repair = BurnRepair::default();

    // A burn that is already stored needs no walk: the transaction that
    // burned eight pigs is replayed once, for the first of them.
    if !activity::burn_recorded(pool, asset.id).await? {
        let (floor, stop) = match asset.last_activity_slot {
            Some(slot) => (slot - 1, Stop::AtFloor),
            None => (0, Stop::AtBurn),
        };
        match recover_asset(pool, das, pipeline, asset, floor, BURN_WALK_BUDGET, stop).await {
            Ok((signatures, outcome)) => {
                repair.signatures = signatures;
                repair.activity = outcome;
            }
            // The walk may have recorded the burn before it failed further
            // down; then there is nothing left to wait for.
            Err(error)
                if inconclusive(&error) && !activity::burn_recorded(pool, asset.id).await? =>
            {
                log::warn!(
                    "{}: mint supply is 0, but its history could not be read ({error:#}); \
                     left as it is for the next sweep",
                    asset.address
                );
                repair.deferred = true;
                return Ok(repair);
            }
            Err(error) => log::warn!("recovering the burn of {}: {error:#}", asset.address),
        }
    }

    let mut tx = pool.begin().await?;
    repair.marked = assets::apply_state(
        &mut tx,
        asset.collection_id,
        slot,
        &[assets::StateInput {
            address: asset.address.clone(),
            owner: None,
            burned: true,
        }],
    )
    .await?;
    tx.commit().await?;

    repair.unrecorded = !activity::burn_recorded(pool, asset.id).await?;
    if repair.unrecorded {
        log::warn!(
            "{}: mint supply is 0, marked burned — no burn event could be recorded for it",
            asset.address
        );
    }
    Ok(repair)
}

/// Did a walk fail without a final answer — in a way the next sweep's walk
/// could go differently?
///
/// Three kinds of failure are that:
///
/// - **The endpoint did not answer.** A transport fault or a 5xx has already
///   been retried four times by the client when it is reported, so this is an
///   endpoint that is down, throttling (a 429 is never retried) or refusing
///   the key.
/// - **The node answered "not yet".** A JSON-RPC error is an answer, but not
///   always a refusal: "Block not available for slot", "Node is behind by N
///   slots" and their like are the node describing itself, not the request.
///   [`DasError::is_final`] holds the codes.
/// - **The database failed mid-walk.** Chosen, not obvious: the walk commits
///   each transaction it replays, so a failure can be confined to one of them —
///   a pool timeout, a serialization failure — and the state write that
///   follows a walk would then go through and close the question. The events
///   the decoder produces satisfy the schema's checks by construction, so a
///   database error here is far likelier to pass than to repeat. If one does
///   repeat, the asset stays unburned, counted and logged every hour, which
///   is the failure that can be seen.
///
/// What is left is the node's considered reply to this request — a
/// transaction version it will not serve, a malformed response — which the
/// same request gets again in an hour.
fn inconclusive(error: &anyhow::Error) -> bool {
    match error
        .chain()
        .find_map(|cause| cause.downcast_ref::<DasError>())
    {
        Some(answer) => !answer.is_final(),
        None => true,
    }
}

/// Walks one asset's signatures back to `floor`, the newest slot there is an
/// event of, and replays them through the live decoder, stopping after
/// `budget` signatures.
///
/// The floor's own slot is walked too, except for what is on record of it. An
/// asset can be listed and bought in one slot, and with only the listing
/// recorded a walk that stopped short of that slot would never find the
/// purchase: the timeline would end on the marketplace, sweep after sweep. Of a
/// transaction either all is on record that was read of it, or nothing
/// (`Pipeline::write`); what the decoder of the day could not read of one is
/// `backfill-activity`'s to add.
///
/// Shared by every caller that needs to rebuild a timeline: the scheduled
/// sweep and the tip probe. There is exactly one implementation on purpose — a
/// second would drift — and exactly one signature, so an unbounded walk has to
/// be written as `u64::MAX` at a call site rather than hidden behind a
/// pleasant-sounding wrapper.
///
/// `budget` counts signatures *considered*, which is the thing that costs: one
/// `getTransaction` each, plus one `getSignaturesForAddress` per 1 000. The
/// floor is the real bound in the healthy case; the budget is what stops an
/// asset with a floor of 0, or one whose floor never advances because the walk
/// records nothing, from being unbounded.
///
/// A truncated walk is logged and is **not** recorded as covered anywhere —
/// there is no resume cursor yet, so the next run repeats it. That is a bounded
/// leak rather than a fix, and closing it needs a per-asset repair watermark.
///
/// `stop` is the one thing that ends a walk on what it *found* rather than on
/// how far it went; see [`Stop`].
pub(crate) async fn recover_asset(
    pool: &PgPool,
    das: &DasClient,
    pipeline: &Pipeline,
    asset: &AssetRef,
    floor: i64,
    budget: u64,
    stop: Stop,
) -> anyhow::Result<(u64, Outcome)> {
    let mut before: Option<String> = None;
    let mut seen = 0u64;
    let mut outcome = Outcome::default();

    loop {
        let page = das
            .get_signatures_for_address(&asset.address, before.as_deref(), SIGNATURE_PAGE)
            .await?;
        if page.is_empty() {
            break;
        }
        let last = page.last().map(|s| s.signature.clone());

        for info in &page {
            if info.slot < floor {
                return Ok((seen, outcome));
            }
            // Asked first, so that an asset that stays in the backlog does not
            // cost a `getTransaction` a sweep to learn what is known of it.
            if info.slot == floor {
                let on_record =
                    activity::stored_for_signature(pool, asset.id, &info.signature).await?;
                if !on_record.is_empty() {
                    continue;
                }
            }
            if seen >= budget {
                log::info!(
                    "recovering {}: stopped at the {budget}-signature budget, \
                     still above floor {floor}",
                    asset.address
                );
                return Ok((seen, outcome));
            }
            seen += 1;
            // getSignaturesForAddress carries blockTime, so the recovery path
            // never needs getBlockTime at all.
            if let Some(time) = info.block_time_utc() {
                pipeline.block_times().insert(info.slot, time).await;
            }
            if info.failed() {
                activity::park_signature(pool, asset.id, &info.signature, info.slot, true).await?;
                outcome.parked += 1;
                continue;
            }
            match das.get_transaction(&info.signature).await? {
                // Not the burn, in a walk that writes nothing else.
                Some(transaction)
                    if stop == Stop::AtBurn && !pipeline.burns(&transaction, &asset.address) => {}
                Some(transaction) => {
                    outcome.add(
                        pipeline
                            .replay(&info.signature, info.slot, &transaction)
                            .await?,
                    );
                    if stop == Stop::AtBurn {
                        return Ok((seen, outcome));
                    }
                }
                None => {
                    activity::park_signature(pool, asset.id, &info.signature, info.slot, false)
                        .await?;
                    outcome.parked += 1;
                }
            }
        }

        if page.len() < SIGNATURE_PAGE as usize {
            break;
        }
        before = last;
    }

    Ok((seen, outcome))
}

async fn current_state(pool: &PgPool, collection_id: i32) -> anyhow::Result<Vec<AssetRef>> {
    Ok(activity::assets_in_collection(pool, collection_id).await?)
}

/// Seeds the cursor on a database that has never checkpointed, so the first
/// reconciliation is honestly "since the backfill ran" rather than "since the
/// genesis block".
pub async fn seed_cursor(pool: &PgPool, stream: &str) -> anyhow::Result<Option<u64>> {
    if let Some(slot) = ingest_state::last_processed_slot(pool, stream).await? {
        return Ok(Some(slot));
    }
    let backfilled = ingest_state::backfilled_slot(pool).await?;
    let Some(slot) = backfilled.filter(|s| *s > 0) else {
        return Ok(None);
    };
    // reset() rather than checkpoint(): this runs before the stream starts, so
    // "only with the ingester stopped" holds.
    ingest_state::reset(pool, stream, slot as u64).await?;
    log::info!("seeded {stream} cursor at slot {slot} from the DAS backfill");
    Ok(Some(slot as u64))
}

/// The decoder context, rebuilt whenever the registry might have changed.
pub async fn context(pool: &PgPool) -> anyhow::Result<DecodeContext> {
    Ok(DecodeContext {
        core_collections: crate::spec::core_collections(pool).await?,
        // Empty on the live path: every balance a 2026 validator produces
        // carries its own `owner`. The map exists for the archival crawl,
        // whose 2021 transactions predate that field.
        token_account_owners: Default::default(),
    })
}
