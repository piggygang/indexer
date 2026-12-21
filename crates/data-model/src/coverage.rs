//! How much of each asset's history is recorded, per collection (PIG-187).
//!
//! [`crate::integrity`] asks whether the database disagrees with itself. This
//! asks what is missing from it, and that is a different question: a timeline
//! can end on the right owner and still have lost a move on the way, because
//! the event after the lost one puts the owner right again. Such a **gap** is
//! in no integrity view, and on 2026-12-21 gaps were the larger part of what
//! was missing: 4 779 assets had one, against 1 247 in
//! `integrity_owner_mismatch`.
//!
//! An asset is **complete** when its timeline has the mint, has no gap, and
//! ends where the asset is: on its observed owner, or with the burn of a
//! burned one. That last part is `integrity_owner_mismatch`, read from the
//! view, so this number and the sweep's cannot drift apart.

use sqlx::{FromRow, PgExecutor};

use crate::types::EventKind;

/// One enabled collection's members, burned ones included, by what their
/// timelines lack. An asset can be in several of the counts.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct Coverage {
    pub slug: String,
    pub assets: i64,
    pub burned: i64,
    /// No mint event: the timeline does not start at the beginning.
    pub no_mint: i64,
    /// Neither an ownership event nor a signature: nothing has looked yet.
    pub never_crawled: i64,
    /// Signatures are stored and not one of them became an ownership event.
    pub unverifiable: i64,
    /// `integrity_owner_mismatch`: the timeline ends on somebody else.
    pub owner_mismatch: i64,
    /// Assets with at least one gap in the middle.
    pub gapped: i64,
    /// Those gaps, all of them.
    pub gaps: i64,
    /// `ownership_dirty`: events are stored that the intervals, and with them
    /// the last three counts, do not reflect until the next rebuild.
    pub dirty: i64,
    /// Assets with nothing of the above.
    pub complete: i64,
}

/// One asset that is not complete, and why.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct Incomplete {
    pub slug: String,
    pub address: String,
    pub name: Option<String>,
    /// Any ownership event is stored.
    pub recorded: bool,
    /// Any signature is stored.
    pub crawled: bool,
    pub minted: bool,
    pub gaps: i64,
    pub dirty: bool,
    pub mismatched: bool,
    /// The two sides of a mismatch: the owner the asset has, and the one its
    /// timeline ends on. Both are `None` without one, and either can be with
    /// one: a burned asset has no owner, and a timeline that ends with a burn
    /// ends on nobody.
    pub observed_owner: Option<String>,
    pub derived_owner: Option<String>,
}

/// What each member asset's timeline holds; `$1` is the ownership kinds. Both
/// queries read this, so the table and the list cannot disagree.
///
/// A gap is an ownership interval that ended with an event its owner did not
/// send. It is read from the intervals rather than from the events, because
/// they are the events in the order they happened in, and that order is not a
/// thing SQL can sort by (`activity::in_timeline_order`). An event whose
/// sender nobody could name is unknown, not a contradiction — the rule the
/// crawl's `chain::derive` has too, and a test holds the two to one count.
const MEMBERS: &str = "\
WITH gaps AS ( \
    SELECT h.asset_id, count(*) AS gaps \
      FROM ownership_history h JOIN activity x ON x.id = h.closed_by \
     WHERE x.from_owner <> h.owner \
     GROUP BY h.asset_id \
), members AS ( \
    SELECT a.id, a.collection_id, a.address, a.name, a.burned, a.ownership_dirty AS dirty, \
           EXISTS (SELECT 1 FROM activity x \
                    WHERE x.asset_id = a.id AND x.kind = ANY($1::text[])) AS recorded, \
           EXISTS (SELECT 1 FROM asset_signatures s WHERE s.asset_id = a.id) AS crawled, \
           EXISTS (SELECT 1 FROM activity x \
                    WHERE x.asset_id = a.id AND x.kind = 'mint') AS minted, \
           COALESCE(g.gaps, 0) AS gaps, \
           m.asset_id IS NOT NULL AS mismatched, \
           m.observed_owner, m.derived_owner \
      FROM assets a \
      LEFT JOIN gaps g ON g.asset_id = a.id \
      LEFT JOIN integrity_owner_mismatch m ON m.asset_id = a.id \
     WHERE a.membership_status = 'member' \
)";

/// A [`MEMBERS`] row that lacks nothing.
const COMPLETE: &str = "(m.minted AND m.gaps = 0 AND NOT m.dirty AND NOT m.mismatched)";

/// The counts for every enabled collection, in registry order. One without
/// assets is a row of zeroes rather than a row left out.
pub async fn by_collection<'e>(exec: impl PgExecutor<'e>) -> sqlx::Result<Vec<Coverage>> {
    let sql = format!(
        "{MEMBERS} \
         SELECT c.slug, \
                count(m.id) AS assets, \
                count(*) FILTER (WHERE m.burned) AS burned, \
                count(*) FILTER (WHERE NOT m.minted) AS no_mint, \
                count(*) FILTER (WHERE NOT m.recorded AND NOT m.crawled) AS never_crawled, \
                count(*) FILTER (WHERE NOT m.recorded AND m.crawled) AS unverifiable, \
                count(*) FILTER (WHERE m.mismatched) AS owner_mismatch, \
                count(*) FILTER (WHERE m.gaps > 0) AS gapped, \
                COALESCE(sum(m.gaps), 0)::bigint AS gaps, \
                count(*) FILTER (WHERE m.dirty) AS dirty, \
                count(*) FILTER (WHERE {COMPLETE}) AS complete \
           FROM collections c LEFT JOIN members m ON m.collection_id = c.id \
          WHERE c.enabled GROUP BY c.id ORDER BY c.id"
    );
    sqlx::query_as(&sql)
        .bind(EventKind::public_strings())
        .fetch_all(exec)
        .await
}

/// Every asset [`by_collection`] does not count as complete, in one enabled
/// collection or, without a slug, in all of them.
pub async fn incomplete<'e>(
    exec: impl PgExecutor<'e>,
    slug: Option<&str>,
) -> sqlx::Result<Vec<Incomplete>> {
    let sql = format!(
        "{MEMBERS} \
         SELECT c.slug, m.address, m.name, m.recorded, m.crawled, m.minted, m.gaps, m.dirty, \
                m.mismatched, m.observed_owner, m.derived_owner \
           FROM members m JOIN collections c ON c.id = m.collection_id \
          WHERE c.enabled AND ($2::text IS NULL OR c.slug = $2) AND NOT {COMPLETE} \
          ORDER BY c.id, m.id"
    );
    sqlx::query_as(&sql)
        .bind(EventKind::public_strings())
        .bind(slug)
        .fetch_all(exec)
        .await
}
