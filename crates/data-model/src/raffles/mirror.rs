//! The config and registry mirrors: `raffle_config` (the pause included),
//! `raffle_creators` and `raffle_prize_allowlist`.
//!
//! They are read from the chain and not folded from events (architecture
//! §3b): an allowlist entry can be removed and added again, and `update_config`
//! overwrites, so two changes in one slot don't commute and the ingest path
//! can't order them. A config or registry event only flags the mirror
//! ([`super::record`]), with its slot. Whoever reads the accounts (the
//! `Config` account and a `getProgramAccounts` scan of the two entry types,
//! at a `minContextSlot` of at least [`MirrorState::flagged_slot`]) hands
//! the result to [`replace`], which writes all three in one transaction.

use chrono::{DateTime, Utc};
use sqlx::PgPool;

use super::event::{is_pubkey, InvalidEvent, MembershipRule};
use crate::types::PrizeKind;

/// The `Config` account, as read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub authority: String,
    /// `None` when the account holds the zero address: no transfer pending.
    pub pending_authority: Option<String>,
    pub paused: bool,
    pub membership_rules: [MembershipRule; 3],
    pub entry_cap: u8,
    pub full_gang_bonus: u8,
    pub min_duration: u32,
    pub max_duration: u32,
}

/// A `CreatorEntry` account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Creator {
    pub wallet: String,
    /// `None` where the label's bytes are not text padded with zeros.
    pub label: Option<String>,
    pub added_at: DateTime<Utc>,
}

/// A `PrizeEntry` account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prize {
    pub kind: PrizeKind,
    pub address: String,
    pub added_at: DateTime<Utc>,
}

/// Every account the mirrors hold, read at one slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// The context slot the read answered at.
    pub read_slot: i64,
    /// `None` when the program has no `Config` yet.
    pub config: Option<Config>,
    pub creators: Vec<Creator>,
    pub prizes: Vec<Prize>,
}

/// Whether the mirrors are behind the chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::FromRow)]
pub struct MirrorState {
    pub dirty: bool,
    /// A read must answer at this slot or later: the newest config or
    /// registry event stored.
    pub flagged_slot: Option<i64>,
    pub read_slot: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Replaced {
    Written,
    /// The read is older than an event that flagged the mirror, or than the
    /// read the mirror already holds: nothing was written.
    Stale {
        read_slot: i64,
        needed: i64,
    },
}

pub async fn state(pool: &PgPool) -> sqlx::Result<MirrorState> {
    sqlx::query_as("SELECT dirty, flagged_slot, read_slot FROM raffle_mirror")
        .fetch_one(pool)
        .await
}

/// Replaces all three mirrors with `snapshot`, unless it is older than what
/// they must reflect. The mirror stays dirty if an event newer than the read
/// flagged it meanwhile.
pub async fn replace(pool: &PgPool, snapshot: &Snapshot) -> Result<Replaced, MirrorError> {
    check(snapshot)?;
    let mut tx = pool.begin().await?;
    let current: MirrorState =
        sqlx::query_as("SELECT dirty, flagged_slot, read_slot FROM raffle_mirror FOR UPDATE")
            .fetch_one(&mut *tx)
            .await?;
    let needed = current
        .flagged_slot
        .into_iter()
        .chain(current.read_slot)
        .max()
        .unwrap_or(0);
    if snapshot.read_slot < needed {
        return Ok(Replaced::Stale {
            read_slot: snapshot.read_slot,
            needed,
        });
    }

    match &snapshot.config {
        None => {
            sqlx::query("DELETE FROM raffle_config")
                .execute(&mut *tx)
                .await?;
        }
        Some(config) => {
            sqlx::query(
                "INSERT INTO raffle_config \
                    (singleton, authority, pending_authority, paused, membership_rules, \
                     entry_cap, full_gang_bonus, min_duration, max_duration) \
                 VALUES (true, $1, $2, $3, $4, $5, $6, $7, $8) \
                 ON CONFLICT (singleton) DO UPDATE SET \
                    authority = EXCLUDED.authority, \
                    pending_authority = EXCLUDED.pending_authority, \
                    paused = EXCLUDED.paused, \
                    membership_rules = EXCLUDED.membership_rules, \
                    entry_cap = EXCLUDED.entry_cap, \
                    full_gang_bonus = EXCLUDED.full_gang_bonus, \
                    min_duration = EXCLUDED.min_duration, \
                    max_duration = EXCLUDED.max_duration",
            )
            .bind(&config.authority)
            .bind(&config.pending_authority)
            .bind(config.paused)
            .bind(serde_json::to_value(&config.membership_rules).expect("rules serialize"))
            .bind(i16::from(config.entry_cap))
            .bind(i16::from(config.full_gang_bonus))
            .bind(i64::from(config.min_duration))
            .bind(i64::from(config.max_duration))
            .execute(&mut *tx)
            .await?;
        }
    }

    let wallets: Vec<&str> = snapshot
        .creators
        .iter()
        .map(|c| c.wallet.as_str())
        .collect();
    let labels: Vec<Option<&str>> = snapshot
        .creators
        .iter()
        .map(|c| c.label.as_deref())
        .collect();
    let added: Vec<DateTime<Utc>> = snapshot.creators.iter().map(|c| c.added_at).collect();
    sqlx::query("DELETE FROM raffle_creators WHERE wallet <> ALL($1::text[])")
        .bind(&wallets)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO raffle_creators (wallet, label, added_at) \
         SELECT * FROM unnest($1::text[], $2::text[], $3::timestamptz[]) \
         ON CONFLICT (wallet) DO UPDATE SET label = EXCLUDED.label, added_at = EXCLUDED.added_at \
          WHERE (raffle_creators.label, raffle_creators.added_at) \
                IS DISTINCT FROM (EXCLUDED.label, EXCLUDED.added_at)",
    )
    .bind(&wallets)
    .bind(&labels)
    .bind(&added)
    .execute(&mut *tx)
    .await?;

    let kinds: Vec<&str> = snapshot.prizes.iter().map(|p| p.kind.as_str()).collect();
    let addresses: Vec<&str> = snapshot.prizes.iter().map(|p| p.address.as_str()).collect();
    let added: Vec<DateTime<Utc>> = snapshot.prizes.iter().map(|p| p.added_at).collect();
    sqlx::query(
        "DELETE FROM raffle_prize_allowlist \
          WHERE (kind, address) NOT IN (SELECT * FROM unnest($1::text[], $2::text[]))",
    )
    .bind(&kinds)
    .bind(&addresses)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO raffle_prize_allowlist (kind, address, added_at) \
         SELECT * FROM unnest($1::text[], $2::text[], $3::timestamptz[]) \
         ON CONFLICT (kind, address) DO UPDATE SET added_at = EXCLUDED.added_at \
          WHERE raffle_prize_allowlist.added_at IS DISTINCT FROM EXCLUDED.added_at",
    )
    .bind(&kinds)
    .bind(&addresses)
    .bind(&added)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        "UPDATE raffle_mirror SET \
            read_slot = $1, read_at = now(), \
            dirty = flagged_slot IS NOT NULL AND flagged_slot > $1",
    )
    .bind(snapshot.read_slot)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Replaced::Written)
}

#[derive(Debug, thiserror::Error)]
pub enum MirrorError {
    #[error("not a snapshot the mirrors can hold: {0}")]
    Invalid(#[from] InvalidEvent),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

fn check(snapshot: &Snapshot) -> Result<(), InvalidEvent> {
    let invalid = |what: String| Err(InvalidEvent(what));
    if snapshot.read_slot < 0 {
        return invalid(format!("read_slot {}", snapshot.read_slot));
    }
    if let Some(config) = &snapshot.config {
        let keys = [Some(&config.authority), config.pending_authority.as_ref()]
            .into_iter()
            .flatten()
            .chain(config.membership_rules.iter().map(|r| &r.address))
            .chain(config.membership_rules.iter().map(|r| &r.update_authority));
        for key in keys {
            if !is_pubkey(key) {
                return invalid(format!("config: {key:?} is not an address"));
            }
        }
    }
    let mut wallets = std::collections::HashSet::new();
    for creator in &snapshot.creators {
        if !is_pubkey(&creator.wallet) || !wallets.insert(&creator.wallet) {
            return invalid(format!("creator {:?}", creator.wallet));
        }
    }
    let mut prizes = std::collections::HashSet::new();
    for prize in &snapshot.prizes {
        if !is_pubkey(&prize.address) || !prizes.insert((prize.kind, &prize.address)) {
            return invalid(format!("prize {:?} {:?}", prize.kind, prize.address));
        }
    }
    Ok(())
}
