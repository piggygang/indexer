//! Typed access to the collections / tokens registry.

use std::collections::BTreeSet;

use sqlx::{FromRow, PgPool};

use crate::raffles_program::RafflesProgram;
use crate::types::{MembershipRule, Standard};

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct CollectionRow {
    pub id: i32,
    pub slug: String,
    pub name: String,
    /// `None` only on disabled placeholders (DB CHECK).
    pub standard: Option<Standard>,
    pub address: Option<String>,
    /// The program that owns a Core collection's `address`. Core instructions
    /// are read as ownership changes only when they come from it; `None`
    /// leaves every one of them to DAS.
    pub program: Option<String>,
    pub verified_creator: Option<String>,
    pub update_authority: Option<String>,
    pub symbol: Option<String>,
    pub image_url: Option<String>,
    /// Off-chain metadata location override with a `{mint}` placeholder;
    /// `None` = use the on-chain URI.
    pub metadata_uri_template: Option<String>,
    pub facet_exclude: Vec<String>,
    pub enabled: bool,
    /// `Some` for every enabled row (DB CHECK `collections_enabled_resolvable`).
    pub membership_rule: Option<MembershipRule>,
    /// Bumped by a rarity pass that changed rows. Fences rarity cursors and
    /// the rarity-sorted cache entries; every other sort ignores it.
    pub rarity_version: i32,
}

const COLLECTION_COLUMNS: &str = "id, slug, name, standard, address, program, verified_creator, \
     update_authority, symbol, image_url, metadata_uri_template, facet_exclude, enabled, \
     membership_rule, rarity_version";

impl CollectionRow {
    /// The URI the backfill should fetch for an asset: the template with
    /// `{mint}` substituted when set, else the on-chain URI.
    pub fn metadata_source_uri(&self, address: &str, on_chain_uri: Option<&str>) -> Option<String> {
        match &self.metadata_uri_template {
            Some(template) => Some(template.replace("{mint}", address)),
            None => on_chain_uri.map(str::to_owned),
        }
    }
}

/// All collections in registry order (`id` = first-seed order).
pub async fn list(pool: &PgPool, enabled_only: bool) -> sqlx::Result<Vec<CollectionRow>> {
    let sql = format!(
        "SELECT {COLLECTION_COLUMNS} FROM collections \
         WHERE NOT $1::boolean OR enabled ORDER BY id"
    );
    sqlx::query_as::<_, CollectionRow>(&sql)
        .bind(enabled_only)
        .fetch_all(pool)
        .await
}

/// The collections the API serves and the pipelines index.
pub async fn list_enabled(pool: &PgPool) -> sqlx::Result<Vec<CollectionRow>> {
    list(pool, true).await
}

pub async fn by_slug(pool: &PgPool, slug: &str) -> sqlx::Result<Option<CollectionRow>> {
    let sql = format!("SELECT {COLLECTION_COLUMNS} FROM collections WHERE slug = $1");
    sqlx::query_as::<_, CollectionRow>(&sql)
        .bind(slug)
        .fetch_optional(pool)
        .await
}

/// The closed mint list of a `tm_allowlist` collection (ALG-621's
/// `getAssetBatch` input). Empty for the other rules.
pub async fn allowlist(pool: &PgPool, collection_id: i32) -> sqlx::Result<Vec<String>> {
    sqlx::query_scalar("SELECT mint FROM collection_mints WHERE collection_id = $1 ORDER BY mint")
        .bind(collection_id)
        .fetch_all(pool)
        .await
}

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct TokenRow {
    pub mint: String,
    pub symbol: String,
    pub name: String,
    pub decimals: i16,
    pub logo_uri: Option<String>,
    pub enabled: bool,
}

pub async fn list_tokens(pool: &PgPool, enabled_only: bool) -> sqlx::Result<Vec<TokenRow>> {
    sqlx::query_as::<_, TokenRow>(
        "SELECT mint, symbol, name, decimals, logo_uri, enabled FROM tokens \
         WHERE NOT $1::boolean OR enabled ORDER BY created_at, mint",
    )
    .bind(enabled_only)
    .fetch_all(pool)
    .await
}

/// Every on-chain address whose NFTs the pipeline follows: the ownership half
/// of what the live lanes watch, which [`watched`] completes with the raffles
/// program.
///
/// **One definition, three consumers**: the WebSocket's `SubscriptionSpec`, the
/// Helius webhook's `accountAddresses`, and the assertion that compares them.
/// A second copy is exactly how address-list drift becomes real — a registered
/// webhook whose list has fallen behind looks perfectly healthy (200s, no
/// errors, a quiet inbox) while delivering nothing for the assets it no longer
/// covers.
///
/// Membership is decided by `match`ing on [`MembershipRule`], one arm per rule
/// and never on a slug, so onboarding a collection stays a TOML change.
pub async fn tracked_addresses(pool: &PgPool) -> sqlx::Result<Vec<String>> {
    let mut addresses = BTreeSet::new();
    for collection in list_enabled(pool).await? {
        let Some(rule) = collection.membership_rule else {
            continue;
        };
        match rule {
            // The committed mint list, so the filter is correct even before the
            // backfill has run.
            MembershipRule::TmAllowlist => {
                addresses.extend(allowlist(pool, collection.id).await?);
            }
            // A certified collection mint never appears in a member's transfer,
            // so the members themselves are the filter. New members are picked
            // up by the next poll after a backfill adds them.
            MembershipRule::TmCollection => {
                addresses.extend(crate::assets::member_addresses(pool, collection.id).await?);
            }
            // Metaplex Core passes the collection account on every member
            // instruction, so this one address catches transfers *and mints of
            // assets that do not exist yet* — which is why individual Core
            // asset addresses never enter the list, and why it only changes
            // when the registry does.
            MembershipRule::CoreCollection => {
                addresses.extend(collection.address.clone());
            }
        }
    }
    Ok(addresses.into_iter().collect())
}

/// Everything the live lanes watch (PIG-149): the tracked addresses, and the
/// raffles program on a cluster that has it.
///
/// The two halves stay apart because the WebSocket subscribes them apart — the
/// program as a filter of its own, which a registry change never resubscribes
/// — while the webhook registers them as one list, [`Watched::addresses`].
/// Both come from [`watched`], so the two lanes cannot be told different
/// things.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Watched {
    /// [`tracked_addresses`], sorted.
    pub tracked: Vec<String>,
    /// The raffles program's address: every transaction that runs the program
    /// names it. `None` on a cluster whose `raffles.toml` says it has none.
    pub raffles_program: Option<String>,
}

impl Watched {
    /// Both halves as one sorted list without duplicates: what the webhook
    /// registers as its `accountAddresses`.
    pub fn addresses(&self) -> Vec<String> {
        let mut all: BTreeSet<&str> = self.tracked.iter().map(String::as_str).collect();
        all.extend(self.raffles_program.as_deref());
        all.into_iter().map(str::to_owned).collect()
    }
}

/// [`Watched`], read now: the tracked addresses from the registry, and the
/// raffles program as `raffles_program::load` read it for this cluster.
pub async fn watched(pool: &PgPool, raffles: Option<&RafflesProgram>) -> sqlx::Result<Watched> {
    Ok(Watched {
        tracked: tracked_addresses(pool).await?,
        raffles_program: raffles.map(|program| program.program_id.clone()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pk(seed: u8) -> String {
        bs58::encode([seed; 32]).into_string()
    }

    /// The webhook's list is both halves, once each, in one order: a program
    /// that were also tracked would otherwise be registered twice, and the
    /// diff against Helius's copy would never settle.
    #[test]
    fn the_webhook_list_is_both_halves_once_each() {
        let watched = Watched {
            tracked: vec![pk(3), pk(1)],
            raffles_program: Some(pk(2)),
        };
        let mut expected = vec![pk(1), pk(2), pk(3)];
        expected.sort();
        assert_eq!(watched.addresses(), expected);

        let overlapping = Watched {
            tracked: vec![pk(1), pk(2)],
            raffles_program: Some(pk(2)),
        };
        assert_eq!(overlapping.addresses().len(), 2);
    }

    /// A cluster without the program watches exactly what it did before
    /// PIG-149: the tracked addresses and nothing else.
    #[test]
    fn without_a_program_the_list_is_the_tracked_addresses() {
        let tracked = {
            let mut keys = vec![pk(5), pk(4)];
            keys.sort();
            keys
        };
        let watched = Watched {
            tracked: tracked.clone(),
            raffles_program: None,
        };
        assert_eq!(watched.addresses(), tracked);
        assert!(Watched::default().addresses().is_empty());
    }
}
