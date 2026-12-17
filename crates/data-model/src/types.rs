//! Text-backed enums. Postgres stores them as `text + CHECK`; the sqlx derive
//! declares the type by name (`text`), which sqlx matches against TEXT
//! columns by name, so they bind and decode without a custom Postgres type.

use serde::{Deserialize, Serialize};

/// On-chain standard — the API contract's `standard` enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum Standard {
    TokenMetadata,
    Core,
}

impl Standard {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TokenMetadata => "token_metadata",
            Self::Core => "core",
        }
    }
}

/// How an on-chain asset is recognized as a member of a collection. Derived
/// by Postgres from the registry columns (`collections.membership_rule`);
/// backfill (ALG-621), the live pipeline (ALG-623) and reconciliation
/// (ALG-624) `match` on it — one arm per rule, and all three exist from day
/// one, which is what makes onboarding a collection a data change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum MembershipRule {
    /// Metaplex Core: the asset's collection is `address`. DAS: `searchAssets`
    /// grouping `["collection", address]`.
    CoreCollection,
    /// Token Metadata with a certified collection: `metadata.collection ==
    /// { key: address, verified: true }`.
    TmCollection,
    /// Token Metadata without one (candy-machine era): `creators[0] ==
    /// { verified_creator, verified: true }`, matching symbol, AND the mint
    /// is in `collection_mints`. DAS: `getAssetBatch` over the allowlist.
    TmAllowlist,
}

/// Reachability of `assets.image_uri` — the API contract's `imageStatus`
/// enum. Written only by the opt-in image pass (`backfill --check-images`);
/// the asset backfill leaves it [`ImageStatus::Unknown`], which the contract
/// defines as "not checked, load optimistically".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum ImageStatus {
    Unknown,
    Ok,
    Dead,
}

impl ImageStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Ok => "ok",
            Self::Dead => "dead",
        }
    }
}

/// Activity event kinds. The API serves [`EventKind::PUBLIC`]; the rest are
/// stored so the classifier (ALG-622) needs no migration for them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    Mint,
    Transfer,
    Sale,
    Burn,
    Stake,
    Unstake,
    Other,
}

impl EventKind {
    pub const PUBLIC: [EventKind; 4] = [
        EventKind::Mint,
        EventKind::Transfer,
        EventKind::Sale,
        EventKind::Burn,
    ];

    /// The public kinds as bindable text — one definition for every query
    /// that filters on them (`kind = ANY($n::text[])`), so no statement spells
    /// the list out a second time.
    pub fn public_strings() -> Vec<String> {
        Self::PUBLIC
            .iter()
            .map(|k| k.as_str().to_string())
            .collect()
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Mint => "mint",
            Self::Transfer => "transfer",
            Self::Sale => "sale",
            Self::Burn => "burn",
            Self::Stake => "stake",
            Self::Unstake => "unstake",
            Self::Other => "other",
        }
    }
}

/// Declares a raffles enum (PIG-78): the program's `u8` kinds and states by
/// their own snake_case names (raffles-program, account model, section 5),
/// as `raffles`' `text + CHECK` columns and `raffle_events.data` spell them.
/// The bytes stay in `indexer-raffles`, which maps them; a byte it has no
/// name for never reaches here.
macro_rules! raffle_enum {
    (
        $(#[$meta:meta])*
        pub enum $name:ident { $( $(#[$variant_meta:meta])* $variant:ident => $text:literal ),* $(,)? }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, sqlx::Type)]
        #[sqlx(type_name = "text", rename_all = "snake_case")]
        #[serde(rename_all = "snake_case")]
        pub enum $name {
            $( $(#[$variant_meta])* $variant, )*
        }

        impl $name {
            pub const ALL: &'static [$name] = &[$($name::$variant),*];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $( $name::$variant => $text, )*
                }
            }
        }
    };
}

raffle_enum! {
    /// `Raffle.state`. "Ended" is no state: see
    /// [`crate::raffles::phase`].
    pub enum RaffleState {
        Active => "active",
        Drawing => "drawing",
        Drawn => "drawn",
        Settled => "settled",
        Cancelled => "cancelled",
    }
}

impl RaffleState {
    /// Where the state is on the program's state machine, which only ever
    /// moves forward: the fold keeps the later of two. Settled and Cancelled
    /// are both terminal, and no raffle reaches both. The migration's
    /// `raffle_state_rank` is the same function.
    pub const fn rank(self) -> u8 {
        match self {
            RaffleState::Active => 0,
            RaffleState::Drawing => 1,
            RaffleState::Drawn => 2,
            RaffleState::Settled | RaffleState::Cancelled => 3,
        }
    }
}

raffle_enum! {
    /// `Raffle.escrow_kind`: how a raffle holds its prize.
    pub enum EscrowKind {
        Token => "token",
        Core => "core",
    }
}

raffle_enum! {
    /// `PrizeEntry.kind`: what an allowlist entry admits as a prize.
    pub enum PrizeKind {
        Collection => "collection",
        Mint => "mint",
        CoreCollection => "core_collection",
    }
}

raffle_enum! {
    /// `MembershipRule.kind`: what a rule recognises as a Piggy.
    pub enum RuleKind {
        TmCreator => "tm_creator",
        CoreCollection => "core_collection",
    }
}

raffle_enum! {
    /// `Raffle.cancel_reason` of a cancelled raffle. The program's
    /// `NotCancelled` is no reason, and no `RaffleCancelled` carries it.
    pub enum CancelReason {
        PrizeDefect => "prize_defect",
        RulesDefect => "rules_defect",
        EntriesCompromised => "entries_compromised",
        /// The break-glass cancel: the randomness never arrived.
        DrawStuck => "draw_stuck",
        Other => "other",
    }
}
