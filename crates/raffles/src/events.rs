//! The program's events, typed: one per successful instruction, emitted
//! through a self-CPI (`emit_cpi!`) so that no log truncation can lose one.
//!
//! The kinds the IDL shows as `u8` are typed ([`PrizeKind`], [`EscrowKind`],
//! [`RaffleState`], [`CancelReason`]). Everything else is the IDL's field,
//! by the IDL's name.

use crate::model::{
    idl_struct, CancelReason, EntryRange, EscrowKind, FromValue, MembershipRule, ModelError,
    PrizeKind, RaffleState,
};
use crate::pubkey::Pubkey;
use crate::value::Value;

idl_struct! {
    /// `init_config` ran: the program's settings from now on.
    pub struct ConfigInitialized {
        authority: Pubkey,
        paused: bool,
        membership_rules: [MembershipRule; 3],
        entry_cap: u8,
        full_gang_bonus: u8,
        min_duration: u32,
        max_duration: u32,
    }
}

idl_struct! {
    /// `update_config` ran: the settings as they are after it, whole, the
    /// ones it left alone included. A pause is one of these.
    pub struct ConfigUpdated {
        authority: Pubkey,
        paused: bool,
        membership_rules: [MembershipRule; 3],
        entry_cap: u8,
        full_gang_bonus: u8,
        min_duration: u32,
        max_duration: u32,
    }
}

idl_struct! {
    /// `set_authority` proposed a new authority, which has yet to accept.
    pub struct AuthorityProposed {
        authority: Pubkey,
        pending_authority: Pubkey,
    }
}

idl_struct! {
    /// `accept_authority`: `new_authority` signed, and is the authority from
    /// here on.
    pub struct AuthorityAccepted {
        old_authority: Pubkey,
        new_authority: Pubkey,
    }
}

idl_struct! {
    /// `creator_add`: `wallet` may create raffles.
    pub struct CreatorAdded {
        wallet: Pubkey,
        /// Whose wallet it is: UTF-8 padded with zero bytes
        /// ([`crate::padded_text`]).
        label: [u8; 32],
    }
}

idl_struct! {
    /// `creator_remove`: `wallet` may no longer create raffles.
    pub struct CreatorRemoved {
        wallet: Pubkey,
    }
}

idl_struct! {
    /// `allowlist_add`: prizes of this kind and address are admitted.
    pub struct PrizeAllowlisted {
        kind: PrizeKind,
        address: Pubkey,
    }
}

idl_struct! {
    /// `allowlist_remove`: prizes of this kind and address no longer are.
    pub struct PrizeDelisted {
        kind: PrizeKind,
        address: Pubkey,
    }
}

idl_struct! {
    /// `create_raffle` or `create_core_raffle`: a raffle, its prize in
    /// escrow, and the configuration it keeps for its life.
    pub struct RaffleCreated {
        raffle: Pubkey,
        creator: Pubkey,
        nonce: u64,
        /// The creator signed as the config's authority, which needs no
        /// creator entry.
        created_by_authority: bool,
        escrow_kind: EscrowKind,
        /// The prize's mint, or its Core asset.
        prize_mint: Pubkey,
        /// Base units put up; 1 for a Core asset.
        prize_amount: u64,
        /// The kind of the allowlist entry that admitted the prize.
        allowlist_kind: PrizeKind,
        /// That entry's address: the collection, or the mint itself.
        allowlist_address: Pubkey,
        start_ts: i64,
        end_ts: i64,
        draw_fee_lamports: u64,
        membership_rules: [MembershipRule; 3],
        entry_cap: u8,
        full_gang_bonus: u8,
        min_duration: u32,
        max_duration: u32,
        rules_hash: [u8; 32],
        rules_uri: String,
        title: String,
        /// Free text, which the raffle account doesn't keep: this event and
        /// the instruction are the only places it is on-chain.
        description: String,
    }
}

idl_struct! {
    /// `claim_entries`: a wallet entered NFTs.
    pub struct EntriesClaimed {
        raffle: Pubkey,
        wallet: Pubkey,
        /// The entries the claim added, the bonus included. A count of zero
        /// added none: a claim that completed the set at the cap, in a raffle
        /// whose bonus is zero.
        range: EntryRange,
        /// How many of the range's entries are the Full Gang bonus.
        bonus_entries: u8,
        entries_claimed: u8,
        collections_seen: u8,
        bonus_awarded: bool,
        total_entries: u32,
        /// The NFTs entered, in the claim's order: a Token Metadata mint or a
        /// Core asset each, and a new entry receipt each.
        nfts: Vec<Pubkey>,
    }
}

idl_struct! {
    /// `request_draw`: randomness requested, the first time or again.
    pub struct DrawRequested {
        raffle: Pubkey,
        /// The entries the draw picks from: final from the first request.
        total_entries: u32,
        /// The first request's time, the same in every later one.
        draw_requested_at: i64,
        /// Requests so far, this one included.
        vrf_requests: u32,
        /// The slot this request ran in, which the retry timeout counts
        /// from: not the instruction's `slot`, whose hash the seed mixes in.
        vrf_requested_slot: u64,
        vrf_seed: [u8; 32],
        /// The VRF provider's request account for `vrf_seed`.
        vrf_request: Pubkey,
    }
}

idl_struct! {
    /// `fulfill_draw`: the winner.
    pub struct WinnerDrawn {
        raffle: Pubkey,
        winner: Pubkey,
        winner_index: u32,
        total_entries: u32,
        drawn_at: i64,
        /// The request account the randomness was read from.
        vrf_request: Pubkey,
        vrf_randomness: [u8; 64],
    }
}

idl_struct! {
    /// `claim_prize` or `claim_core_prize`: the winner took the prize.
    pub struct PrizeClaimed {
        raffle: Pubkey,
        winner: Pubkey,
        prize_mint: Pubkey,
        /// Base units paid out, all the escrow held; 1 for a Core asset.
        amount: u64,
    }
}

idl_struct! {
    /// `reclaim_prize` or `reclaim_core_prize`: the prize went back to its
    /// creator. Only this tells a reclaim from a claim: the raffle account
    /// keeps its winner either way.
    pub struct PrizeReclaimed {
        raffle: Pubkey,
        creator: Pubkey,
        /// Signed the instruction, which anyone may.
        caller: Pubkey,
        /// Settled, or Cancelled for a cancelled raffle's prize: the reclaim
        /// leaves that state alone.
        state: RaffleState,
        prize_mint: Pubkey,
        /// Base units returned, all the escrow held; 1 for a Core asset.
        amount: u64,
    }
}

idl_struct! {
    /// `cancel_raffle`. A `DrawStuck` reason is the break-glass cancel.
    pub struct RaffleCancelled {
        raffle: Pubkey,
        authority: Pubkey,
        cancel_reason: CancelReason,
    }
}

idl_struct! {
    /// `close_entry_accounts`: entry positions and receipts closed, their
    /// rent refunded.
    pub struct EntryAccountsClosed {
        raffle: Pubkey,
        /// What is left open after this close.
        open_entry_accounts: u32,
        /// The wallets whose position was closed.
        wallets: Vec<Pubkey>,
        /// The NFTs whose receipt was closed.
        nfts: Vec<Pubkey>,
    }
}

idl_struct! {
    /// `close_raffle` or `close_core_raffle`: the raffle account is gone,
    /// and its address free for another raffle of the same creator and
    /// nonce.
    pub struct RaffleClosed {
        raffle: Pubkey,
        /// Where the rent and the rest of the draw fee went.
        creator: Pubkey,
    }
}

macro_rules! events {
    ($($name:ident),* $(,)?) => {
        /// An event of the program.
        // `RaffleCreated` is twice the size of the next event. A transaction
        // has a handful of events, and boxing that one would keep its
        // readers from destructuring it.
        #[allow(clippy::large_enum_variant)]
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub enum Event {
            $( $name($name), )*
        }

        impl Event {
            /// Every event the typed model knows, by its IDL name.
            pub const NAMES: &'static [&'static str] = &[$(stringify!($name)),*];

            /// The event's IDL name.
            pub fn name(&self) -> &'static str {
                match self {
                    $( Event::$name(_) => stringify!($name), )*
                }
            }

            /// The event the IDL calls `name`, from its fields: `None` for a
            /// name the typed model doesn't know.
            pub(crate) fn from_idl(name: &str, value: Value) -> Option<Result<Self, ModelError>> {
                match name {
                    $( stringify!($name) => Some($name::from_value(value).map(Event::$name)), )*
                    _ => None,
                }
            }

            /// The fields of the event the IDL calls `name`, as the typed
            /// model has them.
            #[cfg(test)]
            pub(crate) fn fields(name: &str) -> Option<&'static [&'static str]> {
                match name {
                    $( stringify!($name) => Some($name::FIELDS), )*
                    _ => None,
                }
            }
        }
    };
}

events! {
    ConfigInitialized,
    ConfigUpdated,
    AuthorityProposed,
    AuthorityAccepted,
    CreatorAdded,
    CreatorRemoved,
    PrizeAllowlisted,
    PrizeDelisted,
    RaffleCreated,
    EntriesClaimed,
    DrawRequested,
    WinnerDrawn,
    PrizeClaimed,
    PrizeReclaimed,
    RaffleCancelled,
    EntryAccountsClosed,
    RaffleClosed,
}

impl Event {
    /// The raffle the event is about: `None` for the program's settings,
    /// its authority and its registries.
    pub fn raffle(&self) -> Option<Pubkey> {
        match self {
            Event::ConfigInitialized(_)
            | Event::ConfigUpdated(_)
            | Event::AuthorityProposed(_)
            | Event::AuthorityAccepted(_)
            | Event::CreatorAdded(_)
            | Event::CreatorRemoved(_)
            | Event::PrizeAllowlisted(_)
            | Event::PrizeDelisted(_) => None,
            Event::RaffleCreated(e) => Some(e.raffle),
            Event::EntriesClaimed(e) => Some(e.raffle),
            Event::DrawRequested(e) => Some(e.raffle),
            Event::WinnerDrawn(e) => Some(e.raffle),
            Event::PrizeClaimed(e) => Some(e.raffle),
            Event::PrizeReclaimed(e) => Some(e.raffle),
            Event::RaffleCancelled(e) => Some(e.raffle),
            Event::EntryAccountsClosed(e) => Some(e.raffle),
            Event::RaffleClosed(e) => Some(e.raffle),
        }
    }
}
