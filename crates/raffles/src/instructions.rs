//! The program's instructions, typed: each one's arguments, and its accounts
//! by the IDL's names.

use crate::model::{
    idl_struct, CancelReason, ConfigSettings, ConfigUpdate, FromValue, ModelError, PrizeKind,
    RaffleTerms,
};
use crate::pubkey::Pubkey;
use crate::value::Value;

macro_rules! instructions {
    (
        $(
            $(#[$meta:meta])*
            $variant:ident = $idl_name:literal { $( $(#[$field_meta:meta])* $field:ident : $ty:ty ),* $(,)? }
        ),* $(,)?
    ) => {
        $(
            idl_struct! {
                $(#[$meta])*
                pub struct $variant { $( $(#[$field_meta])* $field: $ty ),* }
            }
        )*

        /// An instruction of the program, with its arguments.
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub enum Instruction {
            $( $variant($variant), )*
        }

        impl Instruction {
            /// Every instruction the typed model knows, by its IDL name.
            pub const NAMES: &'static [&'static str] = &[$($idl_name),*];

            /// The instruction's IDL name.
            pub fn name(&self) -> &'static str {
                match self {
                    $( Instruction::$variant(_) => $idl_name, )*
                }
            }

            /// The instruction the IDL calls `name`, from its arguments:
            /// `None` for a name the typed model doesn't know.
            pub(crate) fn from_idl(name: &str, args: Value) -> Option<Result<Self, ModelError>> {
                match name {
                    $( $idl_name => Some($variant::from_value(args).map(Instruction::$variant)), )*
                    _ => None,
                }
            }

            /// The arguments of the instruction the IDL calls `name`, as the
            /// typed model has them.
            #[cfg(test)]
            pub(crate) fn fields(name: &str) -> Option<&'static [&'static str]> {
                match name {
                    $( $idl_name => Some($variant::FIELDS), )*
                    _ => None,
                }
            }
        }
    };
}

instructions! {
    /// Creates the program's config. Only the upgrade authority can.
    InitConfig = "init_config" { settings: ConfigSettings },
    /// Changes the settings `update` names, the pause flag among them.
    UpdateConfig = "update_config" { update: ConfigUpdate },
    /// Proposes a new authority; the zero address withdraws the proposal.
    SetAuthority = "set_authority" { new_authority: Pubkey },
    /// The proposed authority accepts, by signing.
    AcceptAuthority = "accept_authority" {},
    /// Adds a wallet to the creator registry.
    CreatorAdd = "creator_add" {
        wallet: Pubkey,
        /// UTF-8 padded with zero bytes ([`crate::padded_text`]).
        label: [u8; 32],
    },
    /// Removes a wallet from the creator registry.
    CreatorRemove = "creator_remove" { wallet: Pubkey },
    /// Adds an entry to the prize allowlist.
    AllowlistAdd = "allowlist_add" { kind: PrizeKind, address: Pubkey },
    /// Removes an entry from the prize allowlist.
    AllowlistRemove = "allowlist_remove" { kind: PrizeKind, address: Pubkey },
    /// Creates a raffle of a token prize.
    CreateRaffle = "create_raffle" { nonce: u64, prize_amount: u64, terms: RaffleTerms },
    /// Creates a raffle of a Metaplex Core asset.
    CreateCoreRaffle = "create_core_raffle" { nonce: u64, terms: RaffleTerms },
    /// Enters a batch of the signer's NFTs. The NFTs' accounts follow the
    /// named ones.
    ClaimEntries = "claim_entries" {
        /// For each NFT, the raffle's membership rule it is claimed under.
        rule_indexes: Vec<u8>,
    },
    /// Requests the draw's randomness, the first time or again.
    RequestDraw = "request_draw" {
        /// The slot whose hash the request's seed mixes in; not the slot it
        /// ran in.
        slot: u64,
    },
    /// Records the winner from the VRF provider's answer.
    FulfillDraw = "fulfill_draw" {},
    /// Pays a token prize to the winner.
    ClaimPrize = "claim_prize" {},
    /// Gives a Core prize to the winner.
    ClaimCorePrize = "claim_core_prize" {},
    /// Returns a token prize to its creator.
    ReclaimPrize = "reclaim_prize" {},
    /// Returns a Core prize to its creator.
    ReclaimCorePrize = "reclaim_core_prize" {},
    /// Cancels a raffle. `DrawStuck` is the break-glass cancel.
    CancelRaffle = "cancel_raffle" { reason: CancelReason },
    /// Closes a batch of a raffle's entry accounts, which follow the named
    /// ones.
    CloseEntryAccounts = "close_entry_accounts" {},
    /// Closes a raffle of a token prize, with its escrow and vault.
    CloseRaffle = "close_raffle" {},
    /// Closes a raffle of a Core prize, with its vault.
    CloseCoreRaffle = "close_core_raffle" {},
}

/// An instruction's accounts: the ones the IDL names, by name, and whatever
/// followed them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstructionAccounts {
    /// The IDL's accounts in its order. An optional account the caller left
    /// out is `None`: Anchor takes the program's own address in its place, or
    /// nothing at the end of the list.
    pub named: Vec<(&'static str, Option<Pubkey>)>,
    /// The accounts after the named ones: a claim's NFTs, a close's entry
    /// accounts, what a Core transfer needs besides.
    pub remaining: Vec<Pubkey>,
}

impl InstructionAccounts {
    /// The account the IDL calls `name`: `None` when an optional account was
    /// left out, or when this instruction has no account of that name.
    pub fn get(&self, name: &str) -> Option<Pubkey> {
        self.named
            .iter()
            .find(|(named, _)| *named == name)
            .and_then(|(_, address)| *address)
    }
}
