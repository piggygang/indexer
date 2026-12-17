//! The PiggyGang Raffles program, read from its transactions (PIG-119):
//! typed instructions and events, and the program's addresses.
//!
//! Everything this crate knows about the program's bytes it learns from the
//! IDL of the release `Cargo.toml` pins (`raffles-client`, IDL only), read
//! at run time by [`idl::Idl`] and decoded by a Borsh reader that follows
//! it. The typed model ([`Instruction`], [`Event`]) is held to that IDL by
//! the conformance tests, field by field; a release that changes the
//! interface fails them until the model follows.
//!
//! The decoder takes a transaction as `indexer_ingest::decode::invocations`
//! hands it over and never opens the payload. The program's address comes
//! from `config/<cluster>/raffles.toml` (`indexer_data_model::raffles_program`)
//! and nowhere else. No SQL lives here: [`projection`] (PIG-78) maps the
//! decoded events to what `indexer-data-model` stores, and that crate
//! writes them.

#[cfg(test)]
mod conformance;
mod decoder;
pub mod events;
pub mod idl;
pub mod instructions;
mod model;
pub mod pda;
pub mod projection;
mod pubkey;
mod value;

pub use decoder::{
    Decoded, DecodedEvent, DecodedInstruction, Decoder, Position, SkipReason, Skipped,
};
pub use events::Event;
pub use instructions::{Instruction, InstructionAccounts};
pub use model::{
    padded_text, CancelReason, ConfigSettings, ConfigUpdate, EntryRange, EscrowKind,
    MembershipRule, ModelError, PrizeKind, RaffleState, RaffleTerms, RuleKind,
};
pub use pubkey::{ParsePubkeyError, Pubkey};
