//! The projection's way in (PIG-78): a transaction's events, as the decoder
//! reads them, mapped to what `indexer_data_model::raffles` stores and
//! folds, and written.
//!
//! The mapping is the one place the two models meet: addresses become
//! base58, byte arrays stay bytes, the program's `u8` kinds become their
//! names, and a label or a symbol becomes its text. The program reads no
//! text, so a title, a description or a rules URI can hold a U+0000, which
//! Postgres can't store: it becomes U+FFFD, so the raffle is kept, and the
//! rules hash still pins the document. **What it can't map it
//! skips, logs and reports, like the decoder**: a kind, state or reason this
//! release has no name for (a later release added it), or a value the schema
//! can't hold. Leaving the event out keeps its index free, so the release
//! that can read it fills it in later, and the rebuild that follows places
//! it.
//!
//! No SQL here: [`record`] hands the events to `indexer_data_model`, which
//! writes them in one Postgres transaction.

use chrono::{DateTime, Utc};
use indexer_data_model::raffles::{self as store, event as stored, LoggedEvent};
use indexer_data_model::types as kinds;
use indexer_data_model::PgPool;
use indexer_ingest::TransactionUpdate;
use serde_json::{Map, Value};

use crate::decoder::{Decoded, DecodedEvent, Decoder, SkipReason};
use crate::events::{self, Event};
use crate::model::{
    padded_text, CancelReason, EscrowKind, MembershipRule, PrizeKind, RaffleState, RuleKind,
};
use crate::pubkey::Pubkey;

/// An event the decoder read and the projection can't take.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unprojectable {
    pub index: u32,
    pub name: &'static str,
    pub reason: String,
}

/// What [`record`] did with a transaction.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Projected {
    pub recorded: store::Recorded,
    /// Invocations of the program the decoder couldn't read.
    pub skipped: usize,
    /// Events it read that the projection can't take.
    pub unprojectable: Vec<Unprojectable>,
}

/// What [`settle`] did with a transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settlement {
    pub settled: store::Settled,
    /// The events the log holds of the signature now
    /// (`store::Settlement::held`).
    pub held: usize,
    /// Invocations of the program the decoder couldn't read.
    pub skipped: usize,
    /// Events it read that the projection can't take.
    pub unprojectable: Vec<Unprojectable>,
}

#[derive(Debug, thiserror::Error)]
pub enum ProjectError {
    #[error("{signature}: slot {slot} does not fit a bigint")]
    Slot { signature: String, slot: u64 },
    #[error("{signature}: it has events to store and no block time")]
    Untimed { signature: String },
    #[error(
        "{signature}: an instruction of the program carries an event's bytes and is not read as \
         an event, so the reading does not say how many it emitted"
    )]
    Miscounted { signature: String },
    #[error(transparent)]
    Record(#[from] store::RecordError),
}

/// Decodes `update` and writes its events. A failed transaction, or one with
/// none of the program's events, writes nothing.
///
/// `block_time` is the caller's to resolve: the payload's own `blockTime`
/// where it has one (`indexer_ingest::decode::block_time`), `getBlockTime`
/// otherwise. `source` names the lane or job: `live`, `webhook`,
/// `reconcile`, `backfill` or `manual`.
pub async fn record(
    pool: &PgPool,
    decoder: &Decoder,
    update: &TransactionUpdate,
    block_time: DateTime<Utc>,
    source: &str,
) -> Result<Projected, ProjectError> {
    let decoded = decoder.decode(update);
    record_decoded(
        pool,
        &decoded,
        &update.signature,
        update.slot,
        block_time,
        source,
    )
    .await
}

/// [`record`], for a transaction its caller has already decoded: one that
/// has to look at the events before it can write them. The ingester does
/// (PIG-149): it asks for a block time only for a transaction the program
/// emitted something in, and the WebSocket's payload carries none.
pub async fn record_decoded(
    pool: &PgPool,
    decoded: &Decoded,
    signature: &str,
    slot: u64,
    block_time: DateTime<Utc>,
    source: &str,
) -> Result<Projected, ProjectError> {
    let slot = i64::try_from(slot).map_err(|_| ProjectError::Slot {
        signature: signature.to_owned(),
        slot,
    })?;
    let (transaction, unprojectable) = transaction(decoded, signature, slot, block_time, source);
    let recorded = store::record(pool, &transaction).await?;
    if let Some(index) = recorded.contradicted {
        log::warn!(
            "raffles: {signature}, event {index}: the log holds another event at this index, \
             or this signature at another slot; nothing written"
        );
    }
    Ok(Projected {
        recorded,
        skipped: decoded.skipped.len(),
        unprojectable,
    })
}

/// Writes a transaction as the finalized chain has it, over whatever the log
/// holds of its signature (PIG-120): [`record_decoded`] where the two agree,
/// and the stored events replaced where they do not
/// (`indexer_data_model::raffles::settle`).
///
/// For the signature sweep alone, and `decoded` must be a reading of the
/// whole transaction at `finalized`: its [`Decoded::emitted`] is taken as the
/// number of events there are, and a stored event past it is deleted. So the
/// caller first makes sure the payload is all there
/// (`indexer_ingest::decode::execution`); a failed transaction's `decoded` is
/// the empty one, which deletes what the log holds of it.
///
/// A reading in which the decoder met an event's bytes and could not take
/// them for an event ([`SkipReason::NotAnEvent`]) is
/// [`ProjectError::Miscounted`] and writes nothing. The program takes those
/// bytes only from itself, with its event authority signing, and fails any
/// other instruction that starts with them. So a transaction that succeeded
/// has none, and a reading that shows one is not the transaction's: an event
/// lost its accounts or its place on the way, and `emitted` is one short.
///
/// `block_time` is `None` where the caller has none. A reading with events to
/// store is then [`ProjectError::Untimed`] and writes nothing, never an
/// invented time; one with none carries no time and needs none.
pub async fn settle(
    pool: &PgPool,
    decoded: &Decoded,
    signature: &str,
    slot: u64,
    block_time: Option<DateTime<Utc>>,
    source: &str,
) -> Result<Settlement, ProjectError> {
    let slot = i64::try_from(slot).map_err(|_| ProjectError::Slot {
        signature: signature.to_owned(),
        slot,
    })?;
    if decoded
        .skipped
        .iter()
        .any(|skipped| skipped.reason == SkipReason::NotAnEvent)
    {
        return Err(ProjectError::Miscounted {
            signature: signature.to_owned(),
        });
    }
    let (transaction, unprojectable) = transaction(
        decoded,
        signature,
        slot,
        // Stored with an event and nowhere else, and there is none without
        // a time: see below.
        block_time.unwrap_or(DateTime::UNIX_EPOCH),
        source,
    );
    if block_time.is_none() && !transaction.events.is_empty() {
        return Err(ProjectError::Untimed {
            signature: signature.to_owned(),
        });
    }
    let finalized = store::Finalized {
        transaction,
        emitted: decoded.emitted,
    };
    let store::Settlement { settled, held } = store::settle(pool, &finalized).await?;
    Ok(Settlement {
        settled,
        held,
        skipped: decoded.skipped.len(),
        unprojectable,
    })
}

/// `decoded`'s events, as the log stores them, and the ones it can't take.
pub fn transaction(
    decoded: &Decoded,
    signature: &str,
    slot: i64,
    block_time: DateTime<Utc>,
    source: &str,
) -> (store::Transaction, Vec<Unprojectable>) {
    let mut events = Vec::with_capacity(decoded.events.len());
    let mut unprojectable = Vec::new();
    for decoded_event in &decoded.events {
        match logged(decoded, decoded_event) {
            Ok(event) => events.push(event),
            Err(reason) => {
                log::warn!(
                    "raffles: {signature}, event {} ({}): {reason}",
                    decoded_event.index,
                    decoded_event.event.name()
                );
                unprojectable.push(Unprojectable {
                    index: decoded_event.index,
                    name: decoded_event.event.name(),
                    reason,
                });
            }
        }
    }
    let transaction = store::Transaction {
        signature: signature.to_owned(),
        slot,
        block_time,
        source: source.to_owned(),
        events,
    };
    (transaction, unprojectable)
}

fn logged(decoded: &Decoded, decoded_event: &DecodedEvent) -> Result<LoggedEvent, String> {
    let event = event(&decoded_event.event)?;
    event.validate().map_err(|e| e.to_string())?;
    let instruction = decoded.instruction_of(decoded_event);
    let accounts = instruction.map(|instruction| {
        let named: Map<String, Value> = instruction
            .accounts
            .named
            .iter()
            .map(|(name, address)| {
                let address = address.map_or(Value::Null, |a| Value::String(a.to_string()));
                ((*name).to_owned(), address)
            })
            .collect();
        Value::Object(named)
    });
    Ok(LoggedEvent {
        index: decoded_event.index,
        instruction: instruction.map(|i| i.instruction.name().to_owned()),
        accounts,
        event,
    })
}

/// The event as the log stores it, or why it can't be.
pub fn event(event: &Event) -> Result<stored::Event, String> {
    Ok(match event {
        Event::ConfigInitialized(e) => stored::Event::ConfigInitialized(config(
            &e.authority,
            e.paused,
            &e.membership_rules,
            [e.entry_cap, e.full_gang_bonus],
            [e.min_duration, e.max_duration],
        )?),
        Event::ConfigUpdated(e) => stored::Event::ConfigUpdated(config(
            &e.authority,
            e.paused,
            &e.membership_rules,
            [e.entry_cap, e.full_gang_bonus],
            [e.min_duration, e.max_duration],
        )?),
        Event::AuthorityProposed(e) => {
            stored::Event::AuthorityProposed(stored::AuthorityProposed {
                authority: key(&e.authority),
                pending_authority: key(&e.pending_authority),
            })
        }
        Event::AuthorityAccepted(e) => {
            stored::Event::AuthorityAccepted(stored::AuthorityAccepted {
                old_authority: key(&e.old_authority),
                new_authority: key(&e.new_authority),
            })
        }
        Event::CreatorAdded(e) => stored::Event::CreatorAdded(stored::CreatorAdded {
            wallet: key(&e.wallet),
            label: padded_text(&e.label).map(str::to_owned),
        }),
        Event::CreatorRemoved(e) => stored::Event::CreatorRemoved(stored::CreatorRemoved {
            wallet: key(&e.wallet),
        }),
        Event::PrizeAllowlisted(e) => stored::Event::PrizeAllowlisted(stored::PrizeEntry {
            kind: prize_kind(e.kind)?,
            address: key(&e.address),
        }),
        Event::PrizeDelisted(e) => stored::Event::PrizeDelisted(stored::PrizeEntry {
            kind: prize_kind(e.kind)?,
            address: key(&e.address),
        }),
        Event::RaffleCreated(e) => stored::Event::RaffleCreated(created(e)?),
        Event::EntriesClaimed(e) => stored::Event::EntriesClaimed(stored::EntriesClaimed {
            raffle: key(&e.raffle),
            wallet: key(&e.wallet),
            range: stored::EntryRange {
                start: e.range.start,
                count: e.range.count,
            },
            bonus_entries: e.bonus_entries,
            entries_claimed: e.entries_claimed,
            collections_seen: e.collections_seen,
            bonus_awarded: e.bonus_awarded,
            total_entries: e.total_entries,
            nfts: keys(&e.nfts),
        }),
        Event::DrawRequested(e) => stored::Event::DrawRequested(stored::DrawRequested {
            raffle: key(&e.raffle),
            total_entries: e.total_entries,
            draw_requested_at: e.draw_requested_at,
            vrf_requests: e.vrf_requests,
            vrf_requested_slot: e.vrf_requested_slot,
            vrf_seed: e.vrf_seed.to_vec(),
            vrf_request: key(&e.vrf_request),
        }),
        Event::WinnerDrawn(e) => stored::Event::WinnerDrawn(stored::WinnerDrawn {
            raffle: key(&e.raffle),
            winner: key(&e.winner),
            winner_index: e.winner_index,
            total_entries: e.total_entries,
            drawn_at: e.drawn_at,
            vrf_request: key(&e.vrf_request),
            vrf_randomness: e.vrf_randomness.to_vec(),
        }),
        Event::PrizeClaimed(e) => stored::Event::PrizeClaimed(stored::PrizeClaimed {
            raffle: key(&e.raffle),
            winner: key(&e.winner),
            prize_mint: key(&e.prize_mint),
            amount: e.amount,
        }),
        Event::PrizeReclaimed(e) => stored::Event::PrizeReclaimed(stored::PrizeReclaimed {
            raffle: key(&e.raffle),
            creator: key(&e.creator),
            caller: key(&e.caller),
            state: state(e.state)?,
            prize_mint: key(&e.prize_mint),
            amount: e.amount,
        }),
        Event::RaffleCancelled(e) => stored::Event::RaffleCancelled(stored::RaffleCancelled {
            raffle: key(&e.raffle),
            authority: key(&e.authority),
            cancel_reason: cancel_reason(e.cancel_reason)?,
        }),
        Event::EntryAccountsClosed(e) => {
            stored::Event::EntryAccountsClosed(stored::EntryAccountsClosed {
                raffle: key(&e.raffle),
                open_entry_accounts: e.open_entry_accounts,
                wallets: keys(&e.wallets),
                nfts: keys(&e.nfts),
            })
        }
        Event::RaffleClosed(e) => stored::Event::RaffleClosed(stored::RaffleClosed {
            raffle: key(&e.raffle),
            creator: key(&e.creator),
        }),
    })
}

fn created(e: &events::RaffleCreated) -> Result<stored::RaffleCreated, String> {
    Ok(stored::RaffleCreated {
        raffle: key(&e.raffle),
        creator: key(&e.creator),
        nonce: e.nonce,
        created_by_authority: e.created_by_authority,
        escrow_kind: escrow_kind(e.escrow_kind)?,
        prize_mint: key(&e.prize_mint),
        prize_amount: e.prize_amount,
        allowlist_kind: prize_kind(e.allowlist_kind)?,
        allowlist_address: key(&e.allowlist_address),
        start_ts: e.start_ts,
        end_ts: e.end_ts,
        draw_fee_lamports: e.draw_fee_lamports,
        membership_rules: rules(&e.membership_rules)?,
        entry_cap: e.entry_cap,
        full_gang_bonus: e.full_gang_bonus,
        min_duration: e.min_duration,
        max_duration: e.max_duration,
        rules_hash: e.rules_hash.to_vec(),
        rules_uri: storable(&e.rules_uri),
        title: storable(&e.title),
        description: storable(&e.description),
    })
}

/// Free text as Postgres can store it: each U+0000 as U+FFFD.
fn storable(text: &str) -> String {
    text.replace('\0', "\u{FFFD}")
}

fn config(
    authority: &Pubkey,
    paused: bool,
    membership_rules: &[MembershipRule; 3],
    [entry_cap, full_gang_bonus]: [u8; 2],
    [min_duration, max_duration]: [u32; 2],
) -> Result<stored::ConfigSettings, String> {
    Ok(stored::ConfigSettings {
        authority: key(authority),
        paused,
        membership_rules: rules(membership_rules)?,
        entry_cap,
        full_gang_bonus,
        min_duration,
        max_duration,
    })
}

fn rules(rules: &[MembershipRule; 3]) -> Result<[stored::MembershipRule; 3], String> {
    let [a, b, c] = rules;
    Ok([rule(a)?, rule(b)?, rule(c)?])
}

fn rule(rule: &MembershipRule) -> Result<stored::MembershipRule, String> {
    let kind = match rule.kind {
        RuleKind::TmCreator => kinds::RuleKind::TmCreator,
        RuleKind::CoreCollection => kinds::RuleKind::CoreCollection,
        RuleKind::Unknown(byte) => return Err(unnamed("membership rule kind", byte)),
    };
    Ok(stored::MembershipRule {
        kind,
        address: key(&rule.address),
        update_authority: key(&rule.update_authority),
        symbol: padded_text(&rule.symbol).map(str::to_owned),
    })
}

fn prize_kind(kind: PrizeKind) -> Result<kinds::PrizeKind, String> {
    match kind {
        PrizeKind::Collection => Ok(kinds::PrizeKind::Collection),
        PrizeKind::Mint => Ok(kinds::PrizeKind::Mint),
        PrizeKind::CoreCollection => Ok(kinds::PrizeKind::CoreCollection),
        PrizeKind::Unknown(byte) => Err(unnamed("prize kind", byte)),
    }
}

fn escrow_kind(kind: EscrowKind) -> Result<kinds::EscrowKind, String> {
    match kind {
        EscrowKind::Token => Ok(kinds::EscrowKind::Token),
        EscrowKind::Core => Ok(kinds::EscrowKind::Core),
        EscrowKind::Unknown(byte) => Err(unnamed("escrow kind", byte)),
    }
}

fn state(state: RaffleState) -> Result<kinds::RaffleState, String> {
    match state {
        RaffleState::Active => Ok(kinds::RaffleState::Active),
        RaffleState::Drawing => Ok(kinds::RaffleState::Drawing),
        RaffleState::Drawn => Ok(kinds::RaffleState::Drawn),
        RaffleState::Settled => Ok(kinds::RaffleState::Settled),
        RaffleState::Cancelled => Ok(kinds::RaffleState::Cancelled),
        RaffleState::Unknown(byte) => Err(unnamed("raffle state", byte)),
    }
}

fn cancel_reason(reason: CancelReason) -> Result<kinds::CancelReason, String> {
    match reason {
        CancelReason::PrizeDefect => Ok(kinds::CancelReason::PrizeDefect),
        CancelReason::RulesDefect => Ok(kinds::CancelReason::RulesDefect),
        CancelReason::EntriesCompromised => Ok(kinds::CancelReason::EntriesCompromised),
        CancelReason::DrawStuck => Ok(kinds::CancelReason::DrawStuck),
        CancelReason::Other => Ok(kinds::CancelReason::Other),
        CancelReason::NotCancelled => Err("a cancel without a reason".into()),
        CancelReason::Unknown(byte) => Err(unnamed("cancel reason", byte)),
    }
}

fn unnamed(what: &str, byte: u8) -> String {
    format!("{what} {byte}, which this release has no name for")
}

fn key(pubkey: &Pubkey) -> String {
    pubkey.to_string()
}

fn keys(pubkeys: &[Pubkey]) -> Vec<String> {
    pubkeys.iter().map(Pubkey::to_string).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{PrizeAllowlisted, RaffleCancelled};
    use crate::model::EntryRange;

    fn pubkey(seed: u8) -> Pubkey {
        Pubkey::new([seed; 32])
    }

    fn rule(kind: u8) -> MembershipRule {
        MembershipRule {
            kind: RuleKind::from(kind),
            address: pubkey(1),
            update_authority: pubkey(2),
            symbol: *b"PSG\0\0\0\0\0\0\0",
        }
    }

    #[test]
    fn a_byte_the_release_has_no_name_for_keeps_the_event_out() {
        let allowlisted = Event::PrizeAllowlisted(PrizeAllowlisted {
            kind: PrizeKind::Unknown(3),
            address: pubkey(1),
        });
        assert_eq!(
            event(&allowlisted).unwrap_err(),
            "prize kind 3, which this release has no name for"
        );

        let cancelled = |reason| {
            Event::RaffleCancelled(RaffleCancelled {
                raffle: pubkey(1),
                authority: pubkey(2),
                cancel_reason: reason,
            })
        };
        assert!(event(&cancelled(CancelReason::Unknown(9))).is_err());
        assert!(event(&cancelled(CancelReason::NotCancelled)).is_err());
        let stored::Event::RaffleCancelled(read) =
            event(&cancelled(CancelReason::DrawStuck)).unwrap()
        else {
            panic!("a cancel");
        };
        assert_eq!(read.cancel_reason, kinds::CancelReason::DrawStuck);

        assert!(rules(&[rule(0), rule(1), rule(2)]).is_err());
    }

    #[test]
    fn text_loses_its_padding_and_bytes_that_are_not_text_have_none() {
        let read = super::rule(&rule(0)).unwrap();
        assert_eq!(read.symbol.as_deref(), Some("PSG"));
        assert_eq!(read.address, pubkey(1).to_string());
        let mut broken = rule(0);
        broken.symbol = *b"P\0G\0\0\0\0\0\0\0";
        assert_eq!(super::rule(&broken).unwrap().symbol, None);
    }

    #[test]
    fn a_nul_in_free_text_becomes_a_replacement_character() {
        assert_eq!(storable("a\0b\0"), "a\u{FFFD}b\u{FFFD}");
        assert_eq!(storable("Piggy ✨"), "Piggy ✨");
        assert_eq!(storable(""), "");
    }

    #[test]
    fn a_claim_keeps_its_range_and_its_nfts_in_order() {
        let claim = Event::EntriesClaimed(events::EntriesClaimed {
            raffle: pubkey(1),
            wallet: pubkey(2),
            range: EntryRange { start: 4, count: 3 },
            bonus_entries: 2,
            entries_claimed: 1,
            collections_seen: 0b111,
            bonus_awarded: true,
            total_entries: 7,
            nfts: vec![pubkey(5), pubkey(4)],
        });
        let stored::Event::EntriesClaimed(read) = event(&claim).unwrap() else {
            panic!("a claim");
        };
        assert_eq!((read.range.start, read.range.count), (4, 3));
        assert_eq!(read.nfts, [pubkey(5).to_string(), pubkey(4).to_string()]);
    }
}
