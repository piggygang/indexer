//! A transaction's raffles instructions and events, decoded.
//!
//! The decoder reads what `indexer_ingest::decode::invocations` hands it,
//! the transaction's instructions at every depth, in the order they ran, and
//! never the payload itself (the containment rule). A failed transaction has
//! none: whatever it did was rolled back, its events included.
//!
//! **An event is the program's own when the program ran it.** The program
//! emits each event by invoking itself with the event's bytes and its event
//! authority as a signer, and Anchor fails such an invocation unless that
//! authority signed, which only the program can do for an address of its
//! own. So in a transaction that succeeded, every invocation of the program
//! that starts with the event tag is an event the program emitted, at
//! whatever depth: under a multisig's execute as well as at the top. The
//! decoder also checks that the first account is the event authority, and
//! that the invocation isn't a top-level one; neither can fail for a
//! transaction that succeeded.
//!
//! **What the decoder doesn't know it skips, logs and reports**, never
//! panicking: an instruction or event of a later release, or bytes that
//! aren't the layout their discriminator promises. Instruction arguments are
//! read as the program reads them, which ignores bytes after the last
//! argument; an event is the program's own output, so one byte too many
//! means the layout isn't the one this release describes.

use std::fmt;

use indexer_ingest::decode::{self, Invocation};
use indexer_ingest::TransactionUpdate;

use crate::events::Event;
use crate::idl::{Idl, IdlError, IdlInstruction, EVENT_TAG};
use crate::instructions::{Instruction, InstructionAccounts};
use crate::pda;
use crate::pubkey::Pubkey;
use crate::value::{read_fields, DecodeError, DecodeErrorKind};

/// Decodes the program's instructions and events from transactions.
#[derive(Debug, Clone)]
pub struct Decoder {
    idl: &'static Idl,
    program_id: Pubkey,
    /// Base58, as invocations name programs and accounts.
    program: String,
    event_authority: String,
}

/// Where in its transaction an instruction ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Position {
    /// The top-level instruction, by its index in the message.
    pub outer: u16,
    /// The inner instruction under it, by its index among that
    /// instruction's inner instructions; `None` for the top-level one.
    pub inner: Option<u16>,
}

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.inner {
            None => write!(f, "instruction {}", self.outer),
            Some(inner) => write!(f, "instruction {}.{inner}", self.outer),
        }
    }
}

/// An instruction of the program.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedInstruction {
    pub position: Position,
    /// 1 at the top level, more for a CPI. `None` where the payload doesn't
    /// say, which only old transactions do.
    pub stack_height: Option<u8>,
    pub instruction: Instruction,
    pub accounts: InstructionAccounts,
}

/// An event of the program.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedEvent {
    /// The event's place among the program's events in its transaction,
    /// from 0, those this release can't decode included, so that it stays
    /// the same when a later one decodes more. With the signature, the
    /// event's identity.
    pub index: u32,
    pub position: Position,
    pub event: Event,
    /// The instruction that emitted it, by its index in
    /// [`Decoded::instructions`]: `None` when that instruction couldn't be
    /// decoded.
    pub instruction: Option<usize>,
}

/// What the decoder found in a transaction.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Decoded {
    /// The program's instructions, in the order they ran.
    pub instructions: Vec<DecodedInstruction>,
    /// The program's events, in the order they were emitted.
    pub events: Vec<DecodedEvent>,
    /// What it couldn't decode. Each is logged as well.
    pub skipped: Vec<Skipped>,
    /// How many events the program emitted, those this release can't decode
    /// included: one more than the last [`DecodedEvent::index`] there could
    /// be. An index below it that [`Self::events`] lacks is an event this
    /// release can't read; none at or past it exists in this transaction.
    pub emitted: u32,
}

impl Decoded {
    /// Nothing of the program's: no instruction, no event, nothing skipped.
    pub fn is_empty(&self) -> bool {
        self.instructions.is_empty() && self.events.is_empty() && self.skipped.is_empty()
    }

    /// The instruction that emitted `event`.
    pub fn instruction_of(&self, event: &DecodedEvent) -> Option<&DecodedInstruction> {
        event.instruction.and_then(|i| self.instructions.get(i))
    }
}

/// An invocation of the program the decoder couldn't read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skipped {
    pub position: Position,
    pub reason: SkipReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SkipReason {
    /// No instruction of this release starts this way: the data's first
    /// bytes, at most eight.
    UnknownInstruction { discriminator: Vec<u8> },
    /// An event, of none this release knows: the eight bytes after the event
    /// tag, or as many as there are.
    UnknownEvent { discriminator: Vec<u8> },
    /// An instruction or event this release knows, whose bytes aren't its
    /// layout.
    Undecodable { name: String, error: String },
    /// Data that starts with the event tag, run as something other than an
    /// event: at the top level, or without the event authority.
    NotAnEvent,
}

impl fmt::Display for SkipReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SkipReason::UnknownInstruction { discriminator } => {
                write!(f, "unknown instruction {}", hex(discriminator))
            }
            SkipReason::UnknownEvent { discriminator } => {
                write!(f, "unknown event {}", hex(discriminator))
            }
            SkipReason::Undecodable { name, error } => write!(f, "undecodable {name}: {error}"),
            SkipReason::NotAnEvent => f.write_str("event data, not run as an event"),
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn prefix(data: &[u8]) -> Vec<u8> {
    data[..data.len().min(8)].to_vec()
}

impl Decoder {
    /// A decoder of the program at `program_id`, by the pinned IDL. Fails
    /// only if the pinned IDL can't be read, which `cargo test` rules out.
    pub fn new(program_id: Pubkey) -> Result<Self, IdlError> {
        Ok(Decoder {
            idl: Idl::pinned()?,
            program: program_id.to_string(),
            event_authority: pda::event_authority(&program_id).0.to_string(),
            program_id,
        })
    }

    pub fn program_id(&self) -> Pubkey {
        self.program_id
    }

    /// The IDL the decoder reads by.
    pub fn idl(&self) -> &'static Idl {
        self.idl
    }

    /// The program's instructions and events in `update`. A failed
    /// transaction has none.
    pub fn decode(&self, update: &TransactionUpdate) -> Decoded {
        self.decode_invocations(&update.signature, &decode::invocations(update))
    }

    /// The program's instructions and events among `invocations`: a
    /// transaction's, in the order they ran. `signature` is for the log.
    pub fn decode_invocations(&self, signature: &str, invocations: &[Invocation]) -> Decoded {
        let mut decoded = Decoded::default();
        // The program's instructions so far under the current top-level
        // one: the callers an event can belong to. An entry is the stack
        // height and, if it was decoded, the instruction's index.
        let mut callers: Vec<(Option<u8>, Option<usize>)> = Vec::new();
        let mut outer = None;
        let mut events = 0u32;

        for invocation in invocations {
            if outer != Some(invocation.outer) {
                outer = Some(invocation.outer);
                callers.clear();
            }
            if invocation.program_id != self.program {
                continue;
            }
            let position = Position {
                outer: invocation.outer,
                inner: invocation.inner,
            };
            let data = invocation.data.as_deref().unwrap_or_default();

            if let Some(event) = data.strip_prefix(&EVENT_TAG[..]) {
                if invocation.inner.is_none()
                    || invocation.accounts.first() != Some(&self.event_authority)
                {
                    self.skip(signature, &mut decoded, position, SkipReason::NotAnEvent);
                    continue;
                }
                let index = events;
                events += 1;
                match self.event(event) {
                    Ok(event) => decoded.events.push(DecodedEvent {
                        index,
                        position,
                        event,
                        instruction: caller(&callers, invocation.stack_height),
                    }),
                    Err(reason) => self.skip(signature, &mut decoded, position, reason),
                }
                continue;
            }

            let index = match self.instruction(data, &invocation.accounts) {
                Ok((instruction, accounts)) => {
                    decoded.instructions.push(DecodedInstruction {
                        position,
                        stack_height: invocation.stack_height,
                        instruction,
                        accounts,
                    });
                    Some(decoded.instructions.len() - 1)
                }
                Err(reason) => {
                    self.skip(signature, &mut decoded, position, reason);
                    None
                }
            };
            callers.push((invocation.stack_height, index));
        }
        decoded.emitted = events;
        decoded
    }

    fn skip(&self, signature: &str, decoded: &mut Decoded, position: Position, reason: SkipReason) {
        log::warn!("raffles: {signature}, {position}: {reason}");
        decoded.skipped.push(Skipped { position, reason });
    }

    fn event(&self, data: &[u8]) -> Result<Event, SkipReason> {
        let Some(known) = self.idl.event(data) else {
            return Err(SkipReason::UnknownEvent {
                discriminator: prefix(data),
            });
        };
        let undecodable = |error: String| SkipReason::Undecodable {
            name: known.name.clone(),
            error,
        };
        let Some(fields) = self.idl.event_fields(&known.name) else {
            return Err(undecodable("no layout".into()));
        };
        let body = &data[known.discriminator.len()..];
        let (value, read) =
            read_fields(self.idl, fields, body).map_err(|e| undecodable(e.to_string()))?;
        if read != body.len() {
            let trailing = DecodeError {
                path: String::new(),
                at: read,
                kind: DecodeErrorKind::Trailing(body.len() - read),
            };
            return Err(undecodable(trailing.to_string()));
        }
        match Event::from_idl(&known.name, value) {
            Some(Ok(event)) => Ok(event),
            Some(Err(e)) => Err(undecodable(e.to_string())),
            None => Err(undecodable("not in the typed model".into())),
        }
    }

    fn instruction(
        &self,
        data: &[u8],
        accounts: &[String],
    ) -> Result<(Instruction, InstructionAccounts), SkipReason> {
        let Some(known) = self.idl.instruction(data) else {
            return Err(SkipReason::UnknownInstruction {
                discriminator: prefix(data),
            });
        };
        let undecodable = |error: String| SkipReason::Undecodable {
            name: known.name.clone(),
            error,
        };
        // Bytes after the last argument are ignored, as the program ignores
        // them.
        let (args, _) = read_fields(self.idl, &known.args, &data[known.discriminator.len()..])
            .map_err(|e| undecodable(e.to_string()))?;
        let instruction = match Instruction::from_idl(&known.name, args) {
            Some(Ok(instruction)) => instruction,
            Some(Err(e)) => return Err(undecodable(e.to_string())),
            None => return Err(undecodable("not in the typed model".into())),
        };
        let accounts = self.accounts(known, accounts).map_err(undecodable)?;
        Ok((instruction, accounts))
    }

    fn accounts(
        &self,
        known: &'static IdlInstruction,
        accounts: &[String],
    ) -> Result<InstructionAccounts, String> {
        let mut addresses = accounts.iter().map(|account| {
            account
                .parse::<Pubkey>()
                .map_err(|_| format!("account {account:?} is not an address"))
        });
        let mut named = Vec::with_capacity(known.accounts.len());
        for account in &known.accounts {
            // An optional account the caller left out is `None`: the
            // program's own address in its place, or the end of the list.
            // A required one can't be left out.
            let address = match addresses.next().transpose()? {
                Some(address) if account.optional && address == self.program_id => None,
                Some(address) => Some(address),
                None if account.optional => None,
                None => return Err(format!("account {} is missing", account.name)),
            };
            named.push((account.name.as_str(), address));
        }
        let remaining = addresses.collect::<Result<_, _>>()?;
        Ok(InstructionAccounts { named, remaining })
    }
}

/// The instruction an event at stack height `height` belongs to: the latest
/// of the program's under the same top-level instruction one level up, or,
/// where heights aren't known, the latest.
fn caller(callers: &[(Option<u8>, Option<usize>)], height: Option<u8>) -> Option<usize> {
    let found = match height {
        Some(height) => callers
            .iter()
            .rev()
            .find(|(caller, _)| caller.is_none() || *caller == height.checked_sub(1)),
        None => callers.last(),
    };
    found.and_then(|(_, index)| *index)
}

#[cfg(test)]
mod tests {
    use indexer_ingest::RawPayload;
    use serde_json::json;

    use super::*;
    use crate::events::{AuthorityProposed, EntryAccountsClosed};
    use crate::idl::IdlAccount;
    use crate::instructions::{CancelRaffle, SetAuthority};
    use crate::model::CancelReason;

    const PROGRAM: Pubkey = Pubkey::new([7; 32]);
    const OTHER: Pubkey = Pubkey::new([8; 32]);

    fn key(n: u8) -> Pubkey {
        Pubkey::new([n; 32])
    }

    fn decoder() -> Decoder {
        Decoder::new(PROGRAM).unwrap()
    }

    fn instruction_data(name: &str, args: &[u8]) -> Vec<u8> {
        let idl = Idl::pinned().unwrap();
        let ix = idl.instructions.iter().find(|ix| ix.name == name).unwrap();
        [ix.discriminator.as_slice(), args].concat()
    }

    fn event_data(name: &str, fields: &[u8]) -> Vec<u8> {
        let idl = Idl::pinned().unwrap();
        let event = idl.events.iter().find(|event| event.name == name).unwrap();
        [&EVENT_TAG[..], &event.discriminator, fields].concat()
    }

    /// A transaction's invocations, built in the order they run.
    #[derive(Default)]
    struct Tx(Vec<Invocation>);

    impl Tx {
        /// A top-level instruction.
        fn top(mut self, program: Pubkey, accounts: &[Pubkey], data: Vec<u8>) -> Self {
            let outer = self.0.last().map_or(0, |last| last.outer + 1);
            self.0
                .push(invocation(outer, None, Some(1), program, accounts, data));
            self
        }

        /// An inner instruction under the latest top-level one.
        fn inner(
            mut self,
            height: Option<u8>,
            program: Pubkey,
            accounts: &[Pubkey],
            data: Vec<u8>,
        ) -> Self {
            let last = self.0.last().expect("a top-level instruction first");
            let outer = last.outer;
            let inner = last.inner.map_or(0, |inner| inner + 1);
            self.0.push(invocation(
                outer,
                Some(inner),
                height,
                program,
                accounts,
                data,
            ));
            self
        }

        fn decode(&self) -> Decoded {
            decoder().decode_invocations("test", &self.0)
        }
    }

    fn invocation(
        outer: u16,
        inner: Option<u16>,
        stack_height: Option<u8>,
        program: Pubkey,
        accounts: &[Pubkey],
        data: Vec<u8>,
    ) -> Invocation {
        Invocation {
            outer,
            inner,
            stack_height,
            program_id: program.to_string(),
            accounts: accounts.iter().map(Pubkey::to_string).collect(),
            data: Some(data),
        }
    }

    fn set_authority_accounts() -> Vec<Pubkey> {
        vec![key(1), pda::config(&PROGRAM).0, event_authority(), PROGRAM]
    }

    fn set_authority(to: u8) -> Vec<u8> {
        instruction_data("set_authority", key(to).as_ref())
    }

    fn authority_proposed(to: u8) -> Vec<u8> {
        event_data(
            "AuthorityProposed",
            &[key(1).as_ref(), key(to).as_ref()].concat(),
        )
    }

    fn event_authority() -> Pubkey {
        pda::event_authority(&PROGRAM).0
    }

    #[test]
    fn an_instruction_and_its_event_decode_together() {
        let decoded = Tx::default()
            .top(PROGRAM, &set_authority_accounts(), set_authority(2))
            .inner(
                Some(2),
                PROGRAM,
                &[event_authority()],
                authority_proposed(2),
            )
            .decode();
        assert!(decoded.skipped.is_empty());

        let [ix] = &decoded.instructions[..] else {
            panic!("{decoded:?}")
        };
        assert_eq!(
            ix.position,
            Position {
                outer: 0,
                inner: None
            }
        );
        assert_eq!(ix.stack_height, Some(1));
        assert_eq!(
            ix.instruction,
            Instruction::SetAuthority(SetAuthority {
                new_authority: key(2)
            })
        );
        assert_eq!(ix.accounts.get("authority"), Some(key(1)));
        assert_eq!(ix.accounts.get("config"), Some(pda::config(&PROGRAM).0));
        assert_eq!(ix.accounts.get("nothing"), None);

        let [event] = &decoded.events[..] else {
            panic!("{decoded:?}")
        };
        assert_eq!(event.index, 0);
        assert_eq!(
            event.position,
            Position {
                outer: 0,
                inner: Some(0)
            }
        );
        assert_eq!(
            event.event,
            Event::AuthorityProposed(AuthorityProposed {
                authority: key(1),
                pending_authority: key(2),
            })
        );
        assert_eq!(decoded.instruction_of(event), Some(ix));
    }

    #[test]
    fn an_event_belongs_to_the_instruction_one_level_up() {
        // A multisig runs two of the program's instructions; the first CPIs
        // into another program before it emits.
        let decoded = Tx::default()
            .top(OTHER, &[], vec![1])
            .inner(
                Some(2),
                PROGRAM,
                &set_authority_accounts(),
                set_authority(2),
            )
            .inner(Some(3), OTHER, &[], vec![2])
            .inner(
                Some(3),
                PROGRAM,
                &[event_authority()],
                authority_proposed(2),
            )
            .inner(
                Some(2),
                PROGRAM,
                &set_authority_accounts(),
                set_authority(3),
            )
            .inner(
                Some(3),
                PROGRAM,
                &[event_authority()],
                authority_proposed(3),
            )
            .decode();
        assert!(decoded.skipped.is_empty());
        assert_eq!(decoded.instructions.len(), 2);
        let callers: Vec<_> = decoded
            .events
            .iter()
            .map(|e| (e.index, e.instruction))
            .collect();
        assert_eq!(callers, [(0, Some(0)), (1, Some(1))]);
        assert_eq!(
            decoded.instructions[1].position,
            Position {
                outer: 0,
                inner: Some(3)
            }
        );
        assert_eq!(decoded.instructions[1].stack_height, Some(2));
    }

    #[test]
    fn without_stack_heights_an_event_belongs_to_the_latest_instruction() {
        let decoded = Tx::default()
            .top(PROGRAM, &set_authority_accounts(), set_authority(2))
            .inner(None, OTHER, &[], vec![2])
            .inner(None, PROGRAM, &[event_authority()], authority_proposed(2))
            .top(OTHER, &[], vec![1])
            .inner(None, PROGRAM, &set_authority_accounts(), set_authority(3))
            .inner(None, PROGRAM, &[event_authority()], authority_proposed(3))
            .decode();
        let callers: Vec<_> = decoded.events.iter().map(|e| e.instruction).collect();
        assert_eq!(callers, [Some(0), Some(1)]);
    }

    #[test]
    fn an_event_never_belongs_to_another_top_level_instruction() {
        let decoded = Tx::default()
            .top(PROGRAM, &set_authority_accounts(), set_authority(2))
            .top(OTHER, &[], vec![1])
            .inner(
                Some(2),
                PROGRAM,
                &[event_authority()],
                authority_proposed(2),
            )
            .decode();
        assert_eq!(decoded.events[0].instruction, None);
    }

    #[test]
    fn what_this_release_does_not_know_is_skipped_and_still_counted() {
        let unknown_instruction = vec![1, 2, 3, 4, 5, 6, 7, 8, 9];
        let unknown_event = [&EVENT_TAG[..], &[9; 8], &[0; 4]].concat();
        let decoded = Tx::default()
            .top(PROGRAM, &[key(1)], unknown_instruction)
            .inner(Some(2), PROGRAM, &[event_authority()], unknown_event)
            .inner(
                Some(2),
                PROGRAM,
                &[event_authority()],
                authority_proposed(2),
            )
            .decode();
        assert_eq!(
            decoded.skipped,
            [
                Skipped {
                    position: Position {
                        outer: 0,
                        inner: None
                    },
                    reason: SkipReason::UnknownInstruction {
                        discriminator: vec![1, 2, 3, 4, 5, 6, 7, 8],
                    },
                },
                Skipped {
                    position: Position {
                        outer: 0,
                        inner: Some(0)
                    },
                    reason: SkipReason::UnknownEvent {
                        discriminator: vec![9; 8],
                    },
                },
            ]
        );
        assert!(decoded.instructions.is_empty());
        // The known event keeps its place, after the one that was skipped,
        // and belongs to no decoded instruction: not to an earlier one.
        let [event] = &decoded.events[..] else {
            panic!("{decoded:?}")
        };
        assert_eq!((event.index, event.instruction), (1, None));
        // Both were emitted, whatever this release makes of them.
        assert_eq!(decoded.emitted, 2);
        assert_eq!(
            decoded.skipped[0].reason.to_string(),
            "unknown instruction 0102030405060708"
        );
    }

    #[test]
    fn short_or_empty_data_is_an_unknown_instruction() {
        let decoded = Tx::default()
            .top(PROGRAM, &[], vec![])
            .top(PROGRAM, &[], vec![0xaa])
            .decode();
        let reasons: Vec<_> = decoded.skipped.iter().map(|s| s.reason.clone()).collect();
        assert_eq!(
            reasons,
            [
                SkipReason::UnknownInstruction {
                    discriminator: vec![]
                },
                SkipReason::UnknownInstruction {
                    discriminator: vec![0xaa]
                },
            ]
        );
    }

    #[test]
    fn event_data_must_run_as_an_event() {
        let decoded = Tx::default()
            // At the top level.
            .top(PROGRAM, &[event_authority()], authority_proposed(2))
            // Without the event authority.
            .inner(Some(2), PROGRAM, &[key(1)], authority_proposed(2))
            // As it should.
            .inner(
                Some(2),
                PROGRAM,
                &[event_authority()],
                authority_proposed(3),
            )
            .decode();
        let reasons: Vec<_> = decoded.skipped.iter().map(|s| s.reason.clone()).collect();
        assert_eq!(reasons, [SkipReason::NotAnEvent, SkipReason::NotAnEvent]);
        // Neither counts as one of the program's events.
        let [event] = &decoded.events[..] else {
            panic!("{decoded:?}")
        };
        assert_eq!(event.index, 0);
        assert_eq!(decoded.emitted, 1);
    }

    #[test]
    fn an_event_is_its_layout_to_the_byte() {
        let mut long = authority_proposed(2);
        long.push(0);
        let mut short = authority_proposed(2);
        short.pop();
        let decoded = Tx::default()
            .top(PROGRAM, &set_authority_accounts(), set_authority(2))
            .inner(Some(2), PROGRAM, &[event_authority()], long)
            .inner(Some(2), PROGRAM, &[event_authority()], short)
            .decode();
        assert!(decoded.events.is_empty());
        let errors: Vec<_> = decoded
            .skipped
            .iter()
            .map(|s| s.reason.to_string())
            .collect();
        assert_eq!(
            errors,
            [
                "undecodable AuthorityProposed: 1 bytes left over (at byte 64)",
                "undecodable AuthorityProposed: pending_authority: 32 bytes wanted, 31 left (at byte 32)",
            ]
        );
    }

    #[test]
    fn arguments_are_read_as_the_program_reads_them() {
        // Bytes after the last argument are ignored; too few are not.
        let mut long = set_authority(2);
        long.extend([1, 2, 3]);
        let mut short = set_authority(2);
        short.pop();
        let decoded = Tx::default()
            .top(PROGRAM, &set_authority_accounts(), long)
            .top(PROGRAM, &set_authority_accounts(), short)
            .decode();
        assert_eq!(
            decoded.instructions[0].instruction,
            Instruction::SetAuthority(SetAuthority {
                new_authority: key(2)
            })
        );
        let [skipped] = &decoded.skipped[..] else {
            panic!("{decoded:?}")
        };
        assert_eq!(skipped.position.outer, 1);
        assert!(matches!(
            &skipped.reason,
            SkipReason::Undecodable { name, .. } if name == "set_authority"
        ));
    }

    #[test]
    fn an_optional_account_left_out_is_none() {
        // cancel_raffle: authority, config, raffle, vrf_request (optional),
        // event_authority, program.
        let data = instruction_data("cancel_raffle", &[1]);
        let passed = [key(1), key(2), key(3), key(4), event_authority(), PROGRAM];
        let as_program = [key(1), key(2), key(3), PROGRAM, event_authority(), PROGRAM];
        let decoded = Tx::default()
            .top(PROGRAM, &passed, data.clone())
            .top(PROGRAM, &as_program, data)
            .decode();
        assert!(decoded.skipped.is_empty());
        let requests: Vec<_> = decoded
            .instructions
            .iter()
            .map(|ix| ix.accounts.get("vrf_request"))
            .collect();
        assert_eq!(requests, [Some(key(4)), None]);
        assert_eq!(
            decoded.instructions[0].instruction,
            Instruction::CancelRaffle(CancelRaffle {
                reason: CancelReason::PrizeDefect
            })
        );
        // The program's own address is no stand-in for an account that
        // isn't optional.
        assert_eq!(
            decoded.instructions[1].accounts.get("program"),
            Some(PROGRAM)
        );
    }

    #[test]
    fn a_required_account_left_out_makes_its_instruction_undecodable() {
        // cancel_raffle cut short after `raffle`: the optional request may be
        // missing at the end of the list, but the event authority after it
        // may not.
        let data = instruction_data("cancel_raffle", &[1]);
        let decoded = Tx::default()
            .top(PROGRAM, &[key(1), key(2), key(3)], data)
            .decode();
        assert!(decoded.instructions.is_empty());
        assert_eq!(
            decoded.skipped,
            [Skipped {
                position: Position {
                    outer: 0,
                    inner: None
                },
                reason: SkipReason::Undecodable {
                    name: "cancel_raffle".into(),
                    error: "account event_authority is missing".into(),
                },
            }]
        );
    }

    #[test]
    fn an_optional_account_may_be_missing_at_the_end_of_the_list() {
        // Every instruction of the pinned IDL ends with the event authority
        // and the program, so this one is made up.
        let account = |name: &str, optional| IdlAccount {
            name: name.into(),
            writable: false,
            signer: false,
            optional,
        };
        let made_up: &'static IdlInstruction = Box::leak(Box::new(IdlInstruction {
            name: "made_up".into(),
            discriminator: vec![1],
            accounts: vec![account("first", false), account("last", true)],
            args: Vec::new(),
        }));
        let decoder = decoder();
        let accounts = decoder.accounts(made_up, &[key(1).to_string()]).unwrap();
        assert_eq!(accounts.named, [("first", Some(key(1))), ("last", None)]);
        assert_eq!(
            decoder.accounts(made_up, &[]).unwrap_err(),
            "account first is missing"
        );
    }

    #[test]
    fn accounts_after_the_named_ones_are_remaining() {
        // close_entry_accounts: raffle, event_authority, program, then the
        // entry accounts.
        let data = instruction_data("close_entry_accounts", &[]);
        let accounts = [key(3), event_authority(), PROGRAM, key(10), key(11)];
        let event = [
            key(3).as_ref(),
            &0u32.to_le_bytes(),
            &1u32.to_le_bytes(),
            key(20).as_ref(),
            &1u32.to_le_bytes(),
            key(21).as_ref(),
        ]
        .concat();
        let decoded = Tx::default()
            .top(PROGRAM, &accounts, data)
            .inner(
                Some(2),
                PROGRAM,
                &[event_authority()],
                event_data("EntryAccountsClosed", &event),
            )
            .decode();
        assert!(decoded.skipped.is_empty());
        assert_eq!(
            decoded.instructions[0].accounts.remaining,
            [key(10), key(11)]
        );
        assert_eq!(
            decoded.events[0].event,
            Event::EntryAccountsClosed(EntryAccountsClosed {
                raffle: key(3),
                open_entry_accounts: 0,
                wallets: vec![key(20)],
                nfts: vec![key(21)],
            })
        );
        assert_eq!(decoded.events[0].event.raffle(), Some(key(3)));
    }

    #[test]
    fn an_account_that_is_no_address_makes_its_instruction_undecodable() {
        // What `invocations` hands over for an index past the account keys:
        // an empty string, in its place. The accounts after it would be
        // named wrong, so none are named.
        let mut tx = Tx::default()
            .top(PROGRAM, &set_authority_accounts(), set_authority(2))
            .inner(
                Some(2),
                PROGRAM,
                &[event_authority()],
                authority_proposed(2),
            );
        tx.0[0].accounts[1] = String::new();
        let decoded = tx.decode();
        assert!(decoded.instructions.is_empty());
        assert_eq!(
            decoded.skipped,
            [Skipped {
                position: Position {
                    outer: 0,
                    inner: None
                },
                reason: SkipReason::Undecodable {
                    name: "set_authority".into(),
                    error: r#"account "" is not an address"#.into(),
                },
            }]
        );
        // The event reads on its own, with no instruction to point at.
        let [event] = &decoded.events[..] else {
            panic!("{decoded:?}")
        };
        assert_eq!(event.instruction, None);
    }

    #[test]
    fn other_programs_are_not_read() {
        let decoded = Tx::default()
            .top(OTHER, &[event_authority()], set_authority(2))
            .inner(Some(2), OTHER, &[event_authority()], authority_proposed(2))
            .decode();
        assert!(decoded.is_empty());
    }

    fn update(failed: bool, instructions: serde_json::Value) -> TransactionUpdate {
        TransactionUpdate {
            filters: Vec::new(),
            slot: 1,
            signature: "sig".into(),
            failed,
            account_keys: Vec::new(),
            raw: RawPayload::Json(json!({
                "slot": 1,
                "transaction": {
                    "transaction": {
                        "signatures": ["sig"],
                        "message": {
                            "accountKeys": [{"pubkey": key(1).to_string(), "signer": true, "writable": true}],
                            "instructions": instructions,
                        },
                    },
                    "meta": {"err": if failed { json!({"InstructionError": [0, "Custom"]}) } else { json!(null) },
                             "innerInstructions": []},
                },
            })),
        }
    }

    #[test]
    fn a_transaction_decodes_through_its_invocations_and_a_failed_one_to_nothing() {
        let instructions = json!([{
            "programId": PROGRAM.to_string(),
            "accounts": set_authority_accounts().iter().map(Pubkey::to_string).collect::<Vec<_>>(),
            "data": bs58::encode(set_authority(2)).into_string(),
            "stackHeight": null,
        }]);
        let decoded = decoder().decode(&update(false, instructions.clone()));
        assert_eq!(decoded.instructions.len(), 1, "{decoded:?}");
        assert!(decoder().decode(&update(true, instructions)).is_empty());
    }
}
