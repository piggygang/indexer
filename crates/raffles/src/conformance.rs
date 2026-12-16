//! The typed model against the pinned IDL: every instruction and every event
//! by name and field, and a sample of each, made from the IDL's layouts
//! alone, decoded end to end. A release that changes the interface fails
//! here, at `cargo test`, and never in a decode.

use std::collections::BTreeSet;

use indexer_ingest::decode::Invocation;

use crate::events::Event;
use crate::idl::{Idl, IdlField, IdlFields, IdlType, IdlTypeDef, EVENT_TAG};
use crate::instructions::Instruction;
use crate::model::{ConfigSettings, ConfigUpdate, EntryRange, MembershipRule, RaffleTerms};
use crate::pda;
use crate::pubkey::Pubkey;
use crate::Decoder;

fn idl() -> &'static Idl {
    Idl::pinned().expect("the pinned IDL reads")
}

fn names(fields: &[IdlField]) -> Vec<&str> {
    fields.iter().map(|field| field.name.as_str()).collect()
}

#[test]
fn every_instruction_is_typed_with_its_arguments() {
    let idl = idl();
    let in_idl: BTreeSet<&str> = idl.instructions.iter().map(|ix| ix.name.as_str()).collect();
    let typed: BTreeSet<&str> = Instruction::NAMES.iter().copied().collect();
    assert_eq!(in_idl, typed);
    assert_eq!(typed.len(), Instruction::NAMES.len(), "a name typed twice");
    for ix in &idl.instructions {
        assert_eq!(
            Instruction::fields(&ix.name).unwrap(),
            names(&ix.args),
            "{}",
            ix.name
        );
    }
}

#[test]
fn every_event_is_typed_with_its_fields() {
    let idl = idl();
    let in_idl: BTreeSet<&str> = idl.events.iter().map(|event| event.name.as_str()).collect();
    let typed: BTreeSet<&str> = Event::NAMES.iter().copied().collect();
    assert_eq!(in_idl, typed);
    assert_eq!(typed.len(), Event::NAMES.len(), "a name typed twice");
    for event in &idl.events {
        let fields = idl.event_fields(&event.name).unwrap();
        assert_eq!(
            Event::fields(&event.name).unwrap(),
            names(fields),
            "{}",
            event.name
        );
    }
}

#[test]
fn every_record_the_model_types_has_the_idls_fields() {
    let idl = idl();
    for (name, typed) in [
        ("MembershipRule", MembershipRule::FIELDS),
        ("ConfigSettings", ConfigSettings::FIELDS),
        ("ConfigUpdate", ConfigUpdate::FIELDS),
        ("RaffleTerms", RaffleTerms::FIELDS),
        ("EntryRange", EntryRange::FIELDS),
    ] {
        let Some(IdlTypeDef::Struct(IdlFields::Named(fields))) = idl.types.get(name) else {
            panic!("the IDL has no record {name}");
        };
        assert_eq!(typed, names(fields), "{name}");
    }
}

/// Bytes of a value of an IDL type: every option there, every list two
/// long, and no two numbers alike.
#[derive(Default)]
struct Sample {
    counter: u8,
    bytes: Vec<u8>,
}

impl Sample {
    fn fill(&mut self, n: usize) {
        for _ in 0..n {
            self.counter = self.counter.wrapping_add(1);
            self.bytes.push(self.counter);
        }
    }

    fn write(&mut self, idl: &Idl, ty: &IdlType) {
        match ty {
            IdlType::Bool => self.bytes.push(1),
            IdlType::U8 | IdlType::I8 => self.fill(1),
            IdlType::U16 | IdlType::I16 => self.fill(2),
            IdlType::U32 | IdlType::I32 => self.fill(4),
            IdlType::U64 | IdlType::I64 => self.fill(8),
            IdlType::U128 | IdlType::I128 => self.fill(16),
            IdlType::F32 => self.bytes.extend(1.5f32.to_le_bytes()),
            IdlType::F64 => self.bytes.extend(2.5f64.to_le_bytes()),
            IdlType::Pubkey => self.fill(32),
            IdlType::Bytes => {
                self.bytes.extend(3u32.to_le_bytes());
                self.fill(3);
            }
            IdlType::String => {
                self.counter = self.counter.wrapping_add(1);
                let text = format!("text {}", self.counter);
                self.bytes.extend((text.len() as u32).to_le_bytes());
                self.bytes.extend(text.as_bytes());
            }
            IdlType::Option(inner) => {
                self.bytes.push(1);
                self.write(idl, inner);
            }
            IdlType::COption(inner) => {
                self.bytes.extend(1u32.to_le_bytes());
                self.write(idl, inner);
            }
            IdlType::Vec(inner) => {
                self.bytes.extend(2u32.to_le_bytes());
                self.write(idl, inner);
                self.write(idl, inner);
            }
            IdlType::Array(inner, len) => {
                for _ in 0..*len {
                    self.write(idl, inner);
                }
            }
            IdlType::Defined(name) => match &idl.types[name] {
                IdlTypeDef::Struct(fields) => self.fields(idl, fields),
                IdlTypeDef::Enum(variants) => {
                    self.bytes.push(0);
                    self.fields(idl, &variants[0].fields);
                }
                IdlTypeDef::Alias(alias) => self.write(idl, alias),
            },
        }
    }

    fn fields(&mut self, idl: &Idl, fields: &IdlFields) {
        match fields {
            IdlFields::Named(fields) => {
                for field in fields {
                    self.write(idl, &field.ty);
                }
            }
            IdlFields::Tuple(types) => {
                for ty in types {
                    self.write(idl, ty);
                }
            }
            IdlFields::Unit => {}
        }
    }
}

#[test]
fn a_sample_of_every_instruction_and_event_decodes_to_its_type() {
    let idl = idl();
    let program = Pubkey::new([7; 32]);
    let decoder = Decoder::new(program).unwrap();
    let event_authority = pda::event_authority(&program).0.to_string();

    // Each instruction at the top level, with one account per name, and an
    // event of each kind under the last one.
    let mut invocations = Vec::new();
    for (outer, ix) in idl.instructions.iter().enumerate() {
        let mut sample = Sample::default();
        sample.bytes.extend(&ix.discriminator);
        for arg in &ix.args {
            sample.write(idl, &arg.ty);
        }
        invocations.push(Invocation {
            outer: outer as u16,
            inner: None,
            stack_height: Some(1),
            program_id: program.to_string(),
            accounts: (0..ix.accounts.len())
                .map(|i| Pubkey::new([100 + i as u8; 32]).to_string())
                .collect(),
            data: Some(sample.bytes),
        });
    }
    let last = invocations.last().unwrap().outer;
    for (inner, event) in idl.events.iter().enumerate() {
        let mut sample = Sample::default();
        sample.bytes.extend(EVENT_TAG);
        sample.bytes.extend(&event.discriminator);
        for field in idl.event_fields(&event.name).unwrap() {
            sample.write(idl, &field.ty);
        }
        invocations.push(Invocation {
            outer: last,
            inner: Some(inner as u16),
            stack_height: Some(2),
            program_id: program.to_string(),
            accounts: vec![event_authority.clone()],
            data: Some(sample.bytes),
        });
    }

    let decoded = decoder.decode_invocations("sample", &invocations);
    assert!(decoded.skipped.is_empty(), "{:?}", decoded.skipped);
    let instructions: Vec<_> = decoded
        .instructions
        .iter()
        .map(|ix| ix.instruction.name())
        .collect();
    assert_eq!(
        instructions,
        names_of(idl.instructions.iter().map(|ix| &ix.name))
    );
    let events: Vec<_> = decoded
        .events
        .iter()
        .map(|event| event.event.name())
        .collect();
    assert_eq!(events, names_of(idl.events.iter().map(|event| &event.name)));
    for (i, event) in decoded.events.iter().enumerate() {
        assert_eq!(event.index, i as u32);
        assert_eq!(event.instruction, Some(decoded.instructions.len() - 1));
    }
    // Every named account was read where the IDL puts it.
    for (decoded, ix) in decoded.instructions.iter().zip(&idl.instructions) {
        assert_eq!(
            decoded.accounts.named.len(),
            ix.accounts.len(),
            "{}",
            ix.name
        );
        assert!(decoded.accounts.remaining.is_empty());
        for (i, account) in ix.accounts.iter().enumerate() {
            assert_eq!(
                decoded.accounts.get(&account.name),
                Some(Pubkey::new([100 + i as u8; 32]))
            );
        }
    }
}

fn names_of<'a>(names: impl Iterator<Item = &'a String>) -> Vec<&'a str> {
    names.map(String::as_str).collect()
}

#[test]
fn every_account_name_is_unique_within_its_instruction() {
    // `InstructionAccounts::get` finds an account by name.
    for ix in &idl().instructions {
        let unique: BTreeSet<_> = ix.accounts.iter().map(|a| &a.name).collect();
        assert_eq!(unique.len(), ix.accounts.len(), "{}", ix.name);
    }
}

#[test]
fn the_event_tag_is_anchors() {
    // `EVENT_IX_TAG`: sha256("anchor:event")'s first eight bytes, read as a
    // big-endian u64 and written little-endian.
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(b"anchor:event");
    let mut tag: [u8; 8] = digest[..8].try_into().unwrap();
    tag.reverse();
    assert_eq!(tag, EVENT_TAG);
}
