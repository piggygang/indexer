//! From a [`Value`] to a Rust type: the typed half of the decoder.
//!
//! Every struct here is declared through [`idl_struct!`], which takes a
//! value's fields in the order the IDL gives them, by the names it gives
//! them, and refuses one more or one fewer. So the typed model can only
//! agree with the IDL or fail: the conformance tests read every event and
//! every instruction of the pinned IDL through it.
//!
//! The enums the IDL shows as `u8` (account model, section 5) are typed here,
//! with an `Unknown` for a byte this release doesn't name: the program adds
//! values and never renumbers one, so a new value is still a valid event.

use std::fmt;

use crate::pubkey::Pubkey;
use crate::value::Value;

/// A value that isn't the shape the typed model expects. The typed model and
/// the IDL disagree when this happens, which the conformance tests rule out
/// for the pinned IDL.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub struct ModelError {
    /// Where in the value: `terms.title`, `membership_rules[2]`.
    pub path: String,
    pub message: String,
}

impl fmt::Display for ModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.path.is_empty() {
            write!(f, "{}: ", self.path)?;
        }
        f.write_str(&self.message)
    }
}

impl ModelError {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        ModelError {
            path: String::new(),
            message: message.into(),
        }
    }

    fn mismatch(expected: &str, found: &Value) -> Self {
        ModelError::new(format!("expected {expected}, found {}", found.kind()))
    }

    pub(crate) fn within(mut self, segment: &str) -> Self {
        self.path = if self.path.is_empty() {
            segment.to_owned()
        } else if self.path.starts_with('[') {
            format!("{segment}{}", self.path)
        } else {
            format!("{segment}.{}", self.path)
        };
        self
    }
}

/// A Rust type read from a [`Value`].
pub trait FromValue: Sized {
    fn from_value(value: Value) -> Result<Self, ModelError>;
}

macro_rules! scalar {
    ($($ty:ty => $variant:ident),* $(,)?) => {$(
        impl FromValue for $ty {
            fn from_value(value: Value) -> Result<Self, ModelError> {
                match value {
                    Value::$variant(inner) => Ok(inner),
                    other => Err(ModelError::mismatch(stringify!($ty), &other)),
                }
            }
        }
    )*};
}

scalar! {
    bool => Bool,
    u8 => U8,
    i8 => I8,
    u16 => U16,
    i16 => I16,
    u32 => U32,
    i32 => I32,
    u64 => U64,
    i64 => I64,
    u128 => U128,
    i128 => I128,
    String => String,
    Pubkey => Pubkey,
}

impl<T: FromValue> FromValue for Option<T> {
    fn from_value(value: Value) -> Result<Self, ModelError> {
        match value {
            Value::Option(None) => Ok(None),
            Value::Option(Some(inner)) => T::from_value(*inner).map(Some),
            other => Err(ModelError::mismatch("option", &other)),
        }
    }
}

/// A list's values in order, or the IDL's `bytes` as `Vec<u8>`.
impl<T: FromValue> FromValue for Vec<T> {
    fn from_value(value: Value) -> Result<Self, ModelError> {
        let items = match value {
            Value::List(items) => items,
            Value::Bytes(bytes) => bytes.into_iter().map(Value::U8).collect(),
            other => return Err(ModelError::mismatch("list", &other)),
        };
        items
            .into_iter()
            .enumerate()
            .map(|(i, item)| T::from_value(item).map_err(|e| e.within(&format!("[{i}]"))))
            .collect()
    }
}

/// An array of exactly `N` values.
impl<T: FromValue, const N: usize> FromValue for [T; N] {
    fn from_value(value: Value) -> Result<Self, ModelError> {
        let items: Vec<T> = Vec::from_value(value)?;
        let len = items.len();
        items
            .try_into()
            .map_err(|_| ModelError::new(format!("expected {N} values, found {len}")))
    }
}

/// Takes the next field of a struct: it must be the one called `name`.
pub(crate) fn field<T: FromValue>(
    fields: &mut impl Iterator<Item = (String, Value)>,
    name: &str,
) -> Result<T, ModelError> {
    match fields.next() {
        Some((found, value)) if found == name => T::from_value(value).map_err(|e| e.within(name)),
        Some((found, _)) => Err(ModelError::new(format!(
            "expected field {name}, found {found}"
        ))),
        None => Err(ModelError::new(format!(
            "expected field {name}, found none"
        ))),
    }
}

/// A struct's fields, for [`field`].
pub(crate) fn fields_of(value: Value) -> Result<std::vec::IntoIter<(String, Value)>, ModelError> {
    match value {
        Value::Struct(fields) => Ok(fields.into_iter()),
        other => Err(ModelError::mismatch("struct", &other)),
    }
}

/// After the last field: there must be no more.
pub(crate) fn no_more(mut fields: impl Iterator<Item = (String, Value)>) -> Result<(), ModelError> {
    match fields.next() {
        None => Ok(()),
        Some((extra, _)) => Err(ModelError::new(format!("unexpected field {extra}"))),
    }
}

/// Declares a struct the IDL defines, with its fields in the IDL's order and
/// under the IDL's names, and reads it from a [`Value::Struct`] strictly.
/// `FIELDS` is what the conformance tests hold to the IDL.
macro_rules! idl_struct {
    (
        $(#[$meta:meta])*
        pub struct $name:ident {
            $( $(#[$field_meta:meta])* $field:ident : $ty:ty ),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $name {
            $( $(#[$field_meta])* pub $field: $ty, )*
        }

        impl $name {
            /// The fields, in the IDL's order, by the IDL's names.
            pub const FIELDS: &'static [&'static str] = &[$(stringify!($field)),*];
        }

        impl $crate::model::FromValue for $name {
            #[allow(unused_mut)]
            fn from_value(value: $crate::value::Value) -> Result<Self, $crate::model::ModelError> {
                let mut fields = $crate::model::fields_of(value)?;
                let value = $name {
                    $( $field: $crate::model::field(&mut fields, stringify!($field))?, )*
                };
                $crate::model::no_more(fields)?;
                Ok(value)
            }
        }
    };
}
pub(crate) use idl_struct;

/// Declares an enum the IDL shows as a `u8`, with the program's names for
/// its values (account model, section 5) and an `Unknown` for any other.
macro_rules! byte_enum {
    (
        $(#[$meta:meta])*
        pub enum $name:ident {
            $( $(#[$variant_meta:meta])* $variant:ident = $byte:literal => $text:literal ),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum $name {
            $( $(#[$variant_meta])* $variant, )*
            /// A value this release doesn't name.
            Unknown(u8),
        }

        impl $name {
            /// The byte the program stores.
            pub fn to_byte(self) -> u8 {
                match self {
                    $( $name::$variant => $byte, )*
                    $name::Unknown(byte) => byte,
                }
            }

            /// The program's name for the value, in snake case: `None` for
            /// one this release doesn't name.
            pub fn name(self) -> Option<&'static str> {
                match self {
                    $( $name::$variant => Some($text), )*
                    $name::Unknown(_) => None,
                }
            }
        }

        impl From<u8> for $name {
            fn from(byte: u8) -> Self {
                match byte {
                    $( $byte => $name::$variant, )*
                    other => $name::Unknown(other),
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self.name() {
                    Some(name) => f.write_str(name),
                    None => write!(f, "unknown({})", self.to_byte()),
                }
            }
        }

        impl FromValue for $name {
            fn from_value(value: Value) -> Result<Self, ModelError> {
                u8::from_value(value).map($name::from)
            }
        }
    };
}

byte_enum! {
    /// `MembershipRule.kind`: what a rule recognises as a Piggy.
    pub enum RuleKind {
        /// A Token Metadata NFT with the rule's creator verified, and its
        /// update authority and symbol.
        TmCreator = 0 => "tm_creator",
        /// A Metaplex Core asset whose update authority is the rule's
        /// collection.
        CoreCollection = 1 => "core_collection",
    }
}

byte_enum! {
    /// `PrizeEntry.kind`: what an allowlist entry admits as a prize.
    pub enum PrizeKind {
        /// Any NFT of a certified collection, by its collection mint.
        Collection = 0 => "collection",
        /// One SPL Token mint: an NFT or a fungible token.
        Mint = 1 => "mint",
        /// Any asset of a Metaplex Core collection.
        CoreCollection = 2 => "core_collection",
    }
}

byte_enum! {
    /// `Raffle.state`.
    pub enum RaffleState {
        Active = 0 => "active",
        Drawing = 1 => "drawing",
        Drawn = 2 => "drawn",
        Settled = 3 => "settled",
        Cancelled = 4 => "cancelled",
    }
}

byte_enum! {
    /// `Raffle.escrow_kind`: how the raffle holds its prize.
    pub enum EscrowKind {
        /// In its associated token account for the prize mint.
        Token = 0 => "token",
        /// As the owner of the Core asset.
        Core = 1 => "core",
    }
}

byte_enum! {
    /// `Raffle.cancel_reason`.
    pub enum CancelReason {
        NotCancelled = 0 => "not_cancelled",
        PrizeDefect = 1 => "prize_defect",
        RulesDefect = 2 => "rules_defect",
        EntriesCompromised = 3 => "entries_compromised",
        /// The randomness never arrived: the break-glass cancel.
        DrawStuck = 4 => "draw_stuck",
        Other = 255 => "other",
    }
}

/// Text the program stores in a fixed number of bytes, padded with zero
/// bytes: a creator's label, a rule's symbol. `None` when it isn't that: a
/// zero byte before the end of the text, or no UTF-8.
pub fn padded_text(bytes: &[u8]) -> Option<&str> {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    if bytes[end..].iter().any(|&b| b != 0) {
        return None;
    }
    std::str::from_utf8(&bytes[..end]).ok()
}

idl_struct! {
    /// How the program recognises one Piggy collection.
    pub struct MembershipRule {
        kind: RuleKind,
        /// The verified creator of a `TmCreator` rule, or the Core
        /// collection.
        address: Pubkey,
        /// A `TmCreator` rule's metadata update authority; zero for a Core
        /// rule.
        update_authority: Pubkey,
        /// A `TmCreator` rule's symbol, padded with zero bytes
        /// ([`padded_text`]); zero for a Core rule.
        symbol: [u8; 10],
    }
}

idl_struct! {
    /// The settings `init_config` takes.
    pub struct ConfigSettings {
        paused: bool,
        membership_rules: [MembershipRule; 3],
        entry_cap: u8,
        full_gang_bonus: u8,
        min_duration: u32,
        max_duration: u32,
    }
}

idl_struct! {
    /// What `update_config` changes: each setting it names, and nothing it
    /// leaves `None`.
    pub struct ConfigUpdate {
        paused: Option<bool>,
        membership_rules: Option<[MembershipRule; 3]>,
        entry_cap: Option<u8>,
        full_gang_bonus: Option<u8>,
        min_duration: Option<u32>,
        max_duration: Option<u32>,
    }
}

idl_struct! {
    /// The terms a creator gives a raffle.
    pub struct RaffleTerms {
        end_ts: i64,
        entry_cap: u8,
        full_gang_bonus: u8,
        rules_hash: [u8; 32],
        rules_uri: String,
        title: String,
        description: String,
    }
}

idl_struct! {
    /// A run of consecutive entries: `count` from `start`.
    pub struct EntryRange {
        start: u32,
        count: u8,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(kind: u8) -> Value {
        Value::Struct(vec![
            ("kind".into(), Value::U8(kind)),
            ("address".into(), Value::Pubkey(Pubkey::new([1; 32]))),
            (
                "update_authority".into(),
                Value::Pubkey(Pubkey::new([2; 32])),
            ),
            (
                "symbol".into(),
                Value::List(b"PSG\0\0\0\0\0\0\0".iter().map(|&b| Value::U8(b)).collect()),
            ),
        ])
    }

    #[test]
    fn a_struct_reads_its_fields_in_order() {
        let rule = MembershipRule::from_value(rule(0)).unwrap();
        assert_eq!(rule.kind, RuleKind::TmCreator);
        assert_eq!(rule.address, Pubkey::new([1; 32]));
        assert_eq!(padded_text(&rule.symbol), Some("PSG"));
        assert_eq!(
            MembershipRule::FIELDS,
            ["kind", "address", "update_authority", "symbol"]
        );
    }

    #[test]
    fn a_struct_refuses_another_order_a_missing_field_and_an_extra_one() {
        let Value::Struct(mut fields) = rule(0) else {
            unreachable!()
        };
        fields.swap(1, 2);
        let error = MembershipRule::from_value(Value::Struct(fields.clone())).unwrap_err();
        assert_eq!(
            error.message,
            "expected field address, found update_authority"
        );

        fields.swap(1, 2);
        let mut short = fields.clone();
        short.pop();
        let error = MembershipRule::from_value(Value::Struct(short)).unwrap_err();
        assert_eq!(error.message, "expected field symbol, found none");

        let mut long = fields;
        long.push(("more".into(), Value::U8(0)));
        let error = MembershipRule::from_value(Value::Struct(long)).unwrap_err();
        assert_eq!(error.message, "unexpected field more");
    }

    #[test]
    fn an_error_names_the_field_it_is_in() {
        let Value::Struct(mut fields) = rule(0) else {
            unreachable!()
        };
        fields[3].1 = Value::List(vec![Value::U8(0); 9]);
        let error = MembershipRule::from_value(Value::Struct(fields)).unwrap_err();
        assert_eq!(error.to_string(), "symbol: expected 10 values, found 9");

        let error =
            Vec::<u8>::from_value(Value::List(vec![Value::U8(1), Value::Bool(true)])).unwrap_err();
        assert_eq!(error.to_string(), "[1]: expected u8, found bool");
    }

    #[test]
    fn bytes_read_as_a_list_of_bytes() {
        assert_eq!(
            Vec::<u8>::from_value(Value::Bytes(vec![1, 2])).unwrap(),
            [1, 2]
        );
        assert_eq!(
            <[u8; 2]>::from_value(Value::Bytes(vec![1, 2])).unwrap(),
            [1, 2]
        );
    }

    #[test]
    fn options_read_both_ways() {
        assert_eq!(Option::<u8>::from_value(Value::Option(None)).unwrap(), None);
        assert_eq!(
            Option::<u8>::from_value(Value::Option(Some(Box::new(Value::U8(3))))).unwrap(),
            Some(3)
        );
        assert!(Option::<u8>::from_value(Value::U8(3)).is_err());
    }

    #[test]
    fn a_byte_enum_keeps_a_value_it_does_not_name() {
        assert_eq!(
            MembershipRule::from_value(rule(1)).unwrap().kind,
            RuleKind::CoreCollection
        );
        let unknown = MembershipRule::from_value(rule(2)).unwrap().kind;
        assert_eq!(unknown, RuleKind::Unknown(2));
        assert_eq!((unknown.to_byte(), unknown.name()), (2, None));
        assert_eq!(unknown.to_string(), "unknown(2)");

        assert_eq!(CancelReason::from(255), CancelReason::Other);
        assert_eq!(CancelReason::from(4).to_string(), "draw_stuck");
        for byte in 0..=u8::MAX {
            assert_eq!(PrizeKind::from(byte).to_byte(), byte);
            assert_eq!(RaffleState::from(byte).to_byte(), byte);
            assert_eq!(EscrowKind::from(byte).to_byte(), byte);
            assert_eq!(CancelReason::from(byte).to_byte(), byte);
        }
    }

    #[test]
    fn padded_text_wants_text_then_zeros() {
        assert_eq!(padded_text(b"GM bot\0\0"), Some("GM bot"));
        assert_eq!(padded_text(b"full"), Some("full"));
        assert_eq!(padded_text(b"\0\0"), Some(""));
        assert_eq!(padded_text(b"a\0b\0"), None, "a zero inside the text");
        assert_eq!(padded_text(b"\xff\0"), None, "not UTF-8");
    }
}
