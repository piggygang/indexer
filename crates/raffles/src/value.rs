//! Borsh, read by the IDL: bytes become a [`Value`] shaped like the type the
//! IDL says they are.
//!
//! The reader holds bytes to what Borsh itself accepts: a `bool` is 0 or 1,
//! an option's tag 0 or 1, a string UTF-8 and a float a number. Lengths come
//! from the data, so nothing is allocated before the bytes it describes are
//! known to be there: a length that claims more values than the rest of the
//! data could hold is refused, not reserved. Nesting is bounded. What the
//! reader can't take is an error, never a panic: this is a transaction's
//! data, and anyone can put any bytes in an instruction.

use std::fmt;

use crate::idl::{Idl, IdlField, IdlFields, IdlType, IdlTypeDef};
use crate::pubkey::Pubkey;

/// How deep values may nest. The program's deepest is three.
const MAX_DEPTH: usize = 32;

/// A value read by the IDL.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Bool(bool),
    U8(u8),
    I8(i8),
    U16(u16),
    I16(i16),
    U32(u32),
    I32(i32),
    U64(u64),
    I64(i64),
    U128(u128),
    I128(i128),
    F32(f32),
    F64(f64),
    /// The IDL's `bytes`.
    Bytes(Vec<u8>),
    String(String),
    Pubkey(Pubkey),
    /// An `option` or a `coption`.
    Option(Option<Box<Value>>),
    /// A `vec` or an `array`.
    List(Vec<Value>),
    /// A struct's named fields in the IDL's order, or a variant's. A struct
    /// with no fields is an empty one.
    Struct(Vec<(String, Value)>),
    /// A tuple struct's fields, or a tuple variant's.
    Tuple(Vec<Value>),
    /// An enum's variant, by name, with its fields.
    Enum(String, Box<Value>),
}

impl Value {
    /// What kind of value this is, for an error message.
    pub fn kind(&self) -> &'static str {
        match self {
            Value::Bool(_) => "bool",
            Value::U8(_) => "u8",
            Value::I8(_) => "i8",
            Value::U16(_) => "u16",
            Value::I16(_) => "i16",
            Value::U32(_) => "u32",
            Value::I32(_) => "i32",
            Value::U64(_) => "u64",
            Value::I64(_) => "i64",
            Value::U128(_) => "u128",
            Value::I128(_) => "i128",
            Value::F32(_) => "f32",
            Value::F64(_) => "f64",
            Value::Bytes(_) => "bytes",
            Value::String(_) => "string",
            Value::Pubkey(_) => "pubkey",
            Value::Option(_) => "option",
            Value::List(_) => "list",
            Value::Struct(_) => "struct",
            Value::Tuple(_) => "tuple",
            Value::Enum(..) => "enum",
        }
    }
}

/// Bytes the reader can't take as the type it was asked for.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub struct DecodeError {
    /// Where in the value: `terms.title`, `nfts[3]`. Empty at the top.
    pub path: String,
    /// The offset in the data the failing read started at.
    pub at: usize,
    pub kind: DecodeErrorKind,
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.path.is_empty() {
            write!(f, "{}: ", self.path)?;
        }
        write!(f, "{} (at byte {})", self.kind, self.at)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeErrorKind {
    #[error("{wanted} bytes wanted, {left} left")]
    Short { wanted: u64, left: usize },
    #[error("{0} bytes left over")]
    Trailing(usize),
    #[error("{0} is not a bool")]
    Bool(u8),
    #[error("{0} is not an option's tag")]
    OptionTag(u32),
    #[error("not UTF-8")]
    Utf8,
    #[error("a float that is not a number")]
    NaN,
    #[error("variant {index} of an enum of {count}")]
    Variant { index: u8, count: usize },
    #[error("{0} values that take no bytes")]
    ZeroSized(u64),
    #[error("nested deeper than {MAX_DEPTH}")]
    Depth,
    #[error("type {0} is not defined")]
    Undefined(String),
}

impl DecodeError {
    /// The same error, one level further out: inside the field or the
    /// element `segment`.
    fn within(mut self, segment: &str) -> Self {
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

/// Reads `fields` in order from the start of `data`: an instruction's
/// arguments, or an event's fields. Returns them as a [`Value::Struct`] with
/// the number of bytes they took; what follows is the caller's to judge.
pub fn read_fields(
    idl: &Idl,
    fields: &[IdlField],
    data: &[u8],
) -> Result<(Value, usize), DecodeError> {
    let mut reader = Reader { idl, data, at: 0 };
    let value = reader.named(fields, 0)?;
    Ok((value, reader.at))
}

/// Reads one value of type `ty` from the start of `data`, with the number of
/// bytes it took.
#[cfg(test)]
pub fn read_type(idl: &Idl, ty: &IdlType, data: &[u8]) -> Result<(Value, usize), DecodeError> {
    let mut reader = Reader { idl, data, at: 0 };
    let value = reader.value(ty, 0)?;
    Ok((value, reader.at))
}

struct Reader<'a> {
    idl: &'a Idl,
    data: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn error(&self, kind: DecodeErrorKind) -> DecodeError {
        DecodeError {
            path: String::new(),
            at: self.at,
            kind,
        }
    }

    fn left(&self) -> usize {
        self.data.len() - self.at
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        if n > self.left() {
            return Err(self.error(DecodeErrorKind::Short {
                wanted: n as u64,
                left: self.left(),
            }));
        }
        let bytes = &self.data[self.at..self.at + n];
        self.at += n;
        Ok(bytes)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let mut out = [0; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }

    fn u32(&mut self) -> Result<u32, DecodeError> {
        self.array().map(u32::from_le_bytes)
    }

    /// A length of `count` values of at least `size` bytes each, checked
    /// against what is left before anything is allocated for it.
    fn room(&self, count: u64, size: u64) -> Result<usize, DecodeError> {
        if size == 0 && count > 0 {
            return Err(self.error(DecodeErrorKind::ZeroSized(count)));
        }
        let wanted = count.saturating_mul(size);
        if wanted > self.left() as u64 {
            return Err(self.error(DecodeErrorKind::Short {
                wanted,
                left: self.left(),
            }));
        }
        // At most the bytes left, so it fits.
        Ok(count as usize)
    }

    fn named(&mut self, fields: &[IdlField], depth: usize) -> Result<Value, DecodeError> {
        let mut out = Vec::with_capacity(fields.len());
        for field in fields {
            let value = self
                .value(&field.ty, depth + 1)
                .map_err(|e| e.within(&field.name))?;
            out.push((field.name.clone(), value));
        }
        Ok(Value::Struct(out))
    }

    fn fields(&mut self, fields: &IdlFields, depth: usize) -> Result<Value, DecodeError> {
        match fields {
            IdlFields::Named(named) => self.named(named, depth),
            IdlFields::Tuple(types) => {
                let mut out = Vec::with_capacity(types.len());
                for (i, ty) in types.iter().enumerate() {
                    out.push(
                        self.value(ty, depth + 1)
                            .map_err(|e| e.within(&i.to_string()))?,
                    );
                }
                Ok(Value::Tuple(out))
            }
            IdlFields::Unit => Ok(Value::Struct(Vec::new())),
        }
    }

    fn value(&mut self, ty: &IdlType, depth: usize) -> Result<Value, DecodeError> {
        if depth > MAX_DEPTH {
            return Err(self.error(DecodeErrorKind::Depth));
        }
        Ok(match ty {
            IdlType::Bool => {
                let at = self.at;
                match self.array::<1>()?[0] {
                    0 => Value::Bool(false),
                    1 => Value::Bool(true),
                    other => {
                        return Err(DecodeError {
                            path: String::new(),
                            at,
                            kind: DecodeErrorKind::Bool(other),
                        })
                    }
                }
            }
            IdlType::U8 => Value::U8(self.array::<1>()?[0]),
            IdlType::I8 => Value::I8(i8::from_le_bytes(self.array()?)),
            IdlType::U16 => Value::U16(u16::from_le_bytes(self.array()?)),
            IdlType::I16 => Value::I16(i16::from_le_bytes(self.array()?)),
            IdlType::U32 => Value::U32(self.u32()?),
            IdlType::I32 => Value::I32(i32::from_le_bytes(self.array()?)),
            IdlType::U64 => Value::U64(u64::from_le_bytes(self.array()?)),
            IdlType::I64 => Value::I64(i64::from_le_bytes(self.array()?)),
            IdlType::U128 => Value::U128(u128::from_le_bytes(self.array()?)),
            IdlType::I128 => Value::I128(i128::from_le_bytes(self.array()?)),
            IdlType::F32 => {
                let at = self.at;
                let value = f32::from_le_bytes(self.array()?);
                if value.is_nan() {
                    return Err(DecodeError {
                        path: String::new(),
                        at,
                        kind: DecodeErrorKind::NaN,
                    });
                }
                Value::F32(value)
            }
            IdlType::F64 => {
                let at = self.at;
                let value = f64::from_le_bytes(self.array()?);
                if value.is_nan() {
                    return Err(DecodeError {
                        path: String::new(),
                        at,
                        kind: DecodeErrorKind::NaN,
                    });
                }
                Value::F64(value)
            }
            IdlType::Bytes => {
                let len = self.u32()?;
                let len = self.room(u64::from(len), 1)?;
                Value::Bytes(self.take(len)?.to_vec())
            }
            IdlType::String => {
                let len = self.u32()?;
                let len = self.room(u64::from(len), 1)?;
                let at = self.at;
                let bytes = self.take(len)?;
                match std::str::from_utf8(bytes) {
                    Ok(text) => Value::String(text.to_owned()),
                    Err(_) => {
                        return Err(DecodeError {
                            path: String::new(),
                            at,
                            kind: DecodeErrorKind::Utf8,
                        })
                    }
                }
            }
            IdlType::Pubkey => Value::Pubkey(Pubkey::new(self.array()?)),
            IdlType::Option(inner) => {
                let at = self.at;
                let tag = self.array::<1>()?[0];
                self.optional(u32::from(tag), at, inner, depth)?
            }
            IdlType::COption(inner) => {
                let at = self.at;
                let tag = self.u32()?;
                self.optional(tag, at, inner, depth)?
            }
            IdlType::Vec(inner) => {
                let len = self.u32()?;
                let size = self.min_size(inner, depth)?;
                let len = self.room(u64::from(len), size)?;
                self.list(inner, len, depth)?
            }
            IdlType::Array(inner, len) => {
                let size = self.min_size(inner, depth)?;
                let len = self.room(*len as u64, size)?;
                self.list(inner, len, depth)?
            }
            IdlType::Defined(name) => match self.idl.types.get(name) {
                None => return Err(self.error(DecodeErrorKind::Undefined(name.clone()))),
                Some(IdlTypeDef::Alias(alias)) => self.value(alias, depth + 1)?,
                Some(IdlTypeDef::Struct(fields)) => self.fields(fields, depth)?,
                Some(IdlTypeDef::Enum(variants)) => {
                    let at = self.at;
                    let index = self.array::<1>()?[0];
                    let Some(variant) = variants.get(usize::from(index)) else {
                        return Err(DecodeError {
                            path: String::new(),
                            at,
                            kind: DecodeErrorKind::Variant {
                                index,
                                count: variants.len(),
                            },
                        });
                    };
                    let fields = self
                        .fields(&variant.fields, depth)
                        .map_err(|e| e.within(&variant.name))?;
                    Value::Enum(variant.name.clone(), Box::new(fields))
                }
            },
        })
    }

    fn optional(
        &mut self,
        tag: u32,
        at: usize,
        inner: &IdlType,
        depth: usize,
    ) -> Result<Value, DecodeError> {
        match tag {
            0 => Ok(Value::Option(None)),
            1 => Ok(Value::Option(Some(Box::new(self.value(inner, depth + 1)?)))),
            other => Err(DecodeError {
                path: String::new(),
                at,
                kind: DecodeErrorKind::OptionTag(other),
            }),
        }
    }

    fn list(&mut self, inner: &IdlType, len: usize, depth: usize) -> Result<Value, DecodeError> {
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            out.push(
                self.value(inner, depth + 1)
                    .map_err(|e| e.within(&format!("[{i}]")))?,
            );
        }
        Ok(Value::List(out))
    }

    /// The fewest bytes a value of `ty` can take: what a length is checked
    /// against before its values are read.
    fn min_size(&self, ty: &IdlType, depth: usize) -> Result<u64, DecodeError> {
        if depth > MAX_DEPTH {
            return Err(self.error(DecodeErrorKind::Depth));
        }
        Ok(match ty {
            IdlType::Bool | IdlType::U8 | IdlType::I8 | IdlType::Option(_) => 1,
            IdlType::U16 | IdlType::I16 => 2,
            IdlType::U32
            | IdlType::I32
            | IdlType::F32
            | IdlType::Bytes
            | IdlType::String
            | IdlType::Vec(_)
            | IdlType::COption(_) => 4,
            IdlType::U64 | IdlType::I64 | IdlType::F64 => 8,
            IdlType::U128 | IdlType::I128 => 16,
            IdlType::Pubkey => 32,
            IdlType::Array(inner, len) => {
                self.min_size(inner, depth + 1)?.saturating_mul(*len as u64)
            }
            IdlType::Defined(name) => match self.idl.types.get(name) {
                None => return Err(self.error(DecodeErrorKind::Undefined(name.clone()))),
                Some(IdlTypeDef::Alias(alias)) => self.min_size(alias, depth + 1)?,
                Some(IdlTypeDef::Enum(_)) => 1,
                Some(IdlTypeDef::Struct(IdlFields::Unit)) => 0,
                Some(IdlTypeDef::Struct(IdlFields::Named(fields))) => {
                    let mut size = 0u64;
                    for field in fields {
                        size = size.saturating_add(self.min_size(&field.ty, depth + 1)?);
                    }
                    size
                }
                Some(IdlTypeDef::Struct(IdlFields::Tuple(types))) => {
                    let mut size = 0u64;
                    for ty in types {
                        size = size.saturating_add(self.min_size(ty, depth + 1)?);
                    }
                    size
                }
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An IDL with the types the tests read.
    fn idl() -> Idl {
        Idl::parse(
            r#"{"metadata": {"name": "t", "version": "0.0.1", "spec": "0.1.0"},
                "instructions": [], "events": [], "types": [
                  {"name": "Pair", "type": {"kind": "struct", "fields": [
                    {"name": "a", "type": "u8"}, {"name": "b", "type": "string"}]}},
                  {"name": "Empty", "type": {"kind": "struct"}},
                  {"name": "Wrapped", "type": {"kind": "struct", "fields": ["u16", "bool"]}},
                  {"name": "Shape", "type": {"kind": "enum", "variants": [
                    {"name": "Dot"},
                    {"name": "Line", "fields": [{"name": "len", "type": "u32"}]},
                    {"name": "Box", "fields": ["u8", "u8"]}]}},
                  {"name": "Alias", "type": {"kind": "type", "alias": {"vec": "u8"}}},
                  {"name": "Nest", "type": {"kind": "struct", "fields": [
                    {"name": "next", "type": {"option": {"defined": {"name": "Nest"}}}}]}}
                ]}"#,
        )
        .unwrap()
    }

    fn read(ty: IdlType, data: &[u8]) -> Result<(Value, usize), DecodeError> {
        read_type(&idl(), &ty, data)
    }

    fn defined(name: &str) -> IdlType {
        IdlType::Defined(name.to_owned())
    }

    #[test]
    fn scalars_read_little_endian() {
        assert_eq!(read(IdlType::U8, &[7]).unwrap(), (Value::U8(7), 1));
        assert_eq!(read(IdlType::I8, &[0xff]).unwrap(), (Value::I8(-1), 1));
        assert_eq!(
            read(IdlType::U16, &[1, 2]).unwrap(),
            (Value::U16(0x0201), 2)
        );
        assert_eq!(
            read(IdlType::U32, &[1, 0, 0, 1]).unwrap(),
            (Value::U32(0x0100_0001), 4)
        );
        assert_eq!(
            read(IdlType::I64, &(-5i64).to_le_bytes()).unwrap(),
            (Value::I64(-5), 8)
        );
        assert_eq!(
            read(IdlType::U128, &u128::MAX.to_le_bytes()).unwrap(),
            (Value::U128(u128::MAX), 16)
        );
        assert_eq!(
            read(IdlType::F64, &1.5f64.to_le_bytes()).unwrap(),
            (Value::F64(1.5), 8)
        );
        let key = [9; 32];
        assert_eq!(
            read(IdlType::Pubkey, &key).unwrap(),
            (Value::Pubkey(Pubkey::new(key)), 32)
        );
    }

    #[test]
    fn a_value_reads_only_its_own_bytes() {
        // What follows is the caller's: an instruction's trailing bytes.
        assert_eq!(
            read(IdlType::U16, &[1, 0, 9, 9]).unwrap(),
            (Value::U16(1), 2)
        );
    }

    #[test]
    fn bools_and_option_tags_are_held_to_zero_and_one() {
        assert_eq!(read(IdlType::Bool, &[1]).unwrap().0, Value::Bool(true));
        assert_eq!(
            read(IdlType::Bool, &[2]).unwrap_err().kind,
            DecodeErrorKind::Bool(2)
        );

        let option = IdlType::Option(Box::new(IdlType::U8));
        assert_eq!(
            read(option.clone(), &[0]).unwrap(),
            (Value::Option(None), 1)
        );
        assert_eq!(
            read(option.clone(), &[1, 4]).unwrap(),
            (Value::Option(Some(Box::new(Value::U8(4)))), 2)
        );
        assert_eq!(
            read(option, &[2, 4]).unwrap_err().kind,
            DecodeErrorKind::OptionTag(2)
        );

        let coption = IdlType::COption(Box::new(IdlType::U8));
        assert_eq!(
            read(coption.clone(), &[1, 0, 0, 0, 4]).unwrap(),
            (Value::Option(Some(Box::new(Value::U8(4)))), 5)
        );
        assert_eq!(
            read(coption, &[1, 0, 0, 1, 4]).unwrap_err().kind,
            DecodeErrorKind::OptionTag(0x0100_0001)
        );
    }

    #[test]
    fn strings_must_be_utf8_and_floats_numbers() {
        assert_eq!(
            read(IdlType::String, &[2, 0, 0, 0, b'h', b'i']).unwrap(),
            (Value::String("hi".into()), 6)
        );
        let error = read(IdlType::String, &[2, 0, 0, 0, 0xff, 0xfe]).unwrap_err();
        assert_eq!((error.kind, error.at), (DecodeErrorKind::Utf8, 4));
        assert_eq!(
            read(IdlType::F32, &f32::NAN.to_le_bytes())
                .unwrap_err()
                .kind,
            DecodeErrorKind::NaN
        );
    }

    #[test]
    fn a_length_is_checked_before_anything_is_allocated() {
        // Four billion values claimed, none there.
        let error = read(
            IdlType::Vec(Box::new(IdlType::Pubkey)),
            &[0xff, 0xff, 0xff, 0xff],
        )
        .unwrap_err();
        assert_eq!(
            error.kind,
            DecodeErrorKind::Short {
                wanted: u64::from(u32::MAX) * 32,
                left: 0
            }
        );
        let error = read(IdlType::Bytes, &[3, 0, 0, 0, 1, 2]).unwrap_err();
        assert_eq!(error.kind, DecodeErrorKind::Short { wanted: 3, left: 2 });
        // A value that takes no bytes would let a length claim anything.
        let error = read(IdlType::Vec(Box::new(defined("Empty"))), &[1, 0, 0, 0]).unwrap_err();
        assert_eq!(error.kind, DecodeErrorKind::ZeroSized(1));
        assert_eq!(
            read(IdlType::Vec(Box::new(defined("Empty"))), &[0, 0, 0, 0])
                .unwrap()
                .0,
            Value::List(Vec::new())
        );
    }

    #[test]
    fn lists_and_arrays_read_their_values() {
        assert_eq!(
            read(
                IdlType::Vec(Box::new(IdlType::U16)),
                &[2, 0, 0, 0, 1, 0, 2, 0]
            )
            .unwrap(),
            (Value::List(vec![Value::U16(1), Value::U16(2)]), 8)
        );
        assert_eq!(
            read(IdlType::Array(Box::new(IdlType::U8), 3), &[1, 2, 3, 4]).unwrap(),
            (
                Value::List(vec![Value::U8(1), Value::U8(2), Value::U8(3)]),
                3
            )
        );
        assert_eq!(
            read(IdlType::Bytes, &[2, 0, 0, 0, 1, 2]).unwrap(),
            (Value::Bytes(vec![1, 2]), 6)
        );
    }

    #[test]
    fn defined_types_read_by_their_kind() {
        assert_eq!(
            read(defined("Pair"), &[5, 1, 0, 0, 0, b'x']).unwrap().0,
            Value::Struct(vec![
                ("a".into(), Value::U8(5)),
                ("b".into(), Value::String("x".into())),
            ])
        );
        assert_eq!(
            read(defined("Wrapped"), &[1, 0, 1]).unwrap().0,
            Value::Tuple(vec![Value::U16(1), Value::Bool(true)])
        );
        assert_eq!(
            read(defined("Empty"), &[]).unwrap(),
            (Value::Struct(Vec::new()), 0)
        );
        assert_eq!(
            read(defined("Shape"), &[0]).unwrap().0,
            Value::Enum("Dot".into(), Box::new(Value::Struct(Vec::new())))
        );
        assert_eq!(
            read(defined("Shape"), &[1, 9, 0, 0, 0]).unwrap().0,
            Value::Enum(
                "Line".into(),
                Box::new(Value::Struct(vec![("len".into(), Value::U32(9))]))
            )
        );
        assert_eq!(
            read(defined("Shape"), &[2, 3, 4]).unwrap().0,
            Value::Enum(
                "Box".into(),
                Box::new(Value::Tuple(vec![Value::U8(3), Value::U8(4)]))
            )
        );
        assert_eq!(
            read(defined("Shape"), &[3]).unwrap_err().kind,
            DecodeErrorKind::Variant { index: 3, count: 3 }
        );
        assert_eq!(
            read(defined("Alias"), &[1, 0, 0, 0, 7]).unwrap().0,
            Value::List(vec![Value::U8(7)])
        );
        assert_eq!(
            read(defined("Nowhere"), &[]).unwrap_err().kind,
            DecodeErrorKind::Undefined("Nowhere".into())
        );
    }

    #[test]
    fn nesting_is_bounded() {
        // Each level takes one byte, so only the bound stops this.
        let deep = vec![1; 1000];
        assert_eq!(
            read(defined("Nest"), &deep).unwrap_err().kind,
            DecodeErrorKind::Depth
        );
        let shallow = [1, 1, 0];
        assert!(read(defined("Nest"), &shallow).is_ok());
    }

    #[test]
    fn an_error_says_where_it_is() {
        let fields = [IdlField {
            name: "pairs".into(),
            ty: IdlType::Vec(Box::new(defined("Pair"))),
        }];
        // Two pairs; the second's string is cut short.
        let data = [2, 0, 0, 0, 1, 0, 0, 0, 0, 2, 5, 0, 0, 0, b'a'];
        let error = read_fields(&idl(), &fields, &data).unwrap_err();
        assert_eq!(error.path, "pairs[1].b");
        assert_eq!(error.kind, DecodeErrorKind::Short { wanted: 5, left: 1 });
        assert_eq!(
            error.to_string(),
            "pairs[1].b: 5 bytes wanted, 1 left (at byte 14)"
        );
    }

    #[test]
    fn no_input_panics() {
        // Every prefix and every single-byte change of a valid value reads to
        // a value or an error.
        let idl = idl();
        let ty = IdlType::Vec(Box::new(defined("Pair")));
        let valid = [2, 0, 0, 0, 1, 1, 0, 0, 0, b'a', 2, 2, 0, 0, 0, b'b', b'c'];
        assert!(read_type(&idl, &ty, &valid).is_ok());
        for cut in 0..valid.len() {
            let _ = read_type(&idl, &ty, &valid[..cut]);
        }
        for i in 0..valid.len() {
            for byte in [0, 1, 2, 0x7f, 0x80, 0xff] {
                let mut changed = valid;
                changed[i] = byte;
                let _ = read_type(&idl, &ty, &changed);
            }
        }
    }
}
