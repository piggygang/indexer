//! The program's IDL, read strictly: what this crate knows the program by.
//!
//! The IDL of record is `idls/raffles.json` of the program's release, which
//! `raffles-client` carries byte for byte as `raffles_client::IDL`
//! (docs/releases.md in the program's repository). Everything the decoder
//! knows about a byte — which instruction or event it starts, what follows,
//! which account is which — comes from it, so a release that changes the
//! interface changes what is decoded by a bump of one line in `Cargo.toml`.
//!
//! The reader takes the part of Anchor's IDL format (spec `0.1.0`) the
//! program uses, and the rest of the type grammar a later release could
//! reach for, and refuses anything else outright: generics, a layout other
//! than Borsh, two discriminators of which one starts the other. A pinned IDL
//! it cannot read fails `cargo test`, never a decode.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use serde_json::Value as Json;

/// The data an Anchor event instruction starts with: `EVENT_IX_TAG`, little
/// endian (`e445a52e51cb9a1d`). Anchor's, not the program's: the IDL doesn't
/// carry it (docs/events.md, section 1). The event's own discriminator
/// follows it.
pub const EVENT_TAG: [u8; 8] = [0xe4, 0x45, 0xa5, 0x2e, 0x51, 0xcb, 0x9a, 0x1d];

/// The IDL format this reader knows: `metadata.spec`.
const SPEC: &str = "0.1.0";

/// The program's IDL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Idl {
    /// `metadata.name`.
    pub name: String,
    /// `metadata.version`: the release, without the `v`.
    pub version: String,
    pub instructions: Vec<IdlInstruction>,
    pub events: Vec<IdlEvent>,
    /// Every type by name: the events' layouts among them, under the
    /// event's own name.
    pub types: BTreeMap<String, IdlTypeDef>,
    pub constants: Vec<IdlConstant>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdlInstruction {
    pub name: String,
    pub discriminator: Vec<u8>,
    /// The accounts the instruction names, in the order it takes them. More
    /// may follow them: the IDL can't list an instruction's remaining
    /// accounts.
    pub accounts: Vec<IdlAccount>,
    /// The arguments, Borsh-encoded in this order after the discriminator.
    pub args: Vec<IdlField>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdlAccount {
    /// The account's name. One of a nested group of accounts is named
    /// `group.name`.
    pub name: String,
    pub writable: bool,
    pub signer: bool,
    /// An account the caller may leave out: Anchor then takes the program's
    /// own address in its place.
    pub optional: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdlEvent {
    pub name: String,
    pub discriminator: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdlConstant {
    pub name: String,
    pub ty: IdlType,
    /// As the IDL writes it: a number, or a byte string's `[1, 2, …]`.
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdlField {
    pub name: String,
    pub ty: IdlType,
}

/// A field's type, in the IDL's grammar.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdlType {
    Bool,
    U8,
    I8,
    U16,
    I16,
    U32,
    I32,
    F32,
    U64,
    I64,
    F64,
    U128,
    I128,
    /// A `u32` length, then that many bytes.
    Bytes,
    /// A `u32` length, then that many bytes of UTF-8.
    String,
    Pubkey,
    /// A `u8` tag, 0 or 1, then the value when it is 1.
    Option(Box<IdlType>),
    /// A `u32` tag, 0 or 1, then the value when it is 1.
    COption(Box<IdlType>),
    /// A `u32` length, then that many values.
    Vec(Box<IdlType>),
    /// A fixed number of values, with no length.
    Array(Box<IdlType>, usize),
    /// A type of [`Idl::types`], by name.
    Defined(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdlTypeDef {
    Struct(IdlFields),
    /// A `u8` variant index, then that variant's fields.
    Enum(Vec<IdlVariant>),
    Alias(IdlType),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdlFields {
    Named(Vec<IdlField>),
    Tuple(Vec<IdlType>),
    Unit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdlVariant {
    pub name: String,
    pub fields: IdlFields,
}

/// An IDL this reader can't read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("IDL: {0}")]
pub struct IdlError(String);

fn error<T>(message: impl Into<String>) -> Result<T, IdlError> {
    Err(IdlError(message.into()))
}

impl Idl {
    /// The IDL of the release `Cargo.toml` pins, read once.
    pub fn pinned() -> Result<&'static Idl, IdlError> {
        static PINNED: OnceLock<Result<Idl, IdlError>> = OnceLock::new();
        PINNED
            .get_or_init(|| Idl::parse(raffles_client::IDL))
            .as_ref()
            .map_err(Clone::clone)
    }

    /// Reads an IDL from its JSON text.
    pub fn parse(text: &str) -> Result<Self, IdlError> {
        let json: Json = serde_json::from_str(text).or_else(|e| error(format!("not JSON: {e}")))?;
        let metadata = json.get("metadata");
        let text_at = |value: Option<&Json>, what: &str| -> Result<String, IdlError> {
            match value.and_then(Json::as_str) {
                Some(text) => Ok(text.to_owned()),
                None => error(format!("no {what}")),
            }
        };
        let spec = text_at(metadata.and_then(|m| m.get("spec")), "metadata.spec")?;
        if spec != SPEC {
            return error(format!(
                "metadata.spec is {spec:?}; this reader knows {SPEC:?}"
            ));
        }

        // A name defined twice is refused, rather than letting the order of
        // the definitions pick the layout.
        let mut types = BTreeMap::new();
        for def in list(&json, "types")? {
            let name = text_at(def.get("name"), "type name")?;
            let parsed = type_def(def).map_err(|e| IdlError(format!("type {name}: {}", e.0)))?;
            if types.insert(name.clone(), parsed).is_some() {
                return error(format!("type {name} is defined twice"));
            }
        }

        let instructions = list(&json, "instructions")?
            .iter()
            .map(|ix| {
                let name = text_at(ix.get("name"), "instruction name")?;
                let context = |e: IdlError| IdlError(format!("instruction {name}: {}", e.0));
                let mut accounts = Vec::new();
                for item in list(ix, "accounts").map_err(context)? {
                    flatten_account(item, "", &mut accounts).map_err(context)?;
                }
                let args = list(ix, "args")
                    .map_err(context)?
                    .iter()
                    .map(field)
                    .collect::<Result<_, _>>()
                    .map_err(context)?;
                Ok(IdlInstruction {
                    discriminator: discriminator(ix).map_err(context)?,
                    name,
                    accounts,
                    args,
                })
            })
            .collect::<Result<Vec<_>, IdlError>>()?;

        let events = list(&json, "events")?
            .iter()
            .map(|event| {
                let name = text_at(event.get("name"), "event name")?;
                let discriminator =
                    discriminator(event).map_err(|e| IdlError(format!("event {name}: {}", e.0)))?;
                Ok(IdlEvent {
                    name,
                    discriminator,
                })
            })
            .collect::<Result<Vec<_>, IdlError>>()?;

        let constants = list(&json, "constants")?
            .iter()
            .map(|constant| {
                let name = text_at(constant.get("name"), "constant name")?;
                Ok(IdlConstant {
                    ty: ty(constant.get("type").unwrap_or(&Json::Null))
                        .map_err(|e| IdlError(format!("constant {name}: {}", e.0)))?,
                    value: text_at(constant.get("value"), "constant value")?,
                    name,
                })
            })
            .collect::<Result<Vec<_>, IdlError>>()?;

        let idl = Idl {
            name: text_at(metadata.and_then(|m| m.get("name")), "metadata.name")?,
            version: text_at(metadata.and_then(|m| m.get("version")), "metadata.version")?,
            instructions,
            events,
            types,
            constants,
        };
        idl.check()?;
        Ok(idl)
    }

    /// The instruction `data` starts with, by its discriminator.
    pub fn instruction(&self, data: &[u8]) -> Option<&IdlInstruction> {
        self.instructions
            .iter()
            .find(|ix| data.starts_with(&ix.discriminator))
    }

    /// The event `data` starts with, by its discriminator: `data` is what
    /// follows [`EVENT_TAG`].
    pub fn event(&self, data: &[u8]) -> Option<&IdlEvent> {
        self.events
            .iter()
            .find(|event| data.starts_with(&event.discriminator))
    }

    /// The fields of the event called `name`, in order: its layout is the
    /// type of the same name.
    pub fn event_fields(&self, name: &str) -> Option<&[IdlField]> {
        match self.types.get(name)? {
            IdlTypeDef::Struct(IdlFields::Named(fields)) => Some(fields),
            IdlTypeDef::Struct(IdlFields::Unit) => Some(&[]),
            _ => None,
        }
    }

    /// The bytes of a constant the IDL writes as `[1, 2, …]`: a seed prefix.
    pub fn constant_bytes(&self, name: &str) -> Option<Vec<u8>> {
        let constant = self.constants.iter().find(|c| c.name == name)?;
        if constant.ty != IdlType::Bytes {
            return None;
        }
        serde_json::from_str(&constant.value).ok()
    }

    /// What every reader relies on and the format alone doesn't promise.
    fn check(&self) -> Result<(), IdlError> {
        // A discriminator that starts another would make the first match
        // depend on the order of the list. Within instructions, within
        // events; and no instruction may start the way an event does.
        let disjoint = |kind: &str, names: &[(&str, &[u8])]| -> Result<(), IdlError> {
            for (i, (a, da)) in names.iter().enumerate() {
                if da.is_empty() {
                    return error(format!("{kind} {a} has an empty discriminator"));
                }
                for (b, db) in names.iter().skip(i + 1) {
                    if da.starts_with(db) || db.starts_with(da) {
                        return error(format!("{kind}s {a} and {b} share a discriminator prefix"));
                    }
                }
            }
            Ok(())
        };
        let instructions: Vec<_> = self
            .instructions
            .iter()
            .map(|ix| (ix.name.as_str(), ix.discriminator.as_slice()))
            .collect();
        disjoint("instruction", &instructions)?;
        let events: Vec<_> = self
            .events
            .iter()
            .map(|e| (e.name.as_str(), e.discriminator.as_slice()))
            .collect();
        disjoint("event", &events)?;
        for (name, discriminator) in &instructions {
            if EVENT_TAG.starts_with(discriminator) || discriminator.starts_with(&EVENT_TAG) {
                return error(format!("instruction {name} starts like an event"));
            }
        }

        // Every name a layout reaches has a definition, and every event has
        // its layout.
        let mut reached = Vec::new();
        for ix in &self.instructions {
            reached.extend(ix.args.iter().map(|arg| &arg.ty));
        }
        for def in self.types.values() {
            match def {
                IdlTypeDef::Struct(fields) => reached.extend(fields.types()),
                IdlTypeDef::Enum(variants) => {
                    for variant in variants {
                        reached.extend(variant.fields.types());
                    }
                }
                IdlTypeDef::Alias(alias) => reached.push(alias),
            }
        }
        for ty in reached {
            for name in ty.defined_names() {
                if !self.types.contains_key(name) {
                    return error(format!("type {name} is used and not defined"));
                }
            }
        }
        for event in &self.events {
            if self.event_fields(&event.name).is_none() {
                return error(format!("event {} has no struct layout", event.name));
            }
        }
        Ok(())
    }
}

impl IdlFields {
    fn types(&self) -> Vec<&IdlType> {
        match self {
            IdlFields::Named(fields) => fields.iter().map(|f| &f.ty).collect(),
            IdlFields::Tuple(types) => types.iter().collect(),
            IdlFields::Unit => Vec::new(),
        }
    }
}

impl IdlType {
    /// The names of [`IdlType::Defined`] types this one reaches.
    fn defined_names(&self) -> Vec<&str> {
        match self {
            IdlType::Defined(name) => vec![name],
            IdlType::Option(inner)
            | IdlType::COption(inner)
            | IdlType::Vec(inner)
            | IdlType::Array(inner, _) => inner.defined_names(),
            _ => Vec::new(),
        }
    }
}

fn list<'a>(json: &'a Json, key: &str) -> Result<&'a [Json], IdlError> {
    match json.get(key) {
        None => Ok(&[]),
        Some(Json::Array(items)) => Ok(items),
        Some(_) => error(format!("{key} is not a list")),
    }
}

fn discriminator(item: &Json) -> Result<Vec<u8>, IdlError> {
    let Some(bytes) = item.get("discriminator").and_then(Json::as_array) else {
        return error("no discriminator");
    };
    bytes
        .iter()
        .map(|byte| {
            byte.as_u64()
                .and_then(|b| u8::try_from(b).ok())
                .ok_or_else(|| IdlError("a discriminator byte is not a byte".into()))
        })
        .collect()
}

fn flatten_account(item: &Json, prefix: &str, out: &mut Vec<IdlAccount>) -> Result<(), IdlError> {
    let Some(name) = item.get("name").and_then(Json::as_str) else {
        return error("an account has no name");
    };
    let name = format!("{prefix}{name}");
    if item.get("accounts").is_some() {
        for nested in list(item, "accounts")? {
            flatten_account(nested, &format!("{name}."), out)?;
        }
        return Ok(());
    }
    let flag = |key: &str| match item.get(key) {
        None => Ok(false),
        Some(Json::Bool(value)) => Ok(*value),
        Some(_) => error(format!("account {name}: {key} is not true or false")),
    };
    out.push(IdlAccount {
        writable: flag("writable")?,
        signer: flag("signer")?,
        optional: flag("optional")?,
        name,
    });
    Ok(())
}

fn field(json: &Json) -> Result<IdlField, IdlError> {
    let Some(name) = json.get("name").and_then(Json::as_str) else {
        return error("a field has no name");
    };
    let ty = ty(json.get("type").unwrap_or(&Json::Null))
        .map_err(|e| IdlError(format!("field {name}: {}", e.0)))?;
    Ok(IdlField {
        name: name.to_owned(),
        ty,
    })
}

fn fields(json: Option<&Json>) -> Result<IdlFields, IdlError> {
    let items = match json {
        None => return Ok(IdlFields::Unit),
        Some(Json::Array(items)) => items,
        Some(_) => return error("fields that are not a list"),
    };
    if items.is_empty() {
        return Ok(IdlFields::Unit);
    }
    // Named fields are objects with a name; a tuple's are bare types.
    if items.iter().all(|item| item.get("name").is_some()) {
        items
            .iter()
            .map(field)
            .collect::<Result<_, _>>()
            .map(IdlFields::Named)
    } else {
        items
            .iter()
            .map(ty)
            .collect::<Result<_, _>>()
            .map(IdlFields::Tuple)
    }
}

fn type_def(json: &Json) -> Result<IdlTypeDef, IdlError> {
    if let Some(serialization) = json.get("serialization").and_then(Json::as_str) {
        if serialization != "borsh" {
            return error(format!("serialization {serialization} is not Borsh"));
        }
    }
    if json
        .get("generics")
        .and_then(Json::as_array)
        .is_some_and(|generics| !generics.is_empty())
    {
        return error("generic types are not read");
    }
    let Some(body) = json.get("type") else {
        return error("no type");
    };
    match body.get("kind").and_then(Json::as_str) {
        Some("struct") => fields(body.get("fields")).map(IdlTypeDef::Struct),
        Some("enum") => {
            let Some(variants) = body.get("variants").and_then(Json::as_array) else {
                return error("an enum without variants");
            };
            if variants.len() > usize::from(u8::MAX) + 1 {
                return error("an enum with more variants than a byte numbers");
            }
            variants
                .iter()
                .map(|variant| {
                    let Some(name) = variant.get("name").and_then(Json::as_str) else {
                        return error("a variant has no name");
                    };
                    Ok(IdlVariant {
                        name: name.to_owned(),
                        fields: fields(variant.get("fields"))?,
                    })
                })
                .collect::<Result<_, _>>()
                .map(IdlTypeDef::Enum)
        }
        Some("type") => ty(body.get("alias").unwrap_or(&Json::Null)).map(IdlTypeDef::Alias),
        other => error(format!("unknown type kind {other:?}")),
    }
}

fn ty(json: &Json) -> Result<IdlType, IdlError> {
    if let Some(name) = json.as_str() {
        return Ok(match name {
            "bool" => IdlType::Bool,
            "u8" => IdlType::U8,
            "i8" => IdlType::I8,
            "u16" => IdlType::U16,
            "i16" => IdlType::I16,
            "u32" => IdlType::U32,
            "i32" => IdlType::I32,
            "f32" => IdlType::F32,
            "u64" => IdlType::U64,
            "i64" => IdlType::I64,
            "f64" => IdlType::F64,
            "u128" => IdlType::U128,
            "i128" => IdlType::I128,
            "bytes" => IdlType::Bytes,
            "string" => IdlType::String,
            "pubkey" => IdlType::Pubkey,
            other => return error(format!("unknown type {other}")),
        });
    }
    let Some(object) = json.as_object() else {
        return error(format!("unknown type {json}"));
    };
    let [(kind, inner)] = object.iter().collect::<Vec<_>>()[..] else {
        return error(format!("unknown type {json}"));
    };
    match kind.as_str() {
        "option" => Ok(IdlType::Option(Box::new(ty(inner)?))),
        "coption" => Ok(IdlType::COption(Box::new(ty(inner)?))),
        "vec" => Ok(IdlType::Vec(Box::new(ty(inner)?))),
        "array" => {
            let (Some(element), Some(len)) = (inner.get(0), inner.get(1).and_then(Json::as_u64))
            else {
                return error(format!("an array of no fixed length: {inner}"));
            };
            let len = usize::try_from(len).or_else(|_| error("an array too long"))?;
            Ok(IdlType::Array(Box::new(ty(element)?), len))
        }
        "defined" => {
            if inner
                .get("generics")
                .and_then(Json::as_array)
                .is_some_and(|generics| !generics.is_empty())
            {
                return error("generic types are not read");
            }
            match inner.get("name").and_then(Json::as_str).or(inner.as_str()) {
                Some(name) => Ok(IdlType::Defined(name.to_owned())),
                None => error(format!("a defined type without a name: {inner}")),
            }
        }
        other => error(format!("unknown type {other}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The smallest IDL the reader takes, with whatever is spliced in.
    fn idl(extra: &str) -> String {
        format!(
            r#"{{"address": "SYN", "metadata": {{"name": "t", "version": "0.0.1", "spec": "0.1.0"}},
                "instructions": [], {extra} "types": []}}"#
        )
    }

    #[test]
    fn the_pinned_idl_is_read_whole() {
        let idl = Idl::pinned().expect("the pinned IDL reads");
        assert_eq!(idl.name, "raffles");
        assert!(!idl.instructions.is_empty() && !idl.events.is_empty());
        // `raffles-client` says which release it is, and its IDL agrees.
        let client: Json = serde_json::from_str(raffles_client::IDL).unwrap();
        assert_eq!(client["metadata"]["version"], raffles_client::VERSION);
        assert_eq!(idl.version, raffles_client::VERSION);
    }

    #[test]
    fn a_format_it_does_not_know_is_refused() {
        let other_spec = idl("").replace(r#""spec": "0.1.0""#, r#""spec": "0.2.0""#);
        assert!(Idl::parse(&other_spec)
            .unwrap_err()
            .0
            .contains("metadata.spec"));
        assert!(Idl::parse("{").is_err());

        let unknown_type =
            idl(r#""events": [], "constants": [{"name": "X", "type": "u256", "value": "1"}],"#);
        assert!(Idl::parse(&unknown_type).unwrap_err().0.contains("u256"));
    }

    #[test]
    fn generics_and_other_layouts_are_refused() {
        let generic = idl("").replace(
            r#""types": []"#,
            r#""types": [{"name": "G", "generics": [{"kind": "type", "name": "T"}],
                          "type": {"kind": "struct", "fields": []}}]"#,
        );
        assert!(Idl::parse(&generic).unwrap_err().0.contains("generic"));

        let zero_copy = idl("").replace(
            r#""types": []"#,
            r#""types": [{"name": "Z", "serialization": "bytemuck",
                          "type": {"kind": "struct", "fields": []}}]"#,
        );
        assert!(Idl::parse(&zero_copy).unwrap_err().0.contains("Borsh"));
    }

    #[test]
    fn discriminators_must_not_start_one_another() {
        let shared = idl("").replace(
            r#""instructions": []"#,
            r#""instructions": [
                {"name": "a", "discriminator": [1, 2], "accounts": [], "args": []},
                {"name": "b", "discriminator": [1, 2, 3], "accounts": [], "args": []}]"#,
        );
        assert!(Idl::parse(&shared).unwrap_err().0.contains("prefix"));

        let like_an_event = idl("").replace(
            r#""instructions": []"#,
            r#""instructions": [
                {"name": "a", "discriminator": [228, 69, 165, 46, 81, 203, 154, 29], "accounts": [], "args": []}]"#,
        );
        assert!(Idl::parse(&like_an_event)
            .unwrap_err()
            .0
            .contains("like an event"));
    }

    #[test]
    fn a_used_type_must_be_defined_and_an_event_must_have_its_layout() {
        let undefined = idl("").replace(
            r#""instructions": []"#,
            r#""instructions": [{"name": "a", "discriminator": [1], "accounts": [],
                "args": [{"name": "x", "type": {"defined": {"name": "Missing"}}}]}]"#,
        );
        assert!(Idl::parse(&undefined).unwrap_err().0.contains("Missing"));

        let no_layout = idl(r#""events": [{"name": "E", "discriminator": [1]}],"#);
        assert!(Idl::parse(&no_layout).unwrap_err().0.contains("layout"));
    }

    #[test]
    fn a_type_defined_twice_is_refused() {
        let twice = idl("").replace(
            r#""types": []"#,
            r#""types": [{"name": "E", "type": {"kind": "struct", "fields": [{"name": "a", "type": "u8"}]}},
                         {"name": "E", "type": {"kind": "struct", "fields": [{"name": "a", "type": "u64"}]}}]"#,
        );
        assert!(Idl::parse(&twice)
            .unwrap_err()
            .0
            .contains("type E is defined twice"));
    }

    #[test]
    fn what_should_be_a_list_or_a_flag_and_is_not_is_refused() {
        // Each would otherwise read as nothing: a unit struct, no accounts,
        // no arguments, or a flag that is false.
        let malformed = [
            (
                r#""types": [{"name": "E", "type": {"kind": "struct", "fields": {"x": "u8"}}}]"#,
                "type E: fields that are not a list",
            ),
            (
                r#""types": [{"name": "E", "type": {"kind": "enum", "variants": [{"name": "V", "fields": "u8"}]}}]"#,
                "type E: fields that are not a list",
            ),
            (
                r#""instructions": [{"name": "a", "discriminator": [1], "accounts": {"name": "x"}, "args": []}]"#,
                "instruction a: accounts is not a list",
            ),
            (
                r#""instructions": [{"name": "a", "discriminator": [1], "accounts": [], "args": {"name": "x"}}]"#,
                "instruction a: args is not a list",
            ),
            (
                r#""instructions": [{"name": "a", "discriminator": [1], "args": [], "accounts": [
                    {"name": "group", "accounts": {"name": "inner"}}]}]"#,
                "instruction a: accounts is not a list",
            ),
            (
                r#""instructions": [{"name": "a", "discriminator": [1], "args": [], "accounts": [
                    {"name": "x", "optional": "true"}]}]"#,
                "instruction a: account x: optional is not true or false",
            ),
        ];
        for (json, expected) in malformed {
            let key = if json.contains(r#""types""#) {
                r#""types": []"#
            } else {
                r#""instructions": []"#
            };
            let refused = Idl::parse(&idl("").replace(key, json)).unwrap_err().0;
            assert_eq!(refused, expected, "{json}");
        }
        // Omitted and empty fields are a unit, as before.
        for unit in [
            r#"{"kind": "struct"}"#,
            r#"{"kind": "struct", "fields": []}"#,
        ] {
            let json = idl("").replace(
                r#""types": []"#,
                &format!(r#""types": [{{"name": "U", "type": {unit}}}]"#),
            );
            let idl = Idl::parse(&json).unwrap();
            assert!(matches!(
                idl.types["U"],
                IdlTypeDef::Struct(IdlFields::Unit)
            ));
        }
    }

    #[test]
    fn nested_accounts_flatten_in_order_under_their_group() {
        let nested = idl("").replace(
            r#""instructions": []"#,
            r#""instructions": [{"name": "a", "discriminator": [1], "args": [], "accounts": [
                {"name": "first", "signer": true},
                {"name": "group", "accounts": [{"name": "inner", "writable": true}, {"name": "other", "optional": true}]},
                {"name": "last"}]}]"#,
        );
        let idl = Idl::parse(&nested).unwrap();
        let names: Vec<_> = idl.instructions[0]
            .accounts
            .iter()
            .map(|a| (a.name.as_str(), a.signer, a.writable, a.optional))
            .collect();
        assert_eq!(
            names,
            [
                ("first", true, false, false),
                ("group.inner", false, true, false),
                ("group.other", false, false, true),
                ("last", false, false, false),
            ]
        );
    }

    #[test]
    fn byte_constants_read_as_bytes() {
        let idl = Idl::parse(&idl(r#""events": [], "constants": [
                {"name": "SEED", "type": "bytes", "value": "[115, 101, 101, 100]"},
                {"name": "N", "type": "u8", "value": "7"}],"#))
        .unwrap();
        assert_eq!(idl.constant_bytes("SEED").as_deref(), Some(&b"seed"[..]));
        assert_eq!(idl.constant_bytes("N"), None, "not a byte string");
        assert_eq!(idl.constant_bytes("NONE"), None);
    }
}
