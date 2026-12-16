//! A 32-byte address, and the program-derived addresses made from one.
//!
//! The rest of the workspace carries addresses as base58 strings, which is
//! what the database stores and the payloads deliver. This crate derives
//! addresses, and a derivation needs the bytes, so it parses each address
//! once, at its edge, and prints it back as the same base58.

use std::fmt;
use std::str::FromStr;

use curve25519_dalek::edwards::CompressedEdwardsY;
use sha2::{Digest, Sha256};

/// A Solana address: an ed25519 public key, or a program-derived address.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Pubkey([u8; 32]);

/// The most seeds a derivation takes, the bump included.
pub const MAX_SEEDS: usize = 16;
/// The longest a single seed may be.
pub const MAX_SEED_LEN: usize = 32;
/// What every program-derived address hashes after its seeds and its program.
const PDA_MARKER: &[u8] = b"ProgramDerivedAddress";

impl Pubkey {
    pub const fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub const fn to_bytes(self) -> [u8; 32] {
        self.0
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Whether the bytes are a point of the ed25519 curve, which is what a
    /// key with a private half is. A program-derived address is exactly an
    /// address that isn't one: nobody can sign for it but its program.
    pub fn is_on_curve(&self) -> bool {
        CompressedEdwardsY(self.0).decompress().is_some()
    }

    /// The address `seeds` derive under `program_id`, or `None` when the
    /// hash lands on the curve, or the seeds are more or longer than Solana
    /// allows. Solana's `create_program_address`, byte for byte:
    /// `sha256(seeds…, program_id, "ProgramDerivedAddress")`.
    pub fn create_program_address(seeds: &[&[u8]], program_id: &Pubkey) -> Option<Pubkey> {
        if seeds.len() > MAX_SEEDS || seeds.iter().any(|seed| seed.len() > MAX_SEED_LEN) {
            return None;
        }
        let mut hasher = Sha256::new();
        for seed in seeds {
            hasher.update(seed);
        }
        hasher.update(program_id.0);
        hasher.update(PDA_MARKER);
        let address = Pubkey(hasher.finalize().into());
        (!address.is_on_curve()).then_some(address)
    }

    /// The program-derived address of `seeds`, and its bump: the first bump
    /// from 255 down that leaves the address off the curve. `None` only for
    /// seeds Solana refuses, or when no bump does, which happens with a
    /// probability of 2⁻²⁵⁶.
    pub fn try_find_program_address(seeds: &[&[u8]], program_id: &Pubkey) -> Option<(Pubkey, u8)> {
        if seeds.len() >= MAX_SEEDS {
            return None;
        }
        (0..=u8::MAX).rev().find_map(|bump| {
            let bump_seed = [bump];
            let mut with_bump = seeds.to_vec();
            with_bump.push(&bump_seed);
            Self::create_program_address(&with_bump, program_id).map(|address| (address, bump))
        })
    }

    /// [`Self::try_find_program_address`] for seeds this crate writes itself,
    /// which Solana always accepts. Like Solana's `find_program_address`, it
    /// panics only when no bump leaves the address off the curve, which
    /// happens with a probability of 2⁻²⁵⁶.
    pub fn find_program_address(seeds: &[&[u8]], program_id: &Pubkey) -> (Pubkey, u8) {
        Self::try_find_program_address(seeds, program_id).expect(
            "seeds within Solana's limits have a bump that leaves the address off the curve",
        )
    }
}

impl AsRef<[u8]> for Pubkey {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl From<[u8; 32]> for Pubkey {
    fn from(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
}

impl fmt::Display for Pubkey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&bs58::encode(self.0).into_string())
    }
}

impl fmt::Debug for Pubkey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Text that isn't a base58 address of 32 bytes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not a base58 32-byte address")]
pub struct ParsePubkeyError;

impl FromStr for Pubkey {
    type Err = ParsePubkeyError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        // A 32-byte value is at most 44 base58 characters; refusing longer
        // text first keeps a pasted blob from being decoded at all.
        if text.len() > 44 {
            return Err(ParsePubkeyError);
        }
        let bytes = bs58::decode(text)
            .into_vec()
            .map_err(|_| ParsePubkeyError)?;
        <[u8; 32]>::try_from(bytes)
            .map(Self)
            .map_err(|_| ParsePubkeyError)
    }
}

impl serde::Serialize for Pubkey {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn synthetic(seed: u8) -> Pubkey {
        Pubkey([seed; 32])
    }

    #[test]
    fn base58_round_trips_and_refuses_what_is_not_an_address() {
        let key = synthetic(7);
        assert_eq!(key.to_string().parse::<Pubkey>(), Ok(key));
        assert_eq!(format!("{key:?}"), key.to_string());
        assert_eq!(
            serde_json::to_value(key).unwrap(),
            serde_json::Value::String(key.to_string())
        );

        // 31 bytes is base58 and still not an address; nor is 0, O, I or l.
        let short = bs58::encode([7u8; 31]).into_string();
        assert_eq!(short.parse::<Pubkey>(), Err(ParsePubkeyError));
        assert_eq!("0OIl".parse::<Pubkey>(), Err(ParsePubkeyError));
        assert_eq!("".parse::<Pubkey>(), Err(ParsePubkeyError));
        assert_eq!("1".repeat(45).parse::<Pubkey>(), Err(ParsePubkeyError));
    }

    /// The curve check is what makes an address program-derived, so it is
    /// held to points whose answer is known without it: the ed25519 base
    /// point, the identity, and a y with no x on the curve.
    #[test]
    fn the_curve_check_knows_a_point_from_a_hash() {
        // The base point's compressed form: y = 4/5, x positive.
        let mut base = [0x66; 32];
        base[0] = 0x58;
        assert!(Pubkey(base).is_on_curve());
        // The identity, (0, 1).
        let mut identity = [0; 32];
        identity[0] = 1;
        assert!(Pubkey(identity).is_on_curve());
        // y = 2: x² = (y² − 1) / (d·y² + 1) has no square root mod p.
        let mut two = [0; 32];
        two[0] = 2;
        assert!(!Pubkey(two).is_on_curve());
    }

    #[test]
    fn a_derived_address_is_off_the_curve_and_its_bump_is_the_first_that_is() {
        let (program, creator) = (synthetic(9), synthetic(3));
        let seeds: [&[u8]; 2] = [b"raffle", creator.as_ref()];
        let (address, bump) = Pubkey::find_program_address(&seeds, &program);

        assert!(!address.is_on_curve());
        assert_eq!(
            Pubkey::create_program_address(&[seeds[0], seeds[1], &[bump]], &program),
            Some(address)
        );
        // Every bump above it lands on the curve: that is why it was skipped.
        for higher in (bump..=u8::MAX).skip(1) {
            assert_eq!(
                Pubkey::create_program_address(&[seeds[0], seeds[1], &[higher]], &program),
                None,
                "bump {higher}"
            );
        }
        // Another program, another address.
        assert_ne!(
            Pubkey::find_program_address(&seeds, &synthetic(10)).0,
            address
        );
    }

    /// `sha256(seeds…, program, marker)`, spelled out with the hasher, so the
    /// order of the three parts is pinned.
    #[test]
    fn create_program_address_hashes_the_seeds_then_the_program_then_the_marker() {
        let program = synthetic(9);
        let found = (0..=u8::MAX).find_map(|bump| {
            let mut hasher = Sha256::new();
            hasher.update(b"config");
            hasher.update([bump]);
            hasher.update(program.as_bytes());
            hasher.update(b"ProgramDerivedAddress");
            let expected = Pubkey(hasher.finalize().into());
            Pubkey::create_program_address(&[b"config", &[bump]], &program)
                .map(|address| (address, expected))
        });
        let (address, expected) = found.expect("some bump is off the curve");
        assert_eq!(address, expected);
    }

    #[test]
    fn seeds_solana_refuses_derive_nothing() {
        let program = synthetic(9);
        let long = [0u8; MAX_SEED_LEN + 1];
        assert_eq!(Pubkey::create_program_address(&[&long], &program), None);
        assert_eq!(Pubkey::try_find_program_address(&[&long], &program), None);

        let seed: &[u8] = b"s";
        let fifteen = [seed; MAX_SEEDS - 1];
        assert!(Pubkey::try_find_program_address(&fifteen, &program).is_some());
        // Sixteen leave no room for the bump.
        let sixteen = [seed; MAX_SEEDS];
        assert_eq!(Pubkey::try_find_program_address(&sixteen, &program), None);
    }
}
