//! The program's addresses, derived (account model, section 2). Each takes
//! the program's address, which comes from `config/<cluster>/raffles.toml`
//! like every other address here: never from the IDL's `address`, which is
//! where the program was built for and not where it is deployed.
//!
//! Every bump is the canonical one, so each function returns the address
//! with the bump `find_program_address` found for it.

use crate::model::PrizeKind;
use crate::pubkey::Pubkey;

/// The seed prefixes, as the IDL's constants of the same names have them:
/// a test holds the two to each other.
pub const CONFIG_SEED: &[u8] = b"config";
pub const CREATOR_SEED: &[u8] = b"creator";
pub const PRIZE_SEED: &[u8] = b"prize";
pub const RAFFLE_SEED: &[u8] = b"raffle";
pub const VAULT_SEED: &[u8] = b"vault";
pub const POSITION_SEED: &[u8] = b"position";
pub const RECEIPT_SEED: &[u8] = b"receipt";
/// Anchor's, not the program's: the IDL doesn't carry it.
pub const EVENT_AUTHORITY_SEED: &[u8] = b"__event_authority";

/// The program's one `Config`: `[b"config"]`.
pub fn config(program_id: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(&[CONFIG_SEED], program_id)
}

/// A wallet's entry in the creator registry: `[b"creator", wallet]`.
pub fn creator_entry(program_id: &Pubkey, wallet: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(&[CREATOR_SEED, wallet.as_ref()], program_id)
}

/// An entry of the prize allowlist: `[b"prize", [kind], address]`. An
/// address can have an entry of each kind.
pub fn prize_entry(program_id: &Pubkey, kind: PrizeKind, address: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[PRIZE_SEED, &[kind.to_byte()], address.as_ref()],
        program_id,
    )
}

/// A raffle: `[b"raffle", creator, nonce]`, the nonce little-endian. Once a
/// raffle is closed its address can name another with the same creator and
/// nonce, so an address alone doesn't name one raffle in history: the
/// transaction that created it does.
// `raffle_nonce`, not `nonce`: CodeQL reads a literal passed to a parameter
// named `nonce` as a hard-coded cryptographic nonce.
pub fn raffle(program_id: &Pubkey, creator: &Pubkey, raffle_nonce: u64) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[RAFFLE_SEED, creator.as_ref(), &raffle_nonce.to_le_bytes()],
        program_id,
    )
}

/// A raffle's draw-fee vault: `[b"vault", raffle]`.
pub fn vault(program_id: &Pubkey, raffle: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(&[VAULT_SEED, raffle.as_ref()], program_id)
}

/// A wallet's entries in a raffle: `[b"position", raffle, wallet]`.
pub fn entry_position(program_id: &Pubkey, raffle: &Pubkey, wallet: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(
        &[POSITION_SEED, raffle.as_ref(), wallet.as_ref()],
        program_id,
    )
}

/// The mark that an NFT is entered in a raffle: `[b"receipt", raffle, nft]`,
/// the NFT being a Token Metadata mint or a Core asset. The IDL never lists
/// this account: claims and closes pass it among their remaining accounts.
pub fn entry_receipt(program_id: &Pubkey, raffle: &Pubkey, nft: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(&[RECEIPT_SEED, raffle.as_ref(), nft.as_ref()], program_id)
}

/// The account that signs the program's event instructions:
/// `[b"__event_authority"]`. Only the program can sign for it, which is
/// what makes an event instruction the program's own.
pub fn event_authority(program_id: &Pubkey) -> (Pubkey, u8) {
    Pubkey::find_program_address(&[EVENT_AUTHORITY_SEED], program_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::idl::Idl;

    #[test]
    fn the_seeds_are_the_idls() {
        let idl = Idl::pinned().unwrap();
        for (name, seed) in [
            ("CONFIG_SEED", CONFIG_SEED),
            ("CREATOR_SEED", CREATOR_SEED),
            ("PRIZE_SEED", PRIZE_SEED),
            ("RAFFLE_SEED", RAFFLE_SEED),
            ("VAULT_SEED", VAULT_SEED),
            ("POSITION_SEED", POSITION_SEED),
            ("RECEIPT_SEED", RECEIPT_SEED),
        ] {
            assert_eq!(idl.constant_bytes(name).as_deref(), Some(seed), "{name}");
        }
    }

    #[test]
    fn every_address_is_its_seeds_under_the_program() {
        let program = Pubkey::new([1; 32]);
        let other_program = Pubkey::new([2; 32]);
        let (wallet, nft) = (Pubkey::new([3; 32]), Pubkey::new([4; 32]));
        let raffle_address = raffle(&program, &wallet, 7).0;
        let derived = [
            (config(&program), vec![CONFIG_SEED.to_vec()]),
            (
                creator_entry(&program, &wallet),
                vec![CREATOR_SEED.to_vec(), wallet.to_bytes().to_vec()],
            ),
            (
                prize_entry(&program, PrizeKind::CoreCollection, &nft),
                vec![PRIZE_SEED.to_vec(), vec![2], nft.to_bytes().to_vec()],
            ),
            (
                raffle(&program, &wallet, 7),
                vec![
                    RAFFLE_SEED.to_vec(),
                    wallet.to_bytes().to_vec(),
                    7u64.to_le_bytes().to_vec(),
                ],
            ),
            (
                vault(&program, &raffle_address),
                vec![VAULT_SEED.to_vec(), raffle_address.to_bytes().to_vec()],
            ),
            (
                entry_position(&program, &raffle_address, &wallet),
                vec![
                    POSITION_SEED.to_vec(),
                    raffle_address.to_bytes().to_vec(),
                    wallet.to_bytes().to_vec(),
                ],
            ),
            (
                entry_receipt(&program, &raffle_address, &nft),
                vec![
                    RECEIPT_SEED.to_vec(),
                    raffle_address.to_bytes().to_vec(),
                    nft.to_bytes().to_vec(),
                ],
            ),
            (
                event_authority(&program),
                vec![EVENT_AUTHORITY_SEED.to_vec()],
            ),
        ];
        for ((address, bump), seeds) in derived {
            let mut with_bump: Vec<&[u8]> = seeds.iter().map(Vec::as_slice).collect();
            let bump_seed = [bump];
            with_bump.push(&bump_seed);
            assert_eq!(
                Pubkey::create_program_address(&with_bump, &program),
                Some(address)
            );
            // The program is part of the address.
            assert_ne!(
                Pubkey::create_program_address(&with_bump, &other_program),
                Some(address)
            );
        }
    }

    #[test]
    fn a_nonce_and_a_kind_each_make_another_address() {
        let program = Pubkey::new([1; 32]);
        let (creator, address) = (Pubkey::new([3; 32]), Pubkey::new([4; 32]));
        assert_ne!(
            raffle(&program, &creator, 1).0,
            raffle(&program, &creator, 2).0
        );
        assert_ne!(
            prize_entry(&program, PrizeKind::Collection, &address).0,
            prize_entry(&program, PrizeKind::Mint, &address).0
        );
    }
}
