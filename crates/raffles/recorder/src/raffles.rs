//! The raffles program's instructions, built with the typed client the way
//! raffles-program's own tests build them (`tests/integration/harness.rs`).

use raffles_client::{
    anchor_lang::{InstructionData, ToAccountMetas},
    client::{accounts, args},
    pda,
    types::{ConfigSettings, ConfigUpdate, RaffleTerms},
    ID,
};
use solana_instruction::{AccountMeta, Instruction};
use solana_pubkey::Pubkey;

const SYSTEM: Pubkey = solana_system_interface::program::ID;
const TOKEN: Pubkey = spl_token_interface::ID;
const ASSOCIATED_TOKEN: Pubkey = spl_associated_token_account_interface::program::ID;

/// `PrizeKind`s, as the program numbers them.
pub const PRIZE_MINT: u8 = 1;
pub const PRIZE_CORE_COLLECTION: u8 = 2;

fn instruction(data: Vec<u8>, accounts: Vec<AccountMeta>) -> Instruction {
    Instruction {
        program_id: ID,
        accounts,
        data,
    }
}

fn event_authority() -> Pubkey {
    pda::event_authority().0
}

pub fn init_config(authority: Pubkey, settings: ConfigSettings) -> Instruction {
    instruction(
        args::InitConfig { settings }.data(),
        accounts::InitConfig {
            authority,
            config: pda::config().0,
            program_data: pda::program_data().0,
            system_program: SYSTEM,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn update_config(authority: Pubkey, update: ConfigUpdate) -> Instruction {
    instruction(
        args::UpdateConfig { update }.data(),
        accounts::UpdateConfig {
            authority,
            config: pda::config().0,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn set_authority(authority: Pubkey, new_authority: Pubkey) -> Instruction {
    instruction(
        args::SetAuthority { new_authority }.data(),
        accounts::SetAuthority {
            authority,
            config: pda::config().0,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn accept_authority(new_authority: Pubkey) -> Instruction {
    instruction(
        args::AcceptAuthority {}.data(),
        accounts::AcceptAuthority {
            new_authority,
            config: pda::config().0,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

/// `text`, padded with zero bytes: a creator's label.
pub fn label(text: &str) -> [u8; 32] {
    let mut label = [0; 32];
    label[..text.len()].copy_from_slice(text.as_bytes());
    label
}

pub fn creator_add(authority: Pubkey, wallet: Pubkey, label: [u8; 32]) -> Instruction {
    instruction(
        args::CreatorAdd { wallet, label }.data(),
        accounts::CreatorAdd {
            authority,
            config: pda::config().0,
            creator_entry: pda::creator_entry(&wallet).0,
            system_program: SYSTEM,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn creator_remove(authority: Pubkey, wallet: Pubkey) -> Instruction {
    instruction(
        args::CreatorRemove { wallet }.data(),
        accounts::CreatorRemove {
            authority,
            config: pda::config().0,
            creator_entry: pda::creator_entry(&wallet).0,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn allowlist_add(authority: Pubkey, kind: u8, address: Pubkey) -> Instruction {
    instruction(
        args::AllowlistAdd { kind, address }.data(),
        accounts::AllowlistAdd {
            authority,
            config: pda::config().0,
            prize_entry: pda::prize_entry(kind, &address).0,
            prize: address,
            system_program: SYSTEM,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn allowlist_remove(authority: Pubkey, kind: u8, address: Pubkey) -> Instruction {
    instruction(
        args::AllowlistRemove { kind, address }.data(),
        accounts::AllowlistRemove {
            authority,
            config: pda::config().0,
            prize_entry: pda::prize_entry(kind, &address).0,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

/// A raffle of `prize_amount` of the token `prize_mint`, which a `Mint`
/// entry admits. `registered` passes the creator's registry entry; the
/// authority creates without one. The prize's metadata, which only a
/// `Collection` entry reads, is left out.
// `raffle_nonce`, not `nonce`: CodeQL reads a literal passed to a parameter
// named `nonce` as a hard-coded cryptographic nonce.
pub fn create_raffle(
    creator: Pubkey,
    registered: bool,
    raffle_nonce: u64,
    prize_mint: Pubkey,
    prize_amount: u64,
    terms: RaffleTerms,
) -> Instruction {
    let raffle = pda::raffle(&creator, raffle_nonce).0;
    instruction(
        args::CreateRaffle {
            nonce: raffle_nonce,
            prize_amount,
            terms,
        }
        .data(),
        accounts::CreateRaffle {
            creator,
            config: pda::config().0,
            creator_entry: registered.then(|| pda::creator_entry(&creator).0),
            prize_entry: pda::prize_entry(PRIZE_MINT, &prize_mint).0,
            raffle,
            vault: pda::vault(&raffle).0,
            prize_mint,
            prize_metadata: None,
            creator_token: pda::token_account(&creator, &prize_mint).0,
            escrow: pda::token_escrow(&raffle, &prize_mint).0,
            token_program: TOKEN,
            associated_token_program: ASSOCIATED_TOKEN,
            system_program: SYSTEM,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

/// A raffle of the Core asset `prize_asset`, of `collection`, which a
/// `CoreCollection` entry admits.
// `raffle_nonce`: see `create_raffle`.
pub fn create_core_raffle(
    creator: Pubkey,
    registered: bool,
    raffle_nonce: u64,
    prize_asset: Pubkey,
    collection: Pubkey,
    terms: RaffleTerms,
) -> Instruction {
    let raffle = pda::raffle(&creator, raffle_nonce).0;
    instruction(
        args::CreateCoreRaffle {
            nonce: raffle_nonce,
            terms,
        }
        .data(),
        accounts::CreateCoreRaffle {
            creator,
            config: pda::config().0,
            creator_entry: registered.then(|| pda::creator_entry(&creator).0),
            prize_entry: pda::prize_entry(PRIZE_CORE_COLLECTION, &collection).0,
            raffle,
            vault: pda::vault(&raffle).0,
            prize_asset,
            prize_collection: collection,
            mpl_core_program: mpl_core::ID,
            system_program: SYSTEM,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

/// One NFT of a claim: its rule, the NFT its receipt derives from, and the
/// accounts it brings.
#[derive(Clone)]
pub struct Nft {
    pub rule_index: u8,
    pub mint: Pubkey,
    pub accounts: Vec<Pubkey>,
}

impl Nft {
    /// A Token Metadata NFT: its holder's token account, then its metadata.
    pub fn token(rule_index: u8, holder: &Pubkey, mint: &Pubkey) -> Self {
        Nft {
            rule_index,
            mint: *mint,
            accounts: vec![
                pda::token_account(holder, mint).0,
                pda::token_metadata(mint).0,
            ],
        }
    }

    /// A Core asset: the asset alone.
    pub fn asset(rule_index: u8, asset: &Pubkey) -> Self {
        Nft {
            rule_index,
            mint: *asset,
            accounts: vec![*asset],
        }
    }
}

/// `claim_entries`: each NFT's accounts follow the instruction's own, and its
/// receipt follows them.
pub fn claim_entries(wallet: Pubkey, raffle: Pubkey, nfts: &[Nft]) -> Instruction {
    let mut metas = accounts::ClaimEntries {
        wallet,
        config: pda::config().0,
        raffle,
        entry_position: pda::entry_position(&raffle, &wallet).0,
        system_program: SYSTEM,
        event_authority: event_authority(),
        program: ID,
    }
    .to_account_metas(None);
    for nft in nfts {
        metas.extend(
            nft.accounts
                .iter()
                .map(|&a| AccountMeta::new_readonly(a, false)),
        );
        metas.push(AccountMeta::new(
            pda::entry_receipt(&raffle, &nft.mint).0,
            false,
        ));
    }
    instruction(
        args::ClaimEntries {
            rule_indexes: nfts.iter().map(|nft| nft.rule_index).collect(),
        }
        .data(),
        metas,
    )
}

pub fn request_draw(
    raffle: Pubkey,
    vrf_treasury: Pubkey,
    vrf_previous_request: Option<Pubkey>,
    vrf_request: Pubkey,
    slot: u64,
) -> Instruction {
    instruction(
        args::RequestDraw { slot }.data(),
        accounts::RequestDraw {
            config: pda::config().0,
            raffle,
            vault: pda::vault(&raffle).0,
            slot_hashes: solana_sdk_ids::sysvar::slot_hashes::ID,
            vrf_network_state: pda::vrf_network_state().0,
            vrf_treasury,
            vrf_previous_request,
            vrf_request,
            vrf_program: orao_solana_vrf::ID,
            system_program: SYSTEM,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn fulfill_draw(raffle: Pubkey, vrf_request: Pubkey, entry_position: Pubkey) -> Instruction {
    instruction(
        args::FulfillDraw {}.data(),
        accounts::FulfillDraw {
            raffle,
            vrf_request,
            entry_position,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn cancel_raffle(
    authority: Pubkey,
    raffle: Pubkey,
    vrf_request: Option<Pubkey>,
    reason: u8,
) -> Instruction {
    instruction(
        args::CancelRaffle { reason }.data(),
        accounts::CancelRaffle {
            authority,
            config: pda::config().0,
            raffle,
            vrf_request,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn claim_prize(winner: Pubkey, raffle: Pubkey, prize_mint: Pubkey) -> Instruction {
    instruction(
        args::ClaimPrize {}.data(),
        accounts::ClaimPrize {
            winner,
            raffle,
            prize_mint,
            escrow: pda::token_escrow(&raffle, &prize_mint).0,
            winner_token: pda::token_account(&winner, &prize_mint).0,
            token_program: TOKEN,
            associated_token_program: ASSOCIATED_TOKEN,
            system_program: SYSTEM,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn claim_core_prize(
    winner: Pubkey,
    raffle: Pubkey,
    prize_asset: Pubkey,
    collection: Option<Pubkey>,
) -> Instruction {
    instruction(
        args::ClaimCorePrize {}.data(),
        accounts::ClaimCorePrize {
            winner,
            raffle,
            prize_asset,
            prize_collection: collection,
            mpl_core_program: mpl_core::ID,
            system_program: SYSTEM,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn reclaim_prize(
    caller: Pubkey,
    raffle: Pubkey,
    creator: Pubkey,
    prize_mint: Pubkey,
) -> Instruction {
    instruction(
        args::ReclaimPrize {}.data(),
        accounts::ReclaimPrize {
            caller,
            raffle,
            creator,
            prize_mint,
            escrow: pda::token_escrow(&raffle, &prize_mint).0,
            creator_token: pda::token_account(&creator, &prize_mint).0,
            token_program: TOKEN,
            associated_token_program: ASSOCIATED_TOKEN,
            system_program: SYSTEM,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn reclaim_core_prize(
    caller: Pubkey,
    raffle: Pubkey,
    creator: Pubkey,
    prize_asset: Pubkey,
    collection: Option<Pubkey>,
) -> Instruction {
    instruction(
        args::ReclaimCorePrize {}.data(),
        accounts::ReclaimCorePrize {
            caller,
            raffle,
            creator,
            prize_asset,
            prize_collection: collection,
            mpl_core_program: mpl_core::ID,
            system_program: SYSTEM,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

/// The entry accounts of `wallet` in `raffle`, as a close takes them: its
/// position, then the receipt of each of `nfts`, each with the wallet.
pub fn entry_accounts(raffle: &Pubkey, wallet: &Pubkey, nfts: &[Pubkey]) -> Vec<(Pubkey, Pubkey)> {
    std::iter::once(pda::entry_position(raffle, wallet).0)
        .chain(nfts.iter().map(|nft| pda::entry_receipt(raffle, nft).0))
        .map(|entry| (entry, *wallet))
        .collect()
}

/// `close_entry_accounts`: each entry account, writable, with its wallet
/// after it, writable too.
pub fn close_entry_accounts(raffle: Pubkey, closes: &[(Pubkey, Pubkey)]) -> Instruction {
    let mut metas = accounts::CloseEntryAccounts {
        raffle,
        event_authority: event_authority(),
        program: ID,
    }
    .to_account_metas(None);
    for &(entry, wallet) in closes {
        metas.push(AccountMeta::new(entry, false));
        metas.push(AccountMeta::new(wallet, false));
    }
    instruction(args::CloseEntryAccounts {}.data(), metas)
}

pub fn close_raffle(raffle: Pubkey, creator: Pubkey, prize_mint: Pubkey) -> Instruction {
    instruction(
        args::CloseRaffle {}.data(),
        accounts::CloseRaffle {
            raffle,
            creator,
            vault: pda::vault(&raffle).0,
            prize_mint,
            escrow: pda::token_escrow(&raffle, &prize_mint).0,
            token_program: TOKEN,
            system_program: SYSTEM,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}

pub fn close_core_raffle(raffle: Pubkey, creator: Pubkey) -> Instruction {
    instruction(
        args::CloseCoreRaffle {}.data(),
        accounts::CloseCoreRaffle {
            raffle,
            creator,
            vault: pda::vault(&raffle).0,
            system_program: SYSTEM,
            event_authority: event_authority(),
            program: ID,
        }
        .to_account_metas(None),
    )
}
