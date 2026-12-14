//! What the raffles need to exist first: pigs of each kind a membership rule
//! names, Core collections and assets, and a token. Made the way
//! raffles-program's tests and fixture set make them
//! (`tests/integration/metaplex.rs`).

use anyhow::Result;
use mpl_core::instructions::{CreateCollectionV2Builder, CreateV2Builder};
use mpl_token_metadata::{
    accounts::{MasterEdition, Metadata},
    instructions::{CreateV1Builder, MintV1Builder, VerifyCreatorV1Builder},
    types::{Creator, PrintSupply, TokenStandard},
};
use solana_keypair::Keypair;
use solana_program_pack::Pack;
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use spl_associated_token_account_interface::{
    address::get_associated_token_address, instruction::create_associated_token_account,
};

use crate::chain::Chain;

const URI: &str = "https://example.com/recorder.json";

/// A Core collection under the payer.
pub fn core_collection(chain: &Chain, name: &str) -> Result<Pubkey> {
    let collection = Keypair::new();
    let create = CreateCollectionV2Builder::new()
        .collection(collection.pubkey())
        .payer(chain.payer.pubkey())
        .name(name.into())
        .uri(URI.into())
        .instruction();
    chain.send(&[create], &[&collection])?;
    Ok(collection.pubkey())
}

/// An asset of `collection` that `owner` holds. The collection's update
/// authority, the payer, signs it in.
pub fn core_asset(chain: &Chain, collection: Pubkey, owner: Pubkey, name: &str) -> Result<Pubkey> {
    let asset = Keypair::new();
    let payer = chain.payer.pubkey();
    let create = CreateV2Builder::new()
        .asset(asset.pubkey())
        .collection(Some(collection))
        .authority(Some(payer))
        .payer(payer)
        .owner(Some(owner))
        .name(name.into())
        .uri(URI.into())
        .instruction();
    chain.send(&[create], &[&asset])?;
    Ok(asset.pubkey())
}

/// A Token Metadata pig that `owner` holds, as mainnet's are: `symbol`, no
/// collection, and `authority` both its update authority and its one
/// creator, verified. Returns the mint.
pub fn piggy(chain: &Chain, authority: &Keypair, symbol: &str, owner: Pubkey) -> Result<Pubkey> {
    let payer = chain.payer.pubkey();
    let mint = Keypair::new();
    let metadata = Metadata::find_pda(&mint.pubkey()).0;
    let master_edition = MasterEdition::find_pda(&mint.pubkey()).0;
    let create = CreateV1Builder::new()
        .metadata(metadata)
        .master_edition(Some(master_edition))
        .mint(mint.pubkey(), true)
        .authority(authority.pubkey())
        .payer(payer)
        .update_authority(authority.pubkey(), true)
        .spl_token_program(Some(spl_token_interface::ID))
        .name(format!("Recorder {symbol}"))
        .symbol(symbol.into())
        .uri(URI.into())
        .seller_fee_basis_points(500)
        // Only its own signature verifies a creator.
        .creators(vec![Creator {
            address: authority.pubkey(),
            verified: false,
            share: 100,
        }])
        .is_mutable(true)
        .token_standard(TokenStandard::NonFungible)
        .print_supply(PrintSupply::Zero)
        .instruction();
    let mint_to = MintV1Builder::new()
        .token(get_associated_token_address(&owner, &mint.pubkey()))
        .token_owner(Some(owner))
        .metadata(metadata)
        .master_edition(Some(master_edition))
        .mint(mint.pubkey())
        .authority(authority.pubkey())
        .payer(payer)
        .spl_token_program(spl_token_interface::ID)
        .spl_ata_program(spl_associated_token_account_interface::program::ID)
        .amount(1)
        .instruction();
    let verify = VerifyCreatorV1Builder::new()
        .authority(authority.pubkey())
        .metadata(metadata)
        .instruction();
    chain.send(&[create, mint_to, verify], &[&mint, authority])?;
    Ok(mint.pubkey())
}

/// A plain SPL token with `decimals`, `amount` of it minted to `owner`'s
/// associated token account. Returns the mint.
pub fn token(chain: &Chain, owner: Pubkey, decimals: u8, amount: u64) -> Result<Pubkey> {
    let payer = chain.payer.pubkey();
    let mint = Keypair::new();
    let space = spl_token_interface::state::Mint::LEN;
    let rent = chain.rpc.get_minimum_balance_for_rent_exemption(space)?;
    let token_account = get_associated_token_address(&owner, &mint.pubkey());
    let instructions = [
        solana_system_interface::instruction::create_account(
            &payer,
            &mint.pubkey(),
            rent,
            space as u64,
            &spl_token_interface::ID,
        ),
        spl_token_interface::instruction::initialize_mint2(
            &spl_token_interface::ID,
            &mint.pubkey(),
            &payer,
            None,
            decimals,
        )?,
        create_associated_token_account(&payer, &owner, &mint.pubkey(), &spl_token_interface::ID),
        spl_token_interface::instruction::mint_to(
            &spl_token_interface::ID,
            &mint.pubkey(),
            &token_account,
            &payer,
            &[],
            amount,
        )?,
    ];
    chain.send(&instructions, &[&mint])?;
    Ok(mint.pubkey())
}
