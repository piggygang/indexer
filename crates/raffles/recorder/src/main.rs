//! Records the PiggyGang Raffles program's transactions on a local validator
//! into `crates/raffles/tests/fixtures`, for the decoder's fixture tests
//! (PIG-119): every instruction of the IDL at least once, a failed
//! transaction, a version-0 transaction with an address lookup table, and the
//! config authority's instructions through a Squads multisig, where the
//! program runs as an inner instruction. See the README.

mod chain;
mod metaplex;
mod orao;
mod raffles;
mod squads;
mod validator;

use std::{env, path::PathBuf};

use anyhow::{bail, Context, Result};
use raffles_client::{
    accounts::{EntryPosition, Raffle},
    anchor_lang::AccountDeserialize,
    pda,
    types::{ConfigSettings, ConfigUpdate, MembershipRule, RaffleTerms},
};
use solana_address_lookup_table_interface::instruction::{
    create_lookup_table, extend_lookup_table,
};
use solana_commitment_config::CommitmentConfig;
use solana_keypair::Keypair;
use solana_message::AddressLookupTableAccount;
use solana_pubkey::Pubkey;
use solana_signature::Signature;
use solana_signer::Signer;

use chain::{Chain, Recorder, SOL};
use orao::Orao;
use raffles::{Nft, PRIZE_CORE_COLLECTION, PRIZE_MINT};
use squads::Vault;
use validator::{read_account, Repo, Validator};

/// The places of the three membership rules: bit `i` of a position's
/// `collections_seen` is rule `i`.
const SOL_GANG: u8 = 0;
const GIRL_GANG: u8 = 1;
const PIGGY_GANG: u8 = 2;

/// `CancelReason::PrizeDefect`.
const PRIZE_DEFECT: u8 = 1;

/// How long the two drawn raffles take entries, from their creation. Every
/// claim on them lands inside it, the version-0 one last, once its lookup
/// table serves: 23 s after the first create, when the committed recordings
/// were made.
const ENTRY_WINDOW_SECS: i64 = 90;

/// The least time left before the version-0 claim is sent.
const CLAIM_MARGIN_SECS: i64 = 5;

const USAGE: &str =
    "usage: raffles-recorder --program-repo <raffles-program checkout, built> [--out <dir>]";

fn main() -> Result<()> {
    let mut program_repo = None;
    let mut out = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../tests/fixtures");
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--program-repo" => program_repo = Some(PathBuf::from(args.next().context(USAGE)?)),
            "--out" => out = PathBuf::from(args.next().context(USAGE)?),
            _ => bail!("{USAGE}"),
        }
    }
    let repo = Repo::open(&program_repo.context(USAGE)?)?;

    // ORAO's network state names its treasury and how many authorities
    // answer; the recorder holds the keys of as many.
    let (_, state, _) = read_account(&repo.fixture("orao/network_state.json"))?;
    let treasury = Pubkey::try_from(&state[40..72])?;
    let count = u32::from_le_bytes(state[80..84].try_into()?) as usize;
    let orao = Orao::new(count, treasury);
    // The program's upgrade authority, and so its config's first authority.
    let admin = Keypair::new();

    // First, so that an output directory the recorder may not write into is
    // refused before the validator starts.
    let mut recorder = Recorder::new(&out)?;
    let validator = Validator::start(&repo, &admin.pubkey(), &orao.authorities)?;
    if let Err(error) = record(&mut recorder, &admin, &orao) {
        eprintln!("the validator's log ends:\n{}", validator.log_tail(40));
        return Err(error);
    }
    recorder.finish(&repo.commit, &Validator::version()?)?;
    println!(
        "wrote {}",
        out.canonicalize()?.join("manifest.json").display()
    );
    Ok(())
}

/// Terms the config admits: the cap and the bonus `update_config` leaves.
fn terms(title: &str, end_ts: i64) -> RaffleTerms {
    RaffleTerms {
        end_ts,
        entry_cap: 8,
        full_gang_bonus: 2,
        rules_hash: [7; 32],
        rules_uri: "https://example.com/recorder/rules.json".into(),
        title: title.into(),
        description: "Recorded on a local validator for the indexer's decoder tests.".into(),
    }
}

fn record(rec: &mut Recorder, admin: &Keypair, orao: &Orao) -> Result<()> {
    let chain = &Chain::new()?;
    let creator = Keypair::new();
    let holder = Keypair::new();
    let other_holder = Keypair::new();
    // The pigs' verified creator and update authority.
    let pigs = Keypair::new();
    for key in [admin, &creator, &holder, &other_holder, &pigs] {
        chain.airdrop(&key.pubkey(), 20 * SOL)?;
    }
    orao.fund(chain)?;

    // Pigs under each rule, the prizes, and the collections they are of.
    let piggy_gang = metaplex::core_collection(chain, "Recorder Piggy Gang")?;
    let core_prizes = metaplex::core_collection(chain, "Recorder Core Prizes")?;
    let sol_gang_pig = metaplex::piggy(chain, &pigs, "PSG", holder.pubkey())?;
    let girl_gang_pig = metaplex::piggy(chain, &pigs, "PGG", holder.pubkey())?;
    let piggy_gang_pig =
        metaplex::core_asset(chain, piggy_gang, holder.pubkey(), "Recorder Pig #1")?;
    let other_pig = metaplex::piggy(chain, &pigs, "PSG", other_holder.pubkey())?;
    let token_prize = metaplex::token(chain, creator.pubkey(), 6, 10_000_000)?;
    let delisted_token = metaplex::token(chain, creator.pubkey(), 0, 1)?;
    let core_prize = metaplex::core_asset(chain, core_prizes, admin.pubkey(), "Recorder Prize #1")?;
    let cancelled_prize =
        metaplex::core_asset(chain, core_prizes, creator.pubkey(), "Recorder Prize #2")?;

    // The config.
    let tm_rule = |symbol: &[u8]| {
        let mut padded = [0; 10];
        padded[..symbol.len()].copy_from_slice(symbol);
        MembershipRule {
            kind: 0,
            address: pigs.pubkey(),
            update_authority: pigs.pubkey(),
            symbol: padded,
        }
    };
    let settings = ConfigSettings {
        paused: false,
        membership_rules: [
            tm_rule(b"PSG"),
            tm_rule(b"PGG"),
            MembershipRule {
                kind: 1,
                address: piggy_gang,
                update_authority: Pubkey::default(),
                symbol: [0; 10],
            },
        ],
        entry_cap: 10,
        full_gang_bonus: 3,
        min_duration: 1,
        max_duration: 86_400,
    };
    let sig = chain.send(&[raffles::init_config(admin.pubkey(), settings)], &[admin])?;
    rec.record(chain, "init_config", &sig)?;
    let update = ConfigUpdate {
        paused: None,
        membership_rules: None,
        entry_cap: Some(8),
        full_gang_bonus: Some(2),
        min_duration: None,
        max_duration: Some(3_600),
    };
    let sig = chain.send(&[raffles::update_config(admin.pubkey(), update)], &[admin])?;
    rec.record(chain, "update_config", &sig)?;

    // The registries.
    let label = raffles::label("Recorder creator");
    let sig = chain.send(
        &[raffles::creator_add(
            admin.pubkey(),
            creator.pubkey(),
            label,
        )],
        &[admin],
    )?;
    rec.record(chain, "creator_add", &sig)?;
    let passing = Keypair::new().pubkey();
    chain.send(
        &[raffles::creator_add(
            admin.pubkey(),
            passing,
            raffles::label("Passing"),
        )],
        &[admin],
    )?;
    let sig = chain.send(
        &[raffles::creator_remove(admin.pubkey(), passing)],
        &[admin],
    )?;
    rec.record(chain, "creator_remove", &sig)?;
    let sig = chain.send(
        &[raffles::allowlist_add(
            admin.pubkey(),
            PRIZE_MINT,
            token_prize,
        )],
        &[admin],
    )?;
    rec.record(chain, "allowlist_add-mint", &sig)?;
    let sig = chain.send(
        &[raffles::allowlist_add(
            admin.pubkey(),
            PRIZE_CORE_COLLECTION,
            core_prizes,
        )],
        &[admin],
    )?;
    rec.record(chain, "allowlist_add-core_collection", &sig)?;
    chain.send(
        &[raffles::allowlist_add(
            admin.pubkey(),
            PRIZE_MINT,
            delisted_token,
        )],
        &[admin],
    )?;
    let sig = chain.send(
        &[raffles::allowlist_remove(
            admin.pubkey(),
            PRIZE_MINT,
            delisted_token,
        )],
        &[admin],
    )?;
    rec.record(chain, "allowlist_remove", &sig)?;

    // Four raffles: a token raffle that is drawn, a Core raffle the authority
    // creates and that is drawn, a token raffle nobody enters, and a Core
    // raffle that is cancelled.
    let now = chain.now()?;
    let drawn_end = now + ENTRY_WINDOW_SECS;
    let token_raffle = pda::raffle(&creator.pubkey(), 1).0;
    let ix = raffles::create_raffle(
        creator.pubkey(),
        true,
        1,
        token_prize,
        1_000_000,
        terms("Recorder token raffle", drawn_end),
    );
    let sig = chain.send(&[ix], &[&creator])?;
    rec.record(chain, "create_raffle", &sig)?;

    let core_raffle = pda::raffle(&admin.pubkey(), 2).0;
    let ix = raffles::create_core_raffle(
        admin.pubkey(),
        false,
        2,
        core_prize,
        core_prizes,
        terms("Recorder Core raffle", drawn_end),
    );
    let sig = chain.send(&[ix], &[admin])?;
    rec.record(chain, "create_core_raffle-by_authority", &sig)?;

    // Read again: the end has to be at least `min_duration` ahead when the
    // create runs.
    let unentered_end = chain.now()? + 10;
    let unentered_raffle = pda::raffle(&creator.pubkey(), 3).0;
    let ix = raffles::create_raffle(
        creator.pubkey(),
        true,
        3,
        token_prize,
        500_000,
        terms("Recorder raffle nobody enters", unentered_end),
    );
    chain.send(&[ix], &[&creator])?;

    let cancelled_raffle = pda::raffle(&creator.pubkey(), 4).0;
    let ix = raffles::create_core_raffle(
        creator.pubkey(),
        true,
        4,
        cancelled_prize,
        core_prizes,
        terms("Recorder raffle to cancel", now + 3_000),
    );
    let sig = chain.send(&[ix], &[&creator])?;
    rec.record(chain, "create_core_raffle", &sig)?;

    // Claims. The holder has a pig under each rule: the Full Gang.
    let full_gang = [
        Nft::token(SOL_GANG, &holder.pubkey(), &sol_gang_pig),
        Nft::token(GIRL_GANG, &holder.pubkey(), &girl_gang_pig),
        Nft::asset(PIGGY_GANG, &piggy_gang_pig),
    ];
    let ix = raffles::claim_entries(holder.pubkey(), token_raffle, &full_gang);
    let sig = chain.send(&[ix], &[&holder])?;
    rec.record(chain, "claim_entries-full_gang", &sig)?;
    rec.record_as(chain, "claim_entries-full_gang", &sig, "json")?;
    let other_nft = [Nft::token(SOL_GANG, &other_holder.pubkey(), &other_pig)];
    let ix = raffles::claim_entries(other_holder.pubkey(), token_raffle, &other_nft);
    let sig = chain.send(&[ix], &[&other_holder])?;
    rec.record(chain, "claim_entries", &sig)?;

    let ix = raffles::claim_entries(holder.pubkey(), core_raffle, &full_gang[2..]);
    chain.send(&[ix], &[&holder])?;
    // A version-0 transaction that takes most of its accounts from a table.
    let claim = raffles::claim_entries(other_holder.pubkey(), core_raffle, &other_nft);
    let table = lookup_table(chain, &claim)?;
    // The last claim on the drawn raffles: it has to land before they end.
    let left = drawn_end - chain.now()?;
    if left < CLAIM_MARGIN_SECS {
        bail!(
            "the drawn raffles end in {left} s, too soon for the version-0 claim: \
             raise ENTRY_WINDOW_SECS ({ENTRY_WINDOW_SECS} s)"
        );
    }
    let sig = chain.send_v0(&[claim], &[&other_holder], &table)?;
    rec.record(chain, "claim_entries-v0", &sig)?;
    rec.record_as(chain, "claim_entries-v0", &sig, "json")?;

    // The cancelled raffle: the cancel, a claim that fails on it, and the
    // prize back to its creator.
    let ix = raffles::cancel_raffle(admin.pubkey(), cancelled_raffle, None, PRIZE_DEFECT);
    let sig = chain.send(&[ix], &[admin])?;
    rec.record(chain, "cancel_raffle", &sig)?;
    let ix = raffles::claim_entries(holder.pubkey(), cancelled_raffle, &full_gang[2..]);
    let sig = chain.send_failing(&[ix], &[&holder])?;
    rec.record(chain, "claim_entries-failed", &sig)?;
    let ix = raffles::reclaim_core_prize(
        other_holder.pubkey(),
        cancelled_raffle,
        creator.pubkey(),
        cancelled_prize,
        Some(core_prizes),
    );
    let sig = chain.send(&[ix], &[&other_holder])?;
    rec.record(chain, "reclaim_core_prize", &sig)?;
    let sig = chain.send(
        &[raffles::close_core_raffle(
            cancelled_raffle,
            creator.pubkey(),
        )],
        &[],
    )?;
    rec.record(chain, "close_core_raffle-cancelled", &sig)?;

    // The raffle nobody entered: the prize back, then the close.
    chain.wait_past(unentered_end)?;
    let ix = raffles::reclaim_prize(
        creator.pubkey(),
        unentered_raffle,
        creator.pubkey(),
        token_prize,
    );
    let sig = chain.send(&[ix], &[&creator])?;
    rec.record(chain, "reclaim_prize", &sig)?;
    let ix = raffles::close_raffle(unentered_raffle, creator.pubkey(), token_prize);
    let sig = chain.send(&[ix], &[])?;
    rec.record(chain, "close_raffle-unentered", &sig)?;

    // The draws.
    chain.wait_past(drawn_end)?;
    let claimants = [&holder, &other_holder];
    let claimed = [
        full_gang.iter().map(|nft| nft.mint).collect::<Vec<_>>(),
        vec![other_pig],
    ];

    let (requested, fulfilled, winner) = draw(chain, orao, token_raffle, &claimants)?;
    rec.record(chain, "request_draw", &requested)?;
    rec.record(chain, "fulfill_draw", &fulfilled)?;
    let sig = chain.send(
        &[raffles::claim_prize(
            winner.pubkey(),
            token_raffle,
            token_prize,
        )],
        &[winner],
    )?;
    rec.record(chain, "claim_prize", &sig)?;
    let closes: Vec<_> = claimants
        .iter()
        .zip(&claimed)
        .flat_map(|(wallet, nfts)| raffles::entry_accounts(&token_raffle, &wallet.pubkey(), nfts))
        .collect();
    let sig = chain.send(&[raffles::close_entry_accounts(token_raffle, &closes)], &[])?;
    rec.record(chain, "close_entry_accounts", &sig)?;
    let sig = chain.send(
        &[raffles::close_raffle(
            token_raffle,
            creator.pubkey(),
            token_prize,
        )],
        &[],
    )?;
    rec.record(chain, "close_raffle", &sig)?;

    let claimed = [vec![piggy_gang_pig], vec![other_pig]];
    let (_, _, winner) = draw(chain, orao, core_raffle, &claimants)?;
    let ix = raffles::claim_core_prize(winner.pubkey(), core_raffle, core_prize, Some(core_prizes));
    let sig = chain.send(&[ix], &[winner])?;
    rec.record(chain, "claim_core_prize", &sig)?;
    let closes: Vec<_> = claimants
        .iter()
        .zip(&claimed)
        .flat_map(|(wallet, nfts)| raffles::entry_accounts(&core_raffle, &wallet.pubkey(), nfts))
        .collect();
    chain.send(&[raffles::close_entry_accounts(core_raffle, &closes)], &[])?;
    let sig = chain.send(
        &[raffles::close_core_raffle(core_raffle, admin.pubkey())],
        &[],
    )?;
    rec.record(chain, "close_core_raffle", &sig)?;

    // The authority moves to a Squads vault, which then runs the program as
    // an inner instruction of its own.
    let vault = Vault::new(chain)?;
    let sig = chain.send(
        &[raffles::set_authority(admin.pubkey(), vault.address)],
        &[admin],
    )?;
    rec.record(chain, "set_authority", &sig)?;
    let sig = vault.run(chain, &[raffles::accept_authority(vault.address)])?;
    rec.record(chain, "accept_authority-squads", &sig)?;
    rec.record_as(chain, "accept_authority-squads", &sig, "json")?;
    let pause = ConfigUpdate {
        paused: Some(true),
        membership_rules: None,
        entry_cap: None,
        full_gang_bonus: None,
        min_duration: None,
        max_duration: None,
    };
    let sig = vault.run(chain, &[raffles::update_config(vault.address, pause)])?;
    rec.record(chain, "update_config-squads", &sig)?;
    Ok(())
}

/// A lookup table with every account of `claim` that can come from one: all
/// but the signer and the program, which a message names itself. Returns it
/// once the validator serves from it.
fn lookup_table(
    chain: &Chain,
    claim: &solana_instruction::Instruction,
) -> Result<AddressLookupTableAccount> {
    let payer = chain.payer.pubkey();
    // The table's address derives from a slot that SlotHashes holds.
    let slot = chain
        .rpc
        .get_slot_with_commitment(CommitmentConfig::finalized())?;
    let (create, key) = create_lookup_table(payer, payer, slot);
    let mut addresses = Vec::new();
    let names_itself =
        |meta: &&solana_instruction::AccountMeta| meta.is_signer || meta.pubkey == claim.program_id;
    for meta in claim.accounts.iter().filter(|meta| !names_itself(meta)) {
        if !addresses.contains(&meta.pubkey) {
            addresses.push(meta.pubkey);
        }
    }
    let extend = extend_lookup_table(key, payer, Some(payer), addresses.clone());
    chain.send(&[create, extend], &[])?;
    // A table serves the addresses an extension adds from the next slot.
    let slot = chain.rpc.get_slot()?;
    chain.wait_for_slot(slot + 1)?;
    Ok(AddressLookupTableAccount { key, addresses })
}

/// Draws `raffle`: its first request, ORAO's answer from a quorum, and
/// `fulfill_draw` with the position that holds the winning entry. Returns
/// the signatures of the request and of the fulfillment, and the winner, one
/// of `claimants`.
fn draw<'a>(
    chain: &Chain,
    orao: &Orao,
    raffle: Pubkey,
    claimants: &[&'a Keypair],
) -> Result<(Signature, Signature, &'a Keypair)> {
    let (slot, hash) = chain.newest_slot_hash()?;
    let seed = raffles_client::draw_seed(&raffle, 1, &hash);
    let request = pda::vrf_request(&seed).0;
    let requested = chain.send(
        &[raffles::request_draw(
            raffle,
            orao.treasury,
            None,
            request,
            slot,
        )],
        &[],
    )?;
    let randomness = orao.fulfill(chain, &seed)?;

    let state = Raffle::try_deserialize(&mut chain.rpc.get_account_data(&raffle)?.as_slice())?;
    let index = raffles_client::winner_index(&randomness, state.total_entries)
        .context("a raffle without an entry has no winner")?;
    for claimant in claimants {
        let position = pda::entry_position(&raffle, &claimant.pubkey()).0;
        let data = chain.rpc.get_account_data(&position)?;
        let entries = EntryPosition::try_deserialize(&mut data.as_slice())?;
        let holds = entries.ranges[..usize::from(entries.range_count)]
            .iter()
            .any(|range| (range.start..range.start + u32::from(range.count)).contains(&index));
        if holds {
            let fulfilled = chain.send(&[raffles::fulfill_draw(raffle, request, position)], &[])?;
            return Ok((requested, fulfilled, claimant));
        }
    }
    bail!("no position holds entry {index} of {raffle}")
}
