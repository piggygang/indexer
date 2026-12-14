//! ORAO VRF on the validator: the program devnet runs, with its network
//! state, whose fulfillment authorities are keys the recorder holds. Each
//! answers a request the way ORAO's do: an Ed25519 signature of the seed,
//! which the precompile checks in the same transaction, then `fulfill_v2`
//! (raffles-program's `tests/integration/orao.rs`).

use anyhow::{Context, Result};
use orao_solana_vrf::state::RandomnessV2;
use raffles_client::{
    anchor_lang::{AccountDeserialize, InstructionData, ToAccountMetas},
    pda,
};
use solana_instruction::Instruction;
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use solana_signer::Signer;

use crate::chain::{Chain, SOL};

pub struct Orao {
    /// Where a request's fee goes: the network state names it.
    pub treasury: Pubkey,
    pub authorities: Vec<Keypair>,
}

impl Orao {
    /// As many authorities as the network state names, before the validator
    /// starts with them in it.
    pub fn new(count: usize, treasury: Pubkey) -> Self {
        Orao {
            treasury,
            authorities: (0..count).map(|_| Keypair::new()).collect(),
        }
    }

    /// Funds the authorities, which pay for what a fulfillment writes.
    pub fn fund(&self, chain: &Chain) -> Result<()> {
        for authority in &self.authorities {
            chain.airdrop(&authority.pubkey(), SOL)?;
        }
        Ok(())
    }

    fn request(chain: &Chain, seed: &[u8; 32]) -> Result<RandomnessV2> {
        let data = chain.rpc.get_account_data(&pda::vrf_request(seed).0)?;
        Ok(RandomnessV2::try_deserialize(&mut data.as_slice())?)
    }

    /// A quorum of the authorities answers the request for `seed`. Returns
    /// the randomness the request then holds.
    pub fn fulfill(&self, chain: &Chain, seed: &[u8; 32]) -> Result<[u8; 64]> {
        let client = *Self::request(chain, seed)?.client();
        let quorum = orao_solana_vrf::majority(self.authorities.len());
        for authority in &self.authorities[..quorum] {
            let fulfill = Instruction {
                program_id: orao_solana_vrf::ID,
                accounts: orao_solana_vrf::accounts::FulfillV2 {
                    payer: authority.pubkey(),
                    instruction_acc: solana_sdk_ids::sysvar::instructions::ID,
                    network_state: pda::vrf_network_state().0,
                    request: pda::vrf_request(seed).0,
                    client,
                    system_program: solana_system_interface::program::ID,
                }
                .to_account_metas(None),
                data: orao_solana_vrf::instruction::FulfillV2 {}.data(),
            };
            chain.send(
                &[ed25519_instruction(authority, seed), fulfill],
                &[authority],
            )?;
        }
        let request = Self::request(chain, seed)?;
        Ok(request
            .fulfilled()
            .context("a quorum answered, and the request isn't fulfilled")?
            .randomness)
    }
}

/// The precompile instruction ORAO's fulfillment checks: one signature, every
/// offset into this instruction.
fn ed25519_instruction(signer: &Keypair, message: &[u8; 32]) -> Instruction {
    const PUBKEY: u16 = 16;
    const SIGNATURE: u16 = PUBKEY + 32;
    const MESSAGE: u16 = SIGNATURE + 64;
    let mut data = vec![1, 0];
    for value in [SIGNATURE, u16::MAX, PUBKEY, u16::MAX, MESSAGE, 32, u16::MAX] {
        data.extend_from_slice(&value.to_le_bytes());
    }
    data.extend_from_slice(signer.pubkey().as_ref());
    data.extend_from_slice(signer.sign_message(message).as_ref());
    data.extend_from_slice(message);
    Instruction {
        program_id: orao_solana_vrf::ED25519_PROGRAM_ID,
        accounts: vec![],
        data,
    }
}
