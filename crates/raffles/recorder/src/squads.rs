//! A Squads v4 multisig, hand-built as raffles-program's tests build it
//! (`tests/integration/squads.rs`): the config authority as production has
//! it, and the path on which the raffles program runs as an inner
//! instruction.

use anyhow::Result;
use raffles_client::anchor_lang::AnchorSerialize;
use solana_instruction::{AccountMeta, Instruction};
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use solana_signature::Signature;
use solana_signer::Signer;

use crate::chain::{Chain, SOL};

pub const ID: Pubkey = Pubkey::from_str_const("SQDS4ep65T869zMMBKyuUq6aD6EgTu8psMjkvj52pCf");

const SEED_PREFIX: &[u8] = b"multisig";
const SEED_PROGRAM_CONFIG: &[u8] = b"program_config";
const SEED_MULTISIG: &[u8] = b"multisig";
const SEED_VAULT: &[u8] = b"vault";
const SEED_TRANSACTION: &[u8] = b"transaction";
const SEED_PROPOSAL: &[u8] = b"proposal";

const MULTISIG_CREATE_V2: [u8; 8] = [50, 221, 199, 93, 40, 245, 139, 233];
const VAULT_TRANSACTION_CREATE: [u8; 8] = [48, 250, 78, 168, 208, 226, 218, 211];
const PROPOSAL_CREATE: [u8; 8] = [220, 60, 73, 224, 30, 108, 79, 159];
const PROPOSAL_APPROVE: [u8; 8] = [144, 37, 164, 136, 188, 216, 42, 248];
const VAULT_TRANSACTION_EXECUTE: [u8; 8] = [194, 8, 161, 87, 153, 164, 25, 171];

const ALL_PERMISSIONS: u8 = 0b111;
const THRESHOLD: u16 = 2;

fn address(seeds: &[&[u8]]) -> Pubkey {
    Pubkey::find_program_address(seeds, &ID).0
}

fn instruction(
    discriminator: [u8; 8],
    arguments: &impl AnchorSerialize,
    accounts: Vec<AccountMeta>,
) -> Instruction {
    let mut data = discriminator.to_vec();
    arguments.serialize(&mut data).expect("Borsh into a Vec");
    Instruction {
        program_id: ID,
        accounts,
        data,
    }
}

/// A vault transaction's message in Squads' compact form, and its accounts
/// as the execution takes them: the vault first, then signers, then what is
/// written, then the rest.
fn compile(vault: Pubkey, instructions: &[Instruction]) -> (Vec<u8>, Vec<AccountMeta>) {
    let metas: Vec<AccountMeta> = instructions
        .iter()
        .flat_map(|ix| {
            ix.accounts
                .iter()
                .cloned()
                .chain([AccountMeta::new_readonly(ix.program_id, false)])
        })
        .filter(|meta| meta.pubkey != vault)
        .collect();
    let mut keys = vec![vault];
    let mut add = |wanted: &dyn Fn(&AccountMeta) -> bool| {
        for meta in metas.iter().filter(|meta| wanted(meta)) {
            if !keys.contains(&meta.pubkey) {
                keys.push(meta.pubkey);
            }
        }
        keys.len()
    };
    let signers = add(&|meta| meta.is_signer);
    let written = add(&|meta| meta.is_writable) - signers;
    add(&|_| true);
    let index = |key: &Pubkey| keys.iter().position(|each| each == key).unwrap() as u8;

    let mut message = vec![signers as u8, 1, written as u8, keys.len() as u8];
    for key in &keys {
        message.extend_from_slice(key.as_ref());
    }
    message.push(instructions.len() as u8);
    for ix in instructions {
        message.push(index(&ix.program_id));
        message.push(ix.accounts.len() as u8);
        message.extend(ix.accounts.iter().map(|meta| index(&meta.pubkey)));
        message.extend_from_slice(&(ix.data.len() as u16).to_le_bytes());
        message.extend_from_slice(&ix.data);
    }
    // No address lookup tables.
    message.push(0);

    let accounts = keys
        .iter()
        .enumerate()
        .map(|(position, &pubkey)| AccountMeta {
            pubkey,
            is_signer: false,
            is_writable: position == 0 || (signers..signers + written).contains(&position),
        })
        .collect();
    (message, accounts)
}

/// Two of three members, no time lock, no config authority.
pub struct Vault {
    /// The vault: the multisig's address at index 0.
    pub address: Pubkey,
    multisig: Pubkey,
    members: [Keypair; 3],
}

impl Vault {
    pub fn new(chain: &Chain) -> Result<Self> {
        let program_config = address(&[SEED_PREFIX, SEED_PROGRAM_CONFIG]);
        // The creation fee goes to the treasury the program config names,
        // after its discriminator, its authority and the fee.
        let config = chain.rpc.get_account_data(&program_config)?;
        let treasury = Pubkey::try_from(&config[48..80])?;
        chain.airdrop(&treasury, SOL)?;

        let create_key = Keypair::new();
        let members = [Keypair::new(), Keypair::new(), Keypair::new()];
        for member in &members {
            chain.airdrop(&member.pubkey(), SOL)?;
        }
        let multisig = address(&[SEED_PREFIX, SEED_MULTISIG, create_key.pubkey().as_ref()]);
        // `MultisigCreateArgsV2`: no config authority, the threshold, the
        // members, no time lock, no rent collector, no memo.
        let arguments = (
            None::<Pubkey>,
            THRESHOLD,
            members
                .iter()
                .map(|member| (member.pubkey(), ALL_PERMISSIONS))
                .collect::<Vec<_>>(),
            0_u32,
            None::<Pubkey>,
            None::<String>,
        );
        let create = instruction(
            MULTISIG_CREATE_V2,
            &arguments,
            vec![
                AccountMeta::new_readonly(program_config, false),
                AccountMeta::new(treasury, false),
                AccountMeta::new(multisig, false),
                AccountMeta::new_readonly(create_key.pubkey(), true),
                AccountMeta::new(chain.payer.pubkey(), true),
                AccountMeta::new_readonly(solana_system_interface::program::ID, false),
            ],
        );
        chain.send(&[create], &[&create_key])?;
        let vault = address(&[SEED_PREFIX, multisig.as_ref(), SEED_VAULT, &[0]]);
        chain.airdrop(&vault, SOL)?;
        Ok(Vault {
            address: vault,
            multisig,
            members,
        })
    }

    fn approve(&self, member: &Keypair, proposal: Pubkey) -> Instruction {
        instruction(
            PROPOSAL_APPROVE,
            &None::<String>,
            vec![
                AccountMeta::new_readonly(self.multisig, false),
                AccountMeta::new(member.pubkey(), true),
                AccountMeta::new(proposal, false),
            ],
        )
    }

    /// Runs `instructions` as the vault: a vault transaction and a proposal
    /// that the first member creates and approves, then the second member's
    /// approval and the execution in one transaction, whose signature this
    /// returns. That one runs the raffles program as an inner instruction.
    pub fn run(&self, chain: &Chain, instructions: &[Instruction]) -> Result<Signature> {
        let [first, second, _] = &self.members;
        let account = chain.rpc.get_account_data(&self.multisig)?;
        let index = u64::from_le_bytes(account[78..86].try_into()?) + 1;
        let transaction = address(&[
            SEED_PREFIX,
            self.multisig.as_ref(),
            SEED_TRANSACTION,
            &index.to_le_bytes(),
        ]);
        let proposal = address(&[
            SEED_PREFIX,
            self.multisig.as_ref(),
            SEED_TRANSACTION,
            &index.to_le_bytes(),
            SEED_PROPOSAL,
        ]);
        let (message, accounts) = compile(self.address, instructions);
        let payer = chain.payer.pubkey();
        let system = solana_system_interface::program::ID;
        let create = instruction(
            VAULT_TRANSACTION_CREATE,
            // The vault's index, no ephemeral signers, the message, no memo.
            &(0_u8, 0_u8, message, None::<String>),
            vec![
                AccountMeta::new(self.multisig, false),
                AccountMeta::new(transaction, false),
                AccountMeta::new_readonly(first.pubkey(), true),
                AccountMeta::new(payer, true),
                AccountMeta::new_readonly(system, false),
            ],
        );
        let propose = instruction(
            PROPOSAL_CREATE,
            // Not a draft: open for votes at once.
            &(index, false),
            vec![
                AccountMeta::new_readonly(self.multisig, false),
                AccountMeta::new(proposal, false),
                AccountMeta::new_readonly(first.pubkey(), true),
                AccountMeta::new(payer, true),
                AccountMeta::new_readonly(system, false),
            ],
        );
        chain.send(&[create], &[first])?;
        chain.send(&[propose, self.approve(first, proposal)], &[first])?;

        let execute = Instruction {
            program_id: ID,
            accounts: [
                vec![
                    AccountMeta::new_readonly(self.multisig, false),
                    AccountMeta::new(proposal, false),
                    AccountMeta::new_readonly(transaction, false),
                    AccountMeta::new_readonly(second.pubkey(), true),
                ],
                accounts,
            ]
            .concat(),
            data: VAULT_TRANSACTION_EXECUTE.to_vec(),
        };
        chain.send(&[self.approve(second, proposal), execute], &[second])
    }
}
