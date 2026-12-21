//! Turns a transport-native transaction payload into classified per-asset
//! events.
//!
//! **This is the module the containment rule reserves.** It is the only place
//! in the tree that may `match` on [`RawPayload`]; pipeline code that does so
//! re-couples the pipeline to a transport and is a review error. Keeping the
//! quarantine here is also why it is always compiled rather than gated behind
//! the `ws` feature — a boundary that disappears from default builds is not a
//! boundary.
//!
//! Two deliberate choices shape the implementation:
//!
//! - **Ownership comes from `meta.preTokenBalances`/`postTokenBalances`, not
//!   from instruction arguments.** Balances are what actually moved, so the
//!   same code is correct for `transfer` (which carries no mint), for
//!   `transferChecked`, for a CPI transfer inside a marketplace instruction,
//!   and for token-2022. The one thing balances cannot supply on their own is
//!   the owner of a pre-2022 token account — the field did not exist yet — so
//!   [`DecodeContext::token_account_owners`] fills that in for the archival
//!   crawl, from the same transactions via
//!   [`harvest_token_account_owners`].
//! - **Between the two balances, the instructions are followed.** A balance is
//!   the state before the transaction and after it, which says nothing about
//!   an account the token only passed through. A token moved into an account
//!   and burned from it in the same transaction is in neither list — and when
//!   that account was also opened and closed there, the account itself is in
//!   neither. `Ledger` therefore starts from the pre-balances and carries
//!   each NFT along as the instructions move it, so the second step is read
//!   from where the first one left the token.
//! - **An NFT also changes hands without moving.** `setAuthority` can give a
//!   whole token account to another wallet, with the token still in it. That
//!   is how Magic Eden's second program and the escrow marketplaces before it
//!   take a listing into custody, and give it back. No `transfer` runs, so it
//!   is read from that instruction, as the transfer it is.
//! - **No on-chain address appears in this file.** `jsonParsed` labels SPL
//!   instructions by *name*, so matching is on strings. Metaplex Core is not
//!   parsed by the RPC, so it is recognised structurally against the
//!   collection address the registry supplies at runtime, and its ownership
//!   changes are read from the instruction itself — Core's discriminator is a
//!   protocol constant, not an address — but only from the program the
//!   registry names for that collection. Every invoked program id is *captured
//!   as data* for `activity.details`, which is what lets ALG-622 reclassify a
//!   marketplace transfer into a priced sale later.
//!
//! The payload is accepted in both shapes the two callers produce: the
//! WebSocket notification (`result.transaction.{transaction,meta}`) and
//! `getTransaction` (`result.{transaction,meta}`), so the live path and the
//! gap-recovery path share one decoder — which is what makes their results
//! comparable.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::event::{RawPayload, TransactionUpdate};

/// Metaplex Core collection address → the program that owns it, when the
/// registry names one (`collections.program`).
pub type CoreCollections = BTreeMap<String, Option<String>>;

/// What the registry knows that the decoder needs.
#[derive(Debug, Clone, Default)]
pub struct DecodeContext {
    /// Metaplex Core collections. Core passes the collection account on every
    /// member instruction, which is what lets one address identify transfers
    /// *and* mints of assets that do not exist yet. The program is what makes
    /// reading ownership from such an instruction safe: without one, every
    /// instruction naming the collection stays a bare touch.
    pub core_collections: CoreCollections,
    /// Token account → wallet as this transaction finds them, consulted
    /// wherever neither a token balance nor an instruction of the transaction
    /// names the owner.
    ///
    /// Solana only added `owner` to transaction token balances in late 2021;
    /// before that the field is absent on every entry, so a transfer decoded
    /// from a 2021 transaction has no receiver and is dropped by
    /// `activity_transfer_shape`. The archival crawl (ALG-622) walks an
    /// asset's history in slot order and can supply the map from the
    /// transactions around it — see [`harvest_token_account_owners`]. An
    /// account can change owner, so what the crawl supplies moves on with
    /// every transaction it decodes. Empty for the live path, where every
    /// balance carries its own owner.
    pub token_account_owners: BTreeMap<String, String>,
}

/// The ownership-bearing kinds this decoder can establish from a payload.
/// Deliberately not `EventKind`: `sale` needs a price, which is ALG-622's job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodedKind {
    Mint,
    Transfer,
    Burn,
}

/// One classified ownership change of one token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenEvent {
    /// `assets.address`: the mint of a Token Metadata asset, the asset account
    /// of a Metaplex Core one.
    pub address: String,
    pub kind: DecodedKind,
    pub from_owner: Option<String>,
    pub to_owner: Option<String>,
    /// Ordinal of this asset's events within the transaction, in instruction
    /// order. 0 normally.
    pub seq: i16,
    /// The parsed instruction name, for `activity.details`.
    pub instruction: String,
}

impl TokenEvent {
    /// Whether the token stayed in its account, and the account got another
    /// owner.
    pub fn is_hand_over(&self) -> bool {
        self.instruction == SET_AUTHORITY
    }
}

/// A Metaplex Core asset instruction naming one of our collections.
///
/// Every touched asset is reported, whether or not the instruction could also
/// be classified into a [`TokenEvent`]: the pipeline needs the touch to create
/// the row for a mint it has never seen, and to refresh metadata after the
/// instructions that carry no ownership change (`UpdateV2`, the plugin family).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreTouch {
    pub asset: String,
    pub collection: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Decoded {
    /// Every invoked program id, in execution order. Carries the marketplace
    /// id to ALG-622 without this crate ever naming one.
    pub programs: Vec<String>,
    pub fee_payer: Option<String>,
    pub events: Vec<TokenEvent>,
    pub core: Vec<CoreTouch>,
    /// Net lamport movement per account, non-zero entries only, in account
    /// order.
    ///
    /// The price signal, and the reason it lives here: a sale's amount is not
    /// in any instruction argument this decoder can read — it is the SOL that
    /// changed hands. Classification into `sale` is still ALG-622's call,
    /// because it needs the venue registry to know a marketplace was
    /// involved; this only reports what moved.
    pub native_deltas: Vec<(String, i64)>,
    /// `meta.fee`, so a payer-side price can be computed net of it.
    pub fee: u64,
    /// Every token account this transaction touched, any mint.
    ///
    /// Pricing needs it to tell payment from rent: funding a freshly created
    /// token account is a lamport movement like any other, and counting it
    /// would report a 1.95 SOL sale as 1.952.
    pub token_accounts: Vec<String>,
    /// Account → who paid the most lamports into it here, as the instructions
    /// that moved them state. For a token account opened here that is whose rent
    /// is in it, and it need not be the fee payer: a marketplace that sponsors
    /// the fee leaves the rest to the buyer.
    pub funded_by: BTreeMap<String, String>,
    /// Token account → who was paid the lamports in it when it was closed here.
    /// `closeAccount` sends them wherever its signer says, so it need not be
    /// the wallet whose account it was.
    pub refunded_to: BTreeMap<String, String>,
}

impl Decoded {
    pub fn is_empty(&self) -> bool {
        self.events.is_empty() && self.core.is_empty()
    }
}

/// One token account's state on one side of the transaction.
#[derive(Debug, Clone)]
struct Balance {
    mint: String,
    owner: Option<String>,
    amount: String,
    decimals: u64,
}

impl Balance {
    /// An NFT leg: exactly one indivisible unit. Without this gate a SOL,
    /// USDC or `$PIGGY` transfer riding in the same transaction would be read
    /// as an ownership change.
    fn is_nft_unit(&self) -> bool {
        self.decimals == 0 && self.amount == "1"
    }
}

pub fn decode_transaction(update: &TransactionUpdate, ctx: &DecodeContext) -> Decoded {
    // The one permitted match on RawPayload.
    let payload = match &update.raw {
        RawPayload::Json(value) => value,
        // Yellowstone protobuf arrives with the gRPC adapter (not this issue);
        // returning empty keeps the pipeline honest rather than guessing.
        RawPayload::Bytes(_) => return Decoded::default(),
    };
    if update.failed {
        return Decoded::default();
    }
    decode_json(payload, ctx)
}

/// Decodes a `jsonParsed` transaction from either caller's nesting.
pub fn decode_json(payload: &Value, ctx: &DecodeContext) -> Decoded {
    let Some(meta) = pick(payload, &["/transaction/meta", "/meta"]) else {
        return Decoded::default();
    };
    if !meta.get("err").is_none_or(Value::is_null) {
        return Decoded::default();
    }
    let Some(message) = pick(
        payload,
        &["/transaction/transaction/message", "/transaction/message"],
    ) else {
        return Decoded::default();
    };

    let keys = account_keys(message, meta);
    let pre = balances(meta, "preTokenBalances", &keys);
    let post = balances(meta, "postTokenBalances", &keys);

    let mut token_accounts: Vec<String> = pre.keys().chain(post.keys()).cloned().collect();
    token_accounts.sort();
    token_accounts.dedup();

    let mut decoded = Decoded {
        fee_payer: keys.first().cloned(),
        native_deltas: native_deltas(meta, &keys),
        fee: meta.get("fee").and_then(Value::as_u64).unwrap_or_default(),
        token_accounts,
        ..Decoded::default()
    };
    let mut seen_programs = BTreeSet::new();
    let mut seq_by_address: BTreeMap<String, i16> = BTreeMap::new();
    let mut core_seen = BTreeSet::new();
    let mut ledger = Ledger::new(&pre, &post, ctx);
    // Who paid the most into each account so far, and how much that was.
    let mut funders: BTreeMap<&str, (&str, u64)> = BTreeMap::new();

    for instruction in flatten_instructions(message, meta) {
        if let Some(program_id) = instruction.get("programId").and_then(Value::as_str) {
            if seen_programs.insert(program_id.to_string()) {
                decoded.programs.push(program_id.to_string());
            }
        }

        // Metaplex Core: unparsed, so recognised by its account layout against
        // the collection the registry supplies. Every Core *asset* instruction
        // opens with (asset, collection). A marketplace instruction that only
        // passes the collection along for its CPI carries it elsewhere — 2, 8
        // and 9 on the mainnet sales this was checked against — and matching
        // it anywhere in the list turned each of those into a touch on
        // whatever its account 0 happened to be.
        if let Some(accounts) = instruction.get("accounts").and_then(Value::as_array) {
            let accounts: Vec<&str> = accounts.iter().filter_map(Value::as_str).collect();
            if let [asset, collection, ..] = accounts[..] {
                let core_program = ctx
                    .core_collections
                    .get(collection)
                    .filter(|_| asset != collection);
                if let Some(core_program) = core_program {
                    let event = core_program
                        .as_deref()
                        .and_then(|program| core_event(instruction, program, &accounts));
                    if let Some((kind, to_owner, name)) = event {
                        let seq = seq_by_address.entry(asset.to_string()).or_insert(0);
                        decoded.events.push(TokenEvent {
                            address: asset.to_string(),
                            kind,
                            // Core keeps the owner in the asset account, which a
                            // transaction does not carry, and `authority` may be
                            // a delegate. The sender is unknown, not empty.
                            from_owner: None,
                            to_owner,
                            seq: *seq,
                            instruction: name.to_string(),
                        });
                        *seq += 1;
                    }
                    if core_seen.insert(asset.to_string()) {
                        decoded.core.push(CoreTouch {
                            asset: asset.to_string(),
                            collection: collection.to_string(),
                        });
                    }
                }
            }
        }

        let Some(parsed) = instruction.get("parsed") else {
            continue;
        };
        let Some(name) = parsed.get("type").and_then(Value::as_str) else {
            continue;
        };
        let Some(info) = parsed.get("info") else {
            continue;
        };
        if let Some((account, payer, lamports)) = funded_account(name, info) {
            let most = funders.entry(account).or_insert((payer, lamports));
            if lamports > most.1 {
                *most = (payer, lamports);
            }
        }
        if let Some((account, receiver)) = closed_account(name, info) {
            decoded
                .refunded_to
                .insert(account.to_string(), receiver.to_string());
        }

        let event = match name {
            "transfer" | "transferChecked" => ledger.transfer(info),
            "burn" | "burnChecked" => ledger.burn(info),
            "mintTo" | "mintToChecked" => ledger.mint(info),
            SET_AUTHORITY => {
                ledger.hand_over(info);
                None
            }
            _ => {
                ledger.open(name, info);
                None
            }
        };
        if let Some(event) = event {
            push_event(&mut decoded.events, &mut seq_by_address, event, name);
        }
    }

    // Last, because only now is it known which hand-overs lasted: each one
    // left is the last thing that happened to its NFT here.
    for event in ledger.handed_over() {
        push_event(
            &mut decoded.events,
            &mut seq_by_address,
            event,
            SET_AUTHORITY,
        );
    }

    decoded.funded_by = funders
        .into_iter()
        .map(|(account, (payer, _))| (account.to_string(), payer.to_string()))
        .collect();
    decoded
}

/// Appends a token program event under its asset's next ordinal.
fn push_event(
    events: &mut Vec<TokenEvent>,
    seq_by_address: &mut BTreeMap<String, i16>,
    (address, kind, from_owner, to_owner): Classified,
    instruction: &str,
) {
    let seq = seq_by_address.entry(address.clone()).or_insert(0);
    events.push(TokenEvent {
        address,
        kind,
        from_owner,
        to_owner,
        seq: *seq,
        instruction: instruction.to_string(),
    });
    *seq += 1;
}

/// The token program's instruction that can give a token account, and what is
/// in it, to another wallet.
const SET_AUTHORITY: &str = "setAuthority";

type Classified = (String, DecodedKind, Option<String>, Option<String>);

/// One NFT, in the token account that holds it at this point of the
/// transaction.
#[derive(Debug, Clone)]
struct Unit {
    mint: String,
    /// The wallet the holding account belongs to, when anything names it.
    owner: Option<String>,
    /// A transfer of this transaction brought it to that account, so `owner`
    /// is a receiver already reported.
    arrived: bool,
    /// The account was given to another wallet with the token in it: who
    /// signed it away first, and who has it since.
    handed: Option<(String, String)>,
}

/// Where each NFT is while the instructions are walked.
///
/// Token balances are two snapshots: every token account as the transaction
/// found it, and as it left it. A token that moves once is fully described by
/// them — the source's *pre* entry names the mint and the sender, the
/// destination's *post* entry names the receiver — and that is all this
/// decoder read for its first three months.
///
/// It is not enough for a token that moves twice. On 2026-09-12 one wallet
/// took pigs out of an old marketplace escrow and burned them, each in a
/// single transaction: open a token account, have the escrow program transfer
/// the pig into it, `burn`, `closeAccount`. That account has no balance before
/// the transaction and none after — it did not exist at either end — so the
/// transfer had no receiver, the burn had no token, and the decoder returned
/// nothing for a transaction that destroyed an NFT. Eleven weeks later the
/// indexer still showed 431 burned pigs as held by that escrow (PIG-343). The
/// same holds one step short of that shape: an account that was there all
/// along, empty, shows `"0"` on both sides of a move-and-burn.
///
/// So the instructions are followed. The ledger starts with every account the
/// pre-balances show holding one NFT, and each transfer moves that entry to
/// its destination, whatever the balances say about the destination. A later
/// transfer or burn then finds the token where the earlier instruction put it.
///
/// What it does not do is believe an instruction on its own. A unit enters the
/// ledger only from a pre-balance of exactly one token of a mint with no
/// decimals, and can only be moved from where the ledger already has it; a
/// `burn` of `"1"` from an account the ledger knows nothing about is one base
/// unit of somebody's fungible token, and stays unread.
///
/// An NFT also changes hands while it stays where it is, when `setAuthority`
/// gives its whole account to another wallet (PIG-187). Magic Eden's second
/// program lists that way, and so did the escrow marketplaces of 2021: the
/// seller signs the account over, and a delisting signs it back. Nothing
/// moves, so the decoder read nothing. On 2026-12-21 the history of 1 247
/// assets ended on a wallet that no longer had them; of 60 looked at, 56 end
/// on the right one once this is read.
///
/// Such a hand-over is reported **only when it is what the transaction leaves
/// behind**. A marketplace that takes a listing and fills it in one
/// transaction signs the account over and then transfers out of it, which is
/// one move from the seller to the buyer and has always been read as one.
/// Reporting the escrow in between would renumber the stored event after it
/// (`seq` is an ordinal) and put the price of one trade on two moves.
struct Ledger<'a> {
    pre: &'a BTreeMap<String, Balance>,
    post: &'a BTreeMap<String, Balance>,
    ctx: &'a DecodeContext,
    /// Token account → wallet, as the instructions so far state it: who the
    /// account was opened for, or handed over to, whichever came last. The one
    /// source of an owner for an account closed again before the end.
    named: BTreeMap<String, String>,
    /// Token account → the NFT it holds right now.
    units: BTreeMap<String, Unit>,
}

impl<'a> Ledger<'a> {
    fn new(
        pre: &'a BTreeMap<String, Balance>,
        post: &'a BTreeMap<String, Balance>,
        ctx: &'a DecodeContext,
    ) -> Self {
        let units = pre
            .iter()
            .filter(|(_, balance)| balance.is_nft_unit())
            .map(|(account, balance)| {
                (
                    account.clone(),
                    Unit {
                        mint: balance.mint.clone(),
                        owner: balance
                            .owner
                            .clone()
                            .or_else(|| ctx.token_account_owners.get(account).cloned()),
                        arrived: false,
                        handed: None,
                    },
                )
            })
            .collect();
        Self {
            pre,
            post,
            ctx,
            named: BTreeMap::new(),
            units,
        }
    }

    /// Notes a token account this instruction opens, and whose it is.
    fn open(&mut self, name: &str, info: &Value) {
        if let Some((account, owner)) = opened_account(name, info) {
            self.named.insert(account.to_string(), owner.to_string());
        }
    }

    /// The wallet a token account belongs to.
    ///
    /// The post-balance when it names one, as before. Where it does not (the
    /// account is closed by the end, or the transaction is from before 2022)
    /// the instructions do: one of this transaction opened the account for
    /// somebody or gave it away, with or without a token in it. The
    /// pre-balance and what the caller knows from other transactions come
    /// last, because both say whose the account was until now.
    fn owner_of(&self, account: &str) -> Option<String> {
        self.post
            .get(account)
            .and_then(|balance| balance.owner.clone())
            .or_else(|| self.named.get(account).cloned())
            .or_else(|| {
                self.pre
                    .get(account)
                    .and_then(|balance| balance.owner.clone())
            })
            .or_else(|| self.ctx.token_account_owners.get(account).cloned())
    }

    fn transfer(&mut self, info: &Value) -> Option<Classified> {
        let source = info.get("source").and_then(Value::as_str)?;
        let destination = info.get("destination").and_then(Value::as_str)?;
        if !moves_one(info) {
            return None;
        }
        // The source names the mint and the sender, the destination the
        // receiver. The token is where this instruction leaves it from here
        // on, whether or not the move is one we report.
        let sent = self.units.remove(source)?;
        let to_owner = self.owner_of(destination);
        self.units.insert(
            destination.to_string(),
            Unit {
                mint: sent.mint.clone(),
                owner: to_owner.clone(),
                arrived: true,
                handed: None,
            },
        );

        // Moving between two token accounts of the same wallet is an ATA
        // migration, not a change of ownership.
        if sent.owner.is_some() && sent.owner == to_owner {
            return None;
        }
        // `activity_transfer_shape` requires a receiver; without one this is
        // not something we may record as a transfer.
        to_owner.as_ref()?;

        Some((sent.mint, DecodedKind::Transfer, sent.owner, to_owner))
    }

    fn burn(&mut self, info: &Value) -> Option<Classified> {
        let account = info.get("account").and_then(Value::as_str)?;
        if !moves_one(info) {
            return None;
        }
        let held = self.units.remove(account)?;
        Some((held.mint, DecodedKind::Burn, held.owner, None))
    }

    fn mint(&self, info: &Value) -> Option<Classified> {
        let account = info.get("account").and_then(Value::as_str)?;
        let minted = self.post.get(account)?;
        if !minted.is_nft_unit() {
            return None;
        }
        let to_owner = self.owner_of(account);
        // `activity_mint_shape` requires a receiver and forbids a sender.
        to_owner.as_ref()?;
        Some((minted.mint.clone(), DecodedKind::Mint, None, to_owner))
    }

    /// Notes that an account was given to another wallet with an NFT in it.
    /// Handed over again, it went from the first wallet to the last.
    ///
    /// An account the ledger has nothing in is somebody's empty one, and no
    /// NFT changes hands with it: a marketplace hands those back by the dozen
    /// after a sale. Whose it is now still counts for a token that comes in
    /// later on.
    fn hand_over(&mut self, info: &Value) {
        let Some((account, from, to)) = handed_account(info) else {
            return;
        };
        self.named.insert(account.to_string(), to.to_string());
        if let Some(unit) = self.units.get_mut(account) {
            let from = match unit.handed.take() {
                Some((first, _)) => first,
                None => from.to_string(),
            };
            unit.handed = Some((from, to.to_string()));
        }
    }

    /// The hand-overs nothing undid: every NFT that ends the transaction in an
    /// account of another wallet than the one last known to have it.
    ///
    /// For a token that sat in its account all along that is whoever signed
    /// the account away. One that a transfer brought there already has a
    /// receiver on record, and where the balances carry owners that receiver
    /// was read from the end of the transaction: a listing that moves the
    /// token into a fresh account and then signs the account over is that one
    /// transfer, to the escrow, and nothing more.
    fn handed_over(&self) -> Vec<Classified> {
        self.units
            .values()
            .filter_map(|unit| {
                let (from, to) = unit.handed.as_ref()?;
                let last_known = if unit.arrived {
                    unit.owner.as_ref()
                } else {
                    Some(from)
                };
                (last_known != Some(to)).then(|| {
                    (
                        unit.mint.clone(),
                        DecodedKind::Transfer,
                        Some(from.clone()),
                        Some(to.clone()),
                    )
                })
            })
            .collect()
    }
}

/// Does this instruction move exactly one token?
///
/// `transfer` and `burn` state it as `amount`, the checked forms as
/// `tokenAmount.amount`. An account holding one NFT can be the subject of an
/// instruction that moves none of it — the token program accepts an amount of
/// zero — and reading that as a transfer would hand the asset to the
/// destination's owner, and as a burn would mark a live NFT burned, which
/// nothing ever takes back. Absent altogether, the balances decide alone, as
/// they did before this was read.
fn moves_one(info: &Value) -> bool {
    match info
        .get("amount")
        .or_else(|| info.pointer("/tokenAmount/amount"))
    {
        None => true,
        Some(Value::String(amount)) => amount == "1",
        Some(Value::Number(amount)) => amount.as_u64() == Some(1),
        Some(_) => false,
    }
}

/// The token account an instruction opens and the wallet it is opened for.
///
/// The Associated Token Account program's `create`/`createIdempotent` names
/// the `wallet`; `initializeAccount*` names the `owner` outright. Matching is
/// on parsed instruction names, so no on-chain address enters this file.
fn opened_account<'a>(name: &str, info: &'a Value) -> Option<(&'a str, &'a str)> {
    let wallet = match name {
        "create" | "createIdempotent" => "wallet",
        "initializeAccount" | "initializeAccount2" | "initializeAccount3" => "owner",
        _ => return None,
    };
    Some((
        info.get("account").and_then(Value::as_str)?,
        info.get(wallet).and_then(Value::as_str)?,
    ))
}

/// The account an instruction pays lamports into, who pays, and how many.
///
/// A token account is opened by the Associated Token Account program's
/// `create`/`createIdempotent`, by the System program's `createAccount*`, or by
/// a plain System `transfer` to an address that is then made a token account.
/// All of them name the `source`. The token program has a `transfer` too, of
/// tokens: only the System program's states `lamports`.
///
/// `create` states no amount and counts as the least: what it pays, it pays by
/// a call of its own to the System program, out of the same wallet. A stated
/// zero is no payment at all, and the System program takes those too.
fn funded_account<'a>(name: &str, info: &'a Value) -> Option<(&'a str, &'a str, u64)> {
    let lamports = info.get("lamports").and_then(Value::as_u64);
    let account = match name {
        "create" | "createIdempotent" => "account",
        "createAccount" | "createAccountWithSeed" => "newAccount",
        "transfer" if lamports.is_some() => "destination",
        _ => return None,
    };
    if lamports == Some(0) {
        return None;
    }
    Some((
        info.get(account).and_then(Value::as_str)?,
        info.get("source").and_then(Value::as_str)?,
        lamports.unwrap_or(0),
    ))
}

/// The token account an instruction closes, and who gets the lamports in it.
fn closed_account<'a>(name: &str, info: &'a Value) -> Option<(&'a str, &'a str)> {
    if name != "closeAccount" {
        return None;
    }
    Some((
        info.get("account").and_then(Value::as_str)?,
        info.get("destination").and_then(Value::as_str)?,
    ))
}

/// The token account a `setAuthority` gives away, the wallet that signed it
/// away and the wallet that has it now.
///
/// The token program accepts that signature from the account's owner alone, so
/// the first wallet is a statement of who owned it until then. It is named
/// `multisigAuthority` where the account belongs to a program and further
/// signers were passed along, as a marketplace's escrow does. The other
/// authority types (`mintTokens`, `freezeAccount`, `closeAccount`) change
/// nobody's token.
fn handed_account(info: &Value) -> Option<(&str, &str, &str)> {
    let named = |field: &str| info.get(field).and_then(Value::as_str);
    if named("authorityType")? != "accountOwner" {
        return None;
    }
    Some((
        named("account")?,
        named("authority").or_else(|| named("multisigAuthority"))?,
        named("newAuthority")?,
    ))
}

/// Metaplex Core's instruction discriminators: the first byte of the data, an
/// index into Core's instruction enum. Protocol constants, not addresses, and
/// each one was checked against a Piggy Gang mainnet transaction and the
/// program's own `Instruction: …` log line on 2026-10-27.
const CORE_BURN_V1: u8 = 12;
const CORE_TRANSFER_V1: u8 = 14;
const CORE_CREATE_V2: u8 = 20;

/// The ownership change a Core asset instruction states outright, if any.
///
/// Until this existed every Core move was inferred by asking DAS who owned the
/// asset *now* and diffing that against the database. DAS trails the chain, so
/// the live path asked too early and saw no change, and the reconcile path
/// asked only after the tip probe had already patched the owner — so it saw
/// none either. Owners came out right and not one Core transfer was ever
/// recorded. The instruction names the new owner itself.
///
/// Nothing is read unless `programId` is `core_program`, the one the registry
/// names for the collection. The layout proves nothing about who issued it:
/// any program can be invoked with our collection at account 1 and `[14, 0]`
/// as its data, the transaction succeeds, and believing it would move an owner
/// on a stranger's say-so. Such an instruction stays a touch, and DAS answers
/// that truthfully.
///
/// Only shapes seen on mainnet are classified; everything else (a compressed
/// asset's transfer carrying its proof, `CreateV1`, which no Piggy Gang mint
/// uses, the plugin and update family) stays a bare touch and keeps the DAS
/// path. Each shape is exact enough that an Anchor marketplace instruction —
/// eight bytes of discriminator at least — cannot satisfy it:
///
/// - `TransferV1 { compression_proof: None }`: data `[14, 0]`, accounts
///   `(asset, collection, payer, authority, new_owner, system, log_wrapper)`.
/// - `BurnV1 { compression_proof: None }`: data `[12, 0]`. The burner is not
///   the owner in general, so no sender is claimed.
/// - `CreateV2`: data `[20, data_state, name, uri, …]`, accounts
///   `(asset, collection, authority, payer, owner, …)`.
///
/// An optional account Core was not given is passed as Core's own program id.
/// An omitted `new_owner`/`owner` therefore reads as the program, and Core's
/// rule for defaulting it is not restated here — that one stays with DAS.
fn core_event(
    instruction: &Value,
    core_program: &str,
    accounts: &[&str],
) -> Option<(DecodedKind, Option<String>, &'static str)> {
    if instruction.get("programId").and_then(Value::as_str)? != core_program {
        return None;
    }
    let data = bs58::decode(instruction.get("data").and_then(Value::as_str)?)
        .into_vec()
        .ok()?;
    let named = |index: usize| {
        accounts
            .get(index)
            .filter(|account| **account != core_program)
            .map(|account| account.to_string())
    };
    match data.as_slice() {
        [CORE_TRANSFER_V1, 0] if accounts.len() >= 7 => {
            Some((DecodedKind::Transfer, Some(named(4)?), "TransferV1"))
        }
        [CORE_BURN_V1, 0] if accounts.len() >= 6 => Some((DecodedKind::Burn, None, "BurnV1")),
        [CORE_CREATE_V2, args @ ..] if accounts.len() >= 8 && is_create_args(args) => {
            Some((DecodedKind::Mint, Some(named(4)?), "CreateV2"))
        }
        _ => None,
    }
}

/// `CreateV2`'s leading arguments: a `DataState` byte, then the name and the
/// URI as Borsh strings (`u32` length, then bytes), each of which must fit in
/// what is left. Plugins follow; they are not read.
fn is_create_args(args: &[u8]) -> bool {
    let Some((&data_state, mut rest)) = args.split_first() else {
        return false;
    };
    if data_state > 1 {
        return false;
    }
    for _ in 0..2 {
        let Some((len, tail)) = rest.split_first_chunk::<4>() else {
            return false;
        };
        let Some(after) = tail.get(u32::from_le_bytes(*len) as usize..) else {
            return false;
        };
        rest = after;
    }
    true
}

/// Static keys plus the address-lookup-table entries, in the index order the
/// token balances refer to.
fn account_keys(message: &Value, meta: &Value) -> Vec<String> {
    let mut keys: Vec<String> = message
        .get("accountKeys")
        .and_then(Value::as_array)
        .map(|list| {
            list.iter()
                .filter_map(|k| match k {
                    Value::String(s) => Some(s.clone()),
                    other => other
                        .get("pubkey")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                })
                .collect()
        })
        .unwrap_or_default();

    for section in ["writable", "readonly"] {
        if let Some(list) = meta
            .pointer(&format!("/loadedAddresses/{section}"))
            .and_then(Value::as_array)
        {
            keys.extend(list.iter().filter_map(Value::as_str).map(str::to_string));
        }
    }
    keys
}

/// Net lamport movement per account: `postBalances[i] - preBalances[i]`.
///
/// Only non-zero entries, so a transaction that moved no SOL costs nothing to
/// carry. Both arrays are indexed like `keys`; a short or absent array yields
/// nothing rather than a partial answer.
fn native_deltas(meta: &Value, keys: &[String]) -> Vec<(String, i64)> {
    let numbers = |field: &str| -> Vec<u64> {
        meta.get(field)
            .and_then(Value::as_array)
            .map(|list| {
                list.iter()
                    .map(|v| v.as_u64().unwrap_or_default())
                    .collect()
            })
            .unwrap_or_default()
    };
    let (pre, post) = (numbers("preBalances"), numbers("postBalances"));
    if pre.len() != post.len() {
        return Vec::new();
    }
    keys.iter()
        .zip(pre.iter().zip(post.iter()))
        .filter_map(|(key, (before, after))| {
            let delta = i64::try_from(i128::from(*after) - i128::from(*before)).ok()?;
            (delta != 0).then(|| (key.clone(), delta))
        })
        .collect()
}

/// Token account → wallet, from everything one transaction can tell us, in the
/// order it was true: an account's first entry is its owner as the transaction
/// found it, its last the owner it was left with.
///
/// The sources are the balances that carry `owner`, on either side; the
/// Associated Token Account program's `create`/`createIdempotent` (which names
/// the `wallet` it is created for); `initializeAccount*` (which names the
/// `owner` outright); and a `setAuthority` that gives the account away (which
/// names the owner before and after). Matching is on parsed instruction names,
/// so no on-chain address enters this file. A failed transaction opened and
/// gave away nothing, so only its balances count.
///
/// The archival crawl accumulates these across an asset's whole history and
/// feeds them back as [`DecodeContext::token_account_owners`].
pub fn harvest_token_account_owners(payload: &Value) -> Vec<(String, String)> {
    let Some(meta) = pick(payload, &["/transaction/meta", "/meta"]) else {
        return Vec::new();
    };
    let Some(message) = pick(
        payload,
        &["/transaction/transaction/message", "/transaction/message"],
    ) else {
        return Vec::new();
    };
    let keys = account_keys(message, meta);
    let stated = |field: &str| -> Vec<(String, String)> {
        balances(meta, field, &keys)
            .into_iter()
            .filter_map(|(account, balance)| Some((account, balance.owner?)))
            .collect()
    };

    let mut out = stated("preTokenBalances");
    if meta.get("err").is_none_or(Value::is_null) {
        for instruction in flatten_instructions(message, meta) {
            let (Some(name), Some(info)) = (
                instruction.pointer("/parsed/type").and_then(Value::as_str),
                instruction.pointer("/parsed/info"),
            ) else {
                continue;
            };
            if name == SET_AUTHORITY {
                if let Some((account, from, to)) = handed_account(info) {
                    out.push((account.to_string(), from.to_string()));
                    out.push((account.to_string(), to.to_string()));
                }
            } else if let Some((account, owner)) = opened_account(name, info) {
                out.push((account.to_string(), owner.to_string()));
            }
        }
    }
    out.extend(stated("postTokenBalances"));
    out
}

/// One token account of an NFT, as a transaction found it and as it left it:
/// whether the NFT was in it, and `None` where there was no such account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holding {
    pub account: String,
    pub before: Option<bool>,
    pub after: Option<bool>,
}

/// The token accounts of `mint` in this transaction's balances.
///
/// It is what tells the transactions of one slot apart: one that finds the NFT
/// in an account ran after the one that brought it there, and before the one
/// that took it away.
pub fn holdings(payload: &Value, mint: &str) -> Vec<Holding> {
    let Some(meta) = pick(payload, &["/transaction/meta", "/meta"]) else {
        return Vec::new();
    };
    let Some(message) = pick(
        payload,
        &["/transaction/transaction/message", "/transaction/message"],
    ) else {
        return Vec::new();
    };
    let keys = account_keys(message, meta);
    let of_mint = |field: &str| {
        let mut balances = balances(meta, field, &keys);
        balances.retain(|_, balance| balance.mint == mint);
        balances
    };
    let (pre, post) = (of_mint("preTokenBalances"), of_mint("postTokenBalances"));
    let accounts: BTreeSet<&String> = pre.keys().chain(post.keys()).collect();
    accounts
        .into_iter()
        .map(|account| Holding {
            account: account.clone(),
            before: pre.get(account).map(Balance::is_nft_unit),
            after: post.get(account).map(Balance::is_nft_unit),
        })
        .collect()
}

/// Every token account of `mint` this transaction touched.
///
/// The archival crawl's expansion step: a plain `spl-token` `transfer` names
/// neither the mint nor the wallets, so a transaction that moves an NFT
/// between two existing token accounts is invisible to a query on the mint
/// address. It *is* visible on the token accounts, and those are named here —
/// which is what lets the crawl reach a fixpoint.
pub fn token_accounts_for_mint(payload: &Value, mint: &str) -> Vec<String> {
    let Some(meta) = pick(payload, &["/transaction/meta", "/meta"]) else {
        return Vec::new();
    };
    let Some(message) = pick(
        payload,
        &["/transaction/transaction/message", "/transaction/message"],
    ) else {
        return Vec::new();
    };
    let keys = account_keys(message, meta);
    let mut out = Vec::new();
    for field in ["preTokenBalances", "postTokenBalances"] {
        let Some(list) = meta.get(field).and_then(Value::as_array) else {
            continue;
        };
        for entry in list {
            if entry.get("mint").and_then(Value::as_str) != Some(mint) {
                continue;
            }
            if let Some(address) = entry
                .get("accountIndex")
                .and_then(Value::as_u64)
                .and_then(|index| keys.get(index as usize))
            {
                out.push(address.clone());
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Token balances re-keyed from `accountIndex` to the token account address,
/// which is what the parsed instructions actually name.
fn balances(meta: &Value, field: &str, keys: &[String]) -> BTreeMap<String, Balance> {
    let mut out = BTreeMap::new();
    let Some(list) = meta.get(field).and_then(Value::as_array) else {
        return out;
    };
    for entry in list {
        let Some(index) = entry.get("accountIndex").and_then(Value::as_u64) else {
            continue;
        };
        let Some(address) = keys.get(index as usize) else {
            continue;
        };
        let Some(mint) = entry.get("mint").and_then(Value::as_str) else {
            continue;
        };
        out.insert(
            address.clone(),
            Balance {
                mint: mint.to_string(),
                // "Omitted if the validator did not record it." — always, on
                // pre-2022 transactions, where the ledger falls back to what
                // the instructions and the context say.
                owner: entry
                    .get("owner")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                amount: entry
                    .pointer("/uiTokenAmount/amount")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                decimals: entry
                    .pointer("/uiTokenAmount/decimals")
                    .and_then(Value::as_u64)
                    .unwrap_or(u64::MAX),
            },
        );
    }
    out
}

/// Outer instruction *i*, then its inner instructions, then outer *i+1*.
/// That flattening is the definition of "instruction order" `seq` uses.
fn flatten_instructions<'a>(message: &'a Value, meta: &'a Value) -> Vec<&'a Value> {
    let outer = message
        .get("instructions")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let inner = meta
        .get("innerInstructions")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();

    let mut flat = Vec::with_capacity(outer.len());
    for (index, instruction) in outer.iter().enumerate() {
        flat.push(instruction);
        for group in inner {
            if group.get("index").and_then(Value::as_u64) == Some(index as u64) {
                if let Some(list) = group.get("instructions").and_then(Value::as_array) {
                    flat.extend(list.iter());
                }
            }
        }
    }
    flat
}

/// The transaction's own `blockTime`, in unix seconds, when the payload has one.
///
/// The WebSocket notification does not carry it — which is why the live path
/// resolves slots with `getBlockTime` and parks a signature it cannot resolve.
/// A `getTransaction` response *does*, and so does a Helius webhook delivery.
/// Preferring it removes an RPC call per new slot and, more importantly, the
/// failure that silently dropped a real transfer on 2026-09-07 when a
/// `confirmed`-fresh slot answered "Block not available".
///
/// This is the **second** permitted match on [`RawPayload`], and it lives here
/// for the same reason the first one does: pipeline code must not learn the
/// transport's shape. Both nestings are accepted, exactly as [`decode_json`]
/// accepts them.
pub fn block_time(update: &TransactionUpdate) -> Option<i64> {
    let RawPayload::Json(payload) = &update.raw else {
        return None;
    };
    pick(payload, &["/blockTime", "/transaction/blockTime"]).and_then(Value::as_i64)
}

/// One program invocation of a transaction, in a form no transport owns: a
/// top-level instruction, or an instruction that a program invoked while one
/// of them ran.
///
/// It is for program decoders outside this crate — `crates/raffles` is the
/// first — which need a program's own accounts and data, and must not learn
/// the payload's shape to get them: only this module may (the containment
/// rule). Addresses are base58 strings, as everywhere in this crate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Invocation {
    /// The top-level instruction it ran under, by its index in the message:
    /// its own, for a top-level instruction.
    pub outer: u16,
    /// Its place among that top-level instruction's inner instructions,
    /// counted in the order they ran. `None` for the top-level instruction
    /// itself.
    pub inner: Option<u16>,
    /// How deep it ran: 1 for a top-level instruction, and one more for each
    /// program between it and the transaction. An inner instruction's comes
    /// from the payload, and is `None` where the node recorded none.
    pub stack_height: Option<u8>,
    pub program_id: String,
    /// The accounts, in the order the instruction lists them. Empty for an
    /// instruction the node parsed. An index past the account keys, which a
    /// payload without its `loadedAddresses` would have, stays in its place
    /// as an empty string, which is no address: every account after it keeps
    /// its position, and a decoder that names accounts by position fails on
    /// that one instead of naming the rest wrong.
    pub accounts: Vec<String>,
    /// The instruction's data. `None` for an instruction the node parsed —
    /// `jsonParsed` turns the programs it knows, such as the token programs,
    /// into named fields and drops their bytes — and for data that isn't
    /// base58, which no node writes.
    pub data: Option<Vec<u8>>,
}

/// Every program invocation of a transaction that succeeded, in the order
/// they ran: each top-level instruction, then its inner instructions. The
/// same order [`decode_json`] walks, and the definition of "the order they
/// ran" for a program's events.
///
/// Empty for a failed transaction: it keeps its inner instructions, and
/// nothing in them happened. Empty too for one whose meta doesn't say it
/// succeeded, with an `err` that is there and null: a node without the meta
/// answers `meta: null`, and a message alone is no evidence that anything
/// ran.
///
/// This is the **third** permitted match on [`RawPayload`], here for the
/// reason the other two are.
pub fn invocations(update: &TransactionUpdate) -> Vec<Invocation> {
    let RawPayload::Json(payload) = &update.raw else {
        return Vec::new();
    };
    if update.failed {
        return Vec::new();
    }
    invocations_json(payload)
}

/// [`invocations`] of a payload in either caller's nesting, the WebSocket
/// notification's or `getTransaction`'s.
///
/// Reads both instruction forms a node writes: `jsonParsed`'s, which names
/// the program and the accounts, and the index form of the `json` encoding
/// and of a raw webhook, which points into the account keys — the static
/// ones, then those an address lookup table loaded.
pub fn invocations_json(payload: &Value) -> Vec<Invocation> {
    let Some(meta) = pick(payload, &["/transaction/meta", "/meta"]) else {
        return Vec::new();
    };
    if meta.get("err") != Some(&Value::Null) {
        return Vec::new();
    }
    let Some(message) = pick(
        payload,
        &["/transaction/transaction/message", "/transaction/message"],
    ) else {
        return Vec::new();
    };
    let keys = account_keys(message, meta);
    let outer = message
        .get("instructions")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let groups = meta
        .get("innerInstructions")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();

    let mut out = Vec::new();
    for (index, instruction) in outer.iter().enumerate() {
        let Ok(outer_index) = u16::try_from(index) else {
            break;
        };
        out.extend(invocation(instruction, &keys, outer_index, None, Some(1)));
        let inner = groups
            .iter()
            .filter(|group| group.get("index").and_then(Value::as_u64) == Some(index as u64))
            .filter_map(|group| group.get("instructions").and_then(Value::as_array))
            .flatten();
        for (position, instruction) in inner.enumerate() {
            let Ok(position) = u16::try_from(position) else {
                break;
            };
            let stack_height = instruction
                .get("stackHeight")
                .and_then(Value::as_u64)
                .and_then(|height| u8::try_from(height).ok());
            out.extend(invocation(
                instruction,
                &keys,
                outer_index,
                Some(position),
                stack_height,
            ));
        }
    }
    out
}

/// What a payload says became of its transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Execution {
    /// It ran, and the payload has what [`invocations`] reads of it, every
    /// instruction read whole.
    Succeeded,
    /// It failed, and nothing in it happened.
    Failed,
}

/// What the payload says became of its transaction, and `None` when it does
/// not say or is not all there.
///
/// [`invocations`] is empty for a transaction that ran nothing and for a
/// payload it cannot read, and in a payload it can read it passes over an
/// instruction it cannot. A caller that only adds to what is stored need not
/// tell these apart. One that takes "nothing ran" as a fact has to: the
/// raffles signature sweep (PIG-120) deletes the events stored for a
/// transaction that emitted none, and the ones stored past the number its
/// reading has. So `Succeeded` is every part [`invocations`] reads being
/// there to be read: a meta whose `err` is there and null, the message's
/// instructions, and the inner instructions as a list of groups that each
/// name an instruction of the message and carry their own list. And every
/// instruction of either list read whole ([`whole`]), through account keys
/// that were each read themselves. A node that kept no meta answers
/// `meta: null`, and one that recorded no inner instructions answers
/// `innerInstructions: null`, where a program's events would have been:
/// neither is a transaction without events, and neither is one with an
/// instruction that names no program, or points at an account the payload
/// does not carry.
///
/// This is the **fourth** permitted match on [`RawPayload`], here for the
/// reason the other three are.
pub fn execution(update: &TransactionUpdate) -> Option<Execution> {
    let RawPayload::Json(payload) = &update.raw else {
        return None;
    };
    if update.failed {
        return Some(Execution::Failed);
    }
    let meta = pick(payload, &["/transaction/meta", "/meta"])?;
    match meta.get("err")? {
        Value::Null => {}
        _ => return Some(Execution::Failed),
    }
    let message = pick(
        payload,
        &["/transaction/transaction/message", "/transaction/message"],
    )?;
    let outer = message.get("instructions")?.as_array()?;
    // What the index form points into. [`account_keys`] leaves out an entry
    // it cannot read, and every key after that one answers to another index.
    let keys = account_keys(message, meta);
    if keys.len() != key_entries(message, meta) {
        return None;
    }
    let read = |instruction: &Value| whole(instruction, &keys).then_some(());
    for instruction in outer {
        read(instruction)?;
    }
    // Every group as [`invocations_json`] takes it: one without its index or
    // its instructions is passed over there, and so is one whose index is no
    // instruction of the message, with the events it held.
    for group in meta.get("innerInstructions")?.as_array()? {
        let index = group.get("index")?.as_u64()?;
        if usize::try_from(index).map_or(true, |index| index >= outer.len()) {
            return None;
        }
        for instruction in group.get("instructions")?.as_array()? {
            read(instruction)?;
        }
    }
    Some(Execution::Succeeded)
}

/// How many account keys the payload lists, read or not: the message's, and
/// the ones a lookup table loaded.
fn key_entries(message: &Value, meta: &Value) -> usize {
    let listed = |list: Option<&Value>| list.and_then(Value::as_array).map_or(0, Vec::len);
    listed(message.get("accountKeys"))
        + listed(meta.pointer("/loadedAddresses/writable"))
        + listed(meta.pointer("/loadedAddresses/readonly"))
}

/// Whether [`invocation`] reads all there is of `instruction`: the program it
/// names and, unless the node parsed it, which leaves names where the bytes
/// were, every account it lists and its data.
///
/// What [`invocation`] makes of the rest is fit for a reader that only adds:
/// no invocation for an instruction that names no program, an empty address
/// for an account it cannot resolve, no data for data it cannot read. Each is
/// an instruction a program decoder then takes for something else, or for
/// nothing: a program's event that is not counted as one.
fn whole(instruction: &Value, keys: &[String]) -> bool {
    let Some(read) = invocation(instruction, keys, 0, None, None) else {
        return false;
    };
    if read.program_id.is_empty() {
        return false;
    }
    if instruction.get("parsed").is_some() {
        return true;
    }
    let listed = instruction
        .get("accounts")
        .and_then(Value::as_array)
        .map(Vec::len);
    listed == Some(read.accounts.len())
        && read.accounts.iter().all(|account| !account.is_empty())
        && read.data.is_some()
}

/// One instruction of either form, or `None` when it names no program.
fn invocation(
    instruction: &Value,
    keys: &[String],
    outer: u16,
    inner: Option<u16>,
    stack_height: Option<u8>,
) -> Option<Invocation> {
    let key = |value: &Value| match value {
        Value::String(address) => Some(address.clone()),
        other => other
            .as_u64()
            .and_then(|index| keys.get(usize::try_from(index).ok()?))
            .cloned(),
    };
    let program_id = instruction
        .get("programId")
        .or_else(|| instruction.get("programIdIndex"))
        .and_then(key)?;
    let accounts = instruction
        .get("accounts")
        .and_then(Value::as_array)
        .map(|list| list.iter().map(|k| key(k).unwrap_or_default()).collect())
        .unwrap_or_default();
    let data = instruction
        .get("data")
        .and_then(Value::as_str)
        .and_then(|data| bs58::decode(data).into_vec().ok());
    Some(Invocation {
        outer,
        inner,
        stack_height,
        program_id,
        accounts,
        data,
    })
}

fn pick<'a>(value: &'a Value, paths: &[&str]) -> Option<&'a Value> {
    paths.iter().find_map(|path| value.pointer(path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn pk(seed: u8) -> String {
        bs58::encode([seed; 32]).into_string()
    }

    /// Builds a websocket-shaped payload. `pre`/`post` are
    /// `(account_index, mint, owner, amount, decimals)`.
    fn payload(
        keys: &[String],
        instructions: Vec<Value>,
        pre: Vec<Value>,
        post: Vec<Value>,
    ) -> Value {
        json!({
            "signature": "SYNsig",
            "slot": 100,
            "transaction": {
                "transaction": {
                    "message": {
                        "accountKeys": keys.iter().map(|k| json!({"pubkey": k})).collect::<Vec<_>>(),
                        "instructions": instructions,
                    }
                },
                "meta": {
                    "err": null,
                    "preTokenBalances": pre,
                    "postTokenBalances": post,
                    "innerInstructions": [],
                }
            }
        })
    }

    fn balance(index: u64, mint: &str, owner: &str, amount: &str, decimals: u64) -> Value {
        json!({
            "accountIndex": index, "mint": mint, "owner": owner,
            "uiTokenAmount": {"amount": amount, "decimals": decimals},
        })
    }

    fn spl(name: &str, info: Value) -> Value {
        json!({"program": "spl-token", "programId": pk(90), "parsed": {"type": name, "info": info}})
    }

    fn decode(payload: &Value) -> Decoded {
        decode_json(payload, &DecodeContext::default())
    }

    /// A token balance as a 2021 validator wrote it: no `owner` field at all.
    fn undated_balance(index: u64, mint: &str, amount: &str) -> Value {
        json!({
            "accountIndex": index, "mint": mint,
            "uiTokenAmount": {"amount": amount, "decimals": 0},
        })
    }

    #[test]
    fn a_2021_transfer_decodes_only_with_the_owner_map() {
        let (mint, src, dst) = (pk(1), pk(2), pk(3));
        let (seller, buyer) = (pk(4), pk(5));
        let keys = vec![pk(50), src.clone(), dst.clone()];
        let p = payload(
            &keys,
            vec![spl(
                "transfer",
                json!({"source": src, "destination": dst, "authority": seller}),
            )],
            vec![undated_balance(1, &mint, "1")],
            vec![undated_balance(2, &mint, "1")],
        );

        // Solana only added `owner` to token balances in late 2021, so the
        // decoder has no receiver and `activity_transfer_shape` forbids
        // recording the transfer.
        assert!(
            decode(&p).events.is_empty(),
            "a pre-2022 transfer has no owners to read"
        );

        let ctx = DecodeContext {
            token_account_owners: [(src.clone(), seller.clone()), (dst.clone(), buyer.clone())]
                .into_iter()
                .collect(),
            ..DecodeContext::default()
        };
        let events = decode_json(&p, &ctx).events;
        assert_eq!(events.len(), 1, "the map supplies what the balances cannot");
        assert_eq!(events[0].from_owner.as_deref(), Some(seller.as_str()));
        assert_eq!(events[0].to_owner.as_deref(), Some(buyer.as_str()));
    }

    #[test]
    fn the_owner_map_is_harvested_from_the_same_transactions() {
        let (mint, ata) = (pk(1), pk(2));
        let wallet = pk(6);
        let keys = vec![pk(50), ata.clone()];
        let mut p = payload(
            &keys,
            vec![json!({
                "program": "spl-associated-token-account",
                "programId": pk(91),
                "parsed": {"type": "create", "info": {"account": ata, "mint": mint, "wallet": wallet}},
            })],
            vec![],
            vec![undated_balance(1, &mint, "1")],
        );
        // A second account, named by initializeAccount rather than the ATA
        // program, and reachable only through the inner instructions.
        let (other, other_owner) = (pk(7), pk(8));
        p["transaction"]["meta"]["innerInstructions"] = json!([{
            "index": 0,
            "instructions": [spl(
                "initializeAccount",
                json!({"account": other, "mint": mint, "owner": other_owner}),
            )],
        }]);

        let harvested: std::collections::BTreeMap<String, String> =
            harvest_token_account_owners(&p).into_iter().collect();
        assert_eq!(harvested.get(&ata), Some(&wallet));
        assert_eq!(harvested.get(&other), Some(&other_owner));
    }

    #[test]
    fn token_accounts_of_the_mint_are_reported_for_expansion() {
        let (mine, theirs) = (pk(1), pk(9));
        let keys = vec![pk(50), pk(2), pk(3)];
        let p = payload(
            &keys,
            vec![],
            vec![balance(1, &mine, &pk(4), "1", 0)],
            vec![balance(2, &theirs, &pk(5), "1", 0)],
        );
        assert_eq!(
            token_accounts_for_mint(&p, &mine),
            vec![keys[1].clone()],
            "only accounts of the asked-for mint — a transaction touches many tokens"
        );
    }

    #[test]
    fn native_deltas_and_fee_carry_the_price_signal() {
        let (mint, src, dst) = (pk(1), pk(2), pk(3));
        let (seller, buyer) = (pk(4), pk(5));
        let keys = vec![buyer.clone(), seller.clone(), src.clone(), dst.clone()];
        let mut p = payload(
            &keys,
            vec![spl(
                "transferChecked",
                json!({"source": src, "destination": dst, "mint": mint}),
            )],
            vec![balance(2, &mint, &seller, "1", 0)],
            vec![balance(3, &mint, &buyer, "1", 0)],
        );
        p["transaction"]["meta"]["fee"] = json!(5_000);
        p["transaction"]["meta"]["preBalances"] = json!([3_000_000_000u64, 0, 0, 0]);
        p["transaction"]["meta"]["postBalances"] =
            json!([1_999_995_000u64, 1_000_000_000u64, 0, 0]);

        let out = decode(&p);
        assert_eq!(out.fee, 5_000);
        assert_eq!(
            out.native_deltas,
            vec![(buyer, -1_000_005_000), (seller, 1_000_000_000),],
            "non-zero movements only, in account order"
        );
    }

    /// Every way a token account is opened names who pays for it, and that is
    /// not always the one who pays the fee. A `transfer` of tokens looks the
    /// same and pays nothing.
    #[test]
    fn whoever_pays_for_an_account_is_read_from_the_instruction() {
        let (sponsor, buyer, escrow) = (pk(4), pk(5), pk(6));
        let system = |name: &str, info: Value| json!({"program": "system", "programId": pk(93), "parsed": {"type": name, "info": info}});
        let mut p = payload(
            &[sponsor.clone(), buyer.clone()],
            vec![
                json!({
                    "program": "spl-associated-token-account",
                    "programId": pk(91),
                    "parsed": {"type": "create",
                               "info": {"account": pk(20), "source": buyer, "wallet": buyer}},
                }),
                system(
                    "createAccountWithSeed",
                    json!({"newAccount": pk(21), "source": escrow, "lamports": 2_039_280}),
                ),
                system(
                    "transfer",
                    json!({"destination": pk(22), "source": buyer, "lamports": 2_039_280}),
                ),
                // Topped up by somebody else, it is still the buyer's rent, and
                // so it is where somebody else's lamport came first.
                system(
                    "transfer",
                    json!({"destination": pk(22), "source": sponsor, "lamports": 1}),
                ),
                system(
                    "transfer",
                    json!({"destination": pk(26), "source": sponsor, "lamports": 1}),
                ),
                system(
                    "transfer",
                    json!({"destination": pk(26), "source": buyer, "lamports": 2_039_279}),
                ),
                // The System program moves nothing as readily, and that pays
                // for nothing: not for this account, and not for one that is
                // opened empty.
                system(
                    "transfer",
                    json!({"destination": pk(27), "source": sponsor, "lamports": 0}),
                ),
                json!({
                    "program": "spl-associated-token-account",
                    "programId": pk(91),
                    "parsed": {"type": "create",
                               "info": {"account": pk(27), "source": buyer, "wallet": buyer}},
                }),
                // Nor does whoever asks for an account that is there already,
                // or for one that somebody has paid for.
                json!({
                    "program": "spl-associated-token-account",
                    "programId": pk(91),
                    "parsed": {"type": "createIdempotent",
                               "info": {"account": pk(27), "source": sponsor, "wallet": buyer}},
                }),
                system(
                    "transfer",
                    json!({"destination": pk(29), "source": sponsor, "lamports": 2_039_280}),
                ),
                json!({
                    "program": "spl-associated-token-account",
                    "programId": pk(91),
                    "parsed": {"type": "create",
                               "info": {"account": pk(29), "source": buyer, "wallet": buyer}},
                }),
                system(
                    "createAccount",
                    json!({"newAccount": pk(28), "source": sponsor, "lamports": 0}),
                ),
                spl(
                    "transfer",
                    json!({"source": pk(23), "destination": pk(24), "amount": "1"}),
                ),
                json!({
                    "program": "spl-associated-token-account",
                    "programId": pk(91),
                    "parsed": {"type": "createIdempotent",
                               "info": {"account": pk(25), "source": sponsor, "wallet": buyer}},
                }),
            ],
            vec![],
            vec![],
        );
        // The associated token program creates the account by a call of its
        // own, which names the same payer. For one of the two it is recorded.
        p["transaction"]["meta"]["innerInstructions"] = json!([{
            "index": 0,
            "instructions": [system(
                "createAccount",
                json!({"newAccount": pk(20), "source": buyer, "lamports": 2_039_280}),
            )],
        }]);
        assert_eq!(
            decode(&p).funded_by,
            BTreeMap::from([
                (pk(20), buyer.clone()),
                (pk(21), escrow),
                (pk(22), buyer.clone()),
                (pk(25), sponsor.clone()),
                (pk(26), buyer.clone()),
                (pk(27), buyer),
                (pk(29), sponsor),
            ])
        );
    }

    /// The lamports in a closed account go to whoever the instruction says,
    /// which is not always the wallet that had it: a marketplace closes its
    /// escrow's account for the seller, by a call of its own.
    #[test]
    fn whoever_gets_what_was_in_a_closed_account_is_read_from_the_instruction() {
        let (seller, escrow, buyer) = (pk(50), pk(51), pk(52));
        let close = |account: String, whose: &str, owner: &String, to: &String| {
            let mut info = json!({"account": account, "destination": to});
            info[whose] = json!(owner);
            spl("closeAccount", info)
        };
        let mut p = payload(
            std::slice::from_ref(&seller),
            vec![
                spl("burn", json!({"account": pk(19), "amount": "1"})),
                close(pk(20), "owner", &seller, &seller),
                // Opened again and closed for somebody else.
                close(pk(21), "owner", &seller, &seller),
                close(pk(21), "owner", &seller, &buyer),
            ],
            vec![],
            vec![],
        );
        p["transaction"]["meta"]["innerInstructions"] = json!([{
            "index": 0,
            "instructions": [close(pk(22), "multisigOwner", &escrow, &seller)],
        }]);
        assert_eq!(
            decode(&p).refunded_to,
            BTreeMap::from([(pk(20), seller.clone()), (pk(21), buyer), (pk(22), seller)])
        );
    }

    /// Where the NFT was and is, per token account of its mint. That an account
    /// was not there yet is not the same as that it was empty.
    #[test]
    fn holdings_say_where_a_transaction_finds_the_nft_and_where_it_leaves_it() {
        let (mint, from, to, opened) = (pk(1), pk(2), pk(3), pk(4));
        let keys = vec![pk(50), from.clone(), to.clone(), opened.clone(), pk(5)];
        let p = payload(
            &keys,
            vec![],
            vec![
                balance(1, &mint, &pk(10), "1", 0),
                balance(2, &mint, &pk(11), "0", 0),
                balance(4, &pk(9), &pk(10), "1", 0),
            ],
            vec![
                balance(2, &mint, &pk(11), "1", 0),
                balance(3, &mint, &pk(12), "0", 0),
            ],
        );
        let holding = |account: &String, before, after| Holding {
            account: account.clone(),
            before,
            after,
        };
        let mut expected = vec![
            holding(&from, Some(true), None),
            holding(&to, Some(false), Some(true)),
            holding(&opened, None, Some(false)),
        ];
        expected.sort_by(|a, b| a.account.cmp(&b.account));
        assert_eq!(holdings(&p, &mint), expected);
        assert!(holdings(&p, &pk(8)).is_empty());
    }

    #[test]
    fn transfer_checked_reads_owners_from_balances() {
        let (src, dst, mint) = (pk(1), pk(2), pk(3));
        let keys = vec![pk(50), src.clone(), dst.clone(), mint.clone()];
        let p = payload(
            &keys,
            vec![spl(
                "transferChecked",
                json!({"source": src, "destination": dst, "mint": mint}),
            )],
            vec![balance(1, &mint, &pk(50), "1", 0)],
            vec![balance(2, &mint, &pk(51), "1", 0)],
        );
        let out = decode(&p);
        assert_eq!(out.events.len(), 1);
        let e = &out.events[0];
        assert_eq!(e.address, mint);
        assert_eq!(e.kind, DecodedKind::Transfer);
        assert_eq!(e.from_owner.as_deref(), Some(pk(50).as_str()));
        assert_eq!(e.to_owner.as_deref(), Some(pk(51).as_str()));
        assert_eq!(e.seq, 0);
        assert_eq!(out.fee_payer.as_deref(), Some(pk(50).as_str()));
        assert_eq!(out.programs, vec![pk(90)]);
    }

    /// The plain `transfer` instruction carries no mint, which is exactly why
    /// the decoder reads balances instead of instruction arguments.
    #[test]
    fn plain_transfer_without_a_mint_argument_still_decodes() {
        let (src, dst, mint) = (pk(1), pk(2), pk(3));
        let keys = vec![pk(50), src.clone(), dst.clone()];
        let p = payload(
            &keys,
            vec![spl(
                "transfer",
                json!({"source": src, "destination": dst, "amount": "1"}),
            )],
            vec![balance(1, &mint, &pk(50), "1", 0)],
            vec![balance(2, &mint, &pk(51), "1", 0)],
        );
        let out = decode(&p);
        assert_eq!(out.events.len(), 1);
        assert_eq!(out.events[0].address, mint);
        assert_eq!(out.events[0].to_owner.as_deref(), Some(pk(51).as_str()));
    }

    /// A fungible leg riding along in the same transaction must never be read
    /// as an ownership change.
    #[test]
    fn a_fungible_leg_is_ignored() {
        let (src, dst, mint) = (pk(1), pk(2), pk(3));
        let keys = vec![pk(50), src.clone(), dst.clone()];
        let p = payload(
            &keys,
            vec![spl(
                "transferChecked",
                json!({"source": src, "destination": dst, "mint": mint}),
            )],
            vec![balance(1, &mint, &pk(50), "1500000000", 9)],
            vec![balance(2, &mint, &pk(51), "1500000000", 9)],
        );
        assert!(decode(&p).events.is_empty());
    }

    #[test]
    fn moving_between_two_accounts_of_one_wallet_is_not_a_transfer() {
        let (src, dst, mint) = (pk(1), pk(2), pk(3));
        let keys = vec![pk(50), src.clone(), dst.clone()];
        let p = payload(
            &keys,
            vec![spl(
                "transferChecked",
                json!({"source": src, "destination": dst, "mint": mint}),
            )],
            vec![balance(1, &mint, &pk(50), "1", 0)],
            vec![balance(2, &mint, &pk(50), "1", 0)],
        );
        assert!(decode(&p).events.is_empty());
    }

    #[test]
    fn burn_and_mint_are_classified() {
        let (acct, mint) = (pk(1), pk(3));
        let keys = vec![pk(50), acct.clone()];

        let burn = payload(
            &keys,
            vec![spl("burn", json!({"account": acct, "mint": mint}))],
            vec![balance(1, &mint, &pk(50), "1", 0)],
            vec![],
        );
        let out = decode(&burn);
        assert_eq!(out.events[0].kind, DecodedKind::Burn);
        assert_eq!(out.events[0].from_owner.as_deref(), Some(pk(50).as_str()));
        assert_eq!(out.events[0].to_owner, None);

        let mint_tx = payload(
            &keys,
            vec![spl("mintTo", json!({"account": acct, "mint": mint}))],
            vec![],
            vec![balance(1, &mint, &pk(50), "1", 0)],
        );
        let out = decode(&mint_tx);
        assert_eq!(out.events[0].kind, DecodedKind::Mint);
        assert_eq!(out.events[0].from_owner, None);
        assert_eq!(out.events[0].to_owner.as_deref(), Some(pk(50).as_str()));
    }

    /// The transaction PIG-343 was opened for, instruction for instruction,
    /// with synthetic keys: slot 446457998 on 2026-09-12, one of the pigs a
    /// wallet took out of an old marketplace escrow and burned.
    ///
    /// `burner` makes an offer, opens a token account of its own, has the
    /// escrow program transfer the pig into it (a CPI signed by the escrow
    /// authority, hence the multisig form), burns it and closes the account.
    /// The only token balance in the whole transaction is the escrow's, before.
    fn move_and_burn() -> (Value, [String; 3]) {
        let (mint, burner, escrow_authority) = (pk(1), pk(20), pk(24));
        let (offer, fresh, escrow_account) = (pk(21), pk(22), pk(23));
        let (system, rent, escrow_program) = (pk(93), pk(94), pk(92));
        let keys = vec![
            burner.clone(),
            offer.clone(),
            fresh.clone(),
            mint.clone(),
            escrow_account.clone(),
            system.clone(),
            rent.clone(),
            pk(90),
            escrow_authority.clone(),
            escrow_program.clone(),
        ];
        let create_account = |account: &str, owner: &str, lamports: u64, space: u64| {
            json!({
                "program": "system", "programId": system,
                "parsed": {"type": "createAccount", "info": {
                    "source": burner, "newAccount": account, "owner": owner,
                    "lamports": lamports, "space": space,
                }},
            })
        };
        let mut p = payload(
            &keys,
            vec![
                create_account(&offer, &escrow_program, 100_000_000, 114),
                // "Offer": unparsed, and no token moves.
                json!({
                    "programId": escrow_program,
                    "accounts": [burner, escrow_account, offer, rent],
                    "data": "SYNoffer",
                }),
                create_account(&fresh, &pk(90), 2_039_280, 165),
                spl(
                    "initializeAccount",
                    json!({"account": fresh, "mint": mint, "owner": burner, "rentSysvar": rent}),
                ),
                // "Unlist": the transfer out of the escrow is its CPI.
                json!({
                    "programId": escrow_program,
                    "accounts": [burner, fresh, escrow_account, offer, escrow_authority, pk(90), mint],
                    "data": "SYNunlist",
                }),
                spl(
                    "burn",
                    json!({"account": fresh, "amount": "1", "authority": burner, "mint": mint}),
                ),
                spl(
                    "closeAccount",
                    json!({"account": fresh, "destination": burner, "owner": burner}),
                ),
            ],
            vec![balance(4, &mint, &escrow_authority, "1", 0)],
            vec![],
        );
        p["transaction"]["meta"]["innerInstructions"] = json!([{
            "index": 4,
            "instructions": [
                spl("transfer", json!({
                    "source": escrow_account, "destination": fresh, "amount": "1",
                    "multisigAuthority": escrow_authority, "signers": [escrow_authority],
                })),
                spl("closeAccount", json!({
                    "account": escrow_account, "destination": burner,
                    "multisigOwner": escrow_authority, "signers": [escrow_authority],
                })),
            ],
        }]);
        (p, [mint, escrow_authority, burner])
    }

    /// A token moved into an account and burned from it in one transaction.
    /// The account is opened and closed there too, so it has no balance on
    /// either side: read from the balances alone, the transfer has no receiver
    /// and the burn has no token, and this decoded to nothing while the pig
    /// stayed on the books with the escrow as its owner.
    #[test]
    fn a_move_and_a_burn_in_one_transaction_are_both_read() {
        let (p, [mint, escrow_authority, burner]) = move_and_burn();
        let out = decode(&p);
        assert_eq!(
            out.events,
            vec![
                TokenEvent {
                    address: mint.clone(),
                    kind: DecodedKind::Transfer,
                    from_owner: Some(escrow_authority),
                    // Named by `initializeAccount`: nothing else in the
                    // transaction says whose the new account is.
                    to_owner: Some(burner.clone()),
                    seq: 0,
                    instruction: "transfer".into(),
                },
                TokenEvent {
                    address: mint,
                    kind: DecodedKind::Burn,
                    from_owner: Some(burner),
                    to_owner: None,
                    seq: 1,
                    instruction: "burn".into(),
                },
            ]
        );
        assert_eq!(out.programs, vec![pk(93), pk(92), pk(90)]);
    }

    /// The same two steps through an account that was there all along and
    /// stays: its balance is `"0"` on both sides. The move was always read,
    /// from the post-balance's owner; the burn was not, because the account
    /// held nothing *before*.
    #[test]
    fn a_token_is_burned_from_where_the_transaction_put_it() {
        let (mint, src, dst) = (pk(1), pk(2), pk(3));
        let (seller, burner) = (pk(50), pk(51));
        let keys = vec![burner.clone(), src.clone(), dst.clone()];
        let p = payload(
            &keys,
            vec![
                spl(
                    "transfer",
                    json!({"source": src, "destination": dst, "amount": "1"}),
                ),
                spl(
                    "burnChecked",
                    json!({"account": dst, "mint": mint, "authority": burner,
                           "tokenAmount": {"amount": "1", "decimals": 0}}),
                ),
            ],
            vec![
                balance(1, &mint, &seller, "1", 0),
                balance(2, &mint, &burner, "0", 0),
            ],
            vec![balance(2, &mint, &burner, "0", 0)],
        );
        let kinds: Vec<_> = decode(&p)
            .events
            .into_iter()
            .map(|e| (e.kind, e.from_owner, e.to_owner, e.seq))
            .collect();
        assert_eq!(
            kinds,
            vec![
                (DecodedKind::Transfer, Some(seller), Some(burner.clone()), 0),
                (DecodedKind::Burn, Some(burner), None, 1),
            ]
        );
    }

    /// Two hops in one transaction. The second leaves an account that held
    /// nothing before, so it used to go unread and the timeline stopped at the
    /// wallet in the middle.
    #[test]
    fn a_second_hop_is_read_from_where_the_first_one_ended() {
        let (mint, a, b, c) = (pk(1), pk(2), pk(3), pk(4));
        let keys = vec![pk(50), a.clone(), b.clone(), c.clone()];
        let p = payload(
            &keys,
            vec![
                spl(
                    "transferChecked",
                    json!({"source": a, "destination": b, "mint": mint,
                           "tokenAmount": {"amount": "1", "decimals": 0}}),
                ),
                spl(
                    "transferChecked",
                    json!({"source": b, "destination": c, "mint": mint,
                           "tokenAmount": {"amount": "1", "decimals": 0}}),
                ),
            ],
            vec![
                balance(1, &mint, &pk(50), "1", 0),
                balance(2, &mint, &pk(51), "0", 0),
            ],
            vec![
                balance(1, &mint, &pk(50), "0", 0),
                balance(2, &mint, &pk(51), "0", 0),
                balance(3, &mint, &pk(52), "1", 0),
            ],
        );
        let hops: Vec<_> = decode(&p)
            .events
            .into_iter()
            .map(|e| (e.from_owner, e.to_owner, e.seq))
            .collect();
        assert_eq!(
            hops,
            vec![
                (Some(pk(50)), Some(pk(51)), 0),
                (Some(pk(51)), Some(pk(52)), 1),
            ]
        );
    }

    /// A wallet moving its own token into a fresh account of its own is not a
    /// transfer — but the token is in that account now, and the burn that
    /// follows has to find it there.
    #[test]
    fn a_token_is_followed_through_a_move_that_is_not_reported() {
        let (mint, old, fresh, owner) = (pk(1), pk(2), pk(3), pk(50));
        let keys = vec![owner.clone(), old.clone(), fresh.clone()];
        let p = payload(
            &keys,
            vec![
                json!({
                    "program": "spl-associated-token-account", "programId": pk(91),
                    "parsed": {"type": "create",
                               "info": {"account": fresh, "mint": mint, "wallet": owner}},
                }),
                spl(
                    "transfer",
                    json!({"source": old, "destination": fresh, "amount": "1"}),
                ),
                spl(
                    "burn",
                    json!({"account": fresh, "amount": "1", "mint": mint}),
                ),
            ],
            vec![balance(1, &mint, &owner, "1", 0)],
            vec![],
        );
        let out = decode(&p);
        assert_eq!(out.events.len(), 1, "{:?}", out.events);
        assert_eq!(out.events[0].kind, DecodedKind::Burn);
        assert_eq!(out.events[0].from_owner.as_deref(), Some(owner.as_str()));
        assert_eq!(out.events[0].seq, 0);
    }

    /// The token program accepts an amount of zero. An account holding an NFT
    /// can therefore be named by a `burn` or a `transfer` that moves nothing,
    /// and a burn is the one thing recorded here that is never taken back.
    #[test]
    fn an_instruction_that_moves_nothing_is_not_an_event() {
        let (mint, src, dst) = (pk(1), pk(2), pk(3));
        let keys = vec![pk(50), src.clone(), dst.clone()];
        for (name, info) in [
            ("burn", json!({"account": src, "amount": "0", "mint": mint})),
            (
                "burnChecked",
                json!({"account": src, "mint": mint,
                       "tokenAmount": {"amount": "0", "decimals": 0}}),
            ),
            (
                "transfer",
                json!({"source": src, "destination": dst, "amount": "0"}),
            ),
            (
                "transferChecked",
                json!({"source": src, "destination": dst, "mint": mint,
                       "tokenAmount": {"amount": "0", "decimals": 0}}),
            ),
        ] {
            let p = payload(
                &keys,
                vec![spl(name, info)],
                vec![balance(1, &mint, &pk(50), "1", 0)],
                vec![
                    balance(1, &mint, &pk(50), "1", 0),
                    balance(2, &mint, &pk(51), "0", 0),
                ],
            );
            assert!(decode(&p).events.is_empty(), "{name} of nothing was read");
        }
    }

    /// One base unit of a fungible token, burned from an account opened and
    /// closed in the same transaction, looks like the move-and-burn above in
    /// every respect but one: no pre-balance ever showed it to be an NFT. The
    /// ledger only carries what it has seen as exactly one indivisible token.
    #[test]
    fn a_fungible_leg_through_a_fresh_account_is_not_an_nft() {
        let (mint, src, fresh, owner) = (pk(1), pk(2), pk(3), pk(50));
        let keys = vec![owner.clone(), src.clone(), fresh.clone()];
        let p = payload(
            &keys,
            vec![
                spl(
                    "initializeAccount3",
                    json!({"account": fresh, "mint": mint, "owner": pk(51)}),
                ),
                spl(
                    "transfer",
                    json!({"source": src, "destination": fresh, "amount": "1"}),
                ),
                spl(
                    "burn",
                    json!({"account": fresh, "amount": "1", "mint": mint}),
                ),
            ],
            vec![balance(1, &mint, &owner, "1500000000", 9)],
            vec![balance(1, &mint, &owner, "1499999999", 9)],
        );
        assert!(decode(&p).events.is_empty());
    }

    /// `setAuthority` the way a node parses it: `from` signs the token account
    /// over to `to`.
    fn hand_over(account: &str, from: &str, to: &str) -> Value {
        spl(
            "setAuthority",
            json!({"account": account, "authority": from,
                   "authorityType": "accountOwner", "newAuthority": to}),
        )
    }

    /// What was read, reduced to who had it, who has it and what said so.
    fn hops(out: &Decoded) -> Vec<(Option<&str>, Option<&str>, i16, &str)> {
        out.events
            .iter()
            .map(|e| {
                (
                    e.from_owner.as_deref(),
                    e.to_owner.as_deref(),
                    e.seq,
                    e.instruction.as_str(),
                )
            })
            .collect()
    }

    /// A listing that moves nothing: Magic Eden's second program has the
    /// seller sign the token account over to its escrow wallet and leaves the
    /// token in it. Only moves were read, so the timeline went on naming the
    /// seller for as long as the pig stayed listed. The shape of a Pig Mud
    /// listing of 2023-11-02, with synthetic keys (PIG-187).
    #[test]
    fn a_listing_that_signs_the_account_over_is_a_transfer_to_the_escrow() {
        let (mint, account, marketplace) = (pk(1), pk(2), pk(92));
        let (seller, escrow) = (pk(10), pk(11));
        let keys = vec![seller.clone(), account.clone(), mint.clone()];
        let mut p = payload(
            &keys,
            vec![json!({
                "programId": marketplace,
                "accounts": [seller, account, mint],
                "data": "SYNsell",
            })],
            vec![balance(1, &mint, &seller, "1", 0)],
            vec![balance(1, &mint, &escrow, "1", 0)],
        );
        p["transaction"]["meta"]["innerInstructions"] = json!([{
            "index": 0,
            "instructions": [hand_over(&account, &seller, &escrow)],
        }]);
        let out = decode(&p);
        assert_eq!(
            out.events,
            vec![TokenEvent {
                address: mint,
                kind: DecodedKind::Transfer,
                from_owner: Some(seller),
                to_owner: Some(escrow),
                seq: 0,
                instruction: "setAuthority".into(),
            }]
        );
        assert_eq!(out.programs, vec![marketplace, pk(90)]);
    }

    /// The way back, and the way one wallet emptied an old escrow in 2026: the
    /// escrow is a program's address and signs along with other accounts, so
    /// the node names it `multisigAuthority`. The accounts of the same NFT
    /// handed over beside it are empty, and nobody's token changes hands with
    /// them.
    #[test]
    fn an_escrow_hands_back_the_account_with_the_token_in_it() {
        let (mint, account, empty, unseen) = (pk(1), pk(2), pk(3), pk(4));
        let (escrow, taker) = (pk(11), pk(10));
        let keys = vec![taker.clone(), account.clone(), empty.clone()];
        let from_the_escrow = |account: &str| {
            spl(
                "setAuthority",
                json!({"account": account, "authorityType": "accountOwner",
                       "multisigAuthority": escrow, "signers": [escrow],
                       "newAuthority": taker}),
            )
        };
        let p = payload(
            &keys,
            vec![
                from_the_escrow(&empty),
                from_the_escrow(&account),
                from_the_escrow(&unseen),
            ],
            vec![
                balance(1, &mint, &escrow, "1", 0),
                balance(2, &mint, &escrow, "0", 0),
            ],
            vec![
                balance(1, &mint, &taker, "1", 0),
                balance(2, &mint, &taker, "0", 0),
            ],
        );
        assert_eq!(
            hops(&decode(&p)),
            vec![(
                Some(escrow.as_str()),
                Some(taker.as_str()),
                0,
                "setAuthority"
            )]
        );
    }

    /// The older kind of listing moves the token into an account opened for
    /// it and then signs that account over. The transfer's receiver is read
    /// from the end of the transaction, so it names the escrow already, and
    /// that is how such a listing has always been stored. The hand-over after
    /// it is not a second event.
    #[test]
    fn a_listing_through_a_fresh_account_is_still_one_transfer() {
        let (mint, held, fresh) = (pk(1), pk(2), pk(3));
        let (seller, escrow) = (pk(10), pk(11));
        let keys = vec![seller.clone(), held.clone(), fresh.clone()];
        let p = payload(
            &keys,
            vec![
                spl(
                    "initializeAccount",
                    json!({"account": fresh, "mint": mint, "owner": seller}),
                ),
                spl(
                    "transfer",
                    json!({"source": held, "destination": fresh, "amount": "1"}),
                ),
                hand_over(&fresh, &seller, &escrow),
            ],
            vec![balance(1, &mint, &seller, "1", 0)],
            vec![balance(2, &mint, &escrow, "1", 0)],
        );
        assert_eq!(
            hops(&decode(&p)),
            vec![(Some(seller.as_str()), Some(escrow.as_str()), 0, "transfer")]
        );
    }

    /// A hand-over the transaction does not end with is a step on the way. A
    /// marketplace that takes a listing and fills it at once has one sale, from
    /// the seller to the buyer, stored since long before hand-overs were read;
    /// naming the escrow in between would renumber it and price it twice.
    #[test]
    fn a_hand_over_followed_by_a_move_is_part_of_that_move() {
        let (mint, account, bought) = (pk(1), pk(2), pk(3));
        let (seller, escrow, buyer) = (pk(10), pk(11), pk(12));
        let keys = vec![buyer.clone(), account.clone(), bought.clone()];
        let filled = payload(
            &keys,
            vec![
                hand_over(&account, &seller, &escrow),
                spl(
                    "transfer",
                    json!({"source": account, "destination": bought, "amount": "1"}),
                ),
            ],
            vec![balance(1, &mint, &seller, "1", 0)],
            vec![balance(2, &mint, &buyer, "1", 0)],
        );
        assert_eq!(
            hops(&decode(&filled)),
            vec![(Some(seller.as_str()), Some(buyer.as_str()), 0, "transfer")]
        );

        let burned = payload(
            &keys,
            vec![
                hand_over(&account, &seller, &buyer),
                spl("burn", json!({"account": account, "amount": "1"})),
            ],
            vec![balance(1, &mint, &seller, "1", 0)],
            vec![],
        );
        assert_eq!(
            hops(&decode(&burned)),
            vec![(Some(seller.as_str()), None, 0, "burn")]
        );
    }

    /// Handed over twice, the account went from the first wallet to the last.
    /// Handed over and back, it never changed hands.
    #[test]
    fn only_the_net_effect_of_several_hand_overs_is_a_transfer() {
        let (mint, account) = (pk(1), pk(2));
        let (seller, escrow, buyer) = (pk(10), pk(11), pk(12));
        let keys = vec![seller.clone(), account.clone()];
        let ends_with = |last: &str| {
            payload(
                &keys,
                vec![
                    hand_over(&account, &seller, &escrow),
                    hand_over(&account, &escrow, last),
                ],
                vec![balance(1, &mint, &seller, "1", 0)],
                vec![balance(1, &mint, last, "1", 0)],
            )
        };
        assert_eq!(
            hops(&decode(&ends_with(&buyer))),
            vec![(
                Some(seller.as_str()),
                Some(buyer.as_str()),
                0,
                "setAuthority"
            )]
        );
        assert!(decode(&ends_with(&seller)).events.is_empty());
    }

    /// `setAuthority` also passes on the right to close an account, to mint or
    /// to freeze. Every mint of an edition does the last two.
    #[test]
    fn an_authority_that_is_not_the_owner_changes_nobodys_token() {
        let (mint, account, holder) = (pk(1), pk(2), pk(10));
        let keys = vec![holder.clone(), account.clone(), mint.clone()];
        let unmoved = || vec![balance(1, &mint, &holder, "1", 0)];
        for (subject, address, authority) in [
            ("account", &account, "closeAccount"),
            ("mint", &mint, "mintTokens"),
            ("mint", &mint, "freezeAccount"),
        ] {
            let p = payload(
                &keys,
                vec![spl(
                    "setAuthority",
                    json!({subject: address, "authority": holder,
                           "authorityType": authority, "newAuthority": pk(11)}),
                )],
                unmoved(),
                unmoved(),
            );
            assert!(decode(&p).events.is_empty(), "{authority}");
        }
    }

    /// A 2021 listing. The balances name no owner, so the transfer into the
    /// fresh account is known to be the seller's own only because the account
    /// was opened for the seller in the same transaction, and the hand-over
    /// states both of its wallets itself. No owner map is needed, and an entry
    /// about an earlier life of that account does not get in the way.
    #[test]
    fn a_2021_hand_over_names_both_wallets_itself() {
        let (mint, held, fresh) = (pk(1), pk(2), pk(3));
        let (seller, escrow) = (pk(10), pk(11));
        let keys = vec![seller.clone(), held.clone(), fresh.clone()];
        let open = spl(
            "initializeAccount",
            json!({"account": fresh, "mint": mint, "owner": seller}),
        );
        let transfer = spl(
            "transfer",
            json!({"source": held, "destination": fresh, "amount": "1"}),
        );
        let p = payload(
            &keys,
            vec![open, transfer, hand_over(&fresh, &seller, &escrow)],
            vec![undated_balance(1, &mint, "1")],
            vec![undated_balance(2, &mint, "1")],
        );
        let ctx = DecodeContext {
            token_account_owners: [(held, seller.clone()), (fresh.clone(), pk(77))]
                .into_iter()
                .collect(),
            ..DecodeContext::default()
        };
        assert_eq!(
            hops(&decode_json(&p, &ctx)),
            vec![(
                Some(seller.as_str()),
                Some(escrow.as_str()),
                0,
                "setAuthority"
            )]
        );

        // Handed over where it lies, there is nothing to look up at all.
        let p = payload(
            &keys,
            vec![hand_over(&fresh, &seller, &escrow)],
            vec![undated_balance(2, &mint, "1")],
            vec![undated_balance(2, &mint, "1")],
        );
        assert_eq!(
            hops(&decode(&p)),
            vec![(
                Some(seller.as_str()),
                Some(escrow.as_str()),
                0,
                "setAuthority"
            )]
        );
    }

    /// Read last, a hand-over takes the number after the events the older
    /// decoder read, so a stored transaction read again is only added to
    /// (`data-model::activity::contradicts`). Here a 2021 transfer reaches a
    /// wallet whose account is then signed over, both in one transaction.
    #[test]
    fn a_hand_over_after_a_reported_transfer_is_the_next_event() {
        let (mint, held, fresh) = (pk(1), pk(2), pk(3));
        let (sender, holder, escrow) = (pk(9), pk(10), pk(11));
        let keys = vec![sender.clone(), held.clone(), fresh.clone()];
        let p = payload(
            &keys,
            vec![
                spl(
                    "initializeAccount",
                    json!({"account": fresh, "mint": mint, "owner": holder}),
                ),
                spl(
                    "transfer",
                    json!({"source": held, "destination": fresh, "amount": "1"}),
                ),
                hand_over(&fresh, &holder, &escrow),
            ],
            vec![undated_balance(1, &mint, "1")],
            vec![undated_balance(2, &mint, "1")],
        );
        let ctx = DecodeContext {
            token_account_owners: [(held, sender.clone())].into_iter().collect(),
            ..DecodeContext::default()
        };
        assert_eq!(
            hops(&decode_json(&p, &ctx)),
            vec![
                (Some(sender.as_str()), Some(holder.as_str()), 0, "transfer"),
                (
                    Some(holder.as_str()),
                    Some(escrow.as_str()),
                    1,
                    "setAuthority"
                ),
            ]
        );
    }

    /// An account can be signed over before the token gets there. No NFT
    /// changes hands with an empty account, but the one that comes in next
    /// comes to its new owner, whatever was known about the account before.
    #[test]
    fn a_token_sent_to_an_account_handed_over_while_empty_goes_to_its_new_owner() {
        let (mint, held, other) = (pk(1), pk(2), pk(3));
        let (seller, before, escrow) = (pk(10), pk(11), pk(12));
        let keys = vec![seller.clone(), held.clone(), other.clone()];
        let transfer = spl(
            "transfer",
            json!({"source": held, "destination": other, "amount": "1"}),
        );

        // 2021, and the account is opened for the seller first. Read as still
        // theirs, the listing would be a wallet moving its own token.
        let open = spl(
            "initializeAccount",
            json!({"account": other, "mint": mint, "owner": seller}),
        );
        let listed = payload(
            &keys,
            vec![open, hand_over(&other, &seller, &escrow), transfer.clone()],
            vec![undated_balance(1, &mint, "1")],
            vec![undated_balance(2, &mint, "1")],
        );
        let ctx = DecodeContext {
            token_account_owners: [(held.clone(), seller.clone()), (other.clone(), pk(77))]
                .into_iter()
                .collect(),
            ..DecodeContext::default()
        };
        let to_the_escrow = (Some(seller.as_str()), Some(escrow.as_str()), 0, "transfer");
        assert_eq!(hops(&decode_json(&listed, &ctx)), vec![to_the_escrow]);

        // An account that was there all along and is closed by the end: only
        // the balance from before names an owner, and it is out of date.
        let passed_through = payload(
            &keys,
            vec![
                hand_over(&other, &before, &escrow),
                transfer,
                spl("burn", json!({"account": other, "amount": "1"})),
            ],
            vec![
                balance(1, &mint, &seller, "1", 0),
                balance(2, &mint, &before, "0", 0),
            ],
            vec![],
        );
        assert_eq!(
            hops(&decode(&passed_through)),
            vec![to_the_escrow, (Some(escrow.as_str()), None, 1, "burn")]
        );

        // And with no token in it, nothing happened to any NFT.
        let empty = vec![balance(2, &mint, &before, "0", 0)];
        let returned = payload(
            &keys,
            vec![hand_over(&other, &before, &escrow)],
            empty,
            vec![balance(2, &mint, &escrow, "0", 0)],
        );
        assert!(decode(&returned).events.is_empty());
    }

    /// The owner map is built from these pairs twice over: the first pair of an
    /// account says whose it was before, the last whose it is from here on.
    #[test]
    fn harvested_owners_come_in_the_order_they_held_the_account() {
        let (mint, account, fresh) = (pk(1), pk(2), pk(3));
        let (seller, escrow, wallet) = (pk(10), pk(11), pk(12));
        let keys = vec![seller.clone(), account.clone(), fresh.clone()];
        let opening = spl(
            "initializeAccount3",
            json!({"account": fresh, "mint": mint, "owner": wallet}),
        );
        let mut p = payload(
            &keys,
            vec![opening, hand_over(&account, &seller, &escrow)],
            vec![undated_balance(1, &mint, "1")],
            vec![undated_balance(1, &mint, "1")],
        );
        assert_eq!(
            harvest_token_account_owners(&p),
            vec![
                (fresh.clone(), wallet),
                (account.clone(), seller.clone()),
                (account.clone(), escrow.clone()),
            ]
        );

        // Balances that name the owner agree with it, before and after.
        p["transaction"]["meta"]["preTokenBalances"] = json!([balance(1, &mint, &seller, "1", 0)]);
        p["transaction"]["meta"]["postTokenBalances"] = json!([balance(1, &mint, &escrow, "1", 0)]);
        let owners: Vec<String> = harvest_token_account_owners(&p)
            .into_iter()
            .filter(|(of, _)| *of == account)
            .map(|(_, owner)| owner)
            .collect();
        assert_eq!(
            owners,
            vec![seller.clone(), seller.clone(), escrow.clone(), escrow]
        );

        // A failed transaction opened nothing and gave nothing away. What its
        // balances say is still so.
        p["transaction"]["meta"]["err"] = json!({"InstructionError": [1, "Custom"]});
        p["transaction"]["meta"]["postTokenBalances"] = json!([balance(1, &mint, &seller, "1", 0)]);
        assert_eq!(
            harvest_token_account_owners(&p),
            vec![(account.clone(), seller.clone()), (account, seller)]
        );
    }

    /// One signature, two assets — the swap shape. Each asset's own counter
    /// starts at 0.
    #[test]
    fn two_assets_in_one_transaction_each_start_at_seq_zero() {
        let (a1, a2, m1, m2) = (pk(1), pk(2), pk(3), pk(4));
        let keys = vec![pk(50), a1.clone(), a2.clone()];
        let p = payload(
            &keys,
            vec![
                spl("burn", json!({"account": a1, "mint": m1})),
                spl("mintTo", json!({"account": a2, "mint": m2})),
            ],
            vec![balance(1, &m1, &pk(50), "1", 0)],
            vec![balance(2, &m2, &pk(50), "1", 0)],
        );
        let out = decode(&p);
        assert_eq!(out.events.len(), 2);
        assert!(out.events.iter().all(|e| e.seq == 0));
    }

    /// The same asset twice in one transaction is what `seq` exists for.
    #[test]
    fn the_same_asset_twice_gets_increasing_seq() {
        let (a1, a2, a3, mint) = (pk(1), pk(2), pk(4), pk(3));
        let keys = vec![pk(50), a1.clone(), a2.clone(), a3.clone()];
        let p = payload(
            &keys,
            vec![
                spl(
                    "transferChecked",
                    json!({"source": a1, "destination": a2, "mint": mint}),
                ),
                spl(
                    "transferChecked",
                    json!({"source": a2, "destination": a3, "mint": mint}),
                ),
            ],
            vec![
                balance(1, &mint, &pk(50), "1", 0),
                balance(2, &mint, &pk(51), "1", 0),
            ],
            vec![
                balance(2, &mint, &pk(51), "1", 0),
                balance(3, &mint, &pk(52), "1", 0),
            ],
        );
        let out = decode(&p);
        assert_eq!(out.events.len(), 2);
        assert_eq!(out.events[0].seq, 0);
        assert_eq!(out.events[1].seq, 1);
    }

    #[test]
    fn a_failed_transaction_decodes_to_nothing() {
        let (src, dst, mint) = (pk(1), pk(2), pk(3));
        let keys = vec![pk(50), src.clone(), dst.clone()];
        let mut p = payload(
            &keys,
            vec![spl(
                "transferChecked",
                json!({"source": src, "destination": dst, "mint": mint}),
            )],
            vec![balance(1, &mint, &pk(50), "1", 0)],
            vec![balance(2, &mint, &pk(51), "1", 0)],
        );
        p["transaction"]["meta"]["err"] = json!({"InstructionError": [0, "Custom"]});
        assert!(decode(&p).is_empty());
    }

    #[test]
    fn a_core_instruction_is_found_by_its_collection_account() {
        let (asset, collection) = (pk(10), pk(11));
        let ctx = core_ctx(&collection);
        let keys = vec![pk(50), asset.clone(), collection.clone()];
        let p = payload(
            &keys,
            vec![json!({
                "programId": pk(91),
                "accounts": [asset, collection.clone()],
                "data": "SYNdata",
            })],
            vec![],
            vec![],
        );
        let out = decode_json(&p, &ctx);
        assert_eq!(
            out.core,
            vec![CoreTouch {
                asset: pk(10),
                collection
            }]
        );
    }

    /// A collection-level instruction (the collection itself at account 0) is
    /// not an asset touch.
    #[test]
    fn a_collection_level_instruction_is_not_an_asset_touch() {
        let collection = pk(11);
        let ctx = core_ctx(&collection);
        let keys = vec![pk(50), collection.clone()];
        let p = payload(
            &keys,
            vec![json!({
                "programId": pk(91), "accounts": [collection.clone(), pk(60)], "data": "SYNdata",
            })],
            vec![],
            vec![],
        );
        assert!(decode_json(&p, &ctx).core.is_empty());
    }

    /// `collection`, registered with `pk(91)` standing in for the Core program.
    fn core_ctx(collection: &str) -> DecodeContext {
        DecodeContext {
            core_collections: [(collection.to_string(), Some(pk(91)))]
                .into_iter()
                .collect(),
            ..DecodeContext::default()
        }
    }

    /// An unparsed Core instruction. `pk(91)` stands in for the Core program,
    /// which is also what Core expects in place of an omitted optional account.
    fn core_ix(accounts: &[String], data: &[u8]) -> Value {
        json!({
            "programId": pk(91),
            "accounts": accounts,
            "data": bs58::encode(data).into_string(),
        })
    }

    /// `CreateV2` data: `AccountState`, name, URI, no plugins, no adapters.
    fn create_v2(name: &str, uri: &str) -> Vec<u8> {
        let mut data = vec![CORE_CREATE_V2, 0];
        for text in [name, uri] {
            data.extend((text.len() as u32).to_le_bytes());
            data.extend(text.as_bytes());
        }
        data.extend([0, 0]);
        data
    }

    /// The shape of every Piggy Gang sale on mainnet: a marketplace
    /// instruction that carries the collection somewhere in its list, and
    /// Core's `TransferV1` as its CPI. The transfer is read from the
    /// instruction; the marketplace instruction is not a touch at all.
    #[test]
    fn a_core_transfer_names_its_new_owner() {
        let (asset, collection, buyer, escrow) = (pk(10), pk(11), pk(30), pk(31));
        let core = pk(91);
        let keys = vec![buyer.clone(), asset.clone(), collection.clone()];
        let mut p = payload(
            &keys,
            vec![json!({
                "programId": pk(92),
                "accounts": [buyer.clone(), pk(40), pk(41), collection.clone(), asset.clone(), core.clone()],
                // An Anchor discriminator that happens to open with TransferV1's byte.
                "data": bs58::encode([CORE_TRANSFER_V1, 1, 2, 3, 4, 5, 6, 7, 8]).into_string(),
            })],
            vec![],
            vec![],
        );
        p["transaction"]["meta"]["innerInstructions"] = json!([{
            "index": 0,
            "instructions": [core_ix(
                &[asset.clone(), collection.clone(), buyer.clone(), escrow, buyer.clone(), core.clone(), core],
                &[CORE_TRANSFER_V1, 0],
            )],
        }]);

        let out = decode_json(&p, &core_ctx(&collection));
        assert_eq!(
            out.events,
            vec![TokenEvent {
                address: asset.clone(),
                kind: DecodedKind::Transfer,
                from_owner: None,
                to_owner: Some(buyer),
                seq: 0,
                instruction: "TransferV1".into(),
            }]
        );
        assert_eq!(out.core, vec![CoreTouch { asset, collection }]);
    }

    /// The Core swap: one transaction mints the asset to its owner. A burn
    /// carries no owner at all, so none is claimed.
    #[test]
    fn a_core_mint_and_burn_are_read_from_the_instruction() {
        let (minted, burned, collection, owner) = (pk(10), pk(12), pk(11), pk(30));
        let core = pk(91);
        let keys = vec![owner.clone(), minted.clone(), collection.clone()];
        let p = payload(
            &keys,
            vec![
                core_ix(
                    &[
                        minted.clone(),
                        collection.clone(),
                        pk(40),
                        owner.clone(),
                        owner.clone(),
                        core.clone(),
                        pk(41),
                        core.clone(),
                    ],
                    &create_v2("#6388", "https://example.invalid/6388.json"),
                ),
                core_ix(
                    &[
                        burned.clone(),
                        collection.clone(),
                        owner.clone(),
                        core.clone(),
                        core.clone(),
                        core,
                    ],
                    &[CORE_BURN_V1, 0],
                ),
            ],
            vec![],
            vec![],
        );

        let out = decode_json(&p, &core_ctx(&collection));
        let kinds: Vec<_> = out
            .events
            .iter()
            .map(|e| {
                (
                    e.address.as_str(),
                    e.kind,
                    e.to_owner.as_deref(),
                    e.instruction.as_str(),
                )
            })
            .collect();
        assert_eq!(
            kinds,
            vec![
                (
                    minted.as_str(),
                    DecodedKind::Mint,
                    Some(owner.as_str()),
                    "CreateV2"
                ),
                (burned.as_str(), DecodedKind::Burn, None, "BurnV1"),
            ]
        );
        assert!(out.events.iter().all(|e| e.from_owner.is_none()));
        assert_eq!(out.core.len(), 2);
    }

    /// Core passes its own program id for an optional account it was not
    /// given. An omitted owner is a default Core resolves, not one we restate.
    #[test]
    fn an_omitted_core_owner_is_left_to_das() {
        let (asset, collection) = (pk(10), pk(11));
        let core = pk(91);
        let keys = vec![pk(30), asset.clone(), collection.clone()];
        let p = payload(
            &keys,
            vec![
                core_ix(
                    &[
                        asset.clone(),
                        collection.clone(),
                        pk(40),
                        pk(30),
                        core.clone(),
                        core.clone(),
                        pk(41),
                        core.clone(),
                    ],
                    &create_v2("#1", "https://example.invalid/1.json"),
                ),
                core_ix(
                    &[
                        asset.clone(),
                        collection.clone(),
                        pk(30),
                        core.clone(),
                        core.clone(),
                        core.clone(),
                        core,
                    ],
                    &[CORE_TRANSFER_V1, 0],
                ),
            ],
            vec![],
            vec![],
        );

        let out = decode_json(&p, &core_ctx(&collection));
        assert!(out.events.is_empty(), "{:?}", out.events);
        assert_eq!(out.core, vec![CoreTouch { asset, collection }]);
    }

    /// A `TransferV1` laid out exactly as Core lays it out, issued by `program`.
    fn transfer_v1(asset: &str, collection: &str, to: &str, program: &str) -> Value {
        json!({
            "programId": program,
            "accounts": [asset, collection, to, to, to, program, program],
            "data": bs58::encode([CORE_TRANSFER_V1, 0]).into_string(),
        })
    }

    /// Core's layout is no proof that Core issued it: any program can be
    /// invoked with our collection at account 1 and `[14, 0]` as its data, and
    /// the transaction succeeds. Believing it would hand the asset to whoever
    /// wrote it. It stays a touch, which DAS answers truthfully.
    #[test]
    fn a_lookalike_from_another_program_is_only_a_touch() {
        let (asset, collection, stranger) = (pk(10), pk(11), pk(66));
        let keys = vec![stranger.clone(), asset.clone(), collection.clone()];
        let p = payload(
            &keys,
            vec![transfer_v1(&asset, &collection, &stranger, &pk(92))],
            vec![],
            vec![],
        );

        let out = decode_json(&p, &core_ctx(&collection));
        assert!(out.events.is_empty(), "{:?}", out.events);
        assert_eq!(out.core, vec![CoreTouch { asset, collection }]);
    }

    /// A collection the registry names no program for gets the DAS path for
    /// every instruction, Core's own included.
    #[test]
    fn without_a_registered_program_core_stays_a_touch() {
        let (asset, collection, buyer) = (pk(10), pk(11), pk(30));
        let keys = vec![buyer.clone(), asset.clone(), collection.clone()];
        let p = payload(
            &keys,
            vec![transfer_v1(&asset, &collection, &buyer, &pk(91))],
            vec![],
            vec![],
        );
        let unregistered = DecodeContext {
            core_collections: [(collection.clone(), None)].into_iter().collect(),
            ..DecodeContext::default()
        };

        let out = decode_json(&p, &unregistered);
        assert!(out.events.is_empty(), "{:?}", out.events);
        assert_eq!(
            out.core,
            vec![CoreTouch {
                asset: asset.clone(),
                collection: collection.clone()
            }]
        );
        assert_eq!(
            decode_json(&p, &core_ctx(&collection)).events.len(),
            1,
            "the same instruction is read once the program is registered"
        );
    }

    /// What carries no ownership change, and what this decoder has never seen
    /// on mainnet, stays a touch: the pipeline refreshes it from DAS.
    #[test]
    fn other_core_instructions_stay_touches() {
        let collection = pk(11);
        let core = pk(91);
        let seven = |asset: &String| {
            vec![
                asset.clone(),
                collection.clone(),
                pk(30),
                pk(30),
                pk(31),
                core.clone(),
                core.clone(),
            ]
        };
        let (updated, compressed, malformed) = (pk(10), pk(12), pk(13));
        let keys = vec![pk(30), updated.clone(), collection.clone()];
        let mut truncated = create_v2("#1", "https://example.invalid/1.json");
        truncated.truncate(12);
        let p = payload(
            &keys,
            vec![
                // UpdateV2.
                core_ix(&seven(&updated), &[30, 1, 2, 3]),
                // A compressed asset's transfer carries its proof.
                core_ix(&seven(&compressed), &[CORE_TRANSFER_V1, 1, 9, 9, 9]),
                // A CreateV2 whose URI runs past the end of the data.
                core_ix(
                    &[
                        malformed.clone(),
                        collection.clone(),
                        pk(40),
                        pk(30),
                        pk(30),
                        core.clone(),
                        pk(41),
                        core,
                    ],
                    &truncated,
                ),
            ],
            vec![],
            vec![],
        );

        let out = decode_json(&p, &core_ctx(&collection));
        assert!(out.events.is_empty(), "{:?}", out.events);
        let touched: Vec<&str> = out.core.iter().map(|t| t.asset.as_str()).collect();
        assert_eq!(
            touched,
            vec![updated.as_str(), compressed.as_str(), malformed.as_str()]
        );
    }

    /// The gap-recovery path feeds `getTransaction`'s nesting into the same
    /// decoder, so both paths must produce identical results.
    #[test]
    fn the_get_transaction_shape_decodes_identically() {
        let (src, dst, mint) = (pk(1), pk(2), pk(3));
        let keys = vec![pk(50), src.clone(), dst.clone()];
        let ws = payload(
            &keys,
            vec![spl(
                "transferChecked",
                json!({"source": src, "destination": dst, "mint": mint}),
            )],
            vec![balance(1, &mint, &pk(50), "1", 0)],
            vec![balance(2, &mint, &pk(51), "1", 0)],
        );
        // getTransaction hoists `transaction` and `meta` one level up.
        let rpc = json!({
            "slot": 100,
            "blockTime": 1_700_000_000,
            "transaction": ws["transaction"]["transaction"].clone(),
            "meta": ws["transaction"]["meta"].clone(),
        });
        assert_eq!(decode(&ws).events, decode(&rpc).events);
        assert!(!decode(&rpc).events.is_empty());
    }

    /// A version-1 transaction, as `getTransaction` returns it under
    /// `jsonParsed` — built from the one that burned a pig on 2026-10-27
    /// (slot 462136568), with synthetic keys. The message gains a
    /// `transactionConfig` and loses nothing this decoder reads, so the burn a
    /// cleanup program makes by CPI comes out like any other.
    #[test]
    fn a_version_1_transaction_decodes_like_any_other() {
        let (mint, account, owner, program) = (pk(1), pk(2), pk(50), pk(92));
        let rpc = json!({
            "slot": 100,
            "blockTime": 1_700_000_000,
            "version": 1,
            "transaction": {
                "signatures": ["SYNsig"],
                "message": {
                    "accountKeys": [
                        {"pubkey": owner, "signer": true, "source": "transaction", "writable": true},
                        {"pubkey": account, "signer": false, "source": "transaction", "writable": true},
                        {"pubkey": mint, "signer": false, "source": "transaction", "writable": true},
                    ],
                    "instructions": [{
                        "programId": program, "accounts": [owner, account, mint],
                        "data": "SYNburn", "stackHeight": 1,
                    }],
                    "recentBlockhash": "SYNhash",
                    "transactionConfig": {
                        "computeUnitLimit": 43_299, "heapSize": null,
                        "loadedAccountsDataSizeLimit": 1_277_952, "priorityFee": 4_330,
                    },
                },
            },
            "meta": {
                "err": null,
                "fee": 9_330,
                "costUnits": 3_000,
                "preBalances": [10_000_000u64, 2_039_280, 1_461_600],
                "postBalances": [12_029_950u64, 0, 1_461_600],
                "preTokenBalances": [balance(1, &mint, &owner, "1", 0)],
                "postTokenBalances": [],
                "innerInstructions": [{
                    "index": 0,
                    "instructions": [
                        spl("burn", json!({
                            "account": account, "mint": mint, "amount": "1",
                            "multisigAuthority": owner, "signers": [owner],
                        })),
                        spl("closeAccount", json!({
                            "account": account, "destination": owner, "owner": owner,
                        })),
                    ],
                }],
            },
        });
        let out = decode(&rpc);
        assert_eq!(
            out.events,
            vec![TokenEvent {
                address: mint,
                kind: DecodedKind::Burn,
                from_owner: Some(owner.clone()),
                to_owner: None,
                seq: 0,
                instruction: "burn".into(),
            }]
        );
        assert_eq!(out.fee_payer.as_deref(), Some(owner.as_str()));
        assert_eq!(out.programs, vec![program, pk(90)]);
        assert_eq!(out.fee, 9_330);
    }

    #[test]
    fn inner_instructions_are_walked_in_execution_order() {
        let (src, dst, mint) = (pk(1), pk(2), pk(3));
        let keys = vec![pk(50), src.clone(), dst.clone()];
        let mut p = payload(
            &keys,
            vec![json!({"programId": pk(92), "accounts": [], "data": "SYNouter"})],
            vec![balance(1, &mint, &pk(50), "1", 0)],
            vec![balance(2, &mint, &pk(51), "1", 0)],
        );
        // A marketplace program CPIs into spl-token: the transfer is inner.
        p["transaction"]["meta"]["innerInstructions"] = json!([{
            "index": 0,
            "instructions": [spl("transferChecked", json!({
                "source": src, "destination": dst, "mint": mint
            }))],
        }]);
        let out = decode(&p);
        assert_eq!(out.events.len(), 1, "a CPI transfer is still a transfer");
        assert_eq!(
            out.programs,
            vec![pk(92), pk(90)],
            "programs captured in execution order for ALG-622"
        );
    }

    #[test]
    fn a_protobuf_payload_decodes_to_nothing_for_now() {
        let update = TransactionUpdate {
            filters: vec!["tracked".into()],
            slot: 1,
            signature: "SYNsig".into(),
            failed: false,
            account_keys: vec![],
            raw: RawPayload::Bytes(vec![1, 2, 3]),
        };
        assert!(decode_transaction(&update, &DecodeContext::default()).is_empty());
    }

    #[test]
    fn a_failed_update_is_skipped_before_parsing() {
        let update = TransactionUpdate {
            filters: vec!["tracked".into()],
            slot: 1,
            signature: "SYNsig".into(),
            failed: true,
            account_keys: vec![],
            raw: RawPayload::Json(json!({})),
        };
        assert!(decode_transaction(&update, &DecodeContext::default()).is_empty());
    }

    #[test]
    fn lookup_table_addresses_extend_the_key_list() {
        let (src, dst, mint) = (pk(1), pk(2), pk(3));
        // `dst` is only reachable through the address lookup table.
        let keys = vec![pk(50), src.clone()];
        let mut p = payload(
            &keys,
            vec![spl(
                "transferChecked",
                json!({"source": src, "destination": dst, "mint": mint}),
            )],
            vec![balance(1, &mint, &pk(50), "1", 0)],
            vec![balance(2, &mint, &pk(51), "1", 0)],
        );
        p["transaction"]["meta"]["loadedAddresses"] = json!({"writable": [dst], "readonly": []});
        let out = decode(&p);
        assert_eq!(out.events.len(), 1);
        assert_eq!(out.events[0].to_owner.as_deref(), Some(pk(51).as_str()));
    }

    /// **The trap this pipeline is built around.**
    ///
    /// A Helius *raw webhook* delivers `encoding: "json"` instructions — an
    /// index into `accountKeys` for the program, integer account indices, and
    /// base58 `data`. This decoder needs `jsonParsed`: a string `programId`,
    /// string `accounts`, and `parsed.{type,info}`. Fed the raw shape it
    /// matches nothing and returns empty — **no error, no log, no panic**,
    /// which is why the webhook drain re-fetches every transaction with
    /// `getTransaction` instead of decoding the stored body.
    ///
    /// This test exists so that silence is a *stated, tested* property rather
    /// than a discovery, and so the re-fetch can never be "optimised away" by
    /// someone who assumes the delivered body is readable.
    #[test]
    fn a_raw_webhook_payload_decodes_to_nothing() {
        let mint = pk(1);
        let (from, to) = (pk(2), pk(3));
        let (src, dst) = (pk(4), pk(5));
        let balance = |index: u64, owner: &str| {
            json!({
                "accountIndex": index, "mint": mint, "owner": owner,
                "uiTokenAmount": {"amount": "1", "decimals": 0},
            })
        };
        // Helius's documented raw shape, to the letter.
        let payload = json!({
            "blockTime": 1_673_445_241i64,
            "slot": 171_942_732i64,
            "meta": {
                "err": null,
                "fee": 10_000,
                "preTokenBalances": [balance(1, &from)],
                "postTokenBalances": [balance(2, &to)],
                "innerInstructions": [],
            },
            "transaction": {
                "signatures": ["sig"],
                "message": {
                    "accountKeys": [from.clone(), src, dst],
                    "instructions": [{
                        "accounts": [0, 1, 2],
                        "data": "3GyWrkssW12wSfxjTynBnbif",
                        "programIdIndex": 2,
                    }],
                },
            },
        });

        let decoded = decode_json(&payload, &DecodeContext::default());
        assert!(
            decoded.is_empty(),
            "index-form instructions must decode to nothing: {decoded:?}"
        );
        assert!(decoded.events.is_empty());
        assert!(
            decoded.programs.is_empty(),
            "programIdIndex is not a programId"
        );
        assert!(
            decoded.core.is_empty(),
            "integer accounts cannot name a collection"
        );

        // The same transaction in the shape `getTransaction` returns *does*
        // decode — which is exactly what the drain re-fetches to obtain.
        let mut parsed = payload.clone();
        parsed["transaction"]["message"]["instructions"] = json!([{
            "program": "spl-token",
            "programId": pk(90),
            "parsed": {
                "type": "transferChecked",
                "info": {"source": pk(4), "destination": pk(5), "mint": mint},
            },
        }]);
        let decoded = decode_json(&parsed, &DecodeContext::default());
        assert_eq!(
            decoded.events.len(),
            1,
            "the jsonParsed shape is what the decoder is for"
        );
    }

    /// A program's own instruction, as `jsonParsed` writes one it can't read.
    fn raw(program: &str, accounts: &[&str], data: &[u8], stack_height: Option<u64>) -> Value {
        json!({
            "programId": program,
            "accounts": accounts,
            "data": bs58::encode(data).into_string(),
            "stackHeight": stack_height,
        })
    }

    #[test]
    fn invocations_run_in_order_with_their_depth_and_their_bytes() {
        let (program, other, signer, account) = (pk(70), pk(71), pk(72), pk(73));
        let mut p = payload(
            &[signer.clone(), account.clone()],
            vec![
                raw(&program, &[&signer, &account], &[1, 2, 3], None),
                spl("transfer", json!({"source": pk(2), "destination": pk(3)})),
            ],
            vec![],
            vec![],
        );
        // Outer 0 invokes `other`, which invokes the token program and then
        // `program`: three levels, with a parsed instruction among them.
        let mut burn = spl("burn", json!({"account": pk(2)}));
        burn["stackHeight"] = json!(3);
        p["transaction"]["meta"]["innerInstructions"] = json!([{
            "index": 0,
            "instructions": [
                raw(&other, &[&account], &[9], Some(2)),
                burn,
                raw(&program, &[&account], &[4, 5], Some(3)),
            ],
        }]);

        let got = invocations_json(&p);
        let summary: Vec<_> = got
            .iter()
            .map(|i| (i.outer, i.inner, i.stack_height, i.program_id.clone()))
            .collect();
        assert_eq!(
            summary,
            vec![
                (0, None, Some(1), program.clone()),
                (0, Some(0), Some(2), other.clone()),
                (0, Some(1), Some(3), pk(90)),
                (0, Some(2), Some(3), program.clone()),
                (1, None, Some(1), pk(90)),
            ]
        );
        assert_eq!(got[0].accounts, vec![signer, account.clone()]);
        assert_eq!(got[0].data.as_deref(), Some(&[1, 2, 3][..]));
        assert_eq!(got[3].accounts, vec![account]);
        assert_eq!(got[3].data.as_deref(), Some(&[4, 5][..]));
        // A parsed instruction keeps its place and its program, and has no
        // bytes to give.
        assert_eq!(got[2].data, None);
        assert!(got[2].accounts.is_empty());
    }

    #[test]
    fn invocations_read_both_nestings_and_the_update() {
        let program = pk(70);
        let ws = payload(
            &[pk(72)],
            vec![raw(&program, &[], &[7], None)],
            vec![],
            vec![],
        );
        let get_transaction = ws["transaction"].clone();

        let from_ws = invocations_json(&ws);
        assert_eq!(from_ws.len(), 1);
        assert_eq!(invocations_json(&get_transaction), from_ws);

        let update = |failed: bool, raw: RawPayload| TransactionUpdate {
            filters: vec![],
            slot: 100,
            signature: "SYNsig".into(),
            failed,
            account_keys: vec![],
            raw,
        };
        assert_eq!(
            invocations(&update(false, RawPayload::Json(ws.clone()))),
            from_ws
        );
        assert!(invocations(&update(true, RawPayload::Json(ws))).is_empty());
        assert!(invocations(&update(false, RawPayload::Bytes(vec![1]))).is_empty());
    }

    /// A failed transaction keeps its inner instructions, and nothing in them
    /// happened.
    #[test]
    fn a_failed_transaction_has_no_invocations() {
        let program = pk(70);
        let mut p = payload(
            &[pk(72)],
            vec![raw(&program, &[], &[7], None)],
            vec![],
            vec![],
        );
        p["transaction"]["meta"]["innerInstructions"] = json!([{
            "index": 0,
            "instructions": [raw(&program, &[], &[8], Some(2))],
        }]);
        assert_eq!(invocations_json(&p).len(), 2);

        p["transaction"]["meta"]["err"] = json!({"InstructionError": [0, {"Custom": 6000}]});
        assert!(invocations_json(&p).is_empty());

        // Nor one whose meta doesn't say: a node without it answers
        // `meta: null`, and a meta without `err` states nothing either.
        p["transaction"]["meta"]["err"] = Value::Null;
        assert_eq!(invocations_json(&p).len(), 2);
        let mut no_err = p.clone();
        no_err["transaction"]["meta"]
            .as_object_mut()
            .unwrap()
            .remove("err");
        assert!(invocations_json(&no_err).is_empty());
        let mut no_meta = p.clone();
        no_meta["transaction"]["meta"] = Value::Null;
        assert!(invocations_json(&no_meta).is_empty());
    }

    /// "It emitted nothing" is a fact the signature sweep deletes on, so a
    /// payload that cannot be read must never be one that ran nothing.
    #[test]
    fn a_payload_that_does_not_say_what_became_of_it_has_no_execution() {
        let program = pk(70);
        let ws = payload(
            &[pk(72)],
            vec![raw(&program, &[], &[7], None)],
            vec![],
            vec![],
        );
        let update = |failed: bool, raw: RawPayload| TransactionUpdate {
            filters: vec![],
            slot: 100,
            signature: "SYNsig".into(),
            failed,
            account_keys: vec![],
            raw,
        };
        let of = |payload: &Value| execution(&update(false, RawPayload::Json(payload.clone())));

        // Both nestings, as `invocations_json` reads them.
        assert_eq!(of(&ws), Some(Execution::Succeeded));
        assert_eq!(of(&ws["transaction"]), Some(Execution::Succeeded));
        // No inner instructions at all is a transaction that invoked nothing.
        assert_eq!(ws["transaction"]["meta"]["innerInstructions"], json!([]));

        let mut failed = ws.clone();
        failed["transaction"]["meta"]["err"] = json!({"InstructionError": [0, {"Custom": 6000}]});
        assert_eq!(of(&failed), Some(Execution::Failed));
        // The transport's own word for it, where it gives one.
        assert_eq!(
            execution(&update(true, RawPayload::Json(ws.clone()))),
            Some(Execution::Failed)
        );

        let mut no_meta = ws.clone();
        no_meta["transaction"]["meta"] = Value::Null;
        assert_eq!(of(&no_meta), None);

        let mut no_err = ws.clone();
        no_err["transaction"]["meta"]
            .as_object_mut()
            .unwrap()
            .remove("err");
        assert_eq!(of(&no_err), None);

        // Where a program's events would have been.
        let mut inner_unrecorded = ws.clone();
        inner_unrecorded["transaction"]["meta"]["innerInstructions"] = Value::Null;
        assert_eq!(of(&inner_unrecorded), None);
        let mut inner_missing = ws.clone();
        inner_missing["transaction"]["meta"]
            .as_object_mut()
            .unwrap()
            .remove("innerInstructions");
        assert_eq!(of(&inner_missing), None);

        // A group is read by its index and its instructions: without either
        // it is passed over, and whatever it held with it.
        let mut grouped = ws.clone();
        grouped["transaction"]["meta"]["innerInstructions"] =
            json!([{"index": 0, "instructions": []}]);
        assert_eq!(of(&grouped), Some(Execution::Succeeded));
        for broken in [
            json!([{"index": 0}]),
            json!([{"index": 0, "instructions": null}]),
            json!([{"instructions": []}]),
            json!([{"index": "0", "instructions": []}]),
            json!([{"index": 0, "instructions": []}, null]),
        ] {
            let mut payload = ws.clone();
            payload["transaction"]["meta"]["innerInstructions"] = broken.clone();
            assert_eq!(of(&payload), None, "{broken}");
        }

        let mut no_message = ws.clone();
        no_message["transaction"]["transaction"]
            .as_object_mut()
            .unwrap()
            .remove("message");
        assert_eq!(of(&no_message), None);
        let mut no_instructions = ws.clone();
        no_instructions["transaction"]["transaction"]["message"]["instructions"] = Value::Null;
        assert_eq!(of(&no_instructions), None);

        assert_eq!(of(&Value::Null), None);
        assert_eq!(execution(&update(false, RawPayload::Bytes(vec![1]))), None);

        // Whatever has an execution that succeeded is read by `invocations`
        // as the same thing: one cannot say "ran" where the other says
        // "nothing to read".
        assert_eq!(invocations_json(&ws).len(), 1);
    }

    /// `invocations` passes over an instruction it cannot read, and reads
    /// what it can of one it can only half read. The sweep deletes the stored
    /// events its reading has no place for, so a payload with such an
    /// instruction is not one that says how many there were: a program's
    /// event that was passed over is an event the reading is short of.
    #[test]
    fn a_payload_with_an_instruction_that_cannot_be_read_has_no_execution() {
        let (payer, program, authority) = (pk(72), pk(70), pk(71));
        let of = |payload: &Value| {
            execution(&TransactionUpdate {
                filters: vec![],
                slot: 100,
                signature: "SYNsig".into(),
                failed: false,
                account_keys: vec![],
                raw: RawPayload::Json(payload.clone()),
            })
        };
        // A program's instruction and, under it, the program invoking itself:
        // the shape of an event.
        let event = raw(&program, &[&authority], &[8, 9], Some(2));
        let mut whole = payload(
            &[payer.clone(), authority.clone(), program.clone()],
            vec![raw(&program, &[&payer], &[7], None)],
            vec![],
            vec![],
        );
        whole["transaction"]["meta"]["innerInstructions"] =
            json!([{"index": 0, "instructions": [event.clone()]}]);
        assert_eq!(of(&whole), Some(Execution::Succeeded));
        assert_eq!(invocations_json(&whole).len(), 2);

        let inner = |change: &dyn Fn(&mut Value)| {
            let mut payload = whole.clone();
            change(&mut payload["transaction"]["meta"]["innerInstructions"][0]["instructions"][0]);
            payload
        };
        let without = |field: &'static str| {
            inner(&move |instruction| {
                instruction.as_object_mut().unwrap().remove(field);
            })
        };
        let cases = [
            ("names no program", without("programId")),
            (
                "a program past the account keys",
                inner(&|instruction| {
                    instruction.as_object_mut().unwrap().remove("programId");
                    instruction["programIdIndex"] = json!(9);
                }),
            ),
            (
                "not an instruction",
                inner(&|instruction| *instruction = Value::Null),
            ),
            (
                "a program that is no address",
                inner(&|instruction| instruction["programId"] = json!("")),
            ),
            ("lists no accounts", without("accounts")),
            (
                "an account past the account keys",
                inner(&|instruction| instruction["accounts"] = json!([9])),
            ),
            (
                "an account that is no address",
                inner(&|instruction| instruction["accounts"] = json!([null])),
            ),
            ("carries no data", without("data")),
            (
                "data that is not base58",
                inner(&|instruction| instruction["data"] = json!("0OIl")),
            ),
        ];
        for (why, payload) in &cases {
            assert_eq!(of(payload), None, "{why}");
        }
        // The first three are passed over outright: the reading is one
        // invocation short, with nothing to say so.
        for (why, payload) in &cases[..3] {
            assert_eq!(invocations_json(payload).len(), 1, "{why}");
        }

        // The same of a top-level instruction.
        let mut outer = whole.clone();
        outer["transaction"]["transaction"]["message"]["instructions"][0]
            .as_object_mut()
            .unwrap()
            .remove("data");
        assert_eq!(of(&outer), None);

        // A group that names no instruction of the message is passed over
        // with everything in it.
        let mut stray_group = whole.clone();
        stray_group["transaction"]["meta"]["innerInstructions"][0]["index"] = json!(1);
        assert_eq!(of(&stray_group), None);
        assert_eq!(invocations_json(&stray_group).len(), 1);

        // An account key that is not read moves every key after it, for the
        // index form: one entry of the list that is neither form.
        let mut short_keys = whole.clone();
        short_keys["transaction"]["transaction"]["message"]["accountKeys"][0] = json!(7);
        assert_eq!(of(&short_keys), None);
        let mut short_loaded = whole.clone();
        short_loaded["transaction"]["meta"]["loadedAddresses"] =
            json!({"writable": [null], "readonly": []});
        assert_eq!(of(&short_loaded), None);

        // What the node parsed has names and no bytes, and that is all of
        // it: a token transfer under the program takes nothing from the
        // reading.
        let mut parsed = whole.clone();
        parsed["transaction"]["meta"]["innerInstructions"][0]["instructions"] = json!([
            spl(
                "transfer",
                json!({"source": pk(1), "destination": pk(2), "amount": "1"})
            ),
            event,
        ]);
        assert_eq!(of(&parsed), Some(Execution::Succeeded));
        assert_eq!(invocations_json(&parsed).len(), 3);
    }

    /// The `json` encoding and a raw webhook point into the account keys:
    /// the static ones, then the writable and the read-only ones a lookup
    /// table loaded.
    #[test]
    fn index_form_instructions_resolve_through_the_account_keys() {
        let (payer, program, static_account) = (pk(72), pk(70), pk(74));
        let (loaded_writable, loaded_readonly) = (pk(75), pk(76));
        let payload = json!({
            "slot": 100,
            "meta": {
                "err": null,
                "innerInstructions": [{
                    "index": 0,
                    "instructions": [{
                        "programIdIndex": 1,
                        "accounts": [4],
                        "data": bs58::encode([2]).into_string(),
                        "stackHeight": 2,
                    }],
                }],
                "loadedAddresses": {
                    "writable": [loaded_writable],
                    "readonly": [loaded_readonly],
                },
            },
            "transaction": {
                "signatures": ["SYNsig"],
                "message": {
                    "accountKeys": [payer, program, static_account],
                    "instructions": [{
                        "programIdIndex": 1,
                        "accounts": [0, 2, 3],
                        "data": bs58::encode([1]).into_string(),
                    }],
                },
            },
        });

        let got = invocations_json(&payload);
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].program_id, program);
        assert_eq!(
            got[0].accounts,
            vec![payer.clone(), static_account.clone(), loaded_writable]
        );
        assert_eq!(got[0].stack_height, Some(1));
        assert_eq!(got[1].program_id, program);
        assert_eq!(got[1].accounts, vec![loaded_readonly]);
        assert_eq!((got[1].inner, got[1].stack_height), (Some(0), Some(2)));

        // Without the table's addresses, the indexes past the static keys
        // resolve to nothing, and keep their places.
        let mut unloaded = payload.clone();
        unloaded["meta"]
            .as_object_mut()
            .unwrap()
            .remove("loadedAddresses");
        let got = invocations_json(&unloaded);
        assert_eq!(got[0].accounts, vec![payer, static_account, String::new()]);
        assert_eq!(got[1].accounts, vec![String::new()]);
    }
}
