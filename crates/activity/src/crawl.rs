//! The per-asset archival crawl.
//!
//! One asset at a time, oldest transaction first, expanding only when the
//! timeline proves incomplete:
//!
//! 1. Page `getTransactionsForAddress` over the asset's own address. One call
//!    covers most assets, and every row carries `blockTime`, so the crawl
//!    never needs `getBlockTime`.
//! 2. Harvest a token-account → wallet map from those transactions, because
//!    pre-2022 token balances carry no `owner` and would otherwise decode to
//!    nothing. It moves on as the transactions are read, since an account can
//!    be given to another wallet, so they are read in the order they ran in
//!    ([`order`]).
//! 3. Decode, classify, and check the resulting ownership chain against
//!    itself and against DAS.
//! 4. Only if that check fails, expand to the asset's token accounts and go
//!    round again. That is where escrow-era marketplace moves hide: a plain
//!    `spl-token` `transfer` names neither the mint nor the wallets, so it is
//!    invisible on the mint address and visible on the token accounts.
//!
//! Measured on 2021-era pigs the fixpoint closes in two rounds, and the
//! adaptive stop keeps the common case at a single call.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result};
use indexer_das::{ArchivedTx, DasClient};
use indexer_data_model::activity::{in_timeline_order, AssetRef, CrawledSignature};
use indexer_ingest::decode::{
    self, token_accounts_for_mint, CoreCollections, DecodeContext, TokenEvent,
};

use crate::chain::{self, Chain, Verdict};
use crate::classify::{self, TimelineEvent};
use crate::marketplaces::Venues;
use crate::order::{self, Step};

/// Transactions per archival page. Helius caps `transactionDetails: "full"` at
/// 1 000; even the busiest pig is far below one page.
const PAGE: u32 = 1_000;

/// Expansion rounds before giving up. Round 1 is the asset address, round 2
/// its token accounts, round 3 anything they revealed — measured convergence
/// is 2, and a bound keeps a pathological asset from paging forever.
const MAX_ROUNDS: usize = 3;

/// What one asset's crawl produced.
#[derive(Debug, Clone, Default)]
pub struct AssetCrawl {
    /// Every signature seen, for `asset_signatures`.
    pub signatures: Vec<CrawledSignature>,
    /// Classified events, in the order they happened in
    /// ([`in_timeline_order`]).
    pub events: Vec<TimelineEvent>,
    pub chain: Chain,
    pub verdict: Verdict,
    /// Addresses queried — 1 when the asset address sufficed.
    pub queried: usize,
    pub rounds: usize,
    /// Events dropped because the archival response carried no `blockTime`.
    /// `activity.block_time` is NOT NULL, so these are parked, never guessed.
    pub undated: usize,
}

/// Crawls one asset's full history.
///
/// It stops looking once the timeline is complete, except for a transaction
/// in `expected`: those it has to find as well. They are the ones a
/// reclassification replaces the events of. A pig that went to an escrow and
/// came back leaves no gap where nobody looked, so a complete timeline does not
/// say that everything stored for it has been read again.
pub async fn crawl_asset(
    das: &DasClient,
    venues: &Venues,
    core_collections: &CoreCollections,
    asset: &AssetRef,
    expected: &BTreeSet<String>,
) -> Result<AssetCrawl> {
    let mut transactions: BTreeMap<String, ArchivedTx> = BTreeMap::new();
    let mut queued: BTreeSet<String> = BTreeSet::from([asset.address.clone()]);
    let mut queried: BTreeSet<String> = BTreeSet::new();
    let mut outcome = AssetCrawl::default();

    for round in 1..=MAX_ROUNDS {
        let todo: Vec<String> = queued.difference(&queried).cloned().collect();
        if todo.is_empty() {
            break;
        }
        outcome.rounds = round;
        for address in todo {
            for tx in page_address(das, &address).await? {
                transactions.insert(tx.signature.clone(), tx);
            }
            queried.insert(address);
        }

        outcome = analyze(
            venues,
            core_collections,
            asset,
            &transactions,
            outcome.rounds,
        );
        outcome.queried = queried.len();
        let found = |signature: &String| transactions.contains_key(signature);
        if outcome.verdict.is_settled() && expected.iter().all(found) {
            return Ok(outcome);
        }

        // Expand. Only token accounts of *this* mint: a transaction may touch
        // many tokens, and crawling a stranger's account teaches us nothing.
        for tx in transactions.values() {
            queued.extend(token_accounts_for_mint(&tx.value, &asset.address));
        }
    }

    outcome.queried = queried.len();
    Ok(outcome)
}

/// Pages one address to exhaustion.
///
/// Terminates on an empty page, never on a null token: Helius returns a
/// `paginationToken` even on the last non-empty page, so stopping when it goes
/// away truncates some addresses and never terminates on others.
async fn page_address(das: &DasClient, address: &str) -> Result<Vec<ArchivedTx>> {
    let mut out = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let page = das
            .get_transactions_for_address(address, token.as_deref(), PAGE)
            .await
            .with_context(|| format!("getTransactionsForAddress {address}"))?;
        let empty = page.data.is_empty();
        out.extend(page.data);
        token = page.pagination_token;
        if empty || token.is_none() {
            return Ok(out);
        }
    }
}

/// Decodes and classifies everything crawled so far, then judges it.
///
/// The owner map is harvested across *all* transactions before any of them is
/// decoded, and starts each token account out with the first owner any of them
/// names: an account created in 2021 is named by the `create` instruction of
/// that year's transaction, and needed by every transfer after.
///
/// Then it follows the accounts, transaction by transaction, in the order those
/// ran in. A 2021 listing signs the seller's whole account over to the
/// marketplace, so the token that leaves it at the sale comes from the
/// marketplace, and one that returns to the seller is a delisting. With one
/// owner per account for all time, both would leave the seller, and a delisting
/// would read as a wallet moving its own token: no event, and a timeline that
/// ends on the marketplace.
fn analyze(
    venues: &Venues,
    core_collections: &CoreCollections,
    asset: &AssetRef,
    transactions: &BTreeMap<String, ArchivedTx>,
    rounds: usize,
) -> AssetCrawl {
    let mut steps: Vec<Step<'_>> = transactions
        .values()
        .map(|tx| Step::new(tx, &asset.address))
        .collect();
    let steps = order::in_order(&mut steps);

    let mut ctx = DecodeContext {
        core_collections: core_collections.clone(),
        ..DecodeContext::default()
    };
    for (account, owner) in steps.iter().flat_map(|step| &step.owners) {
        ctx.token_account_owners
            .entry(account.clone())
            .or_insert_with(|| owner.clone());
    }

    let mut out = AssetCrawl {
        rounds,
        ..AssetCrawl::default()
    };
    for step in steps {
        let tx = step.tx;
        out.signatures.push(CrawledSignature {
            signature: tx.signature.clone(),
            slot: tx.slot,
            block_time: tx.block_time,
            // A failed transaction never reaches the decoder (`decode_json`
            // stops on a non-null `meta.err`), so the row is stored and left
            // unclassified rather than silently dropped.
            failed: step.failed,
        });

        let decoded = decode::decode_json(&tx.value, &ctx);
        // The transactions after this one find these accounts as it left them.
        ctx.token_account_owners.extend(step.owners.iter().cloned());
        let mine: Vec<&TokenEvent> = decoded
            .events
            .iter()
            .filter(|event| event.address == asset.address)
            .collect();
        if mine.is_empty() {
            continue;
        }
        let Some(block_time) = tx.block_time else {
            out.undated += mine.len();
            continue;
        };
        for event in mine {
            out.events.push(classify::classify(
                &tx.signature,
                tx.slot,
                block_time,
                &decoded,
                event,
                venues,
            ));
        }
    }

    out.events = in_timeline_order(std::mem::take(&mut out.events), TimelineEvent::hop);
    out.chain = chain::derive(&out.events);
    out.verdict = chain::verify(&out.chain, asset);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    /// One transaction of 2021: no balance says whose the token account is.
    struct Tx {
        slot: i64,
        instructions: Vec<Value>,
        /// The asset's token accounts, and whether it is in them.
        before: &'static [(&'static str, u8)],
        after: &'static [(&'static str, u8)],
        failed: bool,
    }

    fn tx(
        slot: i64,
        instructions: Vec<Value>,
        before: &'static [(&'static str, u8)],
        after: &'static [(&'static str, u8)],
    ) -> Tx {
        Tx {
            slot,
            instructions,
            before,
            after,
            failed: false,
        }
    }

    /// It tried and failed, and the asset was where it was.
    fn failed(slot: i64, balances: &'static [(&'static str, u8)]) -> Tx {
        Tx {
            failed: true,
            ..tx(slot, vec![], balances, balances)
        }
    }

    fn instruction(name: &str, info: Value) -> Value {
        json!({"program": "p", "programId": "p", "parsed": {"type": name, "info": info}})
    }

    /// A token account is opened for a wallet.
    fn open(account: &str, wallet: &str) -> Value {
        instruction("create", json!({"account": account, "wallet": wallet}))
    }

    /// A plain `transfer`, which names no wallet but its signer.
    fn send(from: &str, to: &str) -> Value {
        instruction("transfer", json!({"source": from, "destination": to}))
    }

    /// An account is signed over, with whatever is in it.
    fn sign_over(account: &str, from: &str, to: &str) -> Value {
        let info = json!({"account": account, "authorityType": "accountOwner",
                          "authority": from, "newAuthority": to});
        instruction("setAuthority", info)
    }

    /// The asset is minted into the seller's account `x`.
    fn minted() -> Tx {
        let mint = instruction("mintTo", json!({"account": "x", "mint": "pig"}));
        tx(100, vec![open("x", "seller"), mint], &[], &[("x", 1)])
    }

    /// Bought out of the account `x`, into a new one.
    fn bought(slot: i64) -> Tx {
        let instructions = vec![open("y", "buyer"), send("x", "y")];
        tx(slot, instructions, &[("x", 1)], &[("y", 1)])
    }

    fn archived(tx: &Tx, signature: String) -> ArchivedTx {
        let accounts = ["w", "x", "y", "z"];
        let balances = |held: &[(&str, u8)]| -> Vec<Value> {
            let index = |account| accounts.iter().position(|known| *known == account);
            held.iter()
                .map(|(account, amount)| {
                    json!({"accountIndex": index(*account).unwrap(), "mint": "pig",
                           "uiTokenAmount": {"amount": amount.to_string(), "decimals": 0}})
                })
                .collect()
        };
        ArchivedTx {
            signature,
            slot: tx.slot,
            block_time: chrono::DateTime::from_timestamp(1_630_000_000 + tx.slot, 0),
            value: json!({
                "transaction": {"message": {
                    "accountKeys": accounts.map(|key| json!({"pubkey": key})),
                    "instructions": tx.instructions,
                }},
                "meta": {
                    "err": tx.failed.then(|| json!({"InstructionError": [0, "Custom"]})),
                    "preTokenBalances": balances(tx.before),
                    "postTokenBalances": balances(tx.after),
                },
            }),
        }
    }

    /// Whom the asset goes to, one after the other: what a crawl of `history`
    /// reads with these signatures. It must have no gap, and end on the buyer
    /// unless the last transaction leaves it in no account.
    fn owners(history: &[Tx], signatures: &[usize]) -> Vec<String> {
        let transactions = history.iter().zip(signatures).map(|(tx, n)| {
            let tx = archived(tx, format!("signature {n:02}"));
            (tx.signature.clone(), tx)
        });
        let left_in = history.last().unwrap().after;
        let burned = !left_in.iter().any(|(_, amount)| *amount == 1);
        let asset = AssetRef {
            id: 1,
            address: "pig".into(),
            collection_id: 1,
            owner: (!burned).then(|| "buyer".into()),
            owner_slot: Some(1),
            burned,
            last_activity_slot: None,
        };
        let crawl = analyze(
            &Venues::default(),
            &CoreCollections::new(),
            &asset,
            &transactions.collect(),
            1,
        );
        assert_eq!(crawl.signatures.len(), history.len());
        assert_eq!(crawl.verdict, Verdict::Complete, "{signatures:?}");
        let to_owner = |event: TimelineEvent| event.to_owner.unwrap_or("nobody".into());
        crawl.events.into_iter().map(to_owner).collect()
    }

    /// The same, whatever the signatures: nothing but their order says which
    /// of a slot's transactions the archive names first, and it means nothing.
    fn owners_whatever_the_signatures(history: &[Tx]) -> Vec<String> {
        let mut orders: Vec<Vec<usize>> = vec![vec![]];
        for n in 0..history.len() {
            orders = orders
                .iter()
                .flat_map(|order| {
                    (0..=n).map(move |place| {
                        let mut order = order.clone();
                        order.insert(place, n);
                        order
                    })
                })
                .collect();
        }
        let mut read: Vec<Vec<String>> = orders.iter().map(|o| owners(history, o)).collect();
        read.dedup();
        assert_eq!(read.len(), 1, "the signatures decided");
        read.remove(0)
    }

    /// Listed and bought in one slot. The marketplace had the account by then,
    /// so it is the marketplace that sold.
    #[test]
    fn a_pig_listed_and_bought_in_one_slot_is_sold_by_the_marketplace() {
        let listed = vec![sign_over("x", "seller", "market")];
        let history = [
            minted(),
            tx(200, listed, &[("x", 1)], &[("x", 1)]),
            bought(200),
        ];
        assert_eq!(
            owners_whatever_the_signatures(&history),
            ["seller", "market", "buyer"]
        );
    }

    /// Listed and taken back in one slot, into another account of the
    /// seller's. The wrong way round the seller moves a pig of their own,
    /// which is no event, and then lists it for good.
    #[test]
    fn a_pig_listed_and_taken_back_in_one_slot_is_the_sellers_again() {
        let listed = vec![sign_over("x", "seller", "market")];
        let returned = vec![open("z", "seller"), send("x", "z")];
        let sold = vec![open("y", "buyer"), send("z", "y")];
        let history = [
            minted(),
            tx(200, listed, &[("x", 1)], &[("x", 1)]),
            tx(200, returned, &[("x", 1)], &[("x", 0), ("z", 1)]),
            tx(300, sold, &[("z", 1)], &[("y", 1)]),
        ];
        assert_eq!(
            owners_whatever_the_signatures(&history),
            ["seller", "market", "seller", "buyer"]
        );
    }

    /// The pig stays in its account all along, so only the wallets tell which
    /// was first, and only the sale after it shows whether that was read.
    #[test]
    fn an_account_signed_over_twice_in_one_slot_belongs_to_the_last_wallet() {
        let stays = |slot, from, to| {
            let instructions = vec![sign_over("x", from, to)];
            tx(slot, instructions, &[("x", 1)], &[("x", 1)])
        };
        let delisted_and_listed_again = [
            minted(),
            stays(200, "seller", "market"),
            stays(300, "market", "seller"),
            stays(300, "seller", "market"),
            bought(400),
        ];
        assert_eq!(
            owners_whatever_the_signatures(&delisted_and_listed_again),
            ["seller", "market", "seller", "market", "buyer"]
        );
        // The first anybody hears of it: nothing says whose it was before.
        let given_on = [
            stays(300, "friend", "seller"),
            stays(300, "seller", "market"),
            bought(400),
        ];
        assert_eq!(
            owners_whatever_the_signatures(&given_on),
            ["seller", "market", "buyer"]
        );
        // The pig was last seen somewhere else, so these do not follow from
        // what came before. They do from one another.
        let moved = |slot, from, to| {
            let instructions = vec![sign_over("z", from, to)];
            tx(slot, instructions, &[("z", 1)], &[("z", 1)])
        };
        let sold = vec![open("y", "buyer"), send("z", "y")];
        let one_is_missing = [
            minted(),
            moved(300, "seller", "market"),
            moved(300, "market", "bidder"),
            tx(400, sold, &[("z", 1)], &[("y", 1)]),
        ];
        assert_eq!(
            owners_whatever_the_signatures(&one_is_missing),
            ["seller", "market", "bidder", "buyer"]
        );
    }

    /// The seller signs an empty account over and sends the pig there. Read
    /// the wrong way round, it goes to an account that is still theirs.
    #[test]
    fn a_pig_sent_to_an_account_given_away_before_is_the_marketplaces() {
        let given_away = || {
            let instructions = vec![sign_over("z", "seller", "market")];
            tx(200, instructions, &[("z", 0)], &[("z", 0)])
        };
        let sent_there = || {
            let (before, after) = (&[("x", 1), ("z", 0)], &[("x", 0), ("z", 1)]);
            tx(200, vec![send("x", "z")], before, after)
        };
        let sold = || {
            let instructions = vec![open("y", "buyer"), send("z", "y")];
            tx(300, instructions, &[("z", 1)], &[("y", 1)])
        };
        let empty = [
            minted(),
            tx(150, vec![open("z", "seller")], &[], &[("z", 0)]),
            given_away(),
            sent_there(),
            sold(),
        ];
        // The pig was in that account, so it has to be taken out first.
        let emptied = [
            minted(),
            tx(
                150,
                vec![open("z", "seller"), send("x", "z")],
                &[("x", 1)],
                &[("x", 0), ("z", 1)],
            ),
            tx(
                200,
                vec![send("z", "x")],
                &[("x", 0), ("z", 1)],
                &[("x", 1), ("z", 0)],
            ),
            given_away(),
            sent_there(),
            sold(),
        ];
        let read = ["seller", "market", "buyer"];
        assert_eq!(owners_whatever_the_signatures(&empty), read);
        assert_eq!(owners_whatever_the_signatures(&emptied), read);
    }

    /// The marketplace closed the seller's account when it sold the pig. The
    /// seller buys it back and passes it on, in one slot, through an account of
    /// the same address: that one is theirs again.
    #[test]
    fn an_account_opened_again_belongs_to_whom_it_is_opened_for() {
        let listed = vec![sign_over("x", "seller", "market")];
        let bought_back = vec![open("x", "seller"), send("y", "x")];
        let history = [
            minted(),
            tx(200, listed, &[("x", 1)], &[("x", 1)]),
            bought(250),
            tx(300, bought_back, &[("y", 1)], &[("x", 1), ("y", 0)]),
            tx(
                300,
                vec![send("x", "y")],
                &[("x", 1), ("y", 0)],
                &[("x", 0), ("y", 1)],
            ),
        ];
        assert_eq!(
            owners_whatever_the_signatures(&history),
            ["seller", "market", "buyer", "seller", "buyer"]
        );
    }

    /// Listed, burned and its account closed in one slot. A burned pig is in no
    /// account, so nobody signs it over after that.
    #[test]
    fn nothing_happens_to_a_pig_after_it_is_burned() {
        let listed = vec![sign_over("x", "seller", "market")];
        let burned = vec![instruction("burn", json!({"account": "x"}))];
        let history = [
            minted(),
            tx(200, listed, &[("x", 1)], &[("x", 1)]),
            tx(200, burned, &[("x", 1)], &[("x", 0)]),
            tx(200, vec![], &[("x", 0)], &[]),
        ];
        assert_eq!(
            owners_whatever_the_signatures(&history),
            ["seller", "market", "nobody"]
        );
    }

    /// Minted into an account that was already there, and sold in the same slot.
    /// The seller gives the emptied account away as well, so read the wrong way
    /// round the pig is minted for whoever has that now. The mint does not say
    /// where the pig was, but it was nowhere, and so nothing came before.
    #[test]
    fn nothing_happens_to_a_pig_before_it_is_minted() {
        let mint = vec![instruction(
            "mintTo",
            json!({"account": "x", "mint": "pig"}),
        )];
        let sold = vec![
            open("y", "buyer"),
            send("x", "y"),
            sign_over("x", "seller", "market"),
        ];
        let history = [
            tx(50, vec![open("x", "seller")], &[], &[("x", 0)]),
            tx(100, mint, &[("x", 0)], &[("x", 1)]),
            tx(100, sold, &[("x", 1)], &[("x", 0), ("y", 1)]),
        ];
        assert_eq!(
            owners_whatever_the_signatures(&history),
            ["seller", "buyer"]
        );
    }

    /// Ten others wanted the same pig in the same slot and were too late, and
    /// one was too early. None of them says anything about the two that did
    /// something, and trying them in every order would never end.
    #[test]
    fn transactions_that_failed_do_not_get_in_the_way() {
        let listed = vec![sign_over("x", "seller", "market")];
        let mut history = vec![
            minted(),
            bought(200),
            tx(200, listed, &[("x", 1)], &[("x", 1)]),
        ];
        history.extend((0..10).map(|_| failed(200, &[("y", 1)])));
        history.push(failed(200, &[("x", 1)]));
        let as_given: Vec<usize> = (0..history.len()).collect();
        assert_eq!(owners(&history, &as_given), ["seller", "market", "buyer"]);
    }

    /// Twelve that could go in any order and one that fits nowhere: nobody
    /// waits for all the orders there are. They are read by signature, and
    /// what they say is not lost.
    #[test]
    fn a_slot_that_makes_no_sense_is_read_by_signature() {
        let mut history = vec![minted()];
        history.extend((0..12).map(|_| tx(200, vec![], &[("x", 1)], &[("x", 1)])));
        history.push(tx(200, vec![], &[("w", 1), ("x", 1)], &[("x", 1)]));
        history.push(bought(300));
        let as_given: Vec<usize> = (0..history.len()).collect();
        assert_eq!(owners(&history, &as_given), ["seller", "buyer"]);
    }
}
