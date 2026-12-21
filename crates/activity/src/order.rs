//! The order an asset's crawled transactions ran in.
//!
//! The archive says which slot each of them is in, and inside a slot no more
//! than that. The decoder reads them one after the other, though, and before
//! 2022 what it reads in one rests on the one before: the balances name no
//! owner, so a token account belongs to whoever the last transaction left it
//! with. A pig that is listed and bought in one slot, read the wrong way round,
//! is sold by the seller and listed after that, and no order the finished
//! events are put in makes the marketplace the one who sold it.
//!
//! The token accounts tell. Every transaction shows which of them it finds the
//! asset in and which it leaves it in, and one that gives an account away names
//! its owner before and after. So a slot's transactions go in the order in
//! which each finds things the way the one before left them.

use std::collections::BTreeMap;

use indexer_das::ArchivedTx;
use indexer_ingest::decode::{self, Holding};

/// How many transactions the search for one slot's order may try to put next.
/// A slot rarely has two of one asset, and seven that say nothing about their
/// order take less than this to try in every one. It only has to end.
const MAX_TRIES: usize = 10_000;

/// A crawled transaction, with what it says about the token accounts.
pub struct Step<'t> {
    pub tx: &'t ArchivedTx,
    pub failed: bool,
    /// Whose each token account is, in the order it was true
    /// ([`decode::harvest_token_account_owners`]).
    pub owners: Vec<(String, String)>,
    /// Which of the asset's token accounts it finds it in and leaves it in.
    holdings: Vec<Holding>,
}

impl<'t> Step<'t> {
    pub fn new(tx: &'t ArchivedTx, asset: &str) -> Self {
        Self {
            tx,
            failed: tx
                .value
                .pointer("/meta/err")
                .is_some_and(|err| !err.is_null()),
            owners: decode::harvest_token_account_owners(&tx.value),
            holdings: decode::holdings(&tx.value, asset),
        }
    }

    /// It leaves the asset in an account and found it in none.
    fn mints(&self) -> bool {
        let found = |holding: &Holding| holding.before == Some(true);
        let left = |holding: &Holding| holding.after == Some(true);
        self.holdings.iter().any(left) && !self.holdings.iter().any(found)
    }
}

/// How the transactions so far have left things.
#[derive(Clone, Default)]
struct State<'s> {
    /// The token account the asset is in. `Some(None)` says it is in none, as
    /// after a burn, and `None` that they have not told.
    at: Option<Option<&'s str>>,
    /// Whose each token account is, as far as they have told.
    owners: BTreeMap<&'s str, &'s str>,
}

impl<'s> State<'s> {
    /// Does this transaction find things this way? Only what is known on both
    /// sides can speak against it.
    fn is_found_by(&self, step: &Step<'_>) -> bool {
        // The mint finds the asset nowhere, so nothing was known of it yet.
        if self.at.is_some() && step.mints() {
            return false;
        }
        step.holdings.iter().all(|holding| {
            let account = holding.account.as_str();
            let finds_it_here = holding.before == Some(true);
            if self
                .at
                .is_some_and(|at| (at == Some(account)) != finds_it_here)
            {
                return false;
            }
            // An account it opens belongs to whoever it opens it for.
            if holding.before.is_none() {
                return true;
            }
            let named = step.owners.iter().find(|(named, _)| named == account);
            match (self.owners.get(account), named) {
                (Some(known), Some((_, named))) => known == named,
                _ => true,
            }
        })
    }

    fn after(mut self, step: &'s Step<'_>) -> Self {
        let now = step.holdings.iter().find(|h| h.after == Some(true));
        if now.is_some() || step.holdings.iter().any(|h| h.before == Some(true)) {
            self.at = Some(now.map(|holding| holding.account.as_str()));
        }
        for (account, owner) in &step.owners {
            self.owners.insert(account, owner);
        }
        self
    }
}

/// Puts an asset's transactions in the order they ran in.
///
/// Where they do not tell, because one of the slot was not crawled or they say
/// nothing about it, a slot's go by signature. That means nothing either, but
/// it is the same on every run.
pub fn in_order<'s, 't>(steps: &'s mut [Step<'t>]) -> Vec<&'s Step<'t>> {
    // A failed transaction changed nothing, so it can go anywhere: first.
    steps.sort_by(|a, b| {
        let place = |step: &Step<'t>| (step.tx.slot, !step.failed, &step.tx.signature);
        place(a).cmp(&place(b))
    });

    let mut state = State::default();
    let mut ordered = Vec::with_capacity(steps.len());
    for slot in steps.chunk_by(|a, b| a.tx.slot == b.tx.slot) {
        let (failed, ran): (Vec<_>, Vec<_>) = slot.iter().partition(|step| step.failed);
        // Behind what the slots before left. If one was missed in between that
        // leads nowhere, and they can still follow from one another.
        let sequence = [state.clone(), State::default()]
            .into_iter()
            .find_map(|state| sequence(state, &ran, &mut MAX_TRIES.clone()));
        ordered.extend(failed);
        for step in sequence.unwrap_or(ran) {
            state = state.after(step);
            ordered.push(step);
        }
    }
    ordered
}

/// These transactions in an order in which each finds things as the one before
/// left them, if there is one. The order given is tried first.
fn sequence<'s, 't>(
    state: State<'s>,
    steps: &[&'s Step<'t>],
    tries: &mut usize,
) -> Option<Vec<&'s Step<'t>>> {
    if steps.is_empty() {
        return Some(Vec::new());
    }
    for (i, &step) in steps.iter().enumerate() {
        if !state.is_found_by(step) {
            continue;
        }
        *tries = tries.checked_sub(1)?;
        let others = [&steps[..i], &steps[i + 1..]].concat();
        if let Some(rest) = sequence(state.clone().after(step), &others, tries) {
            return Some([vec![step], rest].concat());
        }
    }
    None
}
