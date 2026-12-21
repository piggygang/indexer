//! Turning decoded ownership changes into `activity` rows — the part the live
//! pipeline deliberately leaves undone.
//!
//! `decode` establishes *that* an NFT moved and between whom; it stops short
//! of `sale` because a sale needs a price, and a price is not in any
//! instruction argument — it is the SOL that changed hands. This module reads
//! the lamport deltas `decode` now reports, decides whether a marketplace was
//! involved, and produces the priced event.
//!
//! Two schema constraints shape every decision here.
//! `activity_sale_has_price` forbids a `sale` without a price, and
//! `activity_price_only_sale` forbids a price or a venue on anything else. So
//! there is no "sale we could not price": that is a `transfer`, recorded
//! honestly, with the program ids still in `details` so a later run can
//! reclassify it once the venue is known.

use chrono::{DateTime, Utc};
use indexer_data_model::activity::Hop;
use indexer_data_model::types::EventKind;
use indexer_ingest::decode::{Decoded, DecodedKind, TokenEvent};
use serde_json::{json, Value};

use crate::marketplaces::Venues;

/// Below this, a "price" is fee and rent noise rather than a trade.
///
/// A signature costs 5 000 lamports, a token account 2 039 280 of rent, and a
/// marketplace's record of a listing can take more: Solsea's takes 5 066 880,
/// and when Solsea closed old listings with a key of its own, that went to
/// neither party. All 9 sales stored below this line when it was drawn
/// (PIG-187) had rent in their price; the cheapest one that had not cost
/// 6 150 000. A trade genuinely worth less is recorded as an honest transfer,
/// which the contract allows and a wrong price does not.
const MIN_PRICE_LAMPORTS: i64 = 6_000_000;

/// One classified event, ready for `activity::record`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimelineEvent {
    pub signature: String,
    pub slot: i64,
    pub block_time: DateTime<Utc>,
    pub seq: i16,
    pub kind: EventKind,
    pub from_owner: Option<String>,
    pub to_owner: Option<String>,
    pub price_lamports: Option<i64>,
    pub marketplace: Option<String>,
    pub details: Value,
}

impl TimelineEvent {
    /// Its place in the timeline, as far as the event itself says
    /// ([`indexer_data_model::activity::in_timeline_order`]).
    pub fn hop(&self) -> Hop<'_> {
        Hop {
            slot: self.slot,
            signature: &self.signature,
            seq: self.seq,
            minted: self.kind == EventKind::Mint,
            from_owner: self.from_owner.as_deref(),
            to_owner: self.to_owner.as_deref(),
        }
    }
}

/// Where a price came from, recorded in `details` so a surprising number can
/// be traced back to the side of the trade it was read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PriceSource {
    /// What the buyer paid, net of the network fee and of account rent.
    /// Preferred.
    Buyer,
    /// What a bid's escrow paid. Rows from before PIG-187 say `credited` here:
    /// everything that reached a wallet, which is the same money and whatever
    /// rent went past it.
    Escrow,
    /// What the seller received, but for the rent of token accounts. Last
    /// resort — a lower bound, because royalties and commission come out before
    /// the seller sees it.
    Seller,
}

impl PriceSource {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Buyer => "buyer",
            Self::Escrow => "escrow",
            Self::Seller => "seller",
        }
    }
}

/// Classifies one decoded ownership change.
///
/// `block_time` is required because `activity.block_time` is NOT NULL — a
/// signature whose time is unknown is parked, never guessed at, so the caller
/// resolves it before calling.
pub fn classify(
    signature: &str,
    slot: i64,
    block_time: DateTime<Utc>,
    decoded: &Decoded,
    event: &TokenEvent,
    venues: &Venues,
) -> TimelineEvent {
    let mut details = json!({
        "programs": decoded.programs,
        "fee_payer": decoded.fee_payer,
        "instruction": event.instruction,
    });

    let (kind, price_lamports, marketplace) = match event.kind {
        DecodedKind::Mint => (EventKind::Mint, None, None),
        DecodedKind::Burn => (EventKind::Burn, None, None),
        DecodedKind::Transfer => {
            let candidate = price_of(decoded, event);
            // Recorded whether or not this becomes a sale, and this is what
            // makes the migration's promise — "reclassification never
            // re-fetches" — actually true. Only signatures are stored, not
            // transaction bodies, so without the amount here, teaching the
            // registry a new venue later would mean crawling the chain again.
            // With it, `reclassify` is a database-only pass.
            if let Some((lamports, source)) = candidate {
                details["price_candidate"] =
                    json!({"lamports": lamports, "source": source.as_str()});
            }
            match (venues.find(&decoded.programs), candidate) {
                (Some(venue), Some((price, _))) => {
                    (EventKind::Sale, Some(price), Some(venue.to_string()))
                }
                // A venue with no derivable price, or no venue at all. Either
                // way this is a transfer — see the module docs.
                _ => (EventKind::Transfer, None, None),
            }
        }
    };

    TimelineEvent {
        signature: signature.to_string(),
        slot,
        block_time,
        seq: event.seq,
        kind,
        from_owner: event.from_owner.clone(),
        to_owner: event.to_owner.clone(),
        price_lamports,
        marketplace,
        details,
    }
}

/// The sale price in lamports.
///
/// Read from what the buyer's wallet paid where it paid anything: their
/// outflow, less the network fee and the rent for token accounts as far as they
/// paid those. Verified against a Solanart sale of a SOL Gang pig: Helius
/// reports 1 950 000 000 lamports, the buyer's own balance moved 1 952 039 279,
/// and the difference is exactly the account rent.
///
/// A bid is paid out of an escrow, and the buyer's wallet does not move. The
/// price is then what that escrow gave. Records are closed in the same
/// transaction and their rent goes past everybody, so it is the *largest*
/// amount any one account gave, and never more than all of them gave less what
/// came back to the buyer: an escrow can hold more than the bid. Of 22 accepted
/// bids whose price Magic Eden's own log states, 20 come out to the lamport and
/// two 0.25 % under, where the bidder got a rebate (PIG-187). Adding up what
/// reached a wallet instead, as this did before, had 14 of them.
///
/// **Money in the transaction is not yet a price.** A listing funds the
/// marketplace's record of it, an offer leaves a deposit, a withdrawal gets
/// both back. What tells those from a sale is the direction: whoever gives an
/// NFT away is not the one who pays, so what the sender put in is not looked
/// at; and whoever gets it is not the one who is paid, so what came back to the
/// receiver comes off. Before that rule a DigitalEyes listing of 2021 was a
/// sale at 0.0116 SOL, which is what it cost to list. And an NFT that is paid
/// for with another one has no price at all ([`is_swap`]).
///
/// An account that is signed over with the NFT in it is paid for by whoever
/// gets it, or by nobody. Mostly it goes into an escrow or comes back out of
/// one, and what somebody else gave then is no bid: with pigs let out of
/// staking in November 2023 it was the rent of the stake's record, up to
/// 0.037 SOL, and the wallet that signed for it kept that. Of the 757 such
/// hand-overs this was checked against five were sales, and each buyer paid
/// out of their own wallet.
///
/// Returns `None` rather than zero or a negative: `price_lamports >= 0` is a
/// CHECK, and a zero-SOL "sale" is a transfer with a marketplace program in
/// it, not a sale.
fn price_of(decoded: &Decoded, event: &TokenEvent) -> Option<(i64, PriceSource)> {
    if is_swap(decoded, event) {
        return None;
    }
    let (from_owner, to_owner) = (event.from_owner.as_deref(), event.to_owner.as_deref());

    let delta = |wallet: &str| -> i64 {
        decoded
            .native_deltas
            .iter()
            .find(|(account, _)| account == wallet)
            .map_or(0, |(_, amount)| *amount)
    };

    // What a wallet gave for the trade; negative for one that came out ahead.
    //
    // The network fee and the rent of token accounts are no part of the trade.
    // Each is a cost of the one who paid it, and mostly that is one wallet, but
    // a sponsor can sign for the fee and leave the buyer to open their own
    // account, and an escrow can open the bidder's out of the bid. Rent nobody
    // is named for is taken for the fee payer's. And the rent in an account
    // closed here is a gain of whoever it was paid out to, which can be the
    // buyer: it makes the NFT no cheaper.
    let fee_payer = decoded.fee_payer.as_deref();
    let gave = |wallet: &str| -> i64 {
        let mut costs = 0;
        if fee_payer == Some(wallet) {
            costs = i64::try_from(decoded.fee).unwrap_or(0);
        }
        for (account, rent) in &decoded.native_deltas {
            let whose = if *rent > 0 {
                decoded
                    .funded_by
                    .get(account)
                    .map(String::as_str)
                    .or(fee_payer)
            } else {
                decoded.refunded_to.get(account).map(String::as_str)
            };
            if decoded.token_accounts.contains(account) && whose == Some(wallet) {
                costs = costs.saturating_add(*rent);
            }
        }
        delta(wallet).saturating_neg().saturating_sub(costs)
    };

    // Whoever else gave something: the escrow, and the records closed with it.
    let others: Vec<i64> = decoded
        .native_deltas
        .iter()
        .filter(|(account, _)| {
            let party = [from_owner, to_owner].contains(&Some(account.as_str()));
            !party && !decoded.token_accounts.contains(account)
        })
        .map(|(account, _)| gave(account))
        .filter(|amount| *amount > 0)
        .collect();
    let returned = to_owner.map_or(0, |buyer| gave(buyer).saturating_neg().max(0));
    let largest = others.iter().copied().max().unwrap_or(0);

    // Strict preference, not the larger of the two: the buyer's side is the
    // exact one. The escrow is for the flows where the buyer's own wallet
    // never moves, which the floor detects, because what is left in the
    // buyer's wallet there is dust. No hand-over is one of those.
    [
        (to_owner.map_or(0, gave), PriceSource::Buyer),
        (
            largest.min(others.iter().sum::<i64>() - returned),
            PriceSource::Escrow,
        ),
        (
            from_owner.map_or(0, |seller| gave(seller).saturating_neg()),
            PriceSource::Seller,
        ),
    ]
    .into_iter()
    .filter(|(_, side)| *side == PriceSource::Buyer || !event.is_hand_over())
    .find(|(price, _)| *price >= MIN_PRICE_LAMPORTS)
}

/// Whether another NFT went the other way: the receiver of this one sent one
/// to somebody, or somebody sent one to its sender.
///
/// That one is what was paid. The money beside it is a fee, or what is left of
/// two trades, and neither is a price for either NFT. Alpha Art took offers
/// with NFTs in them: one of December 2021 bought a pig for two others, and the
/// 0.2 SOL in that transaction all went to the marketplace.
///
/// Those two came out of the marketplace's escrow, so neither side of a swap has
/// to name the other, and a present to the seller looks the same. It is taken
/// for a swap too: a price that is not one would be served as a fact, and a sale
/// without one is an honest transfer.
///
/// An NFT that is burned or minted beside a sale went to nobody, or came from
/// nobody, and pays for nothing.
fn is_swap(decoded: &Decoded, event: &TokenEvent) -> bool {
    let same = |a: &Option<String>, b: &Option<String>| a.is_some() && a == b;
    decoded.events.iter().any(|other| {
        other.address != event.address
            && other.kind == DecodedKind::Transfer
            && (same(&other.from_owner, &event.to_owner)
                || same(&other.to_owner, &event.from_owner))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use indexer_ingest::decode::TokenEvent;

    fn pk(seed: u8) -> String {
        bs58::encode([seed; 32]).into_string()
    }

    fn ts() -> DateTime<Utc> {
        Utc.timestamp_opt(1_700_000_000, 0).unwrap()
    }

    fn venues(program: &str) -> Venues {
        [(program.to_string(), "Synthetic Market".to_string())]
            .into_iter()
            .collect()
    }

    fn transfer(from: &str, to: &str) -> TokenEvent {
        TokenEvent {
            address: pk(1),
            kind: DecodedKind::Transfer,
            from_owner: Some(from.to_string()),
            to_owner: Some(to.to_string()),
            seq: 0,
            instruction: "transferChecked".into(),
        }
    }

    /// A marketplace sale as the chain records it: the buyer's lamports go
    /// down by the price plus their fee, the seller's go up by the price less
    /// royalties and commission.
    fn sale_payload(program: &str, buyer: &str, seller: &str) -> Decoded {
        Decoded {
            programs: vec![program.to_string(), pk(90)],
            fee_payer: Some(buyer.to_string()),
            fee: 5_000,
            native_deltas: vec![
                (buyer.to_string(), -580_005_000),
                (seller.to_string(), 545_200_000),
                (pk(80), 34_800_000),
            ],
            ..Decoded::default()
        }
    }

    #[test]
    fn a_marketplace_transfer_with_a_price_becomes_a_sale() {
        let (buyer, seller, program) = (pk(10), pk(11), pk(92));
        let decoded = sale_payload(&program, &buyer, &seller);
        let out = classify(
            "sig",
            100,
            ts(),
            &decoded,
            &transfer(&seller, &buyer),
            &venues(&program),
        );
        assert_eq!(out.kind, EventKind::Sale);
        assert_eq!(
            out.price_lamports,
            Some(580_000_000),
            "the buyer's side, net of the fee they paid — not the seller's, \
             which is already short the royalty"
        );
        assert_eq!(out.marketplace.as_deref(), Some("Synthetic Market"));
        assert_eq!(out.details["price_candidate"]["source"], "buyer");
    }

    #[test]
    fn an_unknown_venue_stays_a_transfer_but_keeps_the_price() {
        let (buyer, seller, program) = (pk(10), pk(11), pk(92));
        let decoded = sale_payload(&program, &buyer, &seller);
        let out = classify(
            "sig",
            100,
            ts(),
            &decoded,
            &transfer(&seller, &buyer),
            &Venues::default(),
        );
        assert_eq!(out.kind, EventKind::Transfer);
        assert_eq!((out.price_lamports, out.marketplace), (None, None));
        // The whole point: adding this program to the registry later is a
        // database-only reprice, never another crawl.
        assert_eq!(out.details["price_candidate"]["lamports"], 580_000_000);
    }

    #[test]
    fn a_venue_with_no_money_moving_is_not_a_sale() {
        // A listing, a cancel or a delist runs the marketplace program and
        // moves the token, but nobody pays. `activity_sale_has_price` would
        // reject a priceless sale, so it stays a transfer.
        let (holder, escrow, program) = (pk(10), pk(11), pk(92));
        let decoded = Decoded {
            programs: vec![program.clone()],
            fee_payer: Some(holder.clone()),
            fee: 5_000,
            native_deltas: vec![(holder.clone(), -5_000)],
            ..Decoded::default()
        };
        let out = classify(
            "sig",
            100,
            ts(),
            &decoded,
            &transfer(&holder, &escrow),
            &venues(&program),
        );
        assert_eq!(out.kind, EventKind::Transfer);
        assert_eq!(out.price_lamports, None);
    }

    #[test]
    fn the_buyers_account_rent_is_not_part_of_the_price() {
        // The regression this exists for: a Solanart sale of a SOL Gang pig
        // that Helius prices at 1 950 000 000 moved 1 952 039 279 out of the
        // buyer's wallet. The difference is the rent that funded the token
        // account the sale created, and counting it made every priced sale
        // wrong by ~0.002 SOL.
        let (buyer, seller, ata, program) = (pk(10), pk(11), pk(20), pk(92));
        let decoded = Decoded {
            programs: vec![program.clone()],
            fee_payer: Some(buyer.clone()),
            fee: 5_000,
            native_deltas: vec![
                (buyer.clone(), -1_952_044_279),
                (seller.clone(), 1_950_000_000),
                (ata.clone(), 2_039_279),
            ],
            token_accounts: vec![ata],
            ..Decoded::default()
        };
        let out = classify(
            "sig",
            100,
            ts(),
            &decoded,
            &transfer(&seller, &buyer),
            &venues(&program),
        );
        assert_eq!(out.price_lamports, Some(1_950_000_000));
    }

    #[test]
    fn a_sale_nobody_is_seen_paying_for_reads_the_sellers_side() {
        // Escrow-era flows pay a PDA, so the buyer's wallet may not appear in
        // the deltas at all. The seller's receipt is a lower bound and the
        // honest number to record.
        let (seller, escrow_buyer, program) = (pk(10), pk(11), pk(92));
        let decoded = Decoded {
            programs: vec![program.clone()],
            fee_payer: Some(pk(70)),
            fee: 5_000,
            native_deltas: vec![(seller.clone(), 8_000_000_000)],
            ..Decoded::default()
        };
        let out = classify(
            "sig",
            100,
            ts(),
            &decoded,
            &transfer(&seller, &escrow_buyer),
            &venues(&program),
        );
        assert_eq!(out.kind, EventKind::Sale);
        assert_eq!(out.price_lamports, Some(8_000_000_000));
        assert_eq!(out.details["price_candidate"]["source"], "seller");
    }

    /// One transaction of a venue: the NFTs it moved, each with who gave it to
    /// whom, and what it did to the accounts it touched. `payer` signs and pays
    /// a network fee of 5 000.
    fn at_a_venue(
        moved: &[(u8, &str, &str)],
        payer: &str,
        deltas: &[(&str, i64)],
        token_accounts: &[&str],
    ) -> Decoded {
        let owned = |name: &str| name.to_string();
        let moved = moved.iter().map(|(nft, from, to)| TokenEvent {
            address: pk(*nft),
            ..transfer(from, to)
        });
        Decoded {
            programs: vec![pk(92)],
            fee_payer: Some(owned(payer)),
            events: moved.collect(),
            fee: 5_000,
            native_deltas: deltas.iter().map(|(a, d)| (owned(a), *d)).collect(),
            token_accounts: token_accounts.iter().map(|a| owned(a)).collect(),
            ..Decoded::default()
        }
    }

    /// Everything in it, classified.
    fn all_read(decoded: &Decoded) -> Vec<TimelineEvent> {
        let read = |event| classify("sig", 100, ts(), decoded, event, &venues(&pk(92)));
        decoded.events.iter().map(read).collect()
    }

    /// The same for one NFT.
    fn through_a_venue(
        (from, to): (&str, &str),
        payer: &str,
        deltas: &[(&str, i64)],
        token_accounts: &[&str],
    ) -> TimelineEvent {
        all_read(&at_a_venue(&[(1, from, to)], payer, deltas, token_accounts)).remove(0)
    }

    /// The ways money moves with an NFT that nobody is buying, each one as a
    /// real transaction had it. The listing is the DigitalEyes one that was
    /// served as a sale: a record of it and a fee. The offer is Alpha Art's,
    /// which takes NFTs and SOL in one deposit; the withdrawal is a stake
    /// released to its owner; and Solsea closed the last one itself, so that
    /// only the rent of its record tells it from a bid.
    #[test]
    fn money_nobody_pays_for_the_nft_is_not_a_price() {
        let (holder, escrow, record, house) = ("holder", "escrow", "record", "house");
        let listed = through_a_venue(
            (holder, escrow),
            holder,
            &[
                (holder, -11_626_680),
                (record, 1_621_680),
                (house, 10_000_000),
            ],
            &[],
        );
        let offered = through_a_venue(
            (holder, escrow),
            holder,
            &[(holder, -100_005_000), (record, 100_000_000)],
            &[],
        );
        let released = through_a_venue(
            (escrow, holder),
            holder,
            &[(holder, 49_580_000), (record, -49_585_000)],
            &[],
        );
        let closed = through_a_venue(
            (escrow, holder),
            house,
            &[
                (house, 7_101_160),
                ("closed token account", -2_039_280),
                (record, -5_066_880),
            ],
            &["closed token account"],
        );
        for out in [listed, offered, released, closed] {
            assert_eq!(out.kind, EventKind::Transfer, "{out:?}");
            assert_eq!((out.price_lamports, &out.marketplace), (None, &None));
            // Nor is it left behind as a price for a later reprice to find.
            assert!(out.details.get("price_candidate").is_none(), "{out:?}");
        }
    }

    /// Accepted bids, each with the rent that went past it in the real one and
    /// the price its marketplace logged. The buyer's wallet pays nothing in any
    /// of them.
    #[test]
    fn a_bid_costs_what_its_escrow_gave_for_it() {
        let (seller, bidder, escrow, house) = ("seller", "bidder", "escrow", "house");
        let (closed, opened) = ("closed token account", "opened token account");
        let rent = [(closed, -2_039_280), (opened, 2_039_280)];
        let price = |from: &str, deltas: &[(&str, i64)]| {
            let deltas = [&rent, deltas].concat();
            let out = through_a_venue((from, bidder), seller, &deltas, &[closed, opened]);
            assert_eq!(out.kind, EventKind::Sale);
            assert_eq!(out.details["price_candidate"]["source"], "escrow");
            out.price_lamports.unwrap()
        };

        // The bid's record is closed too, and its rent goes to the bidder.
        let filled = [
            (escrow, -70_832_000),
            (seller, 69_056_200),
            (house, 1_770_800),
            ("record", -6_799_920),
            (bidder, 6_799_920),
        ];
        assert_eq!(price(seller, &filled), 70_832_000);

        // Taken out of a listing and sold in one transaction: the event is the
        // listing escrow's to give, and the listing's record is closed for the
        // seller, who opens another one.
        let unlisted = [
            (escrow, -54_275_977),
            (seller, 49_343_162),
            (house, 3_876_855),
            ("record", -2_234_160),
            ("next record", 3_285_120),
        ];
        assert_eq!(price("listings", &unlisted), 54_275_977);

        // An escrow with more in it than the bid: the rest is the bidder's.
        let deposited = [
            (escrow, -3_000_000_000),
            (seller, 1_899_995_000),
            (house, 100_000_000),
            (bidder, 1_000_000_000),
        ];
        assert_eq!(price(seller, &deposited), 2_000_000_000);
    }

    /// A pig let out of staking in November 2023: its account is signed over to
    /// the owner, and the record of the stake is closed for another wallet, the
    /// one that signed. The balances look the same when a bid is accepted, but
    /// nobody bids for an account. The one who gets it can have paid for it,
    /// which is how Magic Eden's first program sold.
    #[test]
    fn an_account_signed_over_is_paid_for_by_whoever_gets_it() {
        let read = |(from, to), payer, deltas: &[(&str, i64)]| {
            let mut decoded = at_a_venue(&[(1, from, to)], payer, deltas, &[]);
            decoded.events[0].instruction = "setAuthority".into();
            all_read(&decoded).remove(0)
        };
        let released = [("record", -36_783_600), ("keeper", 36_778_600)];
        // Nor is it a sale if that goes to the one who gives the pig away.
        let staked = [("record", -36_783_600), ("holder", 36_778_600)];
        for out in [
            read(("vault", "holder"), "keeper", &released),
            read(("holder", "vault"), "holder", &staked),
        ] {
            assert_eq!(out.kind, EventKind::Transfer, "{out:?}");
            assert!(out.details.get("price_candidate").is_none(), "{out:?}");
        }

        let bought = [
            ("buyer", -770_005_000),
            ("record", -1_447_680),
            ("seller", 717_547_680),
            ("house", 53_900_000),
        ];
        let sold = read(("vault", "buyer"), "buyer", &bought);
        assert_eq!(sold.price_lamports, Some(770_000_000));
        assert_eq!(sold.details["price_candidate"]["source"], "buyer");
    }

    /// A bot takes a pig back out of its own pool and sells it, all in one
    /// transaction. The money of the second step is there for the first one to
    /// see, and it went to whoever received the pig: that step is no sale.
    #[test]
    fn a_pig_withdrawn_and_sold_in_one_transaction_is_sold_once() {
        let (bot, pool, bidder) = ("bot", "pool", "bidder");
        let steps = all_read(&at_a_venue(
            &[(1, pool, bot), (1, bot, bidder)],
            bot,
            &[
                (bot, 48_024_060),
                ("closed token account", -2_039_280),
                ("record", -3_285_120),
                ("opened token account", 1_488_440),
                ("escrow", -47_349_750),
                ("creators", 2_254_750),
                ("house", 901_900),
            ],
            &["closed token account", "opened token account"],
        ));
        let [withdrawn, sold] = &steps[..] else {
            panic!("two steps: {steps:?}");
        };
        assert_eq!(withdrawn.kind, EventKind::Transfer);
        assert!(withdrawn.details.get("price_candidate").is_none());
        assert_eq!(sold.price_lamports, Some(47_349_750));
    }

    /// Two pigs for one, out of the escrow that held the offer. All the money
    /// in the transaction is the marketplace's fee, half of it left there by
    /// the offer: without the rule every one of the three was a sale.
    #[test]
    fn a_pig_paid_for_with_another_has_no_price() {
        let (acceptor, offerer, escrow) = ("acceptor", "offerer", "escrow");
        let swapped = all_read(&at_a_venue(
            &[
                (1, acceptor, offerer),
                (2, escrow, acceptor),
                (3, escrow, acceptor),
            ],
            acceptor,
            &[
                (acceptor, -97_965_720),
                ("closed token account", -2_039_280),
                ("offer", -100_000_000),
                ("house", 200_000_000),
            ],
            &["closed token account"],
        ));
        assert_eq!(swapped.len(), 3);
        for out in swapped {
            assert_eq!(out.kind, EventKind::Transfer, "{out:?}");
            assert!(out.details.get("price_candidate").is_none(), "{out:?}");
        }
    }

    /// The cheapest sale on record, a Magic Eden listing of 2024: 0.006 SOL and
    /// the marketplace's 2.5 %. The escrow's token account and the record of
    /// the listing are closed for the seller, and neither makes the account the
    /// buyer opens any cheaper.
    #[test]
    fn rent_that_goes_back_to_the_seller_is_not_the_buyers() {
        let out = through_a_venue(
            ("escrow", "buyer"),
            "buyer",
            &[
                ("buyer", -8_194_280),
                ("opened token account", 2_039_280),
                ("closed token account", -2_039_280),
                ("record", -3_563_520),
                ("seller", 11_602_800),
                ("house", 150_000),
            ],
            &["opened token account", "closed token account"],
        );
        assert_eq!(out.price_lamports, Some(6_150_000));
        assert_eq!(out.details["price_candidate"]["source"], "buyer");
    }

    /// Bought by one wallet for another. What it paid is the price, and the
    /// account it opened for the pig is no more part of it than for a buyer.
    #[test]
    fn somebody_else_can_pay_for_the_buyer() {
        let out = through_a_venue(
            ("seller", "buyer"),
            "friend",
            &[
                ("friend", -1_002_044_280),
                ("seller", 950_000_000),
                ("house", 50_000_000),
                ("opened token account", 2_039_280),
            ],
            &["opened token account"],
        );
        assert_eq!(out.price_lamports, Some(1_000_000_000));
    }

    /// Whose rent it is decides what it is taken off. A marketplace pays the
    /// network fee and leaves the rest to the buyer, and a bid's escrow opens
    /// the bidder's account beside paying the bid: charged to the one who
    /// signed for the fee, the rent would stay in both prices.
    #[test]
    fn rent_is_a_cost_of_whoever_paid_it() {
        let account = "opened token account";
        let price = |(from, to), payer, funder: &str, deltas: &[(&str, i64)]| {
            let mut decoded = at_a_venue(&[(1, from, to)], payer, deltas, &[account]);
            decoded.funded_by = [(account.to_string(), funder.to_string())].into();
            let out = all_read(&decoded).remove(0);
            assert_eq!(out.kind, EventKind::Sale);
            (
                out.price_lamports.unwrap(),
                out.details["price_candidate"]["source"].clone(),
            )
        };

        let sponsored = [
            ("sponsor", -5_000),
            ("buyer", -1_002_039_280),
            (account, 2_039_280),
            ("seller", 950_000_000),
            ("house", 50_000_000),
        ];
        assert_eq!(
            price(("seller", "buyer"), "sponsor", "buyer", &sponsored),
            (1_000_000_000, "buyer".into())
        );

        let bid = [
            ("escrow", -1_002_039_280),
            (account, 2_039_280),
            ("seller", 949_995_000),
            ("house", 50_000_000),
        ];
        assert_eq!(
            price(("seller", "bidder"), "seller", "escrow", &bid),
            (1_000_000_000, "escrow".into())
        );
    }

    /// Closing a token account pays the rent in it to somebody, and to a buyer
    /// that is no money off. Taken for the rest of an escrow, it made a bid
    /// cheaper than it was. Nor does it pay a sender for anything: with three
    /// accounts closed for them it is more than the least a price can be.
    #[test]
    fn rent_paid_back_is_not_part_of_the_price() {
        let (opened, closed) = ("opened token account", "closed token account");
        let read = |(from, to), payer, (funder, receiver): (&str, &str), deltas: &[(&str, i64)]| {
            let accounts: Vec<&str> = deltas
                .iter()
                .map(|(account, _)| *account)
                .filter(|account| account.contains("token account"))
                .collect();
            let mut decoded = at_a_venue(&[(1, from, to)], payer, deltas, &accounts);
            decoded.funded_by = [(opened.to_string(), funder.to_string())].into();
            decoded.refunded_to = accounts
                .iter()
                .filter(|account| account.contains(closed))
                .map(|account| (account.to_string(), receiver.to_string()))
                .collect();
            let out = all_read(&decoded).remove(0);
            let source = out.details.pointer("/price_candidate/source").cloned();
            (out.price_lamports, source)
        };

        let bid = [
            ("escrow", -1_002_039_280),
            (opened, 2_039_280),
            (closed, -2_039_280),
            ("bidder", 2_039_280),
            ("seller", 949_995_000),
            ("house", 50_000_000),
        ];
        assert_eq!(
            read(("seller", "bidder"), "seller", ("escrow", "bidder"), &bid),
            (Some(1_000_000_000), Some("escrow".into()))
        );
        // The same when it is one account, opened out of the bid and closed for
        // the bidder: it was not there before and is not after.
        let through_one = [bid[0], bid[3], bid[4], bid[5]];
        assert_eq!(
            read(
                ("seller", "bidder"),
                "seller",
                ("escrow", "bidder"),
                &through_one
            ),
            (Some(1_000_000_000), Some("escrow".into()))
        );

        let bought = [
            ("buyer", -1_000_005_000),
            (opened, 2_039_280),
            (closed, -2_039_280),
            ("seller", 950_000_000),
            ("house", 50_000_000),
        ];
        assert_eq!(
            read(("seller", "buyer"), "buyer", ("buyer", "buyer"), &bought),
            (Some(1_000_000_000), Some("buyer".into()))
        );

        let tidied_up = [
            ("holder", 6_112_840),
            (closed, -2_039_280),
            ("second closed token account", -2_039_280),
            ("third closed token account", -2_039_280),
        ];
        assert_eq!(
            read(
                ("holder", "escrow"),
                "holder",
                ("holder", "holder"),
                &tidied_up
            ),
            (None, None)
        );
    }

    /// Only an NFT that goes from one of the two to the other's side pays for
    /// this one. The buyer burning a pig of theirs in the same transaction, or
    /// the seller being minted one, leaves the sale a sale.
    #[test]
    fn a_burn_or_a_mint_beside_a_sale_is_no_swap() {
        let beside = |kind, from: Option<&str>, to: Option<&str>| {
            let mut decoded = at_a_venue(
                &[(1, "seller", "buyer")],
                "buyer",
                &[("buyer", -1_000_005_000), ("seller", 1_000_000_000)],
                &[],
            );
            decoded.events.push(TokenEvent {
                address: pk(2),
                kind,
                from_owner: from.map(str::to_string),
                to_owner: to.map(str::to_string),
                seq: 0,
                instruction: "beside".into(),
            });
            all_read(&decoded).remove(0).price_lamports
        };
        let paid = Some(1_000_000_000);
        assert_eq!(beside(DecodedKind::Burn, Some("buyer"), None), paid);
        assert_eq!(beside(DecodedKind::Mint, None, Some("seller")), paid);
        // The same two as transfers are the other half of a swap.
        let (away, gift) = (Some("stranger"), Some("stranger"));
        assert_eq!(beside(DecodedKind::Transfer, Some("buyer"), away), None);
        assert_eq!(beside(DecodedKind::Transfer, gift, Some("seller")), None);
    }

    #[test]
    fn mints_and_burns_are_never_priced() {
        for kind in [DecodedKind::Mint, DecodedKind::Burn] {
            let event = TokenEvent {
                address: pk(1),
                kind,
                from_owner: None,
                to_owner: Some(pk(10)),
                seq: 0,
                instruction: "mintTo".into(),
            };
            let decoded = Decoded {
                programs: vec![pk(92)],
                native_deltas: vec![(pk(10), -1_000_000)],
                ..Decoded::default()
            };
            let out = classify("sig", 1, ts(), &decoded, &event, &venues(&pk(92)));
            assert_eq!((out.price_lamports, out.marketplace), (None, None));
        }
    }
}
