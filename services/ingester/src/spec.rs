//! Registry → [`SubscriptionSpec`].
//!
//! Only the transport shaping lives here. *Which* addresses are watched is
//! `registry::watched`, in `data-model`, because the Helius webhook's
//! `accountAddresses` and the assertion that compares the two must derive the
//! same set from the same code — a second copy is how address-list drift
//! becomes real.

use std::collections::BTreeMap;

use indexer_data_model::raffles_program::RafflesProgram;
use indexer_data_model::registry::{self, Watched};
use indexer_data_model::types::MembershipRule;
use indexer_data_model::PgPool;
use indexer_ingest::decode::CoreCollections;
use indexer_ingest::{Commitment, SubscriptionSpec, TransactionFilter};

/// The single filter id for the tracked addresses. One filter rather than one
/// per collection: a swap burns a SOL Gang pig and mints a Core asset in the
/// *same signature*, so per-collection filters would deliver — and bill for —
/// that transaction twice, while the database lookup by address is
/// authoritative either way.
pub const TRACKED: &str = "tracked";

/// The raffles program's filter (PIG-149): its address and nothing else, on a
/// cluster that has the program.
///
/// A filter of its own rather than one more address in [`TRACKED`], so it is
/// one tight subscription that a registry change never touches: the tracked
/// filter is resubscribed whenever a backfill adds members, and this one is
/// subscribed once per connection. The price is the case [`TRACKED`] avoids —
/// a raffles transaction that also names a tracked address (a create that
/// escrows a tracked NFT, say) matches both and arrives twice. That is
/// bounded by the program's own traffic, and the second arrival writes
/// nothing on either path.
pub const RAFFLES: &str = "raffles";

/// Helius's per-array limit; chunking above it keeps the spec compilable.
const MAX_ADDRESSES: usize = indexer_ingest::ws::MAX_ADDRESSES;

/// Core collection addresses, for the decoder's structural recognition, each
/// with the program the registry says owns it.
pub async fn core_collections(pool: &PgPool) -> anyhow::Result<CoreCollections> {
    Ok(registry::list_enabled(pool)
        .await?
        .into_iter()
        .filter(|c| c.membership_rule == Some(MembershipRule::CoreCollection))
        .filter_map(|c| Some((c.address?, c.program)))
        .collect())
}

/// Pure: what is watched → a spec, the tracked addresses chunked so no single
/// filter exceeds the limit, and the raffles program in [`RAFFLES`].
pub fn compile(watched: &Watched) -> SubscriptionSpec {
    let mut transactions = BTreeMap::new();

    let chunks: Vec<&[String]> = watched.tracked.chunks(MAX_ADDRESSES).collect();
    for (index, chunk) in chunks.iter().enumerate() {
        let id = if chunks.len() == 1 {
            TRACKED.to_string()
        } else {
            format!("{TRACKED}-{index}")
        };
        transactions.insert(id, filter(chunk.to_vec()));
    }
    if let Some(program) = &watched.raffles_program {
        transactions.insert(RAFFLES.to_string(), filter(vec![program.clone()]));
    }

    SubscriptionSpec {
        // `processed` can be rolled back and there is no un-write path for an
        // activity row; `finalized` would cost ~13 s of latency for nothing.
        commitment: Commitment::Confirmed,
        accounts: BTreeMap::new(),
        transactions,
    }
}

fn filter(account_include: Vec<String>) -> TransactionFilter {
    TransactionFilter {
        account_include,
        account_required: Vec::new(),
        // A failed transaction moved nothing and emitted nothing; the
        // subscription also filters them server-side.
        include_failed: false,
    }
}

/// The spec as of now: the registry's tracked addresses, read again on every
/// call, and the raffles program the process was started with.
pub async fn build(
    pool: &PgPool,
    raffles: Option<&RafflesProgram>,
) -> anyhow::Result<SubscriptionSpec> {
    Ok(compile(&registry::watched(pool, raffles).await?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn pk(seed: u8) -> String {
        bs58::encode([seed; 32]).into_string()
    }

    fn tracked(addresses: Vec<String>) -> Watched {
        Watched {
            tracked: addresses,
            raffles_program: None,
        }
    }

    #[test]
    fn one_filter_holds_everything_that_fits() {
        let spec = compile(&tracked(vec![pk(1), pk(2)]));
        assert_eq!(spec.transactions.len(), 1);
        let filter = &spec.transactions[TRACKED];
        assert_eq!(filter.account_include, vec![pk(1), pk(2)]);
        assert!(!filter.include_failed);
        assert_eq!(spec.commitment, Commitment::Confirmed);
        assert!(spec.accounts.is_empty(), "no accountSubscribe entries");
    }

    #[test]
    fn an_oversized_list_is_chunked_into_compilable_filters() {
        let spec = compile(&tracked(
            (0..MAX_ADDRESSES + 5).map(|i| format!("SYN{i}")).collect(),
        ));
        assert_eq!(spec.transactions.len(), 2);
        assert!(spec.transactions.contains_key("tracked-0"));
        assert!(spec.transactions.contains_key("tracked-1"));
        assert_eq!(indexer_ingest::ws::unsupported(&spec), None);
    }

    #[test]
    fn an_empty_registry_compiles_to_an_empty_spec() {
        assert!(compile(&Watched::default()).transactions.is_empty());
    }

    /// The program is a filter of its own, holding its address alone, beside
    /// a tracked filter that is exactly what it would be without it.
    #[test]
    fn the_raffles_program_is_a_filter_of_its_own() {
        let without = compile(&tracked(vec![pk(1), pk(2)]));
        let with = compile(&Watched {
            tracked: vec![pk(1), pk(2)],
            raffles_program: Some(pk(9)),
        });

        assert_eq!(with.transactions.len(), 2);
        assert_eq!(
            with.transactions[TRACKED], without.transactions[TRACKED],
            "the tracked filter does not change with the program"
        );
        let raffles = &with.transactions[RAFFLES];
        assert_eq!(raffles.account_include, vec![pk(9)]);
        assert!(raffles.account_required.is_empty());
        assert!(!raffles.include_failed);
        assert_eq!(with.commitment, without.commitment);
        assert_eq!(indexer_ingest::ws::unsupported(&with), None);
        assert_eq!(crate::inbox::unsupported(&with), None);

        // A registry change resubscribes the tracked filter and leaves the
        // program's subscription alone: the adapter diffs filters by id and
        // content, and only a changed one is resubscribed.
        let grown = compile(&Watched {
            tracked: vec![pk(1), pk(2), pk(3)],
            raffles_program: Some(pk(9)),
        });
        assert_ne!(grown.transactions[TRACKED], with.transactions[TRACKED]);
        assert_eq!(grown.transactions[RAFFLES], with.transactions[RAFFLES]);

        // A cluster whose registry tracks nothing (devnet's, today) still
        // watches its program.
        let alone = compile(&Watched {
            tracked: Vec::new(),
            raffles_program: Some(pk(9)),
        });
        assert_eq!(
            alone.transactions.keys().collect::<Vec<_>>(),
            vec![&RAFFLES.to_string()]
        );
    }

    /// A cluster without the program compiles to the spec it had before
    /// PIG-149, so a running subscription sees no change at all.
    #[test]
    fn without_the_program_nothing_changes() {
        let spec = compile(&tracked(vec![pk(1)]));
        assert!(!spec.transactions.contains_key(RAFFLES));
        assert_eq!(
            spec.transactions.keys().collect::<Vec<_>>(),
            vec![&TRACKED.to_string()]
        );
    }

    /// The WebSocket subscribes exactly the addresses the webhook registers:
    /// both come from one `Watched`, and this holds the spec's shaping to it.
    #[test]
    fn the_spec_watches_what_the_webhook_registers() {
        for watched in [
            tracked(vec![pk(3), pk(1)]),
            Watched {
                tracked: vec![pk(1), pk(3)],
                raffles_program: Some(pk(2)),
            },
            Watched {
                tracked: (0..MAX_ADDRESSES + 1).map(|i| format!("SYN{i}")).collect(),
                raffles_program: Some(pk(2)),
            },
            Watched::default(),
        ] {
            let subscribed: BTreeSet<String> = compile(&watched)
                .transactions
                .into_values()
                .flat_map(|filter| filter.account_include)
                .collect();
            let registered: BTreeSet<String> = watched.addresses().into_iter().collect();
            assert_eq!(subscribed, registered);
        }
    }
}
