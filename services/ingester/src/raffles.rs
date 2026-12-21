//! The raffles program, followed live (PIG-149).
//!
//! The PiggyGang Raffles program is indexed from its own transactions: every
//! event `indexer-raffles` decodes goes to the projection's log
//! (`indexer_data_model::raffles`, PIG-78) and is folded there. This module
//! is what the ingester adds to do that as the transactions arrive:
//!
//! - **Where the program is: `config/<cluster>/raffles.toml`, read at boot.**
//!   The file ships in this image as it does in the admin one, and it is read
//!   before the database is dialled: a missing, misnamed or half-filled file is
//!   a broken image, which fails its deploy rather than running without the
//!   program. A cluster without the program says `deployed = false`, and then
//!   nothing here runs at all — no filter, no decoder, no task — so that
//!   cluster is ingested exactly as it was before (mainnet-beta, until PIG-67).
//! - **Which transactions are the program's: every one it emitted an event
//!   in, whichever lane delivered it.** The pipeline reads every transaction
//!   for the program's events and never asks which filter matched it: a
//!   webhook delivery names no filter, and on the WebSocket a create or a
//!   claim that moves a tracked NFT matches both filters and arrives twice,
//!   which the writer turns into a no-op the second time.
//! - **What arrived out of order is folded again, in a task of its own.** An
//!   event the writer cannot apply as it arrives — its raffle not created
//!   yet, or older than an event already applied there — is stored and flags
//!   its address, and every later event there waits for the rebuild.
//!   [`rebuild_dirty`] runs it, woken by the write that flagged the address
//!   and on a short tick besides. It is never on the consumer's path: a
//!   rebuild refolds an address's whole log, and the WebSocket drops what a
//!   stalled consumer cannot take. Nor does a live write wait for the
//!   refolding: it stores its event at the address and goes on, held up only
//!   while the rebuild reads the log a last time
//!   (`indexer_data_model::raffles::rebuild`).
//!
//! The reconcile's pipelines do not follow the program: closing a lane's gaps
//! for it is the signature sweep's job ([`sweep`], PIG-120), and an NFT's
//! recovery walk passes only the raffles transactions that touched that NFT.
//!
//! What the writer leaves to a read of the chain — the config and the two
//! registries, which their events only flag (`raffle_mirror`) — is not read
//! here yet.

pub mod sweep;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use indexer_config::Cluster;
use indexer_data_model::raffles as store;
use indexer_data_model::raffles_program::{self, RafflesProgram};
use indexer_data_model::PgPool;
use indexer_raffles::{Decoder, Pubkey};
use tokio::sync::{watch, Notify};

/// How often [`rebuild_dirty`] looks when nothing has woken it: the backstop
/// for an address flagged by a process that stopped before rebuilding it.
pub const REBUILD_TICK: Duration = Duration::from_secs(10);

/// Addresses listed at a time. A look lists again until none it has not tried
/// is left.
pub const REBUILD_BATCH: i64 = 100;

/// The raffles program on this cluster, as the ingester follows it.
///
/// Cloned into every consumer's pipeline; the clones share the one signal
/// that wakes [`rebuild_dirty`].
#[derive(Debug, Clone)]
pub struct Raffles {
    program: RafflesProgram,
    decoder: Decoder,
    rebuild: Arc<Notify>,
}

impl Raffles {
    /// This cluster's program, from its `raffles.toml` at
    /// [`raffles_program::path`]: `None` where the file says the program is
    /// not deployed. A missing file, one that names another cluster or one
    /// half filled in is an error.
    pub fn load(cluster: Cluster) -> anyhow::Result<Option<Self>> {
        Self::load_from(&raffles_program::path(cluster.as_str()), cluster)
    }

    /// [`Raffles::load`] from a file at `path`, read for `cluster` alone.
    pub fn load_from(path: &std::path::Path, cluster: Cluster) -> anyhow::Result<Option<Self>> {
        raffles_program::load(path, cluster.as_str())?
            .map(Self::new)
            .transpose()
    }

    /// Follows `program`, decoding its transactions by the pinned IDL.
    pub fn new(program: RafflesProgram) -> anyhow::Result<Self> {
        let id: Pubkey = program.program_id.parse().with_context(|| {
            format!(
                "the raffles program id {:?} is not an address",
                program.program_id
            )
        })?;
        let decoder = Decoder::new(id).context("reading the pinned raffles IDL")?;
        Ok(Self {
            program,
            decoder,
            rebuild: Arc::new(Notify::new()),
        })
    }

    pub fn program(&self) -> &RafflesProgram {
        &self.program
    }

    pub fn decoder(&self) -> &Decoder {
        &self.decoder
    }

    /// Tells [`rebuild_dirty`] that a write flagged an address. A wake that
    /// arrives while it is busy is kept, so it looks again when it is done.
    pub fn flagged(&self) {
        self.rebuild.notify_one();
    }

    /// What [`rebuild_dirty`] waits on.
    pub fn rebuild_signal(&self) -> Arc<Notify> {
        Arc::clone(&self.rebuild)
    }
}

/// Rebuilds flagged addresses until the shutdown signal fires: whenever a
/// write flags one ([`Raffles::flagged`]), and every [`REBUILD_TICK`]
/// besides, including once at start for whatever the last process left.
///
/// One task per process, so its rebuilds never race each other. During a
/// rolling deploy the old replica's task may be at the same address: the two
/// take turns, and the second finds it done.
pub async fn rebuild_dirty(pool: PgPool, wake: Arc<Notify>, mut shutdown: watch::Receiver<bool>) {
    let mut tick = tokio::time::interval(REBUILD_TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;

            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
                continue;
            }
            _ = wake.notified() => {}
            _ = tick.tick() => {}
        }

        // Abandoned on shutdown: each rebuild is one transaction, and one cut
        // short rolls back and leaves its address flagged for the next process.
        tokio::select! {
            biased;

            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    log::info!("raffles: shutdown during a rebuild; the rest stays flagged");
                    return;
                }
            }
            _ = drain(&pool) => {}
        }
    }
}

/// What one look did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Drained {
    /// Rebuilds done, a second one of an address included.
    pub rebuilt: usize,
    /// Rebuilds that failed: those addresses stay flagged.
    pub failed: usize,
}

/// One look: rebuilds every flagged address, the longest-waiting first, each
/// in a transaction of its own, until none it has not tried is left. One that
/// is flagged again while it is rebuilt, by an event that came in late, takes
/// its turn again behind the others.
///
/// One that fails is logged and stays flagged for the next look, and this one
/// goes on past it, however many there are — a failure here is a stored event
/// that no longer validates or a database error, and neither is a reason to
/// leave every other raffle behind it waiting.
pub async fn drain(pool: &PgPool) -> Drained {
    let mut rebuilt = 0;
    let mut failed = Vec::new();
    loop {
        let addresses = match store::dirty_addresses(pool, REBUILD_BATCH, &failed).await {
            Ok(addresses) => addresses,
            Err(error) => {
                log::warn!("raffles: listing the addresses flagged for a rebuild: {error}");
                break;
            }
        };
        // Every address listed is rebuilt here or not listed again, so a
        // short batch is the end of them, unless one was flagged again.
        let mut last = (addresses.len() as i64) < REBUILD_BATCH;
        for address in addresses {
            match store::rebuild_flagged(pool, &address).await {
                Ok(Some(done)) => {
                    rebuilt += 1;
                    last &= !done.flagged;
                    log::info!(
                        "raffles: rebuilt {address} from {} event(s): {} raffle(s), {} orphan(s){}",
                        done.events,
                        done.raffles,
                        done.orphans,
                        if done.flagged {
                            "; another came in late, so once more"
                        } else {
                            ""
                        }
                    );
                }
                // The old replica's task came first.
                Ok(None) => {}
                Err(error) => {
                    log::error!("raffles: rebuilding {address}: {error}; it stays flagged");
                    failed.push(address);
                }
            }
        }
        if last {
            break;
        }
    }
    Drained {
        rebuilt,
        failed: failed.len(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn program(program_id: &str) -> RafflesProgram {
        RafflesProgram {
            program_id: program_id.to_string(),
            deploy_slot: 1,
        }
    }

    /// Every committed file is one the ingester boots with, and only on its
    /// own cluster — including once a file names its program, when this
    /// builds the decoder for it. (Which clusters have one is pinned in
    /// `indexer_data_model::raffles_program`'s tests.)
    #[test]
    fn every_committed_file_is_one_the_ingester_boots_with() {
        // The binary reads `config/<cluster>/raffles.toml` from its working
        // directory, the repository root on a workstation; a test runs from
        // the package's.
        let repo = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        for cluster in Cluster::ALL {
            let path = repo.join(raffles_program::path(cluster.as_str()));
            Raffles::load_from(&path, cluster).unwrap_or_else(|e| panic!("{cluster}: {e:#}"));
            for other in Cluster::ALL.into_iter().filter(|other| *other != cluster) {
                assert!(
                    Raffles::load_from(&path, other).is_err(),
                    "the {cluster} file was followed on {other}"
                );
            }
        }
    }

    #[test]
    fn a_program_is_followed_with_a_decoder_for_its_address() {
        let id = bs58::encode([7u8; 32]).into_string();
        let raffles = Raffles::new(program(&id)).unwrap();
        assert_eq!(raffles.program().program_id, id);
        assert_eq!(raffles.decoder().program_id().to_string(), id);
    }

    #[test]
    fn an_id_that_is_not_an_address_is_refused() {
        // `raffles_program::load` never hands one over; `new` refuses it
        // anyway rather than decoding for a program that cannot exist.
        let error = Raffles::new(program("not-an-address")).unwrap_err();
        assert!(format!("{error:#}").contains("not an address"), "{error:#}");
    }

    /// A wake that arrives while the task is busy is not lost.
    #[tokio::test]
    async fn a_flag_raised_while_busy_wakes_the_next_look() {
        let id = bs58::encode([7u8; 32]).into_string();
        let raffles = Raffles::new(program(&id)).unwrap();
        let signal = raffles.rebuild_signal();
        raffles.flagged();
        tokio::time::timeout(Duration::from_secs(1), signal.notified())
            .await
            .expect("the stored wake is delivered");
    }
}
