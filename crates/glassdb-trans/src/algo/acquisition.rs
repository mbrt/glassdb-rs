//! Lock acquisition of a transaction: from no locks to every lock that a pass
//! needs (ADR-024, ADR-090, ADR-129, ADR-130).
//!
//! Acquisition has two modes. The default **parallel acquisition** locks every
//! leaf concurrently. After a [`MAX_DEADLOCK_TIMEOUT`] wait, after
//! [`SERIAL_FALLBACK_AFTER`] parallel acquisition passes that end in a lock
//! conflict, or after a lock CAS that stays in doubt, the caller must renew the
//! identity for **serial acquisition** in sorted order. First-CAS-wins on the
//! lowest contended leaf then guarantees that one contender makes progress.
//! Renewals for other reasons, such as a wound, keep parallel acquisition.

use std::time::Duration;

use glassdb_concurr::{Backoff, RetrySchedule, probe, rt};
use glassdb_data::TxId;
use glassdb_storage::transaction::{TxCommitStatus, TxLock};
use glassdb_storage::{CurrentnessBarrier, Requirement, Timeline};

use crate::access::AccessSet;
use crate::collection_coordination::DirectoryLocks;
use crate::collections::CatalogAccesses;
use crate::error::TransError;
use crate::lock_admission::LockAdmission;
use crate::monitor::Monitor;
use crate::structural::{LandedSplits, SplitWatch};
use crate::tlocker::{LockOutcome, LockedTx, Locker};

/// Parallel acquisition passes that end in a lock conflict before the
/// transaction changes to serial acquisition (ADR-020, ADR-129). Parallel
/// acquisition is fast but can *livelock* two equal-priority transactions that
/// each grab a different leaf first; serial acquisition, where first-CAS-wins on
/// the lowest contended leaf, guarantees one of them makes progress.
pub(super) const SERIAL_FALLBACK_AFTER: usize = 3;

/// Upper bound on how long a transaction blocks acquiring its locks with the
/// default parallel acquisition before suspecting a deadlock and escalating to
/// the serial-acquisition fallback (ADR-024). Under hold-and-wait a
/// younger-or-equal transaction *waits* for a conflicting holder while keeping
/// its locks; distinct priorities cannot cycle (wound-wait), but two
/// equal-priority transactions can each wait on the other forever. This timeout
/// bounds that wait: on elapse the commit pass ends and the identity is renewed
/// for the global sorted order, where one contender always completes. Reuses
/// v1's 5s budget (ADR-002 / architecture.md).
pub(super) const MAX_DEADLOCK_TIMEOUT: Duration = Duration::from_secs(5);

/// Upper bound for one continuous leaf-capacity retry episode. Revisions and
/// reroutes do not extend it: until acquisition succeeds, capacity has not made
/// foreground progress. It includes the renewals for a full leaf, and the body
/// replays that they cause.
pub(super) const MAX_LEAF_FULL_WAIT: Duration = Duration::from_secs(30);

/// What one transaction keeps between its lock acquisitions.
pub(super) struct TxLocks {
    /// The lock admission of an identity that can hold locks. The identity
    /// gives it back when it commits or renews.
    admission: Option<LockAdmission>,
    /// The directory locks that this identity holds. The identity keeps them
    /// until it commits or ends (ADR-090).
    directories: DirectoryLocks,
    /// An earlier identity of the transaction waited for a lock holder, so a
    /// new identity waits for a lock admission within the admission limit.
    waited_for_holder: bool,
    /// The identity can hold a lock.
    may_hold_locks: bool,
    /// The last identity released its locks because of a full leaf, so the
    /// next one waits for a split before it takes locks (ADR-135).
    full_leaf: Option<FullLeafWait>,
    /// The identity and its renewals use serial acquisition.
    serial: bool,
    /// Spreads out the acquisition passes of one identity after a lost CAS
    /// race or a full leaf, so that contenders do not busy-loop. Body replays
    /// do not use it.
    backoff: Backoff,
}

impl TxLocks {
    /// The directory locks that the identity holds.
    pub(super) fn directories(&self) -> &DirectoryLocks {
        &self.directories
    }

    /// Whether the transaction uses serial acquisition.
    pub(super) fn is_serial(&self) -> bool {
        self.serial
    }

    /// Gives back the lock admission of a committed identity.
    pub(super) fn end_admission(&mut self) {
        self.admission = None;
    }

    // Fixture: the lock admission of an identity that a test engages itself.
    #[cfg(test)]
    pub(super) fn set_admission(&mut self, admission: LockAdmission) {
        self.admission = Some(admission);
    }

    // Fixture: an earlier identity waited for a lock holder.
    #[cfg(test)]
    pub(super) fn set_waited_for_holder(&mut self) {
        self.waited_for_holder = true;
    }

    // Probe: whether an earlier identity waited for a lock holder.
    #[cfg(test)]
    pub(super) fn waited_for_holder(&self) -> bool {
        self.waited_for_holder
    }

    /// Starts a new identity, which holds no locks. It keeps the acquisition
    /// mode of the transaction.
    pub(super) fn renew(&mut self) {
        self.directories = DirectoryLocks::default();
        if self.admission.as_ref().is_some_and(LockAdmission::waited) {
            self.waited_for_holder = true;
        }
        self.admission = None;
        self.may_hold_locks = false;
    }
}

/// One continuous episode of a transaction that waits for a full leaf to split.
struct FullLeafWait {
    /// When an acquisition first found a full leaf.
    since: Option<rt::Instant>,
    /// Made before the acquisition that found the full leaf, so that a split
    /// that lands before the wait still ends the wait.
    landed_splits: SplitWatch,
}

impl FullLeafWait {
    /// Waits for a split that lands, but not longer than the next delay of
    /// `backoff`. The split can also land in another database instance.
    async fn step(&mut self, backoff: &mut Backoff) {
        tokio::select! {
            _ = rt::sleep(backoff.next_delay()) => {}
            _ = self.landed_splits.next() => {}
        }
    }
}

/// The locks that one admitted pass must take.
pub(super) struct LockPass {
    /// The directory accesses that no key lock covers.
    directory: CatalogAccesses,
    locks: DirectoryLocks,
    /// The wait for a full leaf that this pass continues.
    full_leaf: Option<FullLeafWait>,
}

/// Every lock of one pass, and what its validation needs.
pub(super) struct HeldLocks {
    pub(super) keys: LockedTx,
    /// The directory accesses that the key locks do not cover (ADR-092).
    pub(super) directory: CatalogAccesses,
    /// The validation barrier. It follows the body and precedes every lock CAS
    /// of the pass, so each CAS can certify the reads that it protects.
    pub(super) barrier: CurrentnessBarrier,
    /// The locks of every pass of the identity, for its committed record. GC
    /// can then release the locks that the last pass did not take again
    /// (ADR-095).
    pub(super) recorded: Vec<TxLock>,
}

/// The non-error end of a lock acquisition. Read validation happens after
/// [`Acquired::Locked`], so an invalidated read is not an acquisition outcome.
pub(super) enum Acquired<L> {
    /// Every lock is held.
    Locked(L),
    /// The transaction must continue under a renewed identity: for serial
    /// acquisition, or to release its locks before it waits for the split of a
    /// full leaf (ADR-135). The locks of the transaction keep the reason.
    Renew {
        /// A cancelled acquisition write may still land after the acquisition
        /// returns. Retirement must keep the old identity pinned.
        pending_writes: bool,
    },
}

/// Takes the locks of transactions. It owns the lock admission, the order of
/// the locks, and the policy for conflicts.
#[derive(Clone)]
pub(crate) struct LockAcquisition {
    locker: Locker,
    landed_splits: LandedSplits,
    mon: Monitor,
    timeline: Timeline,
    // Factory for each transaction's same-identity acquisition schedule. Other
    // coordination loops own independent schedules from the same engine policy.
    retry: RetrySchedule,
}

impl LockAcquisition {
    pub(crate) fn new(
        locker: Locker,
        landed_splits: LandedSplits,
        mon: Monitor,
        timeline: Timeline,
        retry: RetrySchedule,
    ) -> Self {
        Self {
            locker,
            landed_splits,
            mon,
            timeline,
            retry,
        }
    }

    /// Returns the state of a new transaction, which holds no locks.
    pub(super) fn new_locks(&self) -> TxLocks {
        TxLocks {
            admission: None,
            directories: DirectoryLocks::default(),
            waited_for_holder: false,
            may_hold_locks: false,
            full_leaf: None,
            serial: false,
            backoff: self.retry.backoff(),
        }
    }

    /// Starts a pass of the identity `id`. Returns `None` if the caller must
    /// renew the identity first, to keep the lock order.
    ///
    /// A new identity first takes a lock admission, after the wait for a split
    /// that the last identity needed. It holds no locks yet, so no admitted
    /// transaction waits for it. An engaged identity keeps its lock
    /// admission, also in a locked replay, because admitted transactions can
    /// wait for its locks.
    ///
    /// The identity keeps its directory and key locks for a body replay
    /// (ADR-024, ADR-090). A replay that needs a new directory lock would take
    /// it after its kept key locks, so it needs a new identity. So the directory
    /// locks of an identity are always taken before its key locks, and in
    /// address order.
    pub(super) async fn begin_pass(
        &self,
        id: &TxId,
        accesses: &AccessSet,
        catalog: &CatalogAccesses,
        held: &mut TxLocks,
    ) -> Option<LockPass> {
        let is_new = held.admission.is_none();
        let mut full_leaf = held.full_leaf.take();
        if is_new {
            if let Some(full_leaf) = &mut full_leaf {
                full_leaf.step(&mut held.backoff).await;
            }
            held.admission = Some(self.admit(id, accesses, held.waited_for_holder).await);
        }
        // The key locks of this pass protect its covered binding reads until
        // the commit point, so they need no directory lock (ADR-092).
        let directory = catalog.without_covered_reads(accesses);
        let locks = DirectoryLocks::needed(&directory.reads, &directory.changes);
        (is_new || held.directories.covers(&locks)).then_some(LockPass {
            directory,
            locks,
            full_leaf,
        })
    }

    /// Takes every lock of `pass`, and adds them to the lock set of the
    /// identity `id`, whose record state must exist. Fails with
    /// [`TransError::Wounded`] if a higher-priority peer wounds the identity.
    pub(super) async fn acquire(
        &self,
        id: &TxId,
        accesses: &AccessSet,
        held: &mut TxLocks,
        pass: LockPass,
    ) -> Result<Acquired<HeldLocks>, TransError> {
        // Barrier: after the work (the body). Capture before lock
        // acquisition so every successful lock CAS is eligible to certify the
        // reads it protects against this same bound.
        let barrier = self.timeline.currentness_barrier();
        self.lock_directories(id, held, pass.locks).await?;
        let keys = match self
            .lock_keys(
                id,
                accesses,
                held,
                pass.full_leaf,
                Requirement::after(barrier),
            )
            .await?
        {
            Acquired::Locked(keys) => keys,
            Acquired::Renew { pending_writes } => return Ok(Acquired::Renew { pending_writes }),
        };
        // The locker added the planned locks before its CASes. The held set
        // can have stronger membership locks than planned.
        let recorded = self.mon.add_tx_locks(id, keys.locked_paths());
        Ok(Acquired::Locked(HeldLocks {
            keys,
            directory: pass.directory,
            barrier,
            recorded,
        }))
    }

    /// Takes the lock admission of a new identity.
    ///
    /// Each new identity waits for a lock admission of the leaves that it
    /// writes, which only hot leaves limit (ADR-130). Then only a transaction
    /// that waited for a lock holder before waits for a lock admission within
    /// the admission limit of the instance. Other transactions get one
    /// at once. So a transaction that writes no hot leaf and does not conflict
    /// is not held back by hot keys of the same instance.
    async fn admit(
        &self,
        id: &TxId,
        accesses: &AccessSet,
        waited_for_holder: bool,
    ) -> LockAdmission {
        let leaves = {
            let _phase = probe::time!("tx.leaf_admission");
            self.locker.admit_leaves(id, accesses).await
        };
        let admission = if waited_for_holder {
            let _phase = probe::time!("tx.lock_admission");
            self.locker.admit(id).await
        } else {
            self.locker.admit_outside_limit(id)
        };
        match leaves {
            Ok(leaves) => admission.with_leaves(leaves),
            // The lock acquisition routes the keys again, and reports the
            // error if it remains.
            Err(_) => admission,
        }
    }

    /// Takes `locks`, unless the identity already holds them.
    async fn lock_directories(
        &self,
        id: &TxId,
        held: &mut TxLocks,
        locks: DirectoryLocks,
    ) -> Result<(), TransError> {
        if held.directories.covers(&locks) {
            return Ok(());
        }
        self.mon.add_tx_locks(id, locks.durable_locks());
        held.may_hold_locks = true;
        self.locker
            .collections()
            .lock(admission(held), &locks)
            .await?;
        held.directories = locks;
        Ok(())
    }

    /// Acquires every key lock that the transaction needs while retaining successful
    /// leaf holds across complete-set retries.
    ///
    /// A parallel timeout or repeated conflicting acquisition passes end the
    /// commit pass and ask for an identity renewal for serial acquisition. An
    /// identity that already starts with serial acquisition keeps its sorted
    /// prefix and retries lock acquisition without another renewal.
    async fn lock_keys(
        &self,
        id: &TxId,
        accesses: &AccessSet,
        held: &mut TxLocks,
        full_leaf: Option<FullLeafWait>,
        requirement: Requirement,
    ) -> Result<Acquired<LockedTx>, TransError> {
        let _phase = probe::time!("tx.acquire_locks");
        let serial = held.serial;
        let mut conflicts: usize = 0;
        let mut full_leaf = full_leaf.unwrap_or_else(|| FullLeafWait {
            since: None,
            landed_splits: self.landed_splits.watch(),
        });
        loop {
            // A higher-priority peer may have aborted us; re-checked each
            // iteration so a wound landing during a long wait surfaces promptly
            // rather than driving a pointless re-lock.
            if self.was_wounded(id).await {
                return Err(TransError::Wounded);
            }
            let admission = admission(held);
            let outcome = if serial {
                self.locker
                    .keys()
                    .lock_at(admission, accesses, true, requirement)
                    .await
            } else {
                let key_locker = self.locker.keys();
                tokio::select! {
                    res = key_locker.lock_at(admission, accesses, false, requirement) => res,
                    _ = rt::sleep(MAX_DEADLOCK_TIMEOUT) => Err(TransError::LockTimeout),
                }
            };
            if !matches!(
                outcome,
                Ok(LockOutcome::LeafFull {
                    others_locked: false
                })
            ) {
                held.may_hold_locks = true;
            }
            match outcome {
                Ok(LockOutcome::Locked(l)) => return Ok(Acquired::Locked(l)),
                // A failed acquisition pass keeps any leaf holds that landed.
                // The next acquisition pass can recognize or idempotently
                // complete those same-identity holds.
                Ok(LockOutcome::Conflict) => {
                    conflicts += 1;
                    if !serial && conflicts >= SERIAL_FALLBACK_AFTER {
                        held.serial = true;
                        return Ok(Acquired::Renew {
                            pending_writes: false,
                        });
                    }
                    rt::sleep(held.backoff.next_delay()).await;
                }
                // Capacity is not lock contention, so the wait for the hinted
                // split needs no serial escalation. The split can wait for a
                // lock of this identity, or for a transaction that does. So
                // only an identity without locks waits (ADR-135). A split that
                // lands ends the wait at once, so that the transaction uses the
                // new leaves before other changes, such as a merge, can join
                // them again.
                Ok(LockOutcome::LeafFull { .. }) => {
                    let since = *full_leaf.since.get_or_insert_with(rt::Instant::now);
                    if since.elapsed() >= MAX_LEAF_FULL_WAIT {
                        return Err(TransError::other(format!(
                            "leaf capacity remained unavailable for {} seconds",
                            MAX_LEAF_FULL_WAIT.as_secs()
                        )));
                    }
                    if held.may_hold_locks {
                        held.full_leaf = Some(full_leaf);
                        return Ok(Acquired::Renew {
                            pending_writes: false,
                        });
                    }
                    full_leaf.step(&mut held.backoff).await;
                }
                // A lock CAS can still land. Leave the owner operation
                // unresolved so end pins the old identity (ADR-105).
                Ok(LockOutcome::InDoubt) => {
                    held.serial = true;
                    return Ok(Acquired::Renew {
                        pending_writes: true,
                    });
                }
                // The dropped parallel acquisition can still publish. Leave its
                // owner operation unresolved so end pins the old identity.
                Err(TransError::LockTimeout) => {
                    held.serial = true;
                    return Ok(Acquired::Renew {
                        pending_writes: true,
                    });
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Reports whether the transaction was already aborted by a higher-priority
    /// transaction. Best-effort: a status read error is not treated as a wound,
    /// and a local pending status hides the wound of a peer, which
    /// [`Monitor::is_wounded`] finds with a backend read.
    async fn was_wounded(&self, id: &TxId) -> bool {
        matches!(
            self.mon.tx_status(id).await,
            // Before its commit write, the owner has not committed, so a blind
            // wound is a wound of this identity too.
            Ok(TxCommitStatus::Aborted | TxCommitStatus::Wounded | TxCommitStatus::BlindWounded)
        )
    }
}

fn admission(held: &TxLocks) -> &LockAdmission {
    held.admission
        .as_ref()
        .expect("a pass starts with a lock admission")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_renewal_keeps_the_acquisition_mode() {
        for serial in [false, true] {
            let mut locks = TxLocks {
                admission: None,
                directories: DirectoryLocks::default(),
                waited_for_holder: false,
                may_hold_locks: false,
                full_leaf: None,
                serial,
                backoff: RetrySchedule::default().backoff(),
            };
            locks.renew();
            assert_eq!(locks.is_serial(), serial);
        }
    }
}
