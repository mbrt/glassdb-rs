//! Bounded waits for lock holders (ADR-024), and wound-wait between a
//! requester and the holders.

use std::ops::Deref;
use std::sync::{Mutex, OnceLock};

use glassdb_concurr::Backoff;
use glassdb_data::TxId;
use glassdb_storage::transaction::TxCommitStatus;

use crate::error::TransError;
use crate::monitor::{Monitor, TxFinalStatus};
use crate::tlocker::{WaitMark, WaitReporter};

/// Result of applying wound-wait to one live holder.
pub(crate) enum Reclaim {
    Wounded,
    Wait,
}

/// Waits for lock holders in bounded steps, so that the waiter reads the held
/// object again between two steps (ADR-024). A holder can leave the object
/// before this instance learns its final status, for example when GC deletes
/// its transaction record first.
///
/// This wait has no priority. [`HolderWait::of`] gives the wait of a
/// requester, which can also wound.
pub(crate) struct HolderWait<'a> {
    monitor: &'a Monitor,
    // The CAS closures that wait give a shared borrow to each future that
    // they return, so the backoff needs interior mutability.
    backoff: Mutex<Backoff>,
    // The last holder that left an object during this wait, with its number
    // of exits. An exit before the next step still ends that step, and each
    // exit ends at most one step.
    exits: Mutex<Option<(TxId, usize)>>,
    // Set only by `RequesterWait::reporting`.
    report: Option<(&'a WaitReporter, TxId)>,
    mark: OnceLock<WaitMark>,
}

impl Monitor {
    /// Starts a bounded wait for lock holders (ADR-024).
    pub(crate) fn holder_wait(&self) -> HolderWait<'_> {
        HolderWait {
            monitor: self,
            backoff: Mutex::new(self.holder_poll().backoff()),
            exits: Mutex::new(None),
            report: None,
            mark: OnceLock::new(),
        }
    }
}

impl<'a> HolderWait<'a> {
    /// The wait of `requester`, which applies its priority to the holders.
    pub(crate) fn of(self, requester: &TxId) -> RequesterWait<'a> {
        RequesterWait {
            wait: self,
            requester: *requester,
        }
    }

    /// Waits for the final status of `holder` for at most the next delay of
    /// the backoff. Returns `None` when the holder has no final status yet:
    /// the caller then reads the object again at a fresh barrier. The step ends
    /// early when a local holder leaves an object before its final status, as
    /// the worker of a split does. The backoff starts again after a final
    /// status and after an early end.
    ///
    /// A committed holder that is not written back yet is not a wait for a
    /// lock holder. So the wait of a lock request that did not report yet
    /// reads the status first, and reports only for a pending holder. A
    /// caller that already found the holder pending uses
    /// [`RequesterWait::pending`], which does not read the status again.
    pub(crate) async fn final_status(
        &self,
        holder: &TxId,
    ) -> Result<Option<TxFinalStatus>, TransError> {
        if self.report.is_some()
            && self.mark.get().is_none()
            && self.monitor.tx_status(holder).await? == TxCommitStatus::Pending
        {
            self.start_report();
        }
        self.step(holder).await
    }

    /// Reports that the lock request waits for a lock holder, if this is the
    /// wait of a lock request.
    fn start_report(&self) {
        if let Some((waits, requester)) = self.report {
            self.mark.get_or_init(|| waits.mark(&requester));
        }
    }

    async fn step(&self, holder: &TxId) -> Result<Option<TxFinalStatus>, TransError> {
        let delay = self.backoff.lock().unwrap().next_delay();
        let seen = match *self.exits.lock().unwrap() {
            Some((last, exits)) if last == *holder => exits,
            _ => 0,
        };
        let status = tokio::select! {
            // A final status answers more than an exit.
            biased;
            status = self.monitor.await_tx_final(holder) => Some(status?),
            exits = self.monitor.await_holder_exit(holder, seen) => {
                *self.exits.lock().unwrap() = Some((*holder, exits));
                None
            }
            _ = glassdb_concurr::rt::sleep(delay) => return Ok(None),
        };
        *self.backoff.lock().unwrap() = self.monitor.holder_poll().backoff();
        Ok(status)
    }
}

/// The wait of one requester for lock holders. It wounds a pending holder
/// that the requester has priority over, and waits for the others.
pub(crate) struct RequesterWait<'a> {
    wait: HolderWait<'a>,
    requester: TxId,
}

impl<'a> RequesterWait<'a> {
    /// Reports to `waits` that the lock request of the requester waits for a
    /// lock holder (ADR-125), from its first wait for a pending holder until
    /// this wait is dropped.
    pub(crate) fn reporting(mut self, waits: &'a WaitReporter) -> Self {
        self.wait.report = Some((waits, self.requester));
        self
    }

    /// Wounds one pending holder if the requester has priority over it. It
    /// does not wait.
    pub(crate) async fn wound(&self, holder: &TxId) -> Result<Reclaim, TransError> {
        if !self.requester.older(holder) {
            return Ok(Reclaim::Wait);
        }
        let status = self.wait.monitor.preempt_tx(holder).await?;
        tracing::debug!(
            target: "glassdb::lock",
            tx = %self.requester,
            %holder,
            ?status,
            "wounded holder"
        );
        if status == TxFinalStatus::Aborted {
            Ok(Reclaim::Wounded)
        } else {
            Ok(Reclaim::Wait)
        }
    }

    /// Resolves a conflicting holder according to transaction priority: it
    /// wounds the holder, or waits for at most one step for it. Returns `None`
    /// when the holder has no final status after the step: the caller then
    /// reads the object again.
    pub(crate) async fn resolve(&self, holder: &TxId) -> Result<Option<TxFinalStatus>, TransError> {
        match self.wait.monitor.tx_status(holder).await? {
            TxCommitStatus::Committed => Ok(Some(TxFinalStatus::Committed)),
            // The caller removes the holder with a CAS on the current object, so
            // a blind wound holds no committed effect there.
            TxCommitStatus::Aborted | TxCommitStatus::Wounded | TxCommitStatus::BlindWounded => {
                Ok(Some(TxFinalStatus::Aborted))
            }
            TxCommitStatus::Pending => match self.wound(holder).await? {
                Reclaim::Wounded => Ok(Some(TxFinalStatus::Aborted)),
                Reclaim::Wait => self.pending(holder).await,
            },
        }
    }

    /// Waits for at most one step for a holder that the caller found pending,
    /// as [`HolderWait::final_status`] does, without a status read.
    pub(crate) async fn pending(&self, holder: &TxId) -> Result<Option<TxFinalStatus>, TransError> {
        self.wait.start_report();
        self.wait.step(holder).await
    }
}

impl<'a> Deref for RequesterWait<'a> {
    type Target = HolderWait<'a>;

    fn deref(&self) -> &HolderWait<'a> {
        &self.wait
    }
}

#[cfg(test)]
mod tests;
