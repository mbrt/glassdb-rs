//! The transaction identities of structural work: topology participants and
//! structural workers (ADR-059, ADR-106, ADR-117).

use glassdb_data::TxId;
use glassdb_storage::transaction::TxLock;

use crate::error::TransError;
use crate::monitor::{Monitor, OwnerOperation, TxRecoveryManifest};

/// A transaction identity of structural work, under its owner operation. While
/// the operation is open, a wound of the identity stays pinned.
///
/// [`Self::end`] gives the identity its final status. A drop without it only
/// leaves the operation unresolved: the identity stays pending, and its lease
/// expires only after this database instance stops.
#[must_use = "a structural identity needs an end"]
pub(super) struct StructuralIdentity {
    mon: Monitor,
    operation: OwnerOperation,
}

impl StructuralIdentity {
    /// Opens the owner operation of `id`, before its work publishes `id`
    /// anywhere.
    pub(super) fn open(mon: &Monitor, id: &TxId) -> Result<Self, TransError> {
        Ok(Self {
            mon: mon.clone(),
            operation: mon.begin_owner_operation(id)?,
        })
    }

    /// Persists the record of `id`, which lists the claims `locks`, and then
    /// opens its owner operation. An identity that cannot start gets its final
    /// status at once.
    pub(super) async fn persist_and_open(
        mon: &Monitor,
        id: &TxId,
        locks: Vec<TxLock>,
    ) -> Result<Self, TransError> {
        let opened = match persist(mon, id, locks).await {
            Ok(()) => Self::open(mon, id),
            Err(error) => Err(error),
        };
        if opened.is_err() {
            finalize(mon, id).await;
        }
        opened
    }

    /// Persists the record of the identity, which lists the claims `locks`
    /// before the work makes them (ADR-117).
    pub(super) async fn persist(&self, locks: Vec<TxLock>) -> Result<(), TransError> {
        persist(&self.mon, self.id(), locks).await
    }

    pub(super) fn id(&self) -> &TxId {
        self.operation.id()
    }

    /// Settles the owner operation after the work of the identity ended with
    /// `result`, and gives the identity its final status. If a CAS that adds a
    /// holder of the identity can still land, the identity is aborted as
    /// pinned, so that GC keeps its record (ADR-106, ADR-117).
    pub(super) async fn end<T>(self, result: &Result<T, TransError>) {
        let Self { mon, operation } = self;
        let id = *operation.id();
        let may_land = result.as_ref().is_err_and(TransError::write_may_land);
        operation.settle(may_land);
        if may_land {
            abort(&mon, &id).await;
        } else {
            finalize(&mon, &id).await;
        }
    }

    // Fixture: lets a test choose the final status of the identity.
    /// Settles the owner operation without a final status.
    #[cfg(test)]
    pub(super) fn complete(self) {
        self.operation.complete();
    }
}

async fn persist(mon: &Monitor, id: &TxId, locks: Vec<TxLock>) -> Result<(), TransError> {
    let recovery = TxRecoveryManifest {
        locks,
        ..TxRecoveryManifest::default()
    };
    mon.begin_persisted_tx(id, recovery).await
}

/// Gives the record of `id` its final status with its claims, so that GC
/// releases them before it deletes the record, and recovery does not treat `id`
/// as work in flight. This acknowledges a wound from a peer (ADR-059). If the
/// final write fails, it hands `id` to the owner abort, as a transaction does.
async fn finalize(mon: &Monitor, id: &TxId) {
    let Err(error) = mon.finish_persisted_tx(id).await else {
        return;
    };
    tracing::debug!(
        target: "glassdb::restructurer",
        identity = %id,
        error = %error,
        "finalizing structural identity failed"
    );
    abort(mon, id).await;
}

async fn abort(mon: &Monitor, id: &TxId) {
    if let Err(error) = mon.abort_owned_tx(id).await {
        tracing::debug!(
            target: "glassdb::restructurer",
            identity = %id,
            error = %error,
            "aborting structural identity failed"
        );
    }
}
