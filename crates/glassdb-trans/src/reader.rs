//! The transactional read path (ADR-017/020).
//!
//! A key's value does not live in a per-key object. It lives inline in the
//! leaf, or in the transaction record of the key's writer. Reading a key
//! therefore resolves its leaf entry to an *effective writer* — delegated to
//! the [`KeyResolver`], the shared home for that coordination step — and then
//! materializes the value from that writer's decoded transaction record through
//! the [`Monitor`].

use std::sync::Arc;

use glassdb_concurr::{RetrySchedule, rt};
use glassdb_data::{CollectionAddress, LogicalKey, TxId};
use glassdb_storage::transaction::TxCommitStatus;
use glassdb_storage::{Requirement, StorageError, Timeline};

use crate::access::{ReadEvidence, ScanEvidence, ScanMutation, ScanRange};
use crate::collection_catalog::CollectionCatalog;
use crate::collections::DirectorySnapshot;
use crate::error::{TransError, trans_to_storage};
use crate::key_resolver::{KeyResolver, ScanResult};
use crate::key_state_resolver::PendingHolders;
use crate::key_state_resolver::ResolvedValue;
use crate::snapshot::SnapshotReads;

const READ_UNAVAILABLE_RETRIES: usize = 5;

/// Reads the keys of one execution of a transaction body. The reader is fixed
/// for the execution: the first execution of a stale view call reads at the
/// floor of the view (ADR-103), and a body replay gets another reader.
///
/// An execution can read a snapshot (ADR-133). An object that the snapshot does
/// not have comes from the ordinary reads, so that one execution shows each
/// object that the next snapshot needs.
#[derive(Clone)]
pub struct BodyReader {
    reader: Reader,
    catalog: CollectionCatalog,
    snapshot: Option<Arc<SnapshotReads>>,
}

impl BodyReader {
    pub(crate) fn new(
        resolver: KeyResolver,
        catalog: CollectionCatalog,
        timeline: Timeline,
        retry: RetrySchedule,
    ) -> Self {
        Self {
            reader: Reader::new(resolver, timeline, retry),
            catalog,
            snapshot: None,
        }
    }

    /// Returns this reader for an execution that reads `snapshot`, if there is
    /// one.
    pub(crate) fn on_snapshot(mut self, snapshot: Option<Arc<SnapshotReads>>) -> Self {
        self.snapshot = snapshot;
        self
    }

    /// Reads one logical key from any usable cached state. The transaction
    /// validates the read later.
    pub async fn read(&self, key: &LogicalKey) -> Result<BodyRead, StorageError> {
        if let Some(snapshot) = &self.snapshot
            && let Some(value) = snapshot.value(key).await?
        {
            return Ok(BodyRead {
                value,
                evidence: None,
            });
        }
        let (value, evidence) = self.reader.read(key).await?.into_parts();
        Ok(BodyRead {
            value: value.map(|read| read.value),
            evidence: Some(evidence),
        })
    }

    /// Scans one logical key range and returns its validation evidence.
    pub async fn scan(
        &self,
        collection: &CollectionAddress,
        range: &ScanRange,
        overlay: &[ScanMutation],
    ) -> Result<ScanResult, StorageError> {
        // Only a read-only transaction reads a snapshot, so it has no overlay.
        if let Some(snapshot) = &self.snapshot
            && let Some(keys) = snapshot.scan(collection, range).await?
        {
            return Ok(ScanResult::new(ScanEvidence::new(keys, Vec::new(), None)));
        }
        match self
            .reader
            .resolver
            .scan_keys(collection, range, overlay, None, None)
            .await
        {
            // Barrier: fresh state (a missing route can be a cached absence).
            // Only a bounded absence reports a dropped collection.
            Err(StorageError::StaleCollection) => {
                let fresh = Requirement::after(self.reader.timeline.currentness_barrier());
                self.reader
                    .resolver
                    .scan_keys_at(
                        collection,
                        range,
                        overlay,
                        None,
                        None,
                        PendingHolders::Skip,
                        fresh,
                    )
                    .await
            }
            result => result,
        }
    }

    /// Loads the direct-child directory of `parent` for a body of the
    /// transaction identity `own`.
    pub async fn directory(
        &self,
        parent: &CollectionAddress,
        own: &TxId,
    ) -> Result<DirectorySnapshot, TransError> {
        if let Some(snapshot) = &self.snapshot
            && let Some(directory) = snapshot.directory(parent).await?
        {
            return Ok(directory);
        }
        self.catalog.snapshot(parent, own).await
    }
}

/// What a transaction body reads for one key.
#[derive(Debug, Clone)]
pub struct BodyRead {
    /// The value, or `None` when the key is absent or deleted.
    pub value: Option<Arc<[u8]>>,
    /// The evidence for the validation. A read on a snapshot has none, because
    /// it needs no validation.
    pub evidence: Option<ReadEvidence>,
}

/// The result of reading a key: the raw value and its writer. The writer is the
/// *effective writer* the read resolved through, which optimistic validation
/// checks at commit.
#[derive(Debug, Clone)]
pub struct ReadValue {
    pub value: Arc<[u8]>,
    pub writer: TxId,
}

/// The value of a logical key and its validation evidence.
#[derive(Debug, Clone)]
pub struct ReadOutcome {
    /// The resolved value, or `None` when the key is absent or deleted.
    pub value: Option<ReadValue>,
    evidence: ReadEvidence,
}

impl ReadOutcome {
    /// Creates a read outcome carrying opaque validation evidence.
    pub fn new(value: Option<ReadValue>, evidence: ReadEvidence) -> Self {
        Self { value, evidence }
    }

    /// Consumes the outcome into its value and validation evidence.
    pub fn into_parts(self) -> (Option<ReadValue>, ReadEvidence) {
        (self.value, self.evidence)
    }
}

/// Reads values by resolving a key's leaf entry to its effective committed
/// writer (via the [`KeyResolver`]) and materializing the value from that writer's
/// transaction record.
#[derive(Clone)]
pub struct Reader {
    resolver: KeyResolver,
    timeline: Timeline,
    retry: RetrySchedule,
}

impl Reader {
    /// Creates a point reader with retry backoff for transient failures.
    pub fn new(resolver: KeyResolver, timeline: Timeline, retry: RetrySchedule) -> Self {
        Reader {
            resolver,
            timeline,
            retry,
        }
    }

    /// Reads `key` from any usable cached state, returning `None` when the key
    /// is absent or deleted. The transaction validates the read later.
    ///
    /// A read is idempotent, so a transient in-doubt (`Unavailable`) outcome is
    /// retried in place with exponential backoff up to five times.
    /// A persistent outage surfaces the last `Unavailable` error for the caller
    /// to classify; the caller cancels by
    /// dropping the future at any `.await` (e.g. via `tokio::time::timeout`).
    pub async fn read(&self, key: &LogicalKey) -> Result<ReadOutcome, StorageError> {
        let mut backoff = self.retry.backoff();
        // Proof: later validation. `resolve_value` proves a missing route.
        for _ in 0..READ_UNAVAILABLE_RETRIES {
            match self.resolve_value(key, Requirement::ANY).await {
                Err(StorageError::Unavailable(_)) => rt::sleep(backoff.next_delay()).await,
                other => return other,
            }
        }
        // Final attempt: surface whatever it returns, including a persistent
        // `Unavailable` that the caller maps to `Error::Unavailable`.
        self.resolve_value(key, Requirement::ANY).await
    }

    /// Resolves `key` to its effective writer (via the [`KeyResolver`]), then
    /// materializes the value from that writer's transaction record.
    async fn resolve_value(
        &self,
        key: &LogicalKey,
        requirement: glassdb_storage::Requirement,
    ) -> Result<ReadOutcome, StorageError> {
        let mut requirement = requirement;
        // The last writer whose record GC deleted after the leaf named it.
        let mut reclaimed = None;
        let mut missing_retried = false;
        loop {
            let (resolved, leaf) = match self.resolver.resolve_key(key, requirement).await {
                Ok(resolved) => resolved,
                Err(crate::error::TransError::ValidateRetry(fresh)) => {
                    requirement = requirement.stricter(fresh);
                    rt::yield_now().await;
                    continue;
                }
                // Barrier: fresh state (a missing route can be a cached
                // absence). Only a bounded absence reports a dropped
                // collection.
                Err(crate::error::TransError::Storage(StorageError::StaleCollection))
                    if !missing_retried =>
                {
                    missing_retried = true;
                    requirement = requirement
                        .stricter(Requirement::after(self.timeline.currentness_barrier()));
                    continue;
                }
                Err(error) => return Err(trans_to_storage(error)),
            };
            let leaf = leaf.observation;
            let Some(writer) = resolved.writer else {
                return Ok(ReadOutcome::new(None, ReadEvidence::new(None, leaf)));
            };
            debug_assert_ne!(
                Some(writer),
                reclaimed,
                "a leaf load after the record of the writer was deleted names it again"
            );
            let last_writer = Some(writer);
            // An inline value or tombstone in the leaf is the writer's own
            // authoritative evidence, so the transaction record adds nothing
            // (ADR-051).
            match resolved.value {
                ResolvedValue::Inline(value) => {
                    return Ok(ReadOutcome::new(
                        Some(ReadValue { value, writer }),
                        ReadEvidence::new(last_writer, leaf),
                    ));
                }
                ResolvedValue::Tombstone => {
                    return Ok(ReadOutcome::new(None, ReadEvidence::new(last_writer, leaf)));
                }
                ResolvedValue::External | ResolvedValue::Unresolved => {}
            }
            // Barrier: after the proving read (the leaf that names the
            // writer). A cached status can be older than the commit that the
            // leaf shows.
            let current = Requirement::after(self.timeline.currentness_barrier());
            let cv = match self.resolver.committed_value(key, &writer, current).await {
                Ok(value) => value,
                Err(crate::error::TransError::ValidateRetry(fresh)) => {
                    requirement = requirement.stricter(fresh);
                    rt::yield_now().await;
                    continue;
                }
                Err(error) => return Err(trans_to_storage(error)),
            };
            if cv.status != TxCommitStatus::Committed {
                // The resolver names only a committed writer: the current
                // writer of the entry, or a holder whose status it read as
                // committed. So another status means that GC deleted the
                // record after the leaf load, and the monitor reads an empty
                // record path. GC deletes the record of a committed writer
                // only after no leaf names it, and a node state never repeats
                // (ADR-105). So a leaf load after this status read names a
                // newer writer. The read must not report no value here:
                // validation compares only the writer, so it would accept the
                // read.
                reclaimed = Some(writer);
                // Barrier: after the proving read (the status read that shows
                // the record deleted).
                requirement = Requirement::after(self.timeline.currentness_barrier());
                rt::yield_now().await;
                continue;
            }
            if cv.value.not_written {
                // The writer committed but wrote no value for this key: a genuine
                // absence, independent of freshness.
                return Ok(ReadOutcome::new(None, ReadEvidence::new(last_writer, leaf)));
            }
            let value = (!cv.value.deleted).then_some(ReadValue {
                value: cv.value.value,
                writer,
            });
            return Ok(ReadOutcome::new(
                value,
                ReadEvidence::new(last_writer, leaf),
            ));
        }
    }
}

#[cfg(test)]
mod tests;
