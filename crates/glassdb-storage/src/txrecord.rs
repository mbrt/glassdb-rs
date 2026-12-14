//! The unified transaction record for a transaction identity.
//! (ADR-019/035).
//!
//! Values live *only* in this record. While **pending** it is small (lease +
//! recovery manifest); a single CAS flips it to **committed**, attaching the full
//! value map — the commit point. **Aborted** is the wound/self-abort final status.
//! Unlike v1, the status and timestamp are authoritative in the *body* (there
//! are no tags), and the timestamp doubles as the lease while pending (ADR-021).
//!
//! The in-memory representation reuses [`TxRecord`] (id, status, timestamp, the
//! value map as `writes`, and the recovery manifest as `locks`); this module is
//! the public body facade over the canonical transaction-record codec.

use crate::error::StorageError;
use glassdb_data::LogicalKey;

use crate::transaction::{TxCommitStatus, TxRecord, TxRecordCodec, TxWrite};

/// Encodes a transaction record to its canonical protobuf body (the CAS unit).
///
/// The timestamp must be set: it is the commit time once committed and the lease
/// anchor while pending (ADR-021), so it is never defaulted from a hidden clock
/// here — the engine sets it explicitly to keep encoding deterministic.
pub fn encode(record: &TxRecord) -> Result<Vec<u8>, StorageError> {
    record
        .timestamp
        .ok_or_else(|| StorageError::other("transaction record has no timestamp/lease"))?;
    TxRecordCodec::encode(record)
}

/// Decodes a transaction record from its protobuf body. The status and timestamp
/// are read from the body, not tags (ADR-019).
pub fn decode(
    db_prefix: &str,
    id: &glassdb_data::TxId,
    buf: &[u8],
) -> Result<TxRecord, StorageError> {
    TxRecordCodec::decode(db_prefix, id, buf)
}

/// Decodes only the transaction status without requiring relocation context.
pub fn status(buf: &[u8]) -> Result<TxCommitStatus, StorageError> {
    TxRecordCodec::decode_status(buf)
}

/// Returns the write the transaction recorded for `key`, or `None`
/// if it wrote nothing there. This is how a reader materializes a key's value
/// from the committed writer's record.
pub fn find_write<'a>(record: &'a TxRecord, key: &LogicalKey) -> Option<&'a TxWrite> {
    record.writes.iter().find(|write| &write.key == key)
}

#[cfg(test)]
mod tests;
