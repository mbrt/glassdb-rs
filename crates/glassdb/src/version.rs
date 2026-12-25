//! Immutable database identity, coordination limits, and transaction timing.

use std::time::Duration;

use glassdb_backend::Backend;
use glassdb_concurr::{RetrySchedule, rt};
use glassdb_data::{DatabaseId, ID_BYTES};
use glassdb_proto as pb;
use glassdb_storage::NodeSizePolicy;
use glassdb_trans::{Engine, ProtocolTiming};
use prost::Message;

use crate::error::Error;

const DB_VERSION: &str = "v6";
const DB_META_PATH: &str = "glassdb";
/// The in-place retries of the metadata setup of an open.
const SETUP_UNAVAILABLE_RETRIES: usize = 5;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct DatabaseMetadata {
    pub(crate) id: DatabaseId,
    pub(crate) timing: ProtocolTiming,
    node_max_bytes: usize,
    split_headroom_bytes: usize,
}

impl DatabaseMetadata {
    /// Combines stored hard limits with local split and merge thresholds.
    pub(crate) fn node_size_policy(&self, local: NodeSizePolicy) -> Result<NodeSizePolicy, Error> {
        let policy = NodeSizePolicy::builder()
            .leaf_max_entries(local.leaf_max_entries())
            .node_soft_max_bytes(local.node_soft_max_bytes())
            .index_max_children(local.index_max_children())
            .leaf_min_entries(local.leaf_min_entries())
            .index_min_children(local.index_min_children())
            .node_max_bytes(self.node_max_bytes)
            .split_headroom_bytes(self.split_headroom_bytes)
            .build()
            .map_err(|error| Error::with_source("invalid database coordination limits", error))?;
        validate_limits(policy)
            .map_err(|error| Error::with_source("invalid database coordination limits", error))?;
        Ok(policy)
    }
}

/// Verifies the database metadata exists with the expected version, creating it
/// if missing. Races against concurrent creators are resolved by re-checking.
///
/// The open reads the metadata first and accepts what is stored, so a retry is
/// safe also after a write of an earlier attempt landed. So an outage is
/// retried in place with `retry`, and a persistent outage of any step is
/// [`Error::Unavailable`].
pub(crate) async fn check_or_create_db_meta(
    b: &impl Backend,
    name: &str,
    policy: NodeSizePolicy,
    timing: ProtocolTiming,
    retry: RetrySchedule,
) -> Result<DatabaseMetadata, Error> {
    let mut backoff = retry.backoff();
    let mut retries = 0;
    loop {
        match setup_db_meta(b, name, policy, timing).await {
            Err(Error::Unavailable(_)) if retries < SETUP_UNAVAILABLE_RETRIES => {
                retries += 1;
                rt::sleep(backoff.next_delay()).await;
            }
            result => return result,
        }
    }
}

/// Makes one attempt of [`check_or_create_db_meta`].
async fn setup_db_meta(
    b: &impl Backend,
    name: &str,
    policy: NodeSizePolicy,
    timing: ProtocolTiming,
) -> Result<DatabaseMetadata, Error> {
    match check_db_version(b, name).await {
        Ok(metadata) => return Ok(metadata),
        Err(Error::NotFound) => {}
        Err(e) => return Err(e),
    }
    validate_limits(policy)?;
    validate_timing(timing)?;
    Engine::prepare_permanent_collection(b, name)
        .await
        .map_err(Error::from_read)?;
    let proposed = DatabaseMetadata {
        id: DatabaseId::new_random(),
        timing,
        node_max_bytes: policy.node_max_bytes(),
        split_headroom_bytes: policy.split_headroom_bytes(),
    };
    match set_db_metadata(b, name, &proposed).await {
        Ok(()) => Ok(proposed),
        Err(Error::Precondition) => {
            // We raced against another instance; re-check the metadata.
            check_db_version(b, name).await
        }
        Err(Error::Unavailable(msg)) => {
            Err(Error::Unavailable(format!("creating db metadata: {msg}")))
        }
        Err(Error::Backend { msg, source }) => Err(Error::Backend {
            msg: format!("creating db metadata: {msg}"),
            source,
        }),
        Err(e) => Err(Error::with_source("creating db metadata", e)),
    }
}

async fn check_db_version(b: &impl Backend, name: &str) -> Result<DatabaseMetadata, Error> {
    let p = format!("{name}/{DB_META_PATH}");
    let reply = b.read(&p).await.map_err(|e| Error::from_read(e.into()))?;
    let meta = pb::DatabaseMetadata::decode(reply.contents.as_slice())
        .map_err(|e| Error::with_source("decoding db metadata", e))?;
    if meta.version != DB_VERSION {
        return Err(Error::internal(format!(
            "got db version {:?}, expected {DB_VERSION:?}",
            meta.version
        )));
    }
    let database_id = DatabaseId::try_from(meta.database_id.as_slice()).map_err(|_| {
        Error::internal(format!(
            "database metadata ID must contain exactly {ID_BYTES} bytes"
        ))
    })?;
    let pending_timeout = required_duration(meta.pending_timeout_nanos, "pending_timeout_nanos")?;
    let max_clock_skew = required_duration(meta.max_clock_skew_nanos, "max_clock_skew_nanos")?;
    if pending_timeout < Duration::from_nanos(2) {
        return Err(Error::internal(
            "database pending timeout must be at least two nanoseconds",
        ));
    }
    let metadata = DatabaseMetadata {
        id: database_id,
        timing: ProtocolTiming::new(pending_timeout, max_clock_skew),
        node_max_bytes: required_size(meta.node_max_bytes, "node_max_bytes")?,
        split_headroom_bytes: required_size(meta.split_headroom_bytes, "split_headroom_bytes")?,
    };
    metadata.node_size_policy(NodeSizePolicy::default())?;
    Ok(metadata)
}

async fn set_db_metadata(
    b: &impl Backend,
    name: &str,
    metadata: &DatabaseMetadata,
) -> Result<(), Error> {
    let p = format!("{name}/{DB_META_PATH}");
    let body = pb::DatabaseMetadata {
        version: DB_VERSION.to_string(),
        database_id: metadata.id.as_bytes().to_vec(),
        node_max_bytes: Some(metadata.node_max_bytes as u64),
        split_headroom_bytes: Some(metadata.split_headroom_bytes as u64),
        pending_timeout_nanos: Some(duration_nanos(metadata.timing.pending_timeout())?),
        max_clock_skew_nanos: Some(duration_nanos(metadata.timing.max_clock_skew())?),
    }
    .encode_to_vec();
    b.write_if_not_exists(&p, body)
        .await
        .map_err(|e| Error::from_read(e.into()))?;
    Ok(())
}

fn required_size(value: Option<u64>, field: &str) -> Result<usize, Error> {
    let value =
        value.ok_or_else(|| Error::internal(format!("database metadata missing {field}")))?;
    usize::try_from(value)
        .map_err(|_| Error::internal(format!("database metadata {field} exceeds platform size")))
}

fn required_duration(value: Option<u64>, field: &str) -> Result<Duration, Error> {
    value
        .map(Duration::from_nanos)
        .ok_or_else(|| Error::internal(format!("database metadata missing {field}")))
}

fn validate_limits(policy: NodeSizePolicy) -> Result<(), Error> {
    if !policy.key_fits(b"") {
        return Err(Error::InvalidInput(
            "coordination limits cannot admit even an empty key".into(),
        ));
    }
    Ok(())
}

fn validate_timing(timing: ProtocolTiming) -> Result<(), Error> {
    if timing.pending_timeout() < Duration::from_nanos(2) {
        return Err(Error::InvalidInput(
            "pending timeout must be at least two nanoseconds".into(),
        ));
    }
    duration_nanos(timing.pending_timeout())?;
    duration_nanos(timing.max_clock_skew())?;
    Ok(())
}

fn duration_nanos(duration: Duration) -> Result<u64, Error> {
    u64::try_from(duration.as_nanos()).map_err(|_| {
        Error::InvalidInput("protocol duration exceeds unsigned 64-bit nanoseconds".into())
    })
}

#[cfg(test)]
mod tests;
