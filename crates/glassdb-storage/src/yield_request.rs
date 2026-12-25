//! Typed persistence for the yield requests of a collection (ADR-110).

use std::sync::Arc;
use std::time::Duration;

use glassdb_concurr::rt::WallTime;
use glassdb_data::{CollectionAddress, ObjectPath};
use glassdb_proto as pb;
use prost::Message;

use crate::cached_store::{CachedStore, CasResult, Codec, NoParts, Observation, TypedCachedStore};
use crate::error::StorageError;
use crate::timeline::Requirement;

/// The request of one database instance that the other instances yield the
/// leaves of a collection to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct YieldRequest {
    /// A random token of the database instance.
    pub instance: u64,
    /// When the instance wrote the request.
    pub requested_at: WallTime,
    /// The time between two coordinator rounds of one leaf that the instance
    /// asks for.
    pub gap: Duration,
}

impl YieldRequest {
    /// How long a request lasts after the instance wrote it.
    pub const LIFETIME: Duration = Duration::from_secs(5);

    /// Returns how long the request still lasts, or zero when it expired.
    ///
    /// The clock of the other instance can be wrong. The result is then wrong
    /// too, but it is never longer than [`Self::LIFETIME`]. A request from a
    /// clock ahead of this one starts to expire only when this clock reaches
    /// its time.
    pub fn time_left(&self) -> Duration {
        Self::LIFETIME.saturating_sub(self.requested_at.likely_age())
    }
}

/// The yield requests of one collection, at most one for each database
/// instance.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct YieldRequests {
    /// Sorted by instance, so that the encoding is canonical.
    requests: Vec<YieldRequest>,
}

impl YieldRequests {
    /// Returns the requests, sorted by instance.
    pub fn requests(&self) -> &[YieldRequest] {
        &self.requests
    }

    /// Returns these requests with `request` in place of the earlier request
    /// of its instance, and without the requests that expired.
    pub fn with(&self, request: YieldRequest) -> Self {
        let mut requests: Vec<YieldRequest> = self
            .requests
            .iter()
            .filter(|old| old.instance != request.instance && !old.time_left().is_zero())
            .copied()
            .collect();
        let at = requests.partition_point(|old| old.instance < request.instance);
        requests.insert(at, request);
        Self { requests }
    }

    fn encode(&self) -> Vec<u8> {
        pb::YieldRequests {
            requests: self
                .requests
                .iter()
                .map(|request| pb::YieldRequest {
                    instance: request.instance,
                    requested_at_unix_nanos: request.requested_at.unix_nanos(),
                    gap_micros: u64::try_from(request.gap.as_micros()).unwrap_or(u64::MAX),
                })
                .collect(),
        }
        .encode_to_vec()
    }

    fn decode(body: &[u8]) -> Result<Self, StorageError> {
        let raw = pb::YieldRequests::decode(body)
            .map_err(|e| StorageError::with_source("unmarshalling yield requests", e))?;
        let mut requests = raw
            .requests
            .into_iter()
            .map(|request| YieldRequest {
                instance: request.instance,
                requested_at: WallTime::from_unix_nanos(request.requested_at_unix_nanos),
                gap: Duration::from_micros(request.gap_micros),
            })
            .collect::<Vec<_>>();
        requests.sort_by_key(|request| request.instance);
        requests.dedup_by_key(|request| request.instance);
        Ok(Self { requests })
    }
}

impl Codec for YieldRequests {
    type Value = YieldRequests;
    type Parts = NoParts;

    fn decode(_path: &ObjectPath, body: &[u8]) -> Result<Self::Value, StorageError> {
        YieldRequests::decode(body)
    }

    fn encode(_path: &ObjectPath, value: &Self::Value) -> Result<Vec<u8>, StorageError> {
        Ok(value.encode())
    }

    fn size(value: &Self::Value) -> usize {
        std::mem::size_of::<Self::Value>()
            + value.requests.len() * std::mem::size_of::<YieldRequest>()
    }

    fn accepts(path: &ObjectPath) -> bool {
        matches!(path, ObjectPath::YieldRequests { .. })
    }

    fn name() -> &'static str {
        "yield requests"
    }
}

/// Reads and conditionally writes the yield requests of collections.
#[derive(Clone)]
pub struct YieldRequestStore {
    requests: TypedCachedStore<YieldRequests>,
}

impl YieldRequestStore {
    /// Creates a yield-request store over `objects`.
    pub fn new(objects: CachedStore) -> Self {
        Self {
            requests: objects.typed(),
        }
    }

    /// Reads the current yield requests of `collection`.
    pub async fn read(
        &self,
        collection: &CollectionAddress,
    ) -> Result<Observation<YieldRequests>, StorageError> {
        // Barrier: fresh state (any instance can create or change the object
        // after this instance read it, so a cached state proves nothing).
        let requirement = Requirement::after(self.requests.currentness_barrier());
        let path = ObjectPath::YieldRequests {
            collection: collection.clone(),
        };
        self.requests.read(path, requirement).await
    }

    /// Deletes the yield requests of `collection`, and returns whether they
    /// existed. A drop of the collection reclaims them with its nodes.
    pub async fn delete(&self, collection: &CollectionAddress) -> Result<bool, StorageError> {
        loop {
            let observed = self.read(collection).await?;
            if observed.is_absent() {
                return Ok(false);
            }
            match self.requests.delete(&observed).await {
                Ok(_) => return Ok(true),
                // Another writer changed the object after this instance read
                // it, so read it again.
                Err(StorageError::Precondition) => {}
                Err(error) => return Err(error),
            }
        }
    }

    /// Replaces the observed requests with `requests`, and returns whether
    /// the write landed. It creates the object if it was absent.
    pub async fn write(
        &self,
        expected: &Observation<YieldRequests>,
        requests: YieldRequests,
    ) -> Result<bool, StorageError> {
        let requests = Arc::new(requests);
        let result = if expected.is_absent() {
            let key = expected.path().clone();
            self.requests.create(key, Some(expected), requests).await
        } else {
            self.requests.replace(expected, requests).await
        };
        match result {
            Ok(CasResult::Applied(_)) => Ok(true),
            Ok(CasResult::Rejected) | Err(StorageError::NotFound) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use glassdb_backend::memory::MemoryBackend;
    use glassdb_concurr::rt;

    use super::*;
    use crate::Timeline;

    fn store() -> YieldRequestStore {
        let objects = CachedStore::new(
            Arc::new(MemoryBackend::new()),
            1 << 20,
            Timeline::new(),
            None,
        );
        YieldRequestStore::new(objects)
    }

    fn collection() -> CollectionAddress {
        CollectionAddress::root("db")
    }

    fn request(instance: u64) -> YieldRequest {
        YieldRequest {
            instance,
            requested_at: WallTime::now(),
            gap: Duration::from_micros(1500),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_replaces_the_one_of_its_instance_and_drops_expired_ones() {
        let first = [request(3), request(1)];
        let requests = YieldRequests::default().with(first[0]).with(first[1]);
        assert_eq!(requests.requests(), [first[1], first[0]]);

        rt::sleep(YieldRequest::LIFETIME / 2).await;
        let second = request(2);
        let requests = requests.with(second);
        assert_eq!(requests.requests(), [first[1], second, first[0]]);

        rt::sleep(YieldRequest::LIFETIME / 2).await;
        let renewed = request(3);
        let requests = requests.with(renewed);
        assert_eq!(requests.requests(), [second, renewed]);
    }

    // A read of a request from a clock far ahead of this one must not make the
    // instance yield for longer than any other request.
    #[tokio::test(start_paused = true)]
    async fn a_request_from_the_future_has_at_most_one_lifetime_left() {
        let ahead = YieldRequest {
            requested_at: WallTime::from_now(Duration::from_secs(3600)),
            ..request(1)
        };
        assert_eq!(ahead.time_left(), YieldRequest::LIFETIME);
    }

    #[test]
    fn requests_round_trip() {
        let requests = YieldRequests::default()
            .with(request(7))
            .with(request(u64::MAX));
        assert_eq!(YieldRequests::decode(&requests.encode()).unwrap(), requests);
    }

    #[tokio::test]
    async fn a_write_lands_only_on_the_observed_state() {
        let store = store();
        let absent = store.read(&collection()).await.unwrap();
        assert!(absent.is_absent());
        let one = YieldRequests::default().with(request(1));
        assert!(store.write(&absent, one.clone()).await.unwrap());
        // A write from the stale absence loses.
        assert!(!store.write(&absent, one.clone()).await.unwrap());

        let current = store.read(&collection()).await.unwrap();
        assert_eq!(current.value().map(|v| (**v).clone()), Some(one.clone()));
        let two = one.with(request(2));
        assert!(store.write(&current, two.clone()).await.unwrap());
        // A write from the replaced state loses.
        assert!(!store.write(&current, one).await.unwrap());

        let current = store.read(&collection()).await.unwrap();
        assert_eq!(current.value().map(|v| (**v).clone()), Some(two));

        assert!(store.delete(&collection()).await.unwrap());
        assert!(!store.delete(&collection()).await.unwrap());
        let gone = store.read(&collection()).await.unwrap();
        assert!(gone.is_absent());
    }
}
