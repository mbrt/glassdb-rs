//! The causally coordinated decoded object cache (ADR-036, ADR-043).
//!
//! One database-local cached object store sits between the [`Backend`] and every
//! typed storage abstraction. All typed stores share this single byte-bounded
//! cache, keyed by physical object path; each supplies its own encoding, decoding,
//! and decoded-size accounting through a [`Codec`]. A path has exactly one
//! decoded type, so reading it back through a different typed store is an
//! internal error.
//!
//! A freshness requirement states local currentness, not a durable guarantee.
//! Each cache entry is `Present` (a decoded value, its [`Revision`], and a
//! current-after [`SequencePoint`]), `Absent` (a current-after watermark,
//! no revision), or in doubt (no entry: no usable discoverable knowledge). Each
//! successful read returns an [`Observation`]
//! that references monotonic currentness evidence shared with the current cache
//! entry; the observation stays usable even after that entry is evicted or
//! invalidated, because invalidation changes what a *new* read may use but does
//! not revoke the historical fact that the observed state was current after its
//! watermark.
//!
//! Reads take a [`Requirement`]: `ANY` accepts any usable cached entry and reads
//! the backend on a miss; `after(barrier)` requires evidence that reaches a
//! captured currentness barrier. Older evidence needs a backend check. Same-path
//! backend calls are serialized, and the store allocates an invocation point
//! immediately before dispatch. Reconciliation happens before the path lane is
//! released and before the operation becomes ready.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};

use crate::cache_stats::{CacheMetrics, CacheStats};
use crate::disk_cache::PersistentCache;
use crate::error::StorageError;
use crate::stale_view::{FloorPoint, ViewFloors};
pub use crate::timeline::Requirement;
use crate::timeline::{SequencePoint, Timeline};
use glassdb_backend::{self as backend, Backend, BackendError};
use glassdb_concurr::map_all_bounded;
use glassdb_data::{ObjectPath, PathError};

mod converge;
mod cut;
mod earlier;
mod entry;
mod evidence;
mod latest;
mod mutation;
mod path_lane;
mod persistent_bridge;

pub(crate) use converge::Sequenced;
pub use converge::{CasRetries, Converged, Decision, Fenced};
pub use cut::{CutPart, CutSearch, CutTarget};
use evidence::Evidence;
pub use evidence::{CasReceipt, CasResult, Observation, ObservationCheck, Revision};

use earlier::EarlierStates;
use entry::{DecodedCache, EvictionSink};
use latest::{FetchResult, LatestStates, PresentSeed};
use mutation::{MutationOutcome, MutationRound};
use path_lane::{FlightOutcome, PathCoordinator, PathState, ReadAdmission};
use persistent_bridge::PersistentBridge;

/// A physical object address carried in both its semantic and backend forms.
///
/// Storage constructs keys from typed paths. Raw strings enter only through
/// backend listings, where they are parsed once before reaching typed stores.
/// A key formats its backend form on first use, so that a cache hit formats
/// nothing. Two keys are equal when their paths are equal, because one path
/// has one backend form.
#[derive(Debug, Clone)]
pub(crate) struct ObjectKey {
    object: ObjectPath,
    encoded: OnceLock<Arc<str>>,
}

impl ObjectKey {
    /// Parses one object name returned by a backend listing.
    pub(crate) fn parse(encoded: impl Into<Arc<str>>) -> Result<Self, PathError> {
        let encoded = encoded.into();
        let object = ObjectPath::try_from(encoded.as_ref())?;
        Ok(Self {
            object,
            encoded: OnceLock::from(encoded),
        })
    }

    /// Returns the classified physical object path.
    pub(crate) fn object_path(&self) -> &ObjectPath {
        &self.object
    }

    /// Returns the exact canonical name used at backend boundaries.
    pub(crate) fn as_str(&self) -> &str {
        self.encoded()
    }

    fn encoded(&self) -> &Arc<str> {
        self.encoded
            .get_or_init(|| Arc::from(self.object.to_string()))
    }
}

impl PartialEq for ObjectKey {
    fn eq(&self, other: &Self) -> bool {
        self.object == other.object
    }
}

impl Eq for ObjectKey {}

impl Hash for ObjectKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.object.hash(state);
    }
}

/// A key hashes and compares as its path, so that the decoded cache can find
/// the entry of a key from its path.
impl Borrow<ObjectPath> for ObjectKey {
    fn borrow(&self) -> &ObjectPath {
        &self.object
    }
}

impl From<ObjectPath> for ObjectKey {
    fn from(object: ObjectPath) -> Self {
        Self {
            object,
            encoded: OnceLock::new(),
        }
    }
}

impl From<&ObjectPath> for ObjectKey {
    fn from(object: &ObjectPath) -> Self {
        Self::from(object.clone())
    }
}

impl From<&ObjectKey> for ObjectKey {
    fn from(key: &ObjectKey) -> Self {
        key.clone()
    }
}

// Cached-store protocol tests intentionally exercise arbitrary opaque keys.
// Production callers have no raw-string conversion and must use ObjectPath.
// Each string gets its own path, so that two strings are two keys.
#[cfg(test)]
impl From<&str> for ObjectKey {
    fn from(encoded: &str) -> Self {
        let hex: String = encoded.bytes().map(|byte| format!("{byte:02x}")).collect();
        Self {
            object: ObjectPath::DatabaseMetadata {
                db_prefix: glassdb_data::DbPrefix::try_from(format!("test{hex}")).unwrap(),
            },
            encoded: OnceLock::from(Arc::from(encoded)),
        }
    }
}

#[cfg(test)]
impl From<&String> for ObjectKey {
    fn from(encoded: &String) -> Self {
        Self::from(encoded.as_str())
    }
}

/// The parts of a value that a stale view cuts with intervals of their own,
/// such as the keys of a leaf (ADR-115). The value of a part never comes back
/// after it changes.
pub(crate) trait ValueParts<V> {
    /// Returns, for each part slot of `new`, the slot of the part of `old`
    /// that has the same value, or `None`. So `new` carries the starts of
    /// these parts from `old`. A value with no parts returns no slot.
    fn same_parts(old: &V, new: &V) -> Vec<Option<usize>>;
}

/// The parts of a value that has none.
pub(crate) struct NoParts;

impl<V> ValueParts<V> for NoParts {
    fn same_parts(_old: &V, _new: &V) -> Vec<Option<usize>> {
        Vec::new()
    }
}

/// Encoding, decoding, and decoded-size accounting for one physical object type.
///
/// Each typed store supplies its own codec; the cache holds the decoded value
/// so an object is decoded once per changed revision rather than once per hit.
pub(crate) trait Codec: Send + Sync + 'static {
    /// The decoded, immutable value cached for this object type.
    type Value: Send + Sync + 'static;

    /// The parts of the decoded value.
    type Parts: ValueParts<Self::Value>;

    /// Decodes an object body into its cached value.
    fn decode(path: &ObjectPath, bytes: &[u8]) -> Result<Self::Value, StorageError>;

    /// Encodes a cached value back into its object body (the CAS unit).
    fn encode(path: &ObjectPath, value: &Self::Value) -> Result<Vec<u8>, StorageError>;

    /// Estimates the decoded value's in-memory size in bytes, governing
    /// eviction.
    fn size(value: &Self::Value) -> usize;

    /// Reports whether `path` names an object handled by this codec.
    fn accepts(path: &ObjectPath) -> bool;

    /// Describes this physical object type in diagnostics.
    fn name() -> &'static str;
}

/// The decoded object cache over a [`Backend`] (ADR-036). Reads and mutations of
/// every physical object class go through this boundary; listing is an uncached
/// pass-through. A clone is one shared `Arc`, so every typed store holds its own
/// handle onto the one shared cache, and the handles of concurrent transactions
/// share only one reference count.
#[derive(Clone)]
pub struct CachedStore {
    inner: Arc<Inner>,
}

/// The parts of a [`CachedStore`] that all its handles share.
struct Inner {
    backend: Arc<dyn Backend>,
    latest: LatestStates,
    earlier: EarlierStates,
    timeline: Timeline,
    coordinator: PathCoordinator,
    metrics: Arc<CacheMetrics>,
    persistent: PersistentBridge,
}

impl CachedStore {
    /// Creates a cached store over `backend`, sharing the single byte-bounded
    /// cache sized by `max_size`, ordering evidence on `timeline`, and optionally
    /// using an already-open persistent encoded-body tier. When that tier is
    /// present, `timeline` must start after the sequence point returned with
    /// the same opened cache.
    pub fn new(
        backend: Arc<dyn Backend>,
        max_size: usize,
        timeline: Timeline,
        persistent: Option<PersistentCache>,
    ) -> Self {
        let coordinator = PathCoordinator::new();
        let persistent = PersistentBridge::new(persistent, coordinator.clone());
        let metrics = persistent
            .metrics()
            .unwrap_or_else(|| Arc::new(CacheMetrics::new()));
        let sink = persistent
            .is_configured()
            .then(|| Arc::new(persistent.clone()) as Arc<dyn EvictionSink>);
        let cache = DecodedCache::new(max_size, sink);
        let earlier = EarlierStates::new(cache.clone(), ViewFloors::default());
        CachedStore {
            inner: Arc::new(Inner {
                backend,
                latest: LatestStates::new(cache, earlier.clone(), timeline.clone()),
                earlier,
                timeline,
                coordinator,
                metrics,
                persistent,
            }),
        }
    }

    /// The floors of the live stale views over this cache. The cache keeps
    /// earlier states while one of them can use them (ADR-103).
    pub fn view_floors(&self) -> ViewFloors {
        self.inner.earlier.view_floors()
    }

    /// Starts a cut search on the timeline of this cache (ADR-097).
    fn cut_search(&self) -> CutSearch {
        CutSearch::new(self.inner.timeline.clone())
    }

    /// Returns cache activity since the previous sample.
    pub fn cache_stats_and_reset(&self) -> CacheStats {
        self.inner.metrics.snapshot_and_reset()
    }

    /// Drains and syncs the persistent cache, when configured. Before the
    /// drain, it queues the newer watermarks of the states that L1 still has.
    pub async fn shutdown(&self) {
        if self.inner.persistent.is_configured() {
            let states = self.inner.latest.present_states();
            self.inner.persistent.persist_watermarks(
                states
                    .iter()
                    .map(|(path, revision, evidence)| (path.as_str(), revision, evidence)),
            );
        }
        self.inner.persistent.shutdown().await;
    }

    pub(crate) fn typed<C: Codec>(&self) -> TypedCachedStore<C> {
        TypedCachedStore {
            store: self.clone(),
            codec: PhantomData,
        }
    }

    /// Reads the object at `path`, serving a cached entry that satisfies `req`
    /// or checking through the backend otherwise. Returns an [`Observation`],
    /// whose `value()` is `None` for an object that does not exist. A new read
    /// never returns a positively known-obsolete value from in-doubt state.
    async fn read<C: Codec>(
        &self,
        key: ObjectKey,
        req: Requirement,
    ) -> Result<Observation<C::Value>, StorageError> {
        if let Some(obs) = self.try_hit::<C>(&key, req)? {
            self.inner.metrics.l1_hit();
            return Ok(obs);
        }
        self.inner.metrics.l1_miss();
        let fetched = self.fetch::<C>(&key, req, None).await?;
        self.inner.latest.to_observation::<C>(key, fetched)
    }

    /// Returns the cached observation for `path` without contacting the backend,
    /// or `None` when it is not cached. A committed/aborted record is immutable,
    /// so its cached copy is authoritative indefinitely; callers use this to
    /// serve terminal objects without a currentness-check round-trip.
    fn peek<C: Codec>(
        &self,
        key: &ObjectKey,
    ) -> Result<Option<Observation<C::Value>>, StorageError> {
        self.try_hit::<C>(key, Requirement::ANY)
    }

    /// Checks whether a previously returned observation is current under `req`.
    /// Succeeds locally when the observation's watermark already satisfies the
    /// bound (even if that state is no longer the current cache entry); otherwise
    /// uses the observation's revision in a conditional backend read (or an
    /// ordinary read for an absence, which has no revision).
    async fn check_current<C: Codec>(
        &self,
        obs: &Observation<C::Value>,
        req: Requirement,
    ) -> Result<ObservationCheck<C::Value>, StorageError> {
        if req.is_satisfied_by(obs.evidence.get()) {
            return Ok(ObservationCheck::Current);
        }
        let key = obs.key.clone();
        if let Some(current) = self.try_hit::<C>(&key, req)? {
            if current.revision == obs.revision {
                obs.evidence.advance(current.current_after());
                return Ok(ObservationCheck::Current);
            }
            return Ok(ObservationCheck::Changed(current));
        }
        let fetched = self.fetch::<C>(&key, req, Some(obs)).await?;
        let current = self.inner.latest.to_observation::<C>(key, fetched)?;
        if same_observed_state(obs, &current) {
            let merged = obs.current_after().max(current.current_after());
            obs.evidence.advance(merged);
            current.evidence.advance(merged);
            Ok(ObservationCheck::Current)
        } else {
            Ok(ObservationCheck::Changed(current))
        }
    }

    /// Creates the object only if absent. On success publishes the value; on a
    /// rejection (it already exists) invalidates the cached absence and reports
    /// [`CasResult::Rejected`]; an in-doubt outcome makes path knowledge
    /// in doubt and surfaces `Unavailable`.
    async fn create<C: Codec>(
        &self,
        key: ObjectKey,
        expected_absence: Option<&Observation<C::Value>>,
        value: Arc<C::Value>,
    ) -> Result<CasResult<C::Value>, StorageError> {
        let bytes = C::encode(key.object_path(), &value)?;
        let size = C::size(&value);
        let path = key.encoded().clone();
        let expected = self.inner.latest.expected_absent(expected_absence);
        let permit = self.inner.coordinator.acquire(&path).await;
        let round = MutationRound::new(
            self.inner.latest.clone(),
            self.inner.persistent.clone(),
            key.clone(),
            expected,
            permit,
        );
        let invoked = self.next_invocation();
        let outcome = match self.inner.backend.write_if_not_exists(&path, bytes).await {
            Ok(revision) => MutationOutcome::applied(revision, Some(invoked)),
            Err(BackendError::Precondition) => MutationOutcome::rejected(),
            Err(error) => MutationOutcome::failed(error),
        };
        let applied = round.finish(outcome, |revision| {
            self.inner.latest.install_mutation::<C>(
                key,
                value,
                size,
                Revision::from_backend(revision),
                invoked,
            )
        })?;
        Ok(applied.map_or(CasResult::Rejected, |installed| {
            CasResult::Applied(CasReceipt {
                expected_revision: None,
                installed,
                invoked,
            })
        }))
    }

    /// Conditionally replaces the exact state identified by `expected` with
    /// `value`. Success confirms the expected revision at the transition and
    /// returns a receipt of the installed state. It does not prove that
    /// the expected state was current throughout the interval since its read.
    async fn replace<C: Codec>(
        &self,
        value: Arc<C::Value>,
        expected: &Observation<C::Value>,
    ) -> Result<CasResult<C::Value>, StorageError> {
        let bytes = C::encode(expected.path(), &value)?;
        let size = C::size(&value);
        let key = expected.key.clone();
        let path = key.encoded().clone();
        let expected_revision = expected
            .revision
            .clone()
            .ok_or_else(|| StorageError::other("replace requires a present observation"))?;
        let expected_state = self
            .inner
            .latest
            .expected_present(expected_revision.clone(), expected);
        let permit = self.inner.coordinator.acquire(&path).await;
        let round = MutationRound::new(
            self.inner.latest.clone(),
            self.inner.persistent.clone(),
            key.clone(),
            expected_state,
            permit,
        );
        let invoked = self.next_invocation();
        let outcome = match self
            .inner
            .backend
            .write_if(&path, bytes, expected_revision.backend())
            .await
        {
            Ok(installed) => MutationOutcome::applied(Some(installed), Some(invoked)),
            Err(BackendError::NotFound) => MutationOutcome::applied(None, None),
            Err(BackendError::Precondition) => MutationOutcome::rejected(),
            Err(error) => MutationOutcome::failed(error),
        };
        let completed = round.finish(outcome, |installed| match installed {
            Some(installed) => CasResult::Applied(CasReceipt {
                expected_revision: Some(expected_revision),
                installed: self.inner.latest.install_mutation::<C>(
                    key,
                    value,
                    size,
                    Revision::from_backend(installed),
                    invoked,
                ),
                invoked,
            }),
            None => {
                self.inner
                    .latest
                    .install_absent_observation::<C::Value>(key, invoked);
                CasResult::Rejected
            }
        })?;
        Ok(completed.unwrap_or(CasResult::Rejected))
    }

    /// Deletes the exact present observation and returns the installed absence.
    /// A missing object is successful convergence; a rejection invalidates the
    /// expected revision if still cached, while an in-doubt outcome makes all
    /// path knowledge in doubt.
    async fn delete<C: Codec>(
        &self,
        expected: &Observation<C::Value>,
    ) -> Result<Observation<C::Value>, StorageError> {
        let revision = expected
            .revision
            .clone()
            .ok_or_else(|| StorageError::other("delete requires a present observation"))?;
        let key = expected.key.clone();
        let path = key.encoded().clone();
        let expected_state = self
            .inner
            .latest
            .expected_present(revision.clone(), expected);
        let permit = self.inner.coordinator.acquire(&path).await;
        let round = MutationRound::new(
            self.inner.latest.clone(),
            self.inner.persistent.clone(),
            key.clone(),
            expected_state,
            permit,
        );
        let invoked = self.next_invocation();
        let outcome = match self
            .inner
            .backend
            .delete_if(&path, revision.backend())
            .await
        {
            Ok(()) => MutationOutcome::applied((), Some(invoked)),
            Err(BackendError::NotFound) => MutationOutcome::applied((), None),
            Err(BackendError::Precondition) => MutationOutcome::rejected(),
            Err(error) => MutationOutcome::failed(error),
        };
        round
            .finish(outcome, |()| {
                self.inner
                    .latest
                    .install_absent_observation::<C::Value>(key, invoked)
            })?
            .ok_or(StorageError::Precondition)
    }

    /// Lists one page of object paths.
    pub async fn list(
        &self,
        prefix: &str,
        cursor: Option<&backend::ListCursor>,
        limit: backend::ListLimit,
    ) -> Result<backend::ListPage, StorageError> {
        // A wrong prefix is a GlassDB bug, not a backend failure (ADR-108).
        if !backend::implementation::is_valid_list_prefix(prefix) {
            return Err(StorageError::other(format!(
                "list prefix must be empty or end in '/': {prefix:?}"
            )));
        }
        let _invoked = self.next_invocation();
        Ok(self.inner.backend.list(prefix, cursor, limit).await?)
    }

    /// Allocates a unique invocation point, ordered before the backend
    /// call it precedes.
    fn next_invocation(&self) -> SequencePoint {
        self.inner.timeline.now()
    }

    /// Serves a cached entry that already satisfies `req`, or `None` when the
    /// path is missing or the entry is too stale for the bound.
    fn try_hit<C: Codec>(
        &self,
        key: &ObjectKey,
        req: Requirement,
    ) -> Result<Option<Observation<C::Value>>, StorageError> {
        let observed = self.inner.latest.peek::<C>(key, req)?;
        if observed.as_ref().is_some_and(Observation::exists)
            && self.inner.persistent.is_configured()
        {
            let state = self.inner.coordinator.state(key.encoded());
            self.inner
                .persistent
                .record_present_hit(key.encoded(), &state);
        }
        Ok(observed)
    }

    /// Fetches from the backend, coalescing with an in-flight check of the same
    /// path when that check's invocation satisfies `req`.
    async fn fetch<C: Codec>(
        &self,
        key: &ObjectKey,
        req: Requirement,
        fallback: Option<&Observation<C::Value>>,
    ) -> Result<FetchResult, StorageError> {
        loop {
            match self.inner.coordinator.admit_read(key.encoded(), req).await {
                ReadAdmission::Join(flight) => match flight.wait().await {
                    FlightOutcome::Success(fetched) => return Ok(fetched),
                    FlightOutcome::Error(error) => return Err(error),
                    FlightOutcome::Cancelled => {}
                },
                ReadAdmission::Lead(permit) => {
                    if let Some(observed) = fallback
                        && req.is_satisfied_by(observed.current_after())
                    {
                        return Ok(self.inner.latest.result_from_observation(observed));
                    }
                    if let Some(observed) = self.try_hit::<C>(key, req)? {
                        return Ok(self.inner.latest.result_from_observation(&observed));
                    }
                    let state = permit.state().clone();
                    let mut seed = self.inner.latest.present_seed::<C>(key, fallback)?;
                    if seed.is_none()
                        && let Some(persistent_seed) = self
                            .inner
                            .persistent
                            .load::<C>(&self.inner.latest, key, &state)
                            .await
                    {
                        if req == Requirement::ANY {
                            return Ok(self.inner.latest.result_from_seed(persistent_seed));
                        }
                        seed = Some(persistent_seed);
                    }
                    let invoked = self.next_invocation();
                    let leader = permit.lead_read(invoked);
                    let result = self.do_fetch::<C>(key, invoked, seed, &state).await;
                    leader.complete(match &result {
                        Ok(fetched) => FlightOutcome::Success(fetched.clone()),
                        Err(error) => FlightOutcome::Error(error.clone()),
                    });
                    return result;
                }
            }
        }
    }

    /// Runs one backend read for a path: a revision-conditional check when
    /// a present revision is known, else an ordinary read.
    async fn do_fetch<C: Codec>(
        &self,
        key: &ObjectKey,
        invoked: SequencePoint,
        seed: Option<PresentSeed>,
        state: &Arc<PathState>,
    ) -> Result<FetchResult, StorageError> {
        match seed {
            Some(seed) => match self
                .inner
                .backend
                .read_if_modified(key.as_str(), seed.revision().backend())
                .await
            {
                Ok(reply) => {
                    self.publish_present::<C>(key, reply.contents, reply.revision, invoked, state)
                }
                Err(BackendError::Precondition) => {
                    Ok(self.publish_unchanged::<C>(key, seed, invoked))
                }
                Err(BackendError::NotFound) => Ok(self.publish_absent(key, invoked, state)),
                Err(e) => Err(e.into()),
            },
            None => match self.inner.backend.read(key.as_str()).await {
                Ok(reply) => {
                    self.publish_present::<C>(key, reply.contents, reply.revision, invoked, state)
                }
                Err(BackendError::NotFound) => Ok(self.publish_absent(key, invoked, state)),
                Err(e) => Err(e.into()),
            },
        }
    }

    /// Decodes and publishes a freshly read body as a present entry.
    fn publish_present<C: Codec>(
        &self,
        key: &ObjectKey,
        bytes: Vec<u8>,
        revision: backend::Revision,
        invoked: SequencePoint,
        state: &Arc<PathState>,
    ) -> Result<FetchResult, StorageError> {
        let decoded = match C::decode(key.object_path(), &bytes) {
            Ok(decoded) => decoded,
            Err(error) => {
                let change = self.inner.persistent.begin_change(key.encoded(), state);
                self.inner.latest.invalidate(key);
                change.invalidate(key.encoded().clone());
                return Err(error);
            }
        };
        let size = C::size(&decoded);
        let value = Arc::new(decoded);
        let revision = Revision::from_backend(revision);
        let change = self.inner.persistent.begin_change(key.encoded(), state);
        let fetched =
            self.inner
                .latest
                .install_fetched::<C>(key, value, size, revision.clone(), invoked);
        if change.replace(
            key.encoded().clone(),
            &revision,
            bytes,
            fetched.to_persisted(invoked),
        ) {
            fetched.persisted_at(invoked);
        }
        Ok(fetched)
    }

    /// Handles a "not modified" response by reusing the body retained for the
    /// conditional request.
    fn publish_unchanged<C: Codec>(
        &self,
        path: &ObjectKey,
        seed: PresentSeed,
        invoked: SequencePoint,
    ) -> FetchResult {
        self.inner
            .latest
            .confirm_unchanged::<C>(path, seed, invoked)
    }

    /// Publishes a confirmed absence.
    fn publish_absent(
        &self,
        path: &ObjectKey,
        invoked: SequencePoint,
        state: &Arc<PathState>,
    ) -> FetchResult {
        let change = self.inner.persistent.begin_change(path.encoded(), state);
        let fetched = self.inner.latest.install_absent_result(path, invoked);
        change.invalidate(path.encoded().clone());
        fetched
    }
}

/// A typed facade over the shared decoded cache.
pub(crate) struct TypedCachedStore<C: Codec> {
    store: CachedStore,
    codec: PhantomData<fn() -> C>,
}

/// One typed backend listing page with every object path parsed at ingress.
pub(crate) struct TypedListPage {
    pub(crate) objects: Vec<ObjectKey>,
    pub(crate) next: Option<backend::ListCursor>,
}

impl<C: Codec> Clone for TypedCachedStore<C> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            codec: PhantomData,
        }
    }
}

impl<C: Codec> TypedCachedStore<C> {
    /// Captures a currentness barrier on the timeline of the shared cache.
    pub(crate) fn currentness_barrier(&self) -> crate::CurrentnessBarrier {
        self.store.inner.timeline.currentness_barrier()
    }

    fn check_path(key: &ObjectKey) -> Result<(), StorageError> {
        if C::accepts(key.object_path()) {
            Ok(())
        } else {
            Err(StorageError::other(format!(
                "path {:?} does not name a {} object",
                key.as_str(),
                C::name()
            )))
        }
    }

    /// Returns a cached observation without backend I/O.
    pub(crate) fn peek(
        &self,
        key: impl Into<ObjectKey>,
    ) -> Result<Option<Observation<C::Value>>, StorageError> {
        let key = key.into();
        Self::check_path(&key)?;
        self.store.peek::<C>(&key)
    }

    /// Reads the current state with the requested freshness requirement.
    pub(crate) async fn read(
        &self,
        key: impl Into<ObjectKey>,
        requirement: Requirement,
    ) -> Result<Observation<C::Value>, StorageError> {
        let key = key.into();
        Self::check_path(&key)?;
        self.store.read::<C>(key, requirement).await
    }

    /// Makes the decoded cache keep the states of `key` that newer states
    /// replace, while the floors of the live views can use them (ADR-103).
    pub(crate) fn keep_earlier_states(&self, key: impl Into<ObjectKey>) {
        self.store.inner.earlier.keep(&key.into());
    }

    /// Makes the decoded cache drop the earlier states of `key`, and keep no
    /// more of them until a view marks it again (ADR-103).
    pub(crate) fn drop_earlier_states(&self, key: impl Into<ObjectKey>) {
        self.store.inner.earlier.drop(&key.into());
    }

    /// Reads the state whose currentness interval covers `point`, for a call
    /// of a stale view (ADR-103). Reads the current state when the latest
    /// state started at or before `point`, or when no earlier state covers it.
    pub(crate) async fn read_at(
        &self,
        key: impl Into<ObjectKey>,
        requirement: Requirement,
        point: FloorPoint,
    ) -> Result<Observation<C::Value>, StorageError> {
        let key = key.into();
        Self::check_path(&key)?;
        if let Some(observed) = self
            .store
            .inner
            .earlier
            .state_at::<C>(&key, requirement, point)?
        {
            self.store.inner.metrics.l1_hit();
            return Ok(observed);
        }
        self.store.read::<C>(key, requirement).await
    }

    /// Lists one page of object paths belonging to this typed store.
    pub(crate) async fn list(
        &self,
        prefix: &str,
        cursor: Option<&backend::ListCursor>,
        limit: backend::ListLimit,
    ) -> Result<TypedListPage, StorageError> {
        let page = self.store.list(prefix, cursor, limit).await?;
        let mut objects = Vec::with_capacity(page.objects.len());
        for encoded in page.objects {
            let key = ObjectKey::parse(Arc::<str>::from(encoded))
                .map_err(|error| StorageError::with_source("parsing listed object path", error))?;
            Self::check_path(&key)?;
            objects.push(key);
        }
        Ok(TypedListPage {
            objects,
            next: page.next,
        })
    }

    /// Checks whether an exact retained observation is current under
    /// `requirement`.
    pub(crate) async fn check_current(
        &self,
        observed: &Observation<C::Value>,
        requirement: Requirement,
    ) -> Result<ObservationCheck<C::Value>, StorageError> {
        Self::check_path(&observed.key)?;
        self.store.check_current::<C>(observed, requirement).await
    }

    /// Checks retained observations against `requirement` with bounded work on
    /// distinct paths, reusing checks of the same exact state.
    pub(crate) async fn check_many_current(
        &self,
        observations: &[Observation<C::Value>],
        requirement: Requirement,
        parallelism: NonZeroUsize,
    ) -> Vec<Result<ObservationCheck<C::Value>, StorageError>>
    where
        C::Value: Clone,
    {
        let mut by_path = BTreeMap::<ObjectPath, Vec<usize>>::new();
        for (index, observation) in observations.iter().enumerate() {
            by_path
                .entry(observation.path().clone())
                .or_default()
                .push(index);
        }
        let mut groups = by_path.into_values().collect::<Vec<_>>();
        groups.sort_by_key(|group| group[0]);

        let path_results = map_all_bounded(groups, parallelism, |group| async move {
            let mut checked =
                Vec::<(usize, Result<ObservationCheck<C::Value>, StorageError>)>::new();
            let mut results = Vec::with_capacity(group.len());
            for index in group {
                let observation = &observations[index];
                if let Some((prior, result)) = checked
                    .iter()
                    .find(|(prior, _)| observation.same_state(&observations[*prior]))
                {
                    if matches!(result, Ok(ObservationCheck::Current)) {
                        // Equal states can share confirmed evidence. The
                        // requested bound is not itself evidence.
                        observation
                            .evidence
                            .advance(observations[*prior].current_after());
                    }
                    results.push((index, result.clone()));
                    continue;
                }

                let result = self.check_current(observation, requirement).await;
                results.push((index, result.clone()));
                checked.push((index, result));
            }
            results
        })
        .await;

        let mut results = std::iter::repeat_with(|| None)
            .take(observations.len())
            .collect::<Vec<_>>();
        for (index, result) in path_results.into_iter().flatten() {
            results[index] = Some(result);
        }
        results
            .into_iter()
            .map(|result| result.expect("every observation is checked"))
            .collect()
    }

    /// Starts a cut search on the timeline of the shared cache.
    pub(crate) fn cut_search(&self) -> CutSearch {
        self.store.cut_search()
    }

    /// Adds the states of `observations` to a cut search (ADR-097).
    pub(crate) fn add_to_cut(
        &self,
        search: &mut CutSearch,
        observations: &[Observation<C::Value>],
    ) -> Result<(), StorageError> {
        for observation in observations {
            Self::check_path(&observation.key)?;
        }
        search.add(observations);
        Ok(())
    }

    /// Adds the interval of the part of `observed` that `part` selects to a cut
    /// search, from every known state of its path and their carried starts
    /// (ADR-103, ADR-115). `part` returns the value of the part in a state and
    /// its slot in the [`ValueParts`] of the state, and it must select a
    /// value that never comes back after it changes. Without an interval of
    /// the part, the search uses the interval of `observed`.
    pub(crate) fn add_part_to_cut<S: PartialEq>(
        &self,
        search: &mut CutSearch,
        observed: &Observation<C::Value>,
        part: impl Fn(&C::Value) -> Option<(S, usize)>,
    ) -> Result<CutPart, StorageError> {
        Self::check_path(&observed.key)?;
        match self
            .store
            .inner
            .earlier
            .part_interval::<C, S>(observed, part)?
        {
            Some(interval) => {
                Ok(search.add_part(interval.start, interval.watermark, interval.cached_changed))
            }
            None => {
                search.add(std::slice::from_ref(observed));
                Ok(CutPart::of_state(observed))
            }
        }
    }

    /// Checks the states of `observations` that do not reach `target`, with
    /// bounded parallel work. Reports whether every state is still current,
    /// so that `target` is a cut point for them.
    pub(crate) async fn refresh_for_cut(
        &self,
        observations: &[Observation<C::Value>],
        target: &CutTarget,
        parallelism: NonZeroUsize,
    ) -> Result<bool, StorageError>
    where
        C::Value: Clone,
    {
        let lagging = observations
            .iter()
            .filter(|observation| !target.is_reached_by(observation))
            .cloned()
            .collect::<Vec<_>>();
        let checks = self
            .check_many_current(&lagging, Requirement::after(target.barrier()), parallelism)
            .await;
        for check in checks {
            if !matches!(check?, ObservationCheck::Current) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Creates a decoded object if it is absent.
    pub(crate) async fn create(
        &self,
        key: impl Into<ObjectKey>,
        expected_absence: Option<&Observation<C::Value>>,
        value: Arc<C::Value>,
    ) -> Result<CasResult<C::Value>, StorageError> {
        let key = key.into();
        Self::check_path(&key)?;
        if let Some(expected) = expected_absence
            && (!expected.is_absent() || expected.key != key)
        {
            return Err(StorageError::other(
                "create requires an absence observation for the same path",
            ));
        }
        self.store.create::<C>(key, expected_absence, value).await
    }

    /// Conditionally replaces the exact observed revision.
    pub(crate) async fn replace(
        &self,
        expected: &Observation<C::Value>,
        value: Arc<C::Value>,
    ) -> Result<CasResult<C::Value>, StorageError> {
        Self::check_path(&expected.key)?;
        if expected.revision().is_none() {
            return Err(StorageError::other(
                "replace requires a present observation",
            ));
        }
        self.store.replace::<C>(value, expected).await
    }

    /// Deletes an exact present observation and caches the resulting absence.
    pub(crate) async fn delete(
        &self,
        expected: &Observation<C::Value>,
    ) -> Result<Observation<C::Value>, StorageError> {
        Self::check_path(&expected.key)?;
        if expected.is_absent() {
            return Err(StorageError::other("delete requires a present observation"));
        }
        self.store.delete::<C>(expected).await
    }
}

fn same_observed_state<V>(left: &Observation<V>, right: &Observation<V>) -> bool {
    left.key == right.key && left.revision == right.revision
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use glassdb_backend::Backend;
    use glassdb_backend::memory::MemoryBackend;
    use glassdb_backend::middleware::{
        BackendOp, HookBackend, HookFuture, OpLog, RecordingBackend,
    };
    #[cfg(sim)]
    use glassdb_concurr::exec;
    use glassdb_data::DatabaseId;
    use tempfile::TempDir;
    use tokio::sync::Notify;

    use super::*;
    use crate::disk_cache::sim_media::{MediaFaultProfile, SimMedia};
    #[cfg(sim)]
    use crate::disk_cache::{EncodedBody, PathChanges};
    use crate::disk_cache::{PersistedEvidence, PersistentCacheConfig};
    use crate::stale_view::MonotonicFloor;
    use crate::timeline::{PartStarts, StalenessCutoff, TimeSource};

    // A trivial identity codec so the concurrency layer can be exercised in
    // isolation from any real object type.
    struct Bytes;

    impl Codec for Bytes {
        type Value = Vec<u8>;
        type Parts = NoParts;
        fn decode(_path: &ObjectPath, bytes: &[u8]) -> Result<Vec<u8>, StorageError> {
            Ok(bytes.to_vec())
        }
        fn encode(_path: &ObjectPath, value: &Vec<u8>) -> Result<Vec<u8>, StorageError> {
            Ok(value.clone())
        }
        fn size(value: &Vec<u8>) -> usize {
            value.len()
        }
        fn accepts(_: &ObjectPath) -> bool {
            true
        }
        fn name() -> &'static str {
            "bytes"
        }
    }

    // Models a provider such as S3 whose revision identifies contents rather
    // than a unique mutation. Recreating equivalent bytes deliberately reuses
    // the same token.
    #[derive(Default)]
    struct ContentRevisionBackend {
        objects: Mutex<HashMap<String, Vec<u8>>>,
    }

    impl ContentRevisionBackend {
        fn revision(value: &[u8]) -> backend::Revision {
            backend::Revision::new(format!("{value:?}"))
        }
    }

    #[async_trait::async_trait]
    impl Backend for ContentRevisionBackend {
        async fn read(&self, path: &str) -> Result<backend::ReadReply, BackendError> {
            let objects = self.objects.lock().unwrap();
            let contents = objects.get(path).cloned().ok_or(BackendError::NotFound)?;
            Ok(backend::ReadReply {
                revision: Self::revision(&contents),
                contents,
            })
        }

        async fn read_if_modified(
            &self,
            path: &str,
            expected: &backend::Revision,
        ) -> Result<backend::ReadReply, BackendError> {
            let reply = self.read(path).await?;
            if &reply.revision == expected {
                Err(BackendError::Precondition)
            } else {
                Ok(reply)
            }
        }

        async fn write_if(
            &self,
            path: &str,
            value: Vec<u8>,
            expected: &backend::Revision,
        ) -> Result<backend::Revision, BackendError> {
            let mut objects = self.objects.lock().unwrap();
            let current = objects.get_mut(path).ok_or(BackendError::NotFound)?;
            if &Self::revision(current) != expected {
                return Err(BackendError::Precondition);
            }
            *current = value;
            Ok(Self::revision(current))
        }

        async fn write_if_not_exists(
            &self,
            path: &str,
            value: Vec<u8>,
        ) -> Result<backend::Revision, BackendError> {
            let mut objects = self.objects.lock().unwrap();
            if objects.contains_key(path) {
                return Err(BackendError::Precondition);
            }
            let revision = Self::revision(&value);
            objects.insert(path.to_string(), value);
            Ok(revision)
        }

        async fn delete_if(
            &self,
            path: &str,
            expected: &backend::Revision,
        ) -> Result<(), BackendError> {
            let mut objects = self.objects.lock().unwrap();
            let current = objects.get(path).ok_or(BackendError::NotFound)?;
            if &Self::revision(current) != expected {
                return Err(BackendError::Precondition);
            }
            objects.remove(path);
            Ok(())
        }

        async fn list(
            &self,
            _prefix: &str,
            _cursor: Option<&backend::ListCursor>,
            _limit: backend::ListLimit,
        ) -> Result<backend::ListPage, BackendError> {
            Ok(backend::ListPage::default())
        }
    }

    // A second codec over a different decoded type, to prove a path used through
    // the wrong typed store is an internal error.
    struct Ints;

    impl Codec for Ints {
        type Value = u64;
        type Parts = NoParts;
        fn decode(_path: &ObjectPath, bytes: &[u8]) -> Result<u64, StorageError> {
            let arr: [u8; 8] = bytes
                .try_into()
                .map_err(|_| StorageError::other("bad int"))?;
            Ok(u64::from_le_bytes(arr))
        }
        fn encode(_path: &ObjectPath, value: &u64) -> Result<Vec<u8>, StorageError> {
            Ok(value.to_le_bytes().to_vec())
        }
        fn size(_: &u64) -> usize {
            8
        }
        fn accepts(_: &ObjectPath) -> bool {
            true
        }
        fn name() -> &'static str {
            "integers"
        }
    }

    fn v(bytes: &[u8]) -> Arc<Vec<u8>> {
        Arc::new(bytes.to_vec())
    }

    fn ready(result: Result<(), BackendError>) -> HookFuture {
        Box::pin(async move { result })
    }

    // A store over a recording memory backend, plus the op log for counting
    // backend traffic.
    fn bytes_store(backend: Arc<dyn Backend>) -> TypedCachedStore<Bytes> {
        CachedStore::new(backend, 1 << 20, Timeline::new(), None).typed()
    }

    fn store_rec() -> (TypedCachedStore<Bytes>, OpLog) {
        let rec = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
        let log = rec.log();
        let backend: Arc<dyn Backend> = rec;
        (bytes_store(backend), log)
    }

    // ADR-108: a wrong list prefix is a GlassDB bug, so it is the store's own
    // error and never reaches the backend.
    #[tokio::test]
    async fn a_wrong_list_prefix_is_an_internal_error() {
        let (store, log) = store_rec();
        assert!(matches!(
            store
                .list("p", None, backend::ListLimit::new(1).unwrap())
                .await,
            Err(StorageError::Other { .. })
        ));
        assert!(log.lock().unwrap().is_empty());
    }

    fn count(log: &OpLog, op: &str) -> usize {
        log.lock().unwrap().iter().filter(|r| r.op == op).count()
    }

    fn clear(log: &OpLog) {
        log.lock().unwrap().clear();
    }

    fn cache_id() -> DatabaseId {
        DatabaseId::from_bytes([7; 16])
    }

    async fn persistent_store(
        directory: &TempDir,
        backend: Arc<dyn Backend>,
    ) -> (CachedStore, Timeline) {
        let (store, timeline, _) = persistent_store_sized(directory, backend, 1 << 20).await;
        (store, timeline)
    }

    async fn persistent_store_sized(
        directory: &TempDir,
        backend: Arc<dyn Backend>,
        max_size: usize,
    ) -> (CachedStore, Timeline, PersistentCache) {
        let opened = PersistentCache::open_with_test_geometry(
            PersistentCacheConfig {
                directory: directory.path().to_path_buf(),
                capacity_bytes: 2 * 1024 * 1024,
                open_timeout: PersistentCacheConfig::DEFAULT_OPEN_TIMEOUT,
                shutdown_timeout: TEST_SHUTDOWN_TIMEOUT,
            },
            "db",
            cache_id(),
        )
        .await;
        let timeline = Timeline::starting_after(opened.last_sequence_point);
        let cache = opened.cache.clone();
        let store = CachedStore::new(backend, max_size, timeline.clone(), Some(opened.cache));
        (store, timeline, cache)
    }

    async fn simulated_persistent_store(
        directory: &TempDir,
        backend: Arc<dyn Backend>,
        media: SimMedia,
    ) -> (CachedStore, Timeline) {
        let opened = PersistentCache::open_with_sim_media(
            PersistentCacheConfig {
                directory: directory.path().to_path_buf(),
                capacity_bytes: 2 * 1024 * 1024,
                open_timeout: PersistentCacheConfig::DEFAULT_OPEN_TIMEOUT,
                shutdown_timeout: TEST_SHUTDOWN_TIMEOUT,
            },
            "db",
            cache_id(),
            media,
        )
        .await;
        let timeline = Timeline::starting_after(opened.last_sequence_point);
        let store = CachedStore::new(backend, 1 << 20, timeline.clone(), Some(opened.cache));
        (store, timeline)
    }

    #[cfg(sim)]
    mod sim_tests {
        use super::*;

        #[test]
        fn persistent_cache_runs_with_cached_store() {
            let directory = TempDir::new().unwrap();
            let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 0);
            exec::block_on(async move {
                let backend = Arc::new(MemoryBackend::new());
                backend
                    .write_if_not_exists("p", b"one".to_vec())
                    .await
                    .unwrap();
                let recorded = Arc::new(RecordingBackend::new(backend));
                let log = recorded.log();
                let erased: Arc<dyn Backend> = recorded;
                let (first, _) =
                    simulated_persistent_store(&directory, erased.clone(), media.clone()).await;
                let typed: TypedCachedStore<Bytes> = first.typed();
                let loaded = typed.read("p", Requirement::ANY).await.unwrap();
                let persisted = loaded.current_after();
                drop(typed);
                first.shutdown().await;
                drop(first);
                clear(&log);

                let (reopened, timeline) =
                    simulated_persistent_store(&directory, erased, media).await;
                assert!(timeline.now() > persisted);
                let typed: TypedCachedStore<Bytes> = reopened.typed();
                let restored = typed.read("p", Requirement::ANY).await.unwrap();
                assert_eq!(restored.value().unwrap().as_slice(), b"one");
                assert_eq!(restored.current_after(), persisted);
                assert!(log.lock().unwrap().is_empty());
                drop(typed);
                reopened.shutdown().await;
            });
        }

        #[test]
        fn media_failure_remains_a_cached_store_performance_failure() {
            let directory = TempDir::new().unwrap();
            let media = SimMedia::new(MediaFaultProfile::Selected, vec![255], 0);
            exec::block_on(async move {
                let backend = Arc::new(MemoryBackend::new());
                backend
                    .write_if_not_exists("p", b"one".to_vec())
                    .await
                    .unwrap();
                let erased: Arc<dyn Backend> = backend;
                let (store, _) = simulated_persistent_store(&directory, erased, media).await;
                assert!(!store.inner.persistent.is_enabled());

                let typed: TypedCachedStore<Bytes> = store.typed();
                let loaded = typed.read("p", Requirement::ANY).await.unwrap();
                assert_eq!(loaded.value().unwrap().as_slice(), b"one");
                drop(typed);
                store.shutdown().await;
            });
        }

        #[test]
        fn invalid_candidate_is_rejected_before_escape() {
            let directory = TempDir::new().unwrap();
            let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 0);
            exec::block_on(async move {
                let backend = Arc::new(MemoryBackend::new());
                backend
                    .write_if_not_exists("p", b"backend".to_vec())
                    .await
                    .unwrap();
                let recorded = Arc::new(RecordingBackend::new(backend));
                let log = recorded.log();
                let opened = PersistentCache::open_with_sim_media(
                    PersistentCacheConfig {
                        directory: directory.path().to_path_buf(),
                        capacity_bytes: 2 * 1024 * 1024,
                        open_timeout: PersistentCacheConfig::DEFAULT_OPEN_TIMEOUT,
                        shutdown_timeout: TEST_SHUTDOWN_TIMEOUT,
                    },
                    "db",
                    cache_id(),
                    media,
                )
                .await;
                let persistent = opened.cache;
                let change = persistent
                    .begin_change("p", Arc::new(PathChanges::default()))
                    .unwrap();
                persistent.replace(
                    Arc::from("p"),
                    EncodedBody {
                        revision: vec![0xff],
                        body: b"untrusted".to_vec(),
                        evidence: PersistedEvidence {
                            current_after: SequencePoint::from_raw(1),
                            start: None,
                            parts: PartStarts::default(),
                        },
                    },
                    change,
                );

                let erased: Arc<dyn Backend> = recorded;
                let store = CachedStore::new(
                    erased,
                    1 << 20,
                    Timeline::starting_after(opened.last_sequence_point),
                    Some(persistent),
                );
                let typed: TypedCachedStore<Bytes> = store.typed();
                let loaded = typed.read("p", Requirement::ANY).await.unwrap();
                assert_eq!(loaded.value().unwrap().as_slice(), b"backend");
                assert_eq!(count(&log, "read"), 1);
                assert_eq!(count(&log, "read_if_modified"), 0);
                assert!(store.cache_stats_and_reset().l2_errors >= 1);
                drop(typed);
                store.shutdown().await;
            });
        }
    }

    #[cfg(not(sim))]
    #[tokio::test]
    async fn slow_persistent_lookup_falls_back_to_one_backend_read() {
        let directory = TempDir::new().unwrap();
        let media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 0);
        let backend = Arc::new(MemoryBackend::new());
        backend
            .write_if_not_exists("p", b"one".to_vec())
            .await
            .unwrap();
        let recorded = Arc::new(RecordingBackend::new(backend));
        let log = recorded.log();
        let erased: Arc<dyn Backend> = recorded;

        let (first, _) =
            simulated_persistent_store(&directory, erased.clone(), media.clone()).await;
        let first_typed: TypedCachedStore<Bytes> = first.typed();
        first_typed.read("p", Requirement::ANY).await.unwrap();
        drop(first_typed);
        first.shutdown().await;
        drop(first);
        clear(&log);

        let (reopened, _) = simulated_persistent_store(&directory, erased, media.clone()).await;
        assert!(reopened.inner.persistent.is_enabled());
        let typed: TypedCachedStore<Bytes> = reopened.typed();
        let mut pause = media.pause_next_operation();
        let mut read = tokio::spawn({
            let typed = typed.clone();
            async move { typed.read("p", Requirement::ANY).await }
        });
        tokio::select! {
            () = pause.wait_until_entered() => {}
            result = &mut read => panic!("read completed before media pause: {result:?}"),
        }
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(6)).await;

        let loaded = read.await.unwrap().unwrap();
        assert_eq!(loaded.value().unwrap().as_slice(), b"one");
        assert_eq!(count(&log, "read"), 1);
        assert_eq!(count(&log, "read_if_modified"), 0);
        // A slow lookup does not turn the persistent cache off.
        assert!(reopened.inner.persistent.is_enabled());
        let stats = reopened.cache_stats_and_reset();
        assert_eq!(stats.l2_errors, 1, "cache stats: {stats:?}");

        pause.resume();
        drop(typed);
        reopened.shutdown().await;
    }

    async fn create_value(
        store: &TypedCachedStore<Bytes>,
        path: &str,
        value: Arc<Vec<u8>>,
    ) -> Observation<Vec<u8>> {
        store
            .create(path, None, value)
            .await
            .unwrap()
            .into_receipt()
            .unwrap()
            .into_installed()
    }

    async fn replace_value(
        store: &TypedCachedStore<Bytes>,
        expected: &Observation<Vec<u8>>,
        value: Arc<Vec<u8>>,
    ) -> Observation<Vec<u8>> {
        store
            .replace(expected, value)
            .await
            .unwrap()
            .into_receipt()
            .unwrap()
            .into_installed()
    }

    // Tests that reopen the directory must not depend on disk speed: a timed-out
    // shutdown drops the clean-shutdown record and keeps the lock until the
    // blocked I/O returns.
    const TEST_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3600);
    const OLD_VALUE: &[u8] = b"old";
    const PROPOSED_VALUE: &[u8] = b"proposed";
    const WINNER_VALUE: &[u8] = b"winner";

    struct ProtocolBackend {
        memory: Arc<MemoryBackend>,
        hook: Arc<HookBackend>,
        operations: OpLog,
        backend: Arc<dyn Backend>,
    }

    impl ProtocolBackend {
        fn new() -> Self {
            let memory = Arc::new(MemoryBackend::new());
            let inner: Arc<dyn Backend> = memory.clone();
            let hook = HookBackend::new(inner);
            // Record outside the hook so an injected error or a cancelled hook
            // still counts as one call across the CachedStore boundary.
            let hooked: Arc<dyn Backend> = hook.clone();
            let recording = Arc::new(RecordingBackend::new(hooked));
            let operations = recording.log();
            let backend: Arc<dyn Backend> = recording;
            Self {
                memory,
                hook,
                operations,
                backend,
            }
        }

        fn store(&self) -> TypedCachedStore<Bytes> {
            bytes_store(self.backend.clone())
        }

        fn clear_operations(&self) {
            clear(&self.operations);
        }

        fn assert_operations(&self, expected: &[&str], context: &str) {
            let operations = self.operations.lock().unwrap();
            let actual: Vec<_> = operations.iter().map(|operation| operation.op).collect();
            assert_eq!(actual, expected, "{context}: operations: {operations:?}");
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ExpectedValue {
        Absent,
        Old,
        Proposed,
        Winner,
    }

    impl ExpectedValue {
        fn bytes(self) -> Option<&'static [u8]> {
            match self {
                Self::Absent => None,
                Self::Old => Some(OLD_VALUE),
                Self::Proposed => Some(PROPOSED_VALUE),
                Self::Winner => Some(WINNER_VALUE),
            }
        }
    }

    fn assert_observation(observed: &Observation<Vec<u8>>, expected: ExpectedValue, context: &str) {
        assert_eq!(
            observed.value().map(|value| value.as_slice()),
            expected.bytes(),
            "{context}: value"
        );
    }

    #[derive(Clone, Copy, Debug)]
    enum MutationKind {
        Create,
        Replace,
        Delete,
    }

    impl MutationKind {
        fn operation(self) -> &'static str {
            match self {
                Self::Create => "write_if_not_exists",
                Self::Replace => "write_if",
                Self::Delete => "delete_if",
            }
        }

        fn matches(self, operation: &BackendOp<'_>) -> bool {
            matches!(
                (self, operation),
                (Self::Create, BackendOp::WriteIfNotExists { .. })
                    | (Self::Replace, BackendOp::WriteIf { .. })
                    | (Self::Delete, BackendOp::DeleteIf { .. })
            )
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum KnowledgeCase {
        Absent,
        Matching,
        Stale,
        Missing,
        KnownWinner,
    }

    #[derive(Clone, Copy, Debug)]
    enum CompletionCase {
        Natural,
        UnavailableAfterApply,
        DefinitiveBeforeApply,
        CancelledAfterApply,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ExpectedMutationResult {
        Applied,
        Rejected,
        Deleted,
        Precondition,
        Unavailable,
        Definitive,
        Cancelled,
    }

    #[derive(Debug)]
    struct MutationResult {
        kind: ExpectedMutationResult,
        observation: Option<Observation<Vec<u8>>>,
    }

    async fn invoke_mutation(
        store: TypedCachedStore<Bytes>,
        kind: MutationKind,
        expected: Option<Observation<Vec<u8>>>,
    ) -> MutationResult {
        match kind {
            MutationKind::Create => match store
                .create("p", expected.as_ref(), v(PROPOSED_VALUE))
                .await
            {
                Ok(CasResult::Applied(receipt)) => MutationResult {
                    kind: ExpectedMutationResult::Applied,
                    observation: Some(receipt.into_installed()),
                },
                Ok(CasResult::Rejected) => MutationResult {
                    kind: ExpectedMutationResult::Rejected,
                    observation: None,
                },
                Err(StorageError::Unavailable(_)) => MutationResult {
                    kind: ExpectedMutationResult::Unavailable,
                    observation: None,
                },
                Err(StorageError::Backend { .. }) => MutationResult {
                    kind: ExpectedMutationResult::Definitive,
                    observation: None,
                },
                Err(error) => panic!("unexpected create result: {error:?}"),
            },
            MutationKind::Replace => match store
                .replace(
                    expected.as_ref().expect("CAS case needs an observation"),
                    v(PROPOSED_VALUE),
                )
                .await
            {
                Ok(CasResult::Applied(receipt)) => MutationResult {
                    kind: ExpectedMutationResult::Applied,
                    observation: Some(receipt.into_installed()),
                },
                Ok(CasResult::Rejected) => MutationResult {
                    kind: ExpectedMutationResult::Rejected,
                    observation: None,
                },
                Err(StorageError::Unavailable(_)) => MutationResult {
                    kind: ExpectedMutationResult::Unavailable,
                    observation: None,
                },
                Err(StorageError::Backend { .. }) => MutationResult {
                    kind: ExpectedMutationResult::Definitive,
                    observation: None,
                },
                Err(error) => panic!("unexpected CAS result: {error:?}"),
            },
            MutationKind::Delete => match store
                .delete(expected.as_ref().expect("delete case needs an observation"))
                .await
            {
                Ok(observation) => MutationResult {
                    kind: ExpectedMutationResult::Deleted,
                    observation: Some(observation),
                },
                Err(StorageError::Precondition) => MutationResult {
                    kind: ExpectedMutationResult::Precondition,
                    observation: None,
                },
                Err(StorageError::Unavailable(_)) => MutationResult {
                    kind: ExpectedMutationResult::Unavailable,
                    observation: None,
                },
                Err(StorageError::Backend { .. }) => MutationResult {
                    kind: ExpectedMutationResult::Definitive,
                    observation: None,
                },
                Err(error) => panic!("unexpected delete result: {error:?}"),
            },
        }
    }

    struct PreparedMutation {
        expected: Observation<Vec<u8>>,
        known_winner: Option<Observation<Vec<u8>>>,
    }

    async fn prepare_mutation(
        protocol: &ProtocolBackend,
        store: &TypedCachedStore<Bytes>,
        kind: MutationKind,
        knowledge: KnowledgeCase,
    ) -> PreparedMutation {
        let expected = match (kind, knowledge) {
            (MutationKind::Create, KnowledgeCase::Absent | KnowledgeCase::Stale) => {
                store.read("p", Requirement::ANY).await.unwrap()
            }
            (_, KnowledgeCase::Matching)
            | (_, KnowledgeCase::Stale)
            | (_, KnowledgeCase::Missing)
            | (_, KnowledgeCase::KnownWinner) => create_value(store, "p", v(OLD_VALUE)).await,
            (_, KnowledgeCase::Absent) => {
                panic!("only create cases use known absence")
            }
        };

        match (kind, knowledge) {
            (MutationKind::Create, KnowledgeCase::Stale) => {
                protocol
                    .memory
                    .write_if_not_exists("p", WINNER_VALUE.to_vec())
                    .await
                    .unwrap();
            }
            (_, KnowledgeCase::Stale | KnowledgeCase::KnownWinner) => {
                protocol
                    .memory
                    .write_if(
                        "p",
                        WINNER_VALUE.to_vec(),
                        expected.revision().unwrap().backend(),
                    )
                    .await
                    .unwrap();
            }
            (_, KnowledgeCase::Missing) => {
                protocol
                    .memory
                    .delete_if("p", expected.revision().unwrap().backend())
                    .await
                    .unwrap();
            }
            (_, KnowledgeCase::Absent | KnowledgeCase::Matching) => {}
        }

        let known_winner = if matches!(knowledge, KnowledgeCase::KnownWinner) {
            let bound = store.store.inner.timeline.currentness_barrier();
            Some(store.read("p", Requirement::after(bound)).await.unwrap())
        } else {
            None
        };

        assert_eq!(
            expected.is_absent(),
            matches!(kind, MutationKind::Create),
            "the matrix uses absence only as create's predicate"
        );
        protocol.clear_operations();
        PreparedMutation {
            expected,
            known_winner,
        }
    }

    struct MutationCase {
        name: &'static str,
        kind: MutationKind,
        knowledge: KnowledgeCase,
        completion: CompletionCase,
        result: ExpectedMutationResult,
        advance_expected: bool,
        next_value: ExpectedValue,
        next_read_operations: &'static [&'static str],
    }

    const MUTATION_CASES: &[MutationCase] = &[
        MutationCase {
            name: "create applies from known absence",
            kind: MutationKind::Create,
            knowledge: KnowledgeCase::Absent,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Applied,
            advance_expected: true,
            next_value: ExpectedValue::Proposed,
            next_read_operations: &[],
        },
        MutationCase {
            name: "create rejects stale absence",
            kind: MutationKind::Create,
            knowledge: KnowledgeCase::Stale,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Rejected,
            advance_expected: false,
            next_value: ExpectedValue::Winner,
            next_read_operations: &["read"],
        },
        MutationCase {
            name: "create lost acknowledgement is in doubt",
            kind: MutationKind::Create,
            knowledge: KnowledgeCase::Absent,
            completion: CompletionCase::UnavailableAfterApply,
            result: ExpectedMutationResult::Unavailable,
            advance_expected: false,
            next_value: ExpectedValue::Proposed,
            next_read_operations: &["read"],
        },
        MutationCase {
            name: "create definitive failure preserves absence",
            kind: MutationKind::Create,
            knowledge: KnowledgeCase::Absent,
            completion: CompletionCase::DefinitiveBeforeApply,
            result: ExpectedMutationResult::Definitive,
            advance_expected: false,
            next_value: ExpectedValue::Absent,
            next_read_operations: &[],
        },
        MutationCase {
            name: "cancelled invoked create is in doubt",
            kind: MutationKind::Create,
            knowledge: KnowledgeCase::Absent,
            completion: CompletionCase::CancelledAfterApply,
            result: ExpectedMutationResult::Cancelled,
            advance_expected: false,
            next_value: ExpectedValue::Proposed,
            next_read_operations: &["read"],
        },
        MutationCase {
            name: "CAS applies from matching revision",
            kind: MutationKind::Replace,
            knowledge: KnowledgeCase::Matching,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Applied,
            advance_expected: true,
            next_value: ExpectedValue::Proposed,
            next_read_operations: &[],
        },
        MutationCase {
            name: "CAS rejection invalidates stale revision",
            kind: MutationKind::Replace,
            knowledge: KnowledgeCase::Stale,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Rejected,
            advance_expected: false,
            next_value: ExpectedValue::Winner,
            next_read_operations: &["read"],
        },
        MutationCase {
            name: "CAS rejection preserves known winner",
            kind: MutationKind::Replace,
            knowledge: KnowledgeCase::KnownWinner,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Rejected,
            advance_expected: false,
            next_value: ExpectedValue::Winner,
            next_read_operations: &[],
        },
        MutationCase {
            name: "CAS missing installs absence",
            kind: MutationKind::Replace,
            knowledge: KnowledgeCase::Missing,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Rejected,
            advance_expected: false,
            next_value: ExpectedValue::Absent,
            next_read_operations: &[],
        },
        MutationCase {
            name: "CAS lost acknowledgement is in doubt",
            kind: MutationKind::Replace,
            knowledge: KnowledgeCase::Matching,
            completion: CompletionCase::UnavailableAfterApply,
            result: ExpectedMutationResult::Unavailable,
            advance_expected: false,
            next_value: ExpectedValue::Proposed,
            next_read_operations: &["read"],
        },
        MutationCase {
            name: "CAS definitive failure preserves expected revision",
            kind: MutationKind::Replace,
            knowledge: KnowledgeCase::Matching,
            completion: CompletionCase::DefinitiveBeforeApply,
            result: ExpectedMutationResult::Definitive,
            advance_expected: false,
            next_value: ExpectedValue::Old,
            next_read_operations: &[],
        },
        MutationCase {
            name: "cancelled invoked CAS is in doubt",
            kind: MutationKind::Replace,
            knowledge: KnowledgeCase::Matching,
            completion: CompletionCase::CancelledAfterApply,
            result: ExpectedMutationResult::Cancelled,
            advance_expected: false,
            next_value: ExpectedValue::Proposed,
            next_read_operations: &["read"],
        },
        MutationCase {
            name: "delete applies from matching revision",
            kind: MutationKind::Delete,
            knowledge: KnowledgeCase::Matching,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Deleted,
            advance_expected: true,
            next_value: ExpectedValue::Absent,
            next_read_operations: &[],
        },
        MutationCase {
            name: "delete rejection invalidates stale revision",
            kind: MutationKind::Delete,
            knowledge: KnowledgeCase::Stale,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Precondition,
            advance_expected: false,
            next_value: ExpectedValue::Winner,
            next_read_operations: &["read"],
        },
        MutationCase {
            name: "delete rejection preserves known winner",
            kind: MutationKind::Delete,
            knowledge: KnowledgeCase::KnownWinner,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Precondition,
            advance_expected: false,
            next_value: ExpectedValue::Winner,
            next_read_operations: &[],
        },
        MutationCase {
            name: "delete missing converges on absence",
            kind: MutationKind::Delete,
            knowledge: KnowledgeCase::Missing,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Deleted,
            advance_expected: false,
            next_value: ExpectedValue::Absent,
            next_read_operations: &[],
        },
        MutationCase {
            name: "delete lost acknowledgement is in doubt",
            kind: MutationKind::Delete,
            knowledge: KnowledgeCase::Matching,
            completion: CompletionCase::UnavailableAfterApply,
            result: ExpectedMutationResult::Unavailable,
            advance_expected: false,
            next_value: ExpectedValue::Absent,
            next_read_operations: &["read"],
        },
        MutationCase {
            name: "delete definitive failure preserves expected revision",
            kind: MutationKind::Delete,
            knowledge: KnowledgeCase::Matching,
            completion: CompletionCase::DefinitiveBeforeApply,
            result: ExpectedMutationResult::Definitive,
            advance_expected: false,
            next_value: ExpectedValue::Old,
            next_read_operations: &[],
        },
        MutationCase {
            name: "cancelled invoked delete is in doubt",
            kind: MutationKind::Delete,
            knowledge: KnowledgeCase::Matching,
            completion: CompletionCase::CancelledAfterApply,
            result: ExpectedMutationResult::Cancelled,
            advance_expected: false,
            next_value: ExpectedValue::Absent,
            next_read_operations: &["read"],
        },
    ];

    #[tokio::test]
    async fn mutation_protocol_matrix() {
        for case in MUTATION_CASES {
            let protocol = ProtocolBackend::new();
            let store = protocol.store();
            let prepared = prepare_mutation(&protocol, &store, case.kind, case.knowledge).await;
            let original_evidence = prepared.expected.current_after();
            let known_winner_evidence = prepared
                .known_winner
                .as_ref()
                .map(Observation::current_after);
            let barrier = store.store.inner.timeline.now();

            let result = match case.completion {
                CompletionCase::Natural => {
                    invoke_mutation(store.clone(), case.kind, Some(prepared.expected.clone())).await
                }
                CompletionCase::UnavailableAfterApply => {
                    protocol.hook.set_after({
                        let kind = case.kind;
                        move |operation, outcome| {
                            ready(if kind.matches(operation) && outcome.is_success() {
                                Err(BackendError::Unavailable("lost acknowledgement".into()))
                            } else {
                                Ok(())
                            })
                        }
                    });
                    invoke_mutation(store.clone(), case.kind, Some(prepared.expected.clone())).await
                }
                CompletionCase::DefinitiveBeforeApply => {
                    protocol.hook.set_before({
                        let kind = case.kind;
                        move |operation| {
                            ready(if kind.matches(operation) {
                                Err(BackendError::other("rejected before apply"))
                            } else {
                                Ok(())
                            })
                        }
                    });
                    invoke_mutation(store.clone(), case.kind, Some(prepared.expected.clone())).await
                }
                CompletionCase::CancelledAfterApply => {
                    let entered = Arc::new(Notify::new());
                    protocol.hook.set_after({
                        let kind = case.kind;
                        let entered = entered.clone();
                        move |operation, outcome| {
                            let should_cancel = kind.matches(operation) && outcome.is_success();
                            let entered = entered.clone();
                            Box::pin(async move {
                                if should_cancel {
                                    entered.notify_one();
                                    std::future::pending::<()>().await;
                                }
                                Ok(())
                            })
                        }
                    });
                    let mutation = tokio::spawn(invoke_mutation(
                        store.clone(),
                        case.kind,
                        Some(prepared.expected.clone()),
                    ));
                    entered.notified().await;
                    mutation.abort();
                    assert!(mutation.await.unwrap_err().is_cancelled(), "{}", case.name);
                    MutationResult {
                        kind: ExpectedMutationResult::Cancelled,
                        observation: None,
                    }
                }
            };

            protocol.hook.clear_before();
            protocol.hook.clear_after();
            assert_eq!(result.kind, case.result, "{}: result", case.name);
            assert_eq!(
                prepared.expected.current_after() >= barrier,
                case.advance_expected,
                "{}: expected evidence",
                case.name
            );
            if !case.advance_expected {
                assert_eq!(
                    prepared.expected.current_after(),
                    original_evidence,
                    "{}: unchanged expected evidence",
                    case.name
                );
            }
            if let Some(known_winner) = &prepared.known_winner {
                assert_eq!(
                    known_winner.current_after(),
                    known_winner_evidence.unwrap(),
                    "{}: known winner evidence",
                    case.name
                );
            }
            if let Some(observation) = &result.observation {
                let value = if matches!(case.kind, MutationKind::Delete) {
                    ExpectedValue::Absent
                } else {
                    ExpectedValue::Proposed
                };
                assert_observation(observation, value, case.name);
                assert!(
                    observation.current_after() >= barrier,
                    "{}: returned evidence",
                    case.name
                );
            }
            protocol.assert_operations(&[case.kind.operation()], case.name);

            protocol.clear_operations();
            let next = store.read("p", Requirement::ANY).await.unwrap();
            assert_observation(&next, case.next_value, case.name);
            protocol.assert_operations(case.next_read_operations, case.name);
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum ReadCompletionCase {
        Present,
        Absent,
        Unavailable,
        Definitive,
    }

    #[tokio::test]
    async fn read_coalescing_protocol_matrix() {
        for completion in [
            ReadCompletionCase::Present,
            ReadCompletionCase::Absent,
            ReadCompletionCase::Unavailable,
            ReadCompletionCase::Definitive,
        ] {
            let context = format!("coalesced {completion:?} read");
            let protocol = ProtocolBackend::new();
            if matches!(completion, ReadCompletionCase::Present) {
                protocol
                    .memory
                    .write_if_not_exists("p", OLD_VALUE.to_vec())
                    .await
                    .unwrap();
            }
            let store = protocol.store();
            let barrier = store.store.inner.timeline.now();
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let first = Arc::new(AtomicBool::new(true));
            protocol.hook.set_before({
                let entered = entered.clone();
                let release = release.clone();
                let first = first.clone();
                move |operation| {
                    let gate = matches!(operation, BackendOp::Read { path } if *path == "p")
                        && first.swap(false, Ordering::SeqCst);
                    let entered = entered.clone();
                    let release = release.clone();
                    Box::pin(async move {
                        if gate {
                            entered.notify_one();
                            release.notified().await;
                        }
                        match completion {
                            ReadCompletionCase::Present | ReadCompletionCase::Absent => Ok(()),
                            ReadCompletionCase::Unavailable => {
                                Err(BackendError::Unavailable("read unavailable".into()))
                            }
                            ReadCompletionCase::Definitive => {
                                Err(BackendError::other("read rejected"))
                            }
                        }
                    })
                }
            });

            let leader = tokio::spawn({
                let store = store.clone();
                async move { store.read("p", Requirement::ANY).await }
            });
            entered.notified().await;
            let waiter = tokio::spawn({
                let store = store.clone();
                async move { store.read("p", Requirement::ANY).await }
            });
            for _ in 0..64 {
                tokio::task::yield_now().await;
            }
            release.notify_one();

            let leader = leader.await.unwrap();
            let waiter = waiter.await.unwrap();
            match completion {
                ReadCompletionCase::Present | ReadCompletionCase::Absent => {
                    let leader = leader.unwrap();
                    let waiter = waiter.unwrap();
                    let value = if matches!(completion, ReadCompletionCase::Present) {
                        ExpectedValue::Old
                    } else {
                        ExpectedValue::Absent
                    };
                    assert_observation(&leader, value, &context);
                    assert_observation(&waiter, value, &context);
                    assert!(leader.same_state(&waiter), "{context}: shared state");
                    assert_eq!(
                        leader.current_after(),
                        waiter.current_after(),
                        "{context}: shared watermark"
                    );
                    assert!(leader.current_after() >= barrier, "{context}: evidence");
                }
                ReadCompletionCase::Unavailable => {
                    assert!(
                        matches!(leader, Err(StorageError::Unavailable(_))),
                        "{context}"
                    );
                    assert!(
                        matches!(waiter, Err(StorageError::Unavailable(_))),
                        "{context}"
                    );
                }
                ReadCompletionCase::Definitive => {
                    assert!(
                        matches!(leader, Err(StorageError::Backend { .. })),
                        "{context}"
                    );
                    assert!(
                        matches!(waiter, Err(StorageError::Backend { .. })),
                        "{context}"
                    );
                }
            }
            protocol.assert_operations(&["read"], &context);

            protocol.hook.clear_before();
            protocol.clear_operations();
            let next = store.read("p", Requirement::ANY).await.unwrap();
            let (next_value, expected_operations): (_, &[&str]) = match completion {
                ReadCompletionCase::Present => (ExpectedValue::Old, &[]),
                ReadCompletionCase::Absent => (ExpectedValue::Absent, &[]),
                ReadCompletionCase::Unavailable | ReadCompletionCase::Definitive => {
                    (ExpectedValue::Absent, &["read"])
                }
            };
            assert_observation(&next, next_value, &context);
            protocol.assert_operations(expected_operations, &context);
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum CancelledReader {
        Leader,
        Waiter,
    }

    #[tokio::test]
    async fn read_cancellation_protocol_matrix() {
        for cancelled in [CancelledReader::Leader, CancelledReader::Waiter] {
            let context = format!("cancelled read {cancelled:?}");
            let protocol = ProtocolBackend::new();
            protocol
                .memory
                .write_if_not_exists("p", OLD_VALUE.to_vec())
                .await
                .unwrap();
            let store = protocol.store();
            let barrier = store.store.inner.timeline.now();
            let entered = Arc::new(Notify::new());
            let first = Arc::new(AtomicBool::new(true));

            match cancelled {
                CancelledReader::Leader => {
                    protocol.hook.set_before({
                        let entered = entered.clone();
                        let first = first.clone();
                        move |operation| {
                            let gate = matches!(operation, BackendOp::Read { path } if *path == "p")
                                && first.swap(false, Ordering::SeqCst);
                            let entered = entered.clone();
                            Box::pin(async move {
                                if gate {
                                    entered.notify_one();
                                    std::future::pending::<()>().await;
                                }
                                Ok(())
                            })
                        }
                    });
                    let leader = tokio::spawn({
                        let store = store.clone();
                        async move { store.read("p", Requirement::ANY).await }
                    });
                    entered.notified().await;
                    let waiter = tokio::spawn({
                        let store = store.clone();
                        async move { store.read("p", Requirement::ANY).await }
                    });
                    for _ in 0..64 {
                        tokio::task::yield_now().await;
                    }
                    leader.abort();
                    assert!(leader.await.unwrap_err().is_cancelled(), "{context}");
                    let observed = tokio::time::timeout(Duration::from_secs(1), waiter)
                        .await
                        .expect("waiter remained stuck behind its cancelled leader")
                        .unwrap()
                        .unwrap();
                    assert_observation(&observed, ExpectedValue::Old, &context);
                    assert!(observed.current_after() >= barrier, "{context}: evidence");
                    protocol.assert_operations(&["read", "read"], &context);
                }
                CancelledReader::Waiter => {
                    let release = Arc::new(Notify::new());
                    protocol.hook.set_before({
                        let entered = entered.clone();
                        let release = release.clone();
                        let first = first.clone();
                        move |operation| {
                            let gate = matches!(operation, BackendOp::Read { path } if *path == "p")
                                && first.swap(false, Ordering::SeqCst);
                            let entered = entered.clone();
                            let release = release.clone();
                            Box::pin(async move {
                                if gate {
                                    entered.notify_one();
                                    release.notified().await;
                                }
                                Ok(())
                            })
                        }
                    });
                    let leader = tokio::spawn({
                        let store = store.clone();
                        async move { store.read("p", Requirement::ANY).await }
                    });
                    entered.notified().await;
                    let waiter = tokio::spawn({
                        let store = store.clone();
                        async move { store.read("p", Requirement::ANY).await }
                    });
                    for _ in 0..64 {
                        tokio::task::yield_now().await;
                    }
                    waiter.abort();
                    assert!(waiter.await.unwrap_err().is_cancelled(), "{context}");
                    release.notify_one();
                    let observed = leader.await.unwrap().unwrap();
                    assert_observation(&observed, ExpectedValue::Old, &context);
                    assert!(observed.current_after() >= barrier, "{context}: evidence");
                    protocol.assert_operations(&["read"], &context);
                }
            }

            protocol.hook.clear_before();
            protocol.clear_operations();
            let next = store.read("p", Requirement::ANY).await.unwrap();
            assert_observation(&next, ExpectedValue::Old, &context);
            protocol.assert_operations(&[], &context);
        }
    }

    #[tokio::test]
    async fn queued_mutation_cancellation_protocol_matrix() {
        for kind in [
            MutationKind::Create,
            MutationKind::Replace,
            MutationKind::Delete,
        ] {
            let context = format!("queued {kind:?} cancellation");
            let protocol = ProtocolBackend::new();
            let store = protocol.store();
            let latest = if matches!(kind, MutationKind::Create) {
                KnowledgeCase::Absent
            } else {
                KnowledgeCase::Matching
            };
            let prepared = prepare_mutation(&protocol, &store, kind, latest).await;
            let expected_value = if matches!(kind, MutationKind::Create) {
                ExpectedValue::Absent
            } else {
                ExpectedValue::Old
            };
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            protocol.hook.set_after({
                let entered = entered.clone();
                let release = release.clone();
                move |operation, _| {
                    let gate = match kind {
                        MutationKind::Create => {
                            matches!(operation, BackendOp::Read { path } if *path == "p")
                        }
                        MutationKind::Replace | MutationKind::Delete => matches!(
                            operation,
                            BackendOp::ReadIfModified { path, .. } if *path == "p"
                        ),
                    };
                    let entered = entered.clone();
                    let release = release.clone();
                    Box::pin(async move {
                        if gate {
                            entered.notify_one();
                            release.notified().await;
                        }
                        Ok(())
                    })
                }
            });

            let bound = store.store.inner.timeline.currentness_barrier();
            let validating = tokio::spawn({
                let store = store.clone();
                async move { store.read("p", Requirement::after(bound)).await }
            });
            entered.notified().await;
            protocol.clear_operations();
            let mutation = tokio::spawn(invoke_mutation(
                store.clone(),
                kind,
                Some(prepared.expected.clone()),
            ));
            for _ in 0..64 {
                tokio::task::yield_now().await;
            }
            mutation.abort();
            assert!(mutation.await.unwrap_err().is_cancelled(), "{context}");
            release.notify_one();
            let validated = validating.await.unwrap().unwrap();
            assert_observation(&validated, expected_value, &context);
            protocol.hook.clear_after();
            protocol.assert_operations(&[], &context);

            protocol.clear_operations();
            let next = store.read("p", Requirement::ANY).await.unwrap();
            assert_observation(&next, expected_value, &context);
            protocol.assert_operations(&[], &context);
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum L2RemoteCase {
        Matching,
        Stale,
        Missing,
    }

    struct L2MutationCase {
        name: &'static str,
        kind: MutationKind,
        remote: L2RemoteCase,
        completion: CompletionCase,
        result: ExpectedMutationResult,
        advance_expected: bool,
        next_value: ExpectedValue,
    }

    const L2_MUTATION_CASES: &[L2MutationCase] = &[
        L2MutationCase {
            name: "L2 create applies after persisted state became missing",
            kind: MutationKind::Create,
            remote: L2RemoteCase::Missing,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Applied,
            advance_expected: false,
            next_value: ExpectedValue::Proposed,
        },
        L2MutationCase {
            name: "L2 create rejection invalidates persisted state",
            kind: MutationKind::Create,
            remote: L2RemoteCase::Matching,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Rejected,
            advance_expected: false,
            next_value: ExpectedValue::Old,
        },
        L2MutationCase {
            name: "L2 create lost acknowledgement invalidates persisted state",
            kind: MutationKind::Create,
            remote: L2RemoteCase::Missing,
            completion: CompletionCase::UnavailableAfterApply,
            result: ExpectedMutationResult::Unavailable,
            advance_expected: false,
            next_value: ExpectedValue::Proposed,
        },
        L2MutationCase {
            name: "L2 create definitive failure preserves persisted state",
            kind: MutationKind::Create,
            remote: L2RemoteCase::Matching,
            completion: CompletionCase::DefinitiveBeforeApply,
            result: ExpectedMutationResult::Definitive,
            advance_expected: false,
            next_value: ExpectedValue::Old,
        },
        L2MutationCase {
            name: "L2 cancelled create invalidates persisted state",
            kind: MutationKind::Create,
            remote: L2RemoteCase::Missing,
            completion: CompletionCase::CancelledAfterApply,
            result: ExpectedMutationResult::Cancelled,
            advance_expected: false,
            next_value: ExpectedValue::Proposed,
        },
        L2MutationCase {
            name: "L2 CAS applies from persisted revision",
            kind: MutationKind::Replace,
            remote: L2RemoteCase::Matching,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Applied,
            advance_expected: true,
            next_value: ExpectedValue::Proposed,
        },
        L2MutationCase {
            name: "L2 CAS rejection invalidates persisted stale revision",
            kind: MutationKind::Replace,
            remote: L2RemoteCase::Stale,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Rejected,
            advance_expected: false,
            next_value: ExpectedValue::Winner,
        },
        L2MutationCase {
            name: "L2 CAS missing invalidates persisted revision",
            kind: MutationKind::Replace,
            remote: L2RemoteCase::Missing,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Rejected,
            advance_expected: false,
            next_value: ExpectedValue::Absent,
        },
        L2MutationCase {
            name: "L2 CAS lost acknowledgement invalidates persisted revision",
            kind: MutationKind::Replace,
            remote: L2RemoteCase::Matching,
            completion: CompletionCase::UnavailableAfterApply,
            result: ExpectedMutationResult::Unavailable,
            advance_expected: false,
            next_value: ExpectedValue::Proposed,
        },
        L2MutationCase {
            name: "L2 CAS definitive failure preserves persisted revision",
            kind: MutationKind::Replace,
            remote: L2RemoteCase::Matching,
            completion: CompletionCase::DefinitiveBeforeApply,
            result: ExpectedMutationResult::Definitive,
            advance_expected: false,
            next_value: ExpectedValue::Old,
        },
        L2MutationCase {
            name: "L2 cancelled CAS invalidates persisted revision",
            kind: MutationKind::Replace,
            remote: L2RemoteCase::Matching,
            completion: CompletionCase::CancelledAfterApply,
            result: ExpectedMutationResult::Cancelled,
            advance_expected: false,
            next_value: ExpectedValue::Proposed,
        },
        L2MutationCase {
            name: "L2 delete applies from persisted revision",
            kind: MutationKind::Delete,
            remote: L2RemoteCase::Matching,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Deleted,
            advance_expected: true,
            next_value: ExpectedValue::Absent,
        },
        L2MutationCase {
            name: "L2 delete rejection invalidates persisted stale revision",
            kind: MutationKind::Delete,
            remote: L2RemoteCase::Stale,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Precondition,
            advance_expected: false,
            next_value: ExpectedValue::Winner,
        },
        L2MutationCase {
            name: "L2 delete missing invalidates persisted revision",
            kind: MutationKind::Delete,
            remote: L2RemoteCase::Missing,
            completion: CompletionCase::Natural,
            result: ExpectedMutationResult::Deleted,
            advance_expected: false,
            next_value: ExpectedValue::Absent,
        },
        L2MutationCase {
            name: "L2 delete lost acknowledgement invalidates persisted revision",
            kind: MutationKind::Delete,
            remote: L2RemoteCase::Matching,
            completion: CompletionCase::UnavailableAfterApply,
            result: ExpectedMutationResult::Unavailable,
            advance_expected: false,
            next_value: ExpectedValue::Absent,
        },
        L2MutationCase {
            name: "L2 delete definitive failure preserves persisted revision",
            kind: MutationKind::Delete,
            remote: L2RemoteCase::Matching,
            completion: CompletionCase::DefinitiveBeforeApply,
            result: ExpectedMutationResult::Definitive,
            advance_expected: false,
            next_value: ExpectedValue::Old,
        },
        L2MutationCase {
            name: "L2 cancelled delete invalidates persisted revision",
            kind: MutationKind::Delete,
            remote: L2RemoteCase::Matching,
            completion: CompletionCase::CancelledAfterApply,
            result: ExpectedMutationResult::Cancelled,
            advance_expected: false,
            next_value: ExpectedValue::Absent,
        },
    ];

    #[tokio::test]
    async fn persistent_mutation_protocol_matrix() {
        for case in L2_MUTATION_CASES {
            let directory = TempDir::new().unwrap();
            let protocol = ProtocolBackend::new();
            let old_revision = protocol
                .memory
                .write_if_not_exists("p", OLD_VALUE.to_vec())
                .await
                .unwrap();

            let (first, _) = persistent_store(&directory, protocol.backend.clone()).await;
            let first_typed: TypedCachedStore<Bytes> = first.typed();
            let persisted = first_typed.read("p", Requirement::ANY).await.unwrap();
            assert_observation(&persisted, ExpectedValue::Old, case.name);
            drop(first_typed);
            first.shutdown().await;
            drop(first);

            protocol.clear_operations();
            let (second, timeline) = persistent_store(&directory, protocol.backend.clone()).await;
            let second_typed: TypedCachedStore<Bytes> = second.typed();
            let expected = if matches!(case.kind, MutationKind::Create) {
                None
            } else {
                let restored = second_typed.read("p", Requirement::ANY).await.unwrap();
                assert_observation(&restored, ExpectedValue::Old, case.name);
                protocol.assert_operations(&[], case.name);
                Some(restored)
            };

            match case.remote {
                L2RemoteCase::Matching => {}
                L2RemoteCase::Stale => {
                    protocol
                        .memory
                        .write_if("p", WINNER_VALUE.to_vec(), &old_revision)
                        .await
                        .unwrap();
                }
                L2RemoteCase::Missing => {
                    protocol.memory.delete_if("p", &old_revision).await.unwrap();
                }
            }
            protocol.clear_operations();
            let original_evidence = expected.as_ref().map(Observation::current_after);
            let barrier = timeline.now();

            let result = match case.completion {
                CompletionCase::Natural => {
                    invoke_mutation(second_typed.clone(), case.kind, expected.clone()).await
                }
                CompletionCase::UnavailableAfterApply => {
                    protocol.hook.set_after({
                        let kind = case.kind;
                        move |operation, outcome| {
                            ready(if kind.matches(operation) && outcome.is_success() {
                                Err(BackendError::Unavailable("lost acknowledgement".into()))
                            } else {
                                Ok(())
                            })
                        }
                    });
                    invoke_mutation(second_typed.clone(), case.kind, expected.clone()).await
                }
                CompletionCase::DefinitiveBeforeApply => {
                    protocol.hook.set_before({
                        let kind = case.kind;
                        move |operation| {
                            ready(if kind.matches(operation) {
                                Err(BackendError::other("rejected before apply"))
                            } else {
                                Ok(())
                            })
                        }
                    });
                    invoke_mutation(second_typed.clone(), case.kind, expected.clone()).await
                }
                CompletionCase::CancelledAfterApply => {
                    let entered = Arc::new(Notify::new());
                    protocol.hook.set_after({
                        let entered = entered.clone();
                        let kind = case.kind;
                        move |operation, outcome| {
                            let should_cancel = kind.matches(operation) && outcome.is_success();
                            let entered = entered.clone();
                            Box::pin(async move {
                                if should_cancel {
                                    entered.notify_one();
                                    std::future::pending::<()>().await;
                                }
                                Ok(())
                            })
                        }
                    });
                    let mutation = tokio::spawn(invoke_mutation(
                        second_typed.clone(),
                        case.kind,
                        expected.clone(),
                    ));
                    entered.notified().await;
                    mutation.abort();
                    assert!(mutation.await.unwrap_err().is_cancelled(), "{}", case.name);
                    MutationResult {
                        kind: ExpectedMutationResult::Cancelled,
                        observation: None,
                    }
                }
            };

            protocol.hook.clear_before();
            protocol.hook.clear_after();
            assert_eq!(result.kind, case.result, "{}: result", case.name);
            if let (Some(expected), Some(original_evidence)) = (&expected, original_evidence) {
                assert_eq!(
                    expected.current_after() >= barrier,
                    case.advance_expected,
                    "{}: expected evidence",
                    case.name
                );
                if !case.advance_expected {
                    assert_eq!(
                        expected.current_after(),
                        original_evidence,
                        "{}: unchanged expected evidence",
                        case.name
                    );
                }
            }
            if let Some(observation) = &result.observation {
                let value = if matches!(case.kind, MutationKind::Delete) {
                    ExpectedValue::Absent
                } else {
                    ExpectedValue::Proposed
                };
                assert_observation(observation, value, case.name);
                assert!(
                    observation.current_after() >= barrier,
                    "{}: returned evidence",
                    case.name
                );
            }
            protocol.assert_operations(&[case.kind.operation()], case.name);

            drop(second_typed);
            second.shutdown().await;
            drop(second);

            protocol.clear_operations();
            let (third, _) = persistent_store(&directory, protocol.backend.clone()).await;
            let third_typed: TypedCachedStore<Bytes> = third.typed();
            let next = third_typed.read("p", Requirement::ANY).await.unwrap();
            let preserved = matches!(case.completion, CompletionCase::DefinitiveBeforeApply);
            assert_observation(&next, case.next_value, case.name);
            let expected_operations: &[&str] = if preserved { &[] } else { &["read"] };
            protocol.assert_operations(expected_operations, case.name);
            drop(third_typed);
            third.shutdown().await;
        }
    }

    // Model invariant: an `Any` hit is served from cache with no backend op,
    // while `after(barrier)` on an older entry checks and advances (never
    // regresses) its watermark.
    #[tokio::test]
    async fn any_hit_is_local_and_barrier_checks_current_and_advances() {
        let (s, log) = store_rec();
        create_value(&s, "p", v(b"a")).await;

        let o1 = s.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(o1.value().unwrap().as_slice(), b"a");
        assert_eq!(count(&log, "read"), 0);
        assert_eq!(count(&log, "read_if_modified"), 0);

        let t = s.store.inner.timeline.currentness_barrier();
        let o2 = s.read("p", Requirement::after(t)).await.unwrap();
        assert_eq!(count(&log, "read_if_modified"), 1, "stale entry is checked");
        assert!(o2.is_current_after(t), "watermark advanced to the bound");
        assert!(o2.current_after() >= o1.current_after(), "never regresses");
        let stats = s.store.clone().cache_stats_and_reset();
        assert_eq!((stats.l1_hits, stats.l1_misses), (1, 1));
        assert!(s.peek("p").unwrap().is_some());
        assert_eq!(s.store.cache_stats_and_reset(), CacheStats::default());
    }

    // Model invariant: `after(barrier)` accepts an entry whose watermark already
    // reaches the barrier with no backend op.
    #[tokio::test]
    async fn barrier_served_locally_when_evidence_sufficient() {
        let (s, log) = store_rec();
        create_value(&s, "p", v(b"a")).await;
        let barrier = s.store.inner.timeline.currentness_barrier();
        let o = s.read("p", Requirement::after(barrier)).await.unwrap();
        assert!(o.is_current_after(barrier));
        clear(&log);

        let o2 = s.read("p", Requirement::after(barrier)).await.unwrap();
        assert_eq!(count(&log, "read"), 0);
        assert_eq!(count(&log, "read_if_modified"), 0);
        assert!(o2.is_current_after(barrier));
    }

    // Model invariant: `Any` never returns an entry a rejection invalidated. A
    // stale CAS makes the exact starting entry in doubt, so the next `Any`
    // re-reads the backend and observes the winner.
    #[tokio::test]
    async fn any_rereads_after_rejection_invalidates_starting_entry() {
        let mem = Arc::new(MemoryBackend::new());
        let rec = Arc::new(RecordingBackend::new(mem));
        let log = rec.log();
        let backend: Arc<dyn Backend> = rec;
        let s1 = bytes_store(backend.clone());
        let s2 = bytes_store(backend);

        let obs = s1
            .create("p", None, v(b"a"))
            .await
            .unwrap()
            .into_receipt()
            .unwrap()
            .into_installed();
        // A peer overwrites the object; s1's cache is unaware.
        replace_value(&s2, &obs, v(b"b")).await;

        let r = s1.replace(&obs, v(b"c")).await.unwrap();
        assert!(!r.is_applied(), "the stale CAS was rejected");
        clear(&log);

        let got = s1.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(
            got.value().unwrap().as_slice(),
            b"b",
            "Any must not return the obsolete value"
        );
        assert_eq!(
            count(&log, "read"),
            1,
            "the invalidated entry forces a read"
        );
        let stats = s1.store.cache_stats_and_reset();
        assert_eq!((stats.l1_hits, stats.l1_misses), (0, 1));
    }

    // Regression: two observations of one committed revision are the same state
    // even when they hold distinct evidence cells. A cache eviction and reload
    // (modeled here by two independent caches over one backend) mints a fresh
    // cell for the unchanged revision; `same_state` must still hold, otherwise a
    // lock CAS fails to certify a read taken before the reload.
    #[tokio::test]
    async fn same_state_holds_across_independent_evidence_for_one_revision() {
        let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let a = bytes_store(backend.clone());
        let b = bytes_store(backend);

        create_value(&a, "p", v(b"x")).await;
        let obs_a = a.read("p", Requirement::ANY).await.unwrap();
        let obs_b = b.read("p", Requirement::ANY).await.unwrap();

        assert_eq!(
            obs_a.revision(),
            obs_b.revision(),
            "both observed the same committed revision"
        );
        assert!(
            obs_a.same_state(&obs_b),
            "same revision is the same state despite distinct evidence cells"
        );
    }

    // Model invariant: an observation stays usable after its current entry is
    // invalidated. Its established watermark satisfies an older bound locally,
    // while a new read cannot rediscover the obsolete value and a stricter bound
    // checks through the backend.
    #[tokio::test]
    async fn observation_outlives_invalidation() {
        let mem = Arc::new(MemoryBackend::new());
        let rec = Arc::new(RecordingBackend::new(mem));
        let log = rec.log();
        let backend: Arc<dyn Backend> = rec;
        let s1 = bytes_store(backend.clone());
        let s2 = bytes_store(backend);

        let barrier = s1.store.inner.timeline.currentness_barrier();
        let obs = s1
            .create("p", None, v(b"a"))
            .await
            .unwrap()
            .into_receipt()
            .unwrap()
            .into_installed();

        replace_value(&s2, &obs, v(b"b")).await;
        s1.replace(&obs, v(b"c")).await.unwrap(); // rejection -> in doubt

        assert_eq!(obs.value().unwrap().as_slice(), b"a", "still inspectable");

        clear(&log);
        assert!(matches!(
            s1.check_current(&obs, Requirement::after(barrier))
                .await
                .unwrap(),
            ObservationCheck::Current
        ));
        assert_eq!(count(&log, "read"), 0, "older bound needs no backend op");
        assert_eq!(count(&log, "read_if_modified"), 0);

        // A stricter bound checks again and observes the winner.
        let t = s1.store.inner.timeline.currentness_barrier();
        match s1.check_current(&obs, Requirement::after(t)).await.unwrap() {
            ObservationCheck::Changed(cur) => assert_eq!(cur.value().unwrap().as_slice(), b"b"),
            ObservationCheck::Current => panic!("a stricter bound must observe the changed state"),
        }
        assert_eq!(s1.store.cache_stats_and_reset(), CacheStats::default());

        // A brand-new read cannot rediscover the obsolete value.
        let got = s1.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(got.value().unwrap().as_slice(), b"b");
    }

    #[tokio::test]
    async fn newer_current_evidence_confirms_an_observation_without_io() {
        let memory = Arc::new(MemoryBackend::new());
        let recording = Arc::new(RecordingBackend::new(memory));
        let log = recording.log();
        let backend: Arc<dyn Backend> = recording;
        let local = bytes_store(backend.clone());
        let peer = bytes_store(backend);

        let observed = create_value(&local, "p", v(b"a")).await;
        replace_value(&peer, &observed, v(b"b")).await;
        let bound = local.store.inner.timeline.currentness_barrier();
        let current = local.read("p", Requirement::after(bound)).await.unwrap();
        assert_eq!(current.value().unwrap().as_slice(), b"b");

        clear(&log);
        match local
            .check_current(&observed, Requirement::after(bound))
            .await
            .unwrap()
        {
            ObservationCheck::Changed(changed) => {
                assert_eq!(changed.value().unwrap().as_slice(), b"b");
            }
            ObservationCheck::Current => panic!("the retained revision changed"),
        }
        assert!(log.lock().unwrap().is_empty());
    }

    // Model invariant: a successful CAS advances both the expected observation's
    // shared evidence and installs the new value from its start time.
    #[tokio::test]
    async fn successful_cas_advances_expected_and_installs() {
        let (s, _log) = store_rec();
        let obs = s
            .create("p", None, v(b"a"))
            .await
            .unwrap()
            .into_receipt()
            .unwrap()
            .into_installed();

        let before = s.store.inner.timeline.now();
        let barrier = s.store.inner.timeline.currentness_barrier();
        let receipt = s
            .replace(&obs, v(b"b"))
            .await
            .unwrap()
            .into_receipt()
            .unwrap();
        assert!(receipt.confirms_expected(&obs, barrier));
        assert!(!receipt.confirms_expected(receipt.installed(), barrier));
        let nb = receipt.into_installed();
        assert!(
            obs.current_after() >= before,
            "expected observation advanced past the CAS start"
        );
        assert!(nb.current_after() >= before);
        assert_eq!(nb.value().unwrap().as_slice(), b"b");

        let got = s.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(got.value().unwrap().as_slice(), b"b");
    }

    #[tokio::test]
    async fn checking_installed_state_does_not_renew_a_cas_receipt() {
        let (store, log) = store_rec();
        let expected = create_value(&store, "p", v(b"old")).await;
        let first_barrier = store.store.inner.timeline.currentness_barrier();
        let receipt = store
            .replace(&expected, v(b"installed"))
            .await
            .unwrap()
            .into_receipt()
            .unwrap();
        assert!(receipt.confirms_expected(&expected, first_barrier));

        let next_barrier = store.store.inner.timeline.currentness_barrier();
        assert!(!receipt.installed().is_current_after(next_barrier));
        clear(&log);
        let check = store
            .check_current(receipt.installed(), Requirement::after(next_barrier))
            .await
            .unwrap();
        assert!(matches!(check, ObservationCheck::Current));
        assert_eq!(count(&log, "read_if_modified"), 1);
        assert!(receipt.installed().is_current_after(next_barrier));
        assert!(!receipt.confirms_expected(&expected, next_barrier));
        assert!(receipt.confirms_expected(&expected, first_barrier));
    }

    #[tokio::test]
    async fn read_started_before_barrier_cannot_satisfy_it_by_completing_later() {
        let memory = Arc::new(MemoryBackend::new());
        let initial = memory
            .write_if_not_exists("p", b"old".to_vec())
            .await
            .unwrap();
        let hook = HookBackend::new(memory.clone());
        let store = bytes_store(hook.clone());
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        hook.set_after({
            let entered = entered.clone();
            let release = release.clone();
            move |operation, outcome| {
                if !matches!(operation, BackendOp::Read { path } if *path == "p")
                    || !outcome.is_success()
                {
                    return ready(Ok(()));
                }
                let entered = entered.clone();
                let release = release.clone();
                Box::pin(async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok(())
                })
            }
        });

        let earlier = store.store.inner.timeline.currentness_barrier();
        let pending = tokio::spawn({
            let store = store.clone();
            async move { store.read("p", Requirement::ANY).await }
        });
        entered.notified().await;
        let barrier = store.store.inner.timeline.currentness_barrier();
        memory
            .write_if("p", b"new".to_vec(), &initial)
            .await
            .unwrap();
        release.notify_one();

        let old = pending.await.unwrap().unwrap();
        assert_eq!(old.value().unwrap().as_slice(), b"old");
        assert!(!old.is_current_after(barrier));
        let requirement = Requirement::after(barrier).stricter(Requirement::after(earlier));
        let check = store.check_current(&old, requirement).await.unwrap();
        let ObservationCheck::Changed(current) = check else {
            panic!("validation must reject the delayed old state");
        };
        assert_eq!(current.value().unwrap().as_slice(), b"new");
        assert!(current.is_current_after(barrier));
    }

    // A reload can create independent evidence for the same revision. A
    // successful CAS proves both retained observations current at invocation.
    #[tokio::test]
    async fn successful_cas_advances_observation_and_reloaded_evidence() {
        let backend: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
        let store = bytes_store(backend);
        let expected = create_value(&store, "p", v(b"a")).await;

        store.store.inner.latest.invalidate(&ObjectKey::from("p"));
        let reloaded = store.read("p", Requirement::ANY).await.unwrap();
        assert!(expected.same_state(&reloaded));
        assert!(!expected.evidence.is_shared_with(&reloaded.evidence));

        let before = store.store.inner.timeline.now();
        replace_value(&store, &expected, v(b"b")).await;

        assert!(expected.current_after() >= before);
        assert!(reloaded.current_after() >= before);
    }

    // Model invariant: a rejected CAS neither advances the expected observation
    // nor installs the proposed value.
    #[tokio::test]
    async fn cas_rejection_advances_nothing() {
        let mem = Arc::new(MemoryBackend::new());
        let backend: Arc<dyn Backend> = Arc::new(mem);
        let s1 = bytes_store(backend.clone());
        let s2 = bytes_store(backend);

        let obs = s1
            .create("p", None, v(b"a"))
            .await
            .unwrap()
            .into_receipt()
            .unwrap()
            .into_installed();
        replace_value(&s2, &obs, v(b"b")).await;

        let before = s1.store.inner.timeline.now();
        let r = s1.replace(&obs, v(b"c")).await.unwrap();
        assert!(!r.is_applied());
        assert!(
            obs.current_after() < before,
            "rejection must not advance the observation"
        );
        let got = s1.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(
            got.value().unwrap().as_slice(),
            b"b",
            "proposed value not installed"
        );
    }

    // Model invariant: an in-doubt CAS makes all discoverable path knowledge
    // in doubt and does not advance the observation's watermark. The
    // underlying write may still have landed, which a later `Any` read discovers.
    #[tokio::test]
    async fn cas_in_doubt_makes_path_in_doubt() {
        let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
        let backend: Arc<dyn Backend> = hook.clone();
        let s = bytes_store(backend);

        let obs = s
            .create("p", None, v(b"a"))
            .await
            .unwrap()
            .into_receipt()
            .unwrap()
            .into_installed();
        let before = s.store.inner.timeline.now();

        // The write lands but its acknowledgement is lost.
        hook.set_after(|op, outcome| {
            ready(
                if matches!(op, BackendOp::WriteIf { .. }) && outcome.is_success() {
                    Err(BackendError::Unavailable("lost ack".into()))
                } else {
                    Ok(())
                },
            )
        });
        let err = s.replace(&obs, v(b"b")).await.unwrap_err();
        assert!(matches!(err, StorageError::Unavailable(_)));
        hook.clear_after();

        assert!(
            obs.current_after() < before,
            "an in-doubt outcome must not advance the observation"
        );
        // The path became in doubt, so Any re-reads and finds the write
        // that actually landed.
        let got = s.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(got.value().unwrap().as_slice(), b"b");
    }

    // Model invariant: a failed (never-landed) mutation publishes nothing.
    #[tokio::test]
    async fn failed_mutation_is_not_published() {
        let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
        let backend: Arc<dyn Backend> = hook.clone();
        let s = bytes_store(backend);

        // Cache a confirmed absence first.
        assert!(!s.read("p", Requirement::ANY).await.unwrap().exists());

        hook.set_before(|op| {
            ready(if matches!(op, BackendOp::WriteIfNotExists { .. }) {
                Err(BackendError::other("boom"))
            } else {
                Ok(())
            })
        });
        assert!(matches!(
            s.create("p", None, v(b"x")).await,
            Err(StorageError::Backend { .. })
        ));
        hook.clear_before();

        let got = s.read("p", Requirement::ANY).await.unwrap();
        assert!(!got.exists(), "a failed create must not publish its value");
    }

    // Conditional mutations are state-based: an old absence predicate is safe
    // to execute after the path existed and became absent again.
    #[tokio::test]
    async fn create_executes_after_absence_aba() {
        let rec = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
        let log = rec.log();
        let backend: Arc<dyn Backend> = rec;
        let local = bytes_store(backend.clone());
        let peer = bytes_store(backend);

        let absent = local.read("p", Requirement::ANY).await.unwrap();
        let other_absent = local.read("q", Requirement::ANY).await.unwrap();
        let present = create_value(&peer, "p", v(b"temporary")).await;
        peer.delete(&present).await.unwrap();
        clear(&log);

        let barrier = local.store.inner.timeline.currentness_barrier();
        let receipt = local
            .create("p", Some(&absent), v(b"final"))
            .await
            .unwrap()
            .into_receipt()
            .unwrap();
        assert!(receipt.confirms_expected(&absent, barrier));
        assert!(!receipt.confirms_expected(&other_absent, barrier));
        assert!(!receipt.confirms_expected(&present, barrier));
        let created = receipt.into_installed();
        assert_eq!(created.value().unwrap().as_slice(), b"final");
        assert_eq!(count(&log, "write_if_not_exists"), 1);
    }

    // Providers may derive revisions from content. Returning to the same bytes
    // therefore restores the original CAS predicate, which remains valid.
    #[tokio::test]
    async fn cas_executes_after_revision_aba() {
        let content = Arc::new(ContentRevisionBackend::default());
        let backend: Arc<dyn Backend> = content.clone();
        let store = bytes_store(backend);
        let expected = create_value(&store, "p", v(b"a")).await;
        let other_path = create_value(&store, "q", v(b"a")).await;
        assert_eq!(expected.revision(), other_path.revision());
        content
            .delete_if("p", expected.revision().unwrap().backend())
            .await
            .unwrap();
        content
            .write_if_not_exists("p", b"a".to_vec())
            .await
            .unwrap();

        let barrier = store.store.inner.timeline.currentness_barrier();
        let receipt = store
            .replace(&expected, v(b"b"))
            .await
            .unwrap()
            .into_receipt()
            .unwrap();
        assert!(receipt.confirms_expected(&expected, barrier));
        assert!(!receipt.confirms_expected(&other_path, barrier));
        assert!(!receipt.confirms_expected(receipt.installed(), barrier));
        let replacement = receipt.into_installed();
        assert_eq!(replacement.value().unwrap().as_slice(), b"b");
    }

    // Model invariant: repeated conditional checks advance but never
    // regress the watermark.
    #[tokio::test]
    async fn unchanged_conditional_reads_only_advance() {
        let (s, log) = store_rec();
        create_value(&s, "p", v(b"a")).await;

        let t1 = s.store.inner.timeline.currentness_barrier();
        let w1 = s
            .read("p", Requirement::after(t1))
            .await
            .unwrap()
            .current_after();
        assert!(t1.is_reached_by(w1));
        let t2 = s.store.inner.timeline.currentness_barrier();
        let w2 = s
            .read("p", Requirement::after(t2))
            .await
            .unwrap()
            .current_after();
        assert!(w2 >= w1, "watermark never regresses");
        assert_eq!(count(&log, "read_if_modified"), 2);
    }

    // Model invariant: negative caching. An absence is cached and re-served
    // without a backend read; a create replaces it; a delete installs a fresh
    // confirmed absence.
    #[tokio::test]
    async fn absence_is_cached_and_transitions() {
        let (s, log) = store_rec();
        assert!(!s.read("m", Requirement::ANY).await.unwrap().exists());
        assert_eq!(count(&log, "read"), 1);
        clear(&log);
        assert!(!s.read("m", Requirement::ANY).await.unwrap().exists());
        assert_eq!(count(&log, "read"), 0, "absence is cached");
        let stats = s.store.cache_stats_and_reset();
        assert_eq!((stats.l1_hits, stats.l1_misses), (1, 1));

        let present = create_value(&s, "m", v(b"x")).await;
        let got = s.read("m", Requirement::ANY).await.unwrap();
        assert_eq!(got.value().unwrap().as_slice(), b"x");

        let deleted = s.delete(&present).await.unwrap();
        assert!(deleted.is_absent());
        clear(&log);
        assert!(!s.read("m", Requirement::ANY).await.unwrap().exists());
        assert_eq!(count(&log, "read"), 0, "delete leaves cached absence");
    }

    // Model invariant: a successful conditional delete advances the exact
    // expected state's evidence and publishes absence from the operation's
    // invocation.
    #[tokio::test]
    async fn successful_delete_advances_expected_and_installs_absence() {
        let (s, log) = store_rec();
        let expected = create_value(&s, "p", v(b"a")).await;
        let before = s.store.inner.timeline.now();

        let absent = s.delete(&expected).await.unwrap();

        assert!(absent.is_absent());
        assert!(absent.current_after() >= before);
        assert!(expected.current_after() >= before);
        assert_eq!(count(&log, "delete_if"), 1);
        clear(&log);
        assert!(s.read("p", Requirement::ANY).await.unwrap().is_absent());
        assert!(log.lock().unwrap().is_empty());
    }

    // Model invariant: NotFound is successful convergence on absence, but it
    // does not prove that the retained present observation survived until this
    // delete's invocation.
    #[tokio::test]
    async fn delete_not_found_converges_without_advancing_expected() {
        let memory = Arc::new(MemoryBackend::new());
        let recording = Arc::new(RecordingBackend::new(memory));
        let log = recording.log();
        let backend: Arc<dyn Backend> = recording;
        let local = bytes_store(backend.clone());
        let peer = bytes_store(backend);

        let expected = create_value(&local, "p", v(b"a")).await;
        let peer_observation = peer.read("p", Requirement::ANY).await.unwrap();
        peer.delete(&peer_observation).await.unwrap();
        let before = local.store.inner.timeline.now();
        clear(&log);

        let absent = local.delete(&expected).await.unwrap();

        assert!(absent.is_absent());
        assert!(absent.current_after() >= before);
        assert!(expected.current_after() < before);
        assert_eq!(count(&log, "delete_if"), 1);
        clear(&log);
        assert!(local.read("p", Requirement::ANY).await.unwrap().is_absent());
        assert!(log.lock().unwrap().is_empty());
    }

    // A writer outside this database is not ordered by the local path lane. A
    // sufficiently fresh read still discovers a recreation that happened while
    // a local NotFound response was delayed.
    #[tokio::test]
    async fn fresh_read_discovers_external_recreation_after_delayed_not_found() {
        let content = Arc::new(ContentRevisionBackend::default());
        let inner: Arc<dyn Backend> = content.clone();
        let hook = HookBackend::new(inner);
        let backend: Arc<dyn Backend> = hook.clone();
        let store = bytes_store(backend);
        let expected = create_value(&store, "p", v(b"a")).await;
        content
            .delete_if("p", expected.revision().unwrap().backend())
            .await
            .unwrap();

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        hook.set_after({
            let entered = entered.clone();
            let release = release.clone();
            move |operation, outcome| {
                let gate = matches!(operation, BackendOp::DeleteIf { path, .. } if *path == "p")
                    && !outcome.is_success();
                let entered = entered.clone();
                let release = release.clone();
                Box::pin(async move {
                    if gate {
                        entered.notify_one();
                        release.notified().await;
                    }
                    Ok(())
                })
            }
        });

        let deleting = tokio::spawn({
            let store = store.clone();
            async move { store.delete(&expected).await }
        });
        entered.notified().await;
        content
            .write_if_not_exists("p", b"a".to_vec())
            .await
            .unwrap();
        release.notify_one();

        assert!(deleting.await.unwrap().unwrap().is_absent());
        let bound = store.store.inner.timeline.currentness_barrier();
        let current = store.read("p", Requirement::after(bound)).await.unwrap();
        assert!(current.exists());
        assert_eq!(current.value().unwrap().as_slice(), b"a");
    }

    // Model invariant: a stale conditional delete invalidates only its exact
    // cached starting revision, forcing the next unbounded read to discover the
    // winner without deleting it.
    #[tokio::test]
    async fn delete_rejection_invalidates_expected_and_preserves_winner() {
        let memory = Arc::new(MemoryBackend::new());
        let recording = Arc::new(RecordingBackend::new(memory));
        let log = recording.log();
        let backend: Arc<dyn Backend> = recording;
        let local = bytes_store(backend.clone());
        let peer = bytes_store(backend);

        let expected = create_value(&local, "p", v(b"a")).await;
        let peer_observation = peer.read("p", Requirement::ANY).await.unwrap();
        replace_value(&peer, &peer_observation, v(b"b")).await;
        let before = local.store.inner.timeline.now();

        assert!(matches!(
            local.delete(&expected).await,
            Err(StorageError::Precondition)
        ));
        assert!(expected.current_after() < before);
        clear(&log);

        let current = local.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(current.value().unwrap().as_slice(), b"b");
        assert_eq!(count(&log, "read"), 1);
    }

    // Model invariant: a lost delete acknowledgement makes the path in doubt.
    // The expected cache entry is invalidated and its evidence is not advanced,
    // even when the underlying deletion actually landed.
    #[tokio::test]
    async fn delete_in_doubt_invalidates_expected_without_advancing_it() {
        let memory = Arc::new(MemoryBackend::new());
        let recording = Arc::new(RecordingBackend::new(memory));
        let log = recording.log();
        let inner: Arc<dyn Backend> = recording;
        let hook = HookBackend::new(inner);
        let backend: Arc<dyn Backend> = hook.clone();
        let store = bytes_store(backend);
        let expected = create_value(&store, "p", v(b"a")).await;
        let before = store.store.inner.timeline.now();

        hook.set_after(|operation, outcome| {
            ready(
                if matches!(operation, BackendOp::DeleteIf { .. }) && outcome.is_success() {
                    Err(BackendError::Unavailable("lost ack".into()))
                } else {
                    Ok(())
                },
            )
        });
        assert!(matches!(
            store.delete(&expected).await,
            Err(StorageError::Unavailable(_))
        ));
        hook.clear_after();

        assert!(expected.current_after() < before);
        clear(&log);
        assert!(store.read("p", Requirement::ANY).await.unwrap().is_absent());
        assert_eq!(count(&log, "read"), 1);
    }

    // Model invariant: a definitive error raised before dispatch leaves the
    // retained present entry usable because the backend knows deletion did not
    // apply.
    #[tokio::test]
    async fn definitive_delete_error_keeps_expected_cached() {
        let memory = Arc::new(MemoryBackend::new());
        let recording = Arc::new(RecordingBackend::new(memory));
        let log = recording.log();
        let inner: Arc<dyn Backend> = recording;
        let hook = HookBackend::new(inner);
        let backend: Arc<dyn Backend> = hook.clone();
        let store = bytes_store(backend);
        let expected = create_value(&store, "p", v(b"a")).await;
        let before = store.store.inner.timeline.now();

        hook.set_before(|operation| {
            ready(if matches!(operation, BackendOp::DeleteIf { .. }) {
                Err(BackendError::other("rejected before dispatch"))
            } else {
                Ok(())
            })
        });
        assert!(matches!(
            store.delete(&expected).await,
            Err(StorageError::Backend { .. })
        ));
        hook.clear_before();

        assert!(expected.current_after() < before);
        clear(&log);
        let current = store.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(current.value().unwrap().as_slice(), b"a");
        assert!(log.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn delete_rejects_an_absence_observation_without_backend_io() {
        let (store, log) = store_rec();
        let absent = store.read("p", Requirement::ANY).await.unwrap();
        clear(&log);

        assert!(matches!(
            store.delete(&absent).await,
            Err(StorageError::Other { .. })
        ));
        assert!(log.lock().unwrap().is_empty());
    }

    // A path used through a mismatched typed store is an internal error.
    #[tokio::test]
    async fn wrong_decoded_type_is_internal_error() {
        let store = CachedStore::new(
            Arc::new(MemoryBackend::new()),
            1 << 20,
            Timeline::new(),
            None,
        );
        let bytes = store.typed::<Bytes>();
        let ints = store.typed::<Ints>();
        create_value(&bytes, "p", v(b"abcd")).await;
        assert!(matches!(
            ints.read("p", Requirement::ANY).await,
            Err(StorageError::Other { .. })
        ));
    }

    // Regression: a read invoked after a same-path create is admitted cannot
    // race past it and publish a false absence.
    #[tokio::test]
    async fn read_invoked_after_create_cannot_publish_false_absence() {
        let recording = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
        let log = recording.log();
        let inner: Arc<dyn Backend> = recording;
        let hook = HookBackend::new(inner);
        let backend: Arc<dyn Backend> = hook.clone();
        let s = bytes_store(backend);

        let entered = Arc::new(AtomicBool::new(false));
        let released = Arc::new(AtomicBool::new(false));
        hook.set_before({
            let entered = entered.clone();
            let released = released.clone();
            move |op| {
                if !matches!(op, BackendOp::WriteIfNotExists { path, .. } if *path == "p") {
                    return ready(Ok(()));
                }
                entered.store(true, Ordering::SeqCst);
                let released = released.clone();
                Box::pin(async move {
                    while !released.load(Ordering::SeqCst) {
                        tokio::task::yield_now().await;
                    }
                    Ok(())
                })
            }
        });

        let creating = tokio::spawn({
            let s = s.clone();
            async move { create_value(&s, "p", v(b"a")).await }
        });
        while !entered.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        let reading = tokio::spawn({
            let s = s.clone();
            async move { s.read("p", Requirement::ANY).await }
        });
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert!(!reading.is_finished(), "the read waits behind the create");
        released.store(true, Ordering::SeqCst);

        creating.await.unwrap();
        let observed = reading.await.unwrap().unwrap();
        assert_eq!(observed.value().unwrap().as_slice(), b"a");
        assert_eq!(count(&log, "write_if_not_exists"), 1);
        assert_eq!(count(&log, "read"), 0, "the queued read reused the write");
    }

    // Gated race: two concurrent `Any` reads of a cold path share one in-flight
    // backend read.
    #[tokio::test]
    async fn concurrent_any_reads_coalesce() {
        let mem = Arc::new(MemoryBackend::new());
        let rec = Arc::new(RecordingBackend::new(mem));
        let log = rec.log();
        let inner: Arc<dyn Backend> = rec;
        let hook = HookBackend::new(inner);
        let backend: Arc<dyn Backend> = hook.clone();
        let seeder = bytes_store(backend.clone());
        create_value(&seeder, "p", v(b"a")).await;
        let s = bytes_store(backend);
        clear(&log);

        let entered = Arc::new(AtomicUsize::new(0));
        let released = Arc::new(AtomicBool::new(false));
        hook.set_before({
            let entered = entered.clone();
            let released = released.clone();
            move |op| {
                if !matches!(op, BackendOp::Read { .. }) {
                    return ready(Ok(()));
                }
                entered.fetch_add(1, Ordering::SeqCst);
                let released = released.clone();
                Box::pin(async move {
                    while !released.load(Ordering::SeqCst) {
                        tokio::task::yield_now().await;
                    }
                    Ok(())
                })
            }
        });

        let r1 = tokio::spawn({
            let s = s.clone();
            async move { s.read("p", Requirement::ANY).await }
        });
        while entered.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
        let r2 = tokio::spawn({
            let s = s.clone();
            async move { s.read("p", Requirement::ANY).await }
        });
        // Give r2 a chance to (not) start its own read; it should join r1.
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        released.store(true, Ordering::SeqCst);
        assert_eq!(r1.await.unwrap().unwrap().value().unwrap().as_slice(), b"a");
        assert_eq!(r2.await.unwrap().unwrap().value().unwrap().as_slice(), b"a");
        assert_eq!(count(&log, "read"), 1, "the two reads coalesced");
    }

    // A busy path must not serialize backend work for an unrelated path.
    #[tokio::test]
    async fn different_paths_run_in_parallel() {
        let rec = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
        let log = rec.log();
        let inner: Arc<dyn Backend> = rec;
        let hook = HookBackend::new(inner);
        let backend: Arc<dyn Backend> = hook.clone();
        let seeder = bytes_store(backend.clone());
        create_value(&seeder, "p", v(b"a")).await;
        create_value(&seeder, "q", v(b"b")).await;
        let store = bytes_store(backend);
        clear(&log);

        let entered = Arc::new(AtomicBool::new(false));
        let released = Arc::new(AtomicBool::new(false));
        hook.set_before({
            let entered = entered.clone();
            let released = released.clone();
            move |operation| {
                if !matches!(operation, BackendOp::Read { path } if *path == "p") {
                    return ready(Ok(()));
                }
                entered.store(true, Ordering::SeqCst);
                let released = released.clone();
                Box::pin(async move {
                    while !released.load(Ordering::SeqCst) {
                        tokio::task::yield_now().await;
                    }
                    Ok(())
                })
            }
        });

        let p = tokio::spawn({
            let store = store.clone();
            async move { store.read("p", Requirement::ANY).await }
        });
        while !entered.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        let q = tokio::spawn({
            let store = store.clone();
            async move { store.read("q", Requirement::ANY).await }
        });
        for _ in 0..64 {
            if q.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(q.is_finished(), "the q read was blocked by the p lane");
        assert_eq!(q.await.unwrap().unwrap().value().unwrap().as_slice(), b"b");
        released.store(true, Ordering::SeqCst);
        assert_eq!(p.await.unwrap().unwrap().value().unwrap().as_slice(), b"a");
        assert_eq!(count(&log, "read"), 2);
    }

    // `Any` deliberately bypasses the lane on a hit, so it may observe the old
    // cached state while a mutation is awaiting its acknowledgement.
    #[tokio::test]
    async fn any_cache_hit_during_mutation_returns_previous_state() {
        let hook = HookBackend::new(Arc::new(MemoryBackend::new()));
        let backend: Arc<dyn Backend> = hook.clone();
        let store = bytes_store(backend);
        let expected = create_value(&store, "p", v(b"a")).await;
        let entered = Arc::new(AtomicBool::new(false));
        let released = Arc::new(AtomicBool::new(false));
        hook.set_after({
            let entered = entered.clone();
            let released = released.clone();
            move |operation, outcome| {
                if !matches!(operation, BackendOp::WriteIf { path, .. } if *path == "p")
                    || !outcome.is_success()
                {
                    return ready(Ok(()));
                }
                entered.store(true, Ordering::SeqCst);
                let released = released.clone();
                Box::pin(async move {
                    while !released.load(Ordering::SeqCst) {
                        tokio::task::yield_now().await;
                    }
                    Ok(())
                })
            }
        });

        let replacing = tokio::spawn({
            let store = store.clone();
            async move { replace_value(&store, &expected, v(b"b")).await }
        });
        while !entered.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        let old = store.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(old.value().unwrap().as_slice(), b"a");

        released.store(true, Ordering::SeqCst);
        let new = replacing.await.unwrap();
        assert_eq!(new.value().unwrap().as_slice(), b"b");
        assert_eq!(
            store
                .read("p", Requirement::ANY)
                .await
                .unwrap()
                .value()
                .unwrap()
                .as_slice(),
            b"b"
        );
    }

    // Dropping a mutation after dispatch removes discoverable knowledge before
    // releasing the lane, even when the remote write already applied.
    #[tokio::test]
    async fn cancelling_invoked_mutation_makes_cache_in_doubt() {
        let rec = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
        let log = rec.log();
        let inner: Arc<dyn Backend> = rec;
        let hook = HookBackend::new(inner);
        let backend: Arc<dyn Backend> = hook.clone();
        let store = bytes_store(backend);
        let expected = create_value(&store, "p", v(b"a")).await;
        clear(&log);

        let entered = Arc::new(Notify::new());
        hook.set_after({
            let entered = entered.clone();
            move |operation, outcome| {
                let gate = matches!(operation, BackendOp::WriteIf { path, .. } if *path == "p")
                    && outcome.is_success();
                let entered = entered.clone();
                Box::pin(async move {
                    if gate {
                        entered.notify_one();
                        std::future::pending::<()>().await;
                    }
                    Ok(())
                })
            }
        });
        let replacing = tokio::spawn({
            let store = store.clone();
            async move { replace_value(&store, &expected, v(b"b")).await }
        });
        entered.notified().await;
        replacing.abort();
        let _ = replacing.await;
        hook.clear_after();

        let current = store.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(current.value().unwrap().as_slice(), b"b");
        assert_eq!(count(&log, "write_if"), 1);
        assert_eq!(count(&log, "read"), 1);
    }

    // Cancellation while queued has not invoked the mutation and therefore
    // leaves the cache knowledge established by the lane owner intact.
    #[tokio::test]
    async fn cancelling_queued_mutation_preserves_cache() {
        let rec = Arc::new(RecordingBackend::new(Arc::new(MemoryBackend::new())));
        let log = rec.log();
        let inner: Arc<dyn Backend> = rec;
        let hook = HookBackend::new(inner);
        let backend: Arc<dyn Backend> = hook.clone();
        let seeder = bytes_store(backend.clone());
        let expected = create_value(&seeder, "p", v(b"a")).await;
        let store = bytes_store(backend);
        clear(&log);

        let entered = Arc::new(AtomicBool::new(false));
        let released = Arc::new(AtomicBool::new(false));
        hook.set_after({
            let entered = entered.clone();
            let released = released.clone();
            move |operation, _| {
                if !matches!(operation, BackendOp::Read { path } if *path == "p") {
                    return ready(Ok(()));
                }
                entered.store(true, Ordering::SeqCst);
                let released = released.clone();
                Box::pin(async move {
                    while !released.load(Ordering::SeqCst) {
                        tokio::task::yield_now().await;
                    }
                    Ok(())
                })
            }
        });
        let reading = tokio::spawn({
            let store = store.clone();
            async move { store.read("p", Requirement::ANY).await }
        });
        while !entered.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        let queued = tokio::spawn({
            let store = store.clone();
            async move { replace_value(&store, &expected, v(b"b")).await }
        });
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        queued.abort();
        let _ = queued.await;
        released.store(true, Ordering::SeqCst);
        reading.await.unwrap().unwrap();
        hook.clear_after();

        assert_eq!(count(&log, "write_if"), 0);
        clear(&log);
        let current = store.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(current.value().unwrap().as_slice(), b"a");
        assert!(log.lock().unwrap().is_empty());
    }

    // Gated race: a stricter waiter whose bound is not satisfied by the in-flight
    // check's start does not coalesce; it issues its own check.
    #[tokio::test]
    async fn stricter_waiter_does_not_coalesce() {
        let mem = Arc::new(MemoryBackend::new());
        let rec = Arc::new(RecordingBackend::new(mem));
        let log = rec.log();
        let inner: Arc<dyn Backend> = rec;
        let hook = HookBackend::new(inner);
        let backend: Arc<dyn Backend> = hook.clone();
        let s = bytes_store(backend);
        // Seed a present-but-stale entry.
        create_value(&s, "p", v(b"a")).await;
        clear(&log);

        let entered = Arc::new(AtomicUsize::new(0));
        let released = Arc::new(AtomicBool::new(false));
        hook.set_before({
            let entered = entered.clone();
            let released = released.clone();
            move |op| {
                if !matches!(op, BackendOp::ReadIfModified { .. }) {
                    return ready(Ok(()));
                }
                entered.fetch_add(1, Ordering::SeqCst);
                let released = released.clone();
                Box::pin(async move {
                    while !released.load(Ordering::SeqCst) {
                        tokio::task::yield_now().await;
                    }
                    Ok(())
                })
            }
        });

        // Reader A checks after a captured barrier; its op start is tA.
        let a = tokio::spawn({
            let s = s.clone();
            let t = s.store.inner.timeline.currentness_barrier();
            async move { s.read("p", Requirement::after(t)).await }
        });
        while entered.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
        // A stricter bound than A's start: it cannot join A's in-flight op.
        let strict = s.store.inner.timeline.currentness_barrier();
        let b = tokio::spawn({
            let s = s.clone();
            async move { s.read("p", Requirement::after(strict)).await }
        });
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            entered.load(Ordering::SeqCst),
            1,
            "the stricter check waits for the same-path lane"
        );
        released.store(true, Ordering::SeqCst);
        a.await.unwrap().unwrap();
        b.await.unwrap().unwrap();
        assert_eq!(
            count(&log, "read_if_modified"),
            2,
            "the stricter waiter issued its own check"
        );
    }

    #[derive(Default)]
    struct TestClock {
        elapsed: Mutex<Duration>,
    }

    impl TestClock {
        fn set(&self, duration: Duration) {
            *self.elapsed.lock().unwrap() = duration;
        }
    }

    impl TimeSource for TestClock {
        fn elapsed(&self) -> Duration {
            *self.elapsed.lock().unwrap()
        }
    }

    #[tokio::test]
    async fn response_time_does_not_overstate_freshness() {
        let inner = Arc::new(MemoryBackend::new());
        inner
            .write_if_not_exists("p", b"one".to_vec())
            .await
            .unwrap();
        let hooked = HookBackend::new(inner);
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        hooked.set_after({
            let entered = entered.clone();
            let release = release.clone();
            move |operation, _| {
                let gate = matches!(operation, BackendOp::Read { path } if *path == "p");
                let entered = entered.clone();
                let release = release.clone();
                Box::pin(async move {
                    if gate {
                        entered.notify_one();
                        release.notified().await;
                    }
                    Ok(())
                })
            }
        });
        let clock = Arc::new(TestClock::default());
        clock.set(Duration::from_secs(1));
        let timeline = Timeline::with_source(clock.clone());
        let store: TypedCachedStore<Bytes> =
            CachedStore::new(hooked, 1 << 20, timeline.clone(), None).typed();
        let read_store = store.clone();
        let read =
            tokio::spawn(async move { read_store.read("p", Requirement::ANY).await.unwrap() });
        entered.notified().await;

        clock.set(Duration::from_secs(100));
        let later = timeline.now();
        release.notify_one();
        let observed = read.await.unwrap();

        assert!(observed.current_after() < later);
    }

    #[tokio::test]
    async fn cancelling_a_read_leader_releases_its_waiters() {
        let inner = Arc::new(MemoryBackend::new());
        inner
            .write_if_not_exists("p", b"one".to_vec())
            .await
            .unwrap();
        let hooked = HookBackend::new(inner);
        let entered = Arc::new(Notify::new());
        let first = Arc::new(AtomicBool::new(true));
        hooked.set_before({
            let entered = entered.clone();
            let first = first.clone();
            move |operation| {
                let gate = matches!(operation, BackendOp::Read { path } if *path == "p")
                    && first.swap(false, Ordering::SeqCst);
                let entered = entered.clone();
                Box::pin(async move {
                    if gate {
                        entered.notify_one();
                        std::future::pending::<()>().await;
                    }
                    Ok(())
                })
            }
        });
        let store: TypedCachedStore<Bytes> =
            CachedStore::new(hooked, 1 << 20, Timeline::new(), None).typed();
        let leader = tokio::spawn({
            let store = store.clone();
            async move { store.read("p", Requirement::ANY).await }
        });
        entered.notified().await;
        let waiter = tokio::spawn(async move { store.read("p", Requirement::ANY).await });
        tokio::task::yield_now().await;
        leader.abort();

        let observed = tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("waiter remained stuck behind a cancelled leader")
            .unwrap()
            .unwrap();
        assert_eq!(observed.value().unwrap().as_slice(), b"one");
    }

    #[tokio::test]
    async fn persistent_evidence_precedes_the_reopened_session() {
        let directory = TempDir::new().unwrap();
        let backend = Arc::new(MemoryBackend::new());
        backend
            .write_if_not_exists("p", b"one".to_vec())
            .await
            .unwrap();
        let recorded = Arc::new(RecordingBackend::new(backend));
        let log = recorded.log();
        let erased: Arc<dyn Backend> = recorded;

        let (first, _) = persistent_store(&directory, erased.clone()).await;
        let first_typed: TypedCachedStore<Bytes> = first.typed();
        let loaded = first_typed.read("p", Requirement::ANY).await.unwrap();
        let persisted = loaded.current_after();
        drop(first_typed);
        first.shutdown().await;
        drop(first);
        clear(&log);

        let (reopened, timeline) = persistent_store(&directory, erased).await;
        let bound = timeline.currentness_barrier();
        assert!(!bound.is_reached_by(persisted));

        let typed: TypedCachedStore<Bytes> = reopened.typed();
        let restored = typed.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(restored.value().unwrap().as_slice(), b"one");
        assert_eq!(restored.current_after(), persisted);
        assert!(log.lock().unwrap().is_empty());

        clear(&log);
        let verified = typed.read("p", Requirement::after(bound)).await.unwrap();
        assert!(verified.is_current_after(bound));
        assert!(loaded.same_state(&verified));
        assert_eq!(
            count(&log, "read_if_modified"),
            1,
            "persisted evidence should seed a conditional backend read"
        );
        let stats = reopened.cache_stats_and_reset();
        assert_eq!(stats.l2_hits, 1, "cache stats: {stats:?}");

        drop(typed);
        reopened.shutdown().await;
    }

    #[test]
    fn eviction_reports_each_evicted_present_state() {
        use entry::EvictedState;

        struct Recorder(Mutex<Vec<(String, SequencePoint)>>);
        impl EvictionSink for Recorder {
            fn evicted(&self, state: &EvictedState<'_>) {
                self.0
                    .lock()
                    .unwrap()
                    .push((state.key().as_str().to_owned(), state.evidence().get()));
            }
        }
        let recorder = Arc::new(Recorder(Mutex::new(Vec::new())));
        // A zero budget evicts each state as soon as it is installed.
        let (latest, _) = decoded_states(
            0,
            Timeline::new(),
            ViewFloors::default(),
            Some(recorder.clone()),
        );
        let revision = Revision::from_backend(backend::Revision::new("r1".to_owned()));
        let point = SequencePoint::from_raw;

        latest.install_fetched::<Bytes>(
            &ObjectKey::from("fetched"),
            v(b"a"),
            1,
            revision.clone(),
            point(3),
        );
        latest.install_persistent::<Bytes>(
            &ObjectKey::from("loaded"),
            v(b"a"),
            1,
            revision,
            PersistedEvidence {
                current_after: point(5),
                start: None,
                parts: PartStarts::default(),
            },
        );
        latest.install_absent_result(&ObjectKey::from("gone"), point(7));
        assert_eq!(
            *recorder.0.lock().unwrap(),
            vec![
                ("fetched".to_owned(), point(3)),
                ("loaded".to_owned(), point(5))
            ]
        );
    }

    fn decoded_states(
        max_size: usize,
        timeline: Timeline,
        views: ViewFloors,
        sink: Option<Arc<dyn EvictionSink>>,
    ) -> (LatestStates, EarlierStates) {
        let cache = DecodedCache::new(max_size, sink);
        let earlier = EarlierStates::new(cache.clone(), views);
        (LatestStates::new(cache, earlier.clone(), timeline), earlier)
    }

    /// A codec of plain byte values, for the tests of earlier states (ADR-103).
    /// Each byte is a part, in the slot of its position (ADR-115).
    struct Kept;

    impl Codec for Kept {
        type Value = Vec<u8>;
        type Parts = BytesAtPositions;
        fn decode(_path: &ObjectPath, bytes: &[u8]) -> Result<Vec<u8>, StorageError> {
            Ok(bytes.to_vec())
        }
        fn encode(_path: &ObjectPath, value: &Vec<u8>) -> Result<Vec<u8>, StorageError> {
            Ok(value.clone())
        }
        fn size(value: &Vec<u8>) -> usize {
            value.len()
        }
        fn accepts(_: &ObjectPath) -> bool {
            true
        }
        fn name() -> &'static str {
            "kept"
        }
    }

    /// The parts of a [`Kept`] value: each byte, in the slot of its position.
    struct BytesAtPositions;

    impl ValueParts<Vec<u8>> for BytesAtPositions {
        fn same_parts(old: &Vec<u8>, new: &Vec<u8>) -> Vec<Option<usize>> {
            (0..new.len())
                .map(|slot| (old.get(slot) == new.get(slot)).then_some(slot))
                .collect()
        }
    }

    /// The part of a [`Kept`] value at `slot`.
    fn byte_at(slot: usize) -> impl Fn(&Vec<u8>) -> Option<(u8, usize)> {
        move |value| value.get(slot).map(|byte| (*byte, slot))
    }

    /// Installs `value` at `path` with a new revision, as a fetch invoked at
    /// a new point does, and returns its observation.
    fn fetch_kept(
        latest: &LatestStates,
        timeline: &Timeline,
        path: &str,
        value: &[u8],
    ) -> Observation<Vec<u8>> {
        let revision = Revision::from_backend(backend::Revision::new(format!("{value:?}")));
        let fetched = latest.install_fetched::<Kept>(
            &ObjectKey::from(path),
            v(value),
            value.len(),
            revision,
            timeline.now(),
        );
        latest
            .to_observation::<Kept>(ObjectKey::from(path), fetched)
            .unwrap()
    }

    /// Confirms the cached state of `path` with a check invoked at a new
    /// point.
    fn confirm_kept(latest: &LatestStates, timeline: &Timeline, path: &str) {
        let key = ObjectKey::from(path);
        let seed = latest.present_seed::<Kept>(&key, None).unwrap().unwrap();
        latest.confirm_unchanged::<Kept>(&ObjectKey::from(path), seed, timeline.now());
    }

    fn floor_at(views: &ViewFloors, observed: &Observation<Vec<u8>>) -> MonotonicFloor {
        let floor = views.new_floor();
        floor.raise(observed.evidence.start().unwrap());
        floor
    }

    fn value_at(earlier: &EarlierStates, path: &str, floor: &MonotonicFloor) -> Option<Vec<u8>> {
        let point = floor.view_read(StalenessCutoff::ANY).point().unwrap();
        earlier
            .state_at::<Kept>(&ObjectKey::from(path), Requirement::ANY, point)
            .unwrap()
            .map(|observed| observed.value().unwrap().to_vec())
    }

    #[test]
    fn a_replaced_state_stays_while_a_live_view_can_use_it() {
        let timeline = Timeline::new();
        let views = ViewFloors::default();
        let (latest, earlier) = decoded_states(1 << 20, timeline.clone(), views.clone(), None);
        earlier.keep(&ObjectKey::from("p"));
        let first = fetch_kept(&latest, &timeline, "p", b"a");
        confirm_kept(&latest, &timeline, "p");
        let floor = floor_at(&views, &first);

        fetch_kept(&latest, &timeline, "p", b"b");
        assert_eq!(value_at(&earlier, "p", &floor), Some(b"a".to_vec()));
        // A newer replacement keeps the state that covers the floor.
        fetch_kept(&latest, &timeline, "p", b"c");
        assert_eq!(value_at(&earlier, "p", &floor), Some(b"a".to_vec()));

        // With no live view, the next replacement keeps no earlier state.
        let point = floor.view_read(StalenessCutoff::ANY).point().unwrap();
        drop(floor);
        fetch_kept(&latest, &timeline, "p", b"d");
        let at_point = earlier
            .state_at::<Kept>(&ObjectKey::from("p"), Requirement::ANY, point)
            .unwrap();
        assert!(at_point.is_none());
    }

    #[test]
    fn each_live_floor_keeps_the_newest_state_at_or_before_it_and_the_next_one() {
        let timeline = Timeline::new();
        let views = ViewFloors::default();
        let (latest, earlier) = decoded_states(1 << 20, timeline.clone(), views.clone(), None);
        earlier.keep(&ObjectKey::from("p"));
        let first = fetch_kept(&latest, &timeline, "p", b"a");
        confirm_kept(&latest, &timeline, "p");
        let low = floor_at(&views, &first);
        let second = fetch_kept(&latest, &timeline, "p", b"b");
        confirm_kept(&latest, &timeline, "p");
        let high = floor_at(&views, &second);
        let third = fetch_kept(&latest, &timeline, "p", b"c");
        confirm_kept(&latest, &timeline, "p");
        let fourth = fetch_kept(&latest, &timeline, "p", b"d");
        confirm_kept(&latest, &timeline, "p");
        let fifth = fetch_kept(&latest, &timeline, "p", b"e");
        confirm_kept(&latest, &timeline, "p");

        fetch_kept(&latest, &timeline, "p", b"f");
        assert_eq!(value_at(&earlier, "p", &low), Some(b"a".to_vec()));
        assert_eq!(value_at(&earlier, "p", &high), Some(b"b".to_vec()));
        // The third state is the next one after the higher floor.
        assert_eq!(
            value_at(&earlier, "p", &floor_at(&views, &third)),
            Some(b"c".to_vec())
        );
        // No live floor used the fourth state when the path changed, so a
        // later floor at it finds nothing.
        assert_eq!(value_at(&earlier, "p", &floor_at(&views, &fourth)), None);
        // The newest earlier state stays while a floor is raised, for a call
        // that read it and has not raised its floor yet.
        assert_eq!(
            value_at(&earlier, "p", &floor_at(&views, &fifth)),
            Some(b"e".to_vec())
        );
    }

    #[test]
    fn an_earlier_state_stays_when_the_latest_state_of_its_path_goes() {
        let timeline = Timeline::new();
        let views = ViewFloors::default();
        let (latest, earlier) = decoded_states(1 << 20, timeline.clone(), views.clone(), None);
        earlier.keep(&ObjectKey::from("p"));
        let first = fetch_kept(&latest, &timeline, "p", b"a");
        confirm_kept(&latest, &timeline, "p");
        let floor = floor_at(&views, &first);
        fetch_kept(&latest, &timeline, "p", b"b");

        latest.invalidate(&ObjectKey::from("p"));
        assert_eq!(value_at(&earlier, "p", &floor), Some(b"a".to_vec()));
    }

    #[test]
    fn a_state_with_no_confirmation_after_the_floor_does_not_cover_it() {
        let timeline = Timeline::new();
        let views = ViewFloors::default();
        let (latest, earlier) = decoded_states(1 << 20, timeline.clone(), views.clone(), None);
        earlier.keep(&ObjectKey::from("p"));
        // One fetch gives an empty interval, so the state never covers its
        // own start.
        let first = fetch_kept(&latest, &timeline, "p", b"a");
        let floor = floor_at(&views, &first);
        fetch_kept(&latest, &timeline, "p", b"b");
        assert_eq!(value_at(&earlier, "p", &floor), None);
    }

    #[test]
    fn a_part_interval_spans_the_states_with_the_same_part() {
        let timeline = Timeline::new();
        let views = ViewFloors::default();
        let (latest, earlier) = decoded_states(1 << 20, timeline.clone(), views.clone(), None);
        earlier.keep(&ObjectKey::from("p"));
        let first = fetch_kept(&latest, &timeline, "p", b"a1");
        let _floor = floor_at(&views, &first);
        let second = fetch_kept(&latest, &timeline, "p", b"a2");
        let head = byte_at(0);

        let interval = earlier
            .part_interval::<Kept, _>(&second, head)
            .unwrap()
            .unwrap();
        assert_eq!(interval.start, first.evidence.start().unwrap());
        assert!(!interval.cached_changed);

        // The part that changed starts with the newer state, and the cached
        // state shows the change to the older one.
        let interval = earlier
            .part_interval::<Kept, _>(&second, byte_at(1))
            .unwrap()
            .unwrap();
        assert_eq!(interval.start, second.evidence.start().unwrap());
        let interval = earlier
            .part_interval::<Kept, _>(&first, byte_at(1))
            .unwrap()
            .unwrap();
        assert!(interval.cached_changed);
    }

    #[test]
    fn a_replacement_carries_the_start_of_each_unchanged_part() {
        let timeline = Timeline::new();
        let (latest, earlier) =
            decoded_states(1 << 20, timeline.clone(), ViewFloors::default(), None);
        // No stale view read the path, so the cache keeps no earlier state.
        let first = fetch_kept(&latest, &timeline, "p", b"a1");
        let second = fetch_kept(&latest, &timeline, "p", b"a2");
        let third = fetch_kept(&latest, &timeline, "p", b"a3");

        let interval = earlier
            .part_interval::<Kept, _>(&third, byte_at(0))
            .unwrap()
            .unwrap();
        assert_eq!(interval.start, first.evidence.start().unwrap());
        // The part that changed starts with the state that changed it.
        let interval = earlier
            .part_interval::<Kept, _>(&third, byte_at(1))
            .unwrap()
            .unwrap();
        assert_eq!(interval.start, third.evidence.start().unwrap());
        assert!(second.evidence.start() < third.evidence.start());
    }

    #[test]
    fn the_persistent_cache_restores_the_carried_starts() {
        let timeline = Timeline::new();
        let (latest, earlier) =
            decoded_states(1 << 20, timeline.clone(), ViewFloors::default(), None);
        let first = fetch_kept(&latest, &timeline, "p", b"a1");
        let second = fetch_kept(&latest, &timeline, "p", b"a2");
        let parts = second.evidence.part_starts();
        assert_eq!(parts.get(0), first.evidence.start());

        // A new open loads the second state from the persistent cache.
        let (latest, earlier_reopened) =
            decoded_states(1 << 20, timeline.clone(), ViewFloors::default(), None);
        drop(earlier);
        let seed = latest.install_persistent::<Kept>(
            &ObjectKey::from("p"),
            v(b"a2"),
            2,
            second.revision().unwrap().clone(),
            PersistedEvidence {
                current_after: second.evidence.get(),
                start: second.evidence.start(),
                parts,
            },
        );
        let loaded = latest
            .to_observation::<Kept>(ObjectKey::from("p"), latest.result_from_seed(seed))
            .unwrap();
        let interval = earlier_reopened
            .part_interval::<Kept, _>(&loaded, byte_at(0))
            .unwrap()
            .unwrap();
        assert_eq!(interval.start, first.evidence.start().unwrap());
    }

    #[test]
    fn only_watermarks_newer_than_the_persistent_copy_are_unpersisted() {
        let (latest, _) = decoded_states(1 << 20, Timeline::new(), ViewFloors::default(), None);
        let revision = Revision::from_backend(backend::Revision::new("r1".to_owned()));
        let point = SequencePoint::from_raw;
        let advanced = latest.install_persistent::<Bytes>(
            &ObjectKey::from("advanced"),
            v(b"a"),
            1,
            revision.clone(),
            PersistedEvidence {
                current_after: point(5),
                start: None,
                parts: PartStarts::default(),
            },
        );
        latest.install_persistent::<Bytes>(
            &ObjectKey::from("same"),
            v(b"a"),
            1,
            revision.clone(),
            PersistedEvidence {
                current_after: point(5),
                start: None,
                parts: PartStarts::default(),
            },
        );
        // The persistent cache has no copy of a fetched state until its
        // publication.
        latest.install_fetched::<Bytes>(
            &ObjectKey::from("fetched"),
            v(b"a"),
            1,
            revision.clone(),
            point(7),
        );
        latest.confirm_unchanged::<Bytes>(&ObjectKey::from("advanced"), advanced, point(9));

        let unpersisted: BTreeMap<_, _> = latest
            .present_states()
            .into_iter()
            .map(|(path, _, evidence)| (path.as_str().to_owned(), evidence))
            .collect();
        assert_eq!(
            unpersisted["advanced"].unpersisted_watermark(),
            Some(point(9))
        );
        assert_eq!(unpersisted["same"].unpersisted_watermark(), None);
        assert_eq!(unpersisted["fetched"].unpersisted_watermark(), None);
        // A queued write of the newer watermark brings the copy up to date.
        unpersisted["advanced"].persisted_at(point(9));
        assert_eq!(unpersisted["advanced"].unpersisted_watermark(), None);
    }

    async fn recorded_backend_with_p() -> (Arc<dyn Backend>, OpLog) {
        let backend = Arc::new(MemoryBackend::new());
        backend
            .write_if_not_exists("p", b"one".to_vec())
            .await
            .unwrap();
        let recorded = Arc::new(RecordingBackend::new(backend));
        let log = recorded.log();
        (recorded, log)
    }

    #[tokio::test]
    async fn an_absence_never_joins_a_cut() {
        let typed = bytes_store(Arc::new(MemoryBackend::new()));
        typed
            .store
            .inner
            .backend
            .write_if_not_exists("present", b"v".to_vec())
            .await
            .unwrap();
        let present = typed.read("present", Requirement::ANY).await.unwrap();
        let absent = typed.read("absent", Requirement::ANY).await.unwrap();
        assert!(absent.is_absent());
        let mut search = typed.cut_search();
        typed
            .add_to_cut(&mut search, std::slice::from_ref(&present))
            .unwrap();
        assert!(
            search
                .plan(crate::timeline::StalenessCutoff::ANY, None)
                .is_some()
        );
        typed.add_to_cut(&mut search, &[absent]).unwrap();
        assert!(
            search
                .plan(crate::timeline::StalenessCutoff::ANY, None)
                .is_none()
        );
    }

    #[tokio::test]
    async fn shutdown_persists_a_newer_watermark() {
        let directory = TempDir::new().unwrap();
        let (erased, log) = recorded_backend_with_p().await;

        let (first, timeline) = persistent_store(&directory, erased.clone()).await;
        let typed: TypedCachedStore<Bytes> = first.typed();
        let loaded = typed
            .read("p", Requirement::ANY)
            .await
            .unwrap()
            .current_after();
        let bound = timeline.currentness_barrier();
        let checked = typed.read("p", Requirement::after(bound)).await.unwrap();
        assert!(checked.current_after() > loaded);
        let watermark = checked.current_after();
        drop(typed);
        first.shutdown().await;
        drop(first);
        clear(&log);

        let (reopened, _) = persistent_store(&directory, erased).await;
        let typed: TypedCachedStore<Bytes> = reopened.typed();
        let restored = typed.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(restored.current_after(), watermark);
        assert!(log.lock().unwrap().is_empty());
        drop(typed);
        reopened.shutdown().await;
    }

    #[tokio::test]
    async fn eviction_persists_a_newer_watermark() {
        let directory = TempDir::new().unwrap();
        let (erased, log) = recorded_backend_with_p().await;

        // An L1 too small to keep the state.
        let (store, timeline, cache) = persistent_store_sized(&directory, erased, 1).await;
        let typed: TypedCachedStore<Bytes> = store.typed();
        let loaded = typed
            .read("p", Requirement::ANY)
            .await
            .unwrap()
            .current_after();
        // L2 serves the path after the worker publishes it.
        assert!(cache.lookup(Arc::from("p")).await.is_some());
        let bound = timeline.currentness_barrier();
        let checked = typed.read("p", Requirement::after(bound)).await.unwrap();
        assert!(checked.current_after() > loaded);
        assert_eq!(count(&log, "read_if_modified"), 1);
        clear(&log);

        let restored = typed.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(restored.current_after(), checked.current_after());
        assert!(log.lock().unwrap().is_empty());
        drop(typed);
        store.shutdown().await;
    }

    /// Returns a path that the decoded cache puts in the shard of `path`.
    fn path_in_shard_of(path: &str) -> String {
        let shards = glassdb_concurr::shard::count();
        let shard =
            |path: &str| crate::cache::shard_index(ObjectKey::from(path).object_path(), shards);
        (0..)
            .map(|index| format!("q{index}"))
            .find(|candidate| shard(candidate) == shard(path))
            .unwrap()
    }

    /// Opens a store over a backend with `p` and a path in its shard, with a
    /// decoded cache that holds about one small state in each shard.
    async fn one_state_store(
        directory: &TempDir,
    ) -> (
        TypedCachedStore<Bytes>,
        CachedStore,
        PersistentCache,
        String,
        OpLog,
    ) {
        let (erased, log) = recorded_backend_with_p().await;
        let neighbor = path_in_shard_of("p");
        erased
            .write_if_not_exists(&neighbor, b"q".to_vec())
            .await
            .unwrap();
        let shards = glassdb_concurr::shard::count();
        let (store, _, cache) = persistent_store_sized(directory, erased, 160 * shards).await;
        (store.typed(), store, cache, neighbor, log)
    }

    #[tokio::test]
    async fn an_evicted_state_that_reads_use_goes_to_the_persistent_cache() {
        let directory = TempDir::new().unwrap();
        let (typed, store, cache, neighbor, log) = one_state_store(&directory).await;
        let old = typed.read("p", Requirement::ANY).await.unwrap();
        let written = typed
            .replace(&old, v(b"two"))
            .await
            .unwrap()
            .into_receipt()
            .unwrap()
            .into_installed();
        assert!(cache.lookup(Arc::from("p")).await.is_none());
        // A hit in the decoded cache shows that reads use the path.
        typed.read("p", Requirement::ANY).await.unwrap();

        // A read of another path of its shard evicts the written state.
        typed.read(&neighbor, Requirement::ANY).await.unwrap();
        let persisted = cache.lookup(Arc::from("p")).await.unwrap();
        assert_eq!(persisted.body, b"two");
        assert_eq!(persisted.evidence.start, written.evidence.start());
        clear(&log);

        let restored = typed.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(restored.value().unwrap().as_slice(), b"two");
        assert!(restored.same_state(&written));
        assert_eq!(restored.evidence.start(), written.evidence.start());
        assert!(log.lock().unwrap().is_empty());
        drop(typed);
        store.shutdown().await;
    }

    #[tokio::test]
    async fn an_evicted_state_that_no_read_used_stays_out_of_the_persistent_cache() {
        let directory = TempDir::new().unwrap();
        let (typed, store, cache, neighbor, _) = one_state_store(&directory).await;
        let old = typed.read("p", Requirement::ANY).await.unwrap();
        assert!(typed.replace(&old, v(b"two")).await.unwrap().is_applied());

        typed.read(&neighbor, Requirement::ANY).await.unwrap();
        assert!(cache.lookup(Arc::from("p")).await.is_none());
        drop(typed);
        store.shutdown().await;
    }

    #[tokio::test]
    async fn mutation_invalidates_a_persisted_body_without_admitting_the_write() {
        let directory = TempDir::new().unwrap();
        let backend = Arc::new(MemoryBackend::new());
        backend
            .write_if_not_exists("p", b"one".to_vec())
            .await
            .unwrap();
        let recorded = Arc::new(RecordingBackend::new(backend));
        let log = recorded.log();
        let erased: Arc<dyn Backend> = recorded;

        let (first, _) = persistent_store(&directory, erased.clone()).await;
        let first_typed: TypedCachedStore<Bytes> = first.typed();
        let old = first_typed.read("p", Requirement::ANY).await.unwrap();
        let changed = first_typed.replace(&old, v(b"two")).await.unwrap();
        assert!(changed.is_applied());
        drop(first_typed);
        first.shutdown().await;
        drop(first);
        clear(&log);

        let (reopened, _) = persistent_store(&directory, erased).await;
        let typed: TypedCachedStore<Bytes> = reopened.typed();
        let loaded = typed.read("p", Requirement::ANY).await.unwrap();
        assert_eq!(loaded.value().unwrap().as_slice(), b"two");
        assert!(loaded.current_after() > SequencePoint::default());
        assert_eq!(count(&log, "read"), 1);
        assert_eq!(count(&log, "read_if_modified"), 0);
        let stats = reopened.cache_stats_and_reset();
        assert_eq!(stats.l2_hits, 0, "cache stats: {stats:?}");
        assert_eq!(stats.l2_misses, 1, "cache stats: {stats:?}");

        drop(typed);
        reopened.shutdown().await;
    }
}
