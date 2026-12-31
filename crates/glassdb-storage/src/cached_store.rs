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
mod kept;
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
use kept::KeptRevisions;
pub use kept::KeptState;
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

// Fixture: cached-store protocol tests use arbitrary opaque keys.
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

// Fixture: lets tests pass a `&String` key.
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
    /// The states that snapshots use.
    kept: KeptRevisions,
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
        let kept = KeptRevisions::default();
        let persistent = PersistentBridge::new(persistent, coordinator.clone(), kept.clone());
        let metrics = persistent
            .metrics()
            .unwrap_or_else(|| Arc::new(CacheMetrics::new()));
        let sink = persistent
            .is_configured()
            .then(|| Arc::new(persistent.clone()) as Arc<dyn EvictionSink>);
        let cache = DecodedCache::new(max_size, sink);
        let earlier = EarlierStates::new(cache.clone(), ViewFloors::default(), kept.clone());
        CachedStore {
            inner: Arc::new(Inner {
                backend,
                latest: LatestStates::new(cache, earlier.clone(), timeline.clone()),
                earlier,
                kept,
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

    /// Implements [`TypedCachedStore::delete_immutable`].
    async fn delete_immutable<C: Codec>(&self, key: &ObjectKey) -> Result<(), StorageError> {
        let inner = &self.inner;
        let permit = inner.coordinator.acquire(key.encoded()).await;
        let mut cached = inner.latest.present_seed::<C>(key, None)?;
        if cached.is_none() {
            let persistent = &inner.persistent;
            cached = persistent
                .load::<C>(&inner.latest, key, permit.state())
                .await;
        }
        if let Some(cached) = cached {
            let revision = cached.revision().backend();
            match inner.backend.delete_if(key.as_str(), revision).await {
                Ok(()) | Err(BackendError::NotFound) => return Ok(()),
                // Another create of the same state has another revision.
                Err(BackendError::Precondition) => {}
                Err(error) => return Err(error.into()),
            }
        }
        let current = match inner.backend.read(key.as_str()).await {
            Ok(current) => current.revision,
            Err(BackendError::NotFound) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        match inner.backend.delete_if(key.as_str(), &current).await {
            Ok(()) | Err(BackendError::NotFound | BackendError::Precondition) => Ok(()),
            Err(error) => Err(error.into()),
        }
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

    /// Keeps the state of `observed` in the cache tiers until the result drops,
    /// also after a newer state replaces it (ADR-133). Returns `None` for an
    /// absence.
    pub(crate) fn keep(&self, observed: &Observation<C::Value>) -> Option<KeptState<C::Value>> {
        KeptState::new::<C>(&self.store, observed)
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

    /// Deletes the object at `path`, if there is one, only from the backend. The
    /// cache does not change, so it can still have the state. The path must
    /// never name another state, so that the cached one stays correct.
    pub(crate) async fn delete_immutable(
        &self,
        path: impl Into<ObjectKey>,
    ) -> Result<(), StorageError> {
        let key = path.into();
        Self::check_path(&key)?;
        self.store.delete_immutable::<C>(&key).await
    }
}

fn same_observed_state<V>(left: &Observation<V>, right: &Observation<V>) -> bool {
    left.key == right.key && left.revision == right.revision
}

#[cfg(test)]
mod tests;
