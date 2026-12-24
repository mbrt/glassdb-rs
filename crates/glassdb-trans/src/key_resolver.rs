//! Logical key and range resolution over the B-link tree.
//!
//! Routing and scan composition live here; transaction-dependent interpretation
//! of loaded nodes and entries belongs to
//! [`KeyStateResolver`](crate::key_state_resolver::KeyStateResolver).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

use glassdb_concurr::map_all_bounded;
use glassdb_data::{CollectionAddress, LogicalKey, TxId};
use glassdb_storage::{LeafEntry, Requirement, RoutedLeaf, StorageError, TreeRouter, WalkExtent};

use crate::access::{LeafCoverage, ScanAccess, ScanEvidence, ScanMutation, ScanRange};
use crate::error::{TransError, trans_to_storage};
use crate::key_state_resolver::ObservationUse;
use crate::key_state_resolver::PendingHolders;
use crate::key_state_resolver::{KeyStateResolver, WriterResolution};
use crate::monitor::KeyCommitStatus;

/// The result of a phantom-safe scan: the live keys in key order, the covered
/// leaves' membership dependencies, and the effective page frontier.
#[derive(Debug, Clone)]
pub struct ScanResult {
    evidence: ScanEvidence,
}

/// The effective writer and routed-leaf generation for one point access.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EffectivePointAccessState {
    pub(crate) writer: Option<TxId>,
    pub(crate) membership_generation: u64,
}

impl ScanResult {
    /// Returns the live keys surfaced by the scan.
    pub fn keys(&self) -> &[Vec<u8>] {
        self.evidence.keys()
    }

    /// Converts this result into the access record required for validation.
    pub fn into_access(
        self,
        collection: CollectionAddress,
        range: ScanRange,
        overlay: Vec<ScanMutation>,
    ) -> ScanAccess {
        ScanAccess::new(collection, range, overlay, self.evidence)
    }

    pub(crate) fn new(evidence: ScanEvidence) -> Self {
        Self { evidence }
    }
}

/// Resolves logical keys and ranges through the B-link tree.
#[derive(Clone)]
pub(crate) struct KeyResolver {
    router: TreeRouter,
    state: KeyStateResolver,
    parallelism: NonZeroUsize,
}

impl KeyResolver {
    /// Creates key resolution over a tree router and loaded-state resolver.
    pub(crate) fn new(
        router: TreeRouter,
        state: KeyStateResolver,
        parallelism: NonZeroUsize,
    ) -> Self {
        Self {
            router,
            state,
            parallelism,
        }
    }

    /// Resolves one bounded, forward page of a transaction body and its
    /// membership dependencies. `cap` is an optional inclusive validation
    /// frontier that prevents a limited-page recheck from reading beyond the
    /// range already protected. The scan does not wait for a pending drop
    /// (ADR-118).
    pub(crate) async fn scan_keys(
        &self,
        collection: &CollectionAddress,
        range: &ScanRange,
        overlay: &[ScanMutation],
        own_lock_holder: Option<&TxId>,
        cap: Option<&[u8]>,
    ) -> Result<ScanResult, StorageError> {
        // Proof: later validation. A transaction scan retains every covered
        // leaf and validates those observations after its validation barrier.
        // A missing route is an error that can come from a cached absence.
        // The caller proves it, as `BodyReader::scan` does.
        self.scan_keys_at(
            collection,
            range,
            overlay,
            own_lock_holder,
            cap,
            PendingHolders::Skip,
            Requirement::ANY,
        )
        .await
    }

    /// Returns the committed value a resolved writer recorded for `key`, from
    /// a status read that reaches `requirement`.
    pub(crate) async fn committed_value(
        &self,
        key: &LogicalKey,
        writer: &TxId,
        requirement: Requirement,
    ) -> Result<KeyCommitStatus, TransError> {
        self.state.committed_value(key, writer, requirement).await
    }

    /// Resolves a page and all dependent transaction states against one shared
    /// freshness requirement. `pending` tells what to do with a pending drop
    /// intent, as in [`KeyStateResolver::ensure_collection_live`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn scan_keys_at(
        &self,
        collection: &CollectionAddress,
        range: &ScanRange,
        overlay: &[ScanMutation],
        own_lock_holder: Option<&TxId>,
        cap: Option<&[u8]>,
        pending: PendingHolders,
        requirement: Requirement,
    ) -> Result<ScanResult, StorageError> {
        let mut requirement = requirement;
        loop {
            let result: Result<ScanResult, TransError> = async {
                let Some(mut loc) = self
                    .router
                    .first_leaf_at(collection, &range.start, requirement)
                    .await
                    .map_err(|error| error.classify_collection_absence(collection))?
                else {
                    return Err(StorageError::NotFound
                        .classify_collection_absence(collection)
                        .into());
                };

                if range.is_empty() {
                    return Ok(ScanResult::new(ScanEvidence::new(
                        Vec::new(),
                        Vec::new(),
                        Some(range.start.clone()),
                    )));
                }

                let mut overlay: BTreeMap<Vec<u8>, bool> = overlay
                    .iter()
                    .filter(|mutation| Self::in_scan_window(range, &mutation.key, cap))
                    .map(|mutation| (mutation.key.clone(), mutation.present))
                    .collect();
                let mut keys = Vec::new();
                let mut covered = Vec::new();
                // Entries below the end of the previous live leaf belong to it:
                // a merge target holds copies of them until the drain (ADR-073).
                let mut floor: Option<Vec<u8>> = None;
                let extent = if range.limit.is_some() {
                    WalkExtent::CanStopEarly
                } else {
                    WalkExtent::WholeRange
                };
                let end = cap.or(range.end.as_deref());
                let mut walk = self
                    .router
                    .walk_leaves(collection, end, extent, requirement);

                loop {
                    let coverage = self
                        .leaf_coverage(&loc, own_lock_holder, pending, requirement)
                        .await?;
                    let node = loc
                        .node()
                        .ok_or_else(|| StorageError::other("existing leaf has no decoded node"))?;
                    let leaf = node
                        .as_leaf()
                        .ok_or_else(|| StorageError::other("leaf scan reached a non-leaf node"))?;
                    let mut candidates: BTreeSet<Vec<u8>> = leaf
                        .entries()
                        .filter(|entry| {
                            floor
                                .as_deref()
                                .is_none_or(|floor| entry.key.as_slice() >= floor)
                        })
                        .filter(|entry| Self::in_scan_window(range, &entry.key, cap))
                        .map(|entry| entry.key.clone())
                        .collect();
                    let overlay_keys: Vec<Vec<u8>> = overlay
                        .keys()
                        .take_while(|key| node.covers(key))
                        .cloned()
                        .collect();
                    let leaf_overlay: BTreeMap<Vec<u8>, bool> = overlay_keys
                        .into_iter()
                        .map(|key| {
                            let present = overlay
                                .remove(&key)
                                .expect("overlay key was selected from the map");
                            (key, present)
                        })
                        .collect();
                    candidates.extend(leaf_overlay.keys().cloned());

                    for key in candidates {
                        let present = match leaf_overlay.get(key.as_slice()) {
                            Some(present) => *present,
                            None => {
                                let logical_key = LogicalKey::new(collection.clone(), &key);
                                match leaf.lookup(&key) {
                                    None => false,
                                    Some(entry) => {
                                        self.state
                                            .key_exists(
                                                &logical_key,
                                                node,
                                                entry,
                                                own_lock_holder,
                                                requirement,
                                            )
                                            .await?
                                    }
                                }
                            }
                        };
                        if !present {
                            continue;
                        }
                        keys.push(key);
                        if range.limit.is_some_and(|limit| keys.len() == limit) {
                            covered.push(coverage);
                            let frontier = keys.last().cloned();
                            return Ok(ScanResult::new(ScanEvidence::new(keys, covered, frontier)));
                        }
                    }
                    covered.push(coverage);

                    let Some(next) = walk
                        .next(&loc)
                        .await
                        .map_err(|error| error.classify_collection_absence(collection))?
                    else {
                        break;
                    };
                    floor = node.high_key().map(<[u8]>::to_vec);
                    loc = next;
                }

                let frontier = cap.map(<[u8]>::to_vec).or_else(|| range.end.clone());
                Ok(ScanResult::new(ScanEvidence::new(keys, covered, frontier)))
            }
            .await;
            match result {
                Err(TransError::ValidateRetry(fresh)) => {
                    requirement = requirement.stricter(fresh);
                    glassdb_concurr::rt::yield_now().await;
                }
                result => return result.map_err(trans_to_storage),
            }
        }
    }

    /// Loads only a scan's physical validation dependencies, without resolving
    /// the leaf entries themselves.
    pub(crate) async fn scan_coverage(
        &self,
        collection: &CollectionAddress,
        range: &ScanRange,
        frontier: Option<&[u8]>,
        own_lock_holder: Option<&TxId>,
        requirement: Requirement,
    ) -> Result<Vec<LeafCoverage>, StorageError> {
        let mut requirement = requirement;
        loop {
            let result = self
                .scan_coverage_at(collection, range, frontier, own_lock_holder, requirement)
                .await;
            match result {
                // A leaf state older than a blind wound of its drop intent
                // holder is checked again after the wound (ADR-104).
                Err(TransError::ValidateRetry(fresh)) => {
                    requirement = requirement.stricter(fresh);
                    glassdb_concurr::rt::yield_now().await;
                }
                result => return result.map_err(trans_to_storage),
            }
        }
    }

    async fn scan_coverage_at(
        &self,
        collection: &CollectionAddress,
        range: &ScanRange,
        frontier: Option<&[u8]>,
        own_lock_holder: Option<&TxId>,
        requirement: Requirement,
    ) -> Result<Vec<LeafCoverage>, TransError> {
        // Only the leaves are validation dependencies. The descent checks the
        // leaf that a cached index node routes to, and moves right from it
        // until the leaf covers the key (ADR-031, ADR-073). So a check of
        // each index node only adds a backend read to each validation.
        let mut leaf = self
            .router
            .route_key_checking_leaf(collection, &range.start, requirement)
            .await
            .map_err(|error| error.classify_collection_absence(collection))?;
        if range.is_empty() {
            return Ok(Vec::new());
        }
        let mut covered = Vec::new();
        let mut walk =
            self.router
                .walk_leaves(collection, frontier, WalkExtent::WholeRange, requirement);
        loop {
            covered.push(
                self.leaf_coverage(
                    &leaf,
                    own_lock_holder,
                    PendingHolders::ProveOrWait,
                    requirement,
                )
                .await?,
            );
            let Some(next) = walk
                .next(&leaf)
                .await
                .map_err(|error| error.classify_collection_absence(collection))?
            else {
                return Ok(covered);
            };
            leaf = next;
        }
    }

    async fn leaf_coverage(
        &self,
        loc: &RoutedLeaf,
        own_lock_holder: Option<&TxId>,
        pending: PendingHolders,
        requirement: Requirement,
    ) -> Result<LeafCoverage, TransError> {
        let node = loc.node();
        if let Some(node) = node {
            self.state
                .ensure_collection_live(node, pending, requirement)
                .await?;
        }
        let pending_membership = match node {
            Some(node) => {
                self.state
                    .pending_membership(node, own_lock_holder, requirement)
                    .await?
            }
            None => Vec::new(),
        };
        Ok(LeafCoverage {
            path: loc.path.to_string().into(),
            membership_generation: node.map_or(0, |node| node.locks().membership_generation()),
            pending_membership,
            observation: loc.observation.clone(),
        })
    }

    /// Resolves effective writers and routed-leaf generations against one
    /// shared freshness requirement.
    pub(crate) async fn effective_point_states(
        &self,
        keys: &[LogicalKey],
        own_lock_holder: Option<&TxId>,
        requirement: Requirement,
    ) -> Result<Vec<EffectivePointAccessState>, StorageError> {
        let mut requirement = requirement;
        loop {
            let result: Result<Vec<EffectivePointAccessState>, TransError> = async {
                let items = keys
                    .iter()
                    .cloned()
                    .enumerate()
                    .map(|(ordinal, key)| (key.clone(), (ordinal, key)))
                    .collect::<Vec<_>>();
                let groups = self
                    .router
                    .route_keys_checking_leaf(items, requirement)
                    .await?;

                let group_results = map_all_bounded(groups, self.parallelism, |group| async move {
                    let first_ordinal = group
                        .keys
                        .first()
                        .map(|(_, (ordinal, _))| *ordinal)
                        .expect("a routed leaf group has at least one key");
                    let Some(node) = group.node() else {
                        return vec![(
                            first_ordinal,
                            Err(TransError::other("routed leaf has no decoded node")),
                        )];
                    };
                    if let Err(error) = self
                        .state
                        .ensure_collection_live(node, PendingHolders::ProveOrWait, requirement)
                        .await
                    {
                        return vec![(first_ordinal, Err(error))];
                    }
                    let membership_generation = node.locks().membership_generation();
                    let leaf = match node.as_leaf() {
                        Some(leaf) => leaf,
                        None => {
                            return vec![(
                                first_ordinal,
                                Err(TransError::other(
                                    "descent grouped keys under a non-leaf node",
                                )),
                            )];
                        }
                    };

                    let mut results = Vec::with_capacity(group.keys.len());
                    for (raw_key, (ordinal, key)) in &group.keys {
                        let resolved = self
                            .state
                            .resolve_effective(
                                key,
                                leaf.lookup(raw_key),
                                own_lock_holder,
                                requirement,
                                ObservationUse::Read,
                            )
                            .await
                            .map(|resolved| resolved.into_writer());
                        match resolved {
                            Ok(resolved) => results.push((
                                *ordinal,
                                Ok(EffectivePointAccessState {
                                    writer: resolved.writer,
                                    membership_generation,
                                }),
                            )),
                            Err(error) => {
                                results.push((*ordinal, Err(error)));
                                break;
                            }
                        }
                    }
                    results
                })
                .await;

                let mut states = std::iter::repeat_with(|| None)
                    .take(keys.len())
                    .collect::<Vec<_>>();
                let mut errors = Vec::new();
                for (ordinal, result) in group_results.into_iter().flatten() {
                    match result {
                        Ok(state) => states[ordinal] = Some(state),
                        Err(error) => errors.push((ordinal, error)),
                    }
                }
                if let Some((_, error)) = errors.into_iter().min_by_key(|(ordinal, _)| *ordinal) {
                    return Err(error);
                }
                Ok(states
                    .into_iter()
                    .map(|state| state.expect("every point key has a validation state"))
                    .collect())
            }
            .await;
            match result {
                Err(TransError::ValidateRetry(fresh)) => {
                    requirement = requirement.stricter(fresh);
                    glassdb_concurr::rt::yield_now().await;
                }
                result => return result.map_err(trans_to_storage),
            }
        }
    }

    /// Resolves `key` to its routed leaf and effective writer.
    /// An absent key resolves to no writer.
    ///
    /// `requirement` is forwarded to the descent and checks only the terminal
    /// leaf. A transaction body read passes [`Requirement::ANY`], because
    /// validation checks the read later. A retry passes a stricter
    /// requirement, for example after a reclaimed transaction record.
    pub(crate) async fn resolve_key(
        &self,
        key: &LogicalKey,
        requirement: Requirement,
    ) -> Result<(WriterResolution, RoutedLeaf), TransError> {
        let mut requirement = requirement;
        loop {
            let result: Result<_, TransError> = async {
                let loc = self.locate_key(key, requirement).await?;
                let writer = self
                    .state
                    .resolve_effective(
                        key,
                        Self::entry_at(&loc, key.key())?,
                        None,
                        requirement,
                        ObservationUse::Read,
                    )
                    .await?
                    .into_writer();
                Ok((writer, loc))
            }
            .await;
            match result {
                Err(TransError::ValidateRetry(fresh)) => {
                    requirement = requirement.stricter(fresh);
                    glassdb_concurr::rt::yield_now().await;
                }
                result => return result,
            }
        }
    }

    async fn locate_key(
        &self,
        key: &LogicalKey,
        requirement: Requirement,
    ) -> Result<RoutedLeaf, TransError> {
        // Right links correct stale split routes, and the terminal leaf or the
        // absent node meets the caller's requirement. At `ANY`, the caller
        // proves a negative route, as `Reader::read` does. The same applies to
        // batched point routing above.
        let loc = self
            .router
            .route_key_checking_leaf(key.collection(), key.key(), requirement)
            .await
            .map_err(|error| error.classify_collection_absence(key.collection()))?;
        // A body read does not wait for a pending drop (ADR-118).
        if let Some(node) = loc.node() {
            self.state
                .ensure_collection_live(node, PendingHolders::Skip, requirement)
                .await?;
        }
        Ok(loc)
    }

    fn entry_at<'a>(
        loc: &'a RoutedLeaf,
        raw_key: &[u8],
    ) -> Result<Option<&'a LeafEntry>, TransError> {
        let leaf = loc
            .node()
            .map(|node| {
                node.as_leaf()
                    .ok_or_else(|| TransError::other("descent resolved a non-leaf node"))
            })
            .transpose()?;
        Ok(leaf.and_then(|leaf| leaf.lookup(raw_key)))
    }

    fn in_scan_window(range: &ScanRange, key: &[u8], cap: Option<&[u8]>) -> bool {
        range.contains(key) && cap.is_none_or(|cap| key <= cap)
    }
}

#[cfg(test)]
mod tests;
