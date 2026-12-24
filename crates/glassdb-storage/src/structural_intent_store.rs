//! Typed persistence for structural intents.

use std::sync::Arc;

use glassdb_backend as backend;
use glassdb_data::{DbPrefix, ObjectPath, StructuralIntentId, TxId};

use crate::cached_store::{CachedStore, CasResult, Codec, NoParts, Observation, Requirement};
use crate::error::StorageError;
use crate::structural_intent::StructuralIntent;

const STRUCTURAL_LIST_PAGE_SIZE: usize = 128;

/// Reads and compare-and-swaps structural intents for split recovery.
#[derive(Clone)]
pub struct StructuralIntentStore {
    structural_intents: crate::cached_store::TypedCachedStore<StructuralIntent>,
}

/// One bounded page of structural recovery observations.
pub struct StructuralIntentPage {
    pub intents: Vec<(StructuralIntentId, Observation<StructuralIntent>)>,
    pub next: Option<backend::ListCursor>,
}

impl Codec for StructuralIntent {
    type Value = StructuralIntent;
    type Parts = NoParts;

    fn decode(path: &ObjectPath, body: &[u8]) -> Result<Self::Value, StorageError> {
        let ObjectPath::StructuralIntent { db_prefix, .. } = path else {
            return Err(non_structural_path());
        };
        let intent = StructuralIntent::decode(db_prefix, body)?;
        validate_structural_intent_path(path, &intent)?;
        Ok(intent)
    }

    fn encode(path: &ObjectPath, intent: &Self::Value) -> Result<Vec<u8>, StorageError> {
        validate_structural_intent_path(path, intent)?;
        Ok(intent.encode())
    }

    fn size(intent: &Self::Value) -> usize {
        intent.encode().len()
    }

    fn accepts(path: &ObjectPath) -> bool {
        matches!(path, ObjectPath::StructuralIntent { .. })
    }

    fn name() -> &'static str {
        "structural intent"
    }
}

impl StructuralIntentStore {
    /// Creates a structural-intent store over `objects`.
    pub fn new(objects: CachedStore) -> Self {
        Self {
            structural_intents: objects.typed(),
        }
    }

    /// Creates a structural intent and returns its exact observation.
    pub async fn write(
        &self,
        db_prefix: &DbPrefix,
        intent_id: &StructuralIntentId,
        intent: &StructuralIntent,
    ) -> Result<Observation<StructuralIntent>, StorageError> {
        let path = ObjectPath::StructuralIntent {
            db_prefix: db_prefix.clone(),
            participant: intent.participant_id,
            intent_id: *intent_id,
        };
        match self
            .structural_intents
            .create(path, None, Arc::new(intent.clone()))
            .await
        {
            Ok(CasResult::Applied(receipt)) => Ok(receipt.into_installed()),
            Ok(CasResult::Rejected) => Err(StorageError::Precondition),
            Err(e) => Err(e),
        }
    }

    /// Conditionally advances an exact split intent.
    pub async fn update(
        &self,
        expected: &Observation<StructuralIntent>,
        intent: &StructuralIntent,
    ) -> Result<Option<Observation<StructuralIntent>>, StorageError> {
        match self
            .structural_intents
            .replace(expected, Arc::new(intent.clone()))
            .await
        {
            Ok(CasResult::Applied(receipt)) => Ok(Some(receipt.into_installed())),
            Ok(CasResult::Rejected) | Err(StorageError::NotFound) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Discovers all structural recovery candidates.
    ///
    /// Uses the same evidence rules as [`Self::discover_page`]: present bodies
    /// are candidates, and only absence must meet `requirement`.
    pub async fn discover(
        &self,
        db_prefix: &DbPrefix,
        requirement: Requirement,
    ) -> Result<Vec<(StructuralIntentId, Observation<StructuralIntent>)>, StorageError> {
        let prefix = ObjectPath::structural_intents_prefix(db_prefix);
        self.discover_under(&prefix, requirement).await
    }

    /// Discovers one page of structural recovery candidates.
    ///
    /// Present bodies may carry any cached evidence. A listed body observed as
    /// absent must satisfy `requirement`. This avoids indefinitely
    /// skipping a created intent when callers advance the bound between passes.
    /// Recovery must cancel or delete Preparing at its exact revision and classify Ready
    /// under a barrier captured after observing it. Discovery does not establish
    /// that a present candidate still exists or advance its evidence.
    pub async fn discover_page(
        &self,
        db_prefix: &DbPrefix,
        cursor: Option<&backend::ListCursor>,
        requirement: Requirement,
    ) -> Result<StructuralIntentPage, StorageError> {
        let prefix = ObjectPath::structural_intents_prefix(db_prefix);
        self.read_page(&prefix, cursor, requirement).await
    }

    /// Discovers recovery candidates owned by `participant`.
    ///
    /// Uses the same evidence rules as [`Self::discover_page`]: present bodies
    /// are candidates, and only absence must meet `requirement`.
    pub async fn discover_for_participant(
        &self,
        db_prefix: &DbPrefix,
        participant: &TxId,
        requirement: Requirement,
    ) -> Result<Vec<(StructuralIntentId, Observation<StructuralIntent>)>, StorageError> {
        let prefix = ObjectPath::participant_structural_intents_prefix(db_prefix, participant);
        self.discover_under(&prefix, requirement).await
    }

    /// Deletes the exact observed structural intent, converging if it is missing.
    pub async fn delete(
        &self,
        expected: &Observation<StructuralIntent>,
    ) -> Result<(), StorageError> {
        self.structural_intents.delete(expected).await?;
        Ok(())
    }

    async fn discover_under(
        &self,
        prefix: &str,
        requirement: Requirement,
    ) -> Result<Vec<(StructuralIntentId, Observation<StructuralIntent>)>, StorageError> {
        let mut cursor = None;
        let mut intents = Vec::new();
        loop {
            let page = self.read_page(prefix, cursor.as_ref(), requirement).await?;
            intents.extend(page.intents);
            match page.next {
                Some(next) => cursor = Some(next),
                None => return Ok(intents),
            }
        }
    }

    async fn read_page(
        &self,
        prefix: &str,
        cursor: Option<&backend::ListCursor>,
        requirement: Requirement,
    ) -> Result<StructuralIntentPage, StorageError> {
        let page = self
            .structural_intents
            .list(
                prefix,
                cursor,
                backend::ListLimit::new(STRUCTURAL_LIST_PAGE_SIZE).unwrap(),
            )
            .await?;
        let mut intents = Vec::new();
        for path in page.objects {
            let ObjectPath::StructuralIntent { intent_id, .. } = path.object_path() else {
                return Err(StorageError::other(
                    "structural listing returned a non-structural path",
                ));
            };
            let intent_id = *intent_id;
            // Proof for a present body: stable fact (no reuse, one-way states).
            // A stale preparing state can only delay help, and a deletion checks
            // the exact observed revision.
            let mut observed = self
                .structural_intents
                .read(path.clone(), Requirement::ANY)
                .await?;
            if !observed.exists() && !observed.satisfies(requirement) {
                // LIST can name an intent hidden by an older cached absence.
                // The caller's bound must also govern a decision to omit it.
                observed = self.structural_intents.read(path, requirement).await?;
            }
            if observed.exists() {
                intents.push((intent_id, observed));
            }
        }
        Ok(StructuralIntentPage {
            intents,
            next: page.next,
        })
    }
}

fn validate_structural_intent_path(
    path: &ObjectPath,
    intent: &StructuralIntent,
) -> Result<(), StorageError> {
    let ObjectPath::StructuralIntent {
        db_prefix,
        participant,
        ..
    } = path
    else {
        return Err(non_structural_path());
    };
    if participant != &intent.participant_id {
        return Err(StorageError::other(
            "structural-intent path does not match its participant",
        ));
    }
    if db_prefix != intent.collection.db_prefix_component() {
        return Err(StorageError::other(
            "structural-intent path does not match its database prefix",
        ));
    }
    Ok(())
}

fn non_structural_path() -> StorageError {
    StorageError::other("structural intent has a non-structural path")
}

#[cfg(test)]
mod tests;
