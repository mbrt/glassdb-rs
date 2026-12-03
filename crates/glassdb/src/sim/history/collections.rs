//! Public collection operations and their independent sequential specification.

use super::{HistoryAction, HistoryTx};
use crate::{Collection, Error, Transaction};

pub(super) const COLLECTION_SLOTS: usize = 2;
const CHILD_NAME: &[u8] = b"nested";
const VALUE_KEY: &[u8] = b"value";
/// Keys that hold a copy of the value of their collection. With the value,
/// they are more keys than one leaf of the tiny node size policy holds, so a
/// collection splits before a drop fences its nodes. A read checks that the
/// copies agree with the value, so a partial commit of one collection shows.
const COPY_KEYS: [&[u8]; 3] = [b"value-copy-0", b"value-copy-1", b"value-copy-2"];

pub(super) type Catalog = [Option<CollectionState>; COLLECTION_SLOTS];

#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct CollectionState {
    pub(super) value: Option<u8>,
    pub(super) child: Option<Option<u8>>,
}

/// One operation on a collection name shared by every history client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryCollectionOp {
    /// Create a collection, accepting AlreadyExists as an observed result.
    Create,
    /// Create a collection if needed and observe whether it was created.
    CreateIfAbsent,
    /// Create a collection if needed and write its value.
    Write(u8),
    /// Read collection existence, contents, and child membership.
    Read,
    /// Drop a collection, accepting NotFound and NotEmpty as observed results.
    Drop,
    /// Ensure the parent exists and strictly create its child.
    CreateNested,
    /// Ensure the parent and child exist and write the child's value.
    WriteNested(u8),
    /// Drop the child, accepting NotFound as an observed result.
    DropNested,
    /// Open the collection, read its value, and write a new one, with no
    /// listing, so that only the key accesses protect the binding.
    Update(u8),
    /// Open the child through its parent, read its value, and write a new
    /// one, with no listing.
    UpdateNested(u8),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CollectionOutcome {
    Applied,
    Created(bool),
    AlreadyExists,
    NotFound,
    NotEmpty,
}

/// The observations made by one collection instruction within a body execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CollectionStep {
    pub(super) slot: u8,
    pub(super) operation: HistoryCollectionOp,
    pub(super) before: Option<CollectionState>,
    pub(super) after: Option<CollectionState>,
    pub(super) members_before: Vec<u8>,
    pub(super) members_after: Vec<u8>,
    pub(super) outcome: CollectionOutcome,
}

/// The observations of an update, which reads one value and lists nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CollectionUpdate {
    pub(super) slot: u8,
    pub(super) operation: HistoryCollectionOp,
    /// The value that the update read, or `None` if it found no collection.
    pub(super) before: Option<Option<u8>>,
}

impl CollectionUpdate {
    pub(super) fn apply(&self, catalog: &mut Catalog) -> Result<(), String> {
        let state = catalog
            .get_mut(self.slot as usize)
            .ok_or_else(|| format!("invalid collection slot {}", self.slot))?;
        let current = match self.operation {
            HistoryCollectionOp::UpdateNested(_) => {
                state.as_ref().and_then(|collection| collection.child)
            }
            _ => state.as_ref().map(|collection| collection.value),
        };
        if current != self.before {
            return Err(format!(
                "collection {} update read {:?}, expected {current:?}",
                self.slot, self.before
            ));
        }
        self.operation.apply(state);
        Ok(())
    }
}

impl CollectionStep {
    pub(super) fn apply(&self, catalog: &mut Catalog) -> Result<(), String> {
        if self.members_before != membership(catalog) {
            return Err(format!(
                "collection listing {:?} disagrees with {catalog:?}",
                self.members_before
            ));
        }
        let state = catalog
            .get_mut(self.slot as usize)
            .ok_or_else(|| format!("invalid collection slot {}", self.slot))?;
        if *state != self.before {
            return Err(format!(
                "collection {} read {:?}, expected {state:?}",
                self.slot, self.before
            ));
        }
        let outcome = self.operation.apply(state);
        if outcome != self.outcome || *state != self.after {
            return Err(format!(
                "collection {} returned {:?} with {:?}, expected {outcome:?} with {state:?}",
                self.slot, self.outcome, self.after
            ));
        }
        if self.members_after != membership(catalog) {
            return Err(format!(
                "collection listing {:?} disagrees with {catalog:?}",
                self.members_after
            ));
        }
        Ok(())
    }
}

impl HistoryCollectionOp {
    fn apply(self, state: &mut Option<CollectionState>) -> CollectionOutcome {
        use CollectionOutcome as O;
        match self {
            Self::Create if state.is_some() => O::AlreadyExists,
            Self::Create => {
                *state = Some(CollectionState::default());
                O::Applied
            }
            Self::CreateIfAbsent => {
                let created = state.is_none();
                state.get_or_insert_with(Default::default);
                O::Created(created)
            }
            Self::Write(value) => {
                state.get_or_insert_with(Default::default).value = Some(value);
                O::Applied
            }
            Self::Read => O::Applied,
            Self::Drop => match state {
                None => O::NotFound,
                Some(collection) if collection.child.is_some() => O::NotEmpty,
                Some(_) => {
                    *state = None;
                    O::Applied
                }
            },
            Self::CreateNested => {
                let parent = state.get_or_insert_with(Default::default);
                if parent.child.is_some() {
                    O::AlreadyExists
                } else {
                    parent.child = Some(None);
                    O::Applied
                }
            }
            Self::WriteNested(value) => {
                state.get_or_insert_with(Default::default).child = Some(Some(value));
                O::Applied
            }
            Self::DropNested => match state {
                Some(parent) if parent.child.is_some() => {
                    parent.child = None;
                    O::Applied
                }
                _ => O::NotFound,
            },
            Self::Update(value) => match state {
                Some(collection) => {
                    collection.value = Some(value);
                    O::Applied
                }
                None => O::NotFound,
            },
            Self::UpdateNested(value) => match state {
                Some(parent) if parent.child.is_some() => {
                    parent.child = Some(Some(value));
                    O::Applied
                }
                _ => O::NotFound,
            },
        }
    }
}

pub(super) async fn inspect_catalog(tx: &HistoryTx) -> Result<Catalog, Error> {
    let mut catalog = Catalog::default();
    let mut listings = Vec::new();
    for (slot, state) in catalog.iter_mut().enumerate() {
        let (observed, listed) = inspect(tx, slot as u8).await?;
        *state = observed;
        listings.push(listed);
    }
    let expected = membership(&catalog);
    crate::ensure_tx!(
        listings.iter().all(|listed| *listed == expected),
        Error::internal("history final catalog disagrees with listing")
    );
    Ok(catalog)
}

pub(super) async fn execute(
    tx: &HistoryTx,
    slot: u8,
    operation: HistoryCollectionOp,
) -> Result<HistoryAction, Error> {
    if let HistoryCollectionOp::Update(value) | HistoryCollectionOp::UpdateNested(value) = operation
    {
        let before = update(tx, slot, operation, value).await?;
        return Ok(HistoryAction::CollectionUpdate(CollectionUpdate {
            slot,
            operation,
            before,
        }));
    }
    let (before, members_before) = inspect(tx, slot).await?;
    let result = match operation {
        HistoryCollectionOp::Read => Ok(CollectionOutcome::Applied),
        _ => execute_change(tx.writer()?, slot, operation).await,
    };
    let outcome = match result {
        Ok(outcome) => outcome,
        Err(Error::AlreadyExists) => CollectionOutcome::AlreadyExists,
        Err(Error::NotFound) => CollectionOutcome::NotFound,
        Err(Error::NotEmpty) => CollectionOutcome::NotEmpty,
        Err(error) => return Err(error),
    };
    let (after, members_after) = inspect(tx, slot).await?;
    Ok(HistoryAction::Collection(CollectionStep {
        slot,
        operation,
        before,
        after,
        members_before,
        members_after,
        outcome,
    }))
}

/// Writes `value` to the collection of an update and returns the value that
/// it replaced, or `None` if the collection does not exist.
async fn update(
    tx: &HistoryTx,
    slot: u8,
    operation: HistoryCollectionOp,
    value: u8,
) -> Result<Option<Option<u8>>, Error> {
    let root = tx.root_collection();
    let mut collection = match tx.open_collection(&root, collection_name(slot)).await {
        Ok(collection) => collection,
        Err(Error::NotFound) => return Ok(None),
        Err(error) => return Err(error),
    };
    if matches!(operation, HistoryCollectionOp::UpdateNested(_)) {
        collection = match tx.open_collection(&collection, CHILD_NAME).await {
            Ok(child) => child,
            Err(Error::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
    }
    let before = read_value(tx, &collection).await?;
    write_value(tx.writer()?, &collection, value)?;
    Ok(Some(before))
}

fn collection_name(slot: u8) -> Vec<u8> {
    format!("history-shared-{slot}").into_bytes()
}

fn membership(catalog: &Catalog) -> Vec<u8> {
    catalog
        .iter()
        .enumerate()
        .filter_map(|(slot, state)| state.as_ref().map(|_| slot as u8))
        .collect()
}

fn write_value(tx: &Transaction, collection: &Collection, value: u8) -> Result<(), Error> {
    tx.write(collection, VALUE_KEY, &[value])?;
    for key in COPY_KEYS {
        tx.write(collection, key, &[value])?;
    }
    Ok(())
}

async fn read_value(tx: &HistoryTx, collection: &Collection) -> Result<Option<u8>, Error> {
    let value = tx.read(collection, VALUE_KEY).await?;
    for key in COPY_KEYS {
        let copy = tx.read(collection, key).await?;
        crate::ensure_tx!(
            copy == value,
            Error::internal(format!(
                "history collection copy {copy:?} disagrees with value {value:?}"
            ))
        );
    }
    match value {
        Some(value) if value.len() == 1 => Ok(Some(value[0])),
        None => Ok(None),
        Some(value) => Err(Error::internal(format!(
            "history collection has invalid value {value:?}"
        ))),
    }
}

async fn inspect(tx: &HistoryTx, slot: u8) -> Result<(Option<CollectionState>, Vec<u8>), Error> {
    let root = tx.root_collection();
    let name = collection_name(slot);
    let collection = match tx.open_collection(&root, &name).await {
        Ok(collection) => Some(collection),
        Err(Error::NotFound) => None,
        Err(error) => return Err(error),
    };
    let names: Vec<_> = tx
        .iter_collections(&root)
        .await?
        .map(|entry| entry.name)
        .collect();
    let members: Vec<_> = (0..COLLECTION_SLOTS as u8)
        .filter(|slot| names.contains(&collection_name(*slot)))
        .collect();
    let mut expected_names = vec![super::HISTORY_COLLECTION.to_vec()];
    expected_names.extend(members.iter().map(|slot| collection_name(*slot)));
    crate::ensure_tx!(
        names == expected_names && names.contains(&name) == collection.is_some(),
        Error::internal("history collection listing disagrees with lookup")
    );
    let Some(collection) = collection else {
        return Ok((None, members));
    };
    let value = read_value(tx, &collection).await?;
    let child = match tx.open_collection(&collection, CHILD_NAME).await {
        Ok(child) => Some(read_value(tx, &child).await?),
        Err(Error::NotFound) => None,
        Err(error) => return Err(error),
    };
    let children: Vec<_> = tx
        .iter_collections(&collection)
        .await?
        .map(|entry| entry.name)
        .collect();
    let expected: Vec<_> = child.iter().map(|_| CHILD_NAME.to_vec()).collect();
    crate::ensure_tx!(
        children == expected,
        Error::internal("history child listing disagrees with lookup")
    );
    Ok((Some(CollectionState { value, child }), members))
}

async fn execute_change(
    tx: &Transaction,
    slot: u8,
    operation: HistoryCollectionOp,
) -> Result<CollectionOutcome, Error> {
    use HistoryCollectionOp as C;
    let root = tx.root_collection();
    let name = collection_name(slot);
    match operation {
        C::Read | C::Update(_) | C::UpdateNested(_) => {
            return Err(Error::internal(
                "a read or an update is not a collection change",
            ));
        }
        C::Create => {
            tx.create_collection(&root, &name).await?;
        }
        C::CreateIfAbsent => {
            let (_, created) = tx.create_collection_if_absent(&root, &name).await?;
            return Ok(CollectionOutcome::Created(created));
        }
        C::Write(value) => {
            let (collection, _) = tx.create_collection_if_absent(&root, &name).await?;
            write_value(tx, &collection, value)?;
        }
        C::Drop => {
            let collection = tx.open_collection(&root, &name).await?;
            tx.drop_collection(&collection).await?;
        }
        C::CreateNested => {
            let (parent, _) = tx.create_collection_if_absent(&root, &name).await?;
            tx.create_collection(&parent, CHILD_NAME).await?;
        }
        C::WriteNested(value) => {
            let (parent, _) = tx.create_collection_if_absent(&root, &name).await?;
            let (child, _) = tx.create_collection_if_absent(&parent, CHILD_NAME).await?;
            write_value(tx, &child, value)?;
        }
        C::DropNested => {
            let parent = tx.open_collection(&root, &name).await?;
            let child = tx.open_collection(&parent, CHILD_NAME).await?;
            tx.drop_collection(&child).await?;
        }
    }
    Ok(CollectionOutcome::Applied)
}
