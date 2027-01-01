//! Pure exact-state model for transaction API programs.

use std::collections::BTreeSet;

use super::{API_COLLECTION_SLOTS, API_KEYS, ApiAction, ApiTransaction};

#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ApiChildModel {
    value: Option<u8>,
}

impl ApiChildModel {
    pub(super) fn new(value: Option<u8>) -> Self {
        Self { value }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ApiCollectionModel {
    value: Option<u8>,
    child: Option<ApiChildModel>,
}

impl ApiCollectionModel {
    pub(super) fn new(value: Option<u8>, child: Option<ApiChildModel>) -> Self {
        Self { value, child }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ApiModel {
    values: Vec<Option<u8>>,
    collections: Vec<Option<ApiCollectionModel>>,
}

impl ApiModel {
    pub(super) fn new() -> Self {
        Self {
            values: vec![None; API_KEYS],
            collections: vec![None; API_COLLECTION_SLOTS],
        }
    }

    pub(super) fn set_value(&mut self, key: usize, value: Option<u8>) {
        self.values[key] = value;
    }

    pub(super) fn set_collections(&mut self, collections: Vec<Option<ApiCollectionModel>>) {
        self.collections = collections;
    }

    fn apply(&mut self, action: &ApiAction) -> Result<(), ApiTransitionError> {
        match action {
            ApiAction::Read(_) | ApiAction::ReadCollection(_) | ApiAction::InspectCollections => {
                Ok(())
            }
            ApiAction::Write(key, value) => {
                self.values[*key] = Some(*value);
                Ok(())
            }
            ApiAction::Delete(key) => {
                self.values[*key] = None;
                Ok(())
            }
            ApiAction::CreateCollection(slot) => {
                if self.collections[*slot].is_some() {
                    Err(ApiTransitionError::AlreadyExists)
                } else {
                    self.collections[*slot] = Some(ApiCollectionModel::default());
                    Ok(())
                }
            }
            ApiAction::CreateCollectionIfAbsent(slot) => {
                self.collections[*slot].get_or_insert_with(Default::default);
                Ok(())
            }
            ApiAction::WriteCollection(slot, value) => {
                self.collections[*slot]
                    .get_or_insert_with(Default::default)
                    .value = Some(*value);
                Ok(())
            }
            ApiAction::CreateNestedCollection(slot) => {
                let collection = self.collections[*slot].get_or_insert_with(Default::default);
                if collection.child.is_some() {
                    Err(ApiTransitionError::AlreadyExists)
                } else {
                    collection.child = Some(ApiChildModel::default());
                    Ok(())
                }
            }
            ApiAction::WriteNestedCollection(slot, value) => {
                self.collections[*slot]
                    .get_or_insert_with(Default::default)
                    .child
                    .get_or_insert_with(Default::default)
                    .value = Some(*value);
                Ok(())
            }
            ApiAction::DropNestedCollection(slot) => {
                if let Some(collection) = &mut self.collections[*slot] {
                    collection.child = None;
                }
                Ok(())
            }
            ApiAction::DropCollection(slot) => {
                let collection = &mut self.collections[*slot];
                if collection
                    .as_ref()
                    .is_some_and(|collection| collection.child.is_some())
                {
                    Err(ApiTransitionError::NotEmpty)
                } else {
                    *collection = None;
                    Ok(())
                }
            }
        }
    }
}

/// One state that a client can have reached.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Branch {
    model: ApiModel,
    /// The unconfirmed programs that did not land in this state and still can,
    /// as indexes into [`ClientAcct::programs`].
    pending: BTreeSet<usize>,
}

impl Branch {
    /// Returns the branch after the program `id` landed, which settles the
    /// earlier pending programs that conflict with its writes.
    fn land(&self, id: usize, programs: &[ApiTransaction]) -> Self {
        let program = &programs[id];
        let model = ApiAcct::apply(&self.model, program);
        let changed = model != self.model;
        let pending = self
            .pending
            .iter()
            .copied()
            .filter(|other| {
                *other > id || (*other < id && !program.settles(&programs[*other], changed))
            })
            .collect();
        Self { model, pending }
    }
}

/// The programs that one client began, and the states that they can reach.
#[derive(Debug, Clone)]
struct ClientAcct {
    programs: Vec<ApiTransaction>,
    branches: BTreeSet<Branch>,
}

impl ClientAcct {
    fn new() -> Self {
        Self {
            programs: Vec::new(),
            branches: BTreeSet::from([Branch {
                model: ApiModel::new(),
                pending: BTreeSet::new(),
            }]),
        }
    }

    /// Returns the branches after any number of their pending programs landed.
    fn landed(&self) -> BTreeSet<Branch> {
        let mut found = BTreeSet::new();
        let mut open: Vec<Branch> = self.branches.iter().cloned().collect();
        while let Some(branch) = open.pop() {
            if !found.insert(branch.clone()) {
                continue;
            }
            open.extend(
                branch
                    .pending
                    .iter()
                    .map(|id| branch.land(*id, &self.programs)),
            );
        }
        found
    }
}

/// Exact reachable states for each client's disjoint key slice.
pub struct ApiAcct {
    clients: Vec<ClientAcct>,
}

impl ApiAcct {
    pub(super) fn new(nclients: usize) -> Self {
        ApiAcct {
            clients: vec![ClientAcct::new(); nclients],
        }
    }

    pub(super) fn possible(&self, client: usize) -> BTreeSet<ApiModel> {
        self.clients[client]
            .landed()
            .into_iter()
            .map(|branch| branch.model)
            .collect()
    }

    pub(super) fn project(
        before: &BTreeSet<ApiModel>,
        program: &ApiTransaction,
    ) -> BTreeSet<ApiModel> {
        before
            .iter()
            .map(|model| Self::apply(model, program))
            .collect()
    }

    pub(super) fn begin(
        &mut self,
        program: &ApiTransaction,
    ) -> (BTreeSet<ApiModel>, BTreeSet<ApiModel>) {
        let before = self.possible(program.client);
        let after = Self::project(&before, program);
        let client = &mut self.clients[program.client];
        let id = client.programs.len();
        client.programs.push(program.clone());
        client.branches = std::mem::take(&mut client.branches)
            .into_iter()
            .map(|mut branch| {
                branch.pending.insert(id);
                branch
            })
            .collect();
        (before, after)
    }

    /// Confirms the last program that `client` began.
    pub(super) fn confirm(&mut self, client: usize) {
        let client = &mut self.clients[client];
        let id = client.programs.len() - 1;
        client.branches = client
            .landed()
            .iter()
            .filter(|branch| branch.pending.contains(&id))
            .map(|branch| branch.land(id, &client.programs))
            .collect();
    }

    pub(super) fn contains(&self, client: usize, model: &ApiModel) -> bool {
        self.possible(client).contains(model)
    }

    fn apply(model: &ApiModel, program: &ApiTransaction) -> ApiModel {
        let mut next = model.clone();
        for action in &program.actions {
            // Expected API errors are accepted by the executor, so they do not
            // stop the rest of a modeled transaction program.
            let _ = next.apply(action);
        }
        next
    }
}

impl ApiTransaction {
    /// Reports whether `earlier` can no longer land after this program
    /// committed. `changed` tells whether this program changed the state.
    ///
    /// A program settles the earlier ones that conflict with its writes. A
    /// collection program that finds nothing to change can commit as a
    /// read-only transaction, which serializes before a pending holder
    /// (ADR-120), so it settles nothing.
    fn settles(&self, earlier: &Self, changed: bool) -> bool {
        self.actions
            .iter()
            .filter(|action| changed || action.always_writes())
            .filter_map(ApiAction::write_target)
            .any(|target| {
                earlier
                    .actions
                    .iter()
                    .any(|action| action.write_target() == Some(target))
            })
    }
}

/// What an action can change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteTarget {
    Key(usize),
    CollectionSlot(usize),
}

impl ApiAction {
    /// Returns what the action can change, or `None` for a read.
    fn write_target(&self) -> Option<WriteTarget> {
        match self {
            ApiAction::Read(_) | ApiAction::ReadCollection(_) | ApiAction::InspectCollections => {
                None
            }
            ApiAction::Write(key, _) | ApiAction::Delete(key) => Some(WriteTarget::Key(*key)),
            ApiAction::CreateCollection(slot)
            | ApiAction::CreateCollectionIfAbsent(slot)
            | ApiAction::WriteCollection(slot, _)
            | ApiAction::CreateNestedCollection(slot)
            | ApiAction::WriteNestedCollection(slot, _)
            | ApiAction::DropNestedCollection(slot)
            | ApiAction::DropCollection(slot) => Some(WriteTarget::CollectionSlot(*slot)),
        }
    }

    /// Reports whether the action writes a key also when the state stays equal.
    fn always_writes(&self) -> bool {
        matches!(
            self,
            ApiAction::Write(..)
                | ApiAction::Delete(_)
                | ApiAction::WriteCollection(..)
                | ApiAction::WriteNestedCollection(..)
        )
    }
}

pub(super) fn possible_values(models: &BTreeSet<ApiModel>, key: usize) -> BTreeSet<Option<u8>> {
    models.iter().map(|model| model.values[key]).collect()
}

pub(super) fn expected_collection_states(
    models: &BTreeSet<ApiModel>,
    slot: usize,
) -> BTreeSet<Option<ApiCollectionModel>> {
    models
        .iter()
        .map(|model| model.collections[slot].clone())
        .collect()
}

pub(super) fn expected_catalog_states(
    models: &BTreeSet<ApiModel>,
) -> BTreeSet<Vec<Option<ApiCollectionModel>>> {
    models
        .iter()
        .map(|model| model.collections.clone())
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ApiTransitionError {
    AlreadyExists,
    NotEmpty,
}

#[cfg(test)]
mod sim_tests {
    use super::*;

    type CollectionState = (usize, Option<u8>, Option<Option<u8>>);

    fn model(values: &[(usize, u8)], collections: &[CollectionState]) -> ApiModel {
        let mut model = ApiModel::new();
        for (key, value) in values {
            model.values[*key] = Some(*value);
        }
        for (slot, value, child) in collections {
            model.collections[*slot] = Some(ApiCollectionModel {
                value: *value,
                child: child.map(|value| ApiChildModel { value }),
            });
        }
        model
    }

    #[test]
    fn transition_vectors_preserve_states_and_errors() {
        use ApiAction::{
            CreateCollection, CreateCollectionIfAbsent, CreateNestedCollection, Delete,
            DropCollection, DropNestedCollection, InspectCollections, Read, ReadCollection, Write,
            WriteCollection, WriteNestedCollection,
        };
        use ApiTransitionError::{AlreadyExists, NotEmpty};

        let vectors = vec![
            (Read(0), Ok(()), model(&[], &[])),
            (Write(0, 7), Ok(()), model(&[(0, 7)], &[])),
            (Read(0), Ok(()), model(&[(0, 7)], &[])),
            (Delete(0), Ok(()), model(&[], &[])),
            (ReadCollection(0), Ok(()), model(&[], &[])),
            (DropNestedCollection(0), Ok(()), model(&[], &[])),
            (DropCollection(0), Ok(()), model(&[], &[])),
            (CreateCollection(0), Ok(()), model(&[], &[(0, None, None)])),
            (
                CreateCollectionIfAbsent(0),
                Ok(()),
                model(&[], &[(0, None, None)]),
            ),
            (
                CreateCollection(0),
                Err(AlreadyExists),
                model(&[], &[(0, None, None)]),
            ),
            (
                WriteCollection(0, 11),
                Ok(()),
                model(&[], &[(0, Some(11), None)]),
            ),
            (
                ReadCollection(0),
                Ok(()),
                model(&[], &[(0, Some(11), None)]),
            ),
            (
                CreateNestedCollection(0),
                Ok(()),
                model(&[], &[(0, Some(11), Some(None))]),
            ),
            (
                CreateNestedCollection(0),
                Err(AlreadyExists),
                model(&[], &[(0, Some(11), Some(None))]),
            ),
            (
                DropCollection(0),
                Err(NotEmpty),
                model(&[], &[(0, Some(11), Some(None))]),
            ),
            (
                WriteNestedCollection(0, 12),
                Ok(()),
                model(&[], &[(0, Some(11), Some(Some(12)))]),
            ),
            (
                InspectCollections,
                Ok(()),
                model(&[], &[(0, Some(11), Some(Some(12)))]),
            ),
            (
                DropNestedCollection(0),
                Ok(()),
                model(&[], &[(0, Some(11), None)]),
            ),
            (DropCollection(0), Ok(()), model(&[], &[])),
            (
                CreateCollectionIfAbsent(0),
                Ok(()),
                model(&[], &[(0, None, None)]),
            ),
            (DropCollection(0), Ok(()), model(&[], &[])),
            (
                WriteCollection(1, 13),
                Ok(()),
                model(&[], &[(1, Some(13), None)]),
            ),
            (DropCollection(1), Ok(()), model(&[], &[])),
            (
                CreateNestedCollection(1),
                Ok(()),
                model(&[], &[(1, None, Some(None))]),
            ),
            (
                WriteNestedCollection(1, 14),
                Ok(()),
                model(&[], &[(1, None, Some(Some(14)))]),
            ),
            (
                DropNestedCollection(1),
                Ok(()),
                model(&[], &[(1, None, None)]),
            ),
            (DropCollection(1), Ok(()), model(&[], &[])),
            (
                WriteNestedCollection(1, 15),
                Ok(()),
                model(&[], &[(1, None, Some(Some(15)))]),
            ),
        ];

        let mut actual = ApiModel::new();
        for (index, (action, expected_error, expected_state)) in vectors.into_iter().enumerate() {
            assert_eq!(
                actual.apply(&action),
                expected_error,
                "transition vector {index} returned a different error for {action:?}"
            );
            assert_eq!(
                actual, expected_state,
                "transition vector {index} produced a different state for {action:?}"
            );
        }
    }

    #[test]
    fn reachable_state_transitions_preserve_in_doubt_outcomes() {
        let write = ApiTransaction {
            client: 0,
            actions: vec![ApiAction::Write(0, 7)],
            abort: false,
        };
        let delete = ApiTransaction {
            client: 0,
            actions: vec![ApiAction::Delete(0)],
            abort: false,
        };
        let aborting_write = ApiTransaction {
            client: 0,
            actions: vec![ApiAction::Write(0, 7)],
            abort: true,
        };
        let mut account = ApiAcct::new(2);

        let initial = BTreeSet::from([model(&[], &[])]);
        let written = BTreeSet::from([model(&[(0, 7)], &[])]);
        let (before_write, after_write) = account.begin(&write);
        assert_eq!(before_write, initial);
        assert_eq!(after_write, written);
        assert_eq!(
            account.possible(0),
            BTreeSet::from([model(&[], &[]), model(&[(0, 7)], &[])])
        );
        assert_eq!(account.possible(1), initial);

        account.confirm(0);
        assert_eq!(account.possible(0), written);

        let (_, after_delete) = account.begin(&delete);
        assert_eq!(after_delete, initial);
        assert_eq!(
            account.possible(0),
            BTreeSet::from([model(&[], &[]), model(&[(0, 7)], &[])])
        );
        account.confirm(0);
        assert_eq!(account.possible(0), initial);

        let aborted_projection = ApiAcct::project(&account.possible(0), &aborting_write);
        assert_eq!(aborted_projection, written);
        assert_eq!(account.possible(0), initial);
    }

    fn program(action: ApiAction) -> ApiTransaction {
        ApiTransaction {
            client: 0,
            actions: vec![action],
            abort: false,
        }
    }

    /// Returns the states that client 0 can reach after it ran `programs` in
    /// order, each with whether its commit was confirmed.
    fn reachable_after(programs: &[(ApiTransaction, bool)]) -> BTreeSet<ApiModel> {
        let mut account = ApiAcct::new(1);
        for (program, confirmed) in programs {
            account.begin(program);
            if *confirmed {
                account.confirm(0);
            }
        }
        account.possible(0)
    }

    fn in_doubt(action: ApiAction) -> (ApiTransaction, bool) {
        (program(action), false)
    }

    fn confirmed(action: ApiAction) -> (ApiTransaction, bool) {
        (program(action), true)
    }

    #[test]
    fn an_in_doubt_program_can_land_after_a_confirmed_program_without_changes() {
        assert_eq!(
            reachable_after(&[
                in_doubt(ApiAction::CreateCollectionIfAbsent(0)),
                confirmed(ApiAction::DropCollection(0)),
            ]),
            BTreeSet::from([model(&[], &[]), model(&[], &[(0, None, None)])])
        );
    }

    #[test]
    fn a_confirmed_write_settles_an_earlier_in_doubt_program() {
        assert_eq!(
            reachable_after(&[
                in_doubt(ApiAction::Write(0, 7)),
                confirmed(ApiAction::Write(0, 8)),
            ]),
            BTreeSet::from([model(&[(0, 8)], &[])])
        );
        // The delete of an absent key and the write of an equal value change
        // no state, but they are writes.
        assert_eq!(
            reachable_after(&[
                in_doubt(ApiAction::Write(0, 7)),
                confirmed(ApiAction::Delete(0)),
            ]),
            BTreeSet::from([model(&[], &[])])
        );
        assert_eq!(
            reachable_after(&[
                confirmed(ApiAction::WriteCollection(0, 7)),
                in_doubt(ApiAction::WriteCollection(0, 8)),
                confirmed(ApiAction::WriteCollection(0, 7)),
            ]),
            BTreeSet::from([model(&[], &[(0, Some(7), None)])])
        );
        // The drop is a write only because it finds the collection.
        assert_eq!(
            reachable_after(&[
                confirmed(ApiAction::CreateCollection(0)),
                in_doubt(ApiAction::WriteCollection(0, 7)),
                confirmed(ApiAction::DropCollection(0)),
            ]),
            BTreeSet::from([model(&[], &[])])
        );
    }

    #[test]
    fn a_confirmed_write_elsewhere_does_not_settle_an_in_doubt_program() {
        let other = (1, None, None);
        assert_eq!(
            reachable_after(&[
                in_doubt(ApiAction::CreateCollection(0)),
                confirmed(ApiAction::CreateCollection(1)),
                confirmed(ApiAction::DropCollection(0)),
            ]),
            BTreeSet::from([model(&[], &[other]), model(&[], &[(0, None, None), other]),])
        );
    }

    #[test]
    fn an_in_doubt_write_that_lands_settles_an_earlier_in_doubt_program() {
        let both_keys = ApiTransaction {
            client: 0,
            actions: vec![ApiAction::Write(0, 2), ApiAction::Write(4, 2)],
            abort: false,
        };
        assert_eq!(
            reachable_after(&[in_doubt(ApiAction::Write(0, 1)), (both_keys, false)]),
            BTreeSet::from([
                model(&[], &[]),
                model(&[(0, 1)], &[]),
                model(&[(0, 2), (4, 2)], &[]),
            ])
        );
    }
}
