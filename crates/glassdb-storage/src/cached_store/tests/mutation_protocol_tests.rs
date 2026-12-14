use super::*;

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
        let bound = store.currentness_barrier();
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
        let barrier = store.currentness_barrier();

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
            prepared.expected.is_current_after(barrier),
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
                observation.is_current_after(barrier),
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

        let bound = store.currentness_barrier();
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
