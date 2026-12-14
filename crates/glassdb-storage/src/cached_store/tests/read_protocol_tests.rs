use super::*;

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
        let barrier = store.currentness_barrier();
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
                        ReadCompletionCase::Definitive => Err(BackendError::other("read rejected")),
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
                assert!(leader.is_current_after(barrier), "{context}: evidence");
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
        let barrier = store.currentness_barrier();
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
                assert!(observed.is_current_after(barrier), "{context}: evidence");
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
                assert!(observed.is_current_after(barrier), "{context}: evidence");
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
