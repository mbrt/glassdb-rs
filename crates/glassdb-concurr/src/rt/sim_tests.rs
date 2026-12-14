use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

async fn runtime_facade_contract() {
    let sleep_started = super::Instant::now();
    let task = super::spawn(async {
        super::sleep(Duration::from_millis(5)).await;
        41
    });
    assert_eq!(task.await.unwrap(), 41);
    assert_eq!(sleep_started.elapsed(), Duration::from_millis(5));

    let timeout_started = super::Instant::now();
    assert_eq!(
        super::timeout(Duration::from_millis(7), std::future::pending::<()>()).await,
        Err(super::TimedOut)
    );
    assert_eq!(timeout_started.elapsed(), Duration::from_millis(7));
}

#[test]
fn active_simulation_preserves_the_runtime_contract() {
    crate::exec::block_on(runtime_facade_contract());
}

#[test]
fn simulation_tasks_can_hold_thread_local_state() {
    let value = crate::exec::block_on(async {
        let value = Rc::new(RefCell::new(41));
        let task_value = value.clone();
        let task = super::spawn(async move {
            *task_value.borrow_mut() += 1;
        });
        task.await.unwrap();
        Rc::try_unwrap(value).unwrap().into_inner()
    });
    assert_eq!(value, 42);
}

#[test]
#[should_panic(expected = "rt::spawn called outside the simulation executor")]
fn simulation_spawn_requires_an_active_executor() {
    drop(super::spawn(async {}));
}
