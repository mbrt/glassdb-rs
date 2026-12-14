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
        super::timeout(Duration::from_millis(7), std::future::pending::<()>(),).await,
        Err(super::TimedOut)
    );
    assert_eq!(timeout_started.elapsed(), Duration::from_millis(7));
}

#[tokio::test(start_paused = true)]
async fn ambient_runtime_satisfies_the_facade_contract() {
    runtime_facade_contract().await;
}
