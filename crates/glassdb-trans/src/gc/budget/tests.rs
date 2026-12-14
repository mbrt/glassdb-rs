use glassdb_backend::{Backend, Revision, StatsBackend, memory::MemoryBackend};

use super::*;

struct Fixture {
    backend: StatsBackend,
    background: Arc<AtomicU64>,
    full_gc: Arc<AtomicU64>,
    start: rt::Instant,
}

impl Fixture {
    fn new() -> Self {
        Self {
            backend: StatsBackend::new(Arc::new(MemoryBackend::new())),
            background: Arc::default(),
            full_gc: Arc::default(),
            start: rt::Instant::now(),
        }
    }

    fn budget(&self, base_rate: f64) -> WriteBudget {
        WriteBudget::new(
            Some(self.backend.write_meter()),
            base_rate,
            self.background.clone(),
            self.full_gc.clone(),
            self.start,
        )
    }

    async fn write(&self, count: usize) {
        for _ in 0..count {
            // A rejected write also counts, like a lost CAS of a transaction.
            let _ = self
                .backend
                .write_if("k", Vec::new(), &Revision::default())
                .await;
        }
    }

    fn at(&self, seconds: u64) -> rt::Instant {
        self.start + Duration::from_secs(seconds)
    }
}

// Starts and completes one-write checks while the allowance permits, and
// returns their number.
fn run_checks(budget: &mut WriteBudget, background: &AtomicU64) -> u64 {
    let mut checks = 0;
    while budget.reserve_check() {
        background.fetch_add(1, Ordering::Relaxed);
        budget.release_check();
        budget.refresh(budget.updated);
        checks += 1;
    }
    checks
}

#[tokio::test(start_paused = true)]
async fn an_idle_instance_runs_at_the_base_rate() {
    let fixture = Fixture::new();
    let mut budget = fixture.budget(DEFAULT_BASE_RATE);
    run_checks(&mut budget, &fixture.background);

    budget.refresh(fixture.at(1));

    assert_eq!(run_checks(&mut budget, &fixture.background), 100);
}

#[tokio::test(start_paused = true)]
async fn other_writes_raise_the_spend_limit() {
    let fixture = Fixture::new();
    let mut budget = fixture.budget(DEFAULT_BASE_RATE);
    run_checks(&mut budget, &fixture.background);
    fixture.write(60_000).await;

    budget.refresh(fixture.at(1));

    // 60,000 earned writes over the 600 s spend time add 100 writes in
    // each second to the base rate.
    let checks = run_checks(&mut budget, &fixture.background);
    assert!((195..=200).contains(&checks), "{checks}");
}

#[tokio::test(start_paused = true)]
async fn full_gc_writes_earn_and_spend_no_budget() {
    let fixture = Fixture::new();
    let mut budget = fixture.budget(DEFAULT_BASE_RATE);
    run_checks(&mut budget, &fixture.background);
    fixture.write(60_000).await;
    fixture.full_gc.fetch_add(60_000, Ordering::Relaxed);

    budget.refresh(fixture.at(1));

    // As for an idle instance, GC runs one second of the base rate. Earned
    // writes would run more checks, and spent writes fewer.
    assert_eq!(
        run_checks(&mut budget, &fixture.background),
        DEFAULT_BASE_RATE as u64
    );
}

#[tokio::test(start_paused = true)]
async fn writes_in_flight_earn_budget_once() {
    let fixture = Fixture::new();
    let mut budget = fixture.budget(DEFAULT_BASE_RATE);
    // The meter counts a GC write when it starts, before the check that
    // estimates it completes. Until then, the write earns budget.
    fixture.write(1_000).await;
    budget.refresh(fixture.at(1));
    assert!(budget.spend_limit() > DEFAULT_BASE_RATE);
    // The estimate spends what the write earned.
    fixture.background.fetch_add(1_000, Ordering::Relaxed);
    budget.refresh(fixture.at(1));
    assert_eq!(budget.spend_limit(), DEFAULT_BASE_RATE);

    // The next GC writes are in flight again, but earn nothing.
    fixture.write(1_000).await;
    budget.refresh(fixture.at(1));

    assert_eq!(budget.spend_limit(), DEFAULT_BASE_RATE);
}

#[tokio::test(start_paused = true)]
async fn a_refill_starts_no_burst_of_checks() {
    let fixture = Fixture::new();
    let mut budget = fixture.budget(DEFAULT_BASE_RATE);
    fixture.background.fetch_add(1_000, Ordering::Relaxed);
    budget.refresh(fixture.start);
    assert!(!budget.allows_checks());
    let refill = budget.refill_at(Duration::from_secs(60)).unwrap();

    budget.refresh(refill);

    // The checks started before their writes are known are bounded by the
    // allowance, not by the concurrency.
    let mut started = 0;
    while budget.reserve_check() {
        started += 1;
    }
    assert_eq!(started, 1);
}

#[tokio::test(start_paused = true)]
async fn a_pause_does_not_turn_into_a_burst() {
    let fixture = Fixture::new();
    let mut budget = fixture.budget(DEFAULT_BASE_RATE);
    run_checks(&mut budget, &fixture.background);

    budget.refresh(fixture.at(3600));

    assert_eq!(run_checks(&mut budget, &fixture.background), 100);
}

#[tokio::test(start_paused = true)]
async fn an_invalid_base_rate_still_lets_gc_progress() {
    // A NaN uses the default rate, which needs more writes to block.
    for rate in [0.0, -1.0, f64::NAN, f64::MIN_POSITIVE] {
        let fixture = Fixture::new();
        let mut budget = fixture.budget(rate);
        fixture.background.fetch_add(1_000, Ordering::Relaxed);
        budget.refresh(fixture.start);

        let refill = budget
            .refill_at(Duration::from_secs(600))
            .expect("the writes used the allowance");

        assert!(refill.saturating_duration_since(fixture.start) <= Duration::from_secs(600));
    }
}
