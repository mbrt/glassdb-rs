//! Scenarios with a few transactions, run under the combinations of choices
//! with the fewest deviations (`glassdb::exec::explore`). Each scenario runs
//! [`DEFAULT_RUNS`] plans, or the number that `GLASSDB_EXPLORE_RUNS` sets.
//! `GLASSDB_EXPLORE_SEED` sets the seed of the sample of the last level, and
//! `GLASSDB_EXPLORE_PLAN` runs only one plan, for example a plan that failed.
//!
//! The choices are the task schedule and, for each backend operation, when it
//! lands, if it fails before it lands, when its reply comes, and if the reply
//! is lost. Each transaction reads its keys, can pause, and then increments or
//! deletes them. After the
//! transactions end, the values are the changes of the transactions that
//! returned `Ok`, and of a set of the transactions that returned `InDoubt`. A
//! transaction that returned `Unavailable` changes nothing.
use std::collections::{BTreeMap, BTreeSet};
use std::env::VarError;
use std::fmt;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use glassdb::backend::BackendError;
use glassdb::backend::memory::MemoryBackend;
use glassdb::exec::explore::{self, Bound, Plan};
use glassdb::middleware::{BackendOp, HookBackend};
use glassdb::{
    Backend, Collection, CollectionPath, Database, Error, NodeSizePolicy, ProtocolTiming,
};
use glassdb_concurr::rt;
use glassdb_storage::transaction::TxCommitStatus;
use tokio::sync::Notify;

/// The number of runs of each scenario in an ordinary test run. The wound
/// scenario needs 2,800 runs for every plan with 2 deviations. A run takes
/// about 1 ms for most scenarios and about 3 ms for the capacity scenario, so
/// a scenario takes about 3 s of CPU time, and the capacity scenario about
/// 10 s.
const DEFAULT_RUNS: u64 = 3_000;

/// The environment variable that sets the number of runs of each scenario.
const RUNS_VAR: &str = "GLASSDB_EXPLORE_RUNS";

/// The environment variable that sets the seed of the sample of the last
/// level. Without it, the seed is random in each test run.
const SEED_VAR: &str = "GLASSDB_EXPLORE_SEED";

/// The environment variable that runs only one plan, without the checks of
/// the exploration.
const PLAN_VAR: &str = "GLASSDB_EXPLORE_PLAN";

/// The entropy seed of every run.
const ENTROPY_SEED: u64 = 1;

/// The shortest latency of a backend operation.
const LATENCY: Duration = Duration::from_millis(10);

/// The virtual time that a scenario waits for its target.
const TARGET_WAIT: Duration = Duration::from_secs(30);

/// The virtual time between the setup and the scenario. It is longer than the
/// time for which a writer is recent (`SPAN_AGE` of the write spans, 60 s), so
/// that the writes of the setup do not keep leaves apart.
const SETTLE: Duration = Duration::from_secs(70);

const COLLECTIONS: [&[u8]; 2] = [b"a", b"b"];

/// The pause of the older transaction of the wound scenario. Its leaf CASes
/// then land while the younger transaction holds the locks, before the younger
/// one writes its record.
const PAUSE: Duration = Duration::from_millis(30);

/// The value of a preloaded key before the scenario.
const PRELOADED: i64 = 10;

/// A key: the index of its collection in [`COLLECTIONS`], and its name.
type Key = (usize, u8);

const A: Key = (0, 0);
const B: Key = (1, 0);

/// A change of a key.
#[derive(Clone, Copy, PartialEq)]
enum Op {
    Increment,
    Delete,
}

/// A backend event that a transaction can wait for.
#[derive(Clone, Copy, PartialEq)]
enum Event {
    /// The first CAS of a tree root in the scenario starts. It is a leaf CAS
    /// only while the root is a leaf, as in a tree with one leaf.
    RootLeafCas,
    /// The first structural intent of the scenario is created, at the start
    /// of a split or a merge.
    StructuralIntent,
}

/// When a transaction starts.
#[derive(Clone, Copy, PartialEq)]
enum Start {
    /// With the other transactions.
    Now,
    /// After a delay.
    Delay(Duration),
    /// When an event happens, or after [`TARGET_WAIT`] if it does not. If it
    /// happened before the transaction waited, the transaction starts at once.
    After(Event),
}

struct Tx {
    /// The database instance that runs the transaction.
    instance: usize,
    start: Start,
    changes: &'static [(Key, Op)],
    /// The time between the reads and the writes of the body.
    pause: Duration,
}

const fn tx(instance: usize, start: Start, changes: &'static [(Key, Op)]) -> Tx {
    Tx {
        instance,
        start,
        changes,
        pause: Duration::ZERO,
    }
}

/// What a scenario exists to reach.
#[derive(Clone, Copy, PartialEq)]
enum Target {
    /// Nothing more than the transactions.
    None,
    /// A leaf split.
    Split,
    /// A leaf merge.
    Merge,
    /// A stage that the leaf has no room for, so that it asks for a capacity
    /// split (ADR-093).
    Capacity,
    /// A database instance wounds a holder of another instance: a write of
    /// the record of the holder with a wounded status lands while the
    /// transactions run, within one pending timeout of their start.
    ///
    /// The owner of a record is an instance that tries to write the record
    /// with a status that is not wounded. It can try after a blind wound
    /// created the record. Recovery of an expired holder writes the same
    /// status, but only after a pending timeout without a refresh, and the
    /// holders of the scenario start with the transactions.
    Wound,
}

#[derive(Clone, Copy, PartialEq)]
enum Policy {
    Default,
    /// Splits a leaf above two entries.
    Tiny,
    /// Splits a leaf above four entries, so that two leaves of the five
    /// preloaded keys can merge.
    Merging,
    /// Splits a leaf above 64 bytes of content, with a hard cap of 512 bytes
    /// and 128 bytes of split headroom. The largest stage of the default
    /// transaction limits does not fit under the content limit of 384 bytes,
    /// so the create limit is the soft cap: a stage that adds entries to a
    /// leaf over 64 bytes waits for a split (ADR-093).
    SmallBytes,
}

struct Scenario {
    instances: usize,
    policy: Policy,
    /// The keys that the setup writes with the value [`PRELOADED`].
    preload: &'static [Key],
    txs: &'static [Tx],
    target: Target,
}

/// An event that stays set after it happens.
#[derive(Default)]
struct Latch {
    set: AtomicBool,
    notify: Notify,
}

impl Latch {
    fn set(&self) {
        self.set.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// Waits until the latch is set, for at most `timeout`. Returns false on
    /// the timeout.
    async fn wait(&self, timeout: Duration) -> bool {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.set.load(Ordering::SeqCst) {
            return true;
        }
        tokio::select! {
            () = notified => true,
            () = rt::sleep(timeout) => false,
        }
    }
}

#[derive(Default)]
struct Shared {
    /// True from the start of the transactions to the end of the wait for the
    /// target.
    running: AtomicBool,
    /// True after the transactions end.
    txs_done: AtomicBool,
    /// When the transactions start.
    txs_start: Mutex<Option<rt::Instant>>,
    root_leaf_cas: Latch,
    structural_intent: Latch,
    /// The database instances that tried to write each transaction record with
    /// a status that is not wounded.
    owners: Mutex<BTreeMap<String, BTreeSet<usize>>>,
    /// The wounds that landed while the transactions ran: the record, and the
    /// database instance that wrote it.
    wounds: Mutex<Vec<(String, usize)>>,
    /// True if a transaction did not see the event that it waited for.
    timed_out: AtomicBool,
    /// True if the run reached its target.
    reached: AtomicBool,
}

impl Shared {
    fn event(&self, event: Event) -> &Latch {
        match event {
            Event::RootLeafCas => &self.root_leaf_cas,
            Event::StructuralIntent => &self.structural_intent,
        }
    }
}

// The backend of the database instance `instance`, over the shared `store`.
// Each backend operation makes two choices:
//
// - Before it lands: land after `LATENCY` (the default), land after
//   `3 * LATENCY`, or fail after `LATENCY` without landing.
// - After it lands: reply at once (the default), reply after `2 * LATENCY`, or
//   lose the reply.
fn backend(store: &Arc<dyn Backend>, shared: &Arc<Shared>, instance: usize) -> Arc<dyn Backend> {
    let backend = HookBackend::new(Arc::clone(store));
    let s = Arc::clone(shared);
    backend.set_before(move |op| {
        if s.running.load(Ordering::SeqCst) {
            observe(&s, instance, op);
        }
        let choice = explore::choose(3);
        let latency = LATENCY * if choice == 1 { 3 } else { 1 };
        Box::pin(async move {
            rt::sleep(latency).await;
            if choice == 2 {
                return Err(BackendError::Unavailable("failed before it landed".into()));
            }
            Ok(())
        })
    });
    let s = Arc::clone(shared);
    backend.set_after(move |op, outcome| {
        if outcome.is_success()
            && s.running.load(Ordering::SeqCst)
            && !s.txs_done.load(Ordering::SeqCst)
            && before_recovery(&s)
            && tx_record_status(op).is_some_and(is_wound)
        {
            let wound = (op.path().to_owned(), instance);
            s.wounds.lock().unwrap().push(wound);
        }
        let choice = explore::choose(3);
        let lost = choice == 2 && outcome.is_success();
        let delay = LATENCY * if choice == 1 { 2 } else { 0 };
        Box::pin(async move {
            rt::sleep(delay).await;
            if lost {
                return Err(BackendError::Unavailable("lost reply".into()));
            }
            Ok(())
        })
    });
    backend
}

fn observe(shared: &Shared, instance: usize, op: &BackendOp<'_>) {
    let path = op.path();
    if matches!(op, BackendOp::WriteIf { .. }) && path.ends_with("/_r") {
        shared.root_leaf_cas.set();
    }
    if matches!(op, BackendOp::WriteIfNotExists { .. }) && path.contains("/_s/") {
        shared.structural_intent.set();
    }
    if tx_record_status(op).is_some_and(|status| !is_wound(status)) {
        let mut owners = shared.owners.lock().unwrap();
        owners.entry(path.to_owned()).or_default().insert(instance);
    }
}

/// Returns true if no holder of the scenario can be expired yet: less than one
/// pending timeout has passed since the transactions started.
fn before_recovery(shared: &Shared) -> bool {
    let start = shared
        .txs_start
        .lock()
        .unwrap()
        .expect("the transactions started");
    start.elapsed() < ProtocolTiming::default().pending_timeout()
}

/// Returns the status that `op` writes into a transaction record, if it writes
/// one.
fn tx_record_status(op: &BackendOp<'_>) -> Option<TxCommitStatus> {
    let (BackendOp::WriteIf { value, .. } | BackendOp::WriteIfNotExists { value, .. }) = op else {
        return None;
    };
    if !op.path().contains("/_t/") {
        return None;
    }
    glassdb_storage::txrecord::status(value).ok()
}

fn is_wound(status: TxCommitStatus) -> bool {
    matches!(
        status,
        TxCommitStatus::Wounded | TxCommitStatus::BlindWounded
    )
}

fn int(value: Option<Vec<u8>>) -> Option<i64> {
    value.map(|v| i64::from_le_bytes(v.try_into().unwrap()))
}

// Runs `spec` in one transaction: it reads the keys, pauses, and then changes
// them.
async fn change(db: &Database, colls: &[Collection], spec: &Tx) -> Result<(), Error> {
    db.tx(|tx| async move {
        let mut current = Vec::new();
        for &((coll, key), _) in spec.changes {
            current.push(int(tx.read(&colls[coll], &[key]).await?));
        }
        if !spec.pause.is_zero() {
            rt::sleep(spec.pause).await;
        }
        for (&((coll, key), op), current) in spec.changes.iter().zip(current) {
            match op {
                Op::Increment => {
                    let next = current.unwrap_or(0) + 1;
                    tx.write(&colls[coll], &[key], &next.to_le_bytes())?;
                }
                Op::Delete => tx.delete(&colls[coll], &[key])?,
            }
        }
        Ok(())
    })
    .await
}

async fn open_collections(db: &Database) -> Vec<Collection> {
    let mut colls = Vec::new();
    for name in COLLECTIONS {
        let path = CollectionPath::new(name).unwrap();
        colls.push(db.create_collection_if_absent(&path).await.unwrap());
    }
    colls
}

fn node_size_policy(policy: Policy) -> NodeSizePolicy {
    let (max, min) = match policy {
        Policy::Default => return NodeSizePolicy::default(),
        Policy::Tiny => (2, 2),
        Policy::Merging => (4, 4),
        Policy::SmallBytes => {
            return NodeSizePolicy::builder()
                .node_soft_max_bytes(64)
                .node_max_bytes(512)
                .split_headroom_bytes(128)
                .build()
                .unwrap();
        }
    };
    NodeSizePolicy::builder()
        .leaf_max_entries(max)
        .leaf_min_entries(min)
        .node_soft_max_bytes(1 << 20)
        .index_max_children(max)
        .index_min_children(min)
        .build()
        .unwrap()
}

/// The completed splits and merges of `dbs`, and the candidates of capacity
/// splits.
fn topology(dbs: &[Database]) -> (u64, u64, u64) {
    dbs.iter()
        .fold((0, 0, 0), |(splits, merges, capacity), db| {
            let t = db.stats().topology;
            (
                splits + t.splits.completed,
                merges + t.merges.completed,
                capacity + t.splits.capacity.candidates,
            )
        })
}

fn reached(
    scenario: &Scenario,
    shared: &Shared,
    dbs: &[Database],
    before: (u64, u64, u64),
) -> bool {
    let (splits, merges, capacity) = topology(dbs);
    match scenario.target {
        Target::None => true,
        Target::Split => splits > before.0,
        Target::Merge => merges > before.1,
        Target::Capacity => capacity > before.2,
        Target::Wound => {
            let owners = shared.owners.lock().unwrap();
            shared
                .wounds
                .lock()
                .unwrap()
                .iter()
                .any(|(record, wounder)| {
                    owners
                        .get(record)
                        .is_some_and(|owners| owners.iter().any(|owner| owner != wounder))
                })
        }
    }
}

async fn run(scenario: &'static Scenario, shared: Arc<Shared>) {
    let store: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
    let mut dbs = Vec::new();
    let mut colls = Vec::new();
    for instance in 0..scenario.instances {
        let db = Database::builder("example", backend(&store, &shared, instance))
            .node_size_policy(node_size_policy(scenario.policy))
            .open()
            .await
            .unwrap();
        colls.push(open_collections(&db).await);
        dbs.push(db);
    }
    for &(coll, key) in scenario.preload {
        colls[0][coll]
            .write(&[key], &PRELOADED.to_le_bytes())
            .await
            .unwrap();
    }
    // Let the splits of the preloaded keys end before the scenario.
    rt::sleep(SETTLE).await;
    let before = topology(&dbs);
    if scenario.policy == Policy::SmallBytes {
        // The preloaded keys stay under the create limit, so that the
        // transactions of the scenario fill the leaf.
        assert_eq!(before, (0, 0, 0), "the preloaded keys filled the leaf");
    }

    let focus = explore::focus();
    *shared.txs_start.lock().unwrap() = Some(rt::Instant::now());
    shared.running.store(true, Ordering::SeqCst);
    let tasks: Vec<_> = scenario
        .txs
        .iter()
        .map(|spec| {
            let db = dbs[spec.instance].clone();
            let colls = colls[spec.instance].clone();
            let shared = Arc::clone(&shared);
            rt::spawn(async move {
                match spec.start {
                    Start::Now => {}
                    Start::Delay(delay) => rt::sleep(delay).await,
                    Start::After(event) => {
                        if !shared.event(event).wait(TARGET_WAIT).await {
                            shared.timed_out.store(true, Ordering::SeqCst);
                        }
                    }
                }
                change(&db, &colls, spec).await
            })
        })
        .collect();
    let mut outcomes = Vec::new();
    for task in tasks {
        match task.await.unwrap() {
            Ok(()) => outcomes.push(Outcome::Committed),
            Err(Error::InDoubt(_)) => outcomes.push(Outcome::InDoubt),
            Err(Error::Unavailable(_)) => outcomes.push(Outcome::NotCommitted),
            Err(error) => panic!("transaction failed: {error:?}"),
        }
    }
    shared.txs_done.store(true, Ordering::SeqCst);
    // A split or a merge can end after the transactions. The other targets
    // happen while the transactions run.
    let wait = matches!(
        scenario.target,
        Target::Split | Target::Merge | Target::Capacity
    );
    let deadline = rt::Instant::now() + if wait { TARGET_WAIT } else { Duration::ZERO };
    while !reached(scenario, &shared, &dbs, before) && rt::Instant::now() < deadline {
        rt::sleep(LATENCY).await;
    }
    let target =
        reached(scenario, &shared, &dbs, before) && !shared.timed_out.load(Ordering::SeqCst);
    shared.reached.store(target, Ordering::SeqCst);
    shared.running.store(false, Ordering::SeqCst);
    drop(focus);

    let check = Database::open("example", store).await.unwrap();
    let check_colls = open_collections(&check).await;
    let mut values = BTreeMap::new();
    for key in keys(scenario) {
        values.insert(key, int(check_colls[key.0].read(&[key.1]).await.unwrap()));
    }
    assert!(
        explains(scenario, &outcomes, &values),
        "the values {values:?} do not match the outcomes {outcomes:?}"
    );
    check.shutdown().await;
    for db in dbs {
        db.shutdown().await;
    }
}

fn keys(scenario: &Scenario) -> BTreeSet<Key> {
    let changed = scenario
        .txs
        .iter()
        .flat_map(|tx| tx.changes.iter().map(|c| c.0));
    scenario.preload.iter().copied().chain(changed).collect()
}

/// The outcome of a transaction.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Outcome {
    Committed,
    InDoubt,
    NotCommitted,
}

// Returns true if the committed transactions and one set of the in-doubt
// transactions give `values`. Each transaction is atomic, so a set includes
// all the changes of a transaction, or none. No key has both an increment and
// a delete, so the order of the transactions does not change the values.
fn explains(
    scenario: &Scenario,
    outcomes: &[Outcome],
    values: &BTreeMap<Key, Option<i64>>,
) -> bool {
    let txs = scenario.txs;
    let in_doubt: Vec<usize> = (0..txs.len())
        .filter(|i| outcomes[*i] == Outcome::InDoubt)
        .collect();
    (0..1u32 << in_doubt.len()).any(|set| {
        let applied = |i: usize| match outcomes[i] {
            Outcome::Committed => true,
            Outcome::NotCommitted => false,
            Outcome::InDoubt => {
                let bit = in_doubt.iter().position(|d| *d == i).unwrap();
                set & (1 << bit) != 0
            }
        };
        values.iter().all(|(key, value)| {
            let initial = scenario.preload.contains(key).then_some(PRELOADED);
            let expected = (0..txs.len())
                .filter(|i| applied(*i))
                .flat_map(|i| txs[i].changes.iter().filter(|c| c.0 == *key).map(|c| c.1))
                .fold(initial, |value, op| match op {
                    Op::Increment => Some(value.unwrap_or(0) + 1),
                    Op::Delete => None,
                });
            *value == expected
        })
    })
}

// Runs `scenario` under the plans with the fewest deviations, and checks that
// the runs include every plan with at most `min_deviations` deviations, and
// that some runs reach its target.
fn explore_scenario(scenario: &'static Scenario, min_deviations: u32) {
    for key in keys(scenario) {
        let ops: BTreeSet<bool> = scenario
            .txs
            .iter()
            .flat_map(|tx| tx.changes.iter().filter(|c| c.0 == key))
            .map(|c| c.1 == Op::Delete)
            .collect();
        assert!(
            ops.len() < 2,
            "`explains` needs keys without both increments and deletes"
        );
    }
    if let Some(plan) = env_value::<Plan>(PLAN_VAR) {
        eprintln!("running only the plan {PLAN_VAR}=\"{plan}\"");
        explore::replay(&plan, ENTROPY_SEED, run(scenario, Arc::default()));
        return;
    }
    let bound = Bound {
        max_runs: env_value(RUNS_VAR).unwrap_or(DEFAULT_RUNS),
        sample_seed: env_value(SEED_VAR)
            .unwrap_or_else(|| RandomState::new().build_hasher().finish()),
    };
    assert!(bound.max_runs > 0, "{RUNS_VAR} must be a positive integer");
    // The test harness shows this line only if the test fails.
    eprintln!(
        "exploring with {RUNS_VAR}={} {SEED_VAR}={}",
        bound.max_runs, bound.sample_seed
    );
    let reached = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&reached);
    let explored = explore::explore(bound, ENTROPY_SEED, move || {
        let counter = Arc::clone(&counter);
        async move {
            let shared = Arc::new(Shared::default());
            run(scenario, Arc::clone(&shared)).await;
            if shared.reached.load(Ordering::SeqCst) {
                counter.fetch_add(1, Ordering::SeqCst);
            }
        }
    });
    assert!(
        explored.complete || explored.deviations >= min_deviations,
        "{explored:?} does not include every plan with {min_deviations} deviations: \
         set {RUNS_VAR} to more than {}",
        explored.runs
    );
    let reached = reached.load(Ordering::SeqCst);
    assert!(
        reached > 0,
        "no run of {} reached the target",
        explored.runs
    );
}

/// Returns the value of the environment variable `name`, if it is set.
fn env_value<T>(name: &str) -> Option<T>
where
    T: FromStr,
    T::Err: fmt::Display,
{
    match std::env::var(name) {
        Ok(value) => Some(
            value
                .parse()
                .unwrap_or_else(|err| panic!("{name} is not valid: {value:?}: {err}")),
        ),
        Err(VarError::NotPresent) => None,
        Err(VarError::NotUnicode(value)) => panic!("{name} is not valid: {value:?}"),
    }
}

// Two transactions of one database instance increment the same key.
#[test]
fn two_transactions_of_one_instance() {
    static SCENARIO: Scenario = Scenario {
        instances: 1,
        policy: Policy::Default,
        preload: &[A],
        txs: &[
            tx(0, Start::Now, &[(A, Op::Increment)]),
            tx(0, Start::Now, &[(A, Op::Increment)]),
        ],
        target: Target::None,
    };
    explore_scenario(&SCENARIO, 3);
}

// A transaction starts when the leaf CAS of two other transactions starts, so
// it can stage while the CAS is in flight.
#[test]
fn a_transaction_stages_during_a_leaf_cas() {
    static SCENARIO: Scenario = Scenario {
        instances: 1,
        policy: Policy::Default,
        preload: &[A],
        txs: &[
            tx(0, Start::Now, &[(A, Op::Increment)]),
            tx(0, Start::Now, &[(A, Op::Increment)]),
            tx(0, Start::After(Event::RootLeafCas), &[(A, Op::Increment)]),
        ],
        target: Target::None,
    };
    explore_scenario(&SCENARIO, 3);
}

// Two database instances increment the same key, so they lose leaf CASes to
// each other.
#[test]
fn two_instances_on_one_key() {
    static SCENARIO: Scenario = Scenario {
        instances: 2,
        policy: Policy::Default,
        preload: &[A],
        txs: &[
            tx(0, Start::Now, &[(A, Op::Increment)]),
            tx(1, Start::Now, &[(A, Op::Increment)]),
        ],
        target: Target::None,
    };
    explore_scenario(&SCENARIO, 3);
}

// A transaction on two leaves against a transaction of another database
// instance on one of them.
#[test]
fn a_multi_leaf_transaction_against_another_instance() {
    static SCENARIO: Scenario = Scenario {
        instances: 2,
        policy: Policy::Default,
        preload: &[A, B],
        txs: &[
            tx(0, Start::Now, &[(A, Op::Increment), (B, Op::Increment)]),
            tx(1, Start::Now, &[(B, Op::Increment)]),
        ],
        target: Target::None,
    };
    explore_scenario(&SCENARIO, 2);
}

// A multi-leaf transaction and a transaction of one database instance, and a
// transaction of another instance.
#[test]
fn three_transactions_on_two_instances() {
    static SCENARIO: Scenario = Scenario {
        instances: 2,
        policy: Policy::Default,
        preload: &[A, B],
        txs: &[
            tx(0, Start::Now, &[(A, Op::Increment), (B, Op::Increment)]),
            tx(0, Start::Now, &[(A, Op::Increment)]),
            tx(1, Start::Now, &[(B, Op::Increment)]),
        ],
        target: Target::None,
    };
    explore_scenario(&SCENARIO, 2);
}

// A transaction adds a third key to a leaf with two, so the leaf splits. Two
// transactions of another database instance increment the other keys when
// the split starts.
#[test]
fn transactions_commit_during_a_leaf_split() {
    static SCENARIO: Scenario = Scenario {
        instances: 2,
        policy: Policy::Tiny,
        preload: &[(0, 0), (0, 1)],
        txs: &[
            tx(0, Start::Now, &[((0, 2), Op::Increment)]),
            tx(
                1,
                Start::After(Event::StructuralIntent),
                &[((0, 0), Op::Increment)],
            ),
            tx(
                1,
                Start::After(Event::StructuralIntent),
                &[((0, 1), Op::Increment)],
            ),
        ],
        target: Target::Split,
    };
    explore_scenario(&SCENARIO, 1);
}

// One key fills a leaf to near the byte soft cap, and two keys go over it. A
// transaction adds a key, so the leaf splits. A transaction of another
// database instance adds another key when the split starts, and its stage
// waits for the split (ADR-093).
#[test]
fn a_create_waits_for_the_split_of_a_full_leaf() {
    static SCENARIO: Scenario = Scenario {
        instances: 2,
        policy: Policy::SmallBytes,
        preload: &[(0, 0)],
        txs: &[
            tx(0, Start::Now, &[((0, 100), Op::Increment)]),
            tx(
                1,
                Start::After(Event::StructuralIntent),
                &[((0, 101), Op::Increment)],
            ),
        ],
        target: Target::Capacity,
    };
    explore_scenario(&SCENARIO, 1);
}

// Five keys split into two leaves. A transaction increments a key of one leaf
// and deletes the keys of the other, so the leaves merge to keep its write
// span in one leaf (ADR-084). The merge vetoes admit a merged leaf with at most
// two entries (ADR-073). Another transaction of the same database instance
// increments the other key when the merge starts. A recent writer of another
// instance would keep the leaves apart.
#[test]
fn a_transaction_commits_during_a_leaf_merge() {
    static SCENARIO: Scenario = Scenario {
        instances: 1,
        policy: Policy::Merging,
        preload: &[(0, 0), (0, 1), (0, 2), (0, 3), (0, 4)],
        txs: &[
            tx(
                0,
                Start::Now,
                &[
                    ((0, 0), Op::Increment),
                    ((0, 2), Op::Delete),
                    ((0, 3), Op::Delete),
                    ((0, 4), Op::Delete),
                ],
            ),
            tx(
                0,
                Start::After(Event::StructuralIntent),
                &[((0, 1), Op::Increment)],
            ),
        ],
        target: Target::Merge,
    };
    explore_scenario(&SCENARIO, 1);
}

// An older transaction reads two keys, and pauses before it writes them. A
// younger transaction of another database instance starts later, and commits
// the same keys during the pause. The younger one writes its record one
// operation after its locks, so the older one can wound it only if that write
// is slow or fails.
#[test]
fn an_older_transaction_wounds_a_younger_holder() {
    static SCENARIO: Scenario = Scenario {
        instances: 2,
        policy: Policy::Default,
        preload: &[A, B],
        txs: &[
            Tx {
                pause: PAUSE,
                ..tx(0, Start::Now, &[(A, Op::Increment), (B, Op::Increment)])
            },
            tx(
                1,
                Start::Delay(Duration::from_millis(1)),
                &[(A, Op::Increment), (B, Op::Increment)],
            ),
        ],
        target: Target::Wound,
    };
    explore_scenario(&SCENARIO, 2);
}
