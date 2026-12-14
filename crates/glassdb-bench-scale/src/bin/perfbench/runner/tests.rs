//! Runs of small experiments on the memory backend without delays.

use std::error::Error;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use glassdb::middleware::{
    DelayOptions, ProviderLatencyProfile, RateLimit, ThrottleRetries, WriteRateLimits,
};

use super::config::{Resolved, Selection};
use super::result::RunResult;
use crate::Execution;
use crate::attempts::AttemptCounter;
use crate::backend::Factory;

fn factory() -> Factory {
    Factory::Memory(DelayOptions {
        latency: ProviderLatencyProfile::zero(),
        rate_limits: WriteRateLimits {
            same_obj_write_ps: RateLimit::Unlimited,
            same_obj_write_retry_delay: Duration::ZERO,
            prefix_read_ps: RateLimit::Unlimited,
            prefix_write_ps: RateLimit::Unlimited,
            prefix_depth: 0,
            prefix_retries: ThrottleRetries::none(),
        },
    })
}

/// Resolves the experiment of `text` with the values of `set`. The experiment
/// is in a temporary file, so that the test does not depend on the experiments
/// of the repository.
fn resolve_text(text: &str, set: &[&str]) -> Result<Resolved, Box<dyn Error>> {
    let dir = super::config::tests::write(&[("experiment.toml", text)]);
    let mut resolved = Selection {
        experiments: vec![dir.join("experiment.toml")],
        set: set.iter().map(|s| s.to_string()).collect(),
        ..Selection::default()
    }
    .resolve()?;
    Ok(resolved.remove(0))
}

/// Runs the experiment of `text` with the values of `set`, and returns its
/// cells as JSON.
fn run_text(text: &str, set: &[&str]) -> Result<Vec<serde_json::Value>, Box<dyn Error>> {
    run_resolved(&resolve_text(text, set)?)
}

/// A small experiment of one cell, with the shapes that the tests of loads
/// and of the warm-up use.
const EXPERIMENT: &str = "\
[pools.wide]
keys = 100

[shapes.rw-single]
kind = \"read-modify-write\"
pool = \"wide\"
keys = 1

[shapes.rw-many]
kind = \"read-modify-write\"
pool = \"wide\"
keys = 10

[shapes.ro-single]
kind = \"read\"
pool = \"wide\"
keys = 1

[workloads.mixed.groups.all]
shapes = { rw-single = \"cell\", ro-single = \"cell\" }

[cell]
workload = \"mixed\"
databases = 1
collections = 1
workers = 1
";

/// Runs `resolved`, and returns its cells as JSON.
fn run_resolved(resolved: &Resolved) -> Result<Vec<serde_json::Value>, Box<dyn Error>> {
    run_on(&runtime()?, &factory(), resolved)
}

fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
}

/// Runs `resolved` on the storage of `factory`, and returns its cells as JSON.
fn run_on(
    runtime: &tokio::runtime::Runtime,
    factory: &Factory,
    resolved: &Resolved,
) -> Result<Vec<serde_json::Value>, Box<dyn Error>> {
    let execution = Execution {
        runs: 1,
        run_cooldown: Duration::ZERO,
        drain_timeout: Duration::from_secs(10),
        transaction_cpu: crate::time::TimeMode::Real.transaction_cpu(false),
    };
    let mut runs: Vec<RunResult> = Vec::new();
    super::run(runtime, factory, resolved, execution, &mut runs)?;
    let json = serde_json::to_value(&runs)?;
    Ok(json[0]["cells"].as_array().cloned().unwrap_or_default())
}

const SHORT: &[&str] = &[
    "seed.quiet-period=\"0s\"",
    "cell.gc=false",
    "cell.warm-up.timeout=\"0s\"",
    "cell.measure.until=\"duration\"",
    "cell.measure.duration=\"200ms\"",
    "cell.measure.max-duration=\"1s\"",
];

#[test]
fn a_continued_cell_keeps_the_tree_and_the_instances_of_the_cell_before()
-> Result<(), Box<dyn Error>> {
    let text = "\
[pools.wide]
keys = 160

[shapes.rw-single]
kind = \"read-modify-write\"
pool = \"wide\"
keys = 1

[shapes.ro-single]
kind = \"read\"
pool = \"wide\"
keys = 1

[workloads.mixed.groups.all]
shapes = { rw-single = \"cell\", ro-single = \"cell\" }

[workloads.writes.groups.all]
shapes = { rw-single = \"cell\" }

[cell]
collections = 1
databases = 1
workers = 2

[[axes]]
path = \"cell.workload\"
values = [\"mixed\", \"writes\", \"mixed\"]
start = \"previous\"
";
    let cells = run_text(text, SHORT)?;
    let starts: Vec<_> = cells.iter().map(|cell| cell["start"].clone()).collect();
    assert_eq!(starts, ["seed", "previous", "previous"]);
    let workloads: Vec<_> = cells.iter().map(|cell| cell["workload"].clone()).collect();
    assert_eq!(workloads, ["mixed", "writes", "mixed"]);
    for cell in &cells {
        assert!(cell["measure"]["met"].as_bool().unwrap());
        for shape in cell["shapes"].as_array().unwrap() {
            assert!(shape["committed"].as_u64().unwrap() > 0, "{shape}");
        }
    }
    // The instance of the cell before already caches the tree and its own
    // writes, so its reads find no change and return no body. A new instance
    // would read the bodies of the nodes on its first accesses.
    for cell in &cells[1..] {
        let bytes = &cell["costs"]["workload"]["readBodyBytes"];
        assert_eq!(bytes.as_f64(), Some(0.0), "{}", cell["costs"]);
    }
    Ok(())
}

#[test]
fn a_continued_cell_opens_the_new_instances_of_its_groups() -> Result<(), Box<dyn Error>> {
    // 1 worker of each shape opens 1 instance, and 10 workers open the 5 of
    // `cell.databases`.
    let text = format!(
        "{EXPERIMENT}[[axes]]\npath = \"cell.workers\"\nvalues = [1, 10]\nstart = \"previous\"\n"
    );
    let mut set = SHORT.to_vec();
    set.extend([
        "pools.wide.keys=500",
        "cell.databases=5",
        "cell.collections=5",
    ]);
    let cells = run_text(&text, &set)?;

    let starts: Vec<_> = cells.iter().map(|cell| cell["start"].clone()).collect();
    assert_eq!(starts, ["seed", "previous"]);
    let instances: Vec<_> = cells
        .iter()
        .map(|cell| cell["groups"][0]["instances"].as_array().unwrap().clone())
        .collect();
    assert_eq!(instances[0].len(), 1);
    assert_eq!(instances[1].len(), 5);
    for instance in &instances[1] {
        assert!(instance["committed"].as_u64().unwrap() > 0, "{instance}");
    }
    Ok(())
}

#[test]
fn a_continued_cell_cannot_remove_instances() -> Result<(), Box<dyn Error>> {
    // 10 workers of each shape open 5 instances, and 1 worker opens 1.
    let text = format!(
        "{EXPERIMENT}[[axes]]\npath = \"cell.workers\"\nvalues = [10, 1]\nstart = \"previous\"\n"
    );
    let resolved = resolve_text(&text, &["cell.databases=5", "cell.collections=5"])?;
    let Err(error) = super::plan(&resolved) else {
        panic!("a continued cell removed instances");
    };
    let error = error.to_string();
    assert!(error.contains("remove instances"), "{error}");
    Ok(())
}

#[test]
fn a_pass_condition_ends_the_measurement_of_a_sequence() -> Result<(), Box<dyn Error>> {
    // One worker fills the inline budget of a leaf with 64 values, then updates
    // the next 64 keys until one pass takes no locked commit.
    let text = "\
[pools.inline]
keys = 192
value-bytes = 1024

[shapes.fill]
kind = \"read-modify-write\"
pool = \"inline\"
source = { sequence = { start = 0, count = 64, order = \"ascending\" } }
keys = 1

[shapes.pressure]
kind = \"read-modify-write\"
pool = \"inline\"
source = { sequence = { start = 64, count = 64, order = \"alternate-halves\" } }
keys = 1

[workloads.fill.groups.all]
instances = 1
shapes = { fill = 1 }

[workloads.pressure.groups.all]
instances = 1
shapes = { pressure = 1 }

[seed]
quiet-period = \"0s\"

[seed.database]
inline-max-value-bytes = 1024
inline-max-leaf-bytes = 65536
leaf-max-entries = 256

[cell]
collections = 1
gc = false

[cell.database]
inline-max-value-bytes = 1024
inline-max-leaf-bytes = 65536
leaf-max-entries = 256

[cell.warm-up]
timeout = \"0s\"

[cell.measure]
max-duration = \"30s\"

[[axes]]
name = \"phase\"
start = \"previous\"
values = [
  { label = \"saturation\", set = { \"cell.workload\" = \"fill\", \"cell.measure.until\" = \"passes\" } },
  { label = \"pressure\", set = { \"cell.workload\" = \"pressure\", \"cell.measure.until\" = \"no-locked-pass\" } },
  { label = \"recovery\", set = { \"cell.workload\" = \"pressure\", \"cell.measure.until\" = \"passes\" } },
]
";
    let cells = run_text(text, &[])?;
    let phases: Vec<_> = cells
        .iter()
        .map(|cell| {
            let shape = &cell["shapes"][0];
            (
                cell["labels"]["phase"].as_str().unwrap().to_string(),
                cell["measure"]["met"].as_bool().unwrap(),
                shape["committed"].as_u64().unwrap() % 64,
            )
        })
        .collect();
    // Each phase ends after whole passes of 64 keys.
    assert_eq!(
        phases,
        [
            ("saturation".to_string(), true, 0),
            ("pressure".to_string(), true, 0),
            ("recovery".to_string(), true, 0),
        ]
    );
    // The pass without locks ends the pressure phase outside it, and the
    // recovery phase repeats it.
    let pressure = &cells[1];
    if pressure["shapes"][0]["committed"].as_u64().unwrap() > 0 {
        assert!(pressure["aggregateProtocol"]["lockCalls"].as_u64().unwrap() > 0);
    }
    let recovery = &cells[2];
    assert_eq!(recovery["aggregateProtocol"]["lockCalls"], 0);
    assert_eq!(recovery["shapes"][0]["committed"], 64);
    Ok(())
}

#[test]
fn a_continued_cell_cannot_change_the_collections() -> Result<(), Box<dyn Error>> {
    // The open instances keep the collections of the first cell of the chain.
    let text = format!(
        "{EXPERIMENT}[[axes]]\npath = \"cell.collections\"\nvalues = [1, 2]\nstart = \"previous\"\n"
    );
    let resolved = resolve_text(&text, &[])?;
    let Err(error) = super::plan(&resolved) else {
        panic!("a continued cell changed the collections");
    };
    let error = error.to_string();
    assert!(error.contains("changes the seed"), "{error}");
    Ok(())
}

#[test]
fn groups_run_their_shapes_on_their_own_instances() -> Result<(), Box<dyn Error>> {
    let text = "\
[pools.churn]
keys = 24
seeded = false

[shapes.direct-churn]
kind = \"create-delete\"
pool = \"churn\"
source = \"adjacent\"

[shapes.locked-churn]
kind = \"create-delete\"
pool = \"churn\"
source = \"adjacent\"
locked = true

[shapes.scan-churn]
kind = \"scan\"
pool = \"churn\"
source = { index = { keys = [0] } }

[workloads.churn.groups.direct-churner]
instances = 1
shapes = { direct-churn = 4 }

[workloads.churn.groups.locked-churner]
instances = 1
shapes = { locked-churn = 2 }

[workloads.churn.groups.scanner]
instances = 1
shapes = { scan-churn = 8 }

[cell]
workload = \"churn\"
collections = 1
";
    let mut set = SHORT.to_vec();
    set.push("cell.warm-up.quiet=\"10s\"");
    let cells = run_text(text, &set)?;
    let groups: Vec<_> = cells[0]["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|group| {
            (
                group["group"].clone(),
                group["instances"].as_array().unwrap().len(),
            )
        })
        .collect();
    assert_eq!(
        groups,
        [
            ("direct-churner".into(), 1),
            ("locked-churner".into(), 1),
            ("scanner".into(), 1)
        ]
    );
    let instances = &cells[0]["groups"];
    assert!(
        instances[0]["instances"][0]["directCompleted"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert_eq!(instances[1]["instances"][0]["directCompleted"], 0);
    Ok(())
}

#[test]
fn a_negative_quiet_rate_is_an_error() {
    let mut set = SHORT.to_vec();
    set.push("cell.warm-up.quiet-rate=-1.0");
    let error = run_text(EXPERIMENT, &set).unwrap_err();
    assert!(error.to_string().contains("quiet-rate"), "{error}");
}

#[test]
fn a_load_shape_runs_but_has_no_result() -> Result<(), Box<dyn Error>> {
    let mut set = SHORT.to_vec();
    set.extend([
        "workloads.loaded.groups.all.instances=1",
        "workloads.loaded.groups.all.shapes={ ro-single = 1 }",
        "workloads.loaded.groups.all.loads={ rw-single = 1 }",
        "cell.workload=\"loaded\"",
    ]);
    let cells = run_text(EXPERIMENT, &set)?;
    let shapes: Vec<_> = cells[0]["shapes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|shape| shape["shape"].clone())
        .collect();
    assert_eq!(shapes, ["ro-single"]);
    // The writes of the load are in the counters of the cell.
    assert!(cells[0]["costs"]["workload"]["writes"].as_f64().unwrap() > 0.0);
    Ok(())
}

#[test]
fn a_shape_cannot_be_measured_and_a_load() {
    let error = run_text(
        EXPERIMENT,
        &[
            "workloads.both.groups.all.shapes={ rw-single = 1 }",
            "workloads.both.groups.all.loads={ rw-single = 1 }",
            "cell.workload=\"both\"",
        ],
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("both `shapes` and `loads`"),
        "{error}"
    );
}

#[test]
fn a_workload_must_measure_a_shape() {
    let error = run_text(
        EXPERIMENT,
        &[
            "workloads.none.groups.all.shapes={}",
            "workloads.none.groups.all.loads={ rw-single = 1 }",
            "cell.workload=\"none\"",
        ],
    )
    .unwrap_err();
    assert!(error.to_string().contains("measures no shape"), "{error}");
}

#[test]
fn convergence_does_not_wait_for_a_load_shape() -> Result<(), Box<dyn Error>> {
    let mut set = SHORT.to_vec();
    set.extend([
        "workloads.loaded.groups.all.instances=1",
        "workloads.loaded.groups.all.shapes={ ro-single = 1 }",
        // A load with no workers never commits, so a cell that waited for it
        // would end at its maximum duration with its condition not met.
        "workloads.loaded.groups.all.loads={ rw-many = 0 }",
        "cell.workload=\"loaded\"",
        "cell.measure.until=\"converged\"",
        "cell.measure.duration=\"0s\"",
        "cell.measure.max-duration=\"5s\"",
        "cell.measure.window-commits=20",
    ]);
    let cells = run_text(EXPERIMENT, &set)?;
    let shape = &cells[0]["shapes"][0];
    assert_eq!(shape["shape"], "ro-single");
    assert_eq!(shape["converged"], true);
    assert_eq!(cells[0]["measure"]["met"], true);
    Ok(())
}

// S3 throttles a prefix until it has partitioned it, so a warm-up that still
// sees throttles does not end as quiet, even with a stable topology.
#[test]
fn throttles_keep_the_warm_up_from_being_quiet() -> Result<(), Box<dyn Error>> {
    let runtime = runtime()?;
    let fake = runtime.block_on(glassdb::s3::FakeS3::start());
    let attempts = AttemptCounter::default();
    let factory = Factory::S3 {
        client: aws_sdk_s3::Client::from_conf(
            fake.client_config().interceptor(attempts.clone()).build(),
        ),
        bucket: "bench".to_string(),
        attempts,
        _fake: None,
    };
    let mut set = SHORT.to_vec();
    set.extend([
        "cell.warm-up.minimum=\"0s\"",
        "cell.warm-up.quiet=\"1s\"",
        "cell.warm-up.quiet-rate=0",
        "cell.warm-up.timeout=\"2s\"",
    ]);
    let resolved = resolve_text(EXPERIMENT, &set)?;
    let done = AtomicBool::new(false);
    let cells = std::thread::scope(|scope| {
        // Like S3 under load, the fake throttles a part of the requests, so
        // that each retries through.
        scope.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                fake.set_slowdown(1, None);
                std::thread::sleep(Duration::from_millis(100));
            }
        });
        let cells = run_on(&runtime, &factory, &resolved);
        done.store(true, Ordering::Relaxed);
        cells
    })?;
    let warmup = &cells[0]["warmup"];
    assert_eq!(warmup["quiet"], false, "{warmup}");
    assert!(warmup["changeRate"].as_f64() > Some(0.0), "{warmup}");
    let throttled = &warmup["s3Attempts"];
    let count = |kind: &str| throttled[kind]["throttled"].as_u64().unwrap_or(0);
    assert!(count("reads") + count("writes") > 0, "{warmup}");
    Ok(())
}

// A run on real storage can take hours, so a cell that fails keeps the cells
// before it.
#[test]
fn a_failed_cell_keeps_the_cells_before_it() -> Result<(), Box<dyn Error>> {
    // The seed of the second cell waits for a quiet period with no time for
    // it, so it fails. The first seed does not wait.
    let text = format!(
        "{EXPERIMENT}\n[[axes]]\npath = \"seed.quiet-period\"\nvalues = [\"0s\", \"1s\"]\n"
    );
    // A value of `set` wins over the axis.
    let mut set: Vec<&str> = SHORT
        .iter()
        .copied()
        .filter(|value| !value.starts_with("seed.quiet-period"))
        .collect();
    set.extend(["seed.timeout=\"0s\""]);
    let resolved = resolve_text(&text, &set)?;
    let execution = Execution {
        runs: 1,
        run_cooldown: Duration::ZERO,
        drain_timeout: Duration::from_secs(10),
        transaction_cpu: crate::time::TimeMode::Real.transaction_cpu(false),
    };
    let mut runs = Vec::new();
    let error = super::run(&runtime()?, &factory(), &resolved, execution, &mut runs).unwrap_err();

    assert!(
        error.to_string().contains("seed.quiet-period=1s"),
        "{error}"
    );
    let cells = &serde_json::to_value(&runs)?[0]["cells"];
    assert_eq!(cells.as_array().map(Vec::len), Some(1), "{cells}");
    assert_eq!(cells[0]["labels"]["seed.quiet-period"], "0s");
    Ok(())
}

/// A shape of the kind `steps` that writes one key of each of two pools.
const STEPS: &str = "\
[pools.left]
keys = 10

[pools.right]
keys = 10

[shapes.both]
kind = \"steps\"
steps = [
  { op = \"read-modify-write\", pool = \"left\" },
  { op = \"read-modify-write\", pool = \"right\", source = { zipf = { theta = 1.0 } } },
]

[workloads.steps.groups.all]
instances = 1
shapes = { both = 2 }

[cell]
workload = \"steps\"
collections = 1
";

#[test]
fn a_transaction_of_steps_commits_the_writes_of_all_its_pools() -> Result<(), Box<dyn Error>> {
    let cells = run_text(STEPS, SHORT)?;
    let instance = &cells[0]["groups"][0]["instances"][0];
    assert!(cells[0]["shapes"][0]["committed"].as_u64().unwrap() > 0);
    // The pools have their own collections, so no commit is direct: a direct
    // commit writes one leaf.
    assert_eq!(instance["directCompleted"], 0, "{instance}");
    Ok(())
}

#[test]
fn a_shape_of_steps_takes_its_pools_from_its_steps() {
    let mut set = SHORT.to_vec();
    set.push("shapes.both.pool=\"left\"");
    let error = run_text(STEPS, &set).unwrap_err();
    assert!(error.to_string().contains("own pools"), "{error}");
}

/// A queue of rows of 4 counter keys: one shape appends to it, and one takes
/// from it.
const QUEUE: &str = "\
[pools.district]
keys = 4
value-bytes = 16

[pools.queue]
grows-from = \"district\"
seed-seqs = 20
rows = 2

[shapes.append]
kind = \"steps\"
steps = [{ op = \"append\", pool = \"district\", into = [\"queue\"] }]

[shapes.take]
kind = \"steps\"
steps = [{ op = \"take-first\", pool = \"district\", queue = \"queue\" }]

[shapes.latest]
kind = \"steps\"
steps = [{ op = \"read-latest\", pool = \"district\", from = [\"queue\"], seqs = 3 }]

[workloads.queue.groups.all]
instances = 1
shapes = { append = 2, take = 2, latest = 1 }

[cell]
workload = \"queue\"
collections = 1
";

#[test]
fn shapes_append_to_take_from_and_read_a_seeded_queue_of_rows() -> Result<(), Box<dyn Error>> {
    let cells = run_text(QUEUE, SHORT)?;
    let shapes = cells[0]["shapes"].as_array().unwrap();
    assert_eq!(shapes.len(), 3);
    for shape in shapes {
        assert!(shape["committed"].as_u64().unwrap() > 0, "{shape}");
    }
    Ok(())
}

#[test]
fn a_pool_of_rows_has_no_keys() {
    let mut set = SHORT.to_vec();
    set.push("pools.queue.keys=10");
    let error = run_text(QUEUE, &set).unwrap_err();
    assert!(error.to_string().contains("no `keys`"), "{error}");
}

#[test]
fn the_rows_of_a_step_grow_from_its_pool() {
    let mut set = SHORT.to_vec();
    set.extend([
        "pools.other.keys=4",
        "pools.other.value-bytes=16",
        "pools.queue.grows-from=\"other\"",
    ]);
    let error = run_text(QUEUE, &set).unwrap_err();
    assert!(error.to_string().contains("must grow from"), "{error}");
}

#[test]
fn the_seed_writes_the_rows_of_a_pool_of_rows() -> Result<(), Box<dyn Error>> {
    // A take from an empty queue only reads, and a transaction that only
    // reads writes nothing to the backend.
    let writes = |seeded: &str| -> Result<f64, Box<dyn Error>> {
        let mut set = SHORT.to_vec();
        let seeded = format!("pools.queue.seeded={seeded}");
        set.extend([
            "workloads.queue.groups.all.shapes={ take = 1 }",
            seeded.as_str(),
        ]);
        let cells = run_text(QUEUE, &set)?;
        Ok(cells[0]["costs"]["workload"]["writes"].as_f64().unwrap())
    };
    assert_eq!(writes("false")?, 0.0);
    assert!(writes("true")? > 0.0);
    Ok(())
}
