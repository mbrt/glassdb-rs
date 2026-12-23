#![cfg(not(sim))]

use std::process::{Command, Output};

use serde_json::Value;

const MEMORY_MODEL: [&str; 5] = [
    "--backend=memory",
    "--delays=s3",
    "--latency-jitter=false",
    "--prefix-depth=3",
    "--progress=never",
];

macro_rules! experiments {
    () => {
        concat!(env!("CARGO_MANIFEST_DIR"), "/../../hack/perf/experiments")
    };
}

const EXPERIMENTS: &str = experiments!();

/// The experiments that CI compares.
const CI_EXPERIMENTS: [&str; 2] = [
    concat!("--experiment=", experiments!()),
    "--tag=ci/counters",
];

fn perfbench(arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_perfbench"))
        .args(arguments)
        .output()
        .unwrap()
}

fn virtual_ci_report() -> Value {
    let output = perfbench(&[&MEMORY_MODEL[..], &["--time=virtual"], &CI_EXPERIMENTS].concat());
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

/// The experiments whose persisted records carry a timestamp. The anchor of the wall
/// clock is the start time of the process, so the size of these records, and
/// with it the delay of their writes, moves by under 1% between processes.
/// In `stale-reads-view-scan-counters`, the floor of the view stays older than
/// the bound, so its checks follow the delays of the writes, and its counters
/// move by under 1% too.
const TIMESTAMPED_EXPERIMENTS: [&str; 3] = [
    "rmw-external-counters",
    "rmw-five-leaves-counters",
    "stale-reads-view-scan-counters",
];

/// The numbers that a comparison of two revisions reads.
fn measured(report: &Value) -> Vec<Value> {
    report["experiments"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|experiment| {
            let name = experiment["name"].as_str().unwrap();
            !TIMESTAMPED_EXPERIMENTS.contains(&name)
        })
        .flat_map(|experiment| experiment["runs"][0]["cells"].as_array().unwrap())
        .flat_map(measured_shapes)
        .collect()
}

/// The numbers that a comparison reads of each shape of `cell`.
fn measured_shapes(cell: &Value) -> Vec<Value> {
    cell["shapes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|shape| {
            ["shape", "committed", "meanMs", "p50Ms", "p90Ms", "txPerSec"]
                .map(|field| shape[field].clone())
                .into()
        })
        .collect()
}

// A comparison that needs repeated runs to average out noise would lose the
// reason to use virtual time.
#[test]
fn virtual_runs_repeat_exactly() {
    let first = virtual_ci_report();
    let second = virtual_ci_report();

    let experiments = first["experiments"].as_array().unwrap();
    assert!(!experiments.is_empty());
    for experiment in experiments {
        let tags = experiment["tags"].as_array().unwrap();
        assert!(tags.contains(&"ci/counters".into()), "{experiment}");
    }
    assert_eq!(first["timeMode"], "virtual");
    assert_eq!(first["modelTimeSpeedup"], 1.0);
    assert_eq!(measured(&first), measured(&second));
}

// A parallel run must not change a result, so that the number of CPUs of the
// host does not change it: the same runs, with the same cells in the same order.
#[test]
fn parallel_chains_give_the_results_of_one_job() {
    let dir = std::env::temp_dir().join(format!("perfbench-chains-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    // Two chains of two cells: each affinity starts from the seed, and the
    // second duration continues on the instances of the first.
    let chains = dir.join("chains.toml");
    std::fs::write(
        &chains,
        format!(
            "include = [\"{EXPERIMENTS}/../configs/default.toml\"]\n\
             [cell]\nworkload = \"diag-rmw-shared\"\n\
             [[axes]]\npath = \"cell.affinity\"\nvalues = [0, 100]\n\
             [[axes]]\npath = \"cell.measure.duration\"\nvalues = [\"4s\", \"6s\"]\n\
             start = \"previous\"\n"
        ),
    )
    .unwrap();
    let experiment = format!("--experiment={}", chains.display());
    let report = |jobs: &str| -> (Value, String) {
        let arguments = [
            &MEMORY_MODEL[..],
            &["--time=virtual", "--runs=2", "--verbose", jobs, &experiment],
        ]
        .concat();
        let output = perfbench(&arguments);
        assert!(output.status.success(), "{output:?}");
        (
            serde_json::from_slice(&output.stdout).unwrap(),
            String::from_utf8(output.stderr).unwrap(),
        )
    };
    // The labels, the start, and the measured numbers of each cell of each run.
    let cells = |report: &Value| -> Vec<Value> {
        report["experiments"][0]["runs"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|run| {
                run["cells"].as_array().unwrap().iter().map(move |cell| {
                    serde_json::json!([
                        run["run"],
                        cell["labels"],
                        cell["start"],
                        measured_shapes(cell)
                    ])
                })
            })
            .collect()
    };
    let one = cells(&report("--jobs=1").0);
    let (four, log) = report("--jobs=4");

    assert_eq!(one.len(), 8);
    assert_eq!(one, cells(&four));
    // The lines of each cell print together: a header, then its own lines.
    let blocks: Vec<&str> = log.split("chains: run=").skip(1).collect();
    assert_eq!(blocks.len(), 8, "{log}");
    for block in blocks {
        assert!(
            block.lines().skip(1).all(|line| line.starts_with("  ")),
            "{log}"
        );
        assert_eq!(block.matches("warm-up took").count(), 1, "{log}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Returns whether `types` is `log cellStart (log|progress)* cellEnd cells`.
fn is_one_cell_stream(types: &[&str]) -> bool {
    let n = types.len();
    n >= 4
        && types[..2] == ["log", "cellStart"]
        && types[n - 2..] == ["cellEnd", "cells"]
        && types[2..n - 2]
            .iter()
            .all(|t| *t == "log" || *t == "progress")
}

// The process of a chain writes only events to stdout, one JSON object on
// each line, so that the parallel run can show its log and its progress.
#[test]
fn a_chain_writes_its_log_progress_and_cells_as_events() {
    let experiment = format!("--experiment={EXPERIMENTS}/rmw-shared-leaf.toml");
    let output = perfbench(
        &[
            &MEMORY_MODEL[..],
            &["--time=virtual", "--verbose", &experiment, "--chain=0"],
        ]
        .concat(),
    );
    assert!(output.status.success(), "{output:?}");
    let events: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let types: Vec<&str> = events
        .iter()
        .map(|event| event["type"].as_str().unwrap())
        .collect();
    // The header of the cell, then the events of the cell, then the cells.
    let grammar = is_one_cell_stream(&types);
    assert!(grammar, "{types:?}");
    let cells = events.last().unwrap()["cells"].as_array().unwrap();
    assert_eq!(cells.len(), 1);
    assert_eq!(output.stderr, b"");
}

/// Reports whether `line` has `run` as a whole token, so that `run=1` does not
/// match `run=10`.
fn names_run(line: &str, run: &str) -> bool {
    line.split(|c: char| !c.is_ascii_alphanumeric() && c != '=')
        .any(|token| token == run)
}

// Without `--verbose`, the log has only the notes about a cell, each after
// the line that names its cell.
#[test]
fn the_default_log_names_the_cell_of_each_note_and_nothing_else() {
    let experiment = format!("--experiment={EXPERIMENTS}/rmw-shared-leaf.toml");
    let arguments = |jobs, until| {
        let until = format!("--set=cell.measure.until=\"{until}\"");
        let output = perfbench(
            &[
                &MEMORY_MODEL[..],
                &[
                    "--time=virtual",
                    "--runs=2",
                    jobs,
                    &experiment,
                    &until,
                    "--set=cell.measure.duration=\"1s\"",
                    "--set=cell.measure.max-duration=\"1s\"",
                ],
            ]
            .concat(),
        );
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stderr).unwrap()
    };
    for jobs in ["--jobs=1", "--jobs=2"] {
        // A fixed window ends on time, so there is no note.
        assert_eq!(arguments(jobs, "duration"), "", "{jobs}");
        // 1,000 commits of each shape do not fit in 1 s.
        let log = arguments(jobs, "converged");
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 4, "{jobs}: {log}");
        let mut runs = Vec::new();
        for pair in lines.chunks(2) {
            let (cell, note) = (pair[0], pair[1]);
            assert!(cell.contains("rmw-shared-leaf"), "{jobs}: {log}");
            assert!(!note.contains("rmw-shared-leaf"), "{jobs}: {log}");
            runs.extend(
                ["run=1", "run=2"]
                    .into_iter()
                    .filter(|run| names_run(cell, run)),
            );
        }
        runs.sort();
        assert_eq!(runs, ["run=1", "run=2"], "{jobs}: {log}");
    }
}

// A cell that fails has no result, so its error names it at every level of
// the log.
#[test]
fn the_error_of_a_cell_names_the_cell() {
    let experiment = format!("--experiment={EXPERIMENTS}/split-merge-fight.toml");
    for jobs in ["--jobs=1", "--jobs=2"] {
        let output = perfbench(
            &[
                &MEMORY_MODEL[..],
                &[
                    "--time=virtual",
                    jobs,
                    &experiment,
                    // No seed can stay quiet for longer than its timeout.
                    "--set=seed.timeout=\"1s\"",
                    "--set=seed.quiet-period=\"100s\"",
                ],
            ]
            .concat(),
        );
        assert!(!output.status.success(), "{jobs}: {output:?}");
        // The error is the only line: no other line names the cell again.
        let stderr = String::from_utf8(output.stderr).unwrap();
        let lines: Vec<&str> = stderr.lines().collect();
        assert_eq!(lines.len(), 1, "{jobs}: {stderr}");
        assert!(lines[0].contains("split-merge-fight"), "{jobs}: {stderr}");
        assert!(names_run(lines[0], "run=1"), "{jobs}: {stderr}");
    }
}

#[test]
fn virtual_time_rejects_what_it_cannot_skip() {
    let arguments = ["--backend=fakes3", "--time=virtual"];
    let output = perfbench(&[arguments.as_slice(), &CI_EXPERIMENTS].concat());
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("needs --backend=memory"), "{stderr}");
}

#[test]
fn a_failed_experiment_keeps_the_results_of_the_experiments_before_it() {
    for jobs in ["--jobs=1", "--jobs=2"] {
        failed_experiment_keeps_the_experiments_before_it(jobs);
    }
}

fn failed_experiment_keeps_the_experiments_before_it(jobs: &str) {
    let dir = std::env::temp_dir().join(format!("perfbench-partial-{}{jobs}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let first = format!("--experiment={EXPERIMENTS}/read-warm.toml");
    // A pass condition needs a sequence source, and the runner finds out only
    // when the cell starts.
    let failing = dir.join("no_passes.toml");
    std::fs::write(
        &failing,
        format!(
            "include = [\"{EXPERIMENTS}/../configs/default.toml\"]\n\
             [cell]\nworkload = \"diag-read\"\n[cell.measure]\nuntil = \"passes\"\n"
        ),
    )
    .unwrap();
    let output = dir.join("result.json");
    let result = perfbench(
        &[
            &MEMORY_MODEL[..],
            &[
                "--time=virtual",
                jobs,
                &first,
                &format!("--experiment={}", failing.display()),
                &format!("--output={}", output.display()),
            ],
        ]
        .concat(),
    );

    assert!(!result.status.success());
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(
        stderr.contains("Error: \"no_passes: run=1 cell: the end condition needs passes"),
        "{stderr}"
    );
    // A process of a chain does not print the error that the parent prints.
    assert_eq!(
        stderr.matches("the end condition needs passes").count(),
        1,
        "{stderr}"
    );
    let report: Value = serde_json::from_slice(&std::fs::read(&output).unwrap()).unwrap();
    let names: Vec<_> = report["experiments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|experiment| experiment["name"].clone())
        .collect();
    assert_eq!(names, ["read-warm"]);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A cached stale read-only transaction does no backend operation, so only the
/// wait after each transaction advances model time. Without it, the run spins
/// and never ends.
#[test]
fn transactions_with_no_backend_operation_advance_virtual_time() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_perfbench"))
        .args(MEMORY_MODEL)
        .args([
            "--time=virtual",
            "--jobs=1",
            &format!("--experiment={EXPERIMENTS}/stale-reads.toml"),
            "--set=cell.workers=1",
            "--set=pools.wide.keys=200",
            "--set=seed.quiet-period=\"0s\"",
            "--set=cell.gc=false",
            "--set=cell.warm-up.timeout=\"0s\"",
            "--set=cell.measure.until=\"duration\"",
            "--set=cell.measure.duration=\"500ms\"",
            "--set=cell.measure.max-duration=\"2s\"",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    while child.try_wait().unwrap().is_none() {
        if std::time::Instant::now() > deadline {
            child.kill().unwrap();
            panic!("virtual time did not advance");
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let shapes = report["experiments"][0]["runs"][0]["cells"][0]["shapes"]
        .as_array()
        .unwrap();
    let ro = shapes
        .iter()
        .find(|s| s["shape"] == "ro-single-stale")
        .unwrap();
    assert!(ro["committed"].as_u64().unwrap() > 0, "{ro}");
}

// A leaf over the soft cap after the quiet seed splits under the writes of the
// cell, so that the cell has splits that its load does not cause.
#[test]
fn writes_without_growth_split_no_leaf_of_a_quiet_seed() {
    let output = perfbench(
        &[
            &MEMORY_MODEL[..],
            &[
                "--time=virtual",
                &format!("--experiment={EXPERIMENTS}/writes-without-growth.toml"),
                "--set=cell.workload=\"one\"",
                "--set=cell.workers=3",
                "--set=pools.left.keys=480",
                "--set=cell.measure.duration=\"10s\"",
            ],
        ]
        .concat(),
    );
    assert!(output.status.success(), "{output:?}");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let cell = &report["experiments"][0]["runs"][0]["cells"][0];
    assert!(cell["seed"]["splits"].as_u64().unwrap() > 0, "{cell}");
    assert_eq!(cell["warmup"]["splitCompleted"], 0);
    assert_eq!(cell["measure"]["splitCompleted"], 0);
}
