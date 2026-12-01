"""Read `perfbench` result files (schema version 3) into pandas frames.

This module is the only place that knows the on-disk layout of the `perfbench`
JSON envelope. `compare.py` and `plot_results.py` both build on it, so a schema
change needs one edit here instead of one per consumer.

Legacy formats (`mixbench.json`, `rtbench` CSVs) are not read here. Consumers
that still support them adapt them locally.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

import pandas as pd

SCHEMA_VERSION = 3
SHAPES = ("rwSingle", "rwMany", "roSingle", "roMulti")
# The shapes of the mixed workloads, by their names in the configuration.
SHAPE_NAMES = {
    "rw-single": "rwSingle",
    "rw-many": "rwMany",
    "ro-single": "roSingle",
    "ro-multi": "roMulti",
}
# The mixed workloads, and the mode that the plots and tables name them by.
MIXED_MODES = {"low-conflict": "lo", "high-conflict": "hi"}
# The experiments whose cells are mixed workloads.
MIXED_EXPERIMENTS = ("mixed", "ci", "workers", "affinity")
# The readers of the `stale-reads` experiment, by their names in the
# configuration: the keys of a transaction, and the read. `strong` is
# `Database::tx`, `stale` a stale view for each transaction, and `view` one
# stale view for all transactions of a worker.
STALE_READERS = {
    "ro-single": (1, "strong"),
    "ro-multi": (10, "strong"),
    "ro-single-stale": (1, "stale"),
    "ro-multi-stale": (10, "stale"),
    "ro-single-view": (1, "view"),
    "ro-multi-view": (10, "view"),
}
# The pool of the `conflict-sweep` experiment, and the label of its cells
# (`keys<K>-pool<N>`: keys for each transaction, and keys of the pool).
CONFLICT_POOL_PATH = "pools.sweep.keys"
CONFLICT_LABEL = re.compile(r"keys([1-9][0-9]*)-pool[1-9][0-9]*")


class ReportError(ValueError):
    """A result file does not follow the `perfbench` schema."""


@dataclass(frozen=True)
class ReportMetadata:
    scenario: str
    backend: str
    time_mode: str
    model_time_speedup: float


def throttled_fraction(cell: dict) -> float:
    """Return the part of the S3 attempts of a cell that S3 throttled, or NaN
    when the cell has no `s3Attempts` (a storage other than S3)."""
    attempts = cell.get("s3Attempts")
    if not isinstance(attempts, dict):
        return float("nan")
    total = throttled = 0
    for kind in ("reads", "writes"):
        outcomes = _object(attempts.get(kind), f"s3Attempts.{kind}")
        total += _integer(outcomes.get("attempts"), f"s3Attempts.{kind}.attempts")
        throttled += _integer(
            outcomes.get("throttled"), f"s3Attempts.{kind}.throttled"
        )
    return throttled / total if total else 0.0


def body_replays(cell: dict) -> int:
    # Older perfbench JSON used ``retries`` for body replay counts.
    return cell.get("replays", cell.get("retries", 0))


def body_replays_per_tx(mapping: dict) -> float:
    return mapping.get("replaysPerTx", mapping.get("retriesPerTx", 0))


def read_envelope(path: Path, name: str | None = None) -> dict[str, Any]:
    """Load one experiment of a result file, as `check_envelope` returns it."""
    return check_envelope(_load(path), str(path), name=name)


def experiment_names(path: Path) -> list[str]:
    """Return the names of the experiments in one result file."""
    return [experiment["name"] for experiment in _experiments(_load(path), str(path))]


def check_envelope(
    report: Any, source: str, scenario: str | None = None, name: str | None = None
) -> dict[str, Any]:
    """Return one experiment of `report` as an envelope.

    The envelope has the fields of the report, and the `scenario` (the name),
    the `experiment`, and the `runs` of one experiment. `name` selects the
    experiment, and `scenario` checks its kind. With neither, the report must
    have one experiment, or one of the kind of `scenario`.
    """
    experiments = _experiments(report, source)
    accepted = MIXED_EXPERIMENTS if scenario == "mixed" else (scenario,)
    names = [experiment["name"] for experiment in experiments]
    if name is not None:
        matches = [e for e in experiments if e["name"] == name]
    elif scenario is not None:
        matches = [e for e in experiments if e["name"] == scenario] or [
            e for e in experiments if e["name"] in accepted
        ]
    else:
        matches = experiments
    if len(matches) != 1:
        wanted = name or scenario
        what = f"one {wanted} experiment" if wanted else "one experiment"
        raise ReportError(f"{source}: expected {what}, got {names}")
    experiment = matches[0]
    if scenario is not None and experiment["name"] not in accepted:
        raise ReportError(
            f"{source}: expected a {scenario} experiment, got {experiment['name']}"
        )
    header = {key: value for key, value in report.items() if key != "experiments"}
    return {
        **header,
        "scenario": experiment["name"],
        "experiment": experiment,
        "runs": experiment.get("runs"),
    }


def metadata(report: dict[str, Any], source: str) -> ReportMetadata:
    backend = report.get("backend")
    if not isinstance(backend, str) or not backend:
        raise ReportError(f"{source}: backend must be a non-empty string")
    return ReportMetadata(
        scenario=report["scenario"],
        backend=backend,
        # A result of an older harness has no time mode, and ran in real time.
        time_mode=report.get("timeMode", "real"),
        model_time_speedup=_number(
            report.get("modelTimeSpeedup"), f"{source}: modelTimeSpeedup"
        ),
    )


def runs(report: dict[str, Any], source: str) -> list[tuple[int, dict[str, Any]]]:
    """Return `(run id, run)` pairs, rejecting duplicate run ids."""
    result: list[tuple[int, dict[str, Any]]] = []
    seen: set[int] = set()
    for index, value in enumerate(_array(report.get("runs"), f"{source}: runs")):
        run = _object(value, f"{source}: runs[{index}]")
        run_id = _integer(run.get("run"), f"{source}: runs[{index}].run", minimum=1)
        if run_id in seen:
            raise ReportError(f"{source}: duplicate run {run_id}")
        seen.add(run_id)
        result.append((run_id, run))
    return result


def mixed_cells(
    report: dict[str, Any], source: str, name: str | None = None
) -> list[dict[str, Any]]:
    """Flatten the mixed experiment of a report into cells that each carry
    their `run` id.

    Each cell also carries the `mode` of its workload, and its shapes the
    names of the mixed shapes, as the plots and tables name them.
    """
    report = check_envelope(report, source, "mixed", name)
    cells: list[dict[str, Any]] = []
    for run_id, run in runs(report, source):
        run_cells = _array(run.get("cells"), f"{source}: run {run_id}.cells")
        for index, value in enumerate(run_cells):
            label = f"{source}: run {run_id} cell {index}"
            cell = _object(value, label)
            failures = _integer(cell.get("failures"), f"{label}.failures")
            if failures:
                raise ReportError(f"{label}: contains {failures} failures")
            mode = MIXED_MODES.get(cell.get("workload"))
            if mode is None:
                raise ReportError(
                    f"{label}: workload {cell.get('workload')!r} is not a mixed workload"
                )
            shapes = [
                {**shape, "shape": SHAPE_NAMES.get(shape.get("shape"), shape.get("shape"))}
                for shape in _array(cell.get("shapes"), f"{label}.shapes")
                if isinstance(shape, dict)
            ]
            ops = cell.get("aggregateOps")
            cells.append(
                {
                    **cell,
                    "run": run_id,
                    "mode": mode,
                    "shapes": shapes,
                    "sharedPct": _shared_pct(report, cell),
                    **({"aggregateOps": ops} if ops is not None else {}),
                }
            )
    return cells


def read_mixed(
    path: Path, *, require_converged: bool, name: str | None = None
) -> tuple[ReportMetadata, pd.DataFrame]:
    """Load the mixed experiment `name` of a report into one row per run,
    cell, and shape.

    With `require_converged`, a shape that hit its time cap before reaching the
    target commits per window is an error instead of a plotted point.

    `throughput_p10`, `throughput_p50` and `throughput_p90` are percentiles of
    the shape's throughput windows. Reports written before the windows existed
    have no distribution: their `throughput_p50` is the shape's throughput, and
    their `throughput_p10` and `throughput_p90` are NaN.
    """
    source = str(path)
    raw = _load(path)
    meta = metadata(check_envelope(raw, source, "mixed", name), source)
    rows: list[dict[str, Any]] = []
    seen_cells: set[tuple[int, str, int, int, int]] = set()
    for cell_index, cell in enumerate(mixed_cells(raw, source, name)):
        run_id = cell["run"]
        label = f"{source}: run {run_id} cell {cell_index}"
        mode = cell["mode"]
        affinity = _integer(cell.get("affinityPct"), f"{label}.affinityPct")
        if affinity > 100:
            raise ReportError(f"{label}.affinityPct must not exceed 100")
        databases = _integer(cell.get("databases"), f"{label}.databases", minimum=1)
        database_limit = _integer(
            cell.get("databaseLimit"), f"{label}.databaseLimit", minimum=1
        )
        workers = _integer(
            cell.get("workersPerShape"), f"{label}.workersPerShape", minimum=1
        )
        if databases != min(database_limit, workers):
            raise ReportError(
                f"{label}: databases={databases} does not equal "
                f"min(databaseLimit={database_limit}, workersPerShape={workers})"
            )

        identity = (run_id, mode, affinity, database_limit, workers)
        if identity in seen_cells:
            raise ReportError(f"{label}: duplicate mixed cell {identity}")
        seen_cells.add(identity)

        shapes = _cell_shapes(cell, label, require_converged)
        for name in SHAPES:
            shape = shapes[name]
            p50_ms = _number(shape.get("p50Ms"), f"{label}.{name}.p50Ms")
            p90_ms = _number(shape.get("p90Ms"), f"{label}.{name}.p90Ms")
            if p90_ms < p50_ms:
                raise ReportError(
                    f"{label}.{name}: p90Ms={p90_ms} is below p50Ms={p50_ms}"
                )
            throughput = _number(shape.get("txPerSec"), f"{label}.{name}.txPerSec")
            throughput_p10, throughput_p50, throughput_p90 = _window_percentiles(
                shape, f"{label}.{name}"
            )
            if math.isnan(throughput_p50):
                throughput_p50 = throughput
            rows.append(
                {
                    "run": run_id,
                    "mode": mode,
                    "affinity": affinity,
                    "database_limit": database_limit,
                    "databases": databases,
                    "workers": workers,
                    "shape": name,
                    "throughput": throughput,
                    "throughput_p10": throughput_p10,
                    "throughput_p50": throughput_p50,
                    "throughput_p90": throughput_p90,
                    "p50_ms": p50_ms,
                    "p90_ms": p90_ms,
                    "converged": shape.get("converged") is True,
                    "throttled": throttled_fraction(cell),
                }
            )

    if not rows:
        raise ReportError(f"{source}: report has no mixed cells")
    return meta, pd.DataFrame(rows)


def read_stale(
    path: Path, *, require_converged: bool, name: str | None = None
) -> tuple[ReportMetadata, pd.DataFrame]:
    """Load the `stale-reads` experiment of a report into one row per run,
    cell, and reader, with the `keys` and the `read` of the reader.

    With `require_converged`, a reader that hit its time cap before reaching
    the target commits per window is an error. The writers only give the load,
    so the result has no entry for them. The result has no entry for the other
    shapes of a cell either, such as the scans.
    """
    source = str(path)
    report = check_envelope(_load(path), source, "stale-reads", name)
    meta = metadata(report, source)
    expected = set(STALE_READERS)
    rows: list[dict[str, Any]] = []
    seen: set[tuple[int, int]] = set()
    for run_id, run in runs(report, source):
        cells = _array(run.get("cells"), f"{source}: run {run_id}.cells")
        for index, value in enumerate(cells):
            label = f"{source}: run {run_id} cell {index}"
            cell = _object(value, label)
            failures = _integer(cell.get("failures"), f"{label}.failures")
            if failures:
                raise ReportError(f"{label}: contains {failures} failures")
            workers = _integer(
                cell.get("workersPerShape"), f"{label}.workersPerShape", minimum=1
            )
            if (run_id, workers) in seen:
                raise ReportError(f"{label}: duplicate cell with {workers} workers")
            seen.add((run_id, workers))
            shapes: dict[str, dict[str, Any]] = {}
            for value in _array(cell.get("shapes"), f"{label}.shapes"):
                shape = _object(value, f"{label}.shapes")
                shapes[shape.get("shape")] = shape
            if not expected <= set(shapes):
                raise ReportError(
                    f"{label}: shapes are {sorted(shapes, key=str)}; "
                    f"expected at least {sorted(expected)}"
                )
            for name, (keys, read) in STALE_READERS.items():
                shape = shapes[name]
                if require_converged and shape.get("converged") is not True:
                    raise ReportError(f"{label}: shape {name} did not converge")
                mean_ms = _number(shape.get("meanMs"), f"{label}.{name}.meanMs")
                p50_ms = _number(shape.get("p50Ms"), f"{label}.{name}.p50Ms")
                p90_ms = _number(shape.get("p90Ms"), f"{label}.{name}.p90Ms")
                if p90_ms < p50_ms:
                    raise ReportError(
                        f"{label}.{name}: p90Ms={p90_ms} is below p50Ms={p50_ms}"
                    )
                rows.append(
                    {
                        "run": run_id,
                        "workers": workers,
                        "keys": keys,
                        "read": read,
                        "mean_ms": mean_ms,
                        "p50_ms": p50_ms,
                        "p90_ms": p90_ms,
                        "converged": shape.get("converged") is True,
                        "throttled": throttled_fraction(cell),
                    }
                )
    return meta, pd.DataFrame(rows)


def conflict_probability(pool_keys: int, tx_keys: int, workers: int) -> float:
    """Return the chance that a transaction shares a key with a concurrent one.

    All `workers` run a transaction of `tx_keys` distinct keys, drawn at random
    from `pool_keys` keys. The result is the chance that a given transaction
    shares at least one key with at least one of the other `workers - 1`
    transactions. It is an upper bound for the transactions that really
    overlap in time, because a worker is not always inside a transaction.
    """
    if tx_keys >= pool_keys:
        return 1.0 if workers > 1 else 0.0
    # The chance that two transactions share no key.
    disjoint = math.comb(pool_keys - tx_keys, tx_keys) / math.comb(pool_keys, tx_keys)
    return 1.0 - disjoint ** (workers - 1)


def read_conflict_sweep(
    path: Path, *, require_converged: bool, name: str | None = None
) -> tuple[ReportMetadata, pd.DataFrame]:
    """Load the `conflict-sweep` experiment `name` of a report into one row per
    run and cell.

    A cell has one shape: read-modify-write transactions of `tx_keys` keys
    from a pool of `pool_keys` keys, on `databases` database instances. `conflict_probability` is the chance that
    a transaction shares a key with a concurrent one (see
    `conflict_probability`), and `replays_per_tx` is what the run measured.
    The throughput and latency columns are those of `read_mixed`.
    """
    source = str(path)
    report = check_envelope(_load(path), source, "conflict-sweep", name)
    meta = metadata(report, source)
    rows: list[dict[str, Any]] = []
    seen: set[tuple[int, int, int, int]] = set()
    for run_id, run in runs(report, source):
        cells = _array(run.get("cells"), f"{source}: run {run_id}.cells")
        for index, value in enumerate(cells):
            label = f"{source}: run {run_id} cell {index}"
            cell = _object(value, label)
            failures = _integer(cell.get("failures"), f"{label}.failures")
            if failures:
                raise ReportError(f"{label}: contains {failures} failures")
            databases = _integer(cell.get("databases"), f"{label}.databases", minimum=1)
            cell_label = (cell.get("labels") or {}).get("conflict", "")
            match = CONFLICT_LABEL.fullmatch(str(cell_label))
            if match is None:
                raise ReportError(
                    f"{label}: conflict label {cell_label!r} is not keys<K>-pool<N>"
                )
            tx_keys = int(match.group(1))
            pool_keys = _integer(
                (cell.get("parameters") or {}).get(CONFLICT_POOL_PATH),
                f"{label}.parameters.{CONFLICT_POOL_PATH}",
                minimum=1,
            )
            shapes = _array(cell.get("shapes"), f"{label}.shapes")
            if len(shapes) != 1:
                raise ReportError(f"{label}: expected one shape")
            shape = _object(shapes[0], f"{label}.shapes[0]")
            workers = _integer(shape.get("workers"), f"{label}.workers", minimum=1)
            if require_converged and shape.get("converged") is not True:
                raise ReportError(f"{label}: cell did not converge")
            identity = (run_id, databases, tx_keys, pool_keys)
            if identity in seen:
                raise ReportError(f"{label}: duplicate conflict cell {identity}")
            seen.add(identity)
            p50_ms = _number(shape.get("p50Ms"), f"{label}.p50Ms")
            p90_ms = _number(shape.get("p90Ms"), f"{label}.p90Ms")
            if p90_ms < p50_ms:
                raise ReportError(f"{label}: p90Ms={p90_ms} is below p50Ms={p50_ms}")
            throughput = _number(shape.get("txPerSec"), f"{label}.txPerSec")
            throughput_p10, throughput_p50, throughput_p90 = _window_percentiles(
                shape, label
            )
            if math.isnan(throughput_p50):
                throughput_p50 = throughput
            ops = _object(cell.get("aggregateOps"), f"{label}.aggregateOps")
            rows.append(
                {
                    "run": run_id,
                    "databases": databases,
                    "tx_keys": tx_keys,
                    "pool_keys": pool_keys,
                    "workers": workers,
                    "conflict_probability": conflict_probability(
                        pool_keys, tx_keys, workers
                    ),
                    "replays_per_tx": body_replays_per_tx(ops),
                    "throughput": throughput,
                    "throughput_p10": throughput_p10,
                    "throughput_p50": throughput_p50,
                    "throughput_p90": throughput_p90,
                    "p50_ms": p50_ms,
                    "p90_ms": p90_ms,
                    "converged": shape.get("converged") is True,
                    "throttled": throttled_fraction(cell),
                }
            )
    if not rows:
        raise ReportError(f"{source}: report has no conflict cells")
    return meta, pd.DataFrame(rows)


def read_contention(paths: Sequence[Path]) -> pd.DataFrame:
    """Load contention reports into one row of stats per run and cell.

    Several files are numbered as consecutive runs, so independently produced
    single-run files can be pooled.
    """
    stats = []
    for run_id, source, run in _numbered_runs(paths, "contention"):
        cells = _array(run.get("cells"), f"{source}: run {run_id}.cells")
        for index, value in enumerate(cells):
            label = f"{source}: run {run_id} cell {index}"
            cell = _object(value, label)
            if _integer(cell.get("failures"), f"{label}.failures"):
                raise ReportError(f"{label}: contention cell did not complete cleanly")
            num_keys, overlap = _overlap(cell, label)
            shapes = _array(cell.get("shapes"), f"{label}.shapes")
            if len(shapes) != 1:
                raise ReportError(f"{label}: expected one contention shape")
            shape = _object(shapes[0], f"{label}.shapes[0]")
            protocol = _object(cell.get("aggregateProtocol"), f"{label}.aggregateProtocol")
            measure = _object(cell.get("measure"), f"{label}.measure")
            committed = _integer(shape.get("committed"), f"{label}.committed")
            identity = {
                "run": run_id,
                "num-keys": num_keys,
                "overlap": overlap,
                "overlap-pct": 100 * overlap // num_keys,
            }
            tx_per_sec = _number(shape.get("txPerSec"), f"{label}.txPerSec")
            stats.append(
                {
                    **identity,
                    "count": committed,
                    "cell-duration-ms": (
                        committed * 1000.0 / tx_per_sec if tx_per_sec else 0.0
                    ),
                    "tx-per-sec": tx_per_sec,
                    "p50-ms": _number(shape.get("p50Ms"), f"{label}.p50Ms"),
                    "p90-ms": _number(shape.get("p90Ms"), f"{label}.p90Ms"),
                    "num-replays": _integer(protocol.get("replays"), f"{label}.replays"),
                    "direct-candidates": round(
                        _number(
                            protocol.get("directCandidatesPerTx"),
                            f"{label}.directCandidatesPerTx",
                        )
                        * committed
                    ),
                    "direct-completed": round(
                        _number(
                            protocol.get("directCompletedPerTx"), f"{label}.directCompletedPerTx"
                        )
                        * committed
                    ),
                    "worker-drain-ms": _number(
                        measure.get("workerDrainMs"), f"{label}.workerDrainMs"
                    ),
                }
            )
    return pd.DataFrame(stats)


def read_inline_pressure(paths: Sequence[Path]) -> pd.DataFrame:
    """Load inline-pressure reports into one row per run and phase."""
    fields = {
        "logicalTx": "logical-tx",
        "wallMs": "wall-ms",
        "txPerSec": "tx-per-sec",
        "p50Ms": "p50-ms",
        "p90Ms": "p90-ms",
        "replays": "replays",
        "lockCalls": "lock-calls",
        "directCandidates": "direct-candidates",
        "directCompleted": "direct-completed",
        "backendOps": "backend-ops",
        "writeBytes": "write-bytes",
        # Before the split and merge counters separated, these two columns
        # also counted merge candidates and deferrals.
        "splitCandidates": "split-candidates",
        "splitCompleted": "split-completed",
        "splitDeferred": "split-deferred",
        "mergeCompleted": "merge-completed",
        # Earlier perfbench versions counted the inline pressure splits of
        # ADR-056 in fixed trigger and settle phases.
        "pressureCandidates": "pressure-candidates",
        "pressureCompleted": "pressure-completed",
        "pressureDeferred": "pressure-deferred",
        "pressureDiscarded": "pressure-discarded",
    }
    rows = []
    for run_id, source, run in _numbered_runs(paths, "inline-pressure"):
        cells = _array(run.get("cells"), f"{source}: run {run_id}.cells")
        for index, value in enumerate(cells):
            phase = _inline_phase(_object(value, f"{source}: run {run_id} cell {index}"))
            row = {"run": run_id, "phase": phase.get("phase")}
            row.update(
                {
                    column: body_replays(phase)
                    if field == "replays"
                    else phase.get(field)
                    for field, column in fields.items()
                }
            )
            rows.append(row)
    return pd.DataFrame(rows)


def _inline_phase(cell: dict[str, Any]) -> dict[str, Any]:
    """Return the fields of one phase of an inline-pressure cell."""
    shape = (cell.get("shapes") or [{}])[0]
    ops = cell.get("aggregateOps") or {}
    protocol = cell.get("aggregateProtocol") or {}
    committed = shape.get("committed", 0)
    instances = [
        instance
        for group in cell.get("groups", [])
        for instance in group.get("instances", [])
    ]

    def total(field: str) -> int:
        return sum(instance.get(field, 0) for instance in instances)

    return {
        "phase": (cell.get("labels") or {}).get("phase"),
        "logicalTx": committed,
        "wallMs": (cell.get("measure") or {}).get("wallMs"),
        "txPerSec": shape.get("txPerSec") if committed else None,
        "p50Ms": shape.get("p50Ms") if committed else None,
        "p90Ms": shape.get("p90Ms") if committed else None,
        "replays": protocol.get("replays", 0),
        "lockCalls": protocol.get("lockCalls", 0),
        "directCandidates": total("directCandidates"),
        "directCompleted": total("directCompleted"),
        "backendOps": ops.get("backendOps"),
        "writeBytes": ops.get("writeBytes"),
        "splitCandidates": total("splitCandidates"),
        "splitCompleted": total("splitCompleted"),
        "splitDeferred": total("splitDeferred"),
        "mergeCompleted": total("mergeCompleted"),
    }


def _overlap(cell: dict[str, Any], label: str) -> tuple[int, int]:
    """Return the keys and the shared keys of a contention cell."""
    experiment = cell.get("parameters") or {}
    keys = experiment.get("keys")
    shared = experiment.get("shared")
    return (
        _integer(keys, f"{label}.parameters.keys", minimum=1),
        _integer(shared, f"{label}.parameters.shared", minimum=1),
    )


def _shared_pct(report: dict[str, Any], cell: dict[str, Any]) -> int | None:
    """Return the shared percentage of the stripes of a mixed cell."""
    return (cell.get("parameters") or {}).get("sharedPct")


def _numbered_runs(
    paths: Sequence[Path], scenario: str
) -> list[tuple[int, str, dict[str, Any]]]:
    """Return `(run id, source, run)` for every run in `paths`.

    A single file keeps its own run ids. Several files are numbered as
    consecutive runs, since each one was produced on its own.
    """
    result: list[tuple[int, str, dict[str, Any]]] = []
    for path in paths:
        source = str(path)
        report = check_envelope(_load(path), source, scenario)
        for own_id, run in runs(report, source):
            result.append((len(result) + 1 if len(paths) > 1 else own_id, source, run))
    return result


def _cell_shapes(
    cell: dict[str, Any], label: str, require_converged: bool
) -> dict[str, dict[str, Any]]:
    shapes: dict[str, dict[str, Any]] = {}
    for index, value in enumerate(_array(cell.get("shapes"), f"{label}.shapes")):
        shape_label = f"{label}.shapes[{index}]"
        shape = _object(value, shape_label)
        name = shape.get("shape")
        if name not in SHAPES:
            raise ReportError(f"{shape_label}: unknown shape {name!r}")
        if name in shapes:
            raise ReportError(f"{label}: duplicate shape {name}")
        if require_converged and shape.get("converged") is not True:
            raise ReportError(f"{label}: shape {name} did not converge")
        shapes[name] = shape
    if set(shapes) != set(SHAPES):
        raise ReportError(
            f"{label}: shapes are {sorted(shapes)}; expected {sorted(SHAPES)}"
        )
    return shapes


def _window_percentiles(
    shape: dict[str, Any], label: str
) -> tuple[float, float, float]:
    """Return the p10, p50 and p90 of a shape's window throughputs, in tx/s."""
    if "windowCounts" not in shape:
        return math.nan, math.nan, math.nan
    counts = [
        _integer(count, f"{label}.windowCounts")
        for count in _array(shape["windowCounts"], f"{label}.windowCounts")
    ]
    window_ms = _number(shape.get("windowMs"), f"{label}.windowMs")
    if not counts or window_ms == 0:
        return math.nan, math.nan, math.nan
    rates = pd.Series(counts, dtype=float) / (window_ms / 1000)
    return (
        float(rates.quantile(0.1)),
        float(rates.quantile(0.5)),
        float(rates.quantile(0.9)),
    )


def _experiments(report: Any, source: str) -> list[dict[str, Any]]:
    """Return the experiments of a supported report."""
    if not isinstance(report, dict) or report.get("schemaVersion") != SCHEMA_VERSION:
        raise ReportError(
            f"{source}: expected a schema-version {SCHEMA_VERSION} perfbench report"
        )
    experiments = _array(report.get("experiments"), f"{source}: experiments")
    for index, value in enumerate(experiments):
        experiment = _object(value, f"{source}: experiments[{index}]")
        if not isinstance(experiment.get("name"), str):
            raise ReportError(f"{source}: experiments[{index}].name must be a string")
    return experiments


def _load(path: Path) -> Any:
    try:
        return json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise ReportError(f"cannot read {path}: {error}") from error


def _object(value: Any, field: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ReportError(f"{field} must be an object")
    return value


def _array(value: Any, field: str) -> list[Any]:
    if not isinstance(value, list):
        raise ReportError(f"{field} must be an array")
    return value


def _integer(value: Any, field: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ReportError(f"{field} must be an integer >= {minimum}")
    return value


def _number(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ReportError(f"{field} must be a number")
    result = float(value)
    if not math.isfinite(result) or result < 0:
        raise ReportError(f"{field} must be finite and nonnegative")
    return result
