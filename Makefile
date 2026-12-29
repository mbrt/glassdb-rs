.PHONY: test test-unit test-sim test-bench test-formal test-formal-proof test-formal-all lint format build clean bench bench-all flamegraph interface-diff

# Flags for every build under the in-repo deterministic simulation executor:
# `--cfg sim` routes spawn/time/randomness through it, and `--cfg tokio_unstable`
# lets it seed tokio's `select!` branch-poll RNG (see crates/glassdb-concurr).
SIM_RUSTFLAGS = --cfg sim --cfg tokio_unstable

build:
	cargo build --workspace

clean:
	cargo clean

# Run all database checks. Benchmark checks belong to performance CI.
test: lint test-unit test-sim

# Default features only: the cloud SDKs stay in the test binaries of their
# backend crates, and probes stay off. Lint still compiles every feature.
test-unit:
	cargo test --workspace --exclude glassdb-bench-scale

test-bench:
	python3 -m unittest hack.ci.test_perf_report hack.ci.test_perf_compare
	# The plot and comparison tools declare their dependencies as uv scripts.
	cd hack/perf && for test in test_perfbench_results test_compare test_plot_results; do \
		uv run --script $$test.py || exit 1; \
	done
	cargo test -p glassdb-bench-scale
	cargo test --workspace --bench '*'

# Check the TLA+ models in spec/tla and spec/apalache with TLC
# (docs/guides/formal-model.md). Needs Java. It is not part of `make test`.
test-formal:
	hack/tla/check.sh

# Check the inductive proofs in spec/apalache with Apalache. Needs Java 17.
test-formal-proof:
	hack/tla/prove.sh

# Run every formal check. Each part uses most of the cores, so they run one
# after the other, also with `make -j`.
test-formal-all:
	$(MAKE) test-formal
	$(MAKE) test-formal-proof

lint:
	cargo fmt --all -- --check
	cargo clippy --all-targets --all-features -- -D warnings
	# Compile and lint every simulation branch without running ordinary tests under
	# the deterministic runtime adapters.
	RUSTFLAGS="$(SIM_RUSTFLAGS)" cargo clippy --lib --tests \
		-p glassdb-data -p glassdb-concurr -p glassdb-backend \
		-p glassdb-storage -p glassdb-trans -p glassdb \
		--features glassdb-storage/sim,glassdb/sim -- -D warnings

format:
	cargo fmt --all

# The interface tool, at a fixed revision. It installs into the target
# directory, so that it does not replace a version on the PATH, and each
# revision has its own directory.
OVERARCHER_REV = c48fb9b5de7be5945b00a12f0d55fbb9b6cebdad
OVERARCHER_ROOT = target/tools/overarcher-$(OVERARCHER_REV)
OVERARCHER = $(OVERARCHER_ROOT)/bin/overarcher

$(OVERARCHER):
	cargo install --quiet --locked --root $(OVERARCHER_ROOT) \
		--git https://github.com/mbrt/overarcher --rev $(OVERARCHER_REV) overarcher

# Show the interface changes since BASE, by default the merge-base with main:
# the user interface of `glassdb`, the interfaces of the other crates, and the
# internal interfaces of each crate. The tool builds the rustdoc output of both
# revisions with its own nightly toolchain. The report shows each changed item
# as Rust code, with one `diff` block for each module. FORMAT=json writes the
# data instead, which FROM renders later. TIERS selects tiers, for example
# `TIERS="user crate"`.
interface-diff: $(OVERARCHER)
	@$(OVERARCHER) --user-crate glassdb --all-features \
		$(if $(FROM),--from $(FROM),--base $(or $(BASE),$(shell git merge-base HEAD main))) \
		$(foreach tier,$(TIERS),--tier $(tier)) --format $(or $(FORMAT),markdown)

EXPERIMENTS_DIR = hack/perf/experiments
BENCH_ALL_OUT = $(or $(OUT),target/performance/bench-all-$(or $(TIME),real).json)
# `:=` runs `date` once, so that every use names the same directory.
# `abspath` drops the slashes at the end of OUT, which would make `mkdir` see
# an existing parent.
BENCH_OUT := $(abspath $(or $(OUT),/tmp/glassdb-bench-$(shell date -u +%Y%m%dT%H%M%SZ)))
BENCH_PERFBENCH = $(or $(PERFBENCH),target/release/perfbench)
# The options of both processes of `make bench`. Virtual time makes a run
# independent of the host. The delay profile is not part of the harness that
# CI copies to the base revision, so the prefix depth is pinned.
BENCH_ARGS = --backend=memory --delays=s3 --time=virtual --prefix-depth=3 \
	--drain-timeout=10s --experiment=$(EXPERIMENTS_DIR)

# Run the experiments of the CI comparison for the current tree, as CI runs them
# for each revision. Without latency jitter, the counters usually repeat, so
# they run five times and the report compares the range of each. The latency
# keeps the jitter of the provider, so that its percentiles are realistic, and
# each of its 32 runs is one independent sample (hack/perf/README.md explains
# the number). The results go to OUT, and a summary of the main metrics prints
# at the end. PERFBENCH runs a perfbench binary instead of building one, and
# EXPERIMENTS_DIR takes the experiments from another directory. EXTENDED=1 also
# runs the timing experiments with the tag ci/extended, which take about 80% of
# the time of the timing process. EXPERIMENT runs other experiment files or
# directories instead, for example
# `make bench EXPERIMENT=hack/perf/experiments/contention.toml`.
# PART=counters or PART=timing runs only that process, without the summary, and
# RUNS sets the runs of the timing process. CI uses them to divide the 32 runs
# between several jobs.
RUNS ?= 32
bench:
ifneq ($(filter-out counters timing,$(PART)),)
	$(error PART must be counters or timing, not $(PART))
endif
ifdef EXPERIMENT
	cargo run --release -p glassdb-bench-scale --bin perfbench -- \
		--time=virtual --experiment=$(EXPERIMENT)
else
ifndef PERFBENCH
	cargo build --release -p glassdb-bench-scale --bin perfbench
endif
# A new directory, so that the results of two runs do not mix.
	mkdir -p $(dir $(BENCH_OUT)) && mkdir $(BENCH_OUT)
ifneq ($(PART),timing)
	$(BENCH_PERFBENCH) $(BENCH_ARGS) --tag=ci/counters \
		--latency-jitter=false --runs=5 --output=$(BENCH_OUT)/counters.json
endif
ifneq ($(PART),counters)
	$(BENCH_PERFBENCH) $(BENCH_ARGS) --tag=ci/timing \
		$(if $(filter 1,$(EXTENDED)),,--exclude-tag=ci/extended) \
		--latency-jitter=true --runs=$(RUNS) --output=$(BENCH_OUT)/timing.json
endif
ifndef PART
	python3 hack/ci/perf_report.py --summary $(BENCH_OUT)
endif
	@echo "Results: $(BENCH_OUT)"
endif

# Run all experiments one after the other, into one result in OUT. The default
# is one run of each in real time, with the local S3 model of the canonical
# plots (hack/perf/README.md), which run in virtual time. It takes hours and uses all CPUs: keep the host
# idle. TIME=virtual runs all experiments in virtual time, one chain of cells
# on each CPU.
bench-all:
	mkdir -p $(dir $(BENCH_ALL_OUT))
ifeq ($(TIME),virtual)
	cargo run --release -p glassdb-bench-scale --bin perfbench -- \
		--time=virtual --output=$(BENCH_ALL_OUT) \
		--experiment=$(EXPERIMENTS_DIR)
else
	cargo run --release -p glassdb-bench-scale --bin perfbench -- \
		--backend=memory --delays=s3 --prefix-depth=3 \
		--drain-timeout=90s --output=$(BENCH_ALL_OUT) \
		--experiment=$(EXPERIMENTS_DIR)
endif

# Record a CPU flamegraph to guide profiling work (a diagnostic aid only -
# excluded from `test` and benchmarks; it changes no
# source and is not part of any metric). Tunable via
# EXPERIMENT/CASE/SECONDS_PER_CASE/OUT; see hack/perf/README.md.
flamegraph:
	hack/perf/profile.sh

# Run only tests that start the in-repo deterministic simulation executor
# (ADR-011, `--cfg sim`). Storage and `glassdb` enable their simulation
# harnesses so each crate owns its PCT sweeps. The final `sim_test`
# is a substring filter over each full test name. Put every selected test in a
# `sim_tests` module. The stable test policy discovers source roots marked with
# `#![cfg(sim)]` and enforces this.
#   SIM_TEST_ARGS  extra arguments for the test binaries (for example, `--skip`)
SIM_TEST_ARGS ?=
test-sim:
	RUSTFLAGS="$(SIM_RUSTFLAGS)" cargo test --profile sim-test \
		-p glassdb-concurr -p glassdb-backend \
		-p glassdb-storage -p glassdb \
		--lib --test sim \
		--features glassdb-storage/sim,glassdb/sim \
		sim_test -- $(SIM_TEST_ARGS)
