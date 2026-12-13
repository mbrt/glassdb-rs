#!/usr/bin/env bash
# Check the inductive proof in spec/apalache with Apalache. See the proof
# section of docs/guides/formal-model.md. No regular check runs this script:
# `make test-formal` runs only the TLC check of the lemmas.
#
# Usage:
#   hack/tla/prove.sh --quick       Type check, Init => IndInv, and the vacuity
#                                   probes. About 2 minutes.
#   hack/tla/prove.sh [ACTION...]   The step IndInv /\ ACTION => IndInv' for
#                                   each A_* operator of RecordInd.tla, or for
#                                   the ones given. All of them take about 4
#                                   hours on 22 cores.
#
# Environment:
#   JOBS            parallel Apalache runs (default 8)
#   STEP_TIMEOUT    seconds for one run (default 7200)
#   APALACHE_HEAP   Java heap of one run (default 4g)
#
# Each run writes into target/apalache/runs/<NAME>. After a failed step, run
# hack/tla/cti.sh <ACTION> to see the counterexample to induction.
#
# Exit status: 0 if every check gives its expected result, 1 otherwise.
#
# Requires Java 17 or later. The script downloads a pinned Apalache into
# target/apalache on its first run.
set -euo pipefail

cd "$(dirname "$0")/../.."
root=$(pwd)

APALACHE_VERSION=0.62.4
APALACHE_SHA256=b781b53bba32fac14ac2e02b0332e1dc2edc64cb7b850c0608d8142cc7aa2ef4
dir=target/apalache
bin="$root/$dir/apalache-$APALACHE_VERSION/bin/apalache-mc"

if [[ ! -x "$bin" ]]; then
    mkdir -p "$dir"
    tgz="$dir/apalache-$APALACHE_VERSION.tgz"
    curl -sSfL -o "$tgz.tmp" \
        "https://github.com/apalache-mc/apalache/releases/download/v$APALACHE_VERSION/apalache-$APALACHE_VERSION.tgz"
    echo "$APALACHE_SHA256  $tgz.tmp" | sha256sum -c --quiet -
    mv "$tgz.tmp" "$tgz"
    tar xzf "$tgz" -C "$dir"
fi

# Exit codes of Apalache and of timeout.
OK=0
VIOLATION=12
TIMEOUT=124

# Runs one Apalache command in a fresh directory with a copy of the modules,
# so that parallel runs do not share their output, and prints its result.
#   check NAME EXPECTED_STATUS APALACHE_ARGS...
check() {
    local name=$1 expected=$2 status=0 start=$SECONDS
    shift 2
    local work="$dir/runs/$name"
    rm -rf "$work"
    mkdir -p "$work"
    cp spec/tla/RecordLifecycle.tla spec/apalache/*.tla "$work/"
    (cd "$work" && JVM_ARGS="-Xmx${APALACHE_HEAP:-4g}" \
        timeout "${STEP_TIMEOUT:-7200}" "$bin" "$@" >out.txt 2>&1) || status=$?
    local took="$((SECONDS - start))s"
    if [[ $status -eq $expected ]]; then
        echo "ok   $name ($took)"
    elif [[ $status -eq $TIMEOUT ]]; then
        echo "FAIL $name: timeout after $took (see $work/out.txt)"
    elif [[ $status -eq $VIOLATION ]]; then
        echo "FAIL $name: violation after $took (run hack/tla/cti.sh $name)"
    else
        echo "FAIL $name: exit code $status, expected $expected (see $work/out.txt)"
    fi
}

# One job of a parallel run: --job NAME.
if [[ "${1:-}" == --job ]]; then
    name=$2
    case $name in
        typecheck) check typecheck $OK typecheck RecordInd.tla ;;
        init) check init $OK check --cinit=SliceConstInit --init=Init --inv=IndInv --length=0 RecordInd.tla ;;
        # Each probe must fail: IndInit admits such a state.
        probe-*) check "$name" $VIOLATION check --cinit=SliceConstInit --no-deadlock --init=IndInit \
            --inv="${name#probe-}" --length=0 RecordInd.tla ;;
        A_*) check "$name" $OK check --cinit=SliceConstInit --no-deadlock --init=IndInit --next="$name" \
            --inv=IndInv --length=1 RecordInd.tla ;;
        *) echo "FAIL $name: unknown job" ;;
    esac
    exit 0
fi

if [[ "${1:-}" == --quick ]]; then
    jobs=(typecheck init)
    for probe in NoState NotLiveAdding NotDeleted NotGcDeleting NotPinnedWound \
        NotCommitInFlight NotHolderWithLiveAdd; do
        jobs+=("probe-$probe")
    done
elif [[ $# -gt 0 ]]; then
    jobs=("$@")
else
    mapfile -t jobs < <(grep -o '^A_[A-Za-z]*' spec/apalache/RecordInd.tla)
fi

mkdir -p "$dir/runs"
printf '%s\n' "${jobs[@]}" |
    xargs -P "${JOBS:-8}" -I{} "$0" --job {} |
    tee "$dir/runs/results.txt"
! grep -q '^FAIL' "$dir/runs/results.txt"
