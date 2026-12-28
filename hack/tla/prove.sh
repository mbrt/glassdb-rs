#!/usr/bin/env bash
# Check the inductive proof in spec/apalache with Apalache. See the proof
# section of docs/guides/formal-model.md. CI runs this script when the models
# change. `make test-formal` runs only the TLC check of the lemmas.
#
# There are two proofs: `record` for a key owner (RecordLemmas.tla and
# RecordInd.tla), and `worker` for a gated worker (WorkerLemmas.tla and
# WorkerInd.tla). A check has the name PROOF/CHECK.
#
# Usage:
#   hack/tla/prove.sh --quick       Init => IndInv, the check that IndInit
#                                   covers LooseInit, the vacuity probes, and
#                                   the check that each step has a successor
#                                   state, for both proofs. About one minute.
#   hack/tla/prove.sh               The quick checks, and the step
#                                   IndInv /\ A => IndInv' for each step
#                                   operator A_* of Steps. For `record`, the
#                                   steps also keep MembershipStep.
#                                   About 3 minutes on 4 cores.
#   hack/tla/prove.sh CHECK...      The given checks. A step operator is a
#                                   check too, for example worker/A_PreClose.
#
# One run of Apalache checks many steps, because its start takes longer than
# most steps. A run stops at the first step that fails, and names it.
#
# Environment:
#   JOBS            parallel Apalache runs (default: the number of cores minus 1)
#   STEP_TIMEOUT    seconds for one run (default 1200)
#   APALACHE_HEAP   Java heap of one run (default 3g)
#
# Each run writes into target/apalache/runs/<PROOF>/<CHECK>. After a failed
# step, run hack/tla/cti.sh <PROOF>/<CHECK> to see the counterexample to
# induction.
#
# Exit status: 0 if every check gives its expected result, 1 otherwise.
#
# Requires Java 17 or later and Python 3. The script downloads a pinned Apalache into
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

# The number of runs that share the steps of each proof. The steps of `record`
# take about three times as long.
declare -A groups=([record]=3 [worker]=1)
# The action properties that each step keeps, besides IndInv. A worker holds no
# membership lock.
declare -A step_properties=([record]=,MembershipStep [worker]=)

lemmas() {
    echo "spec/apalache/${1^}Lemmas.tla"
}

# TLC checks that the operators of Steps cover Next, so the proof checks the
# same operators.
steps() {
    sed -n '/^Steps ==/,/^StepsCoverNext ==/p' "$(lemmas "$1")" | grep -o 'A_[A-Za-z0-9_]*'
}

probes() {
    sed -n 's/^\(No[A-Za-z0-9_]*\) ==.*/\1/p' "$(lemmas "$1")"
}

# Prints the module Run. Its transition RunNext takes one of the named steps,
# and `step` holds the name. A probe P is the step from a state that breaks P to
# itself.
#   run_module PROOF NAME...
run_module() {
    local proof=$1 name
    shift
    echo "---- MODULE Run ----"
    echo "EXTENDS ${proof^}Ind"
    echo "VARIABLE"
    echo "    \\* @type: Str;"
    echo "    step"
    echo 'RunInit == IndInit /\ step = "none"'
    echo "RunNext =="
    for name in "$@"; do
        case $name in
            A_*) echo "    \\/ $name /\\ step' = \"$name\"" ;;
            *) echo "    \\/ ~$name /\\ UNCHANGED vars /\\ step' = \"$name\"" ;;
        esac
    done
    echo 'NoStep == step = "none"'
    echo "StepView == step"
    echo "===="
}

# Prints the steps that the counterexamples in a work directory take.
taken() {
    find "$1" -name 'violation[0-9]*.itf.json' -exec python3 -c '
import json, sys
for path in sys.argv[1:]:
    print(json.load(open(path))["states"][-1]["step"])' {} + | sort -u
}

# Runs Apalache in the work directory of a check, and returns its exit status.
#   apalache WORK ARGS...
apalache() {
    local work=$1 status=0
    shift
    (cd "$work" && JVM_ARGS="-Xmx${APALACHE_HEAP:-3g}" \
        timeout "${STEP_TIMEOUT:-1200}" "$bin" check --cinit=SliceConstInit "$@" >out.txt 2>&1) || status=$?
    return "$status"
}

# Runs one check, and prints its result.
#   check PROOF/NAME
check() {
    local check=$1 start=$SECONDS status=0 result=""
    local proof=${check%%/*} name=${check#*/} work="$dir/runs/$1" names=() missing
    if [[ -z "${groups[$proof]:-}" ]]; then
        echo "FAIL $check: unknown proof"
        return
    fi
    rm -rf "$work"
    mkdir -p "$work"
    cp spec/tla/RecordLifecycle.tla spec/apalache/*.tla "$work/"
    case $name in
        init) apalache "$work" --init=Init --inv=IndInv --length=0 "${proof^}Ind.tla" || status=$? ;;
        covers) apalache "$work" --init=LooseInit --inv=Covers --length=0 "${proof^}Ind.tla" || status=$? ;;
        # Every step but A_Disabled has a successor state, so that its check
        # does not pass for nothing. IndInit admits the state of each probe.
        # Apalache gives one counterexample to NoStep for each step.
        reached)
            mapfile -t names < <(steps "$proof" | grep -vx A_Disabled; probes "$proof")
            run_module "$proof" "${names[@]}" A_Disabled >"$work/Run.tla"
            apalache "$work" --no-deadlock --init=RunInit --next=RunNext --inv=NoStep --length=1 \
                --max-error=1000 --view=StepView Run.tla || status=$?
            # With no error, IndInit has no state or no step is enabled.
            if [[ $status -eq $VIOLATION || $status -eq $OK ]]; then
                status=0
                missing=$(diff <(printf '%s\n' "${names[@]}" | sort) <(taken "$work") | grep '^[<>]' || true)
                [[ -z "$missing" ]] ||
                    result="expected a state for each step and probe, and none for A_Disabled:"$'\n'"$missing"
            fi
            ;;
        steps-* | A_*)
            if [[ $name == A_* ]]; then
                names=("$name")
            else
                mapfile -t names < <(steps "$proof" | awk -v n="${groups[$proof]}" -v k="${name#steps-}" 'NR % n == k - 1')
            fi
            run_module "$proof" "${names[@]}" >"$work/Run.tla"
            apalache "$work" --no-deadlock --init=RunInit --next=RunNext \
                --inv="IndInv${step_properties[$proof]}" --length=1 Run.tla || status=$?
            [[ $status -ne $VIOLATION ]] ||
                result="violation by $(taken "$work") (run hack/tla/cti.sh $check)"
            # `reached` checks this for the steps of a group.
            if [[ $status -eq $OK && $name == A_* && $name != A_Disabled ]] &&
                grep -q ExecutionsTooShort "$work/out.txt"; then
                result="the step has no successor state"
            fi
            ;;
        *) result="unknown check" ;;
    esac
    if [[ -z "$result" && $status -eq $TIMEOUT ]]; then
        result="timeout"
    elif [[ -z "$result" && $status -ne $OK ]]; then
        result="exit code $status (see $work/out.txt)"
    fi
    if [[ -z "$result" ]]; then
        echo "ok   $check ($((SECONDS - start))s)"
    else
        echo "FAIL $check: $result"
    fi
}

# One job of a parallel run: --job PROOF/NAME.
if [[ "${1:-}" == --job ]]; then
    check "$2"
    exit 0
fi

quick=({record,worker}/{init,covers,reached})
jobs=()
for proof in record worker; do
    for ((k = 1; k <= groups[$proof]; k++)); do
        jobs+=("$proof/steps-$k")
    done
done
if [[ "${1:-}" == --quick ]]; then
    jobs=("${quick[@]}")
elif [[ $# -gt 0 ]]; then
    jobs=("$@")
else
    # The longest runs start first.
    jobs+=("${quick[@]}")
fi

cores=$(nproc)
mkdir -p "$dir/runs"
printf '%s\n' "${jobs[@]}" |
    xargs -P "${JOBS:-$((cores > 1 ? cores - 1 : 1))}" -I{} "$0" --job {} |
    tee "$dir/runs/results.txt" || true
# A job that dies prints no result.
[[ $(grep -c '^ok' "$dir/runs/results.txt") -eq ${#jobs[@]} ]]
