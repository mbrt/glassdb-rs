#!/usr/bin/env bash
# Check the TLA+ models in spec/tla and spec/apalache with TLC. See
# docs/guides/formal-model.md.
#
# Each config names its expected result in a `\* expect:` line:
#   - `pass`: TLC finds no error.
#   - an invariant or property name: TLC finds a violation of it. Mutants of
#     fixed bugs and reachability checks use this. Such a config checks only
#     that one, so the result does not depend on the order of the search.
#   - `exact view`: all states with the same view have the same next views
#     (exact_view.py). If not, TLC with this view can miss states.
#
# A config checks the module that its `\* module:` line names, else the module
# with the same name in its directory, or else RecordLifecycle.tla of its
# directory.
#
# A `\* slow:` line marks a config that takes several minutes. The script
# starts these configs first.
#
# Usage: hack/tla/check.sh [CONFIG_GLOB]
#   CONFIG_GLOB selects configs by name, for example 'Mutant*'. The default is
#   every config.
#
# Environment:
#   JOBS   configs that run at the same time (default 4, or the number of cores
#          if there are fewer). The runs share the cores.
#
# Requires Java 11 or later and Python 3. The script downloads a pinned
# tla2tools.jar into target/tla on its first run.
set -euo pipefail

cd "$(dirname "$0")/../.."

TLA_VERSION=1.7.4
TLA_SHA256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
TLA_DIR=target/tla
JAR="$TLA_DIR/tla2tools-$TLA_VERSION.jar"

if [[ ! -f "$JAR" ]]; then
    mkdir -p "$TLA_DIR"
    curl -sSfL -o "$JAR.tmp" \
        "https://github.com/tlaplus/tlaplus/releases/download/v$TLA_VERSION/tla2tools.jar"
    echo "$TLA_SHA256  $JAR.tmp" | sha256sum -c --quiet -
    mv "$JAR.tmp" "$JAR"
fi

cores=$(nproc)
JOBS=${JOBS:-$((cores < 4 ? cores : 4))}
workers=$((cores > JOBS ? cores / JOBS : 1))

# Runs TLC on a config and returns its exit status.
#   tlc CONFIG SPEC OUTPUT NAME WORKERS
tlc() {
    local status=0 tmp="$TLA_DIR/tmp/$4"
    # TLC unpacks its standard modules into the temporary directory, so
    # parallel runs must not share one.
    mkdir -p "$tmp"
    java -Xmx3g -XX:+UseParallelGC -Djava.io.tmpdir="$tmp" -cp "$JAR" tlc2.TLC -workers "$5" \
        -metadir "$TLA_DIR/states/$4" -config "$1" "$2" >"$3" 2>&1 || status=$?
    rm -rf "$TLA_DIR/states/$4" "$tmp"
    return "$status"
}

# TLC found no error.
passed() {
    grep -q '^Model checking completed. No error has been found.' "$1"
}

expected() {
    sed -n 's/^\\\* expect: *//p' "$1"
}

# Checks one config and prints its result.
check() {
    local cfg=$1 name expect dir module spec work out start status elapsed violated states
    name=$(basename "$cfg" .cfg)
    expect=$(expected "$cfg")
    if [[ -z "$expect" ]]; then
        echo "FAIL $name: no '\\* expect:' line"
        return
    fi
    dir=$(dirname "$cfg")
    # A `\* module:` line names the module of a config with another name.
    module=$(sed -n 's/^\\\* module: *//p' "$cfg")
    spec="$dir/${module:-$name}.tla"
    [[ -f "$spec" ]] || spec="$dir/RecordLifecycle.tla"
    # The proof modules in spec/apalache extend the model in spec/tla. TLC
    # looks for modules next to the spec, so they run in a work directory
    # with copies of both.
    if [[ "$dir" != spec/tla ]]; then
        work="$TLA_DIR/work/$name"
        rm -rf "$work"
        mkdir -p "$work"
        cp spec/tla/RecordLifecycle.tla "$dir"/*.tla "$work/"
        spec="$work/${module:-$name}.tla"
    fi
    out="$TLA_DIR/$name.out"
    start=$SECONDS
    if [[ "$expect" == "exact view" ]]; then
        check_view "$cfg" "$name" "$spec" "$out"
        return
    fi
    status=0
    tlc "$cfg" "$spec" "$out" "$name" "$workers" || status=$?
    elapsed=$((SECONDS - start))
    violated=$(sed -n 's/^Error: \(Invariant\|Action property\) \([A-Za-z0-9_]*\) is violated\.$/\2/p' "$out")
    if [[ "$expect" == pass ]]; then
        if [[ $status -eq 0 ]] && passed "$out"; then
            states=$(sed -n 's/.* \([0-9,]*\) distinct states found.*/\1/p' "$out" | tail -1)
            echo "ok   $name: no error, $states distinct states (${elapsed}s)"
        else
            echo "FAIL $name: expected no error, got ${violated:-an error} (see $out)"
        fi
    elif [[ "$violated" == "$expect" ]]; then
        echo "ok   $name: $expect is violated, as expected (${elapsed}s)"
    else
        echo "FAIL $name: expected a violation of $expect, got ${violated:-no violation} (see $out)"
    fi
}

# Checks that the view of a config is exact (exact_view.py).
check_view() {
    local cfg=$1 name=$2 spec=$3 out=$4 start=$SECONDS views exact=true
    # One worker, so that the printed lines do not mix.
    views=$( (tlc "$cfg" "$spec" /dev/stdout "$name" 1 || true) | hack/tla/exact_view.py "$out") ||
        exact=false
    if ! passed "$out" || [[ "${views:-0}" -eq 0 ]]; then
        echo "FAIL $name: expected no error and steps to compare (see $out)"
    elif $exact; then
        echo "ok   $name: the view is exact, $views views ($((SECONDS - start))s)"
    else
        echo "FAIL $name: states with the same view have different next views (see $out)"
    fi
}

# One job of a parallel run: --job CONFIG.
if [[ "${1:-}" == --job ]]; then
    check "$2"
    exit 0
fi

glob="${1:-*}"
# The slowest configs start first, so that no long run is left at the end: the
# configs marked as slow, then the configs that pass and the views, because
# they search every state, and a violation of CopyMatchesInstant, because it
# needs the end of every transaction.
slow=()
first=()
last=()
for cfg in spec/apalache/$glob.cfg spec/tla/$glob.cfg; do
    [[ -f "$cfg" ]] || continue
    if grep -q '^\\\* slow:' "$cfg"; then
        slow+=("$cfg")
        continue
    fi
    case "$(expected "$cfg")" in
        pass | CopyMatchesInstant | "exact view") first+=("$cfg") ;;
        *) last+=("$cfg") ;;
    esac
done
configs=("${slow[@]}" "${first[@]}" "${last[@]}")
if [[ ${#configs[@]} -eq 0 ]]; then
    echo "no config matches $glob.cfg in spec/tla or spec/apalache"
    exit 1
fi

# Fewer configs than jobs: each one gets more cores.
export JOBS=$((${#configs[@]} < JOBS ? ${#configs[@]} : JOBS))
results="$TLA_DIR/results.txt"
printf '%s\n' "${configs[@]}" |
    xargs -P "$JOBS" -I{} hack/tla/check.sh --job {} |
    tee "$results" || true
# A job that dies prints no result.
if [[ $(grep -c '^ok' "$results") -ne ${#configs[@]} ]]; then
    echo "$(grep -c '^ok' "$results") of ${#configs[@]} configs are ok"
    exit 1
fi
