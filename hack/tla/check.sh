#!/usr/bin/env bash
# Check the TLA+ models in spec/tla and spec/apalache with TLC. See
# docs/guides/formal-model.md.
#
# Each config names its expected result in a `\* expect:` line:
#   - `pass`: TLC finds no error.
#   - an invariant or property name: TLC finds a violation of it. Mutants of
#     fixed bugs and reachability checks use this. Such a config checks only
#     that one, so the result does not depend on the order of the search.
#   - `exact view`: TLC reaches the same views with the VIEW line of the config
#     and without it. A wrong view fails here, because it hides states.
#
# A config checks the module that its `\* module:` line names, else the module
# with the same name in its directory, or else RecordLifecycle.tla of its
# directory.
#
# Usage: hack/tla/check.sh [CONFIG_GLOB]
#   CONFIG_GLOB selects configs by name, for example 'Mutant*'. The default is
#   every config.
#
# Requires Java 11 or later. The script downloads a pinned tla2tools.jar into
# target/tla on its first run.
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

# Runs TLC on a config and returns its exit status.
#   tlc CONFIG SPEC OUTPUT NAME WORKERS
tlc() {
    local status=0
    java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -workers "$5" \
        -metadir "$TLA_DIR/states/$4" -config "$1" "$2" >"$3" 2>&1 || status=$?
    rm -rf "$TLA_DIR/states/$4"
    return "$status"
}

# TLC found no error.
passed() {
    grep -q '^Model checking completed. No error has been found.' "$1"
}

# The views that a run printed, each on one line that starts with a quote.
views() {
    grep '^"' "$1" | sort -u
}

glob="${1:-*}"
failed=0
checked=0
for cfg in spec/tla/$glob.cfg spec/apalache/$glob.cfg; do
    [[ -f "$cfg" ]] || continue
    name=$(basename "$cfg" .cfg)
    expect=$(sed -n 's/^\\\* expect: *//p' "$cfg")
    if [[ -z "$expect" ]]; then
        echo "FAIL $name: no '\\* expect:' line"
        failed=1
        continue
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
        spec="$work/$name.tla"
    fi
    out="$TLA_DIR/$name.out"
    start=$SECONDS
    if [[ "$expect" == "exact view" ]]; then
        checked=$((checked + 1))
        sed '/^VIEW /d' "$cfg" >"$TLA_DIR/$name-full.cfg"
        full="$TLA_DIR/$name-full.out"
        # One worker, so that the printed lines do not mix.
        tlc "$cfg" "$spec" "$out" "$name" 1 &
        tlc "$TLA_DIR/$name-full.cfg" "$spec" "$full" "$name-full" 1 || true
        wait $! || true
        count=$(views "$out" | wc -l)
        if ! passed "$out" || ! passed "$full" || [[ $count -eq 0 ]]; then
            echo "FAIL $name: expected no error (see $out and $full)"
            failed=1
        elif cmp -s <(views "$out") <(views "$full"); then
            echo "ok   $name: the view is exact, $count views ($((SECONDS - start))s)"
        else
            echo "FAIL $name: the view hides states (see $out and $full)"
            failed=1
        fi
        continue
    fi
    status=0
    tlc "$cfg" "$spec" "$out" "$name" auto || status=$?
    elapsed=$((SECONDS - start))
    violated=$(sed -n 's/^Error: \(Invariant\|Action property\) \([A-Za-z0-9_]*\) is violated\.$/\2/p' "$out")
    checked=$((checked + 1))
    if [[ "$expect" == pass ]]; then
        if [[ $status -eq 0 ]] && passed "$out"; then
            states=$(sed -n 's/.* \([0-9,]*\) distinct states found.*/\1/p' "$out" | tail -1)
            echo "ok   $name: no error, $states distinct states (${elapsed}s)"
        else
            echo "FAIL $name: expected no error, got ${violated:-an error} (see $out)"
            failed=1
        fi
    elif [[ "$violated" == "$expect" ]]; then
        echo "ok   $name: $expect is violated, as expected (${elapsed}s)"
    else
        echo "FAIL $name: expected a violation of $expect, got ${violated:-no violation} (see $out)"
        failed=1
    fi
done

if [[ $checked -eq 0 ]]; then
    echo "no config matches $glob.cfg in spec/tla or spec/apalache"
    exit 1
fi
exit $failed
