#!/usr/bin/env bash
# Show the counterexample to induction of a failed step of hack/tla/prove.sh:
# the variables that the step changes, and the lemma groups that the state
# after the step breaks. See the proof section of docs/guides/formal-model.md.
#
# Usage: hack/tla/cti.sh PROOF/ACTION
#   PROOF is `record` or `worker`, and ACTION is a step operator A_* of its
#   lemmas, for example worker/A_PreClose. For record/membership, no lemma
#   group is broken: the step breaks MembershipStep.
#
# Environment:
#   JOBS   lemma groups that are checked at the same time (default 3)
set -euo pipefail

cd "$(dirname "$0")/../.."
root=$(pwd)

action=${1:?usage: hack/tla/cti.sh PROOF/ACTION}
work="target/apalache/runs/$action"
bin="$root/target/apalache/apalache-0.62.4/bin/apalache-mc"

trace=$(find "$work/_apalache-out" -name 'violation*.itf.json' -printf '%T@ %p\n' 2>/dev/null |
    sort -nr | head -1 | cut -d' ' -f2-)
if [[ -z "$trace" ]]; then
    echo "no counterexample in $work"
    exit 1
fi

python3 - "$trace" <<'EOF'
import json
import sys

states = json.load(open(sys.argv[1]))["states"]
before, after = states[0], states[-1]


def show(value):
    return json.dumps(value, sort_keys=True)


for name in sorted(k for k in before if not k.startswith("#")):
    if show(before[name]) != show(after[name]):
        print(f"changed {name}")
        print(f"  before: {show(before[name])}")
        print(f"  after:  {show(after[name])}")
EOF

# The violation file defines the states as operators State0 and State1, so
# each lemma group can be checked on the state after the step.
violation=${trace%.itf.json}.tla
cp "$violation" "$work/counterexample.tla"
proof=${action%%/*}
groups=$(sed -n 's/^Strengthen == //p' "spec/apalache/${proof^}Lemmas.tla" | sed 's/[^A-Za-z0-9 ]//g')
# Each check is one Java process of up to 3 GB, so only a few run at once.
running=0
for lemma in TypeInv Safety $groups; do
    if ((running == ${JOBS:-3})); then
        wait -n
        running=$((running - 1))
    fi
    (
        status=0
        (cd "$work" && JVM_ARGS="-Xmx3g" "$bin" check --cinit=ConstInit --init=State1 --inv="$lemma" \
            --length=0 --out-dir="_cti/$lemma" counterexample.tla >/dev/null 2>&1) || status=$?
        case $status in
            0) ;;
            12) echo "broken after the step: $lemma" ;;
            *) echo "error while checking $lemma: exit code $status (see $work/_cti/$lemma)" ;;
        esac
    ) &
    running=$((running + 1))
done
wait
