#!/usr/bin/env bash
# List the changes to code that the TLA+ model follows. See
# docs/guides/formal-model.md and spec/tla/coverage.txt.
#
# Usage: hack/tla/drift.sh [BASE [HEAD]]
#   BASE defaults to the sync commit in spec/tla/coverage.txt. Without HEAD,
#   the script compares BASE with the working tree.
#
# The script prints:
#   - MODEL: a listed file whose listed functions changed, with the functions
#     and the model actions that follow the file;
#   - MISSING: a listed file that was deleted or moved, or a listed function
#     that is no longer in its file;
#   - other: the number of other changed items of a listed file.
#
# A change between two functions counts for the function before it, for
# example a new function after a listed one. Functions with the same name in
# one file count as one. Both report too much, not too little.
#
# Exit status: 0 if nothing listed changed, 1 if something listed changed or
# is missing, 2 on an error.
set -euo pipefail

cd "$(dirname "$0")/../.."

coverage=spec/tla/coverage.txt
sync=$(sed -n 's/^sync: *\([0-9a-f]*\).*/\1/p' "$coverage")
base="${1:-$sync}"
head="${2:-}"
if [[ -z "$base" ]]; then
    echo "no sync commit in $coverage" >&2
    exit 2
fi
for rev in "$base" ${head:+"$head"}; do
    if ! git rev-parse --verify --quiet "$rev^{commit}" >/dev/null; then
        echo "unknown commit: $rev" >&2
        if [[ "$rev" == "$sync" ]]; then
            echo "The sync commit is not in this repository, for example after a rebase." >&2
            echo "Set 'sync:' in $coverage to the rebased commit." >&2
        fi
        exit 2
    fi
done

entries=$(grep -v '^#' "$coverage" | grep -v '^sync:' | grep '[^ ]' || true)
paths=$(awk '{ print $1 }' <<<"$entries")

status=0

# A listed file or function that is gone at HEAD, or in the working tree.
while read -r path rest; do
    fns=${rest%% : *}
    if [[ -n "$head" ]]; then
        content=$(git show "$head:$path" 2>/dev/null) || content=
    else
        content=$(cat "$path" 2>/dev/null) || content=
    fi
    if [[ -z "$content" ]]; then
        echo "MISSING $path: the file is gone"
        status=1
        continue
    fi
    for fn in $fns; do
        if ! grep -qE "fn $fn\b" <<<"$content"; then
            echo "MISSING $path: fn $fn"
            status=1
        fi
    done
done <<<"$entries"

# Git names the enclosing Rust function in each hunk header only with the
# rust diff driver.
attrs=$(mktemp)
trap 'rm -f "$attrs"' EXIT
echo '*.rs diff=rust' >"$attrs"

diff_status=0
# shellcheck disable=SC2086
git -c core.attributesFile="$attrs" diff -U0 "$base" $head -- $paths |
    awk -v coverage="$coverage" '
    BEGIN {
        while ((getline line < coverage) > 0) {
            if (line ~ /^#/ || line ~ /^sync:/ || line !~ /[^ ]/) continue
            split(line, halves, " : ")
            n = split(halves[1], words, " ")
            for (i = 2; i <= n; i++) listed[words[1] SUBSEP words[i]] = halves[2]
        }
        status = 0
    }
    function fn_names(text, found,    rest) {
        rest = text
        while (match(rest, /fn [a-z_0-9]+/)) {
            found[substr(rest, RSTART + 3, RLENGTH - 3)] = 1
            rest = substr(rest, RSTART + RLENGTH)
        }
    }
    function report(path, fn) {
        key = path SUBSEP fn
        if (key in seen) return
        seen[key] = 1
        if (key in listed) {
            touched[path] = touched[path] " " fn
            actions[path] = listed[key]
            status = 1
        } else {
            others[path]++
        }
    }
    # A deleted file has no new path: keep the old one.
    /^--- / { old = substr($2, 3); next }
    /^\+\+\+ / { path = ($2 == "/dev/null") ? old : substr($2, 3); next }
    /^@@/ {
        delete names
        context = $0
        sub(/^@@[^@]*@@ ?/, "", context)
        fn_names(context, names)
        if (length(names) == 0) names["(top level)"] = 1
        for (f in names) report(path, f)
        next
    }
    /^[+-]/ {
        delete names
        fn_names($0, names)
        for (f in names) report(path, f)
    }
    END {
        for (p in touched) {
            printf "MODEL  %s:%s\n", p, touched[p]
            printf "       model actions: %s\n", actions[p]
        }
        for (p in others) printf "other  %s: %d other functions or items\n", p, others[p]
        exit status
    }' || diff_status=$?

if [[ $diff_status -gt 1 ]]; then
    exit 2
fi
if [[ $diff_status -eq 1 ]]; then
    status=1
fi
exit $status
