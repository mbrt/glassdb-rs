#!/usr/bin/env python3
"""Check that a view of a TLA+ model is exact.

Usage: exact_view.py OUTPUT < TLC_OUTPUT

A view is exact if all states with the same view have the same next views. A
step that keeps the view does not count. hack/tla/check.sh runs TLC without
the view, and the operators PrintState and PrintStep of the model print:

  - each state and its view;
  - for each step, the state, its view, and the next view.

The script copies the other lines of TLC to OUTPUT and prints the number of
views. If the view is not exact, it writes two states with the same view to
OUTPUT, with a next view that only one of them has, and exits with status 1.
"""

import hashlib
import sys
import zlib

texts = {}  # digest -> compressed text, for the report


def digest(text):
    key = hashlib.blake2b(text.encode(), digest_size=12).digest()
    if key not in texts:
        texts[key] = zlib.compress(text.encode(), 1)
    return key


def text(key):
    return zlib.decompress(texts[key]).decode().replace('\\"', '"')


def main():
    view_of = {}  # state -> view
    next_views = {}  # state -> views of its next states
    state = view = None
    with open(sys.argv[1], "w") as output:
        for line in sys.stdin:
            if line.startswith('"<<\\"state\\"'):
                state = digest(line)
            elif line.startswith('"<<\\"view\\"'):
                view = digest(line[len('"<<\\"view\\"') :])
                view_of[state] = view
                next_views.setdefault(state, set())
            elif line.startswith('"<<\\"next\\"'):
                after = digest(line[len('"<<\\"next\\"') :])
                if after != view:
                    next_views[state].add(after)
            else:
                output.write(line)

        if not any(next_views.values()):
            output.write("No step to compare: does the config have PrintStep?\n")
            print(0)
            return 1

        first = {}  # view -> the first state with it
        for state, view in view_of.items():
            other = first.setdefault(view, state)
            if next_views[state] != next_views[other]:
                only = next(iter(next_views[state] ^ next_views[other]))
                has, lacks = (state, other) if only in next_views[state] else (other, state)
                output.write(
                    "Two states have the same view, but only the first one has the next view below.\n"
                    f"first state: {text(has)}second state: {text(lacks)}next view: {text(only)}"
                )
                print(len(first))
                return 1
    print(len(first))
    return 0


sys.exit(main())
