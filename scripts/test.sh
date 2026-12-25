#!/bin/bash
# test.sh - Run all tests with the race detector
# Usage: ./scripts/test.sh [go test flags]
# Example: ./scripts/test.sh -skip E2E
#
# The tests of pkg mostly wait, and many change the environment of their process, so several processes share them, as many
# as TEST_PROCESSES says, or else one per core up to 8.

set -euo pipefail

if [ "${1:-}" != --part ]; then
    case " $* " in
    *" -run"*) exec go test -race "$@" ./... ;;
    esac

    parts=${TEST_PROCESSES:-$(getconf _NPROCESSORS_ONLN)}
    [[ $parts =~ ^[1-9][0-9]*$ ]] || { echo "TEST_PROCESSES is \"$parts\" and not a number of processes" >&2; exit 2; }
    parts=$((parts > 8 ? 8 : parts))
    dir=$(mktemp -d)
    trap 'rm -rf "$dir"' EXIT

    go test -race -c -o "$dir/pkg.test" ./pkg
    (cd pkg && "$dir/pkg.test" -test.list .) >"$dir/tests"

    # A shell would start background jobs that ignore interrupts, and the tests send those.
    seq 0 "$parts" | xargs -P $((parts + 1)) -I '{}' "$0" --part '{}' "$parts" "$dir" "$@" && exit

    cat "$dir"/failed.* | grep -vE '^ *(=== |--- PASS)'
    exit 1
fi

part=$2 parts=$3 dir=$4
shift 4

if [ "$part" = 0 ]; then
    name="the other packages"
    command=(go test -race -v "$@")
    while read -r package; do command+=("$package"); done < <(go list ./... | grep -v '/pkg$')
else
    tests=$(awk -v part="$part" -v parts="$parts" 'NR % parts + 1 == part' "$dir/tests")
    name="pkg, part $part of $parts, $(wc -l <<<"$tests" | xargs) tests"
    command=("$dir/pkg.test" -test.v -test.paniconexit0 -test.timeout 10m "${@/#-/-test.}" -test.run "^(${tests//$'\n'/|})\$")
    cd pkg
fi

if "${command[@]}" >"$dir/$part" 2>&1; then
    echo "ok $name, ${SECONDS}s$(sed -n 's/^--- SKIP: \([^ ]*\).*/, skipped \1/p' "$dir/$part" | tr -d '\n')"
else
    echo "FAIL $name"
    mv "$dir/$part" "$dir/failed.$part"
    exit 1
fi
