#!/bin/bash
# ci-check.sh - Tell a CI job what to do for the files that are checked out
# Usage: ./scripts/ci-check.sh <Linux|macOS>
#
# Outputs marker, the name of the artifact that a job uploads once it passed, passed=true if a job did that for the same
# files, and cache, the key of the Go cache.

set -euo pipefail

marker=passed-$1-$(git rev-parse 'HEAD^{tree}')
cache=$1-go-$(git rev-parse HEAD:go.sum HEAD:mise.toml HEAD:.custom-gcl.yml HEAD:thirdparty HEAD:.github/workflows/ci.yml | git hash-object --stdin)
api=repos/$GITHUB_REPOSITORY/actions

# A failure of GitHub's API only means that everything runs.
passed=$(gh api "$api/artifacts?name=$marker" --jq '[.artifacts[] | select(.expired | not) | .workflow_run | select(.head_repository_id == .repository_id)] | length > 0') || passed=false

# PRs can only use the caches of main and their own, so main fills its cache even if the files passed. The Linux runners
# have a cache of their own, which is not in this list, so there main always runs.
if [ "$GITHUB_REF" = refs/heads/main ] && [ "$(gh api "$api/caches?ref=$GITHUB_REF&key=$cache" --jq .total_count)" = 0 ]; then
    passed=false
fi

# Someone who starts a job again wants to see it run.
[ "$GITHUB_RUN_ATTEMPT" = 1 ] || passed=false

printf '%s\n' "marker=$marker" "passed=$passed" "cache=$cache" | tee -a "$GITHUB_OUTPUT"
