#!/usr/bin/env bash
set -euo pipefail

set_scope() {
  printf 'full=%s\nworkflows=%s\n' "$1" "$2" >> "$GITHUB_OUTPUT"
}

case "$GITHUB_EVENT_NAME" in
  pull_request)
    base=$(jq -er '.pull_request.base.sha' "$GITHUB_EVENT_PATH")
    head=$(jq -er '.pull_request.head.sha' "$GITHUB_EVENT_PATH")
    comparison="$base...$head"
    ;;
  push)
    base=$(jq -er '.before' "$GITHUB_EVENT_PATH")
    head="$GITHUB_SHA"
    comparison="$base..$head"
    ;;
  *)
    set_scope true true
    exit 0
    ;;
esac

# A new branch or force push may have no usable comparison. Run checks in that case.
if ! git diff --no-renames --name-only -z "$comparison" > "$RUNNER_TEMP/ci-changes"; then
  set_scope true true
  exit 0
fi
full=false
workflows=false
while IFS= read -r -d '' path; do
  case "$path" in
    docs/*.md|README.md|BENCHMARKS.md) ;;
    *) full=true ;;
  esac
  case "$path" in
    .github/*|scripts/ci-scope.sh) workflows=true ;;
  esac
done < "$RUNNER_TEMP/ci-changes"
set_scope "$full" "$workflows"
