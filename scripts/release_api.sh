#!/usr/bin/env bash
# Reads a release for the release workflow, retrying transient GitHub errors, so that "there is no
# such release" is never confused with an API error.
#
#   scripts/release_api.sh view <tag> <fields>   gh release view --json <fields>; exit 1 if the
#                                                release doesn't exist
#   scripts/release_api.sh latest                tag of the Latest release; empty if there is none
#
# Any other error is retried (RELEASE_API_ATTEMPTS times, 5 by default, waiting 5, 10, 15... seconds,
# RELEASE_API_DELAY to change the step), then the script exits with 2. Needs GITHUB_REPOSITORY.
set -euo pipefail

attempts="${RELEASE_API_ATTEMPTS:-5}"
delay="${RELEASE_API_DELAY:-5}"
gh="${GH:-gh}"
err="$(mktemp)"
trap 'rm -f "$err"' EXIT

# retry <pattern of the "not found" error> <command...>: prints the command's output.
retry() {
  local not_found="$1" i out
  shift
  for ((i = 1; i <= attempts; i++)); do
    if out="$("$@" 2>"$err")"; then
      printf '%s\n' "$out"
      return 0
    fi
    if grep -qE "$not_found" "$err"; then
      return 1
    fi
    echo "attempt $i of $attempts failed: $(cat "$err")" >&2
    if ((i < attempts)); then sleep $((i * delay)); fi
  done
  return 2
}

case "${1:-}" in
  view)
    [ $# -eq 3 ] || { echo "usage: $0 view <tag> <fields>" >&2; exit 2; }
    retry '^release not found$' "$gh" release view "$2" --repo "$GITHUB_REPOSITORY" --json "$3"
    ;;
  latest)
    status=0
    retry 'HTTP 404' "$gh" api "repos/$GITHUB_REPOSITORY/releases/latest" --jq .tag_name || status=$?
    # No Latest release (none published yet): empty.
    if [ "$status" -eq 1 ]; then exit 0; fi
    exit "$status"
    ;;
  *)
    echo "usage: $0 view <tag> <fields> | latest" >&2
    exit 2
    ;;
esac
