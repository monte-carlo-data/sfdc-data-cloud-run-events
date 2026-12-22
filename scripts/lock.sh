#!/usr/bin/env bash
# Regenerates the three lock files from requirements.txt and deploy/container/runtime-client.in. Run
# after changing either and commit all three.
#
#   requirements-dev.lock  everything for tests, lint and the stub generator (any OS)
#   requirements.lock      what goes into the Lambda zip: requirements.txt without boto3, which the
#                          Lambda runtime provides, pinned to the same versions as the dev lock
#   deploy/container/runtime-client.lock
#                          what a container image on a non-AWS base image adds: the Lambda runtime
#                          interface client and boto3, pinned to the dev lock's boto3
#
# Needs uv (https://docs.astral.sh/uv/).
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

# Packages never shipped in the zip: build-only tools and the AWS SDK that the runtime provides.
excluded=(grpcio-tools setuptools boto3 botocore s3transfer jmespath)

common=(--quiet --generate-hashes --python-version 3.12 --no-header --annotation-style line)

uv pip compile "${common[@]}" --universal \
  --output-file requirements-dev.lock scripts/requirements-dev.in

# Runtime input: requirements.txt minus the excluded packages.
pattern="$(IFS='|'; echo "${excluded[*]}")"
grep -viE "^[[:space:]]*(${pattern})([[:space:]]|[<>=!~;\[]|$)" requirements.txt > "$tmp/runtime.in" || true
# Constrain to the dev lock's versions (without hashes, which uv does not accept in constraints).
grep -E '^[A-Za-z0-9._-]+==' requirements-dev.lock | sed 's/ .*//' > "$tmp/constraints.txt"

no_emit=()
for p in "${excluded[@]}"; do no_emit+=(--no-emit-package "$p"); done

uv pip compile "${common[@]}" --python-platform x86_64-manylinux_2_28 \
  --constraint "$tmp/constraints.txt" "${no_emit[@]}" \
  --output-file requirements.lock "$tmp/runtime.in"

# The same lock builds both zips. Resolve again for arm64 and stop if the package set differs (a
# dependency needed on one architecture only), because one lock can't express that for build.sh.
# Each arm64 resolution starts from a copy of the x86_64 lock, so uv prefers the same versions:
# from an empty file it would pick the newest release of any package the constraints don't pin.
cp requirements.lock "$tmp/arm64.lock"
uv pip compile "${common[@]}" --python-platform aarch64-manylinux_2_28 \
  --constraint "$tmp/constraints.txt" "${no_emit[@]}" \
  --output-file "$tmp/arm64.lock" "$tmp/runtime.in"
pins() { grep -E '^[A-Za-z0-9._-]+==' "$1" | sed 's/ .*//'; }
if ! diff <(pins requirements.lock) <(pins "$tmp/arm64.lock"); then
  echo "error: x86_64 and arm64 resolve to different packages (diff above); requirements.lock can't serve both" >&2
  exit 1
fi

# Container images on a base image other than AWS's add the runtime interface client and boto3
# (deploy/container/Dockerfile). Same platforms and the same check as requirements.lock.
uv pip compile "${common[@]}" --python-platform x86_64-manylinux_2_28 \
  --constraint "$tmp/constraints.txt" --output-file deploy/container/runtime-client.lock \
  deploy/container/runtime-client.in
# awslambdaric, simplejson and snapshot-restore-py are not in the dev lock, so nothing but this
# copy keeps the arm64 resolution on the versions just written.
cp deploy/container/runtime-client.lock "$tmp/runtime-client-arm64.lock"
uv pip compile "${common[@]}" --python-platform aarch64-manylinux_2_28 \
  --constraint "$tmp/constraints.txt" --output-file "$tmp/runtime-client-arm64.lock" \
  deploy/container/runtime-client.in
if ! diff <(pins deploy/container/runtime-client.lock) <(pins "$tmp/runtime-client-arm64.lock"); then
  echo "error: x86_64 and arm64 resolve to different packages (diff above); runtime-client.lock can't serve both" >&2
  exit 1
fi

# The inputs are temporary files; keep the annotations readable and stable.
sed -E -i.bak -e "s|${tmp}/runtime.in|requirements.txt|g" -e "s#-c ${tmp}/constraints.txt(, )?##" \
  -e 's/[ ,]+$//' requirements.lock deploy/container/runtime-client.lock
rm -f requirements.lock.bak deploy/container/runtime-client.lock.bak
echo "Wrote requirements.lock, requirements-dev.lock and deploy/container/runtime-client.lock"
