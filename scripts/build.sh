#!/usr/bin/env bash
# Builds the Lambda deployment zips, one per architecture, with code and dependencies at the root.
#
#   scripts/build.sh                 both architectures
#   scripts/build.sh arm64           one architecture (arm64 or x86_64)
#   scripts/build.sh --version <version> [arch]   with that version, such as 1.2.3 (the release
#                                                 workflow passes the tag's)
#
# Output in dist/: sfdc-run-events-<version>-<arch>.zip and a matching .sha256 file in the
# format `sha256sum -c` reads. <version> is the --version given, written into the zip's
# app/__init__.py; without it, app.__version__ as in the repository (the development version 0.0.0-dev).
#
# Needs Python 3.12 (python3.12 on PATH, or PYTHON=/path/to/python3.12) and network access to PyPI.
# Every dependency is installed from requirements.lock with hash checking, as prebuilt Linux
# wheels for the target architecture, so the build host's OS and CPU don't matter.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

python="${PYTHON:-python3.12}"
if ! "$python" -c 'import sys; sys.exit(sys.version_info[:2] != (3, 12))' 2>/dev/null; then
  echo "error: Python 3.12 is required (set PYTHON=/path/to/python3.12)" >&2
  exit 1
fi

python="$(command -v "$python")"
case "$python" in /*) ;; *) python="$PWD/$python" ;; esac

# Platform markers would be evaluated against the build host, not the Lambda, so a lock that has
# any would build the wrong zip. requirements.lock has none today; fail loudly if that changes.
if grep -E '^[A-Za-z0-9._-]+==[^ ]+ *;' requirements.lock; then
  echo "error: requirements.lock has environment markers; build.sh can't evaluate them for the target" >&2
  exit 1
fi

# Every argument is checked before anything is built.
version=""
archs=()
while [ $# -gt 0 ]; do
  case "$1" in
    --version)
      if [ $# -lt 2 ] || [ -z "$2" ]; then echo "error: --version needs a value, such as 1.2.3" >&2; exit 1; fi
      version="$2"
      shift 2
      ;;
    arm64 | x86_64) archs+=("$1"); shift ;;
    *) echo "error: unknown argument '$1' (use arm64, x86_64 or --version <version>)" >&2; exit 1 ;;
  esac
done
if [ ${#archs[@]} -eq 0 ]; then archs=(arm64 x86_64); fi

version="${version:-$("$python" -c 'import sys; sys.path.insert(0, "scripts"); import release_version as r; print(r.module_version(open("app/__init__.py").read()))')}"
"$python" -c 'import sys; sys.path.insert(0, "scripts"); import release_version as r; sys.exit(not r.VERSION.fullmatch(sys.argv[1]))' "$version" \
  || { echo "error: version '$version' does not look like 1.2.3" >&2; exit 1; }
dist="$root/dist"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir -p "$dist"

# Build tools (grpcio-tools for the stubs, a pinned pip) in a throwaway virtualenv.
"$python" -m venv "$work/venv"
"$work/venv/bin/python" -m pip install --quiet --disable-pip-version-check --require-hashes \
  -r requirements-dev.lock

for arch in "${archs[@]}"; do
  case "$arch" in
    arm64) machine=aarch64 ;;
    x86_64) machine=x86_64 ;;
    *) echo "error: unknown architecture '$arch' (use arm64 or x86_64)" >&2; exit 1 ;;
  esac
  stage="$work/stage-$arch"
  mkdir -p "$stage"

  # Lambda's Python 3.12 runtime runs on Amazon Linux 2023 (glibc 2.34).
  "$work/venv/bin/python" -m pip install --quiet --disable-pip-version-check \
    --require-hashes --no-deps --no-compile --only-binary=:all: \
    --implementation cp --python-version 3.12 \
    --platform "manylinux_2_34_$machine" --platform "manylinux_2_28_$machine" \
    --platform "manylinux2014_$machine" \
    --target "$stage" -r requirements.lock

  # Console scripts carry the build interpreter's path in their first line; the Lambda never runs
  # them. Drop them and their RECORD lines so the zip doesn't depend on where it was built.
  rm -rf "${stage:?}/bin"
  find "$stage" -path '*.dist-info/RECORD' -exec sed -i.bak -e '/^\.\.\/\.\.\/bin\//d' -e '/^bin\//d' {} \;
  find "$stage" -name 'RECORD.bak' -delete

  # Pub/Sub API stubs, imported at the top level (import pubsub_api_pb2).
  "$work/venv/bin/python" -m grpc_tools.protoc -Iproto --python_out="$stage" \
    --grpc_python_out="$stage" proto/pubsub_api.proto

  # Application code: tracked files only, so local files (.DS_Store, editor backups, a stray .env)
  # never reach the zip. Outside a git checkout (a source archive), copy the folder.
  if git -C "$root" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    git -C "$root" ls-files -z app | tar --null -T - -cf - | tar -xf - -C "$stage"
  else
    cp -R app "$stage/app"
  fi
  "$python" scripts/release_version.py stamp "$stage/app/__init__.py" "$version"

  # The zip redistributes the dependencies above, so it carries the license and the notices too.
  for f in LICENSE NOTICE; do
    if [ -e "$stage/$f" ]; then echo "error: a dependency installed $f at the zip root" >&2; exit 1; fi
    cp "$f" "$stage/"
  done

  find "$stage" -name '__pycache__' -type d -prune -exec rm -rf {} +

  name="sfdc-run-events-$version-$arch.zip"
  rm -f "$dist/$name"
  "$python" scripts/make_zip.py "$stage" "$dist/$name"
  (cd "$dist" && "$python" -c 'import hashlib,sys; n=sys.argv[1]; print(hashlib.sha256(open(n,"rb").read()).hexdigest() + "  " + n)' "$name" > "$name.sha256")
  echo "$(cat "$dist/$name.sha256") ($(du -h "$dist/$name" | cut -f1))"
done
