#!/usr/bin/env bash
# Imports every module of a built zip inside the AWS Lambda Python 3.12 image, on the zip's
# architecture, to catch missing or wrong-architecture dependencies before a release.
#
#   scripts/smoke_test.sh [--require-handler] dist/sfdc-run-events-<version>-<arch>.zip
#
# --require-handler also fails unless app.handler.handler (the handler the templates configure)
# exists and is callable. The release workflow always passes it.
#
# Needs Docker. Running the other architecture's image needs QEMU emulation.
set -euo pipefail

require_handler=0
if [ "${1:-}" = "--require-handler" ]; then require_handler=1; shift; fi
if [ "$#" -ne 1 ]; then echo "usage: $0 [--require-handler] <zip>  (one zip per run)" >&2; exit 2; fi
zip="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
case "$zip" in
  *-arm64.zip) platform=linux/arm64 ;;
  *-x86_64.zip) platform=linux/amd64 ;;
  *) echo "error: cannot tell the architecture of $zip" >&2; exit 1 ;;
esac

# AWS Lambda base image for Python 3.12, pinned by digest (multi-architecture index).
image="public.ecr.aws/lambda/python:3.12@sha256:3b27efb090c1ad77c7e0e0cd6fd8568ea4601c60499a35baa15de15018bd8da8"

task="$(mktemp -d)"
trap 'rm -rf "$task"' EXIT
python3 -c 'import sys, zipfile; zipfile.ZipFile(sys.argv[1]).extractall(sys.argv[2])' "$zip" "$task"
chmod -R a+rX "$task"

docker run --rm --platform "$platform" -v "$task:/var/task:ro" -e AWS_DEFAULT_REGION=us-east-1 \
  -e REQUIRE_HANDLER="$require_handler" \
  --entrypoint python3 "$image" -c '
import importlib, os, pkgutil, sys
sys.path.insert(0, "/var/task")
import app
names = ["pubsub_api_pb2", "pubsub_api_pb2_grpc"]
names += [m.name for m in pkgutil.walk_packages(app.__path__, "app.")]
for name in names:
    importlib.import_module(name)
if os.environ["REQUIRE_HANDLER"] == "1":
    handler = getattr(importlib.import_module("app.handler"), "handler", None)
    if not callable(handler):
        sys.exit("app.handler.handler is missing or not callable")
print("imported", len(names), "modules")
'
