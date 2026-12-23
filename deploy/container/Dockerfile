# Container image of the collector, for a Lambda function with PackageType Image, built from your
# own base image. Build it from the repository root, for one architecture:
#
#   docker buildx build --platform linux/arm64 --provenance=false --load \
#     -f deploy/container/Dockerfile --build-arg BASE_IMAGE=<base image> \
#     --build-arg SFDC_RUN_EVENTS_VERSION=<version> -t sfdc-run-events:<version>-arm64 .
#
# SFDC_RUN_EVENTS_VERSION, the release checked out (1.2.3 for the tag v1.2.3), is written into
# app/__init__.py as in the release zip. Without it the image reports the development version from
# the repository.
#
# Targets: lambda (default) for an AWS Lambda Python 3.12 base image or one built from it; generic
# (--target generic) for any other Linux image with Python 3.12. Build arguments, package mirrors,
# pre-downloaded wheels and the checks to run: docs/deployment.md, "Build a container image".

# No default: without --build-arg BASE_IMAGE the build stops with
# "base name (${BUILD_IMAGE}) should not be blank" (or BASE_IMAGE).
ARG BASE_IMAGE
ARG BUILD_IMAGE=${BASE_IMAGE}

# Empty unless --build-context wheels=<folder> replaces it.
FROM scratch AS wheels

FROM ${BUILD_IMAGE} AS build
# Hardened images often end with a non-root USER; this stage writes to / and is never shipped.
USER root
ARG TARGETARCH
WORKDIR /src
COPY requirements.lock requirements-dev.lock ./
COPY proto/ proto/
COPY deploy/container/tidy.py ./
# pip.conf comes from the optional build secret; the wheels folder from the optional build context.
# Neither ends up in an image layer.
RUN --mount=type=secret,id=pipconf,target=/etc/pip.conf \
    --mount=type=bind,from=wheels,target=/wheels \
    set -eu; \
    case "$TARGETARCH" in \
      arm64) machine=aarch64 ;; \
      amd64) machine=x86_64 ;; \
      *) echo "unsupported architecture: $TARGETARCH (use linux/arm64 or linux/amd64)" >&2; exit 1 ;; \
    esac; \
    python3.12 -c 'import sys; assert sys.version_info[:2] == (3, 12), sys.version'; \
    # Build tools (grpcio-tools for the stubs, the pinned pip), as in scripts/build.sh.
    python3.12 -m venv /tools; \
    /tools/bin/python -m pip install --quiet --disable-pip-version-check --require-hashes \
      --only-binary=:all: -r requirements-dev.lock; \
    # The zip's dependencies: same flags as scripts/build.sh, so the same wheels.
    /tools/bin/python -m pip install --quiet --disable-pip-version-check \
      --require-hashes --no-deps --no-compile --only-binary=:all: \
      --implementation cp --python-version 3.12 \
      --platform "manylinux_2_34_$machine" --platform "manylinux_2_28_$machine" \
      --platform "manylinux2014_$machine" \
      --target /out -r requirements.lock; \
    # Pub/Sub API stubs, imported at the top level (import pubsub_api_pb2).
    /tools/bin/python -m grpc_tools.protoc -Iproto --python_out=/out --grpc_python_out=/out \
      proto/pubsub_api.proto
COPY app/ /out/app/
COPY LICENSE NOTICE /out/
COPY scripts/release_version.py ./
# Not VERSION: an ENV of the same name in the build image would override the argument.
ARG SFDC_RUN_EVENTS_VERSION
RUN set -eu; \
    if [ -n "${SFDC_RUN_EVENTS_VERSION:-}" ]; then \
      /tools/bin/python release_version.py stamp /out/app/__init__.py "$SFDC_RUN_EVENTS_VERSION"; \
    fi; \
    /tools/bin/python tidy.py /out

# The runtime interface client and boto3, for the generic target only.
FROM build AS build-generic
ARG TARGETARCH
COPY deploy/container/runtime-client.lock ./
RUN --mount=type=secret,id=pipconf,target=/etc/pip.conf \
    --mount=type=bind,from=wheels,target=/wheels \
    set -eu; \
    case "$TARGETARCH" in arm64) machine=aarch64 ;; *) machine=x86_64 ;; esac; \
    /tools/bin/python -m pip install --quiet --disable-pip-version-check \
      --require-hashes --no-deps --no-compile --only-binary=:all: \
      --implementation cp --python-version 3.12 \
      --platform "manylinux_2_34_$machine" --platform "manylinux_2_28_$machine" \
      --platform "manylinux2014_$machine" \
      --target /out -r runtime-client.lock; \
    /tools/bin/python tidy.py /out

# The generic image starts Python by an absolute path, so starting the function doesn't depend on
# the PATH Lambda sets: /opt/sfdc-run-events/python links to the installation or virtual environment
# of the python3.12 on the base image's own PATH (deploy/container/python_link.py).
FROM ${BASE_IMAGE} AS python-path
RUN --mount=type=bind,source=deploy/container/python_link.py,target=/tmp/python_link.py \
    ["python3.12", "-B", "/tmp/python_link.py", "create"]

FROM ${BASE_IMAGE} AS generic
WORKDIR /var/task
ENV PYTHONPATH=/var/task
COPY --from=python-path /tmp/sfdc-run-events-python/ /opt/sfdc-run-events/
COPY --from=build-generic /out/ /var/task/
# Fails the build unless the link is the same Python as python3.12 on the PATH, and unless this
# base image can run the collector. -B: writes no __pycache__.
RUN --mount=type=bind,source=deploy/container/python_link.py,target=/tmp/python_link.py \
    ["/opt/sfdc-run-events/python/bin/python3.12", "-B", "/tmp/python_link.py", "check"]
RUN ["/opt/sfdc-run-events/python/bin/python3.12", "-B", "-c", "import sys; assert sys.version_info[:2] == (3, 12), sys.version; import awslambdaric.bootstrap, pubsub_api_pb2_grpc, cryptography.hazmat.bindings._rust, app.handler"]
ENTRYPOINT ["/opt/sfdc-run-events/python/bin/python3.12", "-m", "awslambdaric"]
CMD ["app.handler.handler"]

FROM ${BASE_IMAGE} AS lambda
# As in AWS's base images; a base image built from one may have changed it.
WORKDIR /var/task
COPY --from=build /out/ /var/task/
# Fails the build unless this base image can run the collector. -B: writes no __pycache__.
RUN ["python3.12", "-B", "-c", "import sys; assert sys.version_info[:2] == (3, 12), sys.version; import awslambdaric.bootstrap, pubsub_api_pb2_grpc, cryptography.hazmat.bindings._rust, app.handler"]
CMD ["app.handler.handler"]
