# Container image of the collector, for a Lambda function with PackageType Image. Build it from the
# repository root, for one architecture (Lambda does not run multi-architecture images), with your
# base image:
#
#   docker buildx build --platform linux/arm64 --provenance=false --load \
#     -f deploy/container/Dockerfile --build-arg BASE_IMAGE=<base image> \
#     -t sfdc-run-events:<version>-arm64 .
#
# Targets (--target):
#   lambda   (default) BASE_IMAGE is an AWS Lambda Python 3.12 base image, or an image built from
#            one. The image holds what the release zip holds, in the base image's /var/task.
#   generic  BASE_IMAGE is any other Linux image with Python 3.12 (glibc 2.34 or later). Adds the
#            AWS Lambda runtime interface client and boto3 (deploy/container/runtime-client.lock),
#            which an AWS base image already has.
#
# Build arguments:
#   BASE_IMAGE   required: the image the function runs on. There is no default, so a build never
#                falls back to a public image you did not choose.
#   BUILD_IMAGE  the image the dependencies are installed in (default: BASE_IMAGE). It needs
#                Python 3.12 with pip and venv; nothing from it reaches the final image except the
#                installed files.
#
# Both targets end by importing the collector on the final image, so a base image that can't run
# it (wrong Python, musl instead of glibc, glibc older than 2.34) fails the build.
#
# Every package is installed from a lock file with hash checking, as the same prebuilt Linux wheels
# scripts/build.sh puts in the zip. To use a package mirror instead of PyPI, or pre-downloaded
# wheels, pass a pip configuration file as a build secret (docs/deployment.md, "Build a container
# image"):
#
#   --secret id=pipconf,src=pip.conf                 pip.conf with index-url = <your mirror>
#   --build-context wheels=<folder of .whl files>    with no-index = true, find-links = /wheels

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
RUN /tools/bin/python tidy.py /out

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

FROM ${BASE_IMAGE} AS generic
WORKDIR /var/task
ENV PYTHONPATH=/var/task
COPY --from=build-generic /out/ /var/task/
# Fails the build unless this base image can run the collector. -B: writes no __pycache__.
RUN ["python3.12", "-B", "-c", "import sys; assert sys.version_info[:2] == (3, 12), sys.version; import awslambdaric.bootstrap, pubsub_api_pb2_grpc, cryptography.hazmat.bindings._rust, app.handler"]
ENTRYPOINT ["python3.12", "-m", "awslambdaric"]
CMD ["app.handler.handler"]

FROM ${BASE_IMAGE} AS lambda
COPY --from=build /out/ /var/task/
# Fails the build unless this base image can run the collector. -B: writes no __pycache__.
RUN ["python3.12", "-B", "-c", "import sys; assert sys.version_info[:2] == (3, 12), sys.version; import awslambdaric.bootstrap, pubsub_api_pb2_grpc, cryptography.hazmat.bindings._rust, app.handler"]
CMD ["app.handler.handler"]
