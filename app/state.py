"""State store: ``checkpoint.json`` and ``job_index.json`` under one S3 prefix or local directory.

Only a missing object means "nothing saved yet". Any other storage error (access denied,
throttling, network) is raised: starting over without a position would overwrite a good checkpoint on the first
save and silently drop every run since it.
"""

import json
import logging
import os
import tempfile

log = logging.getLogger(__name__)

CHECKPOINT = "checkpoint.json"
JOB_INDEX = "job_index.json"


class StateStore:
    def __init__(self, s3_uri: str | None, directory: str | None, region: str | None = None, s3_client=None):
        self.s3_uri = s3_uri
        self.directory = directory
        if s3_uri:
            if not s3_uri.startswith("s3://"):
                raise ValueError("STATE_S3_URI must look like s3://bucket/prefix")
            self.bucket, _, prefix = s3_uri[5:].partition("/")
            if not self.bucket:
                raise ValueError("STATE_S3_URI must name a bucket")
            self.prefix = prefix.strip("/")
            if self.prefix.endswith(".json"):
                # Earlier releases took the checkpoint object here; refuse instead of silently
                # starting a new checkpoint under it.
                raise ValueError("STATE_S3_URI is now a prefix (s3://bucket/prefix), not a .json object")
            if s3_client is None:
                import boto3
                from botocore.config import Config as BotoConfig

                s3_client = boto3.client(
                    "s3",
                    region_name=region,
                    config=BotoConfig(connect_timeout=5, read_timeout=10, retries={"max_attempts": 2}),
                )
            self._s3 = s3_client
        elif not directory:
            raise ValueError("set an S3 prefix or a local directory for state")

    def location(self, name: str) -> str:
        if self.s3_uri:
            return f"s3://{self.bucket}/{self._key(name)}"
        return os.path.join(self.directory, name)

    def _key(self, name: str) -> str:
        return f"{self.prefix}/{name}" if self.prefix else name

    def read(self, name: str) -> dict | None:
        """Return the saved object, or ``None`` if it is missing or unusable (logged)."""
        raw = self._read_raw(name)
        if raw is None:
            return None
        try:
            value = json.loads(raw)
        except ValueError:
            log.exception("state object is not valid JSON; ignoring it", extra={"object": name})
            return None
        if not isinstance(value, dict):
            log.error("state object is not a JSON object; ignoring it", extra={"object": name})
            return None
        return value

    def _read_raw(self, name: str) -> bytes | None:
        if self.s3_uri:
            from botocore.exceptions import ClientError

            try:
                return self._s3.get_object(Bucket=self.bucket, Key=self._key(name))["Body"].read()
            except ClientError as e:
                code = e.response.get("Error", {}).get("Code")
                if code in ("NoSuchKey", "404"):
                    return None
                if code in ("AccessDenied", "403"):
                    log.exception(
                        "access denied reading state: the function needs s3:GetObject on the state prefix and "
                        "s3:ListBucket on the bucket (without an s3:prefix condition), or S3 answers AccessDenied "
                        "for a missing object",
                        extra={"object": self.location(name)},
                    )
                raise
        try:
            with open(os.path.join(self.directory, name), "rb") as f:
                return f.read()
        except FileNotFoundError:
            return None

    def write(self, name: str, value: dict) -> None:
        body = json.dumps(value, separators=(",", ":"), default=str).encode()
        if self.s3_uri:
            self._s3.put_object(Bucket=self.bucket, Key=self._key(name), Body=body, ContentType="application/json")
            return
        os.makedirs(self.directory, exist_ok=True)
        # Atomic replace so a crash mid-write never leaves a corrupt file.
        fd, tmp = tempfile.mkstemp(dir=self.directory, prefix=f".{name}-")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(body)
            os.replace(tmp, os.path.join(self.directory, name))
        except BaseException:
            if os.path.exists(tmp):
                os.unlink(tmp)
            raise
