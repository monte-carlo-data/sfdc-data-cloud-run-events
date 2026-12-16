"""Push runs to Monte Carlo's ``POST /ingest/v1/etl/runs`` with a plain HTTPS request.

Authenticates with a Monte Carlo ingestion key (``x-mcd-id`` / ``x-mcd-token``). In dry-run mode
runs are logged instead of sent.
"""

import http.client
import json
import logging
import ssl
import urllib.error
import urllib.request

import certifi

from . import __version__

log = logging.getLogger(__name__)

PATH = "/ingest/v1/etl/runs"
RESOURCE_TYPE = "salesforce-data-cloud"
BATCH_LIMIT = 100  # gateway maximum events per request
_CTX = ssl.create_default_context(cafile=certifi.where())


BODY_EXCERPT_CHARS = 200
# A 400 lists every invalid run (by array index); its body is read up to this size to find them.
ERROR_BODY_MAX_BYTES = 256 * 1024


class PushError(Exception):
    def __init__(self, message: str, status: int | None = None, body: str | None = None, details=None):
        super().__init__(message)
        self.status = status
        self.body = body  # a short excerpt of Monte Carlo's response, with the key redacted
        # The ``details`` of a 400 response (``{"error": ..., "details": ...}``), as parsed JSON, or None.
        self.details = details


class Pusher:
    def __init__(self, dry_run: bool, container_uuid: str, endpoint: str, mc_secret: dict | None):
        self.dry_run = dry_run
        self.container_uuid = container_uuid
        self.url = endpoint.rstrip("/") + PATH
        self._headers = {"Content-Type": "application/json", "User-Agent": f"sfdc-run-events/{__version__}"}
        if not dry_run:
            if not mc_secret or not mc_secret.get("mcd_id") or not mc_secret.get("mcd_token"):
                raise ValueError("Monte Carlo secret needs mcd_id and mcd_token")
            self._headers.update({"x-mcd-id": mc_secret["mcd_id"], "x-mcd-token": mc_secret["mcd_token"]})

    def push_batch(self, runs: list[dict], timeout: float) -> None:
        """Send one batch (at most ``BATCH_LIMIT`` runs) or raise ``PushError``."""
        if len(runs) > BATCH_LIMIT:
            raise ValueError(f"at most {BATCH_LIMIT} runs per request, got {len(runs)}")
        if self.dry_run:
            for run in runs:
                log.info("DRY RUN would push run", extra={"run": run})
            return
        payload = {
            "event_type": "ETLRUN",
            "resource": {"uuid": self.container_uuid, "resource_type": RESOURCE_TYPE},
            "events": runs,
        }
        req = urllib.request.Request(self.url, data=json.dumps(payload).encode(), headers=self._headers, method="POST")
        try:
            with urllib.request.urlopen(req, context=_CTX, timeout=timeout) as resp:
                resp.read()
        except urllib.error.HTTPError as e:
            try:
                raw = e.read(ERROR_BODY_MAX_BYTES).decode(errors="replace")
            except (http.client.HTTPException, OSError):  # the body broke off (TimeoutError is an OSError)
                raw = ""
            body = self._excerpt(raw)
            details = _details(raw) if e.code == 400 else None
            raise PushError(f"push rejected: HTTP {e.code} {body}", e.code, body or None, details) from e
        except (urllib.error.URLError, http.client.HTTPException, TimeoutError, OSError) as e:
            raise PushError(f"push failed: {e}") from e
        log.info("pushed runs", extra={"count": len(runs)})

    def _excerpt(self, body: str) -> str:
        """The start of a response body on one line, with the ingestion key removed."""
        for name in ("x-mcd-id", "x-mcd-token"):
            value = self._headers.get(name)
            if value:
                body = body.replace(value, "[redacted]")
        return " ".join(body.split())[:BODY_EXCERPT_CHARS]


def _details(raw: str):
    """The ``details`` field of a JSON error body, or None (not JSON, cut off, or no such field)."""
    try:
        parsed = json.loads(raw, object_pairs_hook=_unique_keys)
    except (ValueError, RecursionError):  # RecursionError: nested too deep to parse
        return None
    return parsed.get("details") if isinstance(parsed, dict) else None


def _unique_keys(pairs: list) -> dict:
    """A JSON object, refusing one that repeats a key: which of the values counts would be a guess."""
    keys = [k for k, _ in pairs]
    if len(set(keys)) != len(keys):
        raise ValueError("duplicate key in a JSON object")
    return dict(pairs)
