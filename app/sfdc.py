"""Salesforce auth (JWT Bearer or client credentials) and the few REST calls the collector makes.

The secret uses the same ``connect_args`` shape the Monte Carlo agent accepts for a
``salesforce-data-cloud`` connection: ``domain`` and ``client_id`` plus either ``private_key`` +
``username`` (JWT Bearer) or ``client_secret``.

The access token is kept on the client, and the client is kept across warm Lambda invocations, so
the collector logs in once per container (or after the token is rejected), not once per minute.
Salesforce can stop honouring a token early (its session ended elsewhere); Pub/Sub then delivers
nothing without raising an error, so ``check_token`` proves the token with one REST call per
invocation before reading.
"""

import json
import logging
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import certifi

from .counters import Counters

API_VERSION = "v62.0"
DEFAULT_TIMEOUT_SECONDS = 20.0
_CTX = ssl.create_default_context(cafile=certifi.where())
log = logging.getLogger(__name__)


class SalesforceAuthError(Exception):
    pass


class SalesforceLimitError(Exception):
    """The org's API request limit is exhausted (``REQUEST_LIMIT_EXCEEDED`` or HTTP 429)."""


class BudgetExceeded(Exception):
    """Not enough time left in this invocation for another request."""


class SalesforceClient:
    def __init__(self, secret: dict, jwt_audience: str = "https://login.salesforce.com"):
        args = secret.get("connect_args") or {}
        self.domain = str(args.get("domain") or "").removeprefix("https://").rstrip("/")
        self.client_id = args.get("client_id")
        self.client_secret = args.get("client_secret")
        self.private_key = args.get("private_key")
        self.username = args.get("username")
        self.jwt_audience = jwt_audience
        if not self.domain or not self.client_id:
            raise ValueError("Salesforce secret needs connect_args.domain and connect_args.client_id")
        if not self.client_secret and not (self.private_key and self.username):
            raise ValueError("Salesforce secret needs private_key + username, or client_secret")
        self.auth_method = "jwt_bearer" if self.private_key else "client_credentials"
        self._lock = threading.Lock()
        self._token: dict | None = None
        self.counters = Counters()  # replaced by the handler on every invocation
        # The counters of the invocation in which the cached token last worked (login or REST call).
        self._proven_for: Counters | None = None

    # --- auth -------------------------------------------------------------------------------------

    def _request_token(self, timeout: float = 15.0) -> dict:
        if self.auth_method == "jwt_bearer":
            import jwt  # PyJWT

            assertion = jwt.encode(
                {"iss": self.client_id, "sub": self.username, "aud": self.jwt_audience, "exp": int(time.time()) + 180},
                self.private_key,
                algorithm="RS256",
            )
            body = {"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": assertion}
        else:
            body = {
                "grant_type": "client_credentials",
                "client_id": self.client_id,
                "client_secret": self.client_secret,
            }
        req = urllib.request.Request(
            f"https://{self.domain}/services/oauth2/token", data=urllib.parse.urlencode(body).encode()
        )
        self.counters.inc("rest_calls", "oauth_token")
        self.counters.login()
        try:
            with urllib.request.urlopen(req, context=_CTX, timeout=timeout) as resp:
                tok = json.loads(resp.read())
        except urllib.error.HTTPError as e:
            self.counters.inc("errors", "login")
            raise SalesforceAuthError(f"token request failed: HTTP {e.code} {e.read().decode()[:200]}") from e
        # id = https://login.salesforce.com/id/<orgId>/<userId>
        tok["org_id"] = tok["id"].rstrip("/").split("/")[-2]
        log.info("salesforce authenticated", extra={"auth_method": self.auth_method})
        self._proven_for = self.counters
        return tok

    def token(self, timeout: float = 15.0) -> dict:
        with self._lock:
            if self._token is None:
                self._token = self._request_token(min(timeout, 15.0))
            return self._token

    def invalidate(self, rejected_access_token: str | None = None) -> None:
        """Drop the cached token after Salesforce rejected it.

        With ``rejected_access_token``, only drop it if it is still the cached one, so several
        channels rejecting the same token cause a single new login.
        """
        with self._lock:
            if self._token is None:
                return
            if rejected_access_token is None or self._token.get("access_token") == rejected_access_token:
                self._token = None

    def check_token(self, deadline: float | None = None) -> None:
        """Make sure Salesforce still honours the cached token, logging in again if it does not.

        One REST call (the API version root), skipped when this invocation already logged in or
        made a REST call with the token.
        """
        if self._proven_for is not self.counters:
            self.get("/", "token_check", deadline)

    def grpc_metadata(self) -> tuple[tuple[str, str], ...]:
        tok = self.token()
        return (("accesstoken", tok["access_token"]), ("instanceurl", tok["instance_url"]), ("tenantid", tok["org_id"]))

    @property
    def org_id(self) -> str:
        return self.token()["org_id"]

    # --- REST -------------------------------------------------------------------------------------

    def get(self, path: str, label: str, deadline: float | None = None) -> dict:
        """GET ``/services/data/<v>`` + path, logging in again once on 401.

        ``label`` names the endpoint in the counters. ``deadline`` (``time.monotonic()``) bounds
        the request timeout; past it, ``BudgetExceeded`` is raised without calling Salesforce.
        """
        for attempt in (1, 2):
            timeout = DEFAULT_TIMEOUT_SECONDS
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining < 1:
                    raise BudgetExceeded(f"no time left for {label}")
                timeout = min(timeout, remaining)
            tok = self.token(timeout)
            if deadline is not None:  # a login may have used most of the time
                remaining = deadline - time.monotonic()
                if remaining < 1:
                    raise BudgetExceeded(f"no time left for {label} after logging in")
                timeout = min(timeout, remaining)
            req = urllib.request.Request(
                tok["instance_url"] + f"/services/data/{API_VERSION}" + path,
                headers={"Authorization": "Bearer " + tok["access_token"]},
            )
            self.counters.inc("rest_calls", label)
            try:
                with urllib.request.urlopen(req, context=_CTX, timeout=timeout) as resp:
                    payload = json.loads(resp.read())
                self._proven_for = self.counters
                return payload
            except urllib.error.HTTPError as e:
                if 400 <= e.code < 500 and e.code != 401:
                    self._proven_for = self.counters  # a client error other than 401: the token was accepted
                body = e.read().decode(errors="replace")[:500]
                if e.code == 429 or "REQUEST_LIMIT_EXCEEDED" in body:
                    raise SalesforceLimitError(f"{label}: HTTP {e.code} {body[:200]}") from e
                if e.code == 401 and attempt == 1:
                    self.counters.inc("auth", "token_rejected_rest")
                    log.warning("salesforce refused the access token; logging in again", extra={"call": label})
                    self.invalidate(tok["access_token"])
                    continue
                raise RuntimeError(f"{label}: HTTP {e.code} {body[:200]}") from e
        raise RuntimeError("unreachable")

    def soql(self, query: str, label: str, deadline: float | None = None) -> list[dict]:
        records: list[dict] = []
        page = self.get("/query?q=" + urllib.parse.quote(query), label, deadline)
        records += page.get("records", [])
        while page.get("nextRecordsUrl"):
            page = self.get(page["nextRecordsUrl"].split(f"/services/data/{API_VERSION}", 1)[-1], label, deadline)
            records += page.get("records", [])
        return records

    def ssot_list(self, path: str, label: str, deadline: float | None = None) -> list[dict]:
        """Follow ``nextPageUrl`` over a Connect API list; return the first list found per page."""
        rows: list[dict] = []
        url: str | None = path
        while url:
            page = self.get(url, label, deadline)
            rows += _first_list(page)
            nxt = page.get("nextPageUrl")
            url = nxt.split(f"/services/data/{API_VERSION}", 1)[-1] if nxt else None
        return rows


def _first_list(payload: dict) -> list[dict]:
    for value in payload.values():
        if isinstance(value, list):
            return value
        if isinstance(value, dict):
            inner = _first_list(value)
            if inner:
                return inner
    return []
