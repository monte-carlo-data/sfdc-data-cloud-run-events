"""Salesforce auth (JWT Bearer or client credentials) and the few REST calls the collector makes.

The secret uses the same ``connect_args`` shape the Monte Carlo agent accepts for a
``salesforce-data-cloud`` connection: ``domain`` and ``client_id`` plus either ``private_key`` +
``username`` (JWT Bearer) or ``client_secret``.

The access token is kept on the client, and the client is kept across warm Lambda invocations, so
the collector logs in once per container (or after the token is rejected), not once per minute.
Salesforce can stop honouring a token early (its session ended elsewhere); Pub/Sub then delivers
nothing without raising an error, and only a REST call shows it. The client remembers when events
last arrived from Pub/Sub (see ``mark_alive``), when it last logged in and when Salesforce last
accepted the token over REST, and ``check_token`` spends one REST call only when none of them is
recent enough (see ``TokenProofs.check_due``).
"""

import json
import logging
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable

import certifi

from .counters import Counters

API_VERSION = "v62.0"
DEFAULT_TIMEOUT_SECONDS = 20.0
# A token the Pub/Sub API refuses is replaced only once it is this old, so a refusal a new login does
# not cure (for example sessions locked to an IP address) costs one login per 5 minutes, not per run.
PUBSUB_RELOGIN_MIN_TOKEN_AGE_SECONDS = 300.0
# Proof times are run start times (runs start about a minute apart), and a proof stays valid for its
# setting plus this margin: a run that starts a few seconds early or late does not move a check.
PROOF_MARGIN_SECONDS = 30.0
_CTX = ssl.create_default_context(cafile=certifi.where())
log = logging.getLogger(__name__)


class SalesforceAuthError(Exception):
    pass


class SalesforceLimitError(Exception):
    """The org's API request limit is exhausted (``REQUEST_LIMIT_EXCEEDED`` or HTTP 429)."""


class BudgetExceeded(Exception):
    """Not enough time left in this invocation for another request."""


class TokenProofs:
    """When Salesforce last showed that it honours the cached token, and whether to check it now.

    Times are wall-clock seconds (``clock``, ``time.time`` by default): they are compared across
    invocations, and a frozen Lambda environment may not advance ``time.monotonic()``. A proof made
    during a run is dated at the start of that run (``begin_run``), so ages are whole minutes give
    or take the schedule's jitter. An age below zero (the clock went back) proves nothing.
    """

    def __init__(self, clock: Callable[[], float] | None = None):
        self._clock = clock or (lambda: time.time())
        self.run_started_at: float | None = None
        self.events_at: float | None = None  # Pub/Sub delivered events
        self.login_at: float | None = None  # a new token
        self.rest_at: float | None = None  # a REST answer other than 401 or 5xx

    def begin_run(self) -> None:
        self.run_started_at = self._clock()

    def _now(self) -> float:
        return self.run_started_at if self.run_started_at is not None else self._clock()

    def mark_alive(self) -> None:
        """Record that Pub/Sub just delivered events with the token: Salesforce honours it."""
        self.events_at = self._now()

    def mark_login(self) -> None:
        self.login_at = self._now()

    def mark_rest(self) -> None:
        self.rest_at = self._now()

    def _age(self, at: float | None) -> float | None:
        if at is None:
            return None
        age = self._now() - at
        return age if age >= 0 else None

    def token_age(self) -> float | None:
        """Seconds since the last login, None if unknown or the clock went back."""
        return self._age(self.login_at)

    def _within(self, at: float | None, seconds: float) -> bool:
        age = self._age(at)
        return age is not None and age <= seconds + PROOF_MARGIN_SECONDS

    def proof_ages(self) -> dict[str, int | None]:
        """Whole seconds since each proof, None when unknown (cold start) or the clock went back."""
        ages = {
            "events": self._age(self.events_at),
            "check": self._age(self.rest_at),
            "login": self._age(self.login_at),
        }
        return {k: None if v is None else int(v) for k, v in ages.items()}

    def decide(self, silence_seconds: float, interval_seconds: float) -> str:
        """Whether to check the token with a REST call now, and why: ``checked_*`` or ``skipped_*``.

        Events within ``silence_seconds`` prove the token (``skipped_events_recent``). Past that,
        a login or a REST answer (a check or a job list refresh) within ``interval_seconds`` does,
        whenever it was made: at most one check per interval, whatever the events do. It is
        ``skipped_capped`` when it is older than the silence (the silence alone would have made a
        check due), ``skipped_rest_recent`` otherwise. Else the check is due:
        ``checked_after_silence`` for the first one after events stop, ``checked_interval`` after
        that. Each limit has ``PROOF_MARGIN_SECONDS`` added; with runs a minute apart, a check runs
        in the first run more than ``limit + margin`` after the proof.
        """
        if self._within(self.events_at, silence_seconds):
            return "skipped_events_recent"
        proofs = [t for t in (self.rest_at, self.login_at) if self._within(t, interval_seconds)]
        silence_reached = None if self.events_at is None else self.events_at + silence_seconds + PROOF_MARGIN_SECONDS
        if proofs:
            if silence_reached is not None and max(proofs) <= silence_reached:
                return "skipped_capped"
            return "skipped_rest_recent"
        latest = max((t for t in (self.rest_at, self.login_at) if t is not None), default=None)
        if silence_reached is not None and (latest is None or latest <= silence_reached):
            return "checked_after_silence"
        return "checked_interval"

    def check_due(self, silence_seconds: float, interval_seconds: float) -> bool:
        return self.decide(silence_seconds, interval_seconds).startswith("checked")


class SalesforceClient(TokenProofs):
    def __init__(
        self,
        secret: dict,
        jwt_audience: str = "https://login.salesforce.com",
        clock: Callable[[], float] | None = None,
    ):
        super().__init__(clock)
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
        self.mark_login()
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

    def pubsub_refused(self, access_token: str | None) -> bool:
        """The Pub/Sub API refused ``access_token``: return whether to subscribe again.

        Drops the token so the next call logs in again, unless another channel already replaced it
        (subscribe again with the new one) or it is younger than
        ``PUBSUB_RELOGIN_MIN_TOKEN_AGE_SECONDS`` (a new login just failed to cure the refusal: wait).
        """
        with self._lock:
            if self._token is None or self._token.get("access_token") != access_token:
                return True
            age = self.token_age()
            if age is not None and age < PUBSUB_RELOGIN_MIN_TOKEN_AGE_SECONDS:
                return False
            self._token = None
            return True

    def check_token(self, deadline: float | None = None, *, silence_seconds: float, interval_seconds: float) -> str:
        """Make sure Salesforce still honours the cached token, logging in again if it does not.

        One REST call (the API version root), made only when ``decide`` says so. Returns its decision.
        """
        decision = self.decide(silence_seconds, interval_seconds)
        if decision.startswith("checked"):
            self.get("/", "token_check", deadline)
        return decision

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
                self.mark_rest()
                return payload
            except urllib.error.HTTPError as e:
                if 400 <= e.code < 500 and e.code != 401:
                    self.mark_rest()  # a client error other than 401: the token was accepted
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
