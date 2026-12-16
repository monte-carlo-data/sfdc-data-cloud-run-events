"""Fakes for S3, Salesforce REST, the Pub/Sub API and the Monte Carlo push endpoint.

All ids and names are made up.
"""

import datetime as dt
import io
import json
import threading
import time
from types import SimpleNamespace

import avro.io
import avro.schema
import grpc
from botocore.exceptions import ClientError

from app.config import TOPICS, Config
from app.counters import Counters
from app.handler import Deps
from app.pusher import PushError
from app.sfdc import PUBSUB_RELOGIN_MIN_TOKEN_AGE_SECONDS, SalesforceLimitError, TokenProofs
from app.state import StateStore

ORG_ID = "00DFAKEORG000001"

# One schema for every channel in tests; real events have more fields.
_FIELDS = [
    ("CreatedDate", ["null", {"type": "long", "logicalType": "timestamp-millis"}]),  # set by the platform
    ("EventCreationDate", ["null", {"type": "long", "logicalType": "timestamp-millis"}]),  # nullable, as in Salesforce
    ("DatastreamId", ["null", "string"]),
    ("LastRunStatus", ["null", "string"]),
    ("StatusReason", ["null", "string"]),
    ("StartExecutionTime", ["null", "long"]),
    ("RowsAdded", ["null", "long"]),
    ("ApiName", ["null", "string"]),
    ("RuntimeStatus", ["null", "string"]),
    ("IndexRefreshedOn", ["null", "long"]),
    ("ErrorCode", ["null", "string"]),
    ("Tags", ["null", "string"]),
    ("LastRunTime", ["null", "long"]),
    ("DataTransformDevName", ["null", "string"]),
    ("TotalRecords", ["null", "long"]),
]
SCHEMA_JSON = json.dumps(
    {"type": "record", "name": "FakeStatusEvent", "fields": [{"name": n, "type": t} for n, t in _FIELDS]}
)
_SCHEMA = avro.schema.parse(SCHEMA_JSON)


def encode(event: dict) -> bytes:
    record = {n: event.get(n) for n, _ in _FIELDS}
    for name in ("CreatedDate", "EventCreationDate"):
        if isinstance(record[name], int):
            record[name] = dt.datetime.fromtimestamp(record[name] / 1000, dt.UTC)
    buf = io.BytesIO()
    avro.io.DatumWriter(_SCHEMA).write(record, avro.io.BinaryEncoder(buf))
    return buf.getvalue()


# --- S3 -------------------------------------------------------------------------------------------


class FakeS3:
    def __init__(self):
        self.objects: dict[str, bytes] = {}
        self.puts: list[tuple[str, dict]] = []
        self.fail_put_keys: set[str] = set()  # keys whose next puts fail
        self.get_error: str | None = None

    def get_object(self, Bucket, Key):
        if self.get_error:
            raise ClientError({"Error": {"Code": self.get_error, "Message": "x"}}, "GetObject")
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "x"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, ContentType):
        if Key in self.fail_put_keys:
            raise ClientError({"Error": {"Code": "InternalError", "Message": "x"}}, "PutObject")
        self.objects[Key] = Body
        self.puts.append((Key, json.loads(Body)))

    def json(self, name: str) -> dict | None:
        raw = self.objects.get(f"state/{name}")
        return json.loads(raw) if raw is not None else None

    def put_json(self, name: str, value: dict) -> None:
        self.objects[f"state/{name}"] = json.dumps(value).encode()


# --- Salesforce REST ------------------------------------------------------------------------------


class FakeClock:
    """Wall-clock time that moves only when a test says so."""

    def __init__(self, now: float = 1_800_000_000.0):
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class FakeSalesforce(TokenProofs):
    """The real client's token proofs and check rule (``TokenProofs``) over fake REST calls."""

    def __init__(self, jobs: dict | None = None, org: "FakeOrg | None" = None, clock: FakeClock | None = None):
        self.clock = clock or FakeClock()
        super().__init__(self.clock)
        self.org = org
        self.jobs = jobs or {"data_stream": {}, "data_graph": {}, "search_index": {}}
        self.counters = Counters()
        self.logins = 0
        self.limit_error = False
        self.fail_types: set[str] = set()  # job types whose list query fails with HTTP 400
        self._token = None
        self.calls: list[str] = []

    def token(self) -> dict:
        if self._token is None:
            self.logins += 1
            self.counters.login()
            self._token = {
                "access_token": f"fake-token-{self.logins}",
                "instance_url": "https://example.invalid",
                "org_id": ORG_ID,
            }
            self.mark_login()
        return self._token

    @property
    def org_id(self) -> str:
        return self.token()["org_id"]

    def invalidate(self, rejected_access_token=None) -> None:
        if rejected_access_token is None or (self._token or {}).get("access_token") == rejected_access_token:
            self._token = None

    def grpc_metadata(self):
        tok = self.token()
        return (("accesstoken", tok["access_token"]), ("instanceurl", tok["instance_url"]), ("tenantid", ORG_ID))

    def pubsub_refused(self, access_token) -> bool:
        """Like the real client: drop a refused token unless it is too new to be worth replacing."""
        if self._token is None or self._token.get("access_token") != access_token:
            return True
        age = self.token_age()
        if age is not None and age < PUBSUB_RELOGIN_MIN_TOKEN_AGE_SECONDS:
            return False
        self._token = None
        return True

    def check_token(self, deadline=None, *, silence_seconds: float, interval_seconds: float) -> str:
        """Like the real client: one REST call when due; a refused token logs in again."""
        decision = self.decide(silence_seconds, interval_seconds)
        if not decision.startswith("checked"):
            return decision
        self.calls.append("token_check")
        self.counters.inc("rest_calls", "token_check")
        if self.org is not None and (self._token or {}).get("access_token") in self.org.dead_tokens:
            self.counters.inc("auth", "token_rejected_rest")
            self.invalidate()
            self.token()
        else:
            self.mark_rest()
        return decision

    def _call(self, label: str):
        self.calls.append(label)
        self.counters.inc("rest_calls", label)
        self.mark_rest()  # only a 401 would not prove the token; the fake never sends one
        if self.limit_error:
            raise SalesforceLimitError(f"{label}: HTTP 403 REQUEST_LIMIT_EXCEEDED")
        job_type = {"soql_DataStream": "data_stream", "soql_DataGraph": "data_graph"}.get(label, "search_index")
        if job_type in self.fail_types:
            raise RuntimeError(f"{label}: HTTP 400 fake failure")

    def soql(self, query: str, label: str, deadline=None) -> list[dict]:
        self._call(label)
        if "FROM DataStream" in query:
            return [{"Id": v, "ExternalRecordIdentifier": k} for k, v in self.jobs["data_stream"].items()]
        if "FROM DataGraph" in query:
            return [{"Id": v, "DataGraphApiName": k} for k, v in self.jobs["data_graph"].items()]
        raise AssertionError(query)

    def ssot_list(self, path: str, label: str, deadline=None) -> list[dict]:
        self._call(label)
        assert path == "/ssot/search-index"
        return [{"id": v, "developerName": k} for k, v in self.jobs["search_index"].items()]


# --- Pub/Sub --------------------------------------------------------------------------------------


class RpcError(grpc.RpcError):
    def __init__(self, code, details="", error_code=None):
        self._code, self._details, self._error_code = code, details, error_code

    def code(self):
        return self._code

    def details(self):
        return self._details

    def trailing_metadata(self):
        return (("error-code", self._error_code),) if self._error_code else ()


# What Pub/Sub returns for a session Salesforce no longer accepts (documented under "Handle Errors").
PUBSUB_AUTH_ERROR = "sfdc.platform.eventbus.grpc.service.auth.error"


class FakeOrg:
    """Platform events per topic, with integer replay ids (encoded as 8 bytes)."""

    def __init__(self):
        self.events: dict[str, list[tuple[int, dict]]] = {t: [] for t in TOPICS.values()}
        self._next = 1
        self.rejected_replay_ids: set[bytes] = set()
        self.resource_exhausted: set[str] = set()
        self.unauthenticated_once: set[str] = set()
        # Access tokens Pub/Sub refuses with INTERNAL + the auth error code (REST may still accept them).
        self.pubsub_refused_tokens: set[str] = set()
        self.pubsub_refuses_every_token = False
        # Access tokens Salesforce no longer honours: REST answers 401, Subscribe just delivers nothing.
        self.dead_tokens: set[str] = set()
        self.unavailable: set[str] = set()  # topics whose subscription fails with UNAVAILABLE
        self.first_delay: dict[str, float] = {}  # topic -> seconds before its first response
        self.endless: set[str] = set()  # topics with an endless backlog
        self.endless_event = None
        self.batch_gap: dict[str, float] = {}  # topic -> seconds between delivered batches
        self.keepalive_id: dict[str, int] = {}  # topic -> replay id its keep-alives carry, if not the last event's
        self.keepalive: set[str] = set()  # topics that send a keep-alive after their events
        self.subscribes: list[tuple[str, bytes | None, int]] = []  # topic, replay id, preset

    def publish(self, channel_type: str, event: dict, created_ms: int | None = None) -> int:
        """Publish like the platform does: it stamps CreatedDate (now unless ``created_ms`` is given)."""
        rid = self._next
        self._next += 1
        stamped = {**event, "CreatedDate": created_ms if created_ms is not None else int(time.time() * 1000)}
        self.events[TOPICS[channel_type]].append((rid, stamped))
        return rid


def rid_bytes(rid: int) -> bytes:
    return rid.to_bytes(8, "big")


class FakeCall:
    def __init__(self, org: FakeOrg, topic: str, after: int | None, batch_delay: float = 0.0):
        self.org, self.topic, self.after, self.batch_delay = org, topic, after, batch_delay
        self._cancelled = threading.Event()

    def cancel(self):
        self._cancelled.set()

    def __iter__(self):
        delay = self.org.first_delay.get(self.topic)
        if delay and self._cancelled.wait(delay):
            raise RpcError(grpc.StatusCode.CANCELLED)
        if self.after is not None:  # LATEST delivers nothing that already exists
            pending = [(r, e) for r, e in self.org.events[self.topic] if r > self.after]
            for i in range(0, len(pending), 100):
                if self._cancelled.is_set():
                    raise RpcError(grpc.StatusCode.CANCELLED)
                chunk = pending[i : i + 100]
                yield _response(chunk)
                gap = self.org.batch_gap.get(self.topic)
                if gap and i + 100 < len(pending) and self._cancelled.wait(gap):
                    raise RpcError(grpc.StatusCode.CANCELLED)
            if self.topic in self.org.keepalive:
                last = self.org.keepalive_id.get(self.topic, pending[-1][0] if pending else self.after)
                yield SimpleNamespace(events=[], latest_replay_id=rid_bytes(last), pending_num_requested=1)
        if self.topic in self.org.endless:
            n = 10_000_000
            while not self._cancelled.is_set():
                n += 1
                yield _response([(n, self.org.endless_event)])
                time.sleep(0.001)
            raise RpcError(grpc.StatusCode.CANCELLED)
        self._cancelled.wait()  # idle stream: nothing more until cancelled
        raise RpcError(grpc.StatusCode.CANCELLED)


def _response(chunk):
    return SimpleNamespace(
        events=[
            SimpleNamespace(
                replay_id=rid_bytes(r),
                event=SimpleNamespace(schema_id="fake-schema", payload=encode(e) if isinstance(e, dict) else e),
            )
            for r, e in chunk
        ],
        latest_replay_id=rid_bytes(chunk[-1][0]),
        pending_num_requested=1,
    )


class FakeStub:
    def __init__(self, org: FakeOrg):
        self.org = org

    def Subscribe(self, requests, metadata):
        first = next(iter(requests))
        topic = first.topic_name
        replay = bytes(first.replay_id) if first.replay_preset == 2 else None  # 2 = CUSTOM
        self.org.subscribes.append((topic, replay, first.replay_preset))
        if replay is not None and replay in self.org.rejected_replay_ids:
            return _Failing(RpcError(grpc.StatusCode.INVALID_ARGUMENT, "The Replay ID validation failed"))
        if topic in self.org.resource_exhausted:
            return _Failing(RpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, "allocation exceeded"))
        if topic in self.org.unavailable:
            return _Failing(RpcError(grpc.StatusCode.UNAVAILABLE, "service unavailable"))
        if topic in self.org.unauthenticated_once:
            self.org.unauthenticated_once.discard(topic)
            return _Failing(RpcError(grpc.StatusCode.UNAUTHENTICATED, "bad token"))
        token = dict(metadata).get("accesstoken")
        if self.org.pubsub_refuses_every_token or token in self.org.pubsub_refused_tokens:
            return _Failing(
                RpcError(grpc.StatusCode.INTERNAL, "An authentication exception occurred.", PUBSUB_AUTH_ERROR)
            )
        if dict(metadata).get("accesstoken") in self.org.dead_tokens:
            return FakeCall(self.org, topic, None)  # silent: no event, no error
        if first.replay_preset == 1:  # EARLIEST: everything still retained
            after = 0
        else:
            after = int.from_bytes(replay, "big") if replay is not None else None
        return FakeCall(self.org, topic, after)

    def GetSchema(self, request, metadata, timeout=None):
        return SimpleNamespace(schema_json=SCHEMA_JSON)


class _Failing:
    def __init__(self, error):
        self.error = error

    def cancel(self):
        pass

    def __iter__(self):
        raise self.error
        yield  # pragma: no cover


# --- Monte Carlo push -----------------------------------------------------------------------------


class FakePusher:
    def __init__(self):
        self.batches: list[list[dict]] = []
        self.fail_on: set[int] = set()  # 1-based call numbers that fail
        self.status = 500
        self.calls = 0
        self.reject_if = None  # predicate: a batch containing a matching run gets ``reject_status``
        self.reject_status = 422
        self.reject_details = None  # ``details`` of that rejection
        # Predicate: matching runs are named by index in a 400, as Monte Carlo's gateway names them.
        self.invalid_if = None
        self.rejected: list[list[dict]] = []  # batches answered 400 naming runs

    def push_batch(self, runs: list[dict], timeout: float) -> None:
        self.calls += 1
        assert len(runs) <= 100
        if self.calls in self.fail_on:
            raise PushError("push rejected", self.status)
        if self.reject_if and any(self.reject_if(r) for r in runs):
            raise PushError(
                f"push rejected: HTTP {self.reject_status} invalid run",
                self.reject_status,
                '{"error": "invalid run"}',
                self.reject_details,
            )
        bad = [i for i, r in enumerate(runs) if self.invalid_if and self.invalid_if(r)]
        if bad:
            self.rejected.append([dict(r) for r in runs])
            details = {"events": [{str(i): [{"status": ["unallowed value fake"]}] for i in bad}]}
            raise PushError("push rejected: HTTP 400", 400, '{"error": "Invalid request body"}', details)
        self.batches.append([dict(r) for r in runs])

    @property
    def runs(self) -> list[dict]:
        return [r for b in self.batches for r in b]


# --- wiring ---------------------------------------------------------------------------------------


class World:
    """One fake org + Monte Carlo + state bucket, invoked like the Lambda."""

    def __init__(self, jobs: dict | None = None, **cfg_overrides):
        self.org = FakeOrg()
        self.sfdc = FakeSalesforce(jobs, self.org)
        self.pusher = FakePusher()
        self.s3 = FakeS3()
        cfg = Config(
            sfdc_secret_arn=None,
            sfdc_secret_file="unused",
            mc_secret_arn=None,
            mc_secret_file="unused",
            mc_container_uuid="00000000-0000-0000-0000-000000000000",
            mc_ingest_endpoint="https://example.invalid",
            dry_run=False,
            state_s3_uri="s3://fake-bucket/state/",
            state_dir=None,
            read_budget_seconds=5.0,
            quiet_seconds=0.2,
            first_event_wait_seconds=0.3,
        )
        for k, v in cfg_overrides.items():
            setattr(cfg, k, v)
        self.cfg = cfg
        self.store = StateStore(cfg.state_s3_uri, None, s3_client=self.s3)
        self.closed = 0

    def deps(self) -> Deps:
        def factory():
            def close():
                self.closed += 1

            return FakeStub(self.org), close

        return Deps(self.cfg, self.sfdc, self.pusher, self.store, factory)

    def invoke(self, remaining_seconds: float | None = 50.0) -> dict:
        from app.handler import run_once

        return run_once(self.deps(), remaining_seconds)

    def checkpoint(self) -> dict | None:
        return self.s3.json("checkpoint.json")

    def job_index(self) -> dict | None:
        return self.s3.json("job_index.json")
