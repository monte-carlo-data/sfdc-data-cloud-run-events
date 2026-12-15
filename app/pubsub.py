"""Read one Pub/Sub API channel from a saved replay id until the invocation stops it.

Each ``ChannelReader`` runs on its own thread for the length of one invocation and puts
``(channel_type, event | None, replay_id_b64)`` on a shared queue (``event`` is ``None`` for a
keep-alive, which still advances the position). The handler decides when a channel is drained and
calls ``cancel()``; the reader never runs past the invocation.

A channel with no saved replay id (first run, or after its replay id was rejected) subscribes from
EARLIEST: Pub/Sub only reveals a position with an event or a keep-alive (sent within 270 s), so a
one-minute reader starting at LATEST would miss everything published between invocations. The
handler decides which retained events are too old to become runs.

Errors handled here: an invalid or expired replay id resubscribes from EARLIEST and logs it; a
refused token (UNAUTHENTICATED, or INTERNAL with the ``auth.error`` code Salesforce documents for a
session it no longer accepts) logs in again once; RESOURCE_EXHAUSTED stops the reader and is
reported to the handler, which pauses reading.
"""

import base64
import io
import logging
import queue
import sys
import threading
import time
from pathlib import Path

import avro.io
import avro.schema
import certifi
import grpc

try:
    import pubsub_api_pb2 as pb2
    import pubsub_api_pb2_grpc as pb2_grpc
except ImportError:  # stubs generated into gen/ (local checkout) instead of the package root
    sys.path.append(str(Path(__file__).resolve().parent.parent / "gen"))
    import pubsub_api_pb2 as pb2
    import pubsub_api_pb2_grpc as pb2_grpc

from .counters import Counters
from .sfdc import SalesforceClient

PUBSUB_ENDPOINT = "api.pubsub.salesforce.com:7443"
# Error code Pub/Sub sends, with status INTERNAL, for a session Salesforce no longer accepts.
AUTH_ERROR_CODE = "sfdc.platform.eventbus.grpc.service.auth.error"
FETCH_BATCH = 100
# Stop asking Salesforce for more while this many events wait to be processed.
MAX_BUFFERED_EVENTS = 2000
log = logging.getLogger(__name__)

_SCHEMAS: dict[str, avro.schema.Schema] = {}  # schema id -> parsed schema, kept across warm invocations
_SCHEMAS_LOCK = threading.Lock()


def new_channel() -> grpc.Channel:
    with open(certifi.where(), "rb") as f:
        creds = grpc.ssl_channel_credentials(f.read())
    return grpc.secure_channel(PUBSUB_ENDPOINT, creds)


def new_stub(channel: grpc.Channel):
    return pb2_grpc.PubSubStub(channel)


def _token_refused(e: grpc.RpcError) -> bool:
    """True when Pub/Sub refused the access token (it is then worth logging in again)."""
    code = e.code()
    if code == grpc.StatusCode.UNAUTHENTICATED:
        return True
    if code != grpc.StatusCode.INTERNAL:
        return False
    texts = [e.details() or ""]
    trailing = getattr(e, "trailing_metadata", None)
    if callable(trailing):
        try:
            texts += [str(v) for _, v in (trailing() or ())]
        except Exception:  # noqa: BLE001 - metadata is optional
            pass
    return any(AUTH_ERROR_CODE in t for t in texts)


class ChannelReader(threading.Thread):
    def __init__(
        self,
        stub,
        sfdc: SalesforceClient,
        channel_type: str,
        topic: str,
        replay_id_b64: str | None,
        out: queue.Queue,
        counters: Counters,
    ):
        super().__init__(name=f"read-{channel_type}", daemon=True)
        self.stub, self.sfdc, self.channel_type, self.topic = stub, sfdc, channel_type, topic
        self.replay_id = base64.b64decode(replay_id_b64) if replay_id_b64 else None
        self.out, self.counters = out, counters
        self._cancelled = threading.Event()
        self._call = None
        self._access_token: str | None = None
        self._call_lock = threading.Lock()
        # Read by the handler to decide when the channel is drained.
        self.connected_at: float | None = None
        self.last_activity: float | None = None
        self.received_any = False
        # Outcome, read by the handler after the thread ends.
        self.replay_reset = False  # the saved replay id was rejected; it must not be reused
        self.resource_exhausted = False
        self.error: str | None = None

    def cancel(self) -> None:
        self._cancelled.set()
        with self._call_lock:
            if self._call is not None:
                self._call.cancel()

    @property
    def cancelled(self) -> bool:
        return self._cancelled.is_set()

    def drained(self, now: float, quiet_seconds: float, first_event_wait_seconds: float) -> bool:
        """True once the channel has been quiet long enough to stop reading it."""
        if self.connected_at is None:
            return False
        if self.received_any:
            return now - (self.last_activity or self.connected_at) >= quiet_seconds
        return now - self.connected_at >= first_event_wait_seconds

    def run(self) -> None:
        auth_retried = replay_retried = False
        while not self.cancelled:
            try:
                self._stream()
                return
            except grpc.RpcError as e:
                code, details = e.code(), e.details() or ""
                if self.cancelled or code == grpc.StatusCode.CANCELLED:
                    return
                if _token_refused(e) and not auth_retried:
                    auth_retried = True
                    self.counters.inc("auth", "token_rejected_pubsub")
                    if self.sfdc.pubsub_refused(self._access_token):
                        log.warning("pubsub rejected the access token; logging in again", extra={"topic": self.topic})
                        continue
                    log.warning(
                        "pubsub rejected a new access token; not logging in again for a few minutes",
                        extra={"topic": self.topic},
                    )
                if code == grpc.StatusCode.INVALID_ARGUMENT and "replay" in details.lower() and not replay_retried:
                    replay_retried = True
                    self.counters.inc("errors", "replay_id_invalid")
                    log.exception(
                        "saved replay id rejected (expired or invalid); resuming from EARLIEST - events older than "
                        "the 72 h retention since the last checkpoint on this channel are not collected (gap)",
                        extra={"topic": self.topic, "details": details[:200]},
                    )
                    self.replay_id = None
                    self.replay_reset = True
                    continue
                if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
                    self.resource_exhausted = True
                    self.counters.inc("throttled", "pubsub_resource_exhausted")
                    log.exception(
                        "org event delivery allocation exhausted", extra={"topic": self.topic, "details": details[:200]}
                    )
                    return
                self.error = f"{code.name}: {details[:200]}"
                self.counters.inc("errors", f"pubsub_{code.name.lower()}")
                log.warning(
                    "subscription ended with an error",
                    extra={"topic": self.topic, "code": code.name, "details": details[:200]},
                )
                return
            except Exception as e:
                self.error = f"{type(e).__name__}: {e}"
                self.counters.inc("errors", "reader")
                log.exception("channel reader failed", extra={"topic": self.topic})
                return

    def _stream(self) -> None:
        requests: queue.Queue = queue.Queue()
        first = pb2.FetchRequest(topic_name=self.topic, num_requested=FETCH_BATCH)
        if self.replay_id:
            first.replay_preset = pb2.ReplayPreset.CUSTOM
            first.replay_id = self.replay_id
        else:
            first.replay_preset = pb2.ReplayPreset.EARLIEST
        requests.put(first)

        def request_iter():
            while True:
                item = requests.get()
                if item is None:
                    return
                yield item

        metadata = self.sfdc.grpc_metadata()
        self._access_token = dict(metadata).get("accesstoken")
        with self._call_lock:
            if self.cancelled:
                return
            self._call = self.stub.Subscribe(request_iter(), metadata=metadata)
        self.counters.inc("grpc_calls", "subscribe")
        self.connected_at = self.last_activity = time.monotonic()
        self.received_any = False
        log.info("subscribed", extra={"topic": self.topic, "from": "replay_id" if self.replay_id else "EARLIEST"})
        try:
            for resp in self._call:
                self.received_any = True
                self.last_activity = time.monotonic()
                if resp.events:
                    for ev in resp.events:
                        try:
                            decoded = self._decode(ev.event, metadata)
                        except grpc.RpcError:
                            raise  # GetSchema failed: the stream's error handling applies
                        except Exception:
                            # An undecodable event would stall the channel forever: log it and
                            # move past it (passed on as a position-only item).
                            self.counters.inc("errors", "event_decode")
                            log.exception("could not decode an event; skipping it", extra={"topic": self.topic})
                            decoded = None
                        self.replay_id = ev.replay_id
                        self.out.put((self.channel_type, decoded, base64.b64encode(ev.replay_id).decode()))
                elif resp.latest_replay_id:
                    self.replay_id = resp.latest_replay_id
                    self.out.put((self.channel_type, None, base64.b64encode(resp.latest_replay_id).decode()))
                if resp.pending_num_requested == 0:
                    # Flow control: ask for more only once the handler has caught up.
                    while self.out.qsize() >= MAX_BUFFERED_EVENTS and not self.cancelled:
                        self._cancelled.wait(0.05)
                    if self.cancelled:
                        return
                    self.last_activity = time.monotonic()
                    requests.put(pb2.FetchRequest(topic_name=self.topic, num_requested=FETCH_BATCH))
        finally:
            requests.put(None)

    def _decode(self, event, metadata) -> dict:
        sid = event.schema_id
        with _SCHEMAS_LOCK:
            schema = _SCHEMAS.get(sid)
        if schema is None:
            self.counters.inc("grpc_calls", "get_schema")
            info = self.stub.GetSchema(pb2.SchemaRequest(schema_id=sid), metadata=metadata, timeout=10)
            schema = avro.schema.parse(info.schema_json)
            with _SCHEMAS_LOCK:
                _SCHEMAS[sid] = schema
        return avro.io.DatumReader(schema).read(avro.io.BinaryDecoder(io.BytesIO(event.payload)))
