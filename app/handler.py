"""Lambda entry point: one short collection pass per invocation (EventBridge Scheduler, every minute).

Each invocation:

1. loads ``checkpoint.json`` and ``job_index.json`` from the state prefix;
2. refreshes the job index if it is older than ``JOB_REFRESH_SECONDS`` (3 list queries; skipped,
   keeping the previous index, on ``REQUEST_LIMIT_EXCEEDED`` / HTTP 429 or when time is short);
3. retries events held for unknown jobs once the index has been refreshed since they arrived;
4. checks the Salesforce token with one REST call when no events arrived for
   ``TOKEN_CHECK_AFTER_SILENCE_SECONDS`` and no check, login or refresh, whenever made, is younger
   than ``TOKEN_CHECK_INTERVAL_SECONDS`` (see ``TokenProofs.decide``), then reads each channel from
   its saved replay id until it is quiet or the read budget is spent (not at all while paused after
   ``RESOURCE_EXHAUSTED``);
5. builds runs, pushes them in batches of 100 and saves the checkpoint after each accepted batch;
6. logs one ``invocation summary`` line with counters and returns a small summary.

Correctness rests on one rule: the checkpoint only advances past events when every run built from
them has been accepted by Monte Carlo or skipped as invalid, and it holds the run state (open runs,
held events) as of exactly those events. A failed push, a timeout or a crash leaves the previous
position, so the next invocation reads the same events again and rebuilds the same runs with the same
``run_source_id``. Other writes keep the committed position and only add to it: the push backoff, and
runs Monte Carlo named as invalid (``skipped_runs``, saved before the rest of the batch is pushed again
so a re-read does not send them again).
"""

import base64
import datetime as dt
import hashlib
import json
import logging
import os
import queue
import re
import time
from collections.abc import Callable
from dataclasses import dataclass

from .config import Config
from .counters import Counters
from .jobs import SKIP, fetch_jobs, resolve
from .logs import configure as configure_logging
from .pubsub import POSITION_REJECTED, QUIET_EXPIRY_MAX_SECONDS, ChannelReader, new_channel, new_stub
from .pusher import BATCH_LIMIT, Pusher, PushError
from .runs import RunBuilder, is_known_status, raw_status, to_ms
from .secrets_source import load_secret
from .sfdc import BudgetExceeded, SalesforceAuthError, SalesforceClient, SalesforceLimitError
from .state import CHECKPOINT, JOB_INDEX, StateStore

log = logging.getLogger("sfdc_run_events")

STATE_VERSION = 1
MAX_HELD_EVENTS = 1000
# Held events older than this are dropped (their job list never refreshed, e.g. it keeps failing).
HELD_MAX_AGE_MS = 24 * 3600 * 1000
# A channel with no saved position is read from EARLIEST; events created before its anchor (the first
# invocation that read it, minus this margin for clock skew) only move the position and build no runs.
ANCHOR_MARGIN_MS = 60 * 1000
# The time a channel was last read to its end (``read_at`` in the checkpoint) is saved again only once
# it is this much older: otherwise every quiet invocation would write the checkpoint. A saved time that
# is too old only makes an expired replay id look like a possible gap (see pubsub.QUIET_EXPIRY_MAX_SECONDS).
READ_AT_REFRESH_SECONDS = 3600.0
# A read that receives nothing proves nothing about its position, so it only refreshes a read time that
# shows the collector kept running (younger than this: the hourly refresh always is). After a longer
# pause the position may have expired silently; the time from before the pause is kept until a read
# proves the position, so a later rejection is measured from the last read before the pause.
CONTINUOUS_READ_SECONDS = 2 * READ_AT_REFRESH_SECONDS
DEFAULT_TIMEOUT_SECONDS = 50.0  # when there is no Lambda context (local runs)
SAFETY_SECONDS = 5.0  # finish this long before the Lambda timeout
PUSH_RESERVE_SECONDS = 10.0  # stop reading this long before the hard deadline to push and save
TOKEN_CHECK_BUDGET_SECONDS = 5.0  # a slow Salesforce must not eat the read budget
REFRESH_BUDGET_SECONDS = 25.0  # leaves the read budget and push reserve inside the 50 s timeout
MIN_PUSH_SECONDS = 2.0
PUSH_TIMEOUT_SECONDS = 15.0
# After a failed push, wait before reading again (doubling, capped) instead of re-reading the same
# backlog from Salesforce every minute.
PUSH_BACKOFF_SECONDS = 60.0
PUSH_BACKOFF_MAX_SECONDS = 900.0
# Statuses meaning "Monte Carlo considers the batch invalid", logged at ERROR with what is needed to
# find the run. Only a 400 that names the invalid runs leads to a skip (``rejected_runs``); any other
# rejection, including a 413 (the request is over Monte Carlo's size limit), is retried on the backoff.
INVALID_PUSH_STATUSES = (400, 413, 422)
# Pushes of one batch after Monte Carlo named invalid runs in it. The gateway names every invalid run
# at once, so the second push is normally accepted; the cap bounds a gateway that answers otherwise.
MAX_SKIP_ROUNDS = 3
# Skipped runs are remembered by content so a re-read of the same events does not push them again.
# Pub/Sub keeps events 72 hours: after that no re-read can rebuild the run.
SKIPPED_RUN_MAX_AGE_SECONDS = 4 * 24 * 3600
MAX_SKIPPED_RUNS = 1000
# Replay ids Salesforce rejected are remembered per channel, so they are not saved as its position again.
# As long as skipped runs: by then Salesforce no longer keeps the event, so it cannot come back.
REJECTED_POSITION_MAX_AGE_SECONDS = SKIPPED_RUN_MAX_AGE_SECONDS
# Past this many on one channel the oldest is forgotten and can be saved again: the re-reads may then repeat.
MAX_REJECTED_POSITIONS = 200
# Field errors logged per skipped run, and the length kept of each.
MAX_FIELD_ERRORS = 10
FIELD_ERROR_CHARS = 200
# Run fields nest a few levels (``error.message``); deeper error lists are not Monte Carlo's format.
MAX_ERROR_DEPTH = 8
# Failed read positions remembered per stalled channel; past this the channel's failed runs are taken as
# unknown, so only an accepted push, a reset replay id or a disabled event type clears its stall.
MAX_STALL_POSITIONS = 20
# Monte Carlo's validation messages about a value of a run, the only ones that make a run skippable: a
# run is skipped only if every message on it is one of these. Any other message (a type, a null, an
# unknown or a missing field) is about the shape of what the collector sends, which every run shares:
# the whole response is then a rejection of the request.
VALUE_ERRORS = (
    re.compile(r"unallowed value .*", re.DOTALL),
    re.compile(r"max length is [0-9]+"),
    re.compile(r"min length is [0-9]+"),
    re.compile(r"max value is .+", re.DOTALL),
    re.compile(r"min value is .+", re.DOTALL),
)
# Damage bound: a rejection is skipped only if its runs keep the skips within the window at or under
# this many; otherwise none of them is skipped and the push is retried like any other failure, so the
# push-stalled alarm fires. A response naming more than the limit is never skipped and stalls pushing
# until it is fixed. A run is skippable only for a value Salesforce gave it, which should be rare
# (status values come from a fixed mapping and error messages are cut to Monte Carlo's limit), so more
# than a few a day points at a defect on either side.
SKIP_LIMIT = 20
SKIP_LIMIT_WINDOW_SECONDS = 24 * 3600


@dataclass
class Deps:
    cfg: Config
    sfdc: SalesforceClient
    pusher: Pusher
    store: StateStore
    # Returns (Pub/Sub stub, close function); replaced by a fake in tests.
    pubsub_factory: Callable[[], tuple[object, Callable[[], None]]]


def _default_pubsub_factory():
    channel = new_channel()
    return new_stub(channel), channel.close


# Kept across warm invocations: configuration, secrets, the Salesforce access token.
_CACHE: dict[str, Deps] = {}
_LOGGING_CONFIGURED = False


def _deps() -> Deps:
    if "deps" not in _CACHE:
        cfg = Config.from_env()
        sfdc = SalesforceClient(
            load_secret(cfg.sfdc_secret_arn, cfg.sfdc_secret_file, cfg.aws_region), cfg.jwt_audience
        )
        mc_secret = None if cfg.dry_run else load_secret(cfg.mc_secret_arn, cfg.mc_secret_file, cfg.aws_region)
        pusher = Pusher(cfg.dry_run, cfg.mc_container_uuid, cfg.mc_ingest_endpoint, mc_secret)
        store = StateStore(cfg.state_s3_uri, cfg.state_dir, cfg.aws_region)
        _CACHE["deps"] = Deps(cfg, sfdc, pusher, store, _default_pubsub_factory)
    return _CACHE["deps"]


def handler(event, context) -> dict:
    global _LOGGING_CONFIGURED
    if not _LOGGING_CONFIGURED:
        configure_logging()
        _LOGGING_CONFIGURED = True
    remaining = context.get_remaining_time_in_millis() / 1000 if context is not None else None
    try:
        summary = run_once(_deps(), remaining)
    except SalesforceAuthError:
        # Reload the secrets on the next invocation, in case they were rotated.
        _CACHE.clear()
        raise
    if summary.get("push_auth_failed"):
        # The ingestion key was rejected (rotated or revoked): read the secret again next time.
        _CACHE.clear()
    return summary


def run_once(deps: Deps, remaining_seconds: float | None = None) -> dict:
    started = time.monotonic()
    budget = remaining_seconds if remaining_seconds is not None else DEFAULT_TIMEOUT_SECONDS
    hard_deadline = started + max(budget - SAFETY_SECONDS, 1.0)
    counters = Counters()
    deps.sfdc.counters = counters
    deps.sfdc.begin_run()  # dates this run's proofs of the token (see TokenProofs)
    inv = _Invocation(deps, counters, hard_deadline)
    try:
        inv.run()
    except Exception:
        inv.summary["status"] = "error"
        log.exception("invocation failed")
        raise
    finally:
        inv.summary["duration_s"] = round(time.monotonic() - started, 3)
        log.info(
            "invocation summary",
            extra={
                "summary": inv.summary,
                "counters": counters.as_dict(),
                # Lets each stack's metric filters match only its own function on a shared log group.
                "lambda_function": os.environ.get("AWS_LAMBDA_FUNCTION_NAME"),
            },
        )
    return inv.summary


def _iso(ts: float | None) -> str | None:
    if ts is None:
        return None
    return dt.datetime.fromtimestamp(ts, dt.UTC).isoformat().replace("+00:00", "Z")


def _ts(value) -> float | None:
    if not value:
        return None
    try:
        return dt.datetime.fromisoformat(str(value)).timestamp()
    except ValueError:
        return None


def run_key(run: dict) -> str:
    """The identity of a run's full content: a rebuilt run with any other value is a different run."""
    canonical = json.dumps(run, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()[:32]


def rejected_runs(details, batch_size: int) -> dict[int, list[str]] | None:
    """The runs a 400 names as invalid (batch index -> ``"field: message"``), or None.

    Monte Carlo validates the whole request and answers 400 with ``details`` holding every error;
    per-run errors are keyed by the run's index in ``events``: ``{"events": [{"3": [{"status":
    ["unallowed value x"]}]}]}``. The runs are returned only if every error is well formed and every
    message on every named run is about a value (``VALUE_ERRORS``). Anything else is a rejection of the
    request and returns None, so nothing is skipped: other keys (``resource``, ``event_type``), a
    message on ``events`` itself (``"max length is 100"``), an index outside the batch, not in plain
    form or given twice, a malformed error list, or any other message on any run.
    """
    if not isinstance(details, dict) or set(details) != {"events"}:
        return None
    entries = details["events"]
    if not isinstance(entries, list) or not entries:
        return None
    named: dict[int, list[tuple[str, str]]] = {}
    for entry in entries:
        if not isinstance(entry, dict) or not entry:
            return None
        for key, errors in entry.items():
            if not (isinstance(key, str) and re.fullmatch(r"0|[1-9][0-9]{0,2}", key)):
                return None
            index = int(key)
            if index >= batch_size or index in named:
                return None
            flat = _field_errors(errors)
            if flat is None:
                return None
            named[index] = flat
    if not all(any(p.fullmatch(msg) for p in VALUE_ERRORS) for flat in named.values() for _, msg in flat):
        return None
    return {
        i: [f"{path[:FIELD_ERROR_CHARS]}: {msg[:FIELD_ERROR_CHARS]}" for path, msg in flat[:MAX_FIELD_ERRORS]]
        for i, flat in named.items()
    }


def _field_errors(errors, path: str = "", depth: int = 0) -> list[tuple[str, str]] | None:
    """One run's errors as ``(field path, message)``, or None if they are not in the expected form.

    The form is a non-empty list of messages (non-empty strings) or of non-empty dicts mapping a field
    to the same form, nested to any depth.
    """
    if not isinstance(errors, list) or not errors or depth > MAX_ERROR_DEPTH:
        return None
    out: list[tuple[str, str]] = []
    for item in errors:
        if isinstance(item, str) and item:
            out.append((path or "run", item))
        elif isinstance(item, dict) and item:
            for field, sub in item.items():
                nested = _field_errors(sub, f"{path}.{field}" if path else str(field), depth + 1)
                if nested is None:
                    return None
                out += nested
        else:
            return None
    return out


def _copy(state: dict) -> dict:
    """Deep copy through JSON, so later in-place changes to the run state are compared, not shared."""
    return json.loads(json.dumps(state, default=str))


def jsonable(value):
    """Event values as JSON-safe values (datetimes as epoch ms), so held events survive a save."""
    if isinstance(value, dt.datetime):
        return int(value.timestamp() * 1000)
    if isinstance(value, bytes):
        return base64.b64encode(value).decode()
    if isinstance(value, dict):
        return {k: jsonable(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [jsonable(v) for v in value]
    return value


class _Invocation:
    def __init__(self, deps: Deps, counters: Counters, hard_deadline: float):
        self.cfg, self.sfdc, self.pusher, self.store = deps.cfg, deps.sfdc, deps.pusher, deps.store
        self.pubsub_factory = deps.pubsub_factory
        self.counters = counters
        self.hard_deadline = hard_deadline
        self.summary: dict = {"status": "ok"}
        self.pending: list[dict] = []
        self.stopped = False  # a push or save failed, or time ran out: commit nothing more
        self.readers: list = []

    # --- main flow --------------------------------------------------------------------------------

    def run(self) -> None:
        self.org_id = self.sfdc.org_id
        checkpoint = self._load_checkpoint()
        self.replay_ids: dict[str, str] = dict(checkpoint.get("replay_ids") or {})
        self.builder = RunBuilder(checkpoint.get("open_runs"))
        self.held: list[dict] = list(checkpoint.get("held_events") or [])
        self.paused_until = _ts(checkpoint.get("paused_until"))
        self.push_failures = int(checkpoint.get("push_failures") or 0)
        self.push_retry_at = _ts(checkpoint.get("push_retry_at"))
        # Event time of the oldest run not yet accepted by Monte Carlo, kept while pushes fail.
        self.oldest_unpushed_at = _ts(checkpoint.get("oldest_unpushed_at"))
        # Channels whose read position was past the committed one when a push failed, with the read
        # positions at those failures: the failed runs come from these channels, at or before them.
        # None: not known (a checkpoint from an earlier version kept the committed position instead).
        saved_stall = checkpoint.get("stalled_topics")
        self.stalled_topics: dict[str, list[str] | None] = {
            t: (list(v) if isinstance(v, list) else None)
            for t, v in (saved_stall if isinstance(saved_stall, dict) else {}).items()
        }
        # Per stalled channel: its failed read positions this pass has read through.
        self.passed: dict[str, set[str]] = {}
        # A push was accepted in this invocation: the stall signals clear with the next save.
        self.accepted = False
        # Per channel: replay id of the last event read since the last save (keep-alives excluded).
        self.unsaved_events: dict[str, str] = {}
        # Runs Monte Carlo named as invalid and that were skipped: run_key -> when.
        self.skipped_runs: dict[str, str] = self._load_skipped(checkpoint.get("skipped_runs"))
        # Per channel read from EARLIEST: epoch ms before which events are history, not new runs (0 =
        # none: after a rejected replay id every retained event is newer than the lost position).
        enabled = set(self.cfg.topics.values())
        self.anchors: dict[str, int] = {
            t: int(a) for t, a in (checkpoint.get("anchors") or {}).items() if t in enabled and a is not None
        }
        # Per channel: when it was last read to its end, as of the committed position (absent in
        # checkpoints saved by earlier versions: an expired replay id is then reported as a gap).
        saved_read_at = checkpoint.get("read_at")
        self.read_at: dict[str, float] = {
            t: ts
            for t, v in (saved_read_at if isinstance(saved_read_at, dict) else {}).items()
            if t in enabled and (ts := _ts(v)) is not None
        }
        # Per channel: the replay ids Salesforce rejected -> {"at": when, "read_again": whether its event was
        # handled again since}. The position never moves to one: it would be rejected again, and all of the
        # history read again. The channel goes on from the event before it, so its event comes back in every
        # run. It is handled once per re-read, with the events before it (it can end a run they show as in
        # progress), and only counted after that.
        self.rejected_positions = self._load_rejected(checkpoint.get("rejected_positions"), enabled)
        self.committed = _copy(self._state())  # the state the saved checkpoint stands for
        self.last_saved = _copy(self.committed) if checkpoint else None
        start_ms = int(time.time() * 1000)
        new_anchors = False
        for topic in self.cfg.topics.values():
            if topic not in self.replay_ids and topic not in self.anchors:
                new_anchors = True
                self.anchors[topic] = start_ms - ANCHOR_MARGIN_MS
                log.info(
                    "no saved position: reading from EARLIEST; older events only move the position",
                    extra={"topic": topic, "anchor": _iso(self.anchors[topic] / 1000)},
                )
        # A new anchor must survive a failed push: backoff writes carry the committed state.
        self.committed["anchors"] = dict(self.anchors)

        self.index = self._load_index()
        self.summary["refresh"] = self._maybe_refresh()
        self.jobs = (self.index or {}).get("jobs") or {}

        now = time.time()
        if self.push_retry_at and now < self.push_retry_at:
            # Monte Carlo rejected the last push: read nothing until the backoff ends.
            self.summary["status"] = "push_backoff"
            log.warning(
                "waiting after failed pushes",
                extra={"push_failures": self.push_failures, "retry_at": _iso(self.push_retry_at)},
            )
            if new_anchors:
                self._write_backoff()  # else the anchor moves forward each minute of the backoff
            self._finish()
            return

        dropped = self.builder.prune(int(time.time() * 1000))
        if dropped:
            self.counters.inc("errors", "open_run_expired", dropped)
        self._prune_held()
        self._release_held()

        now = time.time()
        if self.paused_until and now < self.paused_until:
            self.summary["status"] = "paused"
            log.warning("reading paused after RESOURCE_EXHAUSTED", extra={"paused_until": _iso(self.paused_until)})
        else:
            self.paused_until = None
            if not self.stopped:
                self._check_token()
                self._read()

        if not self.stopped:
            self._flush()
        # Also clears the stall signals when the failed runs are gone without a push (read through
        # without a run, replay id expired, event type disabled): see _state_to_save.
        if not self.stopped and self._state_to_save() != self.last_saved:
            self._save()
        self._finish()

    def _finish(self) -> None:
        self.summary.update(
            runs_pushed=self.counters.get("runs", "pushed"),
            push_failures=self.push_failures,
            oldest_unpushed_age_s=self._oldest_unpushed_age(),
            held_events=len(self.held),
            open_runs=len(self.builder.open_runs),
            paused_until=_iso(self.paused_until),
        )
        if self.stopped and self.summary["status"] == "ok":
            self.summary["status"] = "incomplete"

    # --- state ------------------------------------------------------------------------------------

    def _load_checkpoint(self) -> dict:
        cp = self.store.read(CHECKPOINT)
        if cp is None:
            log.warning(
                "no checkpoint yet; reading new events only", extra={"location": self.store.location(CHECKPOINT)}
            )
            return {}
        if cp.get("org_id") != self.org_id:
            log.error("checkpoint belongs to a different org; ignoring it and reading new events only")
            return {}
        return cp

    def _state(self) -> dict:
        # A rejected replay id is not saved again: the channel has no position until an event replaces it.
        replay_ids = {t: r for t, r in self.replay_ids.items() if not self._is_rejected(t, r)}
        return {
            "version": STATE_VERSION,
            "org_id": self.org_id,
            "replay_ids": replay_ids,
            "open_runs": self.builder.open_runs,
            "held_events": self.held,
            "paused_until": _iso(self.paused_until),
            "push_failures": self.push_failures,
            "push_retry_at": _iso(self.push_retry_at),
            "oldest_unpushed_at": _iso(self.oldest_unpushed_at),
            "stalled_topics": dict(self.stalled_topics),
            "anchors": dict(self.anchors),
            "read_at": {t: _iso(ts) for t, ts in self.read_at.items()},
            "rejected_positions": {t: dict(ids) for t, ids in self.rejected_positions.items()},
            "skipped_runs": dict(self.skipped_runs),
        }

    def _state_to_save(self) -> dict:
        """The state with the stall signals as saving it leaves them.

        A save covers every event read so far, so a failed read position read through in this pass is
        then passed for good. The signals clear once a push was accepted, or once every stalled channel
        is resolved (``_stall_left``).
        """
        state = self._state()
        left, resolved = self._stall_left()
        if self.accepted or resolved:
            state.update(push_failures=0, push_retry_at=None, oldest_unpushed_at=None, stalled_topics={})
        else:
            state["stalled_topics"] = left
        return state

    def _save(self) -> bool:
        state = self._state_to_save()
        try:
            self.store.write(CHECKPOINT, {**state, "updated_at": _iso(time.time())})
        except Exception:
            self.counters.inc("errors", "checkpoint_save")
            log.exception("checkpoint save failed; the next invocation re-reads from the previous one")
            self.stopped = True
            return False
        self.last_saved = self.committed = _copy(state)
        # Only a saved state changes the stall signals: a failed save leaves them as S3 still has them.
        self.push_failures = state["push_failures"]
        self.push_retry_at = _ts(state["push_retry_at"])
        self.oldest_unpushed_at = _ts(state["oldest_unpushed_at"])
        self.stalled_topics = dict(state["stalled_topics"])
        self.passed = {}
        self.unsaved_events = {}
        return True

    def _load_skipped(self, saved) -> dict[str, str]:
        cutoff = time.time() - SKIPPED_RUN_MAX_AGE_SECONDS
        return {
            k: v
            for k, v in (saved if isinstance(saved, dict) else {}).items()
            if isinstance(k, str) and (ts := _ts(v)) is not None and ts >= cutoff
        }

    def _load_rejected(self, saved, enabled: set[str]) -> dict[str, dict[str, dict]]:
        cutoff = time.time() - REJECTED_POSITION_MAX_AGE_SECONDS
        out: dict[str, dict[str, dict]] = {}
        for topic, ids in (saved if isinstance(saved, dict) else {}).items():
            if topic not in enabled or not isinstance(ids, dict):
                continue
            recent = {
                i: {"at": v["at"], "read_again": v.get("read_again") is True}
                for i, v in ids.items()
                if isinstance(v, dict) and (ts := _ts(v.get("at"))) is not None and ts >= cutoff
            }
            if recent:
                out[topic] = recent
        return out

    def _is_rejected(self, topic: str, replay_id: str | None) -> bool:
        return replay_id in self.rejected_positions.get(topic, ())

    def _save_push_backoff(self) -> None:
        """Record the failed push on top of the last committed state (positions not advanced)."""
        self.push_failures += 1
        delay = min(PUSH_BACKOFF_SECONDS * 2 ** (self.push_failures - 1), PUSH_BACKOFF_MAX_SECONDS)
        self.push_retry_at = time.time() + delay
        self._write_backoff()

    def _write_backoff(self) -> None:
        """Write the last committed state with this invocation's pause, push backoff and rejection state."""
        state = {
            **self.committed,
            "paused_until": _iso(self.paused_until),  # a RESOURCE_EXHAUSTED pause from this invocation still applies
            "push_failures": self.push_failures,
            "push_retry_at": _iso(self.push_retry_at),
            "oldest_unpushed_at": _iso(self.oldest_unpushed_at),
            "stalled_topics": dict(self.stalled_topics),
        }
        try:
            self.store.write(CHECKPOINT, {**state, "updated_at": _iso(time.time())})
        except Exception:
            self.counters.inc("errors", "checkpoint_save")
            log.exception("could not record the push backoff")

    def _stall_left(self) -> tuple[dict[str, list[str] | None], bool]:
        """The stalled channels a save now leaves, and whether that resolves the stall.

        A channel is resolved once this pass read through every failed read position recorded for it
        (the save then commits a position at or past each, so its failed runs were pushed or built no
        run), its replay id was reset (it reads everything retained again), or its event type is no
        longer enabled. A position that merely moved proves nothing: a partial re-read can stop before
        the failed run. Replay ids are opaque, so "past" is only known by reading through the id.

        Approximate for a reset channel: its failed runs may still come back from EARLIEST after the
        signals cleared; they are then pushed like any other run.

        A stall with no channel behind it (an older checkpoint, or failed runs that came only from
        released held events) is never resolved here: only an accepted push clears it.
        """
        enabled = set(self.cfg.topics.values())
        reset = {r.topic for r in self.readers if r.replay_reset}
        left: dict[str, list[str] | None] = {}
        for topic, positions in self.stalled_topics.items():
            if topic not in enabled or topic in reset:
                continue
            if positions is None:
                left[topic] = None
                continue
            rest = [p for p in positions if p not in self.passed.get(topic, ())]
            if rest:
                left[topic] = rest
        return left, bool(self.stalled_topics) and not left

    def _oldest_unpushed(self) -> float | None:
        pending = (
            [r for r in self.pending if run_key(r) not in self.skipped_runs] if self.skipped_runs else self.pending
        )
        times = [t for t in (_ts(r.get("event_time")) for r in pending) if t is not None]
        if self.oldest_unpushed_at is not None:
            times.append(self.oldest_unpushed_at)
        return min(times) if times else None

    def _oldest_unpushed_age(self) -> float | None:
        oldest = self._oldest_unpushed()
        return round(time.time() - oldest, 1) if oldest is not None else None

    # --- job index --------------------------------------------------------------------------------

    def _load_index(self) -> dict | None:
        idx = self.store.read(JOB_INDEX)
        if idx is not None and idx.get("org_id") != self.org_id:
            log.error("job index belongs to a different org; ignoring it")
            return None
        return idx

    def _maybe_refresh(self) -> str:
        idx = self.index or {}
        now = time.time()
        loaded, attempted = _ts(idx.get("loaded_at")), _ts(idx.get("attempted_at"))
        interval = self.cfg.job_refresh_seconds
        # Any attempt, successful or not, waits a full interval: at most 3 list queries per interval.
        due = not (attempted or loaded) or now - max(loaded or 0, attempted or 0) >= interval
        if not due:
            return "not_due"
        deadline = min(time.monotonic() + REFRESH_BUDGET_SECONDS, self.hard_deadline - PUSH_RESERVE_SECONDS - 5)
        if deadline - time.monotonic() < 3:
            log.warning("not enough time left to refresh the job index; trying next invocation")
            return "skipped_no_time"
        jobs = dict(idx.get("jobs") or {})
        refreshed_at = dict(idx.get("refreshed_at") or {})
        doc = {
            "version": STATE_VERSION,
            "org_id": self.org_id,
            "loaded_at": idx.get("loaded_at"),
            "refreshed_at": refreshed_at,
            "jobs": jobs,
        }
        doc["attempted_at"] = _iso(now)
        # Per job type: a type that fails keeps its previous list; the others are still updated.
        refreshed, last_error = [], None
        for job_type in self.cfg.event_types:
            try:
                jobs[job_type] = fetch_jobs(self.sfdc, job_type, deadline)
                refreshed_at[job_type] = _iso(now)
                refreshed.append(job_type)
            except SalesforceLimitError as e:
                self.counters.inc("throttled", "rest_request_limit")
                log.warning(
                    "API request limit reached; keeping the previous job index", extra={"details": str(e)[:200]}
                )
                last_error = "limit"
                break  # the org is out of API calls: don't spend more
            except Exception:
                self.counters.inc("errors", "job_refresh")
                log.exception("job list refresh failed; keeping the previous list", extra={"job_type": job_type})
                last_error = "error"
        doc["last_error"] = last_error
        if last_error is None:
            doc["loaded_at"] = _iso(now)
            result = "refreshed"
        else:
            result = "skipped_limit" if last_error == "limit" else "failed"
        if refreshed:
            log.info("job index refreshed", extra={t: len(jobs[t]) for t in refreshed})
        self.index = doc
        try:
            self.store.write(JOB_INDEX, doc)
        except Exception:
            self.counters.inc("errors", "job_index_save")
            log.exception("job index save failed")
        return result

    # --- events -----------------------------------------------------------------------------------

    def _prune_held(self) -> None:
        now_ms = int(time.time() * 1000)
        keep = []
        for h in self.held:
            if h.get("channel") not in self.cfg.topics:
                self.counters.inc("held", "dropped_disabled")
                log.warning(
                    "held event for an event type no longer enabled; dropped", extra={"channel": h.get("channel")}
                )
            elif (
                now_ms - int(h.get("held_at_ms") or 0) > HELD_MAX_AGE_MS
                and resolve(self.jobs, h["channel"], h.get("event") or {})[1] is None
            ):
                # Only events whose job is still unknown expire; a released one waiting on a failed push stays.
                self.counters.inc("held", "dropped_expired")
                log.warning(
                    "held event's job never appeared in the job index; dropped", extra={"channel": h.get("channel")}
                )
            else:
                keep.append(h)
        self.held = keep

    def _release_held(self) -> None:
        """Retry held events whose job type's list was refreshed after they were held."""
        refreshed_at = (self.index or {}).get("refreshed_at") or {}
        ready = []
        for h in self.held:
            refreshed = _ts(refreshed_at.get(h.get("channel")))
            if refreshed and h.get("held_at_ms", 0) < refreshed * 1000:
                ready.append(h)
        for item in ready:
            if self.stopped:
                return
            self.held.remove(item)
            self.counters.inc("held", "retried")
            self._handle(item["channel"], item["event"], from_held=True)

    def _handle(self, channel_type: str, event: dict, from_held: bool = False, replay_id: str | None = None) -> None:
        runs: list[dict] = []
        built = 0
        try:
            job_type, job_id, key = resolve(self.jobs, channel_type, event)
            if job_type != SKIP and job_id is not None:
                if not is_known_status(job_type, event):
                    self.counters.inc("errors", "unknown_status")
                    log.warning(
                        "unknown run status; handled as not ended",
                        extra={"job_type": job_type, "job_source_id": job_id, "status": raw_status(job_type, event)},
                    )
                runs = self.builder.process(job_type, job_id, event)
                built = len(runs)
                if self.skipped_runs:
                    # Skipped before: re-reading the same events rebuilds it with the same content.
                    runs = [r for r in runs if run_key(r) not in self.skipped_runs]
                    if len(runs) < built:
                        self.counters.inc("runs", "skipped_again", built - len(runs))
        except Exception as e:  # noqa: BLE001 - any error in one event's data
            # One bad event must not fail every invocation that re-reads it: skip it (its position has
            # already moved; RunBuilder left the job's open run as it was). No payload in the log.
            self.counters.inc("errors", "event_processing")
            log.error(  # not log.exception: the exception text can carry event values
                "could not build runs from an event; skipping it",
                extra={
                    "channel": channel_type,
                    "replay_id": replay_id,
                    "from_held": from_held,
                    "error": type(e).__name__,
                },
            )
            return
        if job_type == SKIP:
            self.counters.inc("events", "not_a_run")
        elif job_id is not None:
            self.counters.inc("runs", "built", built)
            self.pending += runs
            if len(self.pending) >= BATCH_LIMIT:
                self._flush()
        elif from_held:
            self.counters.inc("held", "dropped_unknown_job")
            log.warning("job still unknown after a refresh; event dropped", extra={"job_type": job_type, "key": key})
        elif len(self.held) >= MAX_HELD_EVENTS:
            self.counters.inc("held", "dropped_full")
            log.warning("too many held events; event dropped", extra={"job_type": job_type, "key": key})
        else:
            self.held.append({"channel": channel_type, "held_at_ms": int(time.time() * 1000), "event": jsonable(event)})
            self.counters.inc("held", "added")
            log.info(
                "event for a job not in the job index; held until the next refresh",
                extra={"job_type": job_type, "key": key},
            )

    def _consume(self, item: tuple) -> None:
        channel_type, event, replay_id = item
        topic = self.cfg.topics[channel_type]
        if event is POSITION_REJECTED:
            # From EARLIEST: the events at earlier rejected positions come again with those before them, too.
            ids = {i: {**v, "read_again": False} for i, v in self.rejected_positions.get(topic, {}).items()}
            ids.pop(replay_id, None)  # rejected again: it becomes the newest, so keep the ids in that order
            ids[replay_id] = {"at": _iso(time.time()), "read_again": False}
            if len(ids) > MAX_REJECTED_POSITIONS:
                self.counters.inc("replay", "rejected_positions_full")
                log.warning(
                    "too many rejected positions to remember; the oldest is forgotten and the channel's "
                    "history can be read again in every run",
                    extra={"topic": topic, "limit": MAX_REJECTED_POSITIONS},
                )
            self.rejected_positions[topic] = dict(list(ids.items())[-MAX_REJECTED_POSITIONS:])
            # From here on the channel may have no position to save: a save in the middle of this pass needs
            # an anchor too. 0 skips nothing.
            self.anchors.setdefault(topic, 0)
            return
        rejected = self.rejected_positions.get(topic, {}).get(replay_id)
        self.at_rejected[topic] = rejected is not None
        read_again = rejected is not None and rejected["read_again"]
        if rejected is None:
            # Position first: a batch pushed while handling this event covers it.
            self.replay_ids[topic] = replay_id
        elif event is not None:
            self.rejected_positions[topic][replay_id] = {**rejected, "read_again": True}
        if replay_id in (self.stalled_topics.get(topic) or ()):
            self.passed.setdefault(topic, set()).add(replay_id)
        if event is not None and not read_again:
            self.unsaved_events[topic] = replay_id
        if event is not None:
            self.repeats_only[topic] = read_again and self.repeats_only.get(topic, True)
        self.last_was_keepalive[topic] = event is None
        created = to_ms(event.get("CreatedDate")) or to_ms(event.get("EventCreationDate")) if event else None
        if created is not None:
            self.last_event_at[topic] = created / 1000
        if event is None:
            self.counters.inc("keepalives", channel_type)
            return
        self.counters.inc("events", channel_type)
        if not read_again:
            self._count_reread(topic, created)
        # Pub/Sub delivers nothing with a token Salesforce no longer honours: an event proves it, also one
        # delivered again.
        self.sfdc.mark_alive()
        if read_again:
            return
        anchor = self.anchors.get(topic)
        if anchor is not None:
            if created is not None and created < anchor:
                self.counters.inc("events", "before_anchor")
                return
            if created is not None and rejected is None:
                # Events arrive in publish order: the rest are newer. An event at a rejected position gives no
                # position to save, so the anchor stays: with neither, the channel would be taken for a new one.
                del self.anchors[topic]
        self._handle(channel_type, event, replay_id=replay_id)

    def _count_reread(self, topic: str, created_ms: int | None) -> None:
        """Count an event read again after a rejected replay id of a channel read to its end recently.

        Such a channel's events created at or before its read time were read before. When the position
        expired with its event (no event for longer than Salesforce keeps them), so did every older
        event, and EARLIEST delivers only new ones; a rejection while older events are still kept makes
        Salesforce deliver them all again. The count shows that cost; nothing else changes.

        When the rejected run received nothing it could save as the position, the next invocation reads the
        channel from EARLIEST again, without a rejection (``reread_follow_up``): counted the same way.
        """
        reader = self.readers_by_topic.get(topic)
        if reader is None or reader.read_at is None or created_ms is None:
            return
        if not reader.quiet_expiry and topic not in self.reread_follow_up:
            return
        if created_ms / 1000 <= reader.read_at:
            self.counters.inc("replay", "reread_events")
            self.reread[topic] = self.reread.get(topic, 0) + 1
        else:
            self.reread_done.add(topic)  # events arrive in publish order: the rest are new

    def _log_rereads(self) -> None:
        for r in self.readers:
            count = self.reread.get(r.topic)
            if not count:
                continue
            complete = r.topic in self.reread_done or r.caught_up
            log.warning(
                "re-read events already collected after a rejected saved position; they count against the "
                "org's event delivery allocation"
                + ("" if complete else ", and the re-read continues in the next invocations"),
                extra={
                    "topic": r.topic,
                    "reread_events": count,
                    "last_read_at": _iso(r.read_at),
                    "complete": complete,
                },
            )

    def _check_token(self) -> None:
        """Replace a token Salesforce no longer honours: Pub/Sub would deliver nothing, silently.

        Costs one REST call, and only when no events arrived for ``token_check_after_silence_seconds``
        and no check, login or job list refresh is younger than ``token_check_interval_seconds``
        (``TokenProofs.decide``; interval 0: never check). The decision, its result and the age of
        each proof go in the invocation summary.
        """
        ages = self.sfdc.proof_ages()
        self.summary.update(
            seconds_since_events=ages["events"], seconds_since_check=ages["check"], seconds_since_login=ages["login"]
        )
        if self.cfg.token_check_interval_seconds <= 0:
            self.summary["token_check"] = "off"
            return
        silence = self.cfg.token_check_after_silence_seconds
        interval = self.cfg.token_check_interval_seconds
        decision = self.sfdc.decide(silence, interval)
        self.summary["token_check"] = decision
        if not decision.startswith("checked"):
            return
        deadline = min(time.monotonic() + TOKEN_CHECK_BUDGET_SECONDS, self.hard_deadline - PUSH_RESERVE_SECONDS)
        rejected = self.counters.get("auth", "token_rejected_rest")
        try:
            self.sfdc.check_token(deadline, silence_seconds=silence, interval_seconds=interval)
            result = "rejected" if self.counters.get("auth", "token_rejected_rest") > rejected else "accepted"
        except BudgetExceeded:
            result = "no_time"  # _read decides whether there is time left to read
        except SalesforceAuthError:
            self.summary["token_check_result"] = "login_failed"
            raise  # the login itself failed: handler() reloads the secret
        except SalesforceLimitError as e:
            result = "throttled"
            self.counters.inc("throttled", "rest_request_limit")
            log.warning(
                "API request limit reached; reading without checking the token", extra={"details": str(e)[:200]}
            )
        except Exception:  # optional: never let it stop the invocation
            result = "failed"
            self.counters.inc("errors", "token_check")
            log.exception("could not check the Salesforce access token; reading with it")
        self.summary["token_check_result"] = result

    def _read(self) -> None:
        now = time.monotonic()
        latest_end = self.hard_deadline - PUSH_RESERVE_SECONDS
        read_end = min(now + self.cfg.read_budget_seconds, latest_end)
        if latest_end - now < 2:
            log.warning("not enough time left to read events; trying next invocation")
            self.summary["read"] = "skipped_no_time"
            return
        out: queue.Queue = queue.Queue()
        # Per channel in this pass: whether the last item was a keep-alive, and the creation time (epoch
        # seconds) of the last event read that had one. They bound the read time (``_record_read_at``).
        self.last_was_keepalive: dict[str, bool] = {}
        self.last_event_at: dict[str, float] = {}
        # Per channel in this pass: whether the last item was at a rejected position, and whether every event
        # was one handled again in an earlier pass.
        self.at_rejected: dict[str, bool] = {}
        self.repeats_only: dict[str, bool] = {}
        # Per channel: events read again after a rejected replay id (``_count_reread``), and whether an
        # event newer than the last read was reached.
        self.reread: dict[str, int] = {}
        self.reread_done: set[str] = set()
        # Channels read from EARLIEST again because the rejected run read nothing it could save as the
        # position (no saved position, anchor 0), with a read time recent enough to tell old
        # events from new ones.
        now_s = time.time()
        self.reread_follow_up: set[str] = {
            t
            for t in self.cfg.topics.values()
            if t not in self.replay_ids
            and self.anchors.get(t) == 0
            and (at := self.read_at.get(t)) is not None
            and 0 <= now_s - at < QUIET_EXPIRY_MAX_SECONDS
        }
        stub, close = self.pubsub_factory()
        self.readers = [
            ChannelReader(
                stub, self.sfdc, ct, topic, self.replay_ids.get(topic), out, self.counters, self.read_at.get(topic)
            )
            for ct, topic in self.cfg.topics.items()
        ]
        self.readers_by_topic = {r.topic: r for r in self.readers}
        try:
            for r in self.readers:
                r.start()
            reason = self._read_loop(out, read_end)
        finally:
            for r in self.readers:
                r.cancel()
            close()  # also ends a reader blocked in GetSchema
            join_until = min(time.monotonic() + 2, self.hard_deadline)
            for r in self.readers:
                r.join(timeout=max(join_until - time.monotonic(), 0))
        for r in self.readers:
            if r.replay_reset and self._is_rejected(r.topic, self.replay_ids.get(r.topic)):
                # Rejected and no other position read since: read everything retained next time, skipping none.
                self.anchors[r.topic] = 0
        self._log_rereads()
        if reason != "hard_deadline":  # once stopped, only the committed state is written again
            self._record_read_at()
        if any(r.resource_exhausted for r in self.readers):
            self.paused_until = time.time() + self.cfg.resource_exhausted_backoff_seconds
            if self.stopped and self.push_retry_at:
                # A push already failed and recorded its backoff: add the pause to that record.
                self._write_backoff()
            if self.summary["status"] == "ok":  # a push failure stays the reported status
                self.summary["status"] = "paused"
        self.summary["read"] = reason
        errors = {r.channel_type: r.error for r in self.readers if r.error}
        if errors and self.summary["status"] == "ok":
            self.summary["status"] = "read_error"
            self.summary["read_errors"] = errors

    def _record_read_at(self) -> None:
        """Record when each channel read to its end was subscribed.

        Only for a pass that handled everything it read: then every event after the position about to be
        saved was published after that subscription started. Saved with the positions only: a failed
        push keeps the committed time with the committed positions. A reader the handler stopped as read
        to its end ended without an error (a cancelled call ends quietly).

        A read that stopped before its end (budget, error, RESOURCE_EXHAUSTED) after receiving something
        in this pass, on any subscription, drops the time: the position may be inside a backlog of older
        events, and a kept time could later be refreshed by a read that receives nothing while the
        channel is still behind. One that received nothing keeps it unchanged (a busy channel can use up
        the budget before a quiet one is found drained).
        A read that receives nothing only refreshes a time younger than ``CONTINUOUS_READ_SECONDS``; any
        other time changes only on a read that proves its position (``ChannelReader.position_proven``).
        All channels that may be refreshed are refreshed together, once one is due: one write an hour.

        The time is never newer than the last event read on the channel in this pass, except as said for
        rejected positions below: events arrive in publish order, so every event after the position was
        published after it, whatever made the channel look drained. Only a keep-alive (sent at the head of
        the channel) as the last item, or nothing received, gives the subscription time. An undecodable
        last event, or events without a creation time, give the last known event time of the pass, or no
        time at all.

        Rejected positions: a read that receives only events it handled in an earlier pass (they come again
        in every run) is like one that ends with a keep-alive: it gives the subscription time. A re-read
        that ends at a rejected position gives the time of that event, unless the saved time is newer and
        the event at the latest rejected position was read again: then the saved time is kept.
        """
        eligible: list = []
        due = False
        for r in self.readers:
            if r.subscribed_at is None:
                continue
            if not r.caught_up:
                # received_any covers only the last subscription; the handler saw every item of the pass.
                if r.received_any or r.topic in self.last_was_keepalive:
                    self.read_at.pop(r.topic, None)
                continue
            at: float | None = r.subscribed_at
            saved = self.read_at.get(r.topic)
            at_rejected = self.at_rejected.get(r.topic, False)
            repeats_only = self.repeats_only.get(r.topic, False) and not r.undecodable_last
            if (
                r.topic in self.last_was_keepalive
                and (r.undecodable_last or not self.last_was_keepalive[r.topic])
                and not repeats_only
            ):
                event_at = self.last_event_at.get(r.topic)
                at = min(at, event_at) if event_at is not None else None
            if at is None:
                continue  # no usable time: keep what is saved
            if at_rejected and saved is not None and at < saved <= r.subscribed_at:
                # Only the latest: an older one may have no event left to deliver, and would never be passed.
                if list(self.rejected_positions[r.topic].values())[-1]["read_again"]:
                    continue  # read again up to where the channel was: the saved time still holds
            age = at - saved if saved is not None else None
            running = age is not None and 0 <= age < CONTINUOUS_READ_SECONDS
            if not running and not r.position_proven:
                continue  # keep the time from before a pause (or none) until the position is proven
            eligible.append((r.topic, at))
            due = due or age is None or not 0 <= age < READ_AT_REFRESH_SECONDS
        if due:
            for topic, at in eligible:
                self.read_at[topic] = at

    def _read_loop(self, out: queue.Queue, read_end: float) -> str:
        """Consume events until every reader has ended; return why reading stopped."""
        reason = "drained"
        while True:
            now = time.monotonic()
            if reason == "drained":
                if any(r.resource_exhausted for r in self.readers):
                    reason = "resource_exhausted"
                elif self.stopped:
                    reason = "stopped"
                elif now >= read_end:
                    reason = "budget"
                if reason != "drained":
                    for r in self.readers:
                        r.cancel()
            if now >= self.hard_deadline - PUSH_RESERVE_SECONDS / 2:
                log.warning("readers did not stop in time; leaving the rest for the next invocation")
                return "hard_deadline"
            try:
                item = out.get(timeout=0.1)
            except queue.Empty:
                item = None
            if item is not None:
                if not self.stopped:
                    self._consume(item)
                continue
            now = time.monotonic()
            for r in self.readers:
                if (
                    r.is_alive()
                    and not r.cancelled
                    and r.drained(now, self.cfg.quiet_seconds, self.cfg.first_event_wait_seconds)
                ):
                    r.cancel_drained()
            if all(not r.is_alive() for r in self.readers) and out.empty():
                return reason

    # --- push -------------------------------------------------------------------------------------

    def _flush(self) -> None:
        """Push pending runs in batches; save the checkpoint after each accepted batch."""
        while self.pending and not self.stopped:
            batch = self.pending[:BATCH_LIMIT]
            if not self._push(batch):
                return
            del self.pending[: len(batch)]
            # The checkpoint may only cover events whose runs are all accepted (or skipped). Batches
            # are flushed as soon as they fill, so this is after every batch. The save clears the
            # stall signals if a push was accepted (see _state_to_save).
            if not self.pending:
                self._save()

    def _push(self, batch: list[dict]) -> bool:
        """Push one batch; True once every run in it is accepted or skipped as invalid.

        False (and ``stopped``) if it must be retried by a later invocation. When Monte Carlo answers
        400 naming some runs of the batch (``rejected_runs``), those runs are recorded as skipped in
        the checkpoint, then logged, and the rest is pushed again. Any other failure is retried on the
        push backoff, and so is a skip that cannot be recorded: the checkpoint stays where it is.
        """
        rejection: PushError | None = None
        for round_ in range(MAX_SKIP_ROUNDS + 1):
            remaining = self.hard_deadline - time.monotonic()
            if remaining < MIN_PUSH_SECONDS:
                self.counters.inc("errors", "deadline")
                self.stopped = True
                if rejection is not None:
                    # Cut short after a rejection: wait out the backoff like after any failed push.
                    log.warning(
                        "out of time after skipping invalid runs; the rest is pushed after the push backoff",
                        extra={"pending_runs": len(self.pending)},
                    )
                    self._record_push_failure()
                    return False
                log.warning(
                    "out of time; unpushed runs are re-sent next invocation", extra={"pending_runs": len(self.pending)}
                )
                return False
            self.counters.inc("rest_calls", "mc_push")
            try:
                self.pusher.push_batch(batch, timeout=min(PUSH_TIMEOUT_SECONDS, remaining))
            except PushError as e:
                named = rejected_runs(e.details, len(batch)) if e.status == 400 and round_ < MAX_SKIP_ROUNDS else None
                if named is not None and self._over_skip_limit(len(named)):
                    named = None
                if named is None or not self._skip(batch, named, e):
                    self._push_failed(e, batch)
                    return False
                rejection = e
                batch = [r for i, r in enumerate(batch) if i not in named]
                if not batch:
                    # Every run was skipped: nothing was accepted, so other stalled channels stay stalled.
                    return True
                continue
            self.counters.inc("runs", "pushed", len(batch))
            self.accepted = True
            return True
        raise AssertionError("unreachable: the last round never skips")

    def _over_skip_limit(self, more: int) -> bool:
        """True (logged, counted) if skipping ``more`` runs would pass ``SKIP_LIMIT`` within the window."""
        cutoff = time.time() - SKIP_LIMIT_WINDOW_SECONDS
        recent = sum(1 for v in self.skipped_runs.values() if (ts := _ts(v)) is not None and ts >= cutoff)
        if recent + more <= SKIP_LIMIT:
            return False
        self.counters.inc("errors", "skip_limit")
        log.error(
            "Monte Carlo named invalid runs, but too many were skipped recently; retrying them instead",
            extra={"runs_named": more, "skipped_in_window": recent, "skip_limit": SKIP_LIMIT},
        )
        return True

    def _skip(self, batch: list[dict], named: dict[int, list[str]], e: PushError) -> bool:
        """Record the named runs as skipped in the checkpoint, then count and log them.

        Written on top of the last committed state (positions not advanced), so a crash or a later
        failure re-reads the same events and drops the same runs by content. False if the write
        failed: nothing is skipped and the batch is retried on the backoff.
        """
        now = _iso(time.time())
        skipped = {**self.skipped_runs, **{run_key(batch[i]): now for i in named}}
        if len(skipped) > MAX_SKIPPED_RUNS:  # the oldest go first; a re-read can only rebuild recent ones
            skipped = dict(sorted(skipped.items(), key=lambda kv: kv[1])[-MAX_SKIPPED_RUNS:])
        state = {**self.committed, "skipped_runs": skipped}
        try:
            self.store.write(CHECKPOINT, {**state, "updated_at": _iso(time.time())})
        except Exception:
            self.counters.inc("errors", "checkpoint_save")
            log.exception("could not record the invalid runs to skip; the batch is retried after the backoff")
            return False
        self.skipped_runs = skipped
        self.last_saved = self.committed = _copy(state)
        for i, errors in sorted(named.items()):
            run = batch[i]
            self.counters.inc("runs", "skipped_invalid")
            log.error(
                "Monte Carlo rejected a run as invalid; skipped it",
                extra={
                    "http_status": e.status,
                    "job_source_id": run.get("job_source_id"),
                    "run_source_id": run.get("run_source_id"),
                    "run_status": run.get("status"),
                    "event_time": run.get("event_time"),
                    "rejected_fields": errors,
                },
            )
        return True

    def _record_push_failure(self) -> None:
        """Stop, keep the stall signals and write the push backoff for a batch not fully pushed."""
        self.stopped = True
        self.summary["status"] = "push_failed"
        self.oldest_unpushed_at = self._oldest_unpushed()
        # An accepted push is always saved before another push (a batch empties the pending runs), so
        # the stall here is the saved one: an accepted push already cleared it.
        stalled = dict(self.stalled_topics)
        # Channels that delivered events since the last save; one moved only by keep-alives built no
        # run. Their last event is re-delivered by a re-read from the committed position.
        for topic, rid in self.unsaved_events.items():
            # The failed runs are at or before this event. Earlier failed positions not read through in
            # this pass may still lie ahead, so they stay too.
            earlier = stalled.get(topic, [])
            if earlier is None:
                continue  # not known: stays unknown until an accepted push
            positions = [rid] + [p for p in earlier if p != rid and p not in self.passed.get(topic, ())]
            stalled[topic] = positions if len(positions) <= MAX_STALL_POSITIONS else None
        self.stalled_topics = stalled
        self._save_push_backoff()

    def _push_failed(self, e: PushError, batch: list[dict]) -> None:
        if e.status == 429:
            self.counters.inc("throttled", "mc_push_429")
        elif e.status in INVALID_PUSH_STATUSES:
            self.counters.inc("errors", "push_invalid")
        else:
            self.counters.inc("errors", "push")
        if e.status in (401, 403):
            self.summary["push_auth_failed"] = True
        self._record_push_failure()
        if e.status in INVALID_PUSH_STATUSES:
            log.error(
                "Monte Carlo rejected the batch as invalid; pushing is stalled until the run or the request is fixed",
                extra={
                    "http_status": e.status,
                    "batch_size": len(batch),
                    "first_run_source_id": batch[0].get("run_source_id") if batch else None,
                    "last_run_source_id": batch[-1].get("run_source_id") if batch else None,
                    "push_failures": self.push_failures,
                    "response_excerpt": e.body,
                },
            )
        else:
            log.error(
                "push failed; checkpoint not advanced",
                extra={"http_status": e.status, "push_failures": self.push_failures, "details": str(e)[:300]},
            )
