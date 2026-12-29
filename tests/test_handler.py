"""End-to-end behaviour of one invocation against fake S3, Salesforce, Pub/Sub and Monte Carlo."""

import base64
import json
import logging
import threading
import time
from types import SimpleNamespace

import grpc
import pytest

from app import handler as handler_module
from app.config import TOPICS
from app.handler import _iso
from app.logs import JsonFormatter
from app.pubsub import QUIET_EXPIRY_MAX_SECONDS
from tests.fakes import ORG_ID, PUBSUB_AUTH_ERROR, RpcError, World, rid_bytes

T0 = (int(time.time()) - 3600) * 1000  # ms, recent: open runs older than 7 days are pruned
DS_UUID, DS_ID = "fake-stream-uuid-1", "1dsFAKE00000000001"
SI_NAME, SI_ID = "fake_search_index", "18lFAKE00000000001"
DG_NAME, DG_ID = "fake_data_graph", "0g7FAKE00000000001"
JOBS = {"data_stream": {DS_UUID: DS_ID}, "data_graph": {DG_NAME: DG_ID}, "search_index": {SI_NAME: SI_ID}}


def seed(world: World, jobs: dict | None = None, index_age_s: float = 0, **checkpoint) -> None:
    """A checkpoint positioned before every event, and a job index loaded ``index_age_s`` ago."""
    zero = base64.b64encode(rid_bytes(0)).decode()
    world.s3.put_json(
        "checkpoint.json",
        {
            "version": 1,
            "org_id": ORG_ID,
            "replay_ids": {t: zero for t in TOPICS.values()},
            "open_runs": {},
            "held_events": [],
            "paused_until": None,
            **checkpoint,
        },
    )
    loaded = _iso(time.time() - index_age_s)
    world.s3.put_json(
        "job_index.json",
        {
            "version": 1,
            "org_id": ORG_ID,
            "loaded_at": loaded,
            "attempted_at": loaded,
            "refreshed_at": dict.fromkeys(TOPICS, loaded),
            "jobs": jobs if jobs is not None else JOBS,
        },
    )


def ds_event(n: int, status: str = "SUCCESS", uuid: str = DS_UUID) -> dict:
    return {
        "DatastreamId": uuid,
        "LastRunStatus": status,
        "StartExecutionTime": T0 + n * 1000,
        "EventCreationDate": T0 + n * 1000 + 500,
        "StatusReason": "FAKE_REASON" if status == "FAILURE" else None,
    }


def replay_of(world: World, channel: str) -> int | None:
    value = world.checkpoint()["replay_ids"].get(TOPICS[channel])
    return int.from_bytes(base64.b64decode(value), "big") if value else None


# --- the basic pass -------------------------------------------------------------------------------


def test_events_become_runs_and_the_checkpoint_advances():
    w = World(jobs=JOBS)
    seed(w)
    rid = w.org.publish("data_stream", ds_event(1, "FAILURE"))
    summary = w.invoke()
    assert summary["status"] == "ok"
    assert summary["runs_pushed"] == 1
    run = w.pusher.runs[0]
    assert run["job_source_id"] == DS_ID
    assert run["run_source_id"] == f"{DS_ID}:{T0 + 1000}"
    assert run["status"] == "failed" and run["error"] == {"message": "FAKE_REASON"}
    assert replay_of(w, "data_stream") == rid
    assert w.closed == 1  # the gRPC channel is closed every invocation

    # Next minute: nothing new, nothing pushed, no Salesforce REST call (index fresh, token proven).
    w.invoke()
    assert len(w.pusher.runs) == 1
    assert w.sfdc.calls == []


def test_without_checkpoint_reads_from_earliest_but_replays_no_history():
    w = World(jobs=JOBS)
    w.org.publish("data_stream", ds_event(1), created_ms=int((time.time() - 3600) * 1000))
    w.invoke()
    assert w.pusher.runs == []  # history before the first run only moves the position
    assert {preset for _, _, preset in w.org.subscribes} == {1}  # EARLIEST, never LATEST (0)
    assert w.checkpoint()["org_id"] == ORG_ID


def test_resent_event_gives_the_same_run_source_id():
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.invoke()
    first = w.pusher.runs[0]["run_source_id"]
    seed(w)  # rewind the checkpoint: Salesforce delivers the same event again
    w.invoke()
    assert [r["run_source_id"] for r in w.pusher.runs] == [first, first]


def test_crash_between_push_and_checkpoint_resends_without_duplicating_keys():
    """A Search Index run opened in one invocation and closed in the next; the checkpoint save after
    the closing push fails. The re-sent run must carry the same key, not a new one."""
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish(
        "search_index",
        {"ApiName": SI_NAME, "RuntimeStatus": "IN_PROGRESS", "IndexRefreshedOn": T0, "EventCreationDate": T0 + 10},
    )
    w.invoke()
    opened = w.pusher.runs[-1]
    assert opened["status"] == "in_progress" and opened["run_source_id"] == f"{SI_ID}:{T0}"

    # The completion event carries a later IndexRefreshedOn; the run keeps the opening start.
    w.org.publish(
        "search_index",
        {
            "ApiName": SI_NAME,
            "RuntimeStatus": "READY",
            "IndexRefreshedOn": T0 + 90_000,
            "EventCreationDate": T0 + 90_010,
        },
    )
    w.s3.fail_put_keys.add("state/checkpoint.json")
    summary = w.invoke()
    assert summary["status"] == "incomplete"
    closed = w.pusher.runs[-1]
    assert closed["status"] == "success" and closed["run_source_id"] == opened["run_source_id"]

    w.s3.fail_put_keys.clear()
    w.invoke()
    resent = w.pusher.runs[-1]
    assert resent == closed
    assert {r["run_source_id"] for r in w.pusher.runs} == {opened["run_source_id"]}
    assert w.checkpoint()["open_runs"] == {}


def _expire_push_backoff(w: World) -> None:
    cp = w.checkpoint()
    cp["push_retry_at"] = _iso(time.time() - 1)
    w.s3.put_json("checkpoint.json", cp)


def test_push_failure_does_not_advance_the_checkpoint_and_backs_off():
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on = {1}
    summary = w.invoke()
    assert summary["status"] == "push_failed"
    cp = w.checkpoint()
    assert replay_of(w, "data_stream") == 0
    assert cp["push_failures"] == 1
    assert 50 < handler_module._ts(cp["push_retry_at"]) - time.time() <= 60

    # During the backoff nothing is read again from Salesforce.
    w.org.subscribes.clear()
    assert w.invoke()["status"] == "push_backoff"
    assert w.org.subscribes == [] and w.pusher.calls == 1

    _expire_push_backoff(w)
    w.invoke()
    assert len(w.pusher.runs) == 1 and replay_of(w, "data_stream") == 1
    assert w.checkpoint()["push_failures"] == 0 and w.checkpoint()["push_retry_at"] is None


def test_push_backoff_doubles_and_is_capped():
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on = set(range(1, 20))
    delays = []
    for _ in range(6):
        w.invoke()
        cp = w.checkpoint()
        delays.append(round(handler_module._ts(cp["push_retry_at"]) - time.time(), -1))
        _expire_push_backoff(w)
    assert delays == [60, 120, 240, 480, 900, 900]
    assert replay_of(w, "data_stream") == 0


REQUEST_LEVEL_REJECTIONS = [
    (413, None),  # over the size limit: retried, never split or skipped
    (422, {"events": [{"2": [{"status": ["unallowed value fake"]}]}]}),  # only a 400 names runs
    (400, None),
    (400, "Request body must be an object"),
    (400, {"resource": [{"uuid": ["required field"]}]}),
    (400, {"events": ["max length is 100", {"2": [{"status": ["unallowed value fake"]}]}]}),
    (400, {"events": [{"2": [{"status": ["x"]}]}], "resource": [{"resource_type": ["unallowed value zzz"]}]}),
    (400, {"events": [{"9": [{"status": ["x"]}]}]}),  # index outside the batch
    (400, {"events": [{"two": [{"status": ["x"]}]}]}),
    # A message about the shape of what is sent, on every run or on one: never a value of that run.
    (400, {"events": [{str(i): [{"event_time": ["null value not allowed"]}] for i in range(4)}]}),
    (400, {"events": [{str(i): [{"event_time": ["must be of string type"]}] for i in range(4)}]}),
    (400, {"events": [{"2": [{"foo": ["unknown field"]}]}]}),
    (400, {"events": [{"1": [{"status": ["unallowed value x"]}], "2": [{"bar": ["required field"]}]}]}),
    (400, {"events": [{"2": None}]}),  # malformed
]


@pytest.mark.parametrize("status, details", REQUEST_LEVEL_REJECTIONS)
def test_request_level_rejection_is_retried_on_the_backoff_and_never_skipped(status, details, caplog):
    """It stalls pushing (nothing skipped) and says so loudly until the run or request is fixed."""
    w = World(jobs=JOBS)
    seed(w)
    for i in range(4):
        w.org.publish("data_stream", ds_event(i, "FAILURE" if i == 2 else "SUCCESS"))
    w.pusher.reject_if = lambda run: run["status"] == "failed"
    w.pusher.reject_status, w.pusher.reject_details = status, details
    with caplog.at_level(logging.ERROR):
        for n in range(1, 7):
            summary = w.invoke()
            assert summary["status"] == "push_failed" and summary["push_failures"] == n
            assert summary["oldest_unpushed_age_s"] >= 3000  # the events are about an hour old
            cp = w.checkpoint()
            assert replay_of(w, "data_stream") == 0 and cp["push_failures"] == n
            assert cp["oldest_unpushed_at"] == _iso(T0 / 1000 + 0.5)  # the first run's event time
            _expire_push_backoff(w)
    assert w.pusher.runs == []
    stalls = [r for r in caplog.records if "rejected the batch as invalid" in r.getMessage()]
    assert len(stalls) == 6 and all(r.levelname == "ERROR" for r in stalls)
    assert not [r for r in caplog.records if "skipped it" in r.getMessage()]
    assert "skipped_runs" not in w.checkpoint() or w.checkpoint()["skipped_runs"] == {}
    assert w.pusher.calls == 6  # one request per invocation
    r = stalls[-1]
    assert (r.http_status, r.batch_size, r.first_run_source_id, r.last_run_source_id, r.push_failures) == (
        status,
        4,
        f"{DS_ID}:{T0}",
        f"{DS_ID}:{T0 + 3000}",
        6,
    )
    assert r.response_excerpt == '{"error": "invalid run"}'

    w.pusher.reject_if = None  # fixed on the Monte Carlo side
    summary = w.invoke()
    assert summary["status"] == "ok" and summary["push_failures"] == 0 and summary["oldest_unpushed_age_s"] is None
    assert len(w.pusher.runs) == 4 and replay_of(w, "data_stream") == 4
    assert w.checkpoint()["oldest_unpushed_at"] is None


# --- runs Monte Carlo names as invalid ----------------------------------------------------------------


def _bad(run: dict) -> bool:
    return run["status"] == "failed"


def test_runs_named_in_a_400_are_skipped_and_the_rest_pushed(caplog):
    w = World(jobs=JOBS)
    seed(w)
    for i in range(4):
        w.org.publish("data_stream", ds_event(i, "FAILURE" if i in (1, 3) else "SUCCESS"))
    w.pusher.invalid_if = _bad
    with caplog.at_level(logging.INFO):
        summary = w.invoke()
    assert summary["status"] == "ok" and summary["push_failures"] == 0 and summary["oldest_unpushed_age_s"] is None
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0}", f"{DS_ID}:{T0 + 2000}"]
    assert w.pusher.calls == 2  # one rejection, one accepted push: no bisection, no run-by-run pass
    assert replay_of(w, "data_stream") == 4
    cp = w.checkpoint()
    assert cp["push_failures"] == 0 and len(cp["skipped_runs"]) == 2
    skips = [r for r in caplog.records if r.getMessage() == "Monte Carlo rejected a run as invalid; skipped it"]
    assert [(r.levelname, r.run_source_id, r.rejected_fields) for r in skips] == [
        ("ERROR", f"{DS_ID}:{T0 + 1000}", ["status: unallowed value fake"]),
        ("ERROR", f"{DS_ID}:{T0 + 3000}", ["status: unallowed value fake"]),
    ]
    assert skips[0].job_source_id == DS_ID and skips[0].http_status == 400
    counters = _summary_line(caplog)["counters"]
    assert counters["runs"]["skipped_invalid"] == 2 and counters["runs"]["pushed"] == 2
    assert "push_invalid" not in counters["errors"]


def test_a_skip_is_saved_before_it_is_counted_or_logged(caplog):
    """A skip that cannot be recorded is not a skip: the batch is retried on the backoff, loudly."""
    w = World(jobs=JOBS)
    seed(w)
    for i in range(3):
        w.org.publish("data_stream", ds_event(i, "FAILURE" if i == 1 else "SUCCESS"))
    w.pusher.invalid_if = _bad
    w.s3.fail_put_keys.add("state/checkpoint.json")
    with caplog.at_level(logging.INFO):
        summary = w.invoke()
    assert summary["status"] == "push_failed" and w.pusher.calls == 1
    assert not [r for r in caplog.records if "skipped it" in r.getMessage()]
    assert [r for r in caplog.records if "could not record the invalid runs to skip" in r.getMessage()]
    counters = _summary_line(caplog)["counters"]
    assert "skipped_invalid" not in counters["runs"] and counters["errors"]["checkpoint_save"] >= 1
    assert counters["errors"]["push_invalid"] == 1
    w.s3.fail_put_keys.clear()
    assert w.checkpoint().get("skipped_runs") is None and replay_of(w, "data_stream") == 0


def test_a_skipped_run_is_not_sent_again_when_the_events_are_re_read():
    """The rest of the batch fails after the skip; the re-read rebuilds the batches in another order."""
    w = World(jobs=JOBS)
    seed(w)
    for i in range(3):
        w.org.publish("data_stream", ds_event(i, "FAILURE" if i == 1 else "SUCCESS"))
    w.pusher.invalid_if = _bad
    w.pusher.fail_on, w.pusher.status = {2}, 503  # the push after the skip fails
    assert w.invoke()["status"] == "push_failed"
    cp = w.checkpoint()
    assert len(cp["skipped_runs"]) == 1 and cp["push_failures"] == 1 and replay_of(w, "data_stream") == 0
    _expire_push_backoff(w)
    # Another channel's run now comes first, and its push commits a checkpoint before the stream's.
    w.org.publish(
        "search_index",
        {"ApiName": SI_NAME, "RuntimeStatus": "READY", "IndexRefreshedOn": T0, "EventCreationDate": T0 + 10},
    )
    summary = w.invoke()
    assert summary["status"] == "ok"
    assert len(w.pusher.rejected) == 1  # the skipped run was never sent again
    assert sorted(r["run_source_id"] for r in w.pusher.runs) == sorted(
        [f"{DS_ID}:{T0}", f"{DS_ID}:{T0 + 2000}", f"{SI_ID}:{T0}"]
    )
    assert replay_of(w, "data_stream") == 3


def test_a_rebuilt_run_with_other_content_is_not_taken_as_skipped():
    """Skips are keyed by the run's whole content, not its run_source_id or batch position."""
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(0))
    w.org.publish("data_stream", ds_event(1, "FAILURE"))
    w.pusher.invalid_if = _bad
    w.invoke()
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0}"]
    # Same run id, now valid (another status): pushed. Same content again (a duplicate event): skipped.
    w.pusher.invalid_if = None
    seed(w, skipped_runs=w.checkpoint()["skipped_runs"])  # rewind: both events are re-read
    w.org.publish("data_stream", ds_event(1, "SUCCESS"))
    w.invoke()
    assert [(r["run_source_id"], r["status"]) for r in w.pusher.runs[1:]] == [
        (f"{DS_ID}:{T0}", "success"),
        (f"{DS_ID}:{T0 + 1000}", "success"),
    ]


def test_duplicate_runs_in_one_batch_are_all_skipped():
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(0))
    w.org.publish("data_stream", ds_event(1, "FAILURE"))
    w.org.publish("data_stream", ds_event(1, "FAILURE"))  # published twice
    w.pusher.invalid_if = _bad
    w.invoke()
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0}"]
    assert len(w.checkpoint()["skipped_runs"]) == 1  # one content, named twice


def test_a_batch_of_only_invalid_runs_is_skipped_when_every_error_is_about_values():
    """No valid run needs to join it: a lone invalid run, or 100 in a row, would otherwise stall forever."""
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1, "FAILURE"))
    w.pusher.invalid_if = _bad
    summary = w.invoke()
    assert summary["status"] == "ok" and summary["push_failures"] == 0
    assert w.pusher.calls == 1 and w.pusher.runs == []
    assert len(w.checkpoint()["skipped_runs"]) == 1 and replay_of(w, "data_stream") == 1


def test_skipping_every_run_of_a_batch_is_not_an_accepted_push():
    """Only the skipped runs' channel is resolved; another stalled channel not read yet stays stalled."""
    w = World(jobs=JOBS)
    seed(w)
    si_topic = TOPICS["search_index"]
    w.org.publish("data_stream", ds_event(1, "FAILURE"))
    si_rid = w.org.publish(
        "search_index",
        {"ApiName": SI_NAME, "RuntimeStatus": "READY", "IndexRefreshedOn": T0, "EventCreationDate": T0 + 10},
    )
    w.pusher.fail_on, w.pusher.status = {1}, 503
    w.invoke()
    _expire_push_backoff(w)
    w.pusher.invalid_if = _bad
    w.org.first_delay[si_topic] = 1.0  # not read this time
    w.cfg.first_event_wait_seconds = 0.3
    summary = w.invoke()
    assert w.pusher.runs == [] and len(w.checkpoint()["skipped_runs"]) == 1 and replay_of(w, "data_stream") == 1
    assert summary["push_failures"] == 1 and summary["oldest_unpushed_age_s"] >= 3000
    cp = w.checkpoint()
    assert cp["push_failures"] == 1 and cp["oldest_unpushed_at"] is not None
    assert cp["stalled_topics"] == {si_topic: [b64(si_rid)]}


def test_a_channel_moved_only_by_keep_alives_is_not_stalled():
    """It delivered no event, so no failed run came from it: it must not need reading through."""
    w = World(jobs=JOBS)
    seed(w)
    si_topic = TOPICS["search_index"]
    w.org.keepalive.add(si_topic)
    w.org.keepalive_id[si_topic] = 50  # the channel's head is past its saved position
    _fail_one_push(w)  # asserts only the stream is stalled


def test_out_of_time_after_a_skip_writes_the_push_backoff(monkeypatch):
    """Cut short after a rejection: wait out the backoff instead of retrying every minute."""
    w = World(jobs=JOBS)
    seed(w)
    for i in range(3):
        w.org.publish("data_stream", ds_event(i, "FAILURE" if i == 1 else "SUCCESS"))
    w.pusher.invalid_if = _bad
    real_skip = handler_module._Invocation._skip

    def skip_then_run_out_of_time(self, *args):
        ok = real_skip(self, *args)
        self.hard_deadline = time.monotonic()
        return ok

    monkeypatch.setattr(handler_module._Invocation, "_skip", skip_then_run_out_of_time)
    summary = w.invoke()
    assert summary["status"] == "push_failed" and w.pusher.calls == 1
    cp = w.checkpoint()
    assert len(cp["skipped_runs"]) == 1 and cp["push_failures"] == 1 and cp["push_retry_at"] is not None
    assert cp["stalled_topics"] == {TOPICS["data_stream"]: [base64.b64encode(rid_bytes(3)).decode()]}
    assert replay_of(w, "data_stream") == 0
    monkeypatch.undo()
    w.org.subscribes.clear()
    assert w.invoke()["status"] == "push_backoff" and w.org.subscribes == []
    _expire_push_backoff(w)
    summary = w.invoke()
    assert summary["status"] == "ok" and summary["push_failures"] == 0
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0}", f"{DS_ID}:{T0 + 2000}"]
    assert len(w.pusher.rejected) == 1


def test_a_gateway_that_keeps_naming_new_runs_is_cut_off_after_a_few_rounds():
    w = World(jobs=JOBS)
    seed(w)
    for i in range(8):
        w.org.publish("data_stream", ds_event(i))
    named = iter(range(1, 100))
    w.pusher.invalid_if = None
    real_push = w.pusher.push_batch

    def name_one_more(runs, timeout):
        if len(runs) > 2:  # names one different run per request
            w.pusher.calls += 1
            i = next(named) % len(runs)
            raise handler_module.PushError("x", 400, None, {"events": [{str(i): [{"status": ["unallowed value x"]}]}]})
        return real_push(runs, timeout)

    w.pusher.push_batch = name_one_more
    summary = w.invoke()
    assert summary["status"] == "push_failed"
    assert w.pusher.calls == handler_module.MAX_SKIP_ROUNDS + 1
    assert len(w.checkpoint()["skipped_runs"]) == handler_module.MAX_SKIP_ROUNDS


def test_skipped_runs_are_forgotten_after_the_retention_window():
    w = World(jobs=JOBS)
    old = _iso(time.time() - handler_module.SKIPPED_RUN_MAX_AGE_SECONDS - 60)
    recent = _iso(time.time() - 60)
    seed(w, skipped_runs={"a" * 32: old, "b" * 32: recent})
    w.org.publish("data_stream", ds_event(1))
    w.invoke()
    assert w.checkpoint()["skipped_runs"] == {"b" * 32: recent}


@pytest.mark.parametrize(
    "details, expected",
    [
        ({"events": [{"1": [{"status": ["unallowed value RUNNING"]}]}]}, {1: ["status: unallowed value RUNNING"]}),
        (
            {"events": [{"0": [{"error": [{"message": ["max length is 4096"]}], "trigger": ["unallowed value X"]}]}]},
            {0: ["error.message: max length is 4096", "trigger: unallowed value X"]},
        ),
        (
            {"events": [{"1": [{"status": ["unallowed value " + "x" * 500]}]}]},
            {1: ["status: unallowed value " + "x" * 184]},
        ),
    ],
)
def test_rejected_runs_reads_the_gateway_errors(details, expected):
    assert handler_module.rejected_runs(details, 4) == expected


@pytest.mark.parametrize(
    "details",
    [
        {"events": [{"1": None}]},
        {"events": [{"1": []}]},
        {"events": [{"1": 5}]},
        {"events": [{"1": [""]}]},
        {"events": [{"1": [{}]}]},
        {"events": [{"1": [{"status": []}]}]},
        {"events": [{"1": [{"status": "unallowed value x"}]}]},  # not a list
        {"events": [{"1": [{"status": [5]}]}]},
        {"events": [{}, {"1": [{"status": ["unallowed value x"]}]}]},  # an empty entry
        {"events": [{"01": [{"status": ["unallowed value x"]}]}]},
        {"events": [{"1": [{"status": ["unallowed value x"]}]}, {"1": [{"status": ["unallowed value y"]}]}]},
        {"events": [{"\u0661": [{"status": ["unallowed value x"]}]}]},  # a non-ASCII digit
        {"events": [{"-1": [{"status": ["unallowed value x"]}]}]},
        {"events": [{"1" * 5000: [{"status": ["unallowed value x"]}]}]},  # past Python's int-string limit
        {"events": [{"1000": [{"status": ["unallowed value x"]}]}]},
        {"events": [{"4": [{"status": ["unallowed value x"]}]}]},  # the batch size: one past the last run
        {"events": [{"1": [{"status": ["min length is \u0665"]}]}]},  # a non-ASCII digit
        {"events": [{"2": [{"status": ["unallowed value x"]}]}], "resource": [{"uuid": ["unallowed value y"]}]},
        {"events": [{"1": [{"status": ["max length is 5 and more"]}]}]},
        {"events": [{"1": [{"status": ["max length is abc"]}]}]},
        {"events": [{"1": [{"status": ["max length is \u0665"]}]}]},  # a non-ASCII digit
        {"events": [{"1": [{"status": ["min length is "]}]}]},
        {"events": [{"1": ["must be of dict type"]}]},
        {"events": [{"1": [{"status": ["unallowed value x"], "foo": ["unknown field"]}]}]},
        {"events": [{"1": [{"error": [{"message": ["required field"]}]}]}]},
        {"events": [{"1": [{"event_time": ["empty values not allowed"]}]}]},
        {
            "events": [
                {
                    "1": [
                        {
                            "a": [
                                {
                                    "b": [
                                        {
                                            "c": [
                                                {
                                                    "d": [
                                                        {
                                                            "e": [
                                                                {
                                                                    "f": [
                                                                        {
                                                                            "g": [
                                                                                {
                                                                                    "h": [
                                                                                        {
                                                                                            "i": [
                                                                                                {
                                                                                                    "j": [
                                                                                                        "max length is 1"
                                                                                                    ]
                                                                                                }
                                                                                            ]
                                                                                        }
                                                                                    ]
                                                                                }
                                                                            ]
                                                                        }
                                                                    ]
                                                                }
                                                            ]
                                                        }
                                                    ]
                                                }
                                            ]
                                        }
                                    ]
                                }
                            ]
                        }
                    ]
                }
            ]
        },
    ],
)
def test_rejected_runs_refuses_anything_but_well_formed_value_errors(details):
    assert handler_module.rejected_runs(details, 4) is None


def test_rejected_runs_cuts_what_it_logs():
    field = "f" * 500
    details = {"events": [{"1": [{field: ["unallowed value x"]}, *({f"x{i}": ["min value is 1"]} for i in range(12))]}]}
    errors = handler_module.rejected_runs(details, 4)[1]
    assert len(errors) == handler_module.MAX_FIELD_ERRORS
    assert errors[0] == "f" * handler_module.FIELD_ERROR_CHARS + ": unallowed value x"


def test_rejected_runs_accepts_every_value_error_message():
    details = {
        "events": [
            {
                "0": [{"status": ["unallowed value RUNNING"]}],
                "1": [{"error": [{"message": ["max length is 4096"]}]}],
                "2": [{"job_source_id": ["min length is 1"]}],
                "3": [{"attempt_number": ["min value is 1"]}, {"x": ["max value is 9"]}],
            }
        ]
    }
    assert set(handler_module.rejected_runs(details, 4)) == {0, 1, 2, 3}  # every run: still skipped


def test_skipping_stops_past_the_limit_and_pushing_stalls(monkeypatch, caplog):
    monkeypatch.setattr(handler_module, "SKIP_LIMIT", 2)
    w = World(jobs=JOBS)
    old = _iso(time.time() - handler_module.SKIP_LIMIT_WINDOW_SECONDS - 60)
    recent = _iso(time.time() - 60)
    seed(w, skipped_runs={"a" * 32: recent, "b" * 32: old, "c" * 32: old})  # one within the window
    for i in range(4):
        w.org.publish("data_stream", ds_event(i, "FAILURE" if i in (1, 3) else "SUCCESS"))
    w.pusher.invalid_if = _bad
    with caplog.at_level(logging.INFO):
        summary = w.invoke()
    assert summary["status"] == "push_failed" and summary["push_failures"] == 1
    assert summary["oldest_unpushed_age_s"] >= 3000  # the push-stalled alarm's signal
    assert w.pusher.calls == 1 and w.pusher.runs == [] and replay_of(w, "data_stream") == 0
    assert len(w.checkpoint()["skipped_runs"]) == 3  # nothing added
    counters = _summary_line(caplog)["counters"]
    assert counters["errors"]["skip_limit"] == 1 and "skipped_invalid" not in counters["runs"]
    assert [r for r in caplog.records if "too many were skipped recently" in r.getMessage()]

    # Within the limit (the recent skip left the window): skipped.
    cp = w.checkpoint()
    cp["skipped_runs"] = {"a" * 32: old}
    w.s3.put_json("checkpoint.json", cp)
    _expire_push_backoff(w)
    summary = w.invoke()
    assert summary["status"] == "ok" and len(w.pusher.runs) == 2 and replay_of(w, "data_stream") == 4


def test_a_rejection_naming_more_runs_than_the_limit_is_never_skipped(monkeypatch):
    monkeypatch.setattr(handler_module, "SKIP_LIMIT", 2)
    w = World(jobs=JOBS)
    seed(w)  # no earlier skips
    for i in range(4):
        w.org.publish("data_stream", ds_event(i, "FAILURE" if i else "SUCCESS"))
    w.pusher.invalid_if = _bad
    for _ in range(2):
        summary = w.invoke()
        assert summary["status"] == "push_failed" and w.pusher.runs == []
        assert w.checkpoint().get("skipped_runs") == {}
        _expire_push_backoff(w)
    assert w.checkpoint()["push_failures"] == 2


def test_an_unknown_stalled_channel_stays_unknown_on_a_later_failure():
    w = World(jobs=JOBS)
    seed(
        w,
        push_failures=1,
        push_retry_at=_iso(time.time() - 1),
        oldest_unpushed_at=_iso(T0 / 1000),
        stalled_topics={DS_TOPIC: None},
    )
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on, w.pusher.status = {1}, 503
    w.invoke()
    assert w.checkpoint()["stalled_topics"] == {DS_TOPIC: None}


def test_a_save_ends_the_events_a_later_failure_is_blamed_on(monkeypatch):
    """Stream runs accepted and saved, then an index run fails: only the index channel is stalled."""
    monkeypatch.setattr(handler_module, "BATCH_LIMIT", 2)
    w = World(jobs=JOBS)
    seed(w)
    si_topic = TOPICS["search_index"]
    w.org.publish("data_stream", ds_event(1))
    w.org.publish("data_stream", ds_event(2))
    si_rid = w.org.publish(
        "search_index",
        {"ApiName": SI_NAME, "RuntimeStatus": "READY", "IndexRefreshedOn": T0, "EventCreationDate": T0 + 10},
    )
    w.org.first_delay[si_topic] = 0.5  # after the stream's batch was pushed and saved
    w.cfg.first_event_wait_seconds = 2.0
    w.pusher.fail_on, w.pusher.status = {2}, 503
    assert w.invoke()["status"] == "push_failed"
    assert replay_of(w, "data_stream") == 2
    assert w.checkpoint()["stalled_topics"] == {si_topic: [b64(si_rid)]}


def test_too_many_failed_positions_make_the_channel_unknown(monkeypatch):
    monkeypatch.setattr(handler_module, "MAX_STALL_POSITIONS", 1)
    w = World(jobs=JOBS)
    seed(
        w,
        push_failures=1,
        push_retry_at=_iso(time.time() - 1),
        oldest_unpushed_at=_iso(T0 / 1000),
        stalled_topics={DS_TOPIC: [b64(99)]},  # not read through by the next pass
    )
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on, w.pusher.status = {1}, 503
    w.invoke()
    assert w.checkpoint()["stalled_topics"] == {DS_TOPIC: None}


def test_skipped_runs_keep_the_newest_past_the_cap(monkeypatch):
    monkeypatch.setattr(handler_module, "MAX_SKIPPED_RUNS", 2)
    w = World(jobs=JOBS)
    older, newer = _iso(time.time() - 7200), _iso(time.time() - 3600)
    seed(w, skipped_runs={"a" * 32: older, "b" * 32: newer})
    w.org.publish("data_stream", ds_event(0))
    w.org.publish("data_stream", ds_event(1, "FAILURE"))
    w.pusher.invalid_if = _bad
    w.invoke()
    kept = w.checkpoint()["skipped_runs"]
    assert len(kept) == 2 and "b" * 32 in kept and "a" * 32 not in kept


def test_a_skipped_run_is_not_the_oldest_unpushed():
    w = World(jobs=JOBS)
    seed(w)
    for i in range(3):
        w.org.publish("data_stream", ds_event(i, "FAILURE" if i == 0 else "SUCCESS"))
    w.pusher.invalid_if = _bad
    w.pusher.fail_on, w.pusher.status = {2}, 503  # the push after the skip fails
    w.invoke()
    assert w.checkpoint()["oldest_unpushed_at"] == _iso(T0 / 1000 + 1.5)  # the second run, not the first


def test_a_keep_alive_at_the_failed_position_reads_through_it():
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    w.org.events[DS_TOPIC] = []  # aged out; the channel's head is the failed event's position
    w.org.keepalive.add(DS_TOPIC)
    w.org.keepalive_id[DS_TOPIC] = 1
    summary = w.invoke()
    assert w.pusher.calls == 1 and replay_of(w, "data_stream") == 1
    _assert_cleared(w, summary)


def test_oldest_unpushed_age_is_reported_while_waiting_out_the_backoff():
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on = {1}
    w.invoke()
    summary = w.invoke()  # inside the backoff: nothing read or pushed
    assert summary["status"] == "push_backoff" and summary["push_failures"] == 1
    assert summary["oldest_unpushed_age_s"] >= 3000


def test_push_backoff_counter_resets_after_a_clean_invocation():
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on = {1, 2}
    w.invoke()
    _expire_push_backoff(w)
    w.invoke()
    assert w.checkpoint()["push_failures"] == 2
    _expire_push_backoff(w)
    w.invoke()  # pushes fine
    _expire_push_backoff(w)
    w.invoke()  # quiet
    assert w.checkpoint()["push_failures"] == 0
    w.org.publish("data_stream", ds_event(2))
    w.pusher.fail_on = {w.pusher.calls + 1}
    w.invoke()
    retry_in = handler_module._ts(w.checkpoint()["push_retry_at"]) - time.time()
    assert retry_in <= 60  # starts again at the first step

    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.org.resource_exhausted.add(TOPICS["search_index"])
    w.pusher.fail_on = {1}
    w.invoke()
    cp = w.checkpoint()
    assert cp["push_retry_at"] and cp["paused_until"]
    assert handler_module._ts(cp["paused_until"]) - time.time() > 890


def test_push_429_is_counted_as_throttling(caplog):
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on, w.pusher.status = {1}, 429
    with caplog.at_level(logging.INFO, logger="sfdc_run_events"):
        w.invoke()
    counters = _summary_line(caplog)["counters"]
    assert counters["throttled"] == {"mc_push_429": 1}


def test_batches_of_100_with_a_checkpoint_after_each_accepted_batch():
    w = World(jobs=JOBS)
    seed(w)
    rids = [w.org.publish("data_stream", ds_event(i)) for i in range(250)]
    w.pusher.fail_on = {2}  # the second batch fails
    w.invoke()
    assert [len(b) for b in w.pusher.batches] == [100]
    assert replay_of(w, "data_stream") == rids[99]  # covers exactly the first accepted batch

    _expire_push_backoff(w)
    w.invoke()
    assert [len(b) for b in w.pusher.batches] == [100, 100, 50]
    keys = [r["run_source_id"] for r in w.pusher.runs]
    assert len(keys) == len(set(keys)) == 250
    assert replay_of(w, "data_stream") == rids[-1]
    checkpoint_puts = [k for k, _ in w.s3.puts if k.endswith("checkpoint.json")]
    assert len(checkpoint_puts) == 4  # batch 1, the push backoff, batch 2, batch 3


def test_read_budget_is_respected_with_an_endless_backlog():
    w = World(jobs=JOBS, read_budget_seconds=1.0)
    seed(w)
    w.org.endless.add(TOPICS["data_stream"])
    w.org.endless_event = ds_event(1)
    started = time.monotonic()
    summary = w.invoke()
    elapsed = time.monotonic() - started
    assert summary["read"] == "budget"
    assert elapsed < 4.0
    assert summary["runs_pushed"] > 0
    assert replay_of(w, "data_stream") >= 10_000_000  # advanced to what was consumed and pushed


def test_hard_deadline_from_the_lambda_context_is_respected():
    w = World(jobs=JOBS, read_budget_seconds=30.0)
    seed(w)
    w.org.endless.add(TOPICS["data_stream"])
    w.org.endless_event = ds_event(1)
    started = time.monotonic()
    w.invoke(remaining_seconds=18.0)  # 13 s usable, minus the push reserve
    assert time.monotonic() - started < 13.0


def test_too_little_time_skips_reading():
    w = World(jobs=JOBS)
    seed(w)
    summary = w.invoke(remaining_seconds=8.0)
    assert summary["read"] == "skipped_no_time"
    assert w.org.subscribes == []


# --- paused after RESOURCE_EXHAUSTED --------------------------------------------------------------


def test_resource_exhausted_pauses_reading_for_the_backoff():
    w = World(jobs=JOBS)
    seed(w)
    w.org.resource_exhausted.add(TOPICS["search_index"])
    summary = w.invoke()
    assert summary["status"] == "paused"
    paused_until = w.checkpoint()["paused_until"]
    assert paused_until is not None
    remaining = handler_module._ts(paused_until) - time.time()
    assert 890 < remaining <= 900

    w.org.subscribes.clear()
    assert w.invoke()["status"] == "paused"
    assert w.org.subscribes == []  # paused-until honoured: no subscription at all


def test_reading_resumes_after_paused_until():
    w = World(jobs=JOBS)
    seed(w, paused_until=_iso(time.time() - 1))
    w.org.publish("data_stream", ds_event(1))
    assert w.invoke()["status"] == "ok"
    assert len(w.pusher.runs) == 1
    assert w.checkpoint()["paused_until"] is None


# --- replay ids -----------------------------------------------------------------------------------


def test_rejected_replay_id_resumes_from_earliest_and_logs_it(caplog):
    w = World(jobs=JOBS)
    seed(w)
    w.org.rejected_replay_ids.add(rid_bytes(0))
    with caplog.at_level(logging.ERROR):
        w.invoke()
    assert any("gap" in r.getMessage() for r in caplog.records)
    presets = [(t, p) for t, _, p in w.org.subscribes if t == TOPICS["data_stream"]]
    assert presets == [(TOPICS["data_stream"], 2), (TOPICS["data_stream"], 1)]  # CUSTOM, then EARLIEST
    assert TOPICS["data_stream"] not in w.checkpoint()["replay_ids"]  # not reused next time


def test_unauthenticated_stream_logs_in_again_once():
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.sfdc.token()
    w.sfdc.clock.advance(600)  # a token Pub/Sub refuses right after a login is not replaced yet
    w.org.unauthenticated_once.add(TOPICS["data_stream"])
    w.invoke()
    assert w.sfdc.logins == 2
    assert len(w.pusher.runs) == 1
    assert w.sfdc.counters.get("auth", "token_rejected_pubsub") == 1


def test_access_token_is_reused_across_invocations():
    w = World(jobs=JOBS)
    seed(w)
    for _ in range(3):
        w.invoke()
    assert w.sfdc.logins == 1


# --- job index refresh ----------------------------------------------------------------------------


def test_refresh_uses_exactly_the_three_list_queries_when_due():
    w = World(jobs=JOBS)
    seed(w, jobs={}, index_age_s=901)
    summary = w.invoke()
    assert summary["refresh"] == "refreshed"
    assert w.sfdc.calls == ["soql_DataStream", "soql_DataGraph", "ssot_search_index"]
    assert w.job_index()["jobs"] == JOBS
    w.invoke()
    assert w.sfdc.calls[3:] == []  # not due again for 15 minutes


def test_refresh_interval_is_configurable():
    w = World(jobs=JOBS, job_refresh_seconds=60)
    seed(w, index_age_s=61)
    assert w.invoke()["refresh"] == "refreshed"


def test_refresh_is_skipped_on_limit_errors_and_keeps_the_previous_index(caplog):
    w = World(jobs={"data_stream": {}, "data_graph": {}, "search_index": {}})
    seed(w, index_age_s=1000)
    w.sfdc.limit_error = True
    w.org.publish("data_stream", ds_event(1))
    with caplog.at_level(logging.INFO, logger="sfdc_run_events"):
        summary = w.invoke()
    assert summary["refresh"] == "skipped_limit"
    assert w.sfdc.calls == ["soql_DataStream"]  # stopped at the first limit error
    index = w.job_index()
    assert index["jobs"] == JOBS and index["last_error"] == "limit"  # previous index kept
    assert len(w.pusher.runs) == 1  # and still used
    assert _summary_line(caplog)["counters"]["throttled"] == {"rest_request_limit": 1}

    w.invoke()
    assert [c for c in w.sfdc.calls if c != "token_check"] == ["soql_DataStream"]  # no retry until the next interval


@pytest.mark.parametrize("limit", [True, False])
def test_no_index_and_a_failed_refresh_waits_for_the_interval(limit):
    w = World(jobs=JOBS)
    if limit:
        w.sfdc.limit_error = True
    else:
        w.sfdc.fail_types = {"data_graph"}
    w.invoke()
    calls = list(w.sfdc.calls)
    w.invoke()
    assert [c for c in w.sfdc.calls if c != "token_check"] == calls  # one refresh attempt per interval


def test_one_failing_list_keeps_the_others():
    w = World(jobs=JOBS)
    w.sfdc.fail_types = {"data_graph"}
    assert w.invoke()["refresh"] == "failed"
    index = w.job_index()
    assert index["jobs"]["data_stream"] == JOBS["data_stream"]
    assert index["jobs"]["search_index"] == JOBS["search_index"]
    assert "data_graph" not in index["jobs"]
    assert index["loaded_at"] is None  # retried at the next interval


def test_refresh_queries_only_enabled_event_types():
    w = World(jobs=JOBS, event_types=["data_stream"])
    seed(w, index_age_s=1000)
    w.invoke()
    assert w.sfdc.calls == ["soql_DataStream"]
    assert {t for t, _, _ in w.org.subscribes} == {TOPICS["data_stream"]}


def test_unknown_job_is_held_until_the_next_refresh_then_pushed():
    w = World(jobs={"data_stream": {}, "data_graph": {}, "search_index": {}})
    seed(w, jobs={"data_stream": {}, "data_graph": {}, "search_index": {}})
    w.org.publish("data_stream", ds_event(1))
    w.invoke()
    assert w.pusher.runs == []
    assert w.sfdc.calls == []  # no on-demand refresh
    held = w.checkpoint()["held_events"]
    assert len(held) == 1 and held[0]["channel"] == "data_stream"
    assert isinstance(held[0]["event"]["EventCreationDate"], int)  # JSON-safe

    # The job appears in Salesforce; the next scheduled refresh picks it up and releases the event.
    w.sfdc.jobs = JOBS
    index = w.job_index()
    index["loaded_at"] = index["attempted_at"] = _iso(time.time() - 1000)
    index["refreshed_at"] = dict.fromkeys(TOPICS, _iso(time.time() - 1000))
    w.s3.put_json("job_index.json", index)
    w.invoke()
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0 + 1000}"]
    assert w.checkpoint()["held_events"] == []


def test_held_events_wait_only_for_their_own_job_type():
    """A job list that keeps failing (here Data Graphs) must not hold back Data Stream events."""
    w = World(jobs=JOBS)
    held_at = int((time.time() - 2000) * 1000)
    seed(
        w,
        jobs={"data_stream": {}, "data_graph": {}, "search_index": {}},
        index_age_s=1000,
        held_events=[{"channel": "data_stream", "held_at_ms": held_at, "event": ds_event(1)}],
    )
    w.sfdc.fail_types = {"data_graph"}
    w.invoke()
    assert [r["job_source_id"] for r in w.pusher.runs] == [DS_ID]
    assert w.checkpoint()["held_events"] == []


def test_old_and_disabled_held_events_are_dropped():
    w = World(jobs=JOBS, event_types=["data_stream", "search_index"])
    old = int((time.time() - 2 * 24 * 3600) * 1000)
    recent = int(time.time() * 1000)
    seed(
        w,
        jobs={"data_stream": {}, "data_graph": {}, "search_index": {}},
        index_age_s=60,  # refreshed before the recent events were held
        held_events=[
            {"channel": "data_stream", "held_at_ms": old, "event": ds_event(1)},
            {"channel": "data_graph", "held_at_ms": recent, "event": ds_event(2)},
            {"channel": "data_stream", "held_at_ms": recent, "event": ds_event(3)},
        ],
    )
    w.invoke()
    assert [h["event"]["StartExecutionTime"] for h in w.checkpoint()["held_events"]] == [T0 + 3000]


def test_held_event_dropped_if_job_still_unknown_after_refresh():
    empty = {"data_stream": {}, "data_graph": {}, "search_index": {}}
    w = World(jobs=empty)
    seed(w, jobs=empty, held_events=[{"channel": "data_stream", "held_at_ms": 1, "event": ds_event(1)}])
    w.invoke()
    assert w.checkpoint()["held_events"] == []
    assert w.pusher.runs == []


def test_held_events_are_bounded(monkeypatch):
    monkeypatch.setattr(handler_module, "MAX_HELD_EVENTS", 2)
    empty = {"data_stream": {}, "data_graph": {}, "search_index": {}}
    w = World(jobs=empty)
    seed(w, jobs=empty)
    for i in range(5):
        w.org.publish("data_stream", ds_event(i))
    w.invoke()
    assert len(w.checkpoint()["held_events"]) == 2


# --- Data Graphs ----------------------------------------------------------------------------------


def test_data_graph_runs_come_only_from_tagged_transform_events():
    w = World(jobs=JOBS)
    seed(w)
    tags = json.dumps({"cdp.owner": "DATA_GRAPH", "cdp.dg.name": DG_NAME})
    w.org.publish(
        "data_graph",
        {
            "DataTransformDevName": "some_batch_transform",
            "LastRunStatus": "SUCCESS",
            "Tags": "null",
            "EventCreationDate": T0,
        },
    )
    w.org.publish(
        "data_graph",
        {
            "DataTransformDevName": "Dg_fake",
            "LastRunStatus": "IN_PROGRESS",
            "LastRunTime": T0,
            "Tags": tags,
            "EventCreationDate": T0 + 5,
        },
    )
    w.org.publish(
        "data_graph",
        {
            "DataTransformDevName": "Dg_fake",
            "LastRunStatus": "FAILURE",
            "LastRunTime": T0 + 60_000,
            "ErrorCode": "FAKE_ERROR",
            "Tags": tags,
            "EventCreationDate": T0 + 60_005,
        },
    )
    w.invoke()
    assert [(r["job_source_id"], r["run_source_id"], r["status"]) for r in w.pusher.runs] == [
        (DG_ID, f"{DG_ID}:{T0}", "in_progress"),
        (DG_ID, f"{DG_ID}:{T0}", "failed"),
    ]


# --- misc -----------------------------------------------------------------------------------------


def test_checkpoint_of_another_org_is_ignored():
    w = World(jobs=JOBS)
    seed(w)
    cp = w.checkpoint()
    cp["org_id"] = "00DOTHERFAKEORG01"
    w.s3.put_json("checkpoint.json", cp)
    w.org.publish("data_stream", ds_event(1), created_ms=int((time.time() - 3600) * 1000))
    w.invoke()
    assert w.pusher.runs == []
    assert w.checkpoint()["org_id"] == ORG_ID


def test_storage_errors_other_than_missing_stop_the_invocation():
    w = World(jobs=JOBS)
    w.s3.get_error = "AccessDenied"
    with pytest.raises(Exception, match="AccessDenied"):
        w.invoke()
    assert w.org.subscribes == []


def test_no_checkpoint_write_when_nothing_changed():
    w = World(jobs=JOBS)
    seed(w)
    w.invoke()
    w.s3.puts.clear()
    w.invoke()
    assert w.s3.puts == []


def test_one_summary_line_with_counters(caplog):
    w = World(jobs=JOBS)
    seed(w, index_age_s=1000)
    w.org.publish("data_stream", ds_event(1))
    w.org.publish(
        "data_graph", {"DataTransformDevName": "x", "LastRunStatus": "SUCCESS", "Tags": "null", "EventCreationDate": T0}
    )
    with caplog.at_level(logging.INFO, logger="sfdc_run_events"):
        w.invoke()
    line = _summary_line(caplog)
    c = line["counters"]
    assert c["rest_calls"] == {"soql_DataStream": 1, "soql_DataGraph": 1, "ssot_search_index": 1, "mc_push": 1}
    assert c["events"] == {"data_stream": 1, "data_graph": 1, "not_a_run": 1}
    assert c["runs"] == {"built": 1, "pushed": 1}
    assert c["grpc_calls"]["subscribe"] == 3
    assert c["logins"] == 1
    assert line["summary"]["status"] == "ok"


def test_summary_line_names_its_lambda_function(caplog, monkeypatch):
    # Several collectors can share one log group: each stack's metric filter matches its own name.
    monkeypatch.setenv("AWS_LAMBDA_FUNCTION_NAME", "mc-sfdc-run-events-org2")
    w = World(jobs=JOBS)
    seed(w)
    with caplog.at_level(logging.INFO, logger="sfdc_run_events"):
        w.invoke()
    lines = [r for r in caplog.records if r.getMessage() == "invocation summary"]
    assert lines[0].lambda_function == "mc-sfdc-run-events-org2"
    assert json.loads(JsonFormatter().format(lines[0]))["extra"]["lambda_function"] == "mc-sfdc-run-events-org2"


def test_summary_line_without_a_lambda_function_name(caplog, monkeypatch):
    monkeypatch.delenv("AWS_LAMBDA_FUNCTION_NAME", raising=False)
    w = World(jobs=JOBS)
    seed(w)
    with caplog.at_level(logging.INFO, logger="sfdc_run_events"):
        assert w.invoke()["status"] == "ok"
    lines = [r for r in caplog.records if r.getMessage() == "invocation summary"]
    assert lines[0].lambda_function is None


def test_lambda_handler_entry_point(monkeypatch):
    w = World(jobs=JOBS)
    seed(w)
    monkeypatch.setattr(handler_module, "_deps", w.deps)
    monkeypatch.setattr(handler_module, "_LOGGING_CONFIGURED", True)

    class Ctx:
        def get_remaining_time_in_millis(self):
            return 50_000

    assert handler_module.handler({}, Ctx())["status"] == "ok"


def _summary_line(caplog) -> dict:
    lines = [r for r in caplog.records if r.getMessage() == "invocation summary"]
    assert len(lines) == 1
    return {"summary": lines[0].summary, "counters": lines[0].counters}


@pytest.mark.parametrize("status", [401, 403, 404, 429, 500, 502, 503])
def test_other_push_errors_are_logged_as_plain_push_failures(status, caplog):
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on, w.pusher.status = {1}, status
    with caplog.at_level(logging.ERROR):
        summary = w.invoke()
    assert summary["status"] == "push_failed"
    assert w.pusher.calls == 1
    assert not [r for r in caplog.records if "rejected the batch as invalid" in r.getMessage()]
    assert replay_of(w, "data_stream") == 0 and w.checkpoint()["push_failures"] == 1


def test_undecodable_event_is_skipped_not_a_stall():
    w = World(jobs=JOBS)
    seed(w)
    w.org.events[TOPICS["data_stream"]].append((1, b"\xff\xff\xff"))  # not valid Avro
    w.org._next = 2
    rid = w.org.publish("data_stream", ds_event(1))
    w.invoke()
    assert len(w.pusher.runs) == 1
    assert replay_of(w, "data_stream") == rid


def test_rejected_ingestion_key_is_reloaded_next_invocation(monkeypatch):
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on, w.pusher.status = {1}, 401
    builds = []

    def deps():
        builds.append(1)
        return w.deps()

    monkeypatch.setattr(handler_module, "_deps", deps)
    monkeypatch.setattr(handler_module, "_LOGGING_CONFIGURED", True)
    handler_module._CACHE["deps"] = "sentinel"
    assert handler_module.handler({}, None)["status"] == "push_failed"
    assert "deps" not in handler_module._CACHE


def test_stall_signals_survive_a_pass_that_did_not_re_read_the_failed_runs():
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on, w.pusher.status = {1, 2}, 503
    w.invoke()
    _expire_push_backoff(w)
    w.invoke()
    _expire_push_backoff(w)
    w.org.unavailable.add(TOPICS["data_stream"])  # the failed run is not read this time
    summary = w.invoke()
    assert summary["status"] == "read_error"
    assert summary["push_failures"] == 2 and summary["oldest_unpushed_age_s"] >= 3000
    cp = w.checkpoint()
    assert cp["push_failures"] == 2 and cp["oldest_unpushed_at"] is not None and replay_of(w, "data_stream") == 0

    w.org.unavailable.clear()
    _expire_push_backoff(w)
    summary = w.invoke()
    assert summary["status"] == "ok" and summary["push_failures"] == 0 and summary["oldest_unpushed_age_s"] is None


def test_released_held_event_is_kept_while_pushes_fail_past_the_hold_limit():
    """The 24 h limit is for jobs that never appear, not for runs waiting on Monte Carlo."""
    w = World(jobs=JOBS)
    held_at = int((time.time() - 2 * 24 * 3600) * 1000)
    seed(w, index_age_s=60, held_events=[{"channel": "data_stream", "held_at_ms": held_at, "event": ds_event(1)}])
    w.s3.put_json(
        "job_index.json", {**w.s3.json("job_index.json"), "refreshed_at": dict.fromkeys(TOPICS, _iso(time.time()))}
    )
    w.pusher.fail_on, w.pusher.status = {1}, 503
    assert w.invoke()["status"] == "push_failed"
    assert len(w.checkpoint()["held_events"]) == 1
    _expire_push_backoff(w)
    summary = w.invoke()
    assert summary["status"] == "ok" and len(w.pusher.runs) == 1
    assert w.checkpoint()["held_events"] == []


def test_push_failure_is_not_hidden_by_a_resource_exhausted_pause(monkeypatch):
    monkeypatch.setattr(handler_module, "BATCH_LIMIT", 1)  # the push fails mid-read
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.org.resource_exhausted.add(TOPICS["search_index"])
    w.pusher.fail_on = {1}
    summary = w.invoke()
    assert summary["status"] == "push_failed" and summary["paused_until"] is not None


# --- when the stall signals clear -------------------------------------------------------------------

DS_TOPIC = TOPICS["data_stream"]
ZERO = base64.b64encode(rid_bytes(0)).decode()


def b64(rid: int) -> str:
    return base64.b64encode(rid_bytes(rid)).decode()


def _fail_one_push(w: World) -> None:
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on, w.pusher.status = {w.pusher.calls + 1}, 503
    assert w.invoke()["status"] == "push_failed"
    cp = w.checkpoint()
    # The read position at the failure: the failed run is at or before it.
    assert cp["push_failures"] == 1 and cp["stalled_topics"] == {DS_TOPIC: [b64(1)]}
    _expire_push_backoff(w)


def _assert_stalled(w: World, summary: dict, stalled: dict | None = None) -> None:
    assert summary["push_failures"] == 1 and summary["oldest_unpushed_age_s"] >= 3000
    cp = w.checkpoint()
    assert cp["push_failures"] == 1 and cp["oldest_unpushed_at"] is not None
    assert cp.get("stalled_topics", {}) == (stalled if stalled is not None else {DS_TOPIC: [b64(1)]})


def _assert_cleared(w: World, summary: dict) -> None:
    assert summary["push_failures"] == 0 and summary["oldest_unpushed_age_s"] is None
    cp = w.checkpoint()
    assert cp["push_failures"] == 0 and cp["push_retry_at"] is None and cp["oldest_unpushed_at"] is None
    assert cp["stalled_topics"] == {}


def test_stall_clears_when_a_push_is_accepted():
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    summary = w.invoke()
    assert summary["status"] == "ok" and len(w.pusher.runs) == 1
    _assert_cleared(w, summary)


def test_stall_clears_when_any_push_is_accepted():
    """An accepted push clears the signals even if the stalled channel was not re-read in this pass."""
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    w.org.first_delay[DS_TOPIC] = 1.0
    w.cfg.first_event_wait_seconds = 0.3
    w.org.publish(
        "search_index",
        {"ApiName": SI_NAME, "RuntimeStatus": "READY", "IndexRefreshedOn": T0, "EventCreationDate": T0 + 10},
    )
    summary = w.invoke()
    assert summary["status"] == "ok" and [r["run_source_id"].split(":")[0] for r in w.pusher.runs] == [SI_ID]
    assert replay_of(w, "data_stream") == 0
    _assert_cleared(w, summary)


def test_stall_clears_when_the_replay_id_is_reset():
    """The failed run's replay id expired and the run aged out of retention: it cannot come back."""
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    w.org.rejected_replay_ids.add(rid_bytes(0))
    w.org.events[DS_TOPIC] = []  # past the retention window
    summary = w.invoke()
    assert summary["status"] == "ok" and w.pusher.runs == []
    _assert_cleared(w, summary)


def test_stall_clears_when_the_committed_position_moves_past_the_failed_run():
    """Its job was deleted: the re-read event is held, so the position moves without a push."""
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    w.s3.put_json("job_index.json", {**w.s3.json("job_index.json"), "jobs": {**JOBS, "data_stream": {}}})
    summary = w.invoke()
    assert w.pusher.runs == [] and len(w.checkpoint()["held_events"]) == 1
    assert replay_of(w, "data_stream") == 1
    _assert_cleared(w, summary)


def test_stall_clears_when_the_event_type_is_disabled():
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    w.cfg.event_types = ["data_graph", "search_index"]
    summary = w.invoke()
    assert w.pusher.runs == []
    _assert_cleared(w, summary)


def test_stall_on_a_channel_with_no_committed_position_waits_for_the_failed_run():
    """It reads from EARLIEST: the stall clears once that read gets through the failed run."""
    w = World(jobs=JOBS)
    seed(w)
    _no_position(w)
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on, w.pusher.status = {1}, 503
    w.invoke()
    assert w.checkpoint()["stalled_topics"] == {DS_TOPIC: [b64(1)]}
    _expire_push_backoff(w)
    w.org.first_delay[DS_TOPIC] = 1.0  # not read this time
    w.cfg.first_event_wait_seconds = 0.3
    summary = w.invoke()
    assert DS_TOPIC not in w.checkpoint()["replay_ids"]
    _assert_stalled(w, summary)
    del w.org.first_delay[DS_TOPIC]
    summary = w.invoke()
    assert len(w.pusher.runs) == 1
    _assert_cleared(w, summary)


def test_stall_from_an_older_checkpoint_clears_only_with_an_accepted_push():
    """Earlier versions saved the committed position, not the failed one: whether it was read through is unknown."""
    w = World(jobs=JOBS)
    seed(w)
    cp = w.checkpoint()
    del cp["replay_ids"][DS_TOPIC]
    cp.update(
        push_failures=1,
        push_retry_at=_iso(time.time() - 1),
        oldest_unpushed_at=_iso(T0 / 1000),
        stalled_topics={DS_TOPIC: None},
    )
    w.s3.put_json("checkpoint.json", cp)
    summary = w.invoke()
    assert summary["status"] == "ok" and w.pusher.calls == 0
    _assert_stalled(w, summary, {DS_TOPIC: None})
    w.org.publish("data_stream", ds_event(1))
    summary = w.invoke()
    assert len(w.pusher.runs) == 1
    _assert_cleared(w, summary)


def test_stall_with_no_channel_behind_it_clears_only_with_an_accepted_push():
    """Older checkpoints, or failed runs only from released held events: no channel to read through."""
    w = World(jobs=JOBS)
    seed(w, push_failures=1, push_retry_at=_iso(time.time() - 1), oldest_unpushed_at=_iso(T0 / 1000))
    summary = w.invoke()
    assert summary["status"] == "ok" and w.pusher.calls == 0
    _assert_stalled(w, summary, {})
    w.org.publish("data_stream", ds_event(1))
    summary = w.invoke()
    assert len(w.pusher.runs) == 1
    _assert_cleared(w, summary)


def test_stall_kept_when_a_partial_re_read_moves_the_position_but_stops_before_the_failed_run():
    """Events that build no run move the committed position; that alone does not prove the run was passed."""
    w = World(jobs=JOBS)
    seed(w)
    for i in range(150):  # their job is unknown: held, not runs
        w.org.publish("data_stream", ds_event(i, uuid="fake-unknown-stream"))
    failed = w.org.publish("data_stream", ds_event(200))
    w.pusher.fail_on, w.pusher.status = {1}, 503
    w.invoke()
    assert w.checkpoint()["stalled_topics"] == {DS_TOPIC: [b64(failed)]}
    _expire_push_backoff(w)
    w.org.batch_gap[DS_TOPIC] = 2.0  # the stream pauses after the first 100 events
    summary = w.invoke()
    assert replay_of(w, "data_stream") == 100 and w.pusher.calls == 1
    _assert_stalled(w, summary, {DS_TOPIC: [b64(failed)]})
    del w.org.batch_gap[DS_TOPIC]
    summary = w.invoke()
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0 + 200_000}"]
    _assert_cleared(w, summary)


def test_a_later_failure_on_a_stalled_channel_records_its_own_position():
    """Two stalled channels; one moves between two failures while the other holds the clear back.

    The second failure must record its own read position, not keep the first one: reading through
    the first one later does not pass the run that failed the second time.
    """
    other_uuid, other_id = "fake-stream-uuid-2", "1dsFAKE00000000002"
    jobs = {**JOBS, "data_stream": {DS_UUID: DS_ID, other_uuid: other_id}}
    w = World(jobs=jobs)
    seed(w, jobs=jobs)
    si_topic = TOPICS["search_index"]
    for i in range(100):  # unknown job: held, not runs
        w.org.publish("data_stream", ds_event(i, uuid="fake-unknown-stream"))
    first = w.org.publish("data_stream", ds_event(101, uuid=other_uuid))
    si_rid = w.org.publish(
        "search_index",
        {"ApiName": SI_NAME, "RuntimeStatus": "READY", "IndexRefreshedOn": T0, "EventCreationDate": T0 + 10},
    )
    w.pusher.fail_on, w.pusher.status = {1}, 503
    w.invoke()  # both runs fail in one batch
    assert w.checkpoint()["stalled_topics"] == {DS_TOPIC: [b64(first)], si_topic: [b64(si_rid)]}
    _expire_push_backoff(w)

    # The stream moves 100 events and pauses before the failed run; the index channel is not read.
    w.org.batch_gap[DS_TOPIC] = 2.0
    w.org.first_delay[si_topic] = 1.0
    w.cfg.first_event_wait_seconds = 0.3
    summary = w.invoke()
    assert replay_of(w, "data_stream") == 100 and w.pusher.calls == 1 and summary["push_failures"] == 1

    # It reads through the failed run and a new one; the push fails again.
    del w.org.batch_gap[DS_TOPIC]
    for i in range(99):
        w.org.publish("data_stream", ds_event(200 + i, uuid="fake-unknown-stream"))
    second = w.org.publish("data_stream", ds_event(300))
    w.pusher.fail_on = {2}
    w.invoke()
    assert w.checkpoint()["stalled_topics"] == {DS_TOPIC: [b64(second)], si_topic: [b64(si_rid)]}
    _expire_push_backoff(w)

    # Both jobs of the first failure are deleted; the stream pauses after the first failed run, before
    # the second. The index channel resolves; the stream does not.
    w.s3.put_json(
        "job_index.json",
        {**w.s3.json("job_index.json"), "jobs": {**JOBS, "data_stream": {DS_UUID: DS_ID}, "search_index": {}}},
    )
    w.org.batch_gap[DS_TOPIC] = 2.0
    del w.org.first_delay[si_topic]
    summary = w.invoke()
    assert w.pusher.calls == 2 and replay_of(w, "data_stream") == second - 1
    assert summary["push_failures"] == 2 and w.checkpoint()["push_failures"] == 2
    assert w.checkpoint()["stalled_topics"] == {DS_TOPIC: [b64(second)]}


def test_stall_signals_clear_only_once_the_clear_is_saved():
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    w.s3.put_json("job_index.json", {**w.s3.json("job_index.json"), "jobs": {**JOBS, "data_stream": {}}})
    w.s3.fail_put_keys.add("state/checkpoint.json")
    summary = w.invoke()  # read through the failed run (now held), but the save fails
    assert summary["status"] == "incomplete"
    _assert_stalled(w, summary)  # the summary says what S3 still says
    w.s3.fail_put_keys.clear()
    summary = w.invoke()
    _assert_cleared(w, summary)


def test_stall_kept_when_the_stream_is_slower_than_the_read_budget():
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    w.cfg.read_budget_seconds = 0.5
    w.cfg.first_event_wait_seconds = 5.0  # the budget ends first
    w.org.first_delay[DS_TOPIC] = 1.5
    summary = w.invoke()
    assert summary["read"] == "budget" and w.pusher.calls == 1
    _assert_stalled(w, summary)


def test_stall_kept_when_the_first_delivery_is_slower_than_the_first_event_wait():
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    w.cfg.first_event_wait_seconds = 0.3
    w.org.first_delay[DS_TOPIC] = 1.0
    summary = w.invoke()
    assert summary["read"] == "drained" and w.pusher.calls == 1
    _assert_stalled(w, summary)


def test_stall_kept_while_reading_is_paused():
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    cp = w.checkpoint()
    cp["paused_until"] = _iso(time.time() + 600)
    w.s3.put_json("checkpoint.json", cp)
    summary = w.invoke()
    assert summary["status"] == "paused"
    _assert_stalled(w, summary)


def test_stall_kept_when_the_stalled_channel_hits_resource_exhausted():
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    w.org.resource_exhausted.add(DS_TOPIC)
    summary = w.invoke()
    assert summary["status"] == "paused"
    _assert_stalled(w, summary)


def test_stall_kept_when_the_stalled_channel_errors():
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    w.org.unavailable.add(DS_TOPIC)
    summary = w.invoke()
    assert summary["status"] == "read_error"
    _assert_stalled(w, summary)


def test_stall_kept_when_the_failed_run_is_re_read_but_not_pushed(monkeypatch):
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    monkeypatch.setattr(handler_module, "MIN_PUSH_SECONDS", 10_000.0)  # no time left to push
    summary = w.invoke()
    assert summary["read"] == "drained" and summary["status"] == "incomplete"
    _assert_stalled(w, summary)


def test_stall_kept_when_another_channel_moves_but_the_stalled_one_does_not():
    w = World(jobs=JOBS)
    seed(w)
    _fail_one_push(w)
    w.org.first_delay[DS_TOPIC] = 1.0
    w.cfg.first_event_wait_seconds = 0.3
    w.org.publish(  # not a run, but moves the transform channel's position
        "data_graph", {"DataTransformDevName": "x", "LastRunStatus": "SUCCESS", "Tags": "null", "EventCreationDate": T0}
    )
    summary = w.invoke()
    assert summary["status"] == "ok" and w.pusher.calls == 1
    assert w.checkpoint()["replay_ids"][TOPICS["data_graph"]] != ZERO
    _assert_stalled(w, summary)


# --- channels with no saved position -----------------------------------------------------------------


def _no_position(w: World, topic: str = DS_TOPIC) -> None:
    cp = w.checkpoint()
    del cp["replay_ids"][topic]
    w.s3.put_json("checkpoint.json", cp)


def test_events_published_between_invocations_on_a_channel_with_no_position_are_not_lost():
    w = World(jobs=JOBS)
    seed(w)
    _no_position(w)
    assert w.invoke()["status"] == "ok"  # nothing published yet: still no position
    assert DS_TOPIC not in w.checkpoint()["replay_ids"]
    rid = w.org.publish("data_stream", ds_event(1))  # while no invocation is reading
    w.invoke()
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0 + 1000}"]
    assert replay_of(w, "data_stream") == rid


def test_first_run_does_not_replay_history_as_runs():
    """Events retained from before the collector first ran move the position but build no runs."""
    w = World(jobs=JOBS)
    w.org.publish("data_stream", ds_event(1), created_ms=int((time.time() - 2 * 3600) * 1000))
    old = w.org.publish("data_stream", ds_event(2), created_ms=int((time.time() - 3600) * 1000))
    summary = w.invoke()  # no checkpoint at all: first install
    assert summary["status"] == "ok" and w.pusher.runs == []
    assert replay_of(w, "data_stream") == old
    new = w.org.publish("data_stream", ds_event(3))
    w.invoke()
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0 + 3000}"]
    assert replay_of(w, "data_stream") == new


def test_anchor_survives_a_failed_push():
    w = World(jobs=JOBS)
    seed(w)
    _no_position(w)
    w.invoke()
    anchor = w.checkpoint()["anchors"][DS_TOPIC]
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on, w.pusher.status = {1}, 503
    assert w.invoke()["status"] == "push_failed"
    assert w.checkpoint()["anchors"][DS_TOPIC] == anchor and DS_TOPIC not in w.checkpoint()["replay_ids"]
    _expire_push_backoff(w)
    w.invoke()
    assert len(w.pusher.runs) == 1 and w.checkpoint()["anchors"] == {}


def test_reset_replay_id_reads_everything_retained_and_keeps_reading_from_earliest():
    """After an expired replay id, retained events are all newer than it: none is skipped, none lost later."""
    w = World(jobs=JOBS)
    seed(w)
    w.org.rejected_replay_ids.add(rid_bytes(0))
    first = w.org.publish("data_stream", ds_event(1), created_ms=int((time.time() - 3600) * 1000))
    w.invoke()
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0 + 1000}"]
    assert replay_of(w, "data_stream") == first


def test_reset_replay_id_with_nothing_retained_loses_nothing_published_later():
    w = World(jobs=JOBS)
    seed(w)
    w.org.rejected_replay_ids.add(rid_bytes(0))
    w.invoke()
    cp = w.checkpoint()
    assert DS_TOPIC not in cp["replay_ids"] and cp["anchors"][DS_TOPIC] == 0
    # Published after the reset, but its CreatedDate is older than any first-run anchor would be.
    w.org.publish("data_stream", ds_event(1), created_ms=int((time.time() - 600) * 1000))
    w.invoke()
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0 + 1000}"]


def test_anchor_set_during_a_push_backoff_is_saved():
    """An old checkpoint without anchors, waiting out a backoff: the anchor must not move forward."""
    w = World(jobs=JOBS)
    seed(
        w,
        push_failures=1,
        push_retry_at=_iso(time.time() + 60),
        oldest_unpushed_at=_iso(T0 / 1000),
        stalled_topics={TOPICS["search_index"]: ZERO},
    )
    _no_position(w)
    assert w.invoke()["status"] == "push_backoff"
    anchor = w.checkpoint()["anchors"][DS_TOPIC]
    assert w.checkpoint()["push_failures"] == 1
    assert w.invoke()["status"] == "push_backoff"
    assert w.checkpoint()["anchors"][DS_TOPIC] == anchor


def test_unknown_status_is_logged_counted_and_kept_in_progress(caplog):
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("search_index", {"ApiName": SI_NAME, "RuntimeStatus": "SOMETHING_NEW", "EventCreationDate": T0})
    with caplog.at_level(logging.INFO, logger="sfdc_run_events"):
        w.invoke()
    assert [r["status"] for r in w.pusher.runs] == ["in_progress"]
    warning = [r for r in caplog.records if r.getMessage().startswith("unknown run status")]
    assert len(warning) == 1 and warning[0].levelno == logging.WARNING
    assert warning[0].status == "SOMETHING_NEW" and warning[0].job_type == "search_index"
    assert _summary_line(caplog)["counters"]["errors"] == {"unknown_status": 1}


def test_a_failing_token_check_never_aborts_the_invocation(caplog):
    import http.client

    w = World(jobs=JOBS)
    seed(w)
    w.invoke()

    def broken(deadline=None, **_):
        raise http.client.IncompleteRead(b"")

    w.sfdc.check_token = broken
    w.sfdc.clock.advance(600)
    w.org.publish("data_stream", ds_event(1))
    with caplog.at_level(logging.INFO, logger="sfdc_run_events"):
        summary = w.invoke()
    assert summary["status"] == "ok" and len(w.pusher.runs) == 1
    assert summary["token_check_result"] == "failed"
    assert _summary_line(caplog)["counters"]["errors"] == {"token_check": 1}


def test_a_rate_limited_token_check_counts_as_throttled_and_is_bounded(caplog):
    from app.sfdc import SalesforceLimitError

    w = World(jobs=JOBS)
    seed(w)
    w.invoke()
    seen = []

    def limited(deadline=None, **_):
        seen.append(deadline - time.monotonic())
        raise SalesforceLimitError("token_check: HTTP 403 REQUEST_LIMIT_EXCEEDED")

    w.sfdc.check_token = limited
    w.sfdc.clock.advance(600)
    with caplog.at_level(logging.INFO, logger="sfdc_run_events"):
        summary = w.invoke()
    assert summary["status"] == "ok"
    assert (summary["token_check"], summary["token_check_result"]) == ("checked_interval", "throttled")
    counters = _summary_line(caplog)["counters"]
    assert counters["throttled"] == {"rest_request_limit": 1} and counters["errors"] == {}
    assert 0 < seen[0] <= handler_module.TOKEN_CHECK_BUDGET_SECONDS


def test_an_event_that_cannot_become_a_run_is_skipped_not_a_stall(caplog):
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", {"DatastreamId": DS_UUID, "LastRunStatus": "SUCCESS"})  # no times at all
    good = w.org.publish("data_stream", ds_event(2))
    with caplog.at_level(logging.INFO, logger="sfdc_run_events"):
        summary = w.invoke()
    assert summary["status"] == "ok"
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0 + 2000}"]
    assert replay_of(w, "data_stream") == good
    assert _summary_line(caplog)["counters"]["errors"] == {"event_processing": 1}
    record = next(r for r in caplog.records if r.getMessage().startswith("could not build runs"))
    assert record.channel == "data_stream" and record.error == "ValueError" and record.replay_id
    assert "DatastreamId" not in json.dumps({k: str(v) for k, v in vars(record).items()})


def test_a_failed_login_in_the_token_check_reaches_the_handler():
    from app.sfdc import SalesforceAuthError

    w = World(jobs=JOBS)
    seed(w)
    w.invoke()

    def refused(deadline=None, **_):
        raise SalesforceAuthError("token request failed: HTTP 400 invalid_grant")

    w.sfdc.check_token = refused
    w.sfdc.clock.advance(600)
    with pytest.raises(SalesforceAuthError):
        w.invoke()


def test_a_held_event_that_cannot_become_a_run_is_dropped_not_a_stall():
    w = World(jobs=JOBS)
    seed(w, index_age_s=1000)
    cp = w.checkpoint()
    bad = {"DatastreamId": DS_UUID, "LastRunStatus": "SUCCESS", "EventCreationDate": None}
    cp["held_events"] = [{"channel": "data_stream", "held_at_ms": int((time.time() - 3600) * 1000), "event": bad}]
    w.s3.put_json("checkpoint.json", cp)
    assert w.invoke()["status"] == "ok"
    assert w.pusher.runs == [] and w.checkpoint()["held_events"] == []


# --- when the access token is checked -------------------------------------------------------------
# A token Salesforce no longer honours makes Subscribe deliver nothing without an error; only a REST
# call shows it. Events prove the token for TOKEN_CHECK_AFTER_SILENCE_SECONDS; a login, a check or a
# job list refresh proves it for TOKEN_CHECK_INTERVAL_SECONDS, so there is at most one check per
# interval whatever the events do. Proofs are dated at the start of their run and each limit has a
# 30 s margin, so with runs a minute apart the defaults check in the third minute of silence (once the
# last check is over 6 minutes old), then every sixth minute. Each run's summary says what it decided.


def _run(w: World, seconds: float = 60) -> dict:
    """Invoke ``seconds`` (wall clock) after the previous run started."""
    w.sfdc.clock.advance(seconds)
    return w.invoke()


def _make_refresh_due(w: World) -> None:
    index = w.job_index()
    index["loaded_at"] = index["attempted_at"] = _iso(time.time() - 1000)
    w.s3.put_json("job_index.json", index)


def _no_errors(w: World) -> bool:
    return w.sfdc.counters.as_dict()["errors"] == {}


def _busy_then_silence(w: World) -> dict:
    """Events every minute for long enough that the last check is over 6 minutes old, then none."""
    seed(w)
    w.invoke()
    w.org.publish("data_stream", ds_event(1))
    summary = _run(w, 1000)
    assert summary["token_check"] == "checked_interval" and w.sfdc.calls == ["token_check"]
    for i in range(6):
        w.org.publish("data_stream", ds_event(2 + i))
        summary = _run(w)
        assert summary["token_check"] == "skipped_events_recent"
    assert len(w.pusher.runs) == 7
    w.sfdc.calls.clear()
    return summary


def test_a_warm_token_proven_by_recent_events_makes_no_rest_call():
    w = World(jobs=JOBS)
    seed(w)
    w.invoke()  # cold start: logs in
    w.org.publish("data_stream", ds_event(1))
    summary = _run(w)  # the login a minute ago proves the token: no check; reads the event
    assert summary["token_check"] == "skipped_rest_recent" and "token_check_result" not in summary
    assert len(w.pusher.runs) == 1
    _run(w)
    summary = _run(w)  # the events, two minutes ago, prove it
    assert summary["token_check"] == "skipped_events_recent"
    assert summary["seconds_since_events"] == 120 and summary["seconds_since_login"] == 180
    assert summary["seconds_since_check"] is None
    assert w.sfdc.calls == []  # no REST call at all while no refresh is due
    assert w.sfdc.logins == 1 and _no_errors(w)


@pytest.mark.parametrize("late", [-10, 0, 10])
def test_after_events_stop_the_token_is_checked_in_the_third_minute(late):
    w = World(jobs=JOBS)
    _busy_then_silence(w)
    _run(w, 60 + late)
    summary = _run(w, 60)  # two minutes of silence, give or take a run started 10 s early or late
    assert summary["token_check"] == "skipped_events_recent"
    assert w.sfdc.calls == [] and _no_errors(w)
    summary = _run(w, 60)
    assert w.sfdc.calls == ["token_check"]
    assert (summary["token_check"], summary["token_check_result"]) == ("checked_after_silence", "accepted")
    assert summary["seconds_since_events"] == 180 + late


def test_a_recent_check_holds_back_the_check_after_silence():
    """At most one check per interval: a refresh a minute after the events counts as one."""
    w = World(jobs=JOBS)
    _busy_then_silence(w)
    _make_refresh_due(w)
    _run(w)  # a list refresh a minute after the last events
    calls = len(w.sfdc.calls)
    _run(w)
    for _ in range(4):
        summary = _run(w)  # the silence is reached, the refresh is under 6 minutes old
        assert summary["token_check"] == "skipped_capped"
    assert w.sfdc.calls[calls:] == []
    summary = _run(w)
    assert w.sfdc.calls[calls:] == ["token_check"]
    assert summary["token_check"] == "checked_after_silence"


def test_while_silent_the_token_is_checked_every_sixth_minute():
    w = World(jobs=JOBS)
    seed(w)
    w.invoke()  # login: counts as a check
    for _ in range(5):
        assert _run(w)["token_check"] == "skipped_rest_recent"
    assert w.sfdc.calls == [] and _no_errors(w)  # 5 minutes since the login
    assert _run(w)["token_check"] == "checked_interval"
    assert w.sfdc.calls == ["token_check"]
    for _ in range(5):
        _run(w)
    assert w.sfdc.calls == ["token_check"]
    _run(w)
    assert w.sfdc.calls == ["token_check", "token_check"]


@pytest.mark.parametrize("every", [3, 4, 5, 10])
def test_sparse_events_cost_at_most_one_check_per_interval(every):
    """Events every few minutes reach the silence again and again; the interval still caps the checks."""
    w = World(jobs=JOBS)
    _busy_then_silence(w)
    for minute in range(1, 61):
        if minute % every == 0:
            w.org.publish("data_stream", ds_event(100 + minute))
        _run(w)
    assert set(w.sfdc.calls) == {"token_check"} and _no_errors(w)
    assert len(w.sfdc.calls) <= 10  # one per 6 minutes at most


def test_the_job_list_refresh_counts_as_a_check():
    w = World(jobs=JOBS)
    seed(w)
    w.invoke()
    _make_refresh_due(w)
    _run(w, 180)
    assert w.sfdc.calls == ["soql_DataStream", "soql_DataGraph", "ssot_search_index"]
    for _ in range(5):
        _run(w)  # the login is older than the interval, the refresh is not
    assert w.sfdc.calls[3:] == []
    _run(w)
    assert w.sfdc.calls[3:] == ["token_check"]


def test_a_login_after_the_events_counts_for_the_interval():
    w = World(jobs=JOBS)
    _busy_then_silence(w)
    w.sfdc.invalidate()
    _run(w)  # a new login (here: a refused token), a minute after the last events
    assert w.sfdc.logins == 2
    for _ in range(5):
        _run(w)  # past the silence, within the interval of the login
    assert w.sfdc.calls == [] and _no_errors(w)
    _run(w)
    assert w.sfdc.calls == ["token_check"]


def test_a_rejected_check_logs_in_again_reads_and_resets_the_interval():
    w = World(jobs=JOBS)
    seed(w)
    w.invoke()
    w.org.dead_tokens.add(w.sfdc.token()["access_token"])
    first = w.org.publish("data_stream", ds_event(1))
    for _ in range(5):
        summary = _run(w)  # the login still counts: no check, and the dead token reads nothing
        assert summary["status"] == "ok" and w.pusher.runs == [] and w.sfdc.calls == [] and _no_errors(w)
    assert replay_of(w, "data_stream") == 0  # the position did not move past the unread event
    summary = _run(w)  # checked, refused, new login, then read in the same run
    assert (summary["token_check"], summary["token_check_result"]) == ("checked_interval", "rejected")
    assert w.sfdc.calls == ["token_check"]
    assert w.sfdc.logins == 2 and w.sfdc.counters.get("auth", "token_rejected_rest") == 1
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0 + 1000}"]
    assert replay_of(w, "data_stream") == first
    for _ in range(5):
        _run(w)
    assert w.sfdc.calls == ["token_check"]  # the new login proves it
    assert len(w.pusher.runs) == 1  # not pushed twice


def test_the_silence_and_the_interval_are_settings():
    w = World(jobs=JOBS, token_check_after_silence_seconds=30, token_check_interval_seconds=60)
    _busy_then_silence(w)
    _run(w)  # 60 s: within 30 s plus the margin
    assert w.sfdc.calls == []
    assert _run(w)["token_check"] == "checked_after_silence"
    assert _run(w)["token_check"] == "skipped_rest_recent"  # 60 s: within 60 s plus the margin
    assert _run(w)["token_check"] == "checked_interval"
    assert w.sfdc.calls == ["token_check", "token_check"]


def test_a_long_interval_is_a_setting():
    w = World(jobs=JOBS, token_check_interval_seconds=900)
    seed(w)
    w.invoke()
    _run(w, 900)
    assert w.sfdc.calls == []
    _run(w)
    assert w.sfdc.calls == ["token_check"]


def test_a_silence_longer_than_the_interval_delays_the_first_check():
    """After events, nothing is checked for the whole silence; without events, every interval."""
    w = World(jobs=JOBS, token_check_after_silence_seconds=3600, token_check_interval_seconds=300)
    _busy_then_silence(w)
    _run(w, 3600)
    assert w.sfdc.calls == []
    _run(w)
    assert w.sfdc.calls == ["token_check"]
    _run(w, 300)
    assert w.sfdc.calls == ["token_check"]
    _run(w)
    assert w.sfdc.calls == ["token_check", "token_check"]


def test_an_interval_of_zero_never_checks_the_token():
    w = World(jobs=JOBS, token_check_interval_seconds=0)
    seed(w)
    w.invoke()
    summary = _run(w, 86400)
    assert summary["token_check"] == "off" and summary["seconds_since_login"] == 86400
    assert w.sfdc.calls == [] and _no_errors(w)


def test_a_clock_that_goes_back_makes_the_check_due():
    w = World(jobs=JOBS)
    _busy_then_silence(w)
    summary = _run(w, -3600)
    assert w.sfdc.calls == ["token_check"]
    assert summary["seconds_since_events"] is None and summary["seconds_since_check"] is None


def test_a_pubsub_auth_error_logs_in_again_and_reads_in_the_same_run():
    """Pub/Sub reports a session it no longer accepts as INTERNAL with the auth error code."""
    w = World(jobs=JOBS, token_check_interval_seconds=0)
    seed(w)
    w.invoke()
    w.org.pubsub_refused_tokens.add(w.sfdc.token()["access_token"])
    rid = w.org.publish("data_stream", ds_event(1))
    summary = _run(w, 600)
    assert summary["status"] == "ok"
    assert w.sfdc.logins == 2  # one new login shared by the three channels
    assert w.sfdc.counters.get("auth", "token_rejected_pubsub") >= 1
    assert [r["run_source_id"] for r in w.pusher.runs] == [f"{DS_ID}:{T0 + 1000}"]
    assert replay_of(w, "data_stream") == rid
    _run(w)
    assert len(w.pusher.runs) == 1


@pytest.mark.parametrize(
    ("details", "metadata", "refused"),
    [
        ("An authentication exception occurred.", PUBSUB_AUTH_ERROR, True),  # in the trailing metadata
        (f"An authentication exception occurred. [{PUBSUB_AUTH_ERROR}]", None, True),  # only in details
        ("An internal error occurred.", None, False),
    ],
)
def test_the_auth_error_code_is_found_in_the_details_or_the_trailing_metadata(details, metadata, refused):
    import grpc

    from app.pubsub import _token_refused

    assert _token_refused(RpcError(grpc.StatusCode.INTERNAL, details, metadata)) is refused


def test_repeated_pubsub_auth_errors_back_off_instead_of_logging_in_every_run():
    """A refusal that a new login does not cure (e.g. sessions locked to an IP) costs one login per 5 minutes."""
    w = World(jobs=JOBS, token_check_interval_seconds=0)
    seed(w)
    w.invoke()
    w.org.pubsub_refuses_every_token = True
    w.org.publish("data_stream", ds_event(1))
    started = time.monotonic()
    summary = _run(w, 600)
    assert time.monotonic() - started < 5
    assert summary["status"] == "read_error"
    assert w.sfdc.counters.get("auth", "token_rejected_pubsub") >= 1  # recognised as a refused token
    assert w.sfdc.logins == 2  # one new login, shared by the three channels
    for _ in range(4):  # the new token is refused too: no new login while it is under 5 minutes old
        assert _run(w)["status"] == "read_error"
    assert w.sfdc.logins == 2
    _run(w)
    assert w.sfdc.logins == 3
    assert w.pusher.runs == [] and replay_of(w, "data_stream") == 0  # nothing skipped meanwhile


def test_another_internal_error_is_not_taken_for_a_rejected_token(monkeypatch):
    from tests import fakes

    w = World(jobs=JOBS)
    seed(w)
    w.invoke()
    monkeypatch.setattr(fakes, "PUBSUB_AUTH_ERROR", "sfdc.platform.eventbus.grpc.service.unavailable")
    w.org.pubsub_refused_tokens.add(w.sfdc.token()["access_token"])
    summary = w.invoke()
    assert summary["status"] == "read_error" and w.sfdc.logins == 1
    assert w.sfdc.counters.get("errors", "pubsub_internal") == 3


# --- a saved replay id that expired -----------------------------------------------------------------


def _replay_lines(caplog) -> list[logging.LogRecord]:
    return [r for r in caplog.records if "replay id" in r.getMessage()]


def test_a_quiet_channel_read_recently_logs_an_expired_position_as_a_warning_not_a_gap(caplog):
    """The channel was read to its end every minute and had no event: its expired position lost nothing."""
    w = World(jobs=JOBS)
    seed(w)
    last = w.org.publish("data_stream", ds_event(1))
    w.invoke()  # the event proves the position; read to the end
    w.invoke()  # quiet: nothing after the saved position
    w.org.rejected_replay_ids.add(rid_bytes(last))  # Salesforce no longer keeps the saved position
    w.org.events[DS_TOPIC].clear()  # nor the event at it: it aged out
    w.org.publish("data_stream", ds_event(2))  # retained, published after the last read
    with caplog.at_level(logging.INFO):
        summary = w.invoke()
    assert not _reread_lines(caplog)  # EARLIEST delivered only the new event
    lines = _replay_lines(caplog)
    assert [r.levelno for r in lines] == [logging.WARNING]
    assert "no events were missed" in lines[0].getMessage() and "gap" not in lines[0].getMessage()
    assert 0 <= lines[0].last_read_age_s < 60
    counters = _summary_line(caplog)["counters"]
    assert counters["replay"] == {"expired_after_quiet": 1}
    assert "replay_id_invalid" not in counters["errors"]
    presets = [p for t, _, p in w.org.subscribes if t == DS_TOPIC]
    assert presets[-2:] == [2, 1]  # CUSTOM, then EARLIEST
    assert summary["status"] == "ok"
    assert [r["run_source_id"] for r in w.pusher.runs][-1] == f"{DS_ID}:{T0 + 2000}"


@pytest.mark.parametrize("read_at", [None, 100 * 3600], ids=["no_read_time", "read_time_100h_old"])
def test_a_silent_read_after_a_long_pause_does_not_arm_the_read_time(read_at, caplog):
    """A subscription on the saved position that delivers nothing proves nothing about it.

    After a long pause Salesforce may stay silent on an expired position instead of rejecting it at
    once; the rejection in a later run must still be reported as a possible gap.
    """
    w = World(jobs=JOBS)
    if read_at is None:
        seed(w)
    else:
        seed(w, read_at={t: _iso(time.time() - read_at) for t in TOPICS.values()})
    w.invoke()  # silent: no event, no keep-alive
    w.org.rejected_replay_ids.add(rid_bytes(0))
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert [r.levelno for r in _replay_lines(caplog)] == [logging.ERROR] * 3
    assert _summary_line(caplog)["counters"]["errors"]["replay_id_invalid"] == 3


def test_only_a_read_that_receives_something_arms_the_read_time_from_earliest():
    """With no saved time, a silent read from EARLIEST sets none: it may have missed a slow backlog.

    (A silent read can only refresh a time saved less than ``CONTINUOUS_READ_SECONDS`` before, which a
    channel without a position can have; such a channel has no replay id that could be rejected.)
    """
    w = World(jobs=JOBS)
    w.s3.put_json("checkpoint.json", {"version": 1, "org_id": ORG_ID, "replay_ids": {}})
    w.org.publish(
        "data_graph", {"DataTransformDevName": "x", "LastRunStatus": "SUCCESS", "Tags": "null", "EventCreationDate": T0}
    )
    w.invoke()
    assert abs(time.time() - _read_at(w, "data_graph")) < 60
    assert _read_at(w, "data_stream") is None and _read_at(w, "search_index") is None


def test_a_silent_read_from_earliest_after_a_gap_does_not_arm_the_read_time(caplog):
    """After a long pause the EARLIEST read may not deliver the retained backlog within the first wait."""
    w = World(jobs=JOBS)
    hundred_hours_ago = time.time() - 100 * 3600
    seed(w, read_at={t: _iso(hundred_hours_ago) for t in TOPICS.values()})
    w.org.rejected_replay_ids.add(rid_bytes(0))
    w.org.publish("data_stream", ds_event(1))
    w.org.first_delay[DS_TOPIC] = 1.0  # longer than the first event wait
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert [r.levelno for r in _replay_lines(caplog)] == [logging.ERROR] * 3
    assert _read_at(w, "data_stream") == pytest.approx(hundred_hours_ago, abs=1)


def test_the_quiet_expiry_threshold_stays_well_under_the_documented_retention():
    assert QUIET_EXPIRY_MAX_SECONDS <= 48 * 3600 < 72 * 3600


def test_a_malformed_read_time_map_is_ignored(caplog):
    w = World(jobs=JOBS)
    seed(w, read_at=["not", "a", "map"])
    w.org.rejected_replay_ids.add(rid_bytes(0))
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert [r.levelno for r in _replay_lines(caplog)] == [logging.ERROR] * 3


def _reread_lines(caplog) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.getMessage().startswith("re-read events already collected")]


def _quiet_channel_with_retained_history(w: World, n: int = 3) -> int:
    """Read ``n`` events to the end; return the last replay id. Salesforce still keeps all of them."""
    seed(w)
    last = 0
    for i in range(1, n + 1):
        last = w.org.publish("data_stream", ds_event(i))
    w.invoke()
    w.invoke()  # quiet
    return last


def test_a_rejection_while_older_events_are_still_kept_counts_the_re_read(caplog):
    """Not an age-out: EARLIEST delivers events already collected again. They are counted and logged."""
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=3)
    pushed_before = len(w.pusher.runs)
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.org.publish("data_stream", ds_event(4))  # new: published after the last read
    with caplog.at_level(logging.INFO):
        summary = w.invoke()
    counters = _summary_counters(caplog)
    assert counters["replay"] == {"expired_after_quiet": 1, "reread_events": 3}
    lines = _reread_lines(caplog)
    assert [r.levelno for r in lines] == [logging.WARNING]
    assert lines[0].topic == DS_TOPIC and lines[0].reread_events == 3 and lines[0].complete is True
    assert "delivery allocation" in lines[0].getMessage()
    # Unchanged behaviour: still from EARLIEST, the old runs are sent again, the new one is collected.
    assert [p for t, _, p in w.org.subscribes if t == DS_TOPIC][-2:] == [2, 1]
    assert summary["status"] == "ok"
    assert len(w.pusher.runs) - pushed_before == 4
    assert w.pusher.runs[-1]["run_source_id"] == f"{DS_ID}:{T0 + 4000}"


def test_the_re_read_is_counted_only_on_the_invocation_that_was_rejected(caplog):
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=2)
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.org.publish("data_stream", ds_event(3))  # the re-read ends at a new position
    w.invoke()
    caplog.clear()
    with caplog.at_level(logging.INFO):
        w.invoke()  # reads on from the new position
    assert not _reread_lines(caplog) and not _summary_counters(caplog)["replay"]


def _subscribed_from(w: World, topic: str = DS_TOPIC) -> list[int | None]:
    """Replay id of each subscription of the channel; None for EARLIEST."""
    return [int.from_bytes(r, "big") if r is not None else None for t, r, _ in w.org.subscribes if t == topic]


def test_while_a_position_stays_rejected_the_history_is_read_again_only_once(caplog):
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=3)
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.org.subscribes.clear()
    w.invoke()  # rejected: reads all three events again and ends at the rejected position
    assert replay_of(w, "data_stream") == last - 1
    pushed, puts = len(w.pusher.runs), len(w.s3.puts)
    caplog.clear()
    with caplog.at_level(logging.INFO):
        for _ in range(4):
            w.invoke()
    assert _subscribed_from(w) == [last, None] + [last - 1] * 4  # rejected once, EARLIEST once
    assert len(w.pusher.runs) == pushed  # the event at the rejected position is sent again only once
    assert len(w.s3.puts) == puts  # and the checkpoint does not change
    assert not _reread_lines(caplog) and not _replay_lines(caplog)
    new = w.org.publish("data_stream", ds_event(4))
    w.invoke()
    assert w.pusher.runs[-1]["run_source_id"] == f"{DS_ID}:{T0 + 4000}" and len(w.pusher.runs) == pushed + 1
    assert replay_of(w, "data_stream") == new
    w.invoke()
    assert _subscribed_from(w)[-1] == new


def test_a_rejected_position_that_is_the_only_event_kept_is_not_sent_or_reported_again(caplog):
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=1)
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.org.subscribes.clear()
    w.invoke()
    assert DS_TOPIC not in w.checkpoint()["replay_ids"]  # nothing before it to go on from
    caplog.clear()
    with caplog.at_level(logging.INFO):
        for _ in range(3):
            w.invoke()
    assert _subscribed_from(w) == [last] + [None] * 4
    assert len(w.pusher.runs) == 2 and not _reread_lines(caplog) and not _replay_lines(caplog)
    new = w.org.publish("data_stream", ds_event(2))
    w.invoke()
    assert len(w.pusher.runs) == 3 and replay_of(w, "data_stream") == new


@pytest.mark.parametrize("cut", [False, True], ids=["one_invocation", "several_invocations"])
def test_a_run_ended_at_the_rejected_position_does_not_go_back_to_in_progress(cut):
    """The re-read sends its earlier event again, as in progress: its end must be sent again after it."""
    w = World(jobs=JOBS)
    seed(w)
    for i in range(1, 100):
        w.org.publish("data_stream", ds_event(i))
    w.org.publish("data_stream", ds_event(100, status="IN_PROGRESS"))
    last = w.org.publish("data_stream", ds_event(100))  # the end of the same run, in the second batch
    w.invoke()
    assert len(w.pusher.runs) == 101
    w.org.rejected_replay_ids.add(rid_bytes(last))
    if cut:
        w.cfg.read_budget_seconds, w.cfg.quiet_seconds = 1.0, 30.0
        w.org.batch_gap[DS_TOPIC] = 60.0
        assert w.invoke()["read"] == "budget"
        assert w.pusher.runs[-1]["status"] == "in_progress"
        w.cfg.quiet_seconds = 0.2
    for _ in range(3):
        w.invoke()
    assert len(w.pusher.runs) == 202
    assert w.pusher.runs[-1]["status"] == "success" and w.pusher.runs[-1]["run_source_id"] == f"{DS_ID}:{T0 + 100_000}"


def test_a_second_rejected_position_goes_back_one_event_more():
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=4)
    w.org.rejected_replay_ids |= {rid_bytes(last), rid_bytes(last - 1)}
    w.org.subscribes.clear()
    for _ in range(4):
        w.invoke()
    assert _subscribed_from(w) == [last, None, last - 1, None, last - 2, last - 2]
    assert set(w.checkpoint()["rejected_positions"][DS_TOPIC]) == {
        base64.b64encode(rid_bytes(r)).decode() for r in (last, last - 1)
    }


def test_a_keep_alive_at_the_rejected_position_does_not_save_it_again():
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=2)
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.org.keepalive.add(DS_TOPIC)  # it carries the last event's replay id
    w.invoke()
    assert replay_of(w, "data_stream") == last - 1


def test_a_keep_alive_at_the_rejected_position_does_not_count_as_its_event():
    """The event itself has not come again yet: it is still handled when it does."""
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=1)
    w.org.rejected_replay_ids.add(rid_bytes(last))
    kept = w.org.events[DS_TOPIC][:]
    w.org.events[DS_TOPIC].clear()  # not delivered in this run
    w.org.keepalive.add(DS_TOPIC)
    w.org.keepalive_id[DS_TOPIC] = last
    w.invoke()
    assert [p["read_again"] for p in w.checkpoint()["rejected_positions"][DS_TOPIC].values()] == [False]
    w.org.events[DS_TOPIC].extend(kept)
    w.invoke()
    assert len(w.pusher.runs) == 2
    assert DS_TOPIC not in w.checkpoint()["replay_ids"] and w.checkpoint()["anchors"][DS_TOPIC] == 0


@pytest.mark.parametrize("rejected_kept", [1, 2])
def test_an_event_from_before_the_run_is_collected_when_only_rejected_events_are_kept(rejected_kept):
    """The rejected run receives nothing; the next one receives only events at rejected positions. With no
    position to save, the channel must not be taken for a new one, which skips older events."""
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=rejected_kept)
    w.org.rejected_replay_ids |= {rid_bytes(last - i) for i in range(rejected_kept)}
    for _ in range(rejected_kept - 1):
        w.invoke()  # goes back to the event before, which is rejected next
    w.org.first_delay[DS_TOPIC] = 30.0
    w.invoke()
    assert DS_TOPIC not in w.checkpoint()["replay_ids"]
    w.org.first_delay.clear()
    w.invoke()
    late = w.org.publish("data_stream", ds_event(9), created_ms=int((time.time() - 300) * 1000))
    w.invoke()  # after a pause: the event is 5 minutes old
    assert w.pusher.runs[-1]["run_source_id"] == f"{DS_ID}:{T0 + 9000}" and replay_of(w, "data_stream") == late


def test_a_rejection_keeps_the_anchor_of_a_new_channel():
    """Only events from before the collector first ran were read: the re-read must skip them again."""
    w = World(jobs=JOBS)
    for i in (1, 2):
        last = w.org.publish("data_stream", ds_event(i), created_ms=int((time.time() - 3600) * 1000))
    w.invoke()  # first install
    anchor = w.checkpoint()["anchors"][DS_TOPIC]
    assert anchor > 0 and replay_of(w, "data_stream") == last
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.invoke()
    assert w.pusher.runs == [] and w.checkpoint()["anchors"][DS_TOPIC] == anchor
    assert replay_of(w, "data_stream") == last - 1


def test_a_save_in_the_middle_of_the_rejected_run_does_not_make_the_channel_a_new_one(monkeypatch):
    """Runs of another channel are pushed and saved before the re-read delivers anything; the next push fails."""
    monkeypatch.setattr(handler_module, "BATCH_LIMIT", 1)
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=1)
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.org.first_delay.update({DS_TOPIC: 30.0, TOPICS["data_graph"]: 0.3})  # the rejection comes first
    _publish_state(w, "data_graph", 100)
    _publish_state(w, "data_graph", 50, done=True)
    w.pusher.fail_on = {w.pusher.calls + 2}
    assert w.invoke()["status"] == "push_failed"
    assert DS_TOPIC not in w.checkpoint()["replay_ids"] and w.checkpoint()["anchors"][DS_TOPIC] == 0
    w.org.first_delay.clear()
    w.org.publish("data_stream", ds_event(9), created_ms=int((time.time() - 300) * 1000))
    _expire_push_backoff(w)
    w.invoke()
    assert f"{DS_ID}:{T0 + 9000}" in {r["run_source_id"] for r in w.pusher.runs}


def test_a_failed_push_during_the_re_read_does_not_record_the_rejected_position():
    """The events after it are not collected yet: the next invocation starts the re-read again."""
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=2)
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.org.publish("data_stream", ds_event(3))
    w.pusher.fail_on = {w.pusher.calls + 1}
    assert w.invoke()["status"] == "push_failed"
    assert replay_of(w, "data_stream") == last and w.checkpoint()["rejected_positions"] == {}
    _expire_push_backoff(w)
    w.invoke()
    assert w.pusher.runs[-1]["run_source_id"] == f"{DS_ID}:{T0 + 3000}"


@pytest.mark.parametrize("saved_age_h", [1.5, 30])
def test_reading_the_rejected_position_again_does_not_age_the_read_time(saved_age_h, caplog):
    """Its event is old, but the channel is still read to its end every minute."""
    w = World(jobs=JOBS)
    seed(w)
    old_ms = int((time.time() - 40 * 3600) * 1000)
    w.org.publish("data_stream", ds_event(1), created_ms=old_ms)
    last = w.org.publish("data_stream", ds_event(2), created_ms=old_ms + 1000)
    w.invoke()
    saved = time.time() - saved_age_h * 3600
    w.s3.put_json("checkpoint.json", {**w.checkpoint(), "read_at": {DS_TOPIC: _iso(saved)}})
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.invoke()
    assert _read_at(w, "data_stream") == pytest.approx(saved, abs=0.01)  # neither older nor newer yet
    w.invoke()  # only the event at the rejected position again
    read_at = _read_at(w, "data_stream")
    assert time.time() - read_at < 60


def test_the_read_time_is_refreshed_after_a_re_read_cut_by_the_read_budget(caplog):
    """The cut read drops the time and the next one gives the old time of the last event: the runs that only
    receive the event at the rejected position again must make it current, or an expiry looks like a gap."""
    w = World(jobs=JOBS)
    seed(w)
    _publish_backlog(w, 150, hours_ago=3)
    w.invoke()
    last = replay_of(w, "data_stream")
    w.s3.put_json("checkpoint.json", {**w.checkpoint(), "read_at": {DS_TOPIC: _iso(time.time() - 90)}})
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.cfg.read_budget_seconds, w.cfg.quiet_seconds = 1.0, 30.0
    w.org.batch_gap[DS_TOPIC] = 60.0
    assert w.invoke()["read"] == "budget"
    assert _read_at(w, "data_stream") is None
    w.cfg.quiet_seconds = 0.2
    w.invoke()  # reaches the rejected position
    assert time.time() - _read_at(w, "data_stream") > 2.9 * 3600  # not newer than the last event read
    w.invoke()  # receives only that event again
    assert time.time() - _read_at(w, "data_stream") < 60
    w.org.rejected_replay_ids.add(rid_bytes(last - 1))  # this position expires too
    caplog.clear()
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert _summary_counters(caplog)["replay"]["expired_after_quiet"] == 1
    assert not _summary_counters(caplog)["errors"]


def test_a_re_read_that_pauses_at_an_older_rejected_position_gives_no_newer_read_time():
    """The history after it is not read again yet, so the time must not pass the last event read."""
    w = World(jobs=JOBS)
    seed(w)
    _publish_backlog(w, 150, hours_ago=3)
    w.invoke()
    last = replay_of(w, "data_stream")
    older = {"at": _iso(time.time() - 3600), "read_again": True}
    w.s3.put_json(
        "checkpoint.json",
        {
            **w.checkpoint(),
            "read_at": {DS_TOPIC: _iso(time.time() - 5400)},
            "rejected_positions": {DS_TOPIC: {base64.b64encode(rid_bytes(100)).decode(): older}},
        },
    )
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.org.batch_gap[DS_TOPIC] = 1.0  # the first batch ends at the older rejected position
    w.invoke()
    assert replay_of(w, "data_stream") == 99
    assert time.time() - _read_at(w, "data_stream") > 2.9 * 3600


def test_a_new_undecodable_event_after_the_repeated_one_gives_no_newer_read_time():
    w = World(jobs=JOBS)
    seed(w)
    _publish_backlog(w, 2, hours_ago=3)
    w.invoke()
    w.org.rejected_replay_ids.add(rid_bytes(replay_of(w, "data_stream")))
    w.invoke()
    w.invoke()  # receives only the event at the rejected position
    w.s3.put_json("checkpoint.json", {**w.checkpoint(), "read_at": {DS_TOPIC: _iso(time.time() - 5400)}})
    w.org.events[DS_TOPIC].append((w.org._next, b"\xff\xff\xff"))  # not valid Avro
    w.org._next += 1
    w.invoke()
    assert replay_of(w, "data_stream") == w.org._next - 1
    assert time.time() - _read_at(w, "data_stream") > 1.4 * 3600


def test_a_rejected_position_whose_event_expired_does_not_age_the_read_time_of_a_later_re_read(caplog):
    """A quiet expiry leaves a remembered position whose event never comes again."""
    w = World(jobs=JOBS)
    seed(w)
    w.org.rejected_replay_ids.add(rid_bytes(0))
    w.invoke()  # the quiet expiry
    created = int((time.time() - 60 * 3600) * 1000)
    w.org.publish("data_stream", ds_event(1), created_ms=created)
    last = w.org.publish("data_stream", ds_event(2), created_ms=created + 1000)
    w.invoke()
    saved = time.time() - 120
    w.s3.put_json("checkpoint.json", {**w.checkpoint(), "read_at": {DS_TOPIC: _iso(saved)}})
    assert [p["read_again"] for p in w.checkpoint()["rejected_positions"][DS_TOPIC].values()] == [False]
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.invoke()
    assert _read_at(w, "data_stream") == pytest.approx(saved, abs=0.01)
    w.org.rejected_replay_ids.add(rid_bytes(last - 1))
    caplog.clear()
    with caplog.at_level(logging.INFO):
        w.invoke()
    counters = _summary_counters(caplog)
    assert counters["replay"] == {"expired_after_quiet": 1, "reread_events": 2} and not counters["errors"]


def test_the_latest_rejected_position_is_the_last_one_added_whatever_its_time():
    """Two rejections can have the same time, or the clock can step back between them."""
    w = World(jobs=JOBS)
    seed(w)
    created = int((time.time() - 60 * 3600) * 1000)
    w.org.publish("data_stream", ds_event(1), created_ms=created)
    last = w.org.publish("data_stream", ds_event(2), created_ms=created + 1000)
    w.invoke()
    saved = time.time() - 120
    expired = {base64.b64encode(rid_bytes(0)).decode(): {"at": _iso(time.time() + 60), "read_again": False}}
    w.s3.put_json(
        "checkpoint.json",
        {**w.checkpoint(), "read_at": {DS_TOPIC: _iso(saved)}, "rejected_positions": {DS_TOPIC: expired}},
    )
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.invoke()
    assert _read_at(w, "data_stream") == pytest.approx(saved, abs=0.01)


def test_old_and_malformed_rejected_positions_are_forgotten():
    w = World(jobs=JOBS)
    now = time.time()
    keep = {"at": _iso(now - 3 * 86400), "read_again": True}
    old = {"at": _iso(now - 5 * 86400), "read_again": True}
    seed(
        w,
        rejected_positions={
            DS_TOPIC: {"a2VlcA==": keep, "b2xk": old, "YmFk": "fake", "YmFkMg==": {"at": 1}},
            TOPICS["data_graph"]: ["fake"],
            "/event/Fake__e": {"a2VlcA==": keep},
        },
    )
    w.org.publish("data_stream", ds_event(1))
    assert w.invoke()["status"] == "ok"
    assert w.checkpoint()["rejected_positions"] == {DS_TOPIC: {"a2VlcA==": keep}}
    seed(w, rejected_positions=["fake"])
    assert w.invoke()["status"] == "ok"


def test_a_second_rejection_sends_the_end_of_the_run_again_too():
    """The second re-read shows the run as in progress again, so its end must follow again."""
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.org.publish("data_stream", ds_event(2, status="IN_PROGRESS"))
    last = w.org.publish("data_stream", ds_event(2))  # the end of the same run
    w.invoke()
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.invoke()
    assert replay_of(w, "data_stream") == last - 1
    w.org.rejected_replay_ids.add(rid_bytes(last - 1))
    for _ in range(3):
        w.invoke()
    assert [r["status"] for r in w.pusher.runs] == ["success", "in_progress", "success"] * 3


def test_an_event_delivered_again_at_a_rejected_position_proves_the_token():
    w = World(jobs=JOBS)
    _busy_then_silence(w)
    w.org.rejected_replay_ids.add(rid_bytes(w.org.events[DS_TOPIC][-1][0]))
    for _ in range(6):  # past the silence that leads to a check
        assert _run(w)["token_check"] == "skipped_events_recent"
    assert w.sfdc.calls == []


def test_the_number_of_rejected_positions_remembered_is_the_one_in_the_guide():
    assert handler_module.MAX_REJECTED_POSITIONS == 200


def test_rejected_positions_keep_the_newest_past_the_cap(monkeypatch, caplog):
    monkeypatch.setattr(handler_module, "MAX_REJECTED_POSITIONS", 2)
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=5)
    w.org.rejected_replay_ids |= {rid_bytes(last - i) for i in range(3)}
    for _ in range(2):
        w.invoke()
    assert "too many rejected positions" not in caplog.text  # full, but none forgotten yet
    caplog.clear()
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert "too many rejected positions" in caplog.text
    assert _summary_counters(caplog)["replay"]["rejected_positions_full"] == 1
    assert set(w.checkpoint()["rejected_positions"][DS_TOPIC]) == {
        base64.b64encode(rid_bytes(last - i)).decode() for i in (1, 2)
    }


def test_a_position_rejected_again_counts_as_the_newest_past_the_cap(monkeypatch):
    monkeypatch.setattr(handler_module, "MAX_REJECTED_POSITIONS", 2)
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=5)
    again, other, before = (base64.b64encode(rid_bytes(i)).decode() for i in (last, last - 3, last - 1))
    remembered = {
        again: {"at": _iso(time.time() - 7200), "read_again": True},
        other: {"at": _iso(time.time() - 3600), "read_again": True},
    }
    w.s3.put_json("checkpoint.json", {**w.checkpoint(), "rejected_positions": {DS_TOPIC: remembered}})
    w.org.rejected_replay_ids |= {rid_bytes(last), rid_bytes(last - 1)}
    w.invoke()
    assert list(w.checkpoint()["rejected_positions"][DS_TOPIC]) == [other, again]
    w.invoke()  # the event before is rejected too: past the cap
    assert list(w.checkpoint()["rejected_positions"][DS_TOPIC]) == [again, before]


def test_past_the_cap_a_new_event_is_still_collected_and_ends_the_re_reads(monkeypatch):
    monkeypatch.setattr(handler_module, "MAX_REJECTED_POSITIONS", 2)
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=6)
    w.org.rejected_replay_ids |= {rid_bytes(last - i) for i in range(5)}
    for _ in range(7):
        w.invoke()
    new = w.org.publish("data_stream", ds_event(7))
    w.invoke()
    assert w.pusher.runs[-1]["run_source_id"] == f"{DS_ID}:{T0 + 7000}" and replay_of(w, "data_stream") == new
    w.org.subscribes.clear()
    w.invoke()
    assert _subscribed_from(w) == [new]


def test_a_re_read_delivered_only_in_the_next_run_is_counted_there(caplog):
    """The rejected run received nothing in time, so the next one reads the history from EARLIEST."""
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=3)
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.org.first_delay[DS_TOPIC] = 30.0
    w.invoke()
    assert DS_TOPIC not in w.checkpoint()["replay_ids"]
    w.org.first_delay.clear()
    caplog.clear()
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert _summary_counters(caplog)["replay"] == {"reread_events": 3}
    lines = _reread_lines(caplog)
    assert len(lines) == 1 and lines[0].complete is True
    assert replay_of(w, "data_stream") == last - 1


def test_a_possible_gap_is_not_reported_as_a_re_read(caplog):
    """No read time: the collector cannot tell old events from new ones, so it counts nothing."""
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1))
    w.org.rejected_replay_ids.add(rid_bytes(0))
    with caplog.at_level(logging.INFO):
        w.invoke()
    counters = _summary_counters(caplog)
    assert counters["errors"]["replay_id_invalid"] == 3 and not counters["replay"]
    assert not _reread_lines(caplog)


def test_a_re_read_stopped_by_the_read_budget_says_it_continues(caplog):
    w = World(jobs=JOBS)
    last = _quiet_channel_with_retained_history(w, n=150)
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.cfg.read_budget_seconds = 2.0
    w.org.batch_gap[DS_TOPIC] = 60.0  # the second batch never comes within the run (the stop ends the wait)
    w.cfg.quiet_seconds = 30.0  # and the pause before it is not taken for the channel's end
    with caplog.at_level(logging.INFO):
        summary = w.invoke()
    assert summary["read"] == "budget"
    lines = _reread_lines(caplog)
    assert len(lines) == 1 and lines[0].reread_events == 100 and lines[0].complete is False
    assert "continues" in lines[0].getMessage()
    assert _summary_counters(caplog)["replay"]["reread_events"] == 100
    # The rest of the re-read is not counted: the count is a lower bound (documented).
    caplog.clear()
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert replay_of(w, "data_stream") == last - 1  # the rejected position is not saved again
    assert not _reread_lines(caplog) and not _summary_counters(caplog)["replay"]


# --- Data Graph and Search Index runs around a rejected position ----------------------------------------

STATE_CHANGE_CHANNELS = pytest.mark.parametrize("channel", ["data_graph", "search_index"])


def _state_change(channel: str, status: str, at_ms: int) -> dict:
    """An event of a Data Graph or Search Index; its time field is the time of this status change."""
    if channel == "data_graph":
        tags = json.dumps({"cdp.owner": "DATA_GRAPH", "cdp.dg.name": DG_NAME})
        return {"Tags": tags, "LastRunStatus": status, "LastRunTime": at_ms, "EventCreationDate": at_ms + 500}
    return {"ApiName": SI_NAME, "RuntimeStatus": status, "IndexRefreshedOn": at_ms, "EventCreationDate": at_ms + 500}


def _publish_state(w: World, channel: str, seconds_ago: float, done: bool = False) -> int:
    status = {"data_graph": "SUCCESS", "search_index": "READY"}[channel] if done else "PENDING"
    at_ms = int((time.time() - seconds_ago) * 1000)
    return w.org.publish(channel, _state_change(channel, status, at_ms), created_ms=at_ms + 500)


def _finished_run(w: World, channel: str) -> tuple[int, str]:
    """Collect one run that opened and closed; return its last replay id and its run id."""
    _publish_state(w, channel, 900)
    last = _publish_state(w, channel, 600, done=True)
    w.invoke()
    assert [r["status"] for r in w.pusher.runs] == ["in_progress", "success"]
    (run_id,) = {r["run_source_id"] for r in w.pusher.runs}
    return last, run_id


@STATE_CHANGE_CHANNELS
def test_a_finished_run_is_sent_again_once_and_whole(channel):
    """Never its opening event alone, which would show the run as in progress."""
    w = World(jobs=JOBS)
    seed(w)
    last, run_id = _finished_run(w, channel)
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.org.subscribes.clear()
    for _ in range(5):
        w.invoke()
    assert [r["status"] for r in w.pusher.runs] == ["in_progress", "success"] * 2
    assert {r["run_source_id"] for r in w.pusher.runs} == {run_id} and w.checkpoint()["open_runs"] == {}
    assert _subscribed_from(w, TOPICS[channel]) == [last, None] + [last - 1] * 4


@pytest.mark.parametrize("gap_s", [5, 300])
@pytest.mark.parametrize("rejected_back", [0, 1, 2])
@STATE_CHANGE_CHANNELS
def test_wherever_the_rejected_position_falls_each_run_keeps_its_id_and_status(channel, rejected_back, gap_s):
    """The position can be an opening or a closing event, of the last run or the one before."""
    w = World(jobs=JOBS)
    seed(w)
    start = 10 * gap_s + 100
    first = int((time.time() - start) * 1000)
    ids = [_publish_state(w, channel, start)]
    at_ms = int((time.time() - start + gap_s) * 1000)
    ids.append(w.org.publish(channel, _state_change(channel, "FAILED", at_ms), created_ms=at_ms + 500))
    second = int((time.time() - start + 2 * gap_s) * 1000)
    ids.append(_publish_state(w, channel, start - 2 * gap_s))
    # Read up to the rejected position only: the rest is published after it.
    later = w.org.events[TOPICS[channel]][3 - rejected_back :]
    del w.org.events[TOPICS[channel]][3 - rejected_back :]
    w.invoke()
    w.org.rejected_replay_ids.add(rid_bytes(ids[2 - rejected_back]))
    for _ in range(3):
        w.invoke()
    w.org.events[TOPICS[channel]].extend(later)
    w.invoke()
    _publish_state(w, channel, start - 3 * gap_s, done=True)
    w.invoke()
    final = {r["run_source_id"]: r["status"] for r in w.pusher.runs}
    assert sorted(final.values()) == ["failed", "success"] and w.checkpoint()["open_runs"] == {}
    by_start = sorted(final.items(), key=lambda kv: int(kv[0].split(":")[1]))
    assert [s for _, s in by_start] == ["failed", "success"]
    assert (
        abs(int(by_start[0][0].split(":")[1]) - first) < 1000 and abs(int(by_start[1][0].split(":")[1]) - second) < 1000
    )


@STATE_CHANGE_CHANNELS
def test_a_run_open_at_the_rejection_is_closed_under_its_own_id(channel):
    w = World(jobs=JOBS)
    seed(w)
    opened = _publish_state(w, channel, 900)
    w.invoke()
    w.org.rejected_replay_ids.add(rid_bytes(opened))
    _publish_state(w, channel, 600, done=True)
    w.invoke()
    assert [r["status"] for r in w.pusher.runs] == ["in_progress", "success"]
    assert len({r["run_source_id"] for r in w.pusher.runs}) == 1


@STATE_CHANGE_CHANNELS
def test_a_quiet_channel_of_an_earlier_version_is_rejected_only_once(channel):
    """No last event time and nothing kept: the rejected position is dropped all the same."""
    w = World(jobs=JOBS)
    seed(w)
    w.org.rejected_replay_ids.add(rid_bytes(0))
    for _ in range(3):
        w.invoke()
    assert _subscribed_from(w, TOPICS[channel]) == [0, None, None, None]
    assert w.checkpoint()["anchors"][TOPICS[channel]] == 0
    _publish_state(w, channel, 600)  # older than any first-run limit
    w.invoke()
    assert len(w.pusher.runs) == 1


@STATE_CHANGE_CHANNELS
def test_an_event_published_after_a_re_read_that_ends_at_the_rejected_position_is_collected(channel):
    w = World(jobs=JOBS)
    seed(w)
    last, _ = _finished_run(w, channel)
    w.org.events[TOPICS[channel]].pop(0)  # the rejected position is the only event kept
    w.org.rejected_replay_ids.add(rid_bytes(last))
    w.invoke()
    _publish_state(w, channel, 120)  # before the next invocation, by more than a first run allows
    w.invoke()
    assert w.pusher.runs[-1]["status"] == "in_progress"


def _read_at(world: World, channel: str) -> float | None:
    value = (world.checkpoint().get("read_at") or {}).get(TOPICS[channel])
    return handler_module._ts(value)


def _summary_counters(caplog) -> dict:
    return _summary_line(caplog)["counters"]


def test_a_collector_paused_longer_than_the_threshold_still_reports_the_gap(caplog):
    w = World(jobs=JOBS)
    last_read = time.time() - QUIET_EXPIRY_MAX_SECONDS - 60
    seed(w, read_at={t: _iso(last_read) for t in TOPICS.values()})
    w.org.rejected_replay_ids.add(rid_bytes(0))
    with caplog.at_level(logging.INFO):
        w.invoke()
    lines = _replay_lines(caplog)
    assert [r.levelno for r in lines] == [logging.ERROR] * 3
    assert all("(gap)" in r.getMessage() for r in lines)
    assert all(r.last_read_age_s >= QUIET_EXPIRY_MAX_SECONDS for r in lines)
    counters = _summary_counters(caplog)
    assert counters["errors"]["replay_id_invalid"] == 3 and not counters["replay"]
    assert [p for t, _, p in w.org.subscribes if t == DS_TOPIC] == [2, 1]  # still resumes from EARLIEST


def test_a_checkpoint_without_read_times_reports_a_rejected_replay_id_as_a_gap_then_records_them(caplog):
    w = World(jobs=JOBS)
    seed(w)  # saved by an earlier version: no read_at
    assert "read_at" not in w.checkpoint()
    w.org.rejected_replay_ids.add(rid_bytes(0))
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert [r.levelno for r in _replay_lines(caplog)] == [logging.ERROR] * 3
    assert _summary_counters(caplog)["errors"]["replay_id_invalid"] == 3
    assert "read_at" not in w.checkpoint() or not w.checkpoint()["read_at"]  # nothing proved yet
    w.org.publish("data_stream", ds_event(1))
    w.invoke()
    assert abs(time.time() - _read_at(w, "data_stream")) < 60  # the first event proves the channel


def test_a_quiet_channel_records_its_read_time_at_most_once_an_hour():
    w = World(jobs=JOBS)
    ten_minutes_ago = time.time() - 600
    seed(w, read_at={t: _iso(ten_minutes_ago) for t in TOPICS.values()})
    w.invoke()
    w.s3.puts.clear()
    w.invoke()
    assert _read_at(w, "data_stream") == pytest.approx(ten_minutes_ago, abs=1)
    assert w.s3.puts == []  # quiet invocations don't rewrite the checkpoint
    ninety_minutes_ago = time.time() - 5400
    w.s3.put_json("checkpoint.json", {**w.checkpoint(), "read_at": {DS_TOPIC: _iso(ninety_minutes_ago)}})
    w.invoke()
    assert abs(time.time() - _read_at(w, "data_stream")) < 60


def test_a_read_time_in_the_future_is_replaced():
    w = World(jobs=JOBS)
    seed(w, read_at={DS_TOPIC: _iso(time.time() + 7200)})  # the clock went back
    w.org.publish("data_stream", ds_event(1))  # proves the position
    w.invoke()
    assert abs(time.time() - _read_at(w, "data_stream")) < 60


def test_a_silent_read_does_not_replace_a_read_time_in_the_future():
    w = World(jobs=JOBS)
    future = time.time() + 7200
    seed(w, read_at={t: _iso(future) for t in TOPICS.values()})
    w.invoke()  # silent: proves nothing
    assert _read_at(w, "data_stream") == pytest.approx(future, abs=1)


@pytest.mark.parametrize(
    "age_h, refreshed",
    [(1.5, True), (3, False), (47, False)],
    ids=["running_refreshes", "after_a_3h_pause_kept", "after_a_47h_pause_kept"],
)
def test_a_silent_read_refreshes_the_read_time_only_while_the_collector_runs(age_h, refreshed):
    """After a pause the position may have expired silently: the time from before the pause is kept."""
    w = World(jobs=JOBS)
    saved = time.time() - age_h * 3600
    seed(w, read_at={t: _iso(saved) for t in TOPICS.values()})
    w.invoke()
    w.invoke()
    if refreshed:
        assert abs(time.time() - _read_at(w, "data_stream")) < 60
    else:
        assert _read_at(w, "data_stream") == pytest.approx(saved, abs=1)


def test_a_rejection_after_a_short_pause_is_still_a_quiet_channel(caplog):
    """Last read before a 3 h pause, rejected 10 h after resuming: everything since is retained."""
    w = World(jobs=JOBS)
    seed(w, read_at={t: _iso(time.time() - 13 * 3600) for t in TOPICS.values()})
    w.invoke()  # silent: keeps the time from before the pause
    w.org.rejected_replay_ids.add(rid_bytes(0))
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert [r.levelno for r in _replay_lines(caplog)] == [logging.WARNING] * 3


def test_a_read_stopped_by_the_budget_drops_the_read_time():
    """The position may be inside a backlog; a kept time could later be refreshed while still behind."""
    w = World(jobs=JOBS, read_budget_seconds=0.5)
    ninety_minutes_ago = time.time() - 5400  # a read to the end would refresh it
    seed(w, read_at={t: _iso(ninety_minutes_ago) for t in TOPICS.values()})
    w.org.endless.add(DS_TOPIC)
    w.org.endless_event = ds_event(1, uuid="fake-unknown-stream")
    w.invoke()
    assert replay_of(w, "data_stream") > 0  # the position moved
    assert _read_at(w, "data_stream") is None
    # Not found drained before the budget (the busy channel kept the handler busy): kept, not refreshed.
    assert _read_at(w, "search_index") == pytest.approx(ninety_minutes_ago, abs=1)


def test_a_read_time_in_the_future_is_not_trusted(caplog):
    w = World(jobs=JOBS)
    seed(w, read_at={t: _iso(time.time() + 7200) for t in TOPICS.values()})
    w.org.rejected_replay_ids.add(rid_bytes(0))
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert [r.levelno for r in _replay_lines(caplog)] == [logging.ERROR] * 3


def test_a_failed_subscription_does_not_advance_the_read_time():
    w = World(jobs=JOBS)
    ninety_minutes_ago = time.time() - 5400
    seed(w, read_at={t: _iso(ninety_minutes_ago) for t in TOPICS.values()})
    w.org.unavailable.add(DS_TOPIC)
    summary = w.invoke()
    assert summary["status"] == "read_error"
    assert _read_at(w, "data_stream") == pytest.approx(ninety_minutes_ago, abs=1)
    assert abs(time.time() - _read_at(w, "search_index")) < 60  # the other channels were read to their end


def test_a_read_stopped_by_the_budget_does_not_advance_the_read_time():
    """A backlog not read to its end proves nothing about the age of the events after the position."""
    w = World(jobs=JOBS, read_budget_seconds=0.5)
    two_hours_ago = time.time() - 7200
    seed(w, read_at={t: _iso(two_hours_ago) for t in TOPICS.values()})
    w.org.endless.add(DS_TOPIC)
    w.org.endless_event = ds_event(1, uuid="fake-unknown-stream")
    w.invoke()
    assert replay_of(w, "data_stream") > 0  # the position moved
    assert _read_at(w, "data_stream") is None  # dropped, never advanced


def test_a_read_from_earliest_after_a_rejection_stopped_by_the_budget_drops_the_read_time(caplog):
    """After a rejection the position restarts in the retained backlog, which can be older than the time."""
    w = World(jobs=JOBS, read_budget_seconds=0.5)
    ninety_minutes_ago = time.time() - 5400
    seed(w, read_at={t: _iso(ninety_minutes_ago) for t in TOPICS.values()})
    w.org.rejected_replay_ids.add(rid_bytes(0))
    w.org.endless.add(DS_TOPIC)
    w.org.endless_event = ds_event(1, uuid="fake-unknown-stream")
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert [r.levelno for r in _replay_lines(caplog)] == [logging.WARNING] * 3
    assert replay_of(w, "data_stream") > 0
    assert _read_at(w, "data_stream") is None


def test_a_read_without_a_saved_position_stopped_by_the_budget_drops_the_read_time():
    """A channel with a time but no position reads from EARLIEST: the same as after a rejection."""
    w = World(jobs=JOBS, read_budget_seconds=0.5)
    ninety_minutes_ago = time.time() - 5400
    seed(w, read_at={t: _iso(ninety_minutes_ago) for t in TOPICS.values()})
    checkpoint = w.s3.json("checkpoint.json")
    del checkpoint["replay_ids"][DS_TOPIC]
    w.s3.put_json("checkpoint.json", checkpoint)
    w.org.endless.add(DS_TOPIC)
    w.org.endless_event = ds_event(1, uuid="fake-unknown-stream")
    w.invoke()
    assert DS_TOPIC in w.checkpoint()["replay_ids"]
    assert _read_at(w, "data_stream") is None


def test_a_failed_push_keeps_the_committed_read_time():
    w = World(jobs=JOBS)
    two_hours_ago = time.time() - 7200
    seed(w, read_at={t: _iso(two_hours_ago) for t in TOPICS.values()})
    w.org.publish("data_stream", ds_event(1))
    w.pusher.fail_on.add(1)
    w.invoke()
    assert replay_of(w, "data_stream") == 0
    assert _read_at(w, "data_stream") == pytest.approx(two_hours_ago, abs=1)


def test_a_failed_save_keeps_the_saved_position_and_read_time(caplog):
    w = World(jobs=JOBS)
    two_hours_ago = time.time() - 7200
    seed(w, read_at={t: _iso(two_hours_ago) for t in TOPICS.values()})
    w.org.rejected_replay_ids.add(rid_bytes(0))
    w.s3.fail_put_keys.add("state/checkpoint.json")
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert [r.levelno for r in _replay_lines(caplog)] == [logging.WARNING] * 3
    assert replay_of(w, "data_stream") == 0 and _read_at(w, "data_stream") == pytest.approx(two_hours_ago, abs=1)
    # The next invocation sees the same state and decides the same way.
    w.s3.fail_put_keys.clear()
    caplog.clear()
    with caplog.at_level(logging.INFO):
        w.invoke()
    assert [r.levelno for r in _replay_lines(caplog)] == [logging.WARNING] * 3
    assert TOPICS["data_stream"] not in w.checkpoint()["replay_ids"]
    # The silent read from EARLIEST proves nothing: the time from before stays.
    assert _read_at(w, "data_stream") == pytest.approx(two_hours_ago, abs=1)


def test_a_pass_cut_short_by_the_hard_deadline_records_no_read_time(monkeypatch):
    """Events may be left unhandled in the queue: no channel's read time moves, even one read to its end."""
    from tests import fakes

    w = World(jobs=JOBS)
    seed(w)  # no read time: a proven read would arm one
    w.org.publish(
        "data_graph", {"DataTransformDevName": "x", "LastRunStatus": "SUCCESS", "Tags": "null", "EventCreationDate": T0}
    )  # read to its end with a response
    w.org.first_delay[DS_TOPIC] = 20.0
    monkeypatch.setattr(fakes.FakeCall, "cancel", lambda self: None)  # this stream ignores cancel
    summary = w.invoke(remaining_seconds=18.0)
    assert summary["read"] == "hard_deadline"
    assert replay_of(w, "data_graph") > 0  # saved
    assert not w.checkpoint().get("read_at")


def test_a_response_on_an_earlier_subscription_is_no_proof_for_the_next():
    """Each subscription proves its own position: a keep-alive before a re-login does not count after it."""
    import queue

    from app.counters import Counters
    from app.pubsub import ChannelReader
    from tests import fakes

    class Sfdc:
        def grpc_metadata(self):
            return (("accesstoken", "fake-token"),)

        def pubsub_refused(self, access_token):
            return True

    class KeepAliveThenRefused:
        def cancel(self):
            pass

        def __iter__(self):
            yield SimpleNamespace(events=[], latest_replay_id=rid_bytes(5), pending_num_requested=1)
            raise RpcError(fakes.grpc.StatusCode.UNAUTHENTICATED, "bad token")

    org = fakes.FakeOrg()

    class Stub:
        calls = 0

        def Subscribe(self, requests, metadata):
            next(iter(requests))
            self.calls += 1
            return KeepAliveThenRefused() if self.calls == 1 else fakes.FakeCall(org, DS_TOPIC, None)

    stub = Stub()
    reader = ChannelReader(stub, Sfdc(), "data_stream", DS_TOPIC, None, queue.Queue(), Counters())
    reader.replay_id = rid_bytes(4)  # from a saved position
    reader.start()
    deadline = time.monotonic() + 5
    while stub.calls < 2 and time.monotonic() < deadline:
        time.sleep(0.01)
    reader.cancel_drained()
    reader.join(timeout=2)
    assert stub.calls == 2 and reader.error is None
    assert not reader.position_proven


def test_channels_due_at_different_times_are_refreshed_together():
    """One checkpoint write an hour for all channels, not one per channel."""
    w = World(jobs=JOBS)
    seed(
        w,
        read_at={
            DS_TOPIC: _iso(time.time() - 5400),
            TOPICS["search_index"]: _iso(time.time() - 600),
            TOPICS["data_graph"]: _iso(time.time() - 1200),
        },
    )
    w.invoke()
    times = [_read_at(w, channel) for channel in TOPICS]
    assert all(abs(time.time() - t) < 60 for t in times)


# --- the read time is bounded by the events read ---------------------------------------------------


def _publish_backlog(w: World, n: int, hours_ago: float) -> None:
    created = int((time.time() - hours_ago * 3600) * 1000)
    for i in range(n):
        w.org.publish("data_stream", ds_event(i + 1), created_ms=created + i)


@pytest.mark.parametrize("rejected_first", [True, False], ids=["after_a_rejection", "without_a_rejection"])
def test_a_delivery_gap_inside_a_backlog_does_not_give_a_fresh_read_time(rejected_first, caplog):
    """A pause in delivery looks like the end of the channel; the read time must come from the events read.

    The retained backlog is 60 h old. The first batch arrives, then delivery pauses longer than the
    quiet time, so the channel looks drained in the middle of the backlog. If the position then expires
    (a stall), the next rejection must be reported as a possible gap.
    """
    w = World(jobs=JOBS)
    if rejected_first:  # 100 h pause: the saved position expired
        seed(w, read_at={t: _iso(time.time() - 100 * 3600) for t in TOPICS.values()})
        w.org.rejected_replay_ids.add(rid_bytes(0))
    else:  # 60 h outage: the saved position is still kept
        seed(w, read_at={t: _iso(time.time() - 60 * 3600) for t in TOPICS.values()})
    _publish_backlog(w, 150, hours_ago=60)
    w.org.batch_gap[DS_TOPIC] = 1.0
    w.invoke()
    assert replay_of(w, "data_stream") == 100  # mid-backlog
    assert time.time() - _read_at(w, "data_stream") > 59 * 3600  # never newer than the last event read
    w.org.batch_gap.clear()
    w.org.rejected_replay_ids.add(rid_bytes(100))  # the stall: the mid-backlog position expires
    caplog.clear()
    with caplog.at_level(logging.INFO):
        w.invoke()
    ds_lines = [r for r in _replay_lines(caplog) if r.topic == DS_TOPIC]
    assert [r.levelno for r in ds_lines] == [logging.ERROR]


def test_a_live_event_gives_its_own_time_as_the_read_time():
    w = World(jobs=JOBS)
    seed(w)
    created = time.time() - 30
    w.org.publish("data_stream", ds_event(1), created_ms=int(created * 1000))
    w.invoke()
    assert _read_at(w, "data_stream") == pytest.approx(created, abs=0.01)


def test_a_keep_alive_after_the_events_gives_the_subscription_time():
    """A keep-alive is sent at the head of the channel: nothing after it was published before the read."""
    w = World(jobs=JOBS)
    seed(w)
    w.org.publish("data_stream", ds_event(1), created_ms=int((time.time() - 3600) * 1000))
    w.org.keepalive.add(DS_TOPIC)
    w.invoke()
    assert abs(time.time() - _read_at(w, "data_stream")) < 60


def test_an_undecodable_last_event_does_not_arm_the_read_time():
    w = World(jobs=JOBS)
    seed(w)
    w.org.events[DS_TOPIC].append((1, b"\xff\xff\xff"))  # not valid Avro
    w.org._next = 2
    w.invoke()
    assert replay_of(w, "data_stream") == 1
    assert _read_at(w, "data_stream") is None


def test_an_undecodable_last_event_falls_back_to_the_previous_event_time():
    w = World(jobs=JOBS)
    seed(w)
    created = time.time() - 600
    w.org.publish("data_stream", ds_event(1), created_ms=int(created * 1000))
    w.org.events[DS_TOPIC].append((w.org._next, b"\xff\xff\xff"))
    w.org._next += 1
    w.invoke()
    assert _read_at(w, "data_stream") == pytest.approx(created, abs=0.01)


def test_a_rejection_a_day_and_a_half_after_the_last_read_is_still_a_quiet_channel(caplog):
    """Pins the threshold above 40 h: a shorter one would report this quiet channel as a gap."""
    w = World(jobs=JOBS)
    seed(w, read_at={t: _iso(time.time() - 40 * 3600) for t in TOPICS.values()})
    w.org.rejected_replay_ids.add(rid_bytes(0))
    with caplog.at_level(logging.INFO):
        w.invoke()
    lines = _replay_lines(caplog)
    assert [r.levelno for r in lines] == [logging.WARNING] * 3
    assert all(40 * 3600 <= r.last_read_age_s < 40 * 3600 + 60 for r in lines)


def test_a_last_event_without_a_creation_time_keeps_the_saved_read_time():
    """Without a usable time for the last event read, the channel keeps the read time it had."""
    w = World(jobs=JOBS)
    ninety_minutes_ago = time.time() - 5400  # due for the hourly refresh
    seed(w, read_at={t: _iso(ninety_minutes_ago) for t in TOPICS.values()})
    w.org.events[DS_TOPIC].append((1, {**ds_event(1), "EventCreationDate": None}))  # no CreatedDate either
    w.org._next = 2
    w.invoke()
    assert replay_of(w, "data_stream") == 1
    assert _read_at(w, "data_stream") == pytest.approx(ninety_minutes_ago, abs=1)
    assert abs(time.time() - _read_at(w, "search_index")) < 60  # the refresh did run for the others


@pytest.mark.parametrize(
    ("response", "proven"),
    [
        (SimpleNamespace(events=[], latest_replay_id=b"", pending_num_requested=1), False),
        (SimpleNamespace(events=[], latest_replay_id=rid_bytes(4), pending_num_requested=1), True),
    ],
    ids=["empty_response", "keep_alive"],
)
def test_only_a_response_with_an_event_or_a_keep_alive_proves_the_position(response, proven):
    """An empty response carries nothing for the handler to read: it proves nothing."""
    import queue

    from app.counters import Counters
    from app.pubsub import ChannelReader

    class Sfdc:
        def grpc_metadata(self):
            return (("accesstoken", "fake-token"),)

    class OneResponse:
        def __init__(self):
            self.cancelled = threading.Event()

        def cancel(self):
            self.cancelled.set()

        def __iter__(self):
            yield response
            self.cancelled.wait()
            raise RpcError(grpc.StatusCode.CANCELLED)

    class Stub:
        def __init__(self):
            self.subscribed = threading.Event()

        def Subscribe(self, requests, metadata):
            next(iter(requests))
            self.subscribed.set()
            return OneResponse()

    stub = Stub()
    out: queue.Queue = queue.Queue()
    reader = ChannelReader(stub, Sfdc(), "data_stream", DS_TOPIC, None, out, Counters())
    reader.replay_id = rid_bytes(4)  # from a saved position
    reader.start()
    assert stub.subscribed.wait(5)
    deadline = time.monotonic() + 5
    while not reader.received_any and time.monotonic() < deadline:
        time.sleep(0.01)
    reader.cancel_drained()
    reader.join(timeout=2)
    assert reader.received_any and reader.error is None
    assert reader.position_proven is proven


# --- a read stopped before the end of a backlog ---------------------------------------------------


def _unknown_job_event(age_s: float) -> dict:
    ms = int((time.time() - age_s) * 1000)
    return {
        "DatastreamId": "fake-unknown-stream",
        "LastRunStatus": "SUCCESS",
        "StartExecutionTime": ms,
        "EventCreationDate": ms,
        "StatusReason": None,
    }


def test_a_read_stopped_inside_a_backlog_leaves_no_time_a_silent_read_could_refresh():
    """A kept time could be refreshed by a later silent read while unread, older events wait."""
    w = World(jobs=JOBS, read_budget_seconds=0.5, quiet_seconds=5.0)
    seed(w, read_at={t: _iso(time.time() - 100 * 60) for t in TOPICS.values()})
    created = time.time() - 95 * 60  # every event is newer than the saved time
    for _ in range(300):
        w.org.publish("data_stream", _unknown_job_event(95 * 60), created_ms=int(created * 1000))
    w.org.batch_gap[DS_TOPIC] = 3.0  # delivery pauses after the first batch: the budget ends the read
    w.invoke()
    assert replay_of(w, "data_stream") == 100
    assert _read_at(w, "data_stream") is None
    # The next pass gets its first response later than the first event wait: drained, nothing received.
    w.cfg.quiet_seconds = 0.2
    w.org.first_delay[DS_TOPIC] = 5.0
    w.invoke()
    assert replay_of(w, "data_stream") == 100  # 200 unread events after the position
    refreshed = _read_at(w, "data_stream")
    assert refreshed is None or refreshed <= created


def test_a_read_stopped_by_the_budget_records_no_time_newer_than_the_events_read():
    w = World(jobs=JOBS, read_budget_seconds=0.5)
    seed(w, read_at={t: _iso(time.time() - 5400) for t in TOPICS.values()})
    w.org.endless.add(DS_TOPIC)
    w.org.endless_event = _unknown_job_event(10 * 3600)
    w.invoke()
    t = _read_at(w, "data_stream")
    assert t is None or t <= time.time() - 10 * 3600 + 5


def test_events_on_an_earlier_subscription_of_the_pass_still_drop_the_time():
    """From EARLIEST: events, a re-login, then nothing before the budget ends. The pass did read events."""
    from app.handler import Deps
    from tests import fakes

    w = World(jobs=JOBS, read_budget_seconds=0.5, first_event_wait_seconds=5.0)
    seed(w, read_at={t: _iso(time.time() - 5400) for t in TOPICS.values()})
    checkpoint = w.s3.json("checkpoint.json")
    del checkpoint["replay_ids"][DS_TOPIC]
    w.s3.put_json("checkpoint.json", checkpoint)
    w.sfdc.token()
    w.sfdc.clock.advance(3600)  # an old token: a refusal logs in again

    class EventsThenRefused:
        def cancel(self):
            pass

        def __iter__(self):
            yield fakes._response([(n, _unknown_job_event(60 * 3600)) for n in range(1, 6)])
            raise RpcError(grpc.StatusCode.UNAUTHENTICATED, "bad token")

    org = w.org

    class Stub(fakes.FakeStub):
        ds_calls = 0

        def Subscribe(self, requests, metadata):
            first = next(iter(requests))
            if first.topic_name == DS_TOPIC:
                Stub.ds_calls += 1
                if Stub.ds_calls == 1:
                    return EventsThenRefused()
            return fakes.FakeCall(org, first.topic_name, 10**9)  # silent

    w.deps = lambda: Deps(w.cfg, w.sfdc, w.pusher, w.store, lambda: (Stub(org), lambda: None))
    w.invoke()
    assert Stub.ds_calls == 2
    assert replay_of(w, "data_stream") == 5  # inside the backlog read from EARLIEST
    assert _read_at(w, "data_stream") is None


def test_a_position_saved_mid_pass_after_a_rejection_does_not_keep_the_old_time_later(caplog):
    """A mid-pass save can commit a position inside the EARLIEST backlog with the old time when a later
    push fails; the next pass, stopped early inside that backlog, must not keep the time."""
    w = World(jobs=JOBS, quiet_seconds=1.0)
    seed(w, read_at={t: _iso(time.time() - 5400) for t in TOPICS.values()})
    for n in range(350):
        w.org.publish("data_stream", ds_event(n))
    w.org.rejected_replay_ids.add(rid_bytes(0))
    w.pusher.fail_on.add(2)
    with caplog.at_level(logging.INFO):
        w.invoke()
    p1 = replay_of(w, "data_stream")
    assert 0 < p1 < 350
    checkpoint = w.s3.json("checkpoint.json")
    checkpoint["push_retry_at"] = None  # the backoff is over
    w.s3.put_json("checkpoint.json", checkpoint)
    w.cfg.read_budget_seconds = 0.5
    w.cfg.quiet_seconds = 5.0
    w.org.batch_gap[DS_TOPIC] = 3.0
    w.invoke()
    assert replay_of(w, "data_stream") > p1
    assert _read_at(w, "data_stream") is None


def test_a_read_from_earliest_that_receives_nothing_before_the_budget_keeps_the_time():
    """Nothing read in the pass: the position did not move, so the time stays as it was."""
    w = World(jobs=JOBS, read_budget_seconds=0.5, first_event_wait_seconds=5.0)
    ninety_minutes_ago = time.time() - 5400
    seed(w, read_at={t: _iso(ninety_minutes_ago) for t in TOPICS.values()})
    checkpoint = w.s3.json("checkpoint.json")
    del checkpoint["replay_ids"][DS_TOPIC]
    w.s3.put_json("checkpoint.json", checkpoint)
    summary = w.invoke()  # nothing published: the first event wait outlasts the budget
    assert summary["read"] == "budget"
    assert DS_TOPIC not in w.checkpoint()["replay_ids"]
    assert _read_at(w, "data_stream") == pytest.approx(ninety_minutes_ago, abs=1)


def _relogin_world(first_call, **cfg):
    """A world whose data stream answers ``first_call`` on its first subscription, then nothing."""
    from app.handler import Deps
    from tests import fakes

    w = World(jobs=JOBS, **cfg)
    w.sfdc.token()
    w.sfdc.clock.advance(3600)  # an old token: a refusal logs in again
    org = w.org

    class Stub(fakes.FakeStub):
        ds_calls = 0

        def Subscribe(self, requests, metadata):
            first = next(iter(requests))
            if first.topic_name == DS_TOPIC:
                Stub.ds_calls += 1
                if Stub.ds_calls == 1:
                    return first_call
            return fakes.FakeCall(org, first.topic_name, 10**9)  # silent

    w.deps = lambda: Deps(w.cfg, w.sfdc, w.pusher, w.store, lambda: (Stub(org), lambda: None))
    return w, Stub


def test_an_undecodable_event_before_a_relogin_keeps_the_read_time_from_moving_past_it():
    """The last item of the pass is the undecodable event, whatever the silent subscription after it."""

    class UndecodableThenRefused:
        def cancel(self):
            pass

        def __iter__(self):
            yield SimpleNamespace(
                events=[
                    SimpleNamespace(
                        replay_id=rid_bytes(5), event=SimpleNamespace(schema_id="fake-schema", payload=b"\xff")
                    )
                ],
                latest_replay_id=rid_bytes(5),
                pending_num_requested=1,
            )
            raise RpcError(grpc.StatusCode.UNAUTHENTICATED, "bad token")

    w, stub = _relogin_world(UndecodableThenRefused())
    ninety_minutes_ago = time.time() - 5400  # a read to the end would refresh it
    seed(w, read_at={t: _iso(ninety_minutes_ago) for t in TOPICS.values()})
    summary = w.invoke()
    assert stub.ds_calls == 2 and summary["read"] == "drained"
    assert replay_of(w, "data_stream") == 5
    assert _read_at(w, "data_stream") == pytest.approx(ninety_minutes_ago, abs=1)
    assert abs(time.time() - _read_at(w, "search_index")) < 60  # the refresh did run


def test_an_empty_response_before_the_budget_ends_drops_the_read_time():
    """Something was received, though nothing reached the handler: the stop still drops the time."""
    from tests import fakes

    class EmptyThenIdle:
        def __init__(self):
            self.cancelled = threading.Event()

        def cancel(self):
            self.cancelled.set()

        def __iter__(self):
            yield SimpleNamespace(events=[], latest_replay_id=b"", pending_num_requested=1)
            self.cancelled.wait()
            raise RpcError(fakes.grpc.StatusCode.CANCELLED)

    w, stub = _relogin_world(EmptyThenIdle(), read_budget_seconds=0.5, quiet_seconds=5.0)
    seed(w, read_at={t: _iso(time.time() - 5400) for t in TOPICS.values()})
    summary = w.invoke()
    assert stub.ds_calls == 1 and summary["read"] == "budget"
    assert replay_of(w, "data_stream") == 0
    assert _read_at(w, "data_stream") is None
