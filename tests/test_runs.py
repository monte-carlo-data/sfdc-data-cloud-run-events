"""Run stitching and the run-key rules (all ids are made up)."""

import time

import pytest

from app.jobs import SKIP, event_key, parse_tags, resolve
from app.runs import MAX_ERROR_MESSAGE_CHARS, OPEN_RUN_MAX_AGE_MS, RunBuilder, is_known_status

T0 = 1_790_000_000_000  # ms
DS, DG, SI = "1dsFAKE00000000001", "0g7FAKE00000000001", "18lFAKE00000000001"


def test_data_stream_one_event_is_one_complete_run_keyed_by_start_execution_time():
    runs = RunBuilder().process(
        "data_stream",
        DS,
        {
            "LastRunStatus": "FAILURE",
            "StatusReason": "FAKE_REASON",
            "StartExecutionTime": T0,
            "EventCreationDate": T0 + 149_432,
            "RowsAdded": 0,
        },
    )
    assert len(runs) == 1
    run = runs[0]
    assert run["run_source_id"] == f"{DS}:{T0}"
    assert run["status"] == "failed" and run["error"] == {"message": "FAKE_REASON"}
    assert run["start_time"] and run["end_time"]
    assert run["attributes"]["rows_added"] == 0


def test_data_graph_opens_then_closes_with_the_same_key_from_last_run_time():
    b = RunBuilder()
    opened = b.process(
        "data_graph", DG, {"LastRunStatus": "IN_PROGRESS", "LastRunTime": T0, "EventCreationDate": T0 + 1}
    )
    assert [r["status"] for r in opened] == ["in_progress"] and opened[0]["end_time"] is None
    assert (
        b.process(
            "data_graph", DG, {"LastRunStatus": "IN_PROGRESS", "LastRunTime": T0 + 3000, "EventCreationDate": T0 + 3000}
        )
        == []
    )
    closed = b.process(
        "data_graph",
        DG,
        {"LastRunStatus": "SUCCESS", "LastRunTime": T0 + 56_000, "EventCreationDate": T0 + 56_700, "TotalRecords": 31},
    )
    assert closed[0]["status"] == "success"
    assert closed[0]["run_source_id"] == opened[0]["run_source_id"] == f"{DG}:{T0}"
    assert closed[0]["attributes"]["total_records"] == 31
    assert DG not in b.open_runs


def test_search_index_start_is_index_refreshed_on_with_event_creation_date_fallback():
    b = RunBuilder()
    opened = b.process(
        "search_index", SI, {"RuntimeStatus": "IN_PROGRESS", "IndexRefreshedOn": None, "EventCreationDate": T0}
    )
    assert opened[0]["run_source_id"] == f"{SI}:{T0}"
    closed = b.process(
        "search_index",
        SI,
        {"RuntimeStatus": "READY", "IndexRefreshedOn": T0 + 50_000, "EventCreationDate": T0 + 50_001},
    )
    assert closed[0]["run_source_id"] == f"{SI}:{T0}"

    other = RunBuilder().process(
        "search_index", SI, {"RuntimeStatus": "IN_PROGRESS", "IndexRefreshedOn": T0 + 7, "EventCreationDate": T0 + 9}
    )
    assert other[0]["run_source_id"] == f"{SI}:{T0 + 7}"


def test_completion_only_event_uses_its_own_values():
    runs = RunBuilder().process(
        "search_index", SI, {"RuntimeStatus": "FAILED", "IndexRefreshedOn": T0, "EventCreationDate": T0 + 5}
    )
    assert runs[0]["run_source_id"] == f"{SI}:{T0}"
    assert runs[0]["status"] == "failed"
    assert runs[0]["error"]["message"]  # default message when ErrorCode is empty


def test_open_runs_survive_a_restart_via_the_checkpoint():
    first = RunBuilder()
    first.process("search_index", SI, {"RuntimeStatus": "IN_PROGRESS", "IndexRefreshedOn": T0, "EventCreationDate": T0})
    restarted = RunBuilder(open_runs=first.open_runs)
    closed = restarted.process(
        "search_index", SI, {"RuntimeStatus": "READY", "IndexRefreshedOn": T0 + 9, "EventCreationDate": T0 + 9}
    )
    assert closed[0]["run_source_id"] == f"{SI}:{T0}"


def test_stale_open_runs_are_pruned():
    b = RunBuilder()
    now = int(time.time() * 1000)
    b.process("search_index", SI, {"RuntimeStatus": "IN_PROGRESS", "EventCreationDate": now - OPEN_RUN_MAX_AGE_MS - 1})
    b.process("data_graph", DG, {"LastRunStatus": "IN_PROGRESS", "EventCreationDate": now})
    assert b.prune(now) == 1
    assert list(b.open_runs) == [DG]


def test_job_resolution_rules():
    jobs = {"data_stream": {"fake-uuid": DS}, "data_graph": {"fake_graph": DG}, "search_index": {"fake_index": SI}}
    graph_event = {
        "DataTransformDevName": "Dg_fake_graph_1",
        "DataTransformType": "BATCH",
        "Tags": '{"cdp.owner":"DATA_GRAPH","cdp.dg.name":"fake_graph"}',
    }
    assert resolve(jobs, "data_graph", graph_event)[:2] == ("data_graph", DG)
    assert (
        resolve(jobs, "data_graph", {"DataTransformDevName": "t", "DataTransformType": "STREAMING", "Tags": "null"})[0]
        == SKIP
    )
    assert (
        resolve(jobs, "data_graph", {"DataTransformDevName": "t", "DataTransformType": "BATCH", "Tags": None})[0]
        == SKIP
    )
    assert resolve(jobs, "data_stream", {"DatastreamId": "fake-uuid"})[:2] == ("data_stream", DS)
    assert resolve(jobs, "search_index", {"ApiName": "fake_index"})[:2] == ("search_index", SI)
    assert resolve(jobs, "search_index", {"ApiName": "unknown"})[:2] == ("search_index", None)
    assert event_key("data_graph", {"Tags": '{"cdp.owner":"DATA_GRAPH"}'})[0] == SKIP  # no graph name
    assert parse_tags("null") == {} and parse_tags("not json") == {} and parse_tags('["x"]') == {}


def test_events_older_than_the_open_run_are_ignored():
    """A replay after a rejected replay id re-reads events from before the saved open run."""
    b = RunBuilder()
    first = {"LastRunStatus": "IN_PROGRESS", "LastRunTime": T0, "EventCreationDate": T0}
    failed = {"LastRunStatus": "FAILED", "LastRunTime": T0, "EventCreationDate": T0 + 1000, "ErrorCode": "FAKE"}
    current = {"LastRunStatus": "IN_PROGRESS", "LastRunTime": T0 + 600_000, "EventCreationDate": T0 + 600_000}
    for e in (first, failed, current):
        b.process("data_graph", DG, e)
    assert b.open_runs[DG]["start_ms"] == T0 + 600_000
    assert [b.process("data_graph", DG, e) for e in (first, failed, current)] == [[], [], []]
    assert b.open_runs[DG]["start_ms"] == T0 + 600_000


def test_terminal_event_slightly_older_than_its_opener_still_closes_the_run():
    """Event times can be a little out of publish order (clock skew): only replayed history is ignored."""
    b = RunBuilder()
    b.process("data_graph", DG, {"LastRunStatus": "IN_PROGRESS", "LastRunTime": T0, "EventCreationDate": T0 + 1000})
    closed = b.process("data_graph", DG, {"LastRunStatus": "SUCCESS", "EventCreationDate": T0 + 990})
    assert [r["status"] for r in closed] == ["success"] and closed[0]["run_source_id"] == f"{DG}:{T0}"
    assert DG not in b.open_runs


def test_event_without_a_creation_time_is_refused_and_keeps_the_open_run():
    b = RunBuilder()
    b.process("data_graph", DG, {"LastRunStatus": "IN_PROGRESS", "LastRunTime": T0, "EventCreationDate": T0})
    with pytest.raises(ValueError):
        b.process("data_graph", DG, {"LastRunStatus": "SUCCESS", "LastRunTime": T0, "EventCreationDate": None})
    assert b.open_runs[DG]["start_ms"] == T0


@pytest.mark.parametrize(
    "raw, status, message",
    [
        ("REBUILD_SUCCESS", "success", None),
        ("PARTIAL_FAILURE", "failed", "Run ended with status PARTIAL_FAILURE in Salesforce Data Cloud"),
        ("REBUILD_FAILURE", "failed", "Run ended with status REBUILD_FAILURE in Salesforce Data Cloud"),
        ("FAILURE", "failed", "Run failed in Salesforce Data Cloud"),
        ("CANCELED", "cancelled", None),
        ("PARTIALLY_CANCELED", "cancelled", None),
    ],
)
def test_every_documented_data_graph_end_status_closes_the_run(raw, status, message):
    b = RunBuilder()
    b.process("data_graph", DG, {"LastRunStatus": "REBUILDING", "LastRunTime": T0, "EventCreationDate": T0})
    closed = b.process("data_graph", DG, {"LastRunStatus": raw, "LastRunTime": T0, "EventCreationDate": T0 + 9000})
    assert [(r["run_source_id"], r["status"]) for r in closed] == [(f"{DG}:{T0}", status)]
    assert closed[0].get("error") == ({"message": message} if message else None)
    assert DG not in b.open_runs


@pytest.mark.parametrize(
    "job_type, field, known",
    [
        (
            "data_graph",
            "LastRunStatus",
            ["NONE", "PENDING", "IN_PROGRESS", "REBUILD_PENDING", "REBUILDING", "canceled"],
        ),
        ("search_index", "RuntimeStatus", ["SUBMITTED", "IN_PROGRESS", "PENDING", "Ready"]),
        ("data_stream", "LastRunStatus", ["PENDING", "IN_PROGRESS", "EXTRACTING", "SUCCESS"]),
    ],
)
def test_known_and_unknown_statuses(job_type, field, known):
    assert all(is_known_status(job_type, {field: raw}) for raw in known)
    assert not is_known_status(job_type, {field: "SOMETHING_NEW"})
    assert not is_known_status(job_type, {})


def test_an_event_without_a_creation_time_is_refused():
    with pytest.raises(ValueError, match="EventCreationDate"):
        RunBuilder().process("data_stream", DS, {"LastRunStatus": "SUCCESS", "EventCreationDate": None})


def test_a_failing_end_event_leaves_the_open_run_as_it_was():
    b = RunBuilder()
    b.process("search_index", SI, {"RuntimeStatus": "SUBMITTED", "IndexRefreshedOn": T0, "EventCreationDate": T0})
    before = {k: dict(v) for k, v in b.open_runs.items()}
    with pytest.raises(ValueError):
        b.process("search_index", SI, {"RuntimeStatus": "READY", "IndexRefreshedOn": "x", "EventCreationDate": T0 + 1})
    assert b.open_runs == before


def test_a_long_failure_reason_is_cut_to_what_monte_carlo_accepts():
    """Monte Carlo rejects a run whose error message is over 4096 characters."""
    assert MAX_ERROR_MESSAGE_CHARS == 4096
    event = {"LastRunStatus": "FAILURE", "StartExecutionTime": T0, "EventCreationDate": T0 + 1}
    runs = RunBuilder().process("data_stream", DS, {**event, "StatusReason": "x" * 5000})
    assert runs[0]["error"]["message"] == "x" * 4096
    runs = RunBuilder().process("data_stream", DS, {**event, "StatusReason": "y" * 4096})
    assert runs[0]["error"]["message"] == "y" * 4096


def test_a_long_failure_reason_is_cut_in_the_attributes_too():
    event = {"LastRunStatus": "FAILURE", "StartExecutionTime": T0, "EventCreationDate": T0 + 1}
    runs = RunBuilder().process("data_stream", DS, {**event, "StatusReason": "x" * 5000})
    assert runs[0]["attributes"]["status_reason"] == "x" * 4096


def test_a_failure_reason_that_is_not_text_is_kept_as_it_is_in_the_attributes():
    event = {"LastRunStatus": "FAILURE", "StartExecutionTime": T0, "EventCreationDate": T0 + 1, "StatusReason": 5}
    runs = RunBuilder().process("data_stream", DS, event)
    assert runs[0]["attributes"]["status_reason"] == 5
