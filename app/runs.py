"""Turn status events into Monte Carlo ETL run events (``/ingest/v1/etl/runs`` ``events[]``).

Data streams publish one event per run, at the end, carrying the run's start time. Data Graphs and
Search Indexes publish one event per state change, so the builder keeps an open run per job: the
first non-terminal event opens it (pushed as ``in_progress``), the next terminal event closes it.
Open runs are saved in the checkpoint.

The run id is ``<job_source_id>:<start ms>`` and depends only on the events and the saved open
runs, so re-sending the same run is an idempotent upsert on the Monte Carlo side. For Data Graphs and
Search Indexes that holds only while the opening event is among the events: each event carries the time
of its own status change, not the run's start, so a finished run built again without its opening event
gets another id. After a rejected replay id the handler therefore leaves out the events of these types
it has already read (``OPENING_EVENT_TYPES``).
"""

import datetime as dt
import logging

log = logging.getLogger(__name__)

# Job types whose run id comes from the event that opened the run (a data stream event carries the start
# time of its own run).
OPENING_EVENT_TYPES = frozenset({"data_graph", "search_index"})
# Open runs whose terminal event never arrived (job deleted, event lost) are dropped after this.
OPEN_RUN_MAX_AGE_MS = 7 * 24 * 3600 * 1000
# Event times can be slightly out of publish order; only events older than an open run's opening
# event by more than this are taken as replayed history and ignored.
REPLAY_SKEW_MS = 60 * 1000

# Raw terminal status -> Monte Carlo status, per job type. Data graph values are the
# MktDataTransform LastRunStatus picklist; search index RuntimeStatus is a free string.
_TERMINAL = {
    "data_stream": {"SUCCESS": "success", "FAILURE": "failed", "ERROR": "failed"},
    "data_graph": {
        "SUCCESS": "success",
        "REBUILD_SUCCESS": "success",
        "FAILURE": "failed",
        "FAILED": "failed",
        "ERROR": "failed",
        "PARTIAL_FAILURE": "failed",
        "REBUILD_FAILURE": "failed",
        "CANCELED": "cancelled",
        "PARTIALLY_CANCELED": "cancelled",
    },
    "search_index": {"READY": "success", "FAILED": "failed", "FAILURE": "failed", "ERROR": "failed"},
}
# Raw statuses of a run that has not ended. Any other value is still handled as not ended, but the
# handler logs and counts it so a new status does not leave runs open unnoticed.
_IN_PROGRESS = {
    "data_stream": {"NONE", "PENDING", "IN_PROGRESS", "EXTRACTING"},
    "data_graph": {"NONE", "PENDING", "IN_PROGRESS", "REBUILD_PENDING", "REBUILDING"},
    "search_index": {"SUBMITTED", "PENDING", "IN_PROGRESS"},
}
# Monte Carlo rejects a run whose error message is longer than this (characters); the failure reason
# in the attributes is cut to the same length.
MAX_ERROR_MESSAGE_CHARS = 4096
# Failure statuses whose own name is the best message when the event has no error text.
_PLAIN_FAILURES = {"FAILURE", "FAILED", "ERROR"}
_STATUS_FIELD = {
    "data_stream": "LastRunStatus",
    "data_graph": "LastRunStatus",
    "search_index": "RuntimeStatus",
}


def raw_status(job_type: str, event: dict) -> str:
    return str(event.get(_STATUS_FIELD[job_type]) or "").upper()


def is_known_status(job_type: str, event: dict) -> bool:
    raw = raw_status(job_type, event)
    return raw in _TERMINAL[job_type] or raw in _IN_PROGRESS[job_type]


def to_ms(value) -> int | None:
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        return int(value.timestamp() * 1000)
    return int(value)


def iso(ms: int | None) -> str | None:
    if ms is None:
        return None
    return dt.datetime.fromtimestamp(ms / 1000, dt.UTC).isoformat().replace("+00:00", "Z")


def _start_of(job_type: str, e: dict) -> int:
    if job_type == "data_graph":
        return to_ms(e.get("LastRunTime")) or to_ms(e["EventCreationDate"])
    if job_type == "search_index":
        return to_ms(e.get("IndexRefreshedOn")) or to_ms(e["EventCreationDate"])
    return to_ms(e.get("StartExecutionTime")) or to_ms(e["EventCreationDate"])


def _end_of(job_type: str, e: dict) -> int:
    if job_type == "search_index":
        return to_ms(e.get("IndexRefreshedOn")) or to_ms(e["EventCreationDate"])
    return to_ms(e["EventCreationDate"])


def _error_of(job_type: str, e: dict) -> str | None:
    error = e.get("StatusReason") if job_type == "data_stream" else e.get("ErrorCode")
    raw = raw_status(job_type, e)
    if not error and raw not in _PLAIN_FAILURES:
        return f"Run ended with status {raw} in Salesforce Data Cloud"
    return error


def _cut(value):
    """A text value cut to ``MAX_ERROR_MESSAGE_CHARS``; anything else as it is."""
    return value[:MAX_ERROR_MESSAGE_CHARS] if isinstance(value, str) else value


def _attributes_of(job_type: str, e: dict) -> dict:
    attrs = {"object_type": job_type}
    if job_type == "data_stream":
        attrs.update(
            status_reason=_cut(e.get("StatusReason")),
            rows_added=e.get("RowsAdded"),
            rows_processed=e.get("TotalRowsProcessed"),
            total_records=e.get("TotalRecords"),
            problem_records_added=e.get("ProblemRecordsAdded"),
        )
    elif job_type == "data_graph":
        attrs.update(total_records=e.get("TotalRecords"), error_code=e.get("ErrorCode"))
    return {k: v for k, v in attrs.items() if v not in (None, "")}


def _run(
    job_id: str, start_ms: int, end_ms: int | None, event_ms: int, status: str, error: str | None, attrs: dict
) -> dict:
    run = {
        "job_source_id": job_id,
        "run_source_id": f"{job_id}:{start_ms}",
        "status": status,
        "event_time": iso(event_ms),
        "start_time": iso(start_ms),
        "end_time": iso(end_ms) if status != "in_progress" else None,
        "attributes": attrs,
    }
    if status == "failed":
        run["error"] = {"message": str(error or "Run failed in Salesforce Data Cloud")[:MAX_ERROR_MESSAGE_CHARS]}
    return run


class RunBuilder:
    def __init__(self, open_runs: dict | None = None):
        # job_id -> {"job_type", "start_ms", "last_status", "opened_at_ms"}; saved in the checkpoint.
        self.open_runs: dict[str, dict] = {k: dict(v) for k, v in (open_runs or {}).items()}

    def process(self, job_type: str, job_id: str, event: dict) -> list[dict]:
        """Runs for one event. On an error the job's open run is left as it was before the event."""
        saved = self.open_runs.get(job_id)
        saved = dict(saved) if saved is not None else None
        try:
            return self._process(job_type, job_id, event)
        except Exception:
            if saved is None:
                self.open_runs.pop(job_id, None)
            else:
                self.open_runs[job_id] = saved
            raise

    def _process(self, job_type: str, job_id: str, event: dict) -> list[dict]:
        raw = raw_status(job_type, event)
        terminal = _TERMINAL[job_type].get(raw)
        event_ms = to_ms(event.get("EventCreationDate"))
        if event_ms is None:
            raise ValueError("event has no EventCreationDate")  # every run time falls back to it
        attrs = _attributes_of(job_type, event)

        if job_type == "data_stream":
            start = _start_of(job_type, event)
            return [
                _run(job_id, start, event_ms, event_ms, terminal or "in_progress", _error_of(job_type, event), attrs)
            ]

        opened = self.open_runs.get(job_id)
        if (
            opened is not None
            and event_ms is not None
            and event_ms < int(opened.get("opened_at_ms") or opened["start_ms"]) - REPLAY_SKEW_MS
        ):
            # Well before the event that opened the saved run: a replay (after a rejected replay id) of
            # history the open run already reflects. Applying it would close or reopen the wrong run.
            return []

        if terminal is None:
            if job_id in self.open_runs:
                self.open_runs[job_id]["last_status"] = raw
                return []
            start = _start_of(job_type, event)
            self.open_runs[job_id] = {
                "job_type": job_type,
                "start_ms": start,
                "last_status": raw,
                "opened_at_ms": event_ms,
            }
            return [_run(job_id, start, None, event_ms, "in_progress", None, attrs)]

        # A terminal event closes the open run (same run id); a completion-only event uses its own values.
        opened = self.open_runs.pop(job_id, None)
        start = opened["start_ms"] if opened else _start_of(job_type, event)
        return [_run(job_id, start, _end_of(job_type, event), event_ms, terminal, _error_of(job_type, event), attrs)]

    def prune(self, now_ms: int) -> int:
        """Drop open runs older than ``OPEN_RUN_MAX_AGE_MS``; return how many were dropped."""
        stale = [
            job_id
            for job_id, run in self.open_runs.items()
            if now_ms - int(run.get("opened_at_ms") or run.get("start_ms") or 0) > OPEN_RUN_MAX_AGE_MS
        ]
        for job_id in stale:
            log.warning(
                "open run never finished; dropping it", extra={"job_source_id": job_id, **self.open_runs[job_id]}
            )
            del self.open_runs[job_id]
        return len(stale)
