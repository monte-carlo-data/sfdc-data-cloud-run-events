"""Job index: maps the key a run event carries to the job's record id, the same id the hourly
Monte Carlo collection uses as ``job_source_id``.

| Job type     | Event key            | Job record id (list query)                       |
|--------------|----------------------|--------------------------------------------------|
| data_stream  | DatastreamId (UUID)  | SOQL DataStream.Id via ExternalRecordIdentifier  |
| data_graph   | Tags cdp.dg.name     | SOQL DataGraph.Id via DataGraphApiName           |
| search_index | ApiName              | /ssot/search-index id via developerName          |

The index is refreshed with these list queries (one per enabled job type), at most once per refresh interval,
and stored next to the checkpoint so each invocation does not query Salesforce.
"""

import json
import logging

from .sfdc import SalesforceClient

log = logging.getLogger(__name__)

SKIP = "skip"  # an event that is never a run (a transform that is not a Data Graph refresh)
JOB_TYPES = ("data_stream", "data_graph", "search_index")


def fetch_jobs(sfdc: SalesforceClient, job_type: str, deadline: float | None = None) -> dict[str, str]:
    """Run the list query for ``job_type`` and return ``{event key: record id}``."""
    if job_type == "data_stream":
        rows = sfdc.soql("SELECT Id, ExternalRecordIdentifier FROM DataStream", "soql_DataStream", deadline)
        return {r["ExternalRecordIdentifier"]: r["Id"] for r in rows if r.get("ExternalRecordIdentifier")}
    if job_type == "data_graph":
        rows = sfdc.soql("SELECT Id, DataGraphApiName FROM DataGraph", "soql_DataGraph", deadline)
        return {r["DataGraphApiName"]: r["Id"] for r in rows if r.get("DataGraphApiName")}
    if job_type == "search_index":
        rows = sfdc.ssot_list("/ssot/search-index", "ssot_search_index", deadline)
        return {si["developerName"]: si["id"] for si in rows if si.get("developerName") and si.get("id")}
    raise ValueError(f"unknown job type {job_type}")


def event_key(channel_type: str, event: dict) -> tuple[str, str]:
    """Return ``(job_type, key)`` for an event read from ``channel_type``'s channel."""
    if channel_type == "data_stream":
        return "data_stream", str(event.get("DatastreamId") or "")
    if channel_type == "search_index":
        return "search_index", str(event.get("ApiName") or "")
    # MktDataTransformEvent: only Data Graph refreshes are tagged with their owner and graph name.
    tags = parse_tags(event.get("Tags"))
    if tags.get("cdp.owner") == "DATA_GRAPH" and tags.get("cdp.dg.name"):
        return "data_graph", str(tags["cdp.dg.name"])
    return SKIP, str(event.get("DataTransformDevName") or "")


def resolve(jobs: dict[str, dict[str, str]], channel_type: str, event: dict) -> tuple[str, str | None, str]:
    """Return ``(job_type, record id or None, key)``; ``job_type`` is ``SKIP`` for non-run events."""
    job_type, key = event_key(channel_type, event)
    if job_type == SKIP:
        return SKIP, None, key
    return job_type, jobs.get(job_type, {}).get(key), key


def parse_tags(raw) -> dict:
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str) or raw in ("", "null"):
        return {}
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    return value if isinstance(value, dict) else {}
