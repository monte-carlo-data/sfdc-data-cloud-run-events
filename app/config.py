"""Runtime configuration, read from environment variables once per Lambda container."""

import os
from dataclasses import dataclass, field

# Pub/Sub channel read for each job type. Data Graph refreshes are published on the transform
# channel, tagged `cdp.owner=DATA_GRAPH`; other transform events on that channel are ignored.
TOPICS: dict[str, str] = {
    "data_stream": "/event/DataStreamStatusEvent",
    "data_graph": "/event/MktDataTransformEvent",
    "search_index": "/event/SearchIndexJobStatusEvent",
}


def _bool(name: str, default: bool) -> bool:
    return os.environ.get(name, str(default)).strip().lower() in ("1", "true", "yes")


def _positive_int(name: str, default: str) -> int:
    value = int(os.environ.get(name) or default)
    if value < 1:
        raise ValueError(f"{name} must be a whole number of at least 1")
    return value


def _positive(name: str, default: str) -> float:
    value = float(os.environ.get(name) or default)
    if value <= 0:
        raise ValueError(f"{name} must be greater than 0")
    return value


@dataclass
class Config:
    # Secrets: AWS Secrets Manager ARN (Lambda) or a local JSON file (local testing).
    sfdc_secret_arn: str | None
    sfdc_secret_file: str | None
    mc_secret_arn: str | None
    mc_secret_file: str | None
    # Monte Carlo
    mc_container_uuid: str
    mc_ingest_endpoint: str
    dry_run: bool
    # State: an S3 prefix (Lambda) or a local directory (local testing), each holding
    # `checkpoint.json` and `job_index.json`.
    state_s3_uri: str | None
    state_dir: str | None
    event_types: list[str] = field(default_factory=lambda: list(TOPICS))
    job_refresh_seconds: int = 900
    resource_exhausted_backoff_seconds: int = 900
    # Reading: stop after `read_budget_seconds`, or earlier once every channel is drained. A channel
    # is drained after `quiet_seconds` without a message, or `first_event_wait_seconds` without its
    # first one (a backlog arrives 4-6.5 s after connecting; keep-alives only every ~120 s).
    read_budget_seconds: float = 30.0
    quiet_seconds: float = 3.0
    first_event_wait_seconds: float = 10.0
    jwt_audience: str = "https://login.salesforce.com"
    aws_region: str | None = None

    @classmethod
    def from_env(cls) -> "Config":
        env = os.environ.get
        event_types = [t.strip() for t in (env("EVENT_TYPES") or ",".join(TOPICS)).split(",") if t.strip()]
        unknown = set(event_types) - set(TOPICS)
        if unknown:
            raise ValueError(f"EVENT_TYPES has unknown types: {sorted(unknown)}; valid: {sorted(TOPICS)}")
        cfg = cls(
            sfdc_secret_arn=env("SFDC_SECRET_ARN"),
            sfdc_secret_file=env("SFDC_SECRET_FILE"),
            mc_secret_arn=env("MC_SECRET_ARN"),
            mc_secret_file=env("MC_SECRET_FILE"),
            mc_container_uuid=env("MC_ETL_CONTAINER_UUID", ""),
            mc_ingest_endpoint=env("MC_INGEST_ENDPOINT") or "https://integrations.getmontecarlo.com",
            dry_run=_bool("DRY_RUN", False),
            state_s3_uri=env("STATE_S3_URI"),
            state_dir=env("STATE_DIR"),
            event_types=event_types,
            job_refresh_seconds=_positive_int("JOB_REFRESH_SECONDS", "900"),
            resource_exhausted_backoff_seconds=_positive_int("RESOURCE_EXHAUSTED_BACKOFF_SECONDS", "900"),
            read_budget_seconds=_positive("READ_BUDGET_SECONDS", "30"),
            quiet_seconds=_positive("QUIET_SECONDS", "3"),
            first_event_wait_seconds=_positive("FIRST_EVENT_WAIT_SECONDS", "10"),
            jwt_audience=env("SFDC_JWT_AUDIENCE", "https://login.salesforce.com"),
            aws_region=env("AWS_REGION"),
        )
        if not (cfg.sfdc_secret_arn or cfg.sfdc_secret_file):
            raise ValueError("Set SFDC_SECRET_ARN or SFDC_SECRET_FILE")
        if not (cfg.state_s3_uri or cfg.state_dir):
            raise ValueError("Set STATE_S3_URI or STATE_DIR")
        # The ingestion key is sent in the request headers: never over plain HTTP.
        if not cfg.mc_ingest_endpoint.startswith("https://"):
            raise ValueError("MC_INGEST_ENDPOINT must be an https:// URL")
        if not cfg.dry_run:
            if not (cfg.mc_secret_arn or cfg.mc_secret_file):
                raise ValueError("Set MC_SECRET_ARN or MC_SECRET_FILE (or DRY_RUN=true)")
            if not cfg.mc_container_uuid:
                raise ValueError("Set MC_ETL_CONTAINER_UUID (or DRY_RUN=true)")
        return cfg

    @property
    def topics(self) -> dict[str, str]:
        return {t: TOPICS[t] for t in self.event_types}
