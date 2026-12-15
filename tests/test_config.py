import pytest

from app.config import TOPICS, Config


def _env(monkeypatch, **extra):
    for key in (
        "EVENT_TYPES",
        "READ_BUDGET_SECONDS",
        "JOB_REFRESH_SECONDS",
        "STATE_S3_URI",
        "MC_INGEST_ENDPOINT",
        "TOKEN_CHECK_AFTER_SILENCE_SECONDS",
        "TOKEN_CHECK_INTERVAL_SECONDS",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("SFDC_SECRET_FILE", "/secrets/sfdc.json")
    monkeypatch.setenv("STATE_DIR", "/state")
    monkeypatch.setenv("DRY_RUN", "true")
    for key, value in extra.items():
        monkeypatch.setenv(key, value)


def test_defaults(monkeypatch):
    _env(monkeypatch)
    cfg = Config.from_env()
    assert cfg.topics == TOPICS
    assert set(TOPICS) == {"data_stream", "data_graph", "search_index"}
    assert (cfg.job_refresh_seconds, cfg.resource_exhausted_backoff_seconds) == (900, 900)
    assert (cfg.read_budget_seconds, cfg.quiet_seconds, cfg.first_event_wait_seconds) == (30, 3, 10)


def test_event_types_subset(monkeypatch):
    _env(monkeypatch, EVENT_TYPES="data_stream, search_index")
    assert list(Config.from_env().topics) == ["data_stream", "search_index"]


@pytest.mark.parametrize("value", ["transform", "activation"])
def test_dropped_event_types_are_rejected(monkeypatch, value):
    _env(monkeypatch, EVENT_TYPES=value)
    with pytest.raises(ValueError, match="EVENT_TYPES"):
        Config.from_env()


def test_positive_numbers(monkeypatch):
    _env(monkeypatch, READ_BUDGET_SECONDS="0")
    with pytest.raises(ValueError, match="READ_BUDGET_SECONDS"):
        Config.from_env()


def test_push_settings_required_unless_dry_run(monkeypatch):
    _env(monkeypatch, DRY_RUN="false")
    with pytest.raises(ValueError, match="MC_SECRET"):
        Config.from_env()


def test_state_location_required(monkeypatch):
    _env(monkeypatch)
    monkeypatch.delenv("STATE_DIR")
    with pytest.raises(ValueError, match="STATE_S3_URI"):
        Config.from_env()


@pytest.mark.parametrize("name", ["JOB_REFRESH_SECONDS", "RESOURCE_EXHAUSTED_BACKOFF_SECONDS"])
@pytest.mark.parametrize("value", ["0", "0.5", "-1", "inf"])
def test_whole_second_settings_must_be_at_least_one(monkeypatch, name, value):
    _env(monkeypatch, **{name: value})
    with pytest.raises(ValueError):
        Config.from_env()


@pytest.mark.parametrize("value", ["http://integrations.example.com", "integrations.example.com"])
def test_ingest_endpoint_must_be_https(monkeypatch, value):
    # The ingestion key travels in the request headers, so it must never go out over plain HTTP.
    _env(monkeypatch, MC_INGEST_ENDPOINT=value)
    with pytest.raises(ValueError, match="MC_INGEST_ENDPOINT"):
        Config.from_env()


def test_ingest_endpoint_https_accepted(monkeypatch):
    _env(monkeypatch, MC_INGEST_ENDPOINT="https://integrations.example.com")
    assert Config.from_env().mc_ingest_endpoint == "https://integrations.example.com"


def test_blank_ingest_endpoint_uses_default(monkeypatch):
    _env(monkeypatch, MC_INGEST_ENDPOINT="")
    assert Config.from_env().mc_ingest_endpoint == "https://integrations.getmontecarlo.com"


def test_token_check_defaults_are_120_and_300_seconds(monkeypatch):
    _env(monkeypatch)
    cfg = Config.from_env()
    assert (cfg.token_check_after_silence_seconds, cfg.token_check_interval_seconds) == (120, 300)


@pytest.mark.parametrize("name", ["TOKEN_CHECK_AFTER_SILENCE_SECONDS", "TOKEN_CHECK_INTERVAL_SECONDS"])
@pytest.mark.parametrize("value, expected", [("0", 0), ("600", 600), ("90.5", 90.5)])
def test_token_check_settings_accept_zero_or_more(monkeypatch, name, value, expected):
    _env(monkeypatch, **{name: value})
    assert getattr(Config.from_env(), name.lower()) == expected


@pytest.mark.parametrize("name", ["TOKEN_CHECK_AFTER_SILENCE_SECONDS", "TOKEN_CHECK_INTERVAL_SECONDS"])
@pytest.mark.parametrize("value", ["-1", "two", "nan", "inf"])
def test_token_check_settings_must_be_zero_or_more(monkeypatch, name, value):
    _env(monkeypatch, **{name: value})
    with pytest.raises(ValueError):
        Config.from_env()


def test_a_decimal_from_a_number_parameter_does_not_stop_the_collector(monkeypatch):
    # CloudFormation Number parameters accept decimals.
    _env(monkeypatch, JOB_REFRESH_SECONDS="900.0", RESOURCE_EXHAUSTED_BACKOFF_SECONDS="600.5")
    cfg = Config.from_env()
    assert (cfg.job_refresh_seconds, cfg.resource_exhausted_backoff_seconds) == (900, 600)


NUMERIC_SETTINGS = [
    "JOB_REFRESH_SECONDS",
    "RESOURCE_EXHAUSTED_BACKOFF_SECONDS",
    "TOKEN_CHECK_AFTER_SILENCE_SECONDS",
    "TOKEN_CHECK_INTERVAL_SECONDS",
    "READ_BUDGET_SECONDS",
    "QUIET_SECONDS",
    "FIRST_EVENT_WAIT_SECONDS",
]


@pytest.mark.parametrize("name", NUMERIC_SETTINGS)
@pytest.mark.parametrize("value", ["two", "nan", "inf", "-inf"])
def test_a_numeric_setting_that_is_not_a_finite_number_is_named_in_the_error(monkeypatch, name, value):
    _env(monkeypatch, **{name: value})
    with pytest.raises(ValueError, match=name):
        Config.from_env()
