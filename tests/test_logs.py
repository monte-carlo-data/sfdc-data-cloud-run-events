import json
import logging
import sys

from app import __version__
from app.logs import COMPONENT, JsonFormatter


def _format(record: logging.LogRecord) -> dict:
    return json.loads(JsonFormatter().format(record))


def _record(msg: str, **kwargs) -> logging.LogRecord:
    return logging.getLogger("app.test").makeRecord(
        "app.test", logging.INFO, "f.py", 7, msg, (), kwargs.pop("exc_info", None), extra=kwargs or None
    )


def test_every_line_carries_component_and_version():
    out = _format(_record("hello"))
    assert out["component"] == COMPONENT == "sfdc-run-events"
    assert out["version"] == __version__


def test_keys_match_agent_json_log_formatter():
    out = _format(_record("hello"))
    for key in ("ts", "level", "msg", "module", "function_name", "line_number"):
        assert key in out
    assert out["level"] == "INFO"
    assert out["msg"] == "hello"


def test_extra_fields_nested_under_extra_like_the_agent():
    out = _format(_record("stats", pushed=3, lag_s=1.5))
    assert out["extra"] == {"pushed": 3, "lag_s": 1.5}
    assert "pushed" not in out


def test_exception_uses_agent_shape():
    try:
        raise ValueError("boom")
    except ValueError:
        out = _format(_record("failed", exc_info=sys.exc_info()))
    assert out["exception"]["type"] == "ValueError"
    assert out["exception"]["message"] == "boom"
    assert "Traceback" in out["exception"]["stack"]


def test_uncaught_exceptions_are_logged_as_json(capsys):
    import threading

    from app.logs import configure

    old_sys, old_thread = sys.excepthook, threading.excepthook
    try:
        configure()
        try:
            raise RuntimeError("boom")
        except RuntimeError:
            sys.excepthook(*sys.exc_info())
        line = capsys.readouterr().out.strip().splitlines()[-1]
    finally:
        sys.excepthook, threading.excepthook = old_sys, old_thread
    out = json.loads(line)
    assert out["level"] == "CRITICAL"
    assert out["component"] == "sfdc-run-events"
    assert out["exception"]["type"] == "RuntimeError"
