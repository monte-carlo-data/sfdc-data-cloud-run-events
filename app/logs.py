"""JSON logs in the agent's format, tagged with the component and image version.

The image logs to its own CloudWatch group, which Monte Carlo reads through the agent's log
endpoints. Keys match the agent's ``JsonLogFormatter`` so both sources parse the same way;
``component`` and ``version`` identify the image and its release.
"""

import json
import logging
import sys
import threading
from datetime import UTC, datetime

from . import __version__

COMPONENT = "sfdc-run-events"

_STD_ATTRS = set(vars(logging.LogRecord("", 0, "", 0, "", None, None))) | {"message", "asctime"}


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "msg": record.getMessage(),
            "module": record.module,
            "function_name": record.funcName,
            "line_number": record.lineno,
            "component": COMPONENT,
            "version": __version__,
            "logger": record.name,
        }
        extra = {k: v for k, v in vars(record).items() if k not in _STD_ATTRS}
        if extra:
            out["extra"] = extra
        if record.exc_info and record.exc_info[0]:
            out["exception"] = {
                "type": record.exc_info[0].__name__,
                "message": str(record.exc_info[1]),
                "stack": self.formatException(record.exc_info),
            }
        return json.dumps(out, default=str)


def configure() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)

    # Uncaught exceptions (main or any thread) as JSON lines too, so they keep `component` and
    # `version` instead of appearing as a bare traceback on stderr.
    uncaught = logging.getLogger("uncaught")

    def log_uncaught(exc_type, exc, tb) -> None:
        uncaught.critical("uncaught exception", exc_info=(exc_type, exc, tb))

    sys.excepthook = log_uncaught
    threading.excepthook = lambda args: log_uncaught(args.exc_type, args.exc_value, args.exc_traceback)
