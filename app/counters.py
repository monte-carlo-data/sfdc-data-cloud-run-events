"""Per-invocation counters, logged as one JSON summary line so daily totals can be summed."""

import threading
from collections import Counter


class Counters:
    """Thread-safe named counters grouped by category (``rest_calls``, ``events``, ...)."""

    CATEGORIES = (
        "rest_calls",
        "grpc_calls",
        "events",
        "keepalives",
        "runs",
        "held",
        "errors",
        "throttled",
        "auth",
        "replay",
    )

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._data: dict[str, Counter] = {c: Counter() for c in self.CATEGORIES}
        self.logins = 0

    def inc(self, category: str, key: str, n: int = 1) -> None:
        with self._lock:
            self._data[category][key] += n

    def login(self) -> None:
        with self._lock:
            self.logins += 1

    def get(self, category: str, key: str) -> int:
        with self._lock:
            return self._data[category][key]

    def as_dict(self) -> dict:
        with self._lock:
            out: dict = {c: dict(v) for c, v in self._data.items()}
            out["logins"] = self.logins
            return out
