"""Manual testing only: call the Lambda handler once a minute (or once) from a local shell.

    SFDC_SECRET_FILE=... STATE_DIR=./state DRY_RUN=true python -m app.local_run [--once]

Uses the same environment variables as the Lambda. Not a supported way to run in production.
"""

import argparse
import json
import time

from .handler import handler


class _Context:
    """The part of the Lambda context the handler uses, with the deployed 50 s timeout."""

    def __init__(self, timeout_seconds: float):
        self._deadline = time.monotonic() + timeout_seconds

    def get_remaining_time_in_millis(self) -> int:
        return int(max(self._deadline - time.monotonic(), 0) * 1000)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--once", action="store_true", help="run one invocation and exit")
    parser.add_argument("--count", type=int, default=0, help="stop after this many invocations (0: run forever)")
    parser.add_argument("--interval", type=float, default=60.0, help="seconds between invocation starts")
    parser.add_argument("--timeout", type=float, default=50.0, help="simulated Lambda timeout in seconds")
    args = parser.parse_args()
    done = 0
    while True:
        done += 1
        started = time.monotonic()
        try:
            print(json.dumps(handler({}, _Context(args.timeout))), flush=True)
        except Exception as e:  # noqa: BLE001 - keep looping, like the scheduler would
            print(json.dumps({"status": "error", "error": f"{type(e).__name__}: {e}"}), flush=True)
        if args.once or done == args.count:
            return
        time.sleep(max(args.interval - (time.monotonic() - started), 0))


if __name__ == "__main__":
    main()
