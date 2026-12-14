"""Fails if NOTICE does not list exactly the packages pinned in requirements.lock.

The release zips bundle every package in requirements.lock, and NOTICE is what tells a customer
which third-party packages they received. Run by CI.

Usage: python scripts/check_notice.py
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def locked() -> set[str]:
    text = (ROOT / "requirements.lock").read_text()
    return {_norm(m) for m in re.findall(r"^([A-Za-z0-9._-]+)==", text, re.MULTILINE)}


def listed() -> set[str]:
    """Names in the NOTICE package table: the rows after the `Package` header, up to a blank line."""
    names: set[str] = set()
    in_table = False
    for line in (ROOT / "NOTICE").read_text().splitlines():
        if line.split()[:1] == ["Package"]:
            in_table = True
        elif in_table and not line.strip():
            break
        elif in_table:
            names.add(_norm(line.split()[0]))
    return names


def main() -> int:
    missing, extra = locked() - listed(), listed() - locked()
    if missing or extra:
        print(
            f"NOTICE is out of date: missing {sorted(missing)}, not in requirements.lock {sorted(extra)}",
            file=sys.stderr,
        )
        return 1
    print(f"NOTICE lists all {len(locked())} bundled packages")
    return 0


if __name__ == "__main__":
    sys.exit(main())
