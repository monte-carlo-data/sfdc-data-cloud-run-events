"""Fails when the repository pins a release version.

    python3 scripts/check_versions.py

A release takes its version from its tag (scripts/release_version.py), so nothing in the repository
is edited per release. This checks that app.__version__ is the development placeholder, that the
CloudFormation template's PackageVersion and the Terraform module's package_version have no default,
and that no tracked file pins a release in a deploy command, an example or a test: a download URL, a
zip or image name, a module ref, a version variable or a checkout of a release tag. Docs write
<version> instead. Prose about past releases ("0.4.0 and later") is not a pin and stays.

Tests use the made-up version TEST_VERSION, which is allowed only in TEST_DIRS. CI runs this on
every change.
"""

import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from release_version import DEV_VERSION, ReleaseError, module_version, template_default  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
TEST_VERSION = "1.2.3"
TEMPLATE = "deploy/cloudformation/sfdc-run-events.yaml"
VARIABLES = "deploy/terraform/variables.tf"
V = r"(\d+\.\d+\.\d+(?:[-.][0-9A-Za-z]+)*)"

# What a pinned release looks like, wherever it is.
PIN_PATTERNS = [
    rf"sfdc-run-events-{V}-",  # a zip or its .sha256
    rf"sfdc-run-events:{V}-(?:arm64|x86_64)\b",  # an image tag
    rf"releases/download/v{V}",
    rf"[?&]ref=v{V}",
    rf"\bgit checkout v{V}",
    rf"\bpackage_version\s*=\s*\"{V}\"",
    rf"\bPackageVersion=\"?{V}",
    rf"\b(?:SFDC_RUN_EVENTS_)?VERSION=\"?{V}",  # also the container build argument
    rf"--version[= ]\"?{V}",  # scripts/build.sh
]
# This checker and its tests hold pin-shaped text on purpose.
NOT_SCANNED = {"scripts/check_versions.py", "tests/test_release_version.py"}
# Where TEST_VERSION may appear: the tests, and CI, which builds a test image with it.
TEST_DIRS = ("tests/", "deploy/terraform/tests/", ".github/workflows/ci.yml")


def tracked_files() -> list[str]:
    out = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-z"], check=True, capture_output=True).stdout
    return [p for p in out.decode().split("\0") if p]


def pins(path: str, text: str) -> list[str]:
    """Pinned releases in one file, as "path:line: text"."""
    found = []
    for pattern in PIN_PATTERNS:
        for m in re.finditer(pattern, text):
            if m.group(1) == DEV_VERSION or (m.group(1) == TEST_VERSION and path.startswith(TEST_DIRS)):
                continue
            line = text.count("\n", 0, m.start()) + 1
            found.append(f"{path}:{line}: pins release {m.group(1)} ({m.group(0)!r}); write <version> instead")
    return found


def terraform_default(variables: str) -> bool:
    block = re.search(r'^variable "package_version" \{\n(.*?)^\}', variables, re.MULTILINE | re.DOTALL)
    if block is None:
        raise ReleaseError(f'{VARIABLES} has no variable "package_version"')
    return re.search(r"^  default\s*=", block.group(1), re.MULTILINE) is not None


def check(root: Path, files: list[str]) -> list[str]:
    errors = []
    version = module_version((root / "app/__init__.py").read_text())
    if version != DEV_VERSION:
        errors.append(
            f"app/__init__.py: __version__ is {version!r}; keep {DEV_VERSION!r} (releases set it from the tag)"
        )
    if template_default((root / TEMPLATE).read_text()) is not None:
        errors.append(f"{TEMPLATE}: PackageVersion must have no Default (the release workflow adds it)")
    if terraform_default((root / VARIABLES).read_text()):
        errors.append(f"{VARIABLES}: package_version must have no default (customers set it)")
    for path in files:
        if path in NOT_SCANNED:
            continue
        try:
            text = (root / path).read_text()
        except (UnicodeDecodeError, FileNotFoundError):
            continue  # binary, or deleted but not yet staged
        errors.extend(pins(path, text))
    return errors


def main() -> int:
    try:
        errors = check(ROOT, tracked_files())
    except ReleaseError as e:
        errors = [str(e)]
    for e in errors:
        print(f"error: {e}", file=sys.stderr)
    if not errors:
        print(f"no release version is pinned; app.__version__ is {DEV_VERSION}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
