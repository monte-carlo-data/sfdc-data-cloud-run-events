"""Fails when a release pin in the templates, Terraform module, example, tests or docs differs from
app.__version__ (and, with --tag, when the tag isn't v<version>).

    python3 scripts/check_versions.py [--tag v1.2.3]

CI runs it on every change, so a version bump can't leave a pin behind; the release workflow runs
it with the tag being released.
"""

import argparse
import ast
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
V = r"(\d+\.\d+\.\d+(?:[-.][0-9A-Za-z.]+)?)"

# (file, pattern capturing a pinned version, how many matches there must be at least)
PINS = [
    ("deploy/cloudformation/sfdc-run-events.yaml", rf"^  PackageVersion:\n(?:    .*\n)*?    Default: {V}$", 1),
    ("deploy/terraform/variables.tf", rf'^variable "package_version" {{\n(?:  .*\n)*?  default += "{V}"$', 1),
    ("deploy/terraform/examples/basic/main.tf", rf"ref=v{V}\"", 1),
    ("deploy/terraform/examples/basic/main.tf", rf'package_version = "{V}"', 1),
    ("deploy/terraform/examples/basic/main.tf", rf"sfdc-run-events-{V}-", 1),
    ("deploy/terraform/tests/module.tftest.hcl", rf"/download/v{V}/sfdc-run-events-{V}-", 1),
    ("docs/deployment.md", rf"sfdc-run-events-{V}-", 1),
    ("docs/deployment.md", rf"ref=v{V}\"", 1),
    ("docs/deployment.md", rf'package_version = "{V}"', 1),
    ("docs/deployment.md", rf"^VERSION={V}$", 1),
    ("docs/deployment.md", rf"git checkout v{V}$", 1),
]


def app_version() -> str:
    tree = ast.parse((ROOT / "app/__init__.py").read_text())
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "__version__" for t in node.targets):
            if isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
                return node.value.value
            raise SystemExit("error: __version__ in app/__init__.py must be a string literal")
    raise SystemExit("error: app/__init__.py has no __version__")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--tag", help="release tag to check, e.g. v1.2.3")
    args = parser.parse_args()
    version = app_version()
    errors = []
    if args.tag is not None and args.tag != f"v{version}":
        errors.append(f"tag {args.tag} does not match app.__version__ {version}")
    for path, pattern, minimum in PINS:
        text = (ROOT / path).read_text()
        matches = list(re.finditer(pattern, text, re.MULTILINE))
        if len(matches) < minimum:
            errors.append(f"{path}: no pin found for /{pattern}/ (update this check if the file changed)")
        for m in matches:
            for found in m.groups():
                if found != version:
                    line = text.count("\n", 0, m.start()) + 1
                    errors.append(f"{path}:{line}: pins {found}, app.__version__ is {version}")
    for e in errors:
        print(f"error: {e}", file=sys.stderr)
    if not errors:
        print(f"all release pins are {version}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
