"""The release version: taken from the release tag, written into a build, and checked in its output.

The repository pins no release version. app/__init__.py holds DEV_VERSION, the CloudFormation
template's PackageVersion has no default, and the release workflow writes the tag's version into the
zips and into the template it attaches to the release.

    python3 scripts/release_version.py tag v1.2.3                     prints 1.2.3; fails unless vX.Y.Z
    python3 scripts/release_version.py stamp <app/__init__.py> 1.2.3  sets __version__ in that file
    python3 scripts/release_version.py render-template <in.yaml> <out.yaml> 1.2.3
                                                                       copy with PackageVersion's default
    python3 scripts/release_version.py check-zip <zip> 1.2.3          the zip is that version
    python3 scripts/release_version.py check-template <yaml> 1.2.3    PackageVersion defaults to it
    python3 scripts/release_version.py notes <body.md> building|failed|done [<file.sha256> ...]
                                                                       release notes with a status
                                                                       notice and the checksums
    python3 scripts/release_version.py mark v1.2.3 <release.json> <latest tag> building|failed
                                                                       the release PATCH for a notice
                                                                       (exit 3: nothing to do)
    python3 scripts/release_version.py finish v1.2.3 <release.json> <latest tag> [<file.sha256> ...]
                                                                       the release PATCH once complete
    python3 scripts/release_version.py complete v1.2.3 <release.json>  exit 0 if the release (gh
                                                                       release view --json assets,body)
                                                                       has all its files

Standard library only: the container build runs `stamp` with the build image's Python.
"""

import ast
import json
import re
import sys
import zipfile
from pathlib import Path

# __version__ in the repository and in any build not given a version. Not a release: no tag has it.
DEV_VERSION = "0.0.0-dev"

# A release tag: v and three numbers, no leading zeros, nothing after.
TAG = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
# Any version a build accepts: the pattern of the template's PackageVersion and the module's
# package_version, so a build's version can always be deployed. It also keeps the version safe in a
# file name and a Python string literal.
# [0-9], not \\d: \\d also matches other scripts' digits, such as ٣.
VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+(?:[-.][0-9A-Za-z.]+)?")

_ASSIGNMENT = re.compile(r'^__version__ = "[^"\n]*"$', re.MULTILINE)
# The PackageVersion parameter of the template: its header line and its indented lines.
_PARAMETER = re.compile(r"^  PackageVersion:\n((?:    .*\n)+)", re.MULTILINE)


class ReleaseError(Exception):
    pass


def version_from_tag(tag: str) -> str:
    if not TAG.fullmatch(tag):
        raise ReleaseError(f"release tag {tag!r} is not vX.Y.Z (for example v1.2.3)")
    return tag[1:]


def check_version(version: str) -> str:
    if not VERSION.fullmatch(version):
        raise ReleaseError(f"version {version!r} does not look like 1.2.3")
    return version


def module_version(source: str) -> str:
    """__version__ of a module's source; it must be a string literal."""
    for node in ast.parse(source).body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == "__version__" for t in node.targets
        ):
            if isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
                return node.value.value
            raise ReleaseError("__version__ must be a string literal")
    raise ReleaseError("no __version__ found")


def stamp(source: str, version: str) -> str:
    """The module's source with __version__ set to version, everything else unchanged."""
    check_version(version)
    if len(_ASSIGNMENT.findall(source)) != 1:
        raise ReleaseError('expected exactly one line __version__ = "..."')
    out = _ASSIGNMENT.sub(f'__version__ = "{version}"', source)
    if module_version(out) != version:
        raise ReleaseError("__version__ was not replaced")
    return out


def _package_version(template: str) -> re.Match:
    found = list(_PARAMETER.finditer(template))
    if len(found) != 1:
        raise ReleaseError("expected exactly one PackageVersion parameter in the template")
    return found[0]


def template_default(template: str) -> str | None:
    """The default of PackageVersion, or None without one."""
    body = _package_version(template).group(1)
    defaults = re.findall(r"^    Default: *(.*)$", body, re.MULTILINE)
    if len(defaults) > 1:
        raise ReleaseError("PackageVersion has more than one Default")
    return defaults[0].strip().strip("'\"") if defaults else None


def render_template(template: str, version: str) -> str:
    """The template with PackageVersion defaulting to version: one line added, nothing else changed."""
    check_version(version)
    match = _package_version(template)
    if template_default(template) is not None:
        raise ReleaseError("PackageVersion already has a default; the template in the repository must have none")
    body = match.group(1)
    type_line = re.search(r"^    Type: String\n", body, re.MULTILINE)
    if type_line is None:
        raise ReleaseError("PackageVersion has no 'Type: String' line")
    at = match.start(1) + type_line.end()
    out = f"{template[:at]}    Default: {version}\n{template[at:]}"
    check_template(out, version)
    return out


def check_template(template: str, version: str) -> None:
    found = template_default(template)
    if found != version:
        raise ReleaseError(f"the template's PackageVersion defaults to {found!r}, not {version!r}")


def check_zip(path: Path, version: str) -> None:
    """The zip's name and app.__version__ inside it are version."""
    match = re.fullmatch(r"sfdc-run-events-(.+)-(arm64|x86_64)\.zip", path.name)
    if match is None or match.group(1) != version:
        raise ReleaseError(f"{path.name} is not named sfdc-run-events-{version}-<arch>.zip")
    with zipfile.ZipFile(path) as zf:
        found = module_version(zf.read("app/__init__.py").decode())
    if found != version:
        raise ReleaseError(f"{path.name}: app.__version__ is {found!r}, not {version!r}")


# Release notes: the person's text is kept; the workflow only adds or replaces its own two blocks,
# a status notice at the top and the checksums at the bottom, each between its markers.
STATUS_START, STATUS_END = "<!-- release-workflow-status -->", "<!-- /release-workflow-status -->"
FILES_START, FILES_END = "<!-- release-workflow-files -->", "<!-- /release-workflow-files -->"
STATUS = {
    "building": (
        "> [!NOTE]\n"
        "> The files of this release are being built. Wait until the zips, their `.sha256` files and\n"
        "> `sfdc-run-events.yaml` are attached below before you deploy it."
    ),
    "failed": (
        "> [!WARNING]\n"
        "> Building the files of this release failed, so they are missing or incomplete. Don't deploy\n"
        "> this release; this notice goes away when a build succeeds."
    ),
    "done": None,
}


def _without_blocks(body: str, start: str, end: str) -> str:
    return re.sub(rf"\n*{re.escape(start)}.*?{re.escape(end)}\n*", "\n\n", body, flags=re.DOTALL)


# The release's own state before the workflow marked it as a pre-release, kept in the status block so
# that publish restores it, whatever happened in between (a failure, re-runs).
_ORIGINAL = re.compile(r"<!-- release-workflow-original prerelease=(true|false) latest=(true|false) -->")


def recorded_state(body: str) -> tuple[bool, bool] | None:
    """(prerelease, latest) of the release before the workflow marked it, or None if it never did."""
    found = _ORIGINAL.search(body)
    return (found.group(1) == "true", found.group(2) == "true") if found else None


def _strip_status(body: str) -> str:
    """The body without status notices. A marker left without its pair (the other one deleted by
    hand) goes too, with the block quote next to it, so notices never stack."""
    body = _without_blocks(body, STATUS_START, STATUS_END)
    body = re.sub(rf"\n*{_ORIGINAL.pattern}\n*", "\n\n", body)
    body = re.sub(rf"\n*{re.escape(STATUS_START)}(?:\n>[^\n]*)*\n*", "\n\n", body)
    body = re.sub(rf"(?:^|\n)(?:>[^\n]*\n)*{re.escape(STATUS_END)}\n*", "\n\n", body)
    return body.strip()


def _strip_files(body: str) -> str:
    """The body without the files block. It is always last, so a start marker left without its end
    takes the rest of the body with it; an end marker left alone is dropped."""
    body = _without_blocks(body, FILES_START, FILES_END)
    body = body.split(FILES_START, 1)[0]
    return body.replace(FILES_END, "").strip()


def release_notes(body: str, status: str, checksums: list[str], original: tuple[bool, bool] | None = None) -> str:
    """The release body with the status notice replaced and, if checksums are given, the files block.

    checksums are lines in the `sha256sum` format. original, (prerelease, latest) before the workflow
    marked the release, is kept with a notice; a state already recorded in the body wins over it, and
    "done" drops it. Running it again with the same arguments gives the same text, so a re-run of the
    workflow doesn't repeat a block.
    """
    if status not in STATUS:
        raise ReleaseError(f"unknown status {status!r}")
    body = body.replace("\r\n", "\n")
    record = recorded_state(body) or original
    body = _strip_status(body)
    parts = []
    if STATUS[status]:
        state = ""
        if record:
            state = f"\n<!-- release-workflow-original prerelease={str(record[0]).lower()} latest={str(record[1]).lower()} -->"
        parts.append(f"{STATUS_START}{state}\n{STATUS[status]}\n{STATUS_END}")
    if checksums:
        body = _strip_files(body)
    if body:
        parts.append(body)
    if checksums:
        lines = "\n".join(line.strip() for line in checksums if line.strip())
        parts.append(
            f"{FILES_START}\n## Files\n\n"
            "Deployment zips for the Salesforce Data Cloud run-events collector and the CloudFormation\n"
            "template for this version. See docs/deployment.md to deploy or upgrade. SHA-256:\n\n"
            f"```\n{lines}\n```\n{FILES_END}"
        )
    return "\n\n".join(parts) + "\n"


def release_files(version: str) -> set[str]:
    """The files the workflow attaches to a release of that version."""
    zips = {f"sfdc-run-events-{version}-{arch}.zip" for arch in ("arm64", "x86_64")}
    return zips | {f"{z}.sha256" for z in zips} | {"sfdc-run-events.yaml", "sfdc-run-events.yaml.sha256"}


def release_complete(tag: str, asset_names: list[str], body: str) -> bool:
    """Whether a release already has every file and its checksums in the notes: a failed re-run of a
    release that had succeeded must not mark it as failed."""
    try:
        expected = release_files(version_from_tag(tag))
    except ReleaseError:
        return False
    return expected <= set(asset_names) and FILES_START in body and FILES_END in body


def _version_key(tag: str) -> tuple[int, int, int] | None:
    try:
        return tuple(int(n) for n in version_from_tag(tag).split("."))  # type: ignore[return-value]
    except ReleaseError:
        return None


def mark(release: dict, tag: str, latest_tag: str, status: str) -> dict | None:
    """The change (a PATCH of the release) that shows a status notice on a published release and makes
    it a pre-release, so that a release without its files is never the Latest one; None when there is
    nothing to do.

    release is `gh release view --json isDraft,isPrerelease,assets,body`; latest_tag the tag of the
    Latest release ("" if none). The release's own state (pre-release, Latest) is recorded the first
    time, for finish() to restore.
    """
    if status not in ("building", "failed"):
        raise ReleaseError(f"unknown status {status!r}")
    if release.get("isDraft"):
        return None  # invisible to customers; published by the workflow once complete
    body = release.get("body") or ""
    names = [a["name"] for a in release.get("assets") or []]
    if status == "building" and names:
        return None  # a re-run: the release already has files, and a notice if it needs one
    if status == "failed" and release_complete(tag, names, body):
        return None  # a failed re-run of a release that had succeeded
    original = (bool(release.get("isPrerelease")), latest_tag == tag)
    return {"body": release_notes(body, status, [], original), "prerelease": True}


def finish(release: dict, tag: str, latest_tag: str, checksums: list[str]) -> dict:
    """The change (a PATCH of the release) once its files are attached: the notes with the checksums
    and without a notice, published, and the pre-release and Latest state it had before mark().

    A release the workflow never marked keeps its state; a draft (a bare tag, or a draft saved by
    hand) is published as it is and GitHub picks the Latest release ("legacy": by date and version).
    A release that was Latest gets it back unless a higher version has become Latest meanwhile.
    """
    body = release.get("body") or ""
    record = recorded_state(body)
    change: dict = {"body": release_notes(body, "done", checksums), "draft": False}
    if record:
        prerelease, was_latest = record
        ours, latest = _version_key(tag), _version_key(latest_tag)
        newer_is_latest = ours is not None and latest is not None and latest > ours
        change["prerelease"] = prerelease
        change["make_latest"] = "true" if was_latest and not prerelease and not newer_is_latest else "false"
    elif release.get("isDraft"):
        change["make_latest"] = "false" if release.get("isPrerelease") else "legacy"
    return change


def main(argv: list[str]) -> int:
    command, *args = argv or [""]
    try:
        if command == "tag" and len(args) == 1:
            print(version_from_tag(args[0]))
        elif command == "stamp" and len(args) == 2:
            path = Path(args[0])
            path.write_text(stamp(path.read_text(), args[1]))
        elif command == "render-template" and len(args) == 3:
            Path(args[1]).write_text(render_template(Path(args[0]).read_text(), args[2]))
        elif command == "check-zip" and len(args) >= 2:
            *zips, version = args
            for z in zips:
                check_zip(Path(z), version)
                print(f"{z}: {version}")
        elif command == "check-template" and len(args) == 2:
            check_template(Path(args[0]).read_text(), args[1])
            print(f"{args[0]}: PackageVersion defaults to {args[1]}")
        elif command == "mark" and len(args) == 4:
            change = mark(json.loads(Path(args[1]).read_text()), args[0], args[2], args[3])
            if change is None:
                return 3
            print(json.dumps(change))
        elif command == "finish" and len(args) >= 3:
            checksums = [line for f in args[3:] for line in Path(f).read_text().splitlines()]
            print(json.dumps(finish(json.loads(Path(args[1]).read_text()), args[0], args[2], checksums)))
        elif command == "complete" and len(args) == 2:
            release = json.loads(Path(args[1]).read_text())
            names = [a["name"] for a in release.get("assets") or []]
            return 0 if release_complete(args[0], names, release.get("body") or "") else 1
        elif command == "notes" and len(args) >= 2:
            checksums = [line for f in args[2:] for line in Path(f).read_text().splitlines()]
            sys.stdout.write(release_notes(Path(args[0]).read_text(), args[1], checksums))
        else:
            print(__doc__, file=sys.stderr)
            return 2
    except ReleaseError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
