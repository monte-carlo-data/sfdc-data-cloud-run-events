"""scripts/release_version.py (version from the tag, stamping, template, notes) and
scripts/check_versions.py (no release pinned in the repository)."""

import io
import json
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import check_versions  # noqa: E402
import release_version as rv  # noqa: E402

from tests.test_cloudformation import _Loader, _resolve  # noqa: E402

TEMPLATE = ROOT / "deploy/cloudformation/sfdc-run-events.yaml"


@pytest.mark.parametrize(("tag", "version"), [("v1.2.3", "1.2.3"), ("v0.10.0", "0.10.0"), ("v10.0.12", "10.0.12")])
def test_version_from_a_release_tag(tag, version):
    assert rv.version_from_tag(tag) == version


@pytest.mark.parametrize(
    "tag",
    [
        "1.2.3",
        "v1.2",
        "v1.2.3.4",
        "v1.2.3-rc1",
        "v1.2.3+build",
        "V1.2.3",
        "v01.2.3",
        "v1.2.3 ",
        "release-1.2.3",
        "v",
        "v1.2.1\u0663",
    ],
)
def test_other_tags_are_refused(tag):
    with pytest.raises(rv.ReleaseError, match="not vX.Y.Z"):
        rv.version_from_tag(tag)


def test_the_repository_holds_the_development_version():
    from app import __version__

    assert __version__ == rv.DEV_VERSION
    assert rv.VERSION.fullmatch(rv.DEV_VERSION)  # a dev build can be deployed for testing


def test_stamp_changes_only_the_version():
    source = (ROOT / "app/__init__.py").read_text()
    out = rv.stamp(source, "1.2.3")
    assert rv.module_version(out) == "1.2.3"
    assert out.replace('"1.2.3"', f'"{rv.DEV_VERSION}"') == source
    assert rv.stamp(source, rv.DEV_VERSION) == source


@pytest.mark.parametrize("version", ["v1.2.3", "1.2", '1.2.3"; import os; "', "1.2.3\n", "", "1.2.\u0663"])
def test_stamp_refuses_a_bad_version(version):
    with pytest.raises(rv.ReleaseError):
        rv.stamp('__version__ = "0.0.0-dev"\n', version)


@pytest.mark.parametrize("source", ["x = 1\n", '__version__ = "a"\n__version__ = "b"\n', "__version__ = VERSION\n"])
def test_stamp_needs_exactly_one_literal_assignment(source):
    with pytest.raises(rv.ReleaseError):
        rv.stamp(source, "1.2.3")


def test_rendered_template_defaults_to_the_version_and_differs_by_one_line():
    source = TEMPLATE.read_text()
    assert rv.template_default(source) is None

    out = rv.render_template(source, "1.2.3")

    added = [line for line in out.splitlines() if line not in source.splitlines()]
    assert added == ["    Default: 1.2.3"]
    assert len(out.splitlines()) == len(source.splitlines()) + 1
    template = yaml.load(out, Loader=_Loader)  # noqa: S506 - a SafeLoader subclass
    assert template["Parameters"]["PackageVersion"]["Default"] == "1.2.3"
    assert template["Parameters"]["PackageVersion"]["Type"] == "String"
    rv.check_template(out, "1.2.3")


def test_the_rendered_template_deploys_the_release_zip_with_no_parameter():
    template = yaml.load(rv.render_template(TEMPLATE.read_text(), "4.5.6"), Loader=_Loader)  # noqa: S506
    _, resources = _resolve(template)
    assert resources["Function"]["Properties"]["Code"]["S3Key"] == "sfdc-run-events-4.5.6-arm64.zip"


def test_render_refuses_a_template_that_already_has_a_default():
    with pytest.raises(rv.ReleaseError, match="already has a default"):
        rv.render_template(rv.render_template(TEMPLATE.read_text(), "1.2.3"), "1.2.4")


def test_check_template_refuses_another_version():
    out = rv.render_template(TEMPLATE.read_text(), "1.2.3")
    with pytest.raises(rv.ReleaseError, match="1.2.4"):
        rv.check_template(out, "1.2.4")
    with pytest.raises(rv.ReleaseError, match="None"):
        rv.check_template(TEMPLATE.read_text(), "1.2.3")


def _zip(path: Path, version: str) -> Path:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("app/__init__.py", rv.stamp((ROOT / "app/__init__.py").read_text(), version))
    path.write_bytes(buf.getvalue())
    return path


def test_check_zip(tmp_path):
    rv.check_zip(_zip(tmp_path / "sfdc-run-events-1.2.3-arm64.zip", "1.2.3"), "1.2.3")
    with pytest.raises(rv.ReleaseError, match="app.__version__ is '0.0.0-dev'"):
        rv.check_zip(_zip(tmp_path / "sfdc-run-events-1.2.3-x86_64.zip", rv.DEV_VERSION), "1.2.3")
    with pytest.raises(rv.ReleaseError, match="is not named"):
        rv.check_zip(_zip(tmp_path / "sfdc-run-events-1.2.4-arm64.zip", "1.2.3"), "1.2.3")


GENERATED = "## What's Changed\r\n* Something by @someone in https://example.com/pull/1\r\n"


def test_notes_keep_the_text_and_replace_their_own_blocks():
    building = rv.release_notes(GENERATED, "building", [])
    assert building.index(rv.STATUS_START) < building.index("## What's Changed")

    sums = ["abc  sfdc-run-events-1.2.3-arm64.zip\n", "def  sfdc-run-events.yaml"]
    done = rv.release_notes(building, "done", sums)
    assert rv.STATUS_START not in done
    assert "* Something by @someone" in done and "\r" not in done
    assert done.index("## What's Changed") < done.index(
        "abc  sfdc-run-events-1.2.3-arm64.zip\ndef  sfdc-run-events.yaml"
    )
    assert rv.release_notes(done, "done", sums) == done  # a re-run adds nothing

    failed = rv.release_notes(done, "failed", [])
    assert "[!WARNING]" in failed and failed.count(rv.FILES_START) == 1
    assert rv.release_notes(failed, "done", sums) == done


@pytest.mark.parametrize("drop", [rv.STATUS_START, rv.STATUS_END], ids=["start deleted", "end deleted"])
def test_a_notice_with_a_marker_deleted_by_hand_is_still_replaced(drop):
    edited = rv.release_notes(GENERATED, "building", []).replace(drop, "")

    out = rv.release_notes(edited, "failed", [])

    assert "[!NOTE]" not in out and "being built" not in out
    assert out.count("[!WARNING]") == 1
    assert "* Something by @someone" in out
    assert rv.release_notes(out, "done", []) == rv.release_notes(GENERATED, "done", [])


def test_files_block_with_its_end_deleted_by_hand_is_replaced():
    done = rv.release_notes(GENERATED, "done", ["abc  x.zip"])
    assert rv.release_notes(done.replace(rv.FILES_END, ""), "done", ["abc  x.zip"]) == done


def test_release_complete():
    files = sorted(rv.release_files("1.2.3"))
    assert len(files) == 6
    body = rv.release_notes(GENERATED, "done", ["abc  x.zip"])
    assert rv.release_complete("v1.2.3", [*files, "extra.txt"], body)
    assert not rv.release_complete("v1.2.3", files[1:], body)
    assert not rv.release_complete("v1.2.3", files, GENERATED)  # checksums not in the notes yet
    assert not rv.release_complete("v1.2.4", files, body)
    assert not rv.release_complete("not-a-tag", files, body)


def test_notes_for_an_empty_body():
    assert rv.release_notes("", "done", ["abc  x.zip"]).startswith(rv.FILES_START)
    with pytest.raises(rv.ReleaseError):
        rv.release_notes("", "published", [])


def test_the_repository_pins_no_release():
    assert check_versions.check(ROOT, check_versions.tracked_files()) == []


def _repo(tmp_path: Path, files: dict[str, str]) -> Path:
    for name in ["app/__init__.py", check_versions.TEMPLATE, check_versions.VARIABLES]:
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text((ROOT / name).read_text())
    for name, text in files.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text)
    return tmp_path


V = "4.5.6"
PINS = [
    f"curl -fLO $BASE/sfdc-run-events-{V}-arm64.zip",
    f"docker tag sfdc-run-events:{V}-arm64 repo",
    f"--build-arg SFDC_RUN_EVENTS_VERSION={V}",
    f"scripts/build.sh --version {V} arm64",
    f"https://github.com/o/r/releases/download/v{V}/x.zip",
    f'source = "github.com/o/r//deploy/terraform?ref=v{V}"',
    f"git checkout v{V}",
    f'  package_version = "{V}"',
    f"--parameter-overrides PackageVersion={V}",
    f"VERSION={V}",
    f"--build-arg VERSION={V}",
]


@pytest.mark.parametrize("line", PINS)
def test_a_pinned_release_is_found(tmp_path, line):
    root = _repo(tmp_path, {"docs/x.md": f"text\n{line}\n"})
    [error] = check_versions.check(root, ["docs/x.md"])
    assert error.startswith("docs/x.md:2: pins release 4.5.6")


def test_placeholders_and_prose_are_not_pins(tmp_path):
    text = (
        "sfdc-run-events:0.0.0-dev-arm64\nPYTHON_VERSION=3.12.4\nVERSION=<version>\ngit checkout v<version>\nsfdc-run-events-<version>-arm64.zip\n"
        "The module of 0.4.0 and earlier, 0.3.1 and later.\nsfdc-run-events-$VERSION-$ARCH.zip\n"
    )
    root = _repo(tmp_path, {"docs/x.md": text})
    assert check_versions.check(root, ["docs/x.md"]) == []


def test_the_test_version_is_allowed_in_tests_only(tmp_path):
    line = f'package_version = "{check_versions.TEST_VERSION}"\n'
    root = _repo(tmp_path, {"tests/a.tf": line, "deploy/terraform/tests/b.hcl": line, "docs/c.md": line})
    errors = check_versions.check(root, ["tests/a.tf", "deploy/terraform/tests/b.hcl", "docs/c.md"])
    assert [e.split(":")[0] for e in errors] == ["docs/c.md"]


def test_a_pinned_app_version_or_default_is_found(tmp_path):
    root = _repo(tmp_path, {})
    (root / "app/__init__.py").write_text('__version__ = "1.2.3"\n')
    variables = root / check_versions.VARIABLES
    variables.write_text(
        variables.read_text().replace("  type        = string\n", '  type = string\n  default = "1.2.3"\n', 1)
    )
    template = root / check_versions.TEMPLATE
    template.write_text(rv.render_template(template.read_text(), "1.2.3"))

    errors = check_versions.check(root, [])

    assert len(errors) == 3
    assert "app/__init__.py" in errors[0]
    assert "PackageVersion must have no Default" in errors[1]
    assert "package_version must have no default" in errors[2]


def test_command_line(tmp_path):
    def run(*args):
        return subprocess.run(
            [sys.executable, str(ROOT / "scripts/release_version.py"), *args], capture_output=True, text=True
        )

    assert run("tag", "v1.2.3").stdout == "1.2.3\n"
    bad = run("tag", "v1.2.3-rc1")
    assert bad.returncode == 1 and "not vX.Y.Z" in bad.stderr
    assert run("nonsense").returncode == 2

    out = tmp_path / "t.yaml"
    assert run("render-template", str(TEMPLATE), str(out), "1.2.3").returncode == 0
    assert run("check-template", str(out), "1.2.3").returncode == 0
    assert run("check-template", str(out), "1.2.4").returncode == 1

    init = tmp_path / "__init__.py"
    init.write_text((ROOT / "app/__init__.py").read_text())
    assert run("stamp", str(init), "1.2.3").returncode == 0
    assert rv.module_version(init.read_text()) == "1.2.3"
    z = _zip(tmp_path / "sfdc-run-events-1.2.3-arm64.zip", "1.2.3")
    assert run("check-zip", str(z), "1.2.3").returncode == 0

    release = tmp_path / "release.json"
    names = [{"name": n} for n in rv.release_files("1.2.3")]
    release.write_text(json.dumps({"assets": names, "body": rv.release_notes("", "done", ["abc  x.zip"])}))
    assert run("complete", "v1.2.3", str(release)).returncode == 0
    release.write_text(json.dumps({"assets": names[:5], "body": None}))
    assert run("complete", "v1.2.3", str(release)).returncode == 1

    check = subprocess.run([sys.executable, str(ROOT / "scripts/check_versions.py")], capture_output=True, text=True)
    assert check.returncode == 0, check.stderr


def _release(**fields):
    return {"isDraft": False, "isPrerelease": False, "assets": [], "body": GENERATED, **fields}


def test_mark_makes_a_published_release_without_files_a_pre_release_and_records_its_state():
    change = rv.mark(_release(), "v1.2.3", "v1.2.3", "building")

    assert change["prerelease"] is True
    assert "being built" in change["body"] and "* Something by @someone" in change["body"]
    assert rv.recorded_state(change["body"]) == (False, True)


def test_mark_keeps_the_first_recorded_state():
    building = rv.mark(_release(), "v1.2.3", "v1.2.3", "building")
    # Now a pre-release, so no longer Latest: a later mark must not record that.
    later = _release(isPrerelease=True, body=building["body"])

    failed = rv.mark(later, "v1.2.3", "v1.2.2", "failed")
    again = rv.mark(_release(isPrerelease=True, body=failed["body"]), "v1.2.3", "v1.2.2", "building")

    assert rv.recorded_state(failed["body"]) == (False, True)
    assert "[!WARNING]" in failed["body"] and "being built" not in failed["body"]
    assert rv.recorded_state(again["body"]) == (False, True)


def test_mark_leaves_drafts_releases_with_files_and_complete_releases():
    body = rv.release_notes(GENERATED, "done", ["abc  x.zip"])
    complete = [{"name": n} for n in rv.release_files("1.2.3")]
    assert rv.mark(_release(isDraft=True), "v1.2.3", "", "building") is None
    assert rv.mark(_release(assets=[{"name": "sfdc-run-events.yaml"}]), "v1.2.3", "", "building") is None
    assert rv.mark(_release(assets=complete, body=body), "v1.2.3", "v1.2.3", "failed") is None
    assert rv.mark(_release(assets=complete[:3]), "v1.2.3", "v1.2.3", "failed")["prerelease"] is True


@pytest.mark.parametrize(
    ("before", "latest_at_finish", "prerelease", "make_latest"),
    [
        ((False, True), "v1.2.2", False, "true"),  # was Latest: Latest again
        ((False, True), "", False, "true"),  # no Latest release meanwhile
        ((False, False), "v1.3.0", False, "false"),  # an older version published after a newer one
        ((True, False), "v1.2.2", True, "false"),  # published as a pre-release on purpose
        ((False, True), "v1.3.0", False, "false"),  # a higher version became Latest meanwhile
    ],
)
def test_finish_restores_the_recorded_state(before, latest_at_finish, prerelease, make_latest):
    marked = rv.release_notes(GENERATED, "building", [], before)

    change = rv.finish(_release(isPrerelease=True, body=marked), "v1.2.3", latest_at_finish, ["abc  x.zip"])

    assert change["prerelease"] is prerelease and change["make_latest"] == make_latest
    assert change["draft"] is False
    assert rv.STATUS_START not in change["body"] and "release-workflow-original" not in change["body"]
    assert "abc  x.zip" in change["body"]


def test_finish_publishes_a_draft_and_lets_github_pick_latest():
    assert rv.finish(_release(isDraft=True), "v1.2.3", "v1.3.0", [])["make_latest"] == "legacy"
    draft_pre = rv.finish(_release(isDraft=True, isPrerelease=True), "v1.2.3", "", [])
    assert draft_pre["make_latest"] == "false" and "prerelease" not in draft_pre


def test_finish_leaves_the_state_of_a_release_it_never_marked():
    change = rv.finish(_release(isPrerelease=True), "v1.2.3", "v1.2.2", [])
    assert change.keys() == {"body", "draft"}


def test_a_stray_recorded_state_is_removed_with_the_notice():
    marked = rv.release_notes(GENERATED, "building", [], (False, True)).replace(rv.STATUS_START, "")
    assert "release-workflow-original" not in rv.release_notes(marked, "done", [])


FAKE_GH = """#!/usr/bin/env bash
# Answers from $FAKE_DIR/answers, one line per call: ok, notfound or error.
n=$(cat "$FAKE_DIR/calls" 2>/dev/null || echo 0); n=$((n + 1)); echo "$n" > "$FAKE_DIR/calls"
case "$(sed -n "${n}p" "$FAKE_DIR/answers")" in
  ok) echo '{"isDraft":false}' ;;
  notfound) if [ "$1" = api ]; then echo "gh: Not Found (HTTP 404)" >&2; else echo "release not found" >&2; fi; exit 1 ;;
  *) echo "HTTP 502: Bad Gateway" >&2; exit 1 ;;
esac
"""


@pytest.mark.parametrize(
    ("command", "answers", "code", "calls"),
    [
        (["view", "v1.2.3", "isDraft"], ["ok"], 0, 1),
        (["view", "v1.2.3", "isDraft"], ["error", "error", "ok"], 0, 3),
        (["view", "v1.2.3", "isDraft"], ["notfound"], 1, 1),
        (["view", "v1.2.3", "isDraft"], ["error", "notfound"], 1, 2),
        (["view", "v1.2.3", "isDraft"], ["error"] * 3, 2, 3),
        (["latest"], ["notfound"], 0, 1),
        (["latest"], ["error"] * 3, 2, 3),
    ],
)
def test_release_api_retries_errors_and_reports_a_missing_release(tmp_path, command, answers, code, calls):
    gh = tmp_path / "gh"
    gh.write_text(FAKE_GH)
    gh.chmod(0o755)
    (tmp_path / "answers").write_text("\n".join(answers) + "\n")
    env = {
        "PATH": "/usr/bin:/bin",
        "GH": str(gh),
        "FAKE_DIR": str(tmp_path),
        "GITHUB_REPOSITORY": "example/example",
        "RELEASE_API_ATTEMPTS": "3",
        "RELEASE_API_DELAY": "0",
    }
    result = subprocess.run(["bash", str(ROOT / "scripts/release_api.sh"), *command], env=env, capture_output=True)
    assert result.returncode == code, result.stderr
    assert int((tmp_path / "calls").read_text()) == calls
