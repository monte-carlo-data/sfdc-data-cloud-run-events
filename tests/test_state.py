import json

import pytest
from botocore.exceptions import ClientError

from app.state import CHECKPOINT, JOB_INDEX, StateStore
from tests.fakes import FakeS3


def _store(s3, uri="s3://fake-bucket/some/prefix/") -> StateStore:
    return StateStore(uri, None, s3_client=s3)


def test_objects_live_under_the_prefix():
    s3 = FakeS3()
    store = _store(s3)
    store.write(CHECKPOINT, {"a": 1})
    store.write(JOB_INDEX, {"b": 2})
    assert set(s3.objects) == {"some/prefix/checkpoint.json", "some/prefix/job_index.json"}
    assert store.read(CHECKPOINT) == {"a": 1}
    assert store.location(JOB_INDEX) == "s3://fake-bucket/some/prefix/job_index.json"


def test_prefix_is_optional():
    s3 = FakeS3()
    _store(s3, "s3://fake-bucket").write(CHECKPOINT, {})
    assert set(s3.objects) == {"checkpoint.json"}


def test_missing_object_reads_as_none():
    assert _store(FakeS3()).read(CHECKPOINT) is None


@pytest.mark.parametrize("code", ["AccessDenied", "SlowDown", "InternalError"])
def test_other_storage_errors_are_raised_not_treated_as_missing(code):
    s3 = FakeS3()
    s3.get_error = code
    with pytest.raises(ClientError):
        _store(s3).read(CHECKPOINT)


@pytest.mark.parametrize("body", [b"{not json", b"null", b"[]", b'"text"', b"42"])
def test_unusable_object_reads_as_none(body):
    s3 = FakeS3()
    s3.objects["some/prefix/checkpoint.json"] = body
    assert _store(s3).read(CHECKPOINT) is None


@pytest.mark.parametrize("uri", ["bucket/key", "s3://", "s3://fake-bucket/old/checkpoint.json"])
def test_bad_uri_is_rejected(uri):
    with pytest.raises(ValueError):
        StateStore(uri, None, s3_client=FakeS3())


def test_local_directory_round_trip(tmp_path):
    store = StateStore(None, str(tmp_path / "state"))
    assert store.read(CHECKPOINT) is None
    store.write(CHECKPOINT, {"x": [1, 2]})
    assert json.loads((tmp_path / "state" / "checkpoint.json").read_text()) == {"x": [1, 2]}
    assert store.read(CHECKPOINT) == {"x": [1, 2]}


def test_failed_local_write_leaves_no_temp_file(tmp_path, monkeypatch):
    store = StateStore(None, str(tmp_path))

    def boom(src, dst):
        raise OSError("disk full")

    monkeypatch.setattr("app.state.os.replace", boom)
    with pytest.raises(OSError):
        store.write(CHECKPOINT, {})
    assert list(tmp_path.iterdir()) == []


def test_access_denied_names_the_missing_permissions(caplog):
    s3 = FakeS3()
    s3.get_error = "AccessDenied"
    with pytest.raises(ClientError):
        _store(s3).read(CHECKPOINT)
    message = caplog.records[-1].getMessage()
    assert "s3:GetObject" in message and "s3:ListBucket" in message
