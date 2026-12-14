"""Salesforce REST/auth and the Monte Carlo push, with ``urlopen`` replaced (no network)."""

import http.client
import io
import json
import urllib.error

import pytest

from app import pusher as pusher_module
from app import sfdc as sfdc_module
from app.counters import Counters
from app.pusher import Pusher, PushError
from app.sfdc import BudgetExceeded, SalesforceAuthError, SalesforceClient, SalesforceLimitError

SECRET = {
    "connect_args": {
        "domain": "https://fake.example.invalid",
        "client_id": "fake-client",
        "client_secret": "not-a-real-secret",
    }
}


class _Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _http_error(url, code, body=b"{}"):
    return urllib.error.HTTPError(url, code, "err", {}, io.BytesIO(body))


class FakeUrlopen:
    """Answers token requests and REST GETs from a script of (status, body) per call."""

    def __init__(self, rest_script=None):
        self.requests = []
        self.rest_script = list(rest_script or [])
        self.tokens = 0

    def __call__(self, req, context=None, timeout=None):
        self.requests.append((req, timeout))
        url = req.full_url
        if url.endswith("/services/oauth2/token"):
            self.tokens += 1
            return _Resp(
                json.dumps(
                    {
                        "access_token": f"fake-access-{self.tokens}",
                        "instance_url": "https://fake.example.invalid",
                        "id": "https://login.example.invalid/id/00DFAKEORG000001/005FAKEUSER00001",
                    }
                ).encode()
            )
        status, body = self.rest_script.pop(0)
        if status != 200:
            raise _http_error(url, status, json.dumps(body).encode())
        return _Resp(json.dumps(body).encode())


@pytest.fixture
def fake_urlopen(monkeypatch):
    def make(rest_script=None):
        fake = FakeUrlopen(rest_script)
        monkeypatch.setattr(sfdc_module.urllib.request, "urlopen", fake)
        return fake

    return make


def test_token_is_cached_and_org_id_parsed(fake_urlopen):
    fake = fake_urlopen([(200, {"records": []}), (200, {"records": []})])
    client = SalesforceClient(SECRET)
    assert client.org_id == "00DFAKEORG000001"
    client.soql("SELECT Id FROM DataStream", "soql_DataStream")
    client.soql("SELECT Id FROM DataStream", "soql_DataStream")
    assert fake.tokens == 1
    assert client.counters.logins == 1
    assert client.counters.get("rest_calls", "soql_DataStream") == 2
    assert client.counters.get("rest_calls", "oauth_token") == 1


def test_401_logs_in_again_once(fake_urlopen):
    fake = fake_urlopen([(401, [{"errorCode": "INVALID_SESSION_ID"}]), (200, {"records": [{"Id": "x"}]})])
    client = SalesforceClient(SECRET)
    assert client.soql("SELECT Id FROM DataStream", "soql_DataStream") == [{"Id": "x"}]
    assert fake.tokens == 2


def test_second_401_is_raised(fake_urlopen):
    fake_urlopen([(401, []), (401, [])])
    with pytest.raises(RuntimeError, match="HTTP 401"):
        SalesforceClient(SECRET).soql("SELECT Id FROM DataStream", "soql_DataStream")


@pytest.mark.parametrize("status,body", [(403, [{"errorCode": "REQUEST_LIMIT_EXCEEDED"}]), (429, {})])
def test_limit_errors_are_recognised(fake_urlopen, status, body):
    fake_urlopen([(status, body)])
    with pytest.raises(SalesforceLimitError):
        SalesforceClient(SECRET).ssot_list("/ssot/search-index", "ssot_search_index")


def test_pagination_follows_next_urls(fake_urlopen):
    fake = fake_urlopen(
        [
            (200, {"records": [{"Id": "a"}], "nextRecordsUrl": "/services/data/v62.0/query/01gFAKE-2000"}),
            (200, {"records": [{"Id": "b"}]}),
            (200, {"searchIndexes": [{"id": "1"}], "nextPageUrl": "/services/data/v62.0/ssot/search-index?offset=1"}),
            (200, {"searchIndexes": [{"id": "2"}]}),
        ]
    )
    client = SalesforceClient(SECRET)
    assert [r["Id"] for r in client.soql("SELECT Id FROM DataStream", "soql_DataStream")] == ["a", "b"]
    assert [r["id"] for r in client.ssot_list("/ssot/search-index", "ssot_search_index")] == ["1", "2"]
    assert fake.requests[2][0].full_url.endswith("/services/data/v62.0/query/01gFAKE-2000")


def test_deadline_bounds_the_request_timeout(fake_urlopen):
    import time

    fake = fake_urlopen([(200, {"records": []})])
    client = SalesforceClient(SECRET)
    client.soql("SELECT Id FROM DataStream", "soql_DataStream", deadline=time.monotonic() + 5)
    assert fake.requests[-1][1] <= 5
    with pytest.raises(BudgetExceeded):
        client.soql("SELECT Id FROM DataStream", "soql_DataStream", deadline=time.monotonic() + 0.5)


def test_failed_login_raises_auth_error(monkeypatch):
    def fail(req, context=None, timeout=None):
        raise _http_error(req.full_url, 400, b'{"error":"invalid_grant"}')

    monkeypatch.setattr(sfdc_module.urllib.request, "urlopen", fail)
    with pytest.raises(SalesforceAuthError):
        SalesforceClient(SECRET).token()


def test_invalidate_only_drops_the_rejected_token(fake_urlopen):
    fake_urlopen()
    client = SalesforceClient(SECRET)
    tok = client.token()["access_token"]
    client.invalidate("some-older-token")
    assert client.token()["access_token"] == tok
    client.invalidate(tok)
    assert client.token()["access_token"] != tok


@pytest.mark.parametrize("args", [{}, {"domain": "d"}, {"domain": "d", "client_id": "c"}])
def test_incomplete_secret_is_rejected(args):
    with pytest.raises(ValueError):
        SalesforceClient({"connect_args": args})


# --- push -----------------------------------------------------------------------------------------

MC_SECRET = {"mcd_id": "fake-id", "mcd_token": "fake-token"}


def test_push_posts_the_runs_payload(monkeypatch):
    sent = []

    def fake(req, context=None, timeout=None):
        sent.append((req, timeout))
        return _Resp(b'{"invocation_id": "x"}')

    monkeypatch.setattr(pusher_module.urllib.request, "urlopen", fake)
    Pusher(False, "fake-container", "https://ingest.example.invalid/", MC_SECRET).push_batch(
        [{"run_source_id": "a:1"}], timeout=7
    )
    req, timeout = sent[0]
    assert req.full_url == "https://ingest.example.invalid/ingest/v1/etl/runs"
    assert req.get_method() == "POST" and timeout == 7
    assert req.headers["X-mcd-id"] == "fake-id" and req.headers["X-mcd-token"] == "fake-token"
    assert json.loads(req.data) == {
        "event_type": "ETLRUN",
        "resource": {"uuid": "fake-container", "resource_type": "salesforce-data-cloud"},
        "events": [{"run_source_id": "a:1"}],
    }


@pytest.mark.parametrize("status", [400, 429, 500])
def test_push_http_errors_raise_with_status(monkeypatch, status):
    def fake(req, context=None, timeout=None):
        raise _http_error(req.full_url, status)

    monkeypatch.setattr(pusher_module.urllib.request, "urlopen", fake)
    with pytest.raises(PushError) as e:
        Pusher(False, "c", "https://ingest.example.invalid", MC_SECRET).push_batch([{}], timeout=5)
    assert e.value.status == status


def test_push_error_keeps_a_short_redacted_excerpt_of_the_response(monkeypatch):
    body = b'{"error": "bad request for fake-id",\n "echo": "fake-token"} ' + b"x" * 500

    def fake(req, context=None, timeout=None):
        raise _http_error(req.full_url, 422, body)

    monkeypatch.setattr(pusher_module.urllib.request, "urlopen", fake)
    with pytest.raises(PushError) as e:
        Pusher(False, "c", "https://ingest.example.invalid", MC_SECRET).push_batch([{}], timeout=5)
    excerpt = e.value.body
    assert len(excerpt) == 200 and "\n" not in excerpt
    assert "fake-id" not in excerpt and "fake-token" not in excerpt and "[redacted]" in excerpt
    assert "fake-token" not in str(e.value)


@pytest.mark.parametrize(
    "error", [urllib.error.URLError("connection refused"), http.client.IncompleteRead(b""), TimeoutError()]
)
def test_push_network_error_raises(monkeypatch, error):
    def fake(req, context=None, timeout=None):
        raise error

    monkeypatch.setattr(pusher_module.urllib.request, "urlopen", fake)
    with pytest.raises(PushError):
        Pusher(False, "c", "https://ingest.example.invalid", MC_SECRET).push_batch([{}], timeout=5)


def test_push_rejects_oversized_batches_and_needs_a_key():
    with pytest.raises(ValueError):
        Pusher(True, "c", "https://x.invalid", None).push_batch([{}] * 101, timeout=5)
    with pytest.raises(ValueError):
        Pusher(False, "c", "https://x.invalid", {"mcd_id": "only-id"})


def test_dry_run_sends_nothing(monkeypatch):
    monkeypatch.setattr(pusher_module.urllib.request, "urlopen", lambda *a, **k: pytest.fail("network used"))
    Pusher(True, "", "https://x.invalid", None).push_batch([{"run_source_id": "a:1"}], timeout=5)


def test_rest_call_after_a_slow_login_respects_the_deadline(fake_urlopen, monkeypatch):
    fake_urlopen([(200, {"records": []})])
    client = SalesforceClient(SECRET)
    clock = [1000.0]
    monkeypatch.setattr(sfdc_module.time, "monotonic", lambda: clock[0])
    real_token = client.token

    def slow_token(timeout=15.0):
        clock[0] += 4.5  # the login takes most of what was left
        return real_token(timeout)

    monkeypatch.setattr(client, "token", slow_token)
    with pytest.raises(BudgetExceeded):
        client.soql("SELECT Id FROM DataStream", "soql_DataStream", deadline=1005.0)
    assert client.counters.get("rest_calls", "soql_DataStream") == 0


def test_check_token_refuses_a_dead_token_and_logs_in_again(fake_urlopen):
    fake = fake_urlopen([(200, {}), (401, [{"errorCode": "INVALID_SESSION_ID"}]), (200, {})])
    client = SalesforceClient(SECRET)
    client.token()
    client.counters = Counters()  # a new invocation
    client.check_token()
    assert fake.requests[-1][0].full_url.endswith(f"/services/data/{sfdc_module.API_VERSION}/")
    assert fake.tokens == 1
    client.counters = Counters()
    client.check_token()
    assert fake.tokens == 2
    assert client.counters.get("auth", "token_rejected_rest") == 1
    assert client.counters.get("rest_calls", "token_check") == 2


def test_check_token_is_skipped_when_this_invocation_already_used_the_token(fake_urlopen):
    fake = fake_urlopen([(200, {"records": []})])
    client = SalesforceClient(SECRET)
    client.token()
    client.check_token()  # just logged in: nothing to check
    client.soql("SELECT Id FROM DataStream", "soql_DataStream")
    client.check_token()  # a REST call already succeeded with this token
    assert not any(r.full_url.endswith(f"/{sfdc_module.API_VERSION}/") for r, _ in fake.requests)


def test_a_refused_request_other_than_401_still_proves_the_token(fake_urlopen):
    fake = fake_urlopen([(400, [{"errorCode": "MALFORMED_QUERY"}])])
    client = SalesforceClient(SECRET)
    client.token()
    client.counters = Counters()  # a new invocation
    with pytest.raises(RuntimeError, match="HTTP 400"):
        client.soql("SELECT Id FROM DataStream", "soql_DataStream")
    client.check_token()
    assert not any(r.full_url.endswith(f"/{sfdc_module.API_VERSION}/") for r, _ in fake.requests)


def test_a_server_error_does_not_prove_the_token(fake_urlopen):
    fake = fake_urlopen([(503, {"message": "maintenance"}), (200, {})])
    client = SalesforceClient(SECRET)
    client.token()
    client.counters = Counters()  # a new invocation
    with pytest.raises(RuntimeError, match="HTTP 503"):
        client.soql("SELECT Id FROM DataStream", "soql_DataStream")
    client.check_token()
    assert fake.requests[-1][0].full_url.endswith(f"/{sfdc_module.API_VERSION}/")
