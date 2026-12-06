"""Ozone label client: payloads, sessions, failure classes, and secret hygiene.

HTTP transport tests use simulated handlers; nothing here opens a socket.
"""

from __future__ import annotations

from email.utils import format_datetime
from email.message import Message
from datetime import datetime, timezone
import io
import json
from typing import Any, Mapping
from types import SimpleNamespace
from urllib.error import HTTPError, URLError
from urllib.request import HTTPSHandler
from urllib.response import addinfourl

import pytest

from label_publisher import ozone_client
from label_publisher.errors import (
    EXIT_LABELER_REJECTED,
    EXIT_LOGIN_RATE_LIMITED,
    PermanentPublicationError,
    PublisherHalt,
    RateLimitedPublicationError,
    TransientPublicationError,
)
from label_publisher.ozone_client import (
    HttpResponse,
    LiveLabelerSettings,
    OzoneLabelClient,
    TransportError,
    UrllibTransport,
    credentials_from_environment,
    parse_retry_after,
)
from spoiler_interface.spoiler_interface import LabelJob


PASSWORD = "secret-app-password-sentinel"
ACCESS = "access-jwt-sentinel"
REFRESH = "refresh-jwt-sentinel"
BOT_DID = "did:plc:spoilerbot"
SETTINGS = LiveLabelerSettings(
    pds_url="https://pds.example.test",
    labeler_did="did:plc:ozonelabeler",
)


def _json(status: int, payload: Any, headers: Mapping[str, str] | None = None) -> HttpResponse:
    return HttpResponse(status, dict(headers or {}), json.dumps(payload).encode())


def _session(access: str = ACCESS, refresh: str = REFRESH) -> HttpResponse:
    return _json(
        200,
        {"accessJwt": access, "refreshJwt": refresh, "handle": "bot.test", "did": BOT_DID},
    )


def _error(status: int, name: str, message: str = "", headers: Mapping[str, str] | None = None) -> HttpResponse:
    return _json(status, {"error": name, "message": message}, headers)


class ScriptedTransport:
    """Return queued responses per XRPC method and record every request."""

    def __init__(self, scripts: Mapping[str, list[HttpResponse | Exception]] | None = None):
        self.scripts = {name: list(items) for name, items in (scripts or {}).items()}
        self.requests: list[dict[str, Any]] = []

    def post(self, url: str, *, headers: Mapping[str, str], body: bytes, timeout: float) -> HttpResponse:
        nsid = url.rsplit("/xrpc/", 1)[1]
        self.requests.append(
            {
                "nsid": nsid,
                "url": url,
                "headers": dict(headers),
                "body": json.loads(body) if body else None,
                "timeout": timeout,
            }
        )
        queue = self.scripts.get(nsid)
        if not queue:
            raise AssertionError(f"unexpected request to {nsid}")
        item = queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def calls(self, nsid: str) -> list[dict[str, Any]]:
        return [request for request in self.requests if request["nsid"] == nsid]


CREATE = "com.atproto.server.createSession"
REFRESH_NSID = "com.atproto.server.refreshSession"
EMIT = "tools.ozone.moderation.emitEvent"


class FakeClock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now


def _client(transport: ScriptedTransport, clock: FakeClock | None = None) -> OzoneLabelClient:
    return OzoneLabelClient(
        SETTINGS,
        identifier="bot.test",
        password=PASSWORD,
        transport=transport,
        clock=clock or FakeClock(),
    )


def _job(index: int = 1) -> LabelJob:
    return LabelJob.create(
        post_uri=f"at://did:plc:author/app.bsky.feed.post/{index}",
        post_cid=f"bafycid{index}",
        label_value="spoiler",
        detector_version="keyword-v1",
    )


def test_publish_sends_cid_scoped_label_through_the_labeler_proxy() -> None:
    transport = ScriptedTransport(
        {
            CREATE: [_session()],
            EMIT: [_json(200, {"id": 1}), _json(200, {"id": 2})],
        }
    )
    client = _client(transport)
    job = _job()

    client.publish(job)
    client.publish(_job(2))

    login = transport.calls(CREATE)
    assert len(login) == 1, "the session must be reused across publications"
    assert login[0]["url"] == "https://pds.example.test/xrpc/com.atproto.server.createSession"
    assert login[0]["body"] == {"identifier": "bot.test", "password": PASSWORD}
    assert "Authorization" not in login[0]["headers"]

    emit = transport.calls(EMIT)[0]
    assert emit["url"] == "https://pds.example.test/xrpc/tools.ozone.moderation.emitEvent"
    assert emit["headers"]["Authorization"] == f"Bearer {ACCESS}"
    assert emit["headers"]["atproto-proxy"] == "did:plc:ozonelabeler#atproto_labeler"
    assert emit["headers"]["Content-Type"] == "application/json"
    assert emit["timeout"] == SETTINGS.request_timeout_seconds
    assert emit["body"] == {
        "event": {
            "$type": "tools.ozone.moderation.defs#modEventLabel",
            "createLabelVals": ["spoiler"],
            "negateLabelVals": [],
        },
        "subject": {
            "$type": "com.atproto.repo.strongRef",
            "uri": job.post_uri,
            "cid": job.post_cid,
        },
        "createdBy": BOT_DID,
        "modTool": {
            "name": "bluesky-spoiler-detection",
            "meta": {"jobId": job.job_id, "detectorVersion": "keyword-v1"},
        },
        "externalId": job.job_id,
    }


def test_external_id_is_the_deterministic_label_identity() -> None:
    first = _job()
    redetected = LabelJob.create(
        post_uri=first.post_uri,
        post_cid=first.post_cid,
        label_value="spoiler",
        detector_version="keyword-v2",
        detected_at=first.detected_at + 60,
    )
    client = _client(ScriptedTransport())
    assert client.label_request(first, BOT_DID)["externalId"] == client.label_request(
        redetected, BOT_DID
    )["externalId"]


def test_duplicate_external_id_means_already_published() -> None:
    transport = ScriptedTransport(
        {
            CREATE: [_session()],
            EMIT: [
                _error(400, "DuplicateExternalId", "An event with the same external ID already exists for the subject.")
            ],
        }
    )
    _client(transport).publish(_job())


def test_errors_are_matched_by_name_not_message_text() -> None:
    transport = ScriptedTransport(
        {
            CREATE: [_session()],
            EMIT: [_error(400, "InvalidRequest", "mentions DuplicateExternalId in prose")],
        }
    )
    with pytest.raises(PermanentPublicationError, match="InvalidRequest"):
        _client(transport).publish(_job())


def test_subject_has_action_is_permanent() -> None:
    transport = ScriptedTransport({CREATE: [_session()], EMIT: [_error(400, "SubjectHasAction")]})
    with pytest.raises(PermanentPublicationError, match="SubjectHasAction"):
        _client(transport).publish(_job())


def test_expired_access_token_refreshes_and_resends_once() -> None:
    transport = ScriptedTransport(
        {
            CREATE: [_session()],
            EMIT: [_error(400, "ExpiredToken"), _json(200, {"id": 1})],
            REFRESH_NSID: [_session(access="access-2", refresh="refresh-2")],
        }
    )
    client = _client(transport)
    client.publish(_job())

    refresh = transport.calls(REFRESH_NSID)
    assert refresh[0]["headers"]["Authorization"] == f"Bearer {REFRESH}"
    assert refresh[0]["body"] is None
    emits = transport.calls(EMIT)
    assert emits[1]["headers"]["Authorization"] == "Bearer access-2"
    assert emits[0]["body"] == emits[1]["body"]
    assert client.login_attempts == 1


def test_second_expired_token_after_refresh_is_transient() -> None:
    transport = ScriptedTransport(
        {
            CREATE: [_session()],
            EMIT: [_error(400, "ExpiredToken"), _error(400, "ExpiredToken")],
            REFRESH_NSID: [_session(access="access-2")],
        }
    )
    with pytest.raises(TransientPublicationError):
        _client(transport).publish(_job())


def test_rejected_refresh_token_relogs_in_after_the_login_interval() -> None:
    clock = FakeClock()
    transport = ScriptedTransport(
        {
            CREATE: [_session(), _session(access="access-3")],
            EMIT: [_json(200, {}), _error(400, "ExpiredToken"), _json(200, {})],
            REFRESH_NSID: [_error(400, "ExpiredToken")],
        }
    )
    client = _client(transport, clock)
    client.publish(_job(1))
    clock.now += SETTINGS.login_min_interval_seconds
    client.publish(_job(2))

    assert client.login_attempts == 2
    assert transport.calls(EMIT)[-1]["headers"][
        "Authorization"
    ] == "Bearer access-3"


def test_relogin_inside_login_interval_is_deferred_without_a_request() -> None:
    clock = FakeClock()
    transport = ScriptedTransport(
        {
            CREATE: [_session()],
            EMIT: [_json(200, {}), _error(400, "ExpiredToken")],
            REFRESH_NSID: [_error(401, "InvalidToken")],
        }
    )
    client = _client(transport, clock)
    client.publish(_job(1))
    clock.now += 10

    with pytest.raises(TransientPublicationError) as raised:
        client.publish(_job(2))

    assert raised.value.retry_after_seconds == pytest.approx(
        SETTINGS.login_min_interval_seconds - 10
    )
    assert len(transport.calls(CREATE)) == 1


@pytest.mark.parametrize(
    ("response", "expected"),
    [
        (_error(503, "UpstreamFailure"), TransientPublicationError),
        (_error(500, "InternalServerError"), TransientPublicationError),
        (HttpResponse(502, {}, b"<html>bad gateway</html>"), TransientPublicationError),
        (_error(501, "MethodNotImplemented"), PermanentPublicationError),
        (_error(400, "InvalidRequest", "Invalid subject type"), PermanentPublicationError),
        (_error(413, "PayloadTooLarge"), PermanentPublicationError),
    ],
)
def test_emit_failure_classes(response: HttpResponse, expected: type[Exception]) -> None:
    transport = ScriptedTransport({CREATE: [_session()], EMIT: [response]})
    with pytest.raises(expected):
        _client(transport).publish(_job())


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
def test_redirected_publish_halts_to_preserve_queued_work(status: int) -> None:
    transport = ScriptedTransport({CREATE: [_session()], EMIT: [HttpResponse(status, {}, b"")]})
    with pytest.raises(PublisherHalt) as raised:
        _client(transport).publish(_job())
    assert raised.value.exit_code == EXIT_LABELER_REJECTED


@pytest.mark.parametrize("status", [401, 403, 404])
def test_authorization_and_endpoint_failures_halt_the_publisher(status: int) -> None:
    transport = ScriptedTransport(
        {CREATE: [_session()], EMIT: [_error(status, "AuthRequired", "Must be a full moderator to label content")]}
    )
    with pytest.raises(PublisherHalt) as raised:
        _client(transport).publish(_job())
    assert raised.value.exit_code == EXIT_LABELER_REJECTED


def test_rate_limit_carries_retry_after() -> None:
    transport = ScriptedTransport(
        {CREATE: [_session()], EMIT: [_error(429, "RateLimitExceeded", headers={"retry-after": "7"})]}
    )
    with pytest.raises(RateLimitedPublicationError) as raised:
        _client(transport).publish(_job())
    assert raised.value.retry_after_seconds == 7.0


def test_transport_failures_are_transient() -> None:
    transport = ScriptedTransport({CREATE: [_session()], EMIT: [TransportError("TimeoutError: timed out")]})
    with pytest.raises(TransientPublicationError, match="timed out"):
        _client(transport).publish(_job())


def test_login_rate_limit_halts_without_retrying() -> None:
    transport = ScriptedTransport({CREATE: [_error(429, "RateLimitExceeded")]})
    client = _client(transport)
    with pytest.raises(PublisherHalt) as raised:
        client.publish(_job())
    assert raised.value.exit_code == EXIT_LOGIN_RATE_LIMITED
    assert client.login_attempts == 1
    assert transport.calls(EMIT) == []


@pytest.mark.parametrize("response", [_error(401, "AuthenticationRequired"), _error(400, "AuthFactorTokenRequired")])
def test_rejected_login_halts(response: HttpResponse) -> None:
    with pytest.raises(PublisherHalt) as raised:
        _client(ScriptedTransport({CREATE: [response]})).publish(_job())
    assert raised.value.exit_code == EXIT_LABELER_REJECTED


@pytest.mark.parametrize(
    "body",
    [b"not json", json.dumps({"accessJwt": ACCESS, "did": BOT_DID}).encode(), json.dumps({"accessJwt": "", "refreshJwt": REFRESH, "did": BOT_DID}).encode()],
)
def test_malformed_session_halts(body: bytes) -> None:
    with pytest.raises(PublisherHalt):
        _client(ScriptedTransport({CREATE: [HttpResponse(200, {}, body)]})).publish(_job())


def test_failing_login_is_not_retried_in_a_loop() -> None:
    clock = FakeClock()
    transport = ScriptedTransport({CREATE: [_error(503, "Unavailable")]})
    client = _client(transport, clock)
    with pytest.raises(TransientPublicationError):
        client.publish(_job())
    for _ in range(20):
        clock.now += 1
        with pytest.raises(TransientPublicationError, match="deferred"):
            client.publish(_job())
    assert client.login_attempts == 1
    assert len(transport.calls(CREATE)) == 1


def test_refresh_rate_limit_and_outage_are_retryable() -> None:
    transport = ScriptedTransport(
        {
            CREATE: [_session()],
            EMIT: [_error(400, "ExpiredToken"), _error(400, "ExpiredToken")],
            REFRESH_NSID: [_error(429, "RateLimitExceeded", headers={"retry-after": "3"}), _error(503, "Unavailable")],
        }
    )
    client = _client(transport)
    with pytest.raises(RateLimitedPublicationError):
        client.publish(_job())
    with pytest.raises(TransientPublicationError):
        client.publish(_job())


def test_unexpected_refresh_failure_halts() -> None:
    transport = ScriptedTransport(
        {CREATE: [_session()], EMIT: [_error(400, "ExpiredToken")], REFRESH_NSID: [_error(400, "AccountTakedown")]}
    )
    with pytest.raises(PublisherHalt):
        _client(transport).publish(_job())


def test_secrets_never_appear_in_errors_or_repr() -> None:
    echoed = f"password {PASSWORD} access {ACCESS} refresh {REFRESH}"
    transport = ScriptedTransport(
        {
            CREATE: [_session()],
            EMIT: [_error(400, "ExpiredToken")],
            REFRESH_NSID: [_error(400, "AccountTakedown", echoed)],
        }
    )
    client = _client(transport)
    with pytest.raises(PublisherHalt) as raised:
        client.publish(_job())

    rendered = " ".join((str(raised.value), raised.value.reason, repr(raised.value), repr(client)))
    for secret in (PASSWORD, ACCESS, REFRESH):
        assert secret not in rendered
    assert "[redacted]" in str(raised.value)


def test_settings_validation_rejects_placeholders_and_unsafe_values() -> None:
    valid = {"pds_url": "https://pds.example.test", "labeler_did": "did:web:labeler.example.test"}
    assert LiveLabelerSettings.from_config(valid).proxy_header == "did:web:labeler.example.test#atproto_labeler"
    for override, message in (
        ({"pds_url": "http://pds.example.test"}, "https://"),
        ({"pds_url": "https://REPLACE-WITH-LABELER-ACCOUNT-PDS"}, "https://"),
        ({"labeler_did": "did:plc:REPLACE_ME"}, "labeler_did"),
        ({"labeler_did": "bot.example.test"}, "labeler_did"),
        ({"service_id": "#atproto_labeler"}, "service_id"),
        ({"request_timeout_seconds": 0}, "timeout"),
        ({"mod_tool_name": " "}, "mod_tool_name"),
        ({"login_min_interval_seconds": -1}, "login_min_interval"),
    ):
        with pytest.raises(ValueError, match=message):
            LiveLabelerSettings.from_config({**valid, **override})
    with pytest.raises(ValueError, match="labeler_did is required"):
        LiveLabelerSettings.from_config({"pds_url": "https://pds.example.test"})
    with pytest.raises(ValueError, match="must be an object"):
        LiveLabelerSettings.from_config(None)
    assert SETTINGS.worst_case_publish_seconds == 4 * SETTINGS.request_timeout_seconds


@pytest.mark.parametrize(
    "url",
    [
        "http://pds.example.test",
        "https://user:secret@pds.example.test",
        "https://pds.example.test/path",
        "https://pds.example.test?token=secret",
        "https://pds.example.test#fragment",
        "https://pds.example.test?",
        "https://pds.example.test#",
        "https://pds.example.test:invalid",
        "https://pds.example.test:99999",
        "https://pds.example.test ",
    ],
)
def test_pds_url_rejects_non_origin_values(url: str) -> None:
    with pytest.raises(ValueError, match="pds_url"):
        LiveLabelerSettings(pds_url=url, labeler_did=BOT_DID).validate()


@pytest.mark.parametrize("url", ["https://pds.example.test", "https://pds.example.test/", "https://pds.example.test:8443"])
def test_pds_url_accepts_https_origins(url: str) -> None:
    LiveLabelerSettings(pds_url=url, labeler_did=BOT_DID).validate()


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
@pytest.mark.parametrize("target", ["https://other.example.test/collect", "http://other.example.test/collect"])
def test_urllib_transport_does_not_follow_authenticated_redirects(
    monkeypatch: pytest.MonkeyPatch, status: int, target: str
) -> None:
    requests = []

    def simulated_https(_handler: Any, request: Any) -> Any:
        requests.append((request.full_url, request.get_header("Authorization")))
        headers = Message()
        if len(requests) == 1:
            headers["Location"] = target
            response = addinfourl(io.BytesIO(b""), headers, request.full_url, status)
        else:
            response = addinfourl(io.BytesIO(b"unexpected"), headers, request.full_url, 200)
        response.msg = "test response"
        return response

    monkeypatch.setattr(HTTPSHandler, "https_open", simulated_https)
    response = UrllibTransport().post(
        "https://pds.example.test/xrpc/test",
        headers={"Authorization": "Bearer sentinel"},
        body=b"{}",
        timeout=1,
    )
    assert response.status == status
    assert requests == [("https://pds.example.test/xrpc/test", "Bearer sentinel")]


def test_client_requires_credentials() -> None:
    with pytest.raises(ValueError):
        OzoneLabelClient(SETTINGS, identifier="", password=PASSWORD, transport=ScriptedTransport())


def test_credentials_come_only_from_named_environment_variables() -> None:
    with pytest.raises(ValueError) as raised:
        credentials_from_environment({"SPOILER_LABELER_IDENTIFIER": "bot.test"})
    assert "SPOILER_LABELER_APP_PASSWORD" in str(raised.value)
    assert credentials_from_environment(
        {"SPOILER_LABELER_IDENTIFIER": " bot.test ", "SPOILER_LABELER_APP_PASSWORD": PASSWORD}
    ) == ("bot.test", PASSWORD)


def test_parse_retry_after_accepts_seconds_and_http_dates() -> None:
    now = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()
    later = format_datetime(datetime(2026, 1, 1, 0, 0, 30, tzinfo=timezone.utc), usegmt=True)
    assert parse_retry_after("12") == 12.0
    assert parse_retry_after(later, now=now) == pytest.approx(30.0)
    assert parse_retry_after("Thu, 01 Jan 2025 00:00:00 GMT", now=now) == 0.0
    assert parse_retry_after(None) is None
    assert parse_retry_after("  ") is None
    assert parse_retry_after("soon") is None


class _Response(io.BytesIO):
    status = 200
    headers = {"Content-Type": "application/json"}

    def __enter__(self) -> "_Response":
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()


def test_urllib_transport_maps_responses_without_network(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake_urlopen(request: Any, timeout: float) -> _Response:
        captured["url"] = request.full_url
        captured["method"] = request.get_method()
        captured["timeout"] = timeout
        captured["authorization"] = request.get_header("Authorization")
        return _Response(b'{"ok":true}')

    monkeypatch.setattr(ozone_client, "build_opener", lambda *_args: SimpleNamespace(open=fake_urlopen))
    response = UrllibTransport().post(
        "https://pds.example.test/xrpc/x", headers={"Authorization": "Bearer t"}, body=b"{}", timeout=3.0
    )
    assert response.status == 200
    assert response.body == b'{"ok":true}'
    assert response.headers["content-type"] == "application/json"
    assert captured == {
        "url": "https://pds.example.test/xrpc/x",
        "method": "POST",
        "timeout": 3.0,
        "authorization": "Bearer t",
    }


def test_urllib_transport_returns_http_errors_and_raises_transport_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def http_error(request: Any, timeout: float) -> Any:
        raise HTTPError(
            request.full_url, 429, "Too Many Requests", {"Retry-After": "5"}, io.BytesIO(b'{"error":"RateLimitExceeded"}')
        )

    monkeypatch.setattr(ozone_client, "build_opener", lambda *_args: SimpleNamespace(open=http_error))
    response = UrllibTransport().post("https://pds.example.test/xrpc/x", headers={}, body=b"", timeout=1)
    assert response.status == 429
    assert response.headers["retry-after"] == "5"
    assert b"RateLimitExceeded" in response.body

    def unreachable(_request: Any, timeout: float) -> Any:
        raise URLError("Name or service not known")

    monkeypatch.setattr(ozone_client, "build_opener", lambda *_args: SimpleNamespace(open=unreachable))
    with pytest.raises(TransportError, match="Name or service not known"):
        UrllibTransport().post("https://pds.example.test/xrpc/x", headers={}, body=b"", timeout=1)
