"""The read-only label evidence helper, exercised without network access."""

from __future__ import annotations

from datetime import datetime, timezone
import io
import json
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

import pytest

import label_query
from label_query import LabelLookupError


SERVICE = "https://ozone.example.test"
LABELER = "did:plc:labeler"
AUTHOR = "did:plc:tester"
NOW = datetime(2026, 12, 6, 18, 0, tzinfo=timezone.utc)


def _uri(rkey: str) -> str:
    return f"at://{AUTHOR}/app.bsky.feed.post/{rkey}"


def _label(rkey: str, cts: str, **fields: Any) -> dict[str, Any]:
    return {"ver": 1, "src": LABELER, "uri": _uri(rkey), "cid": f"cid-{rkey}",
            "val": "spoiler", "cts": cts, "sig": {"$bytes": "c2ln"}, **fields}


class FakeNetwork:
    """Maps getRecord and queryLabels requests to canned responses."""

    def __init__(self, records: dict[str, Any], labels: dict[str, list[Any]]):
        self.records = records
        self.labels = labels
        self.urls: list[str] = []

    def __call__(self, url: str) -> Any:
        self.urls.append(url)
        parts = urlsplit(url)
        query = parse_qs(parts.query)
        if parts.path == "/xrpc/com.atproto.repo.getRecord":
            assert parts.netloc == "public.api.bsky.app"
            outcome = self.records[query["rkey"][0]]
        else:
            assert parts.netloc == "ozone.example.test"
            assert parts.path == "/xrpc/com.atproto.label.queryLabels"
            assert query["sources"] == [LABELER] and query["limit"] == ["250"]
            pages = self.labels.get(query["uriPatterns"][0], [{"labels": []}])
            outcome = pages[int(query.get("cursor", ["0"])[0])]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def _record(rkey: str) -> dict[str, Any]:
    return {"uri": _uri(rkey), "cid": f"cid-{rkey}",
            "value": {"text": "not reported", "createdAt": "2026-12-06T17:00:00Z"}}


def _evidence(network: FakeNetwork, positives: list[str], negatives: list[str]) -> dict[str, Any]:
    return label_query.build_evidence(
        service=SERVICE, labeler_did=LABELER, positives=positives, negatives=negatives,
        fetch=network, now=NOW,
    )


def test_verified_positive_and_negative_control() -> None:
    network = FakeNetwork(
        {"pos": _record("pos"), "neg": _record("neg")},
        {_uri("pos"): [{"labels": [_label("pos", "2026-12-06T17:01:00Z")]}]},
    )
    evidence = _evidence(
        network, ["https://bsky.app/profile/tester.bsky.social/post/pos"], [_uri("neg")],
    )

    assert evidence["status"] == "verified"
    assert evidence["recorded_at"] == NOW.isoformat()
    positive, negative = evidence["posts"]
    assert positive["result"] == "pass" and positive["active_spoiler_on_exact_cid"] is True
    assert (positive["uri"], positive["cid"]) == (_uri("pos"), "cid-pos")
    assert positive["created_at"] == "2026-12-06T17:00:00Z"
    assert "text" not in json.dumps(evidence), "post text is not part of the evidence"
    assert negative["result"] == "pass" and negative["labels"] == []
    assert "repo=tester.bsky.social" in network.urls[0]


@pytest.mark.parametrize(
    ("labels", "reason"),
    [
        ([], "no label"),
        ([_label("pos", "2026-12-06T17:01:00Z", cid="cid-older-version")], "different CID"),
        ([_label("pos", "2026-12-06T17:01:00Z", val="other")], "different value"),
        ([_label("pos", "2026-12-06T17:01:00Z", src="did:plc:someone-else")], "other source"),
        ([_label("pos", "2026-12-06T17:01:00Z"),
          _label("pos", "2026-12-06T17:30:00Z", neg=True)], "negated"),
        ([_label("pos", "2026-12-06T17:01:00Z"),
          _label("pos", "2026-12-06T17:30:00Z", neg=True, cid=None)], "negated for every CID"),
        ([_label("pos", "2026-12-06T17:01:00Z", exp="2026-12-06T17:59:00Z")], "expired"),
    ],
)
def test_positive_fails_without_an_active_exact_cid_spoiler_label(
    labels: list[dict[str, Any]], reason: str,
) -> None:
    network = FakeNetwork({"pos": _record("pos")}, {_uri("pos"): [{"labels": labels}]})
    evidence = _evidence(network, [_uri("pos")], [])
    assert evidence["status"] == "unverified", reason
    assert evidence["posts"][0]["result"] == "fail"
    assert evidence["posts"][0]["active_spoiler_on_exact_cid"] is False


def test_relabel_after_negation_is_active_again() -> None:
    labels = [
        _label("pos", "2026-12-06T17:01:00Z"),
        _label("pos", "2026-12-06T17:10:00Z", neg=True),
        _label("pos", "2026-12-06T17:20:00Z"),
    ]
    network = FakeNetwork({"pos": _record("pos")}, {_uri("pos"): [{"labels": labels}]})
    assert _evidence(network, [_uri("pos")], [])["status"] == "verified"


def test_negative_control_fails_with_any_active_label_but_not_a_retracted_one() -> None:
    active = FakeNetwork(
        {"neg": _record("neg")},
        {_uri("neg"): [{"labels": [_label("neg", "2026-12-06T17:01:00Z", val="other")]}]},
    )
    assert _evidence(active, [], [_uri("neg")])["posts"][0]["result"] == "fail"
    retracted = FakeNetwork({"neg": _record("neg")}, {_uri("neg"): [{"labels": [
        _label("neg", "2026-12-06T17:01:00Z"),
        _label("neg", "2026-12-06T17:02:00Z", neg=True),
    ]}]})
    result = _evidence(retracted, [], [_uri("neg")])["posts"][0]
    assert result["result"] == "pass" and len(result["labels"]) == 2


def test_label_pages_are_followed() -> None:
    network = FakeNetwork({"pos": _record("pos")}, {_uri("pos"): [
        {"labels": [_label("pos", "2026-12-06T17:01:00Z", val="other")], "cursor": "1"},
        {"labels": [_label("pos", "2026-12-06T17:02:00Z")]},
    ]})
    evidence = _evidence(network, [_uri("pos")], [])
    assert evidence["status"] == "verified"
    assert len(evidence["posts"][0]["labels"]) == 2


def test_unbounded_pagination_is_an_error() -> None:
    page = {"labels": [_label("pos", "2026-12-06T17:01:00Z")], "cursor": "0"}
    network = FakeNetwork({"pos": _record("pos")}, {_uri("pos"): [page]})
    result = _evidence(network, [_uri("pos")], [])["posts"][0]
    assert result["result"] == "error" and "pages" in result["error"]


@pytest.mark.parametrize(
    ("record", "message"),
    [
        (LabelLookupError("HTTP 400 RecordNotFound: Could not locate record"), "deleted"),
        (LabelLookupError("HTTP 502 UpstreamFailure"), "getRecord failed"),
        ({"uri": _uri("neg")}, "URI and CID"),
    ],
)
def test_unresolvable_negative_post_is_an_error_not_a_pass(record: Any, message: str) -> None:
    network = FakeNetwork({"neg": record}, {})
    evidence = _evidence(network, [], [_uri("neg")])
    result = evidence["posts"][0]
    assert evidence["status"] == "unverified"
    assert result["result"] == "error" and message in result["error"]
    assert "labels" not in result, "no label result is reported for an unknown post"
    assert not any("queryLabels" in url for url in network.urls)


def test_label_query_failure_is_an_error() -> None:
    network = FakeNetwork(
        {"pos": _record("pos")}, {_uri("pos"): [LabelLookupError("HTTP 503")]},
    )
    result = _evidence(network, [_uri("pos")], [])["posts"][0]
    assert result["result"] == "error" and result["error"] == "queryLabels failed: HTTP 503"
    malformed = FakeNetwork({"pos": _record("pos")}, {_uri("pos"): [{"cursor": "x"}]})
    assert "labels array" in _evidence(malformed, [_uri("pos")], [])["posts"][0]["error"]


@pytest.mark.parametrize(
    "reference",
    [
        "https://bsky.app/profile/tester/feed/abc",
        "https://example.test/profile/tester/post/abc",
        "at://did:plc:tester/app.bsky.feed.like/abc",
        "tester/post/abc",
    ],
)
def test_rejects_references_that_are_not_posts(reference: str) -> None:
    with pytest.raises(ValueError, match="expected"):
        label_query.parse_post_reference(reference)


class _Response(io.BytesIO):
    def __enter__(self) -> "_Response":
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()


def test_fetch_json_sends_an_unauthenticated_get(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []

    def fake_urlopen(request: Any, timeout: float) -> _Response:
        seen.append((request, timeout))
        return _Response(b'{"labels": []}')

    monkeypatch.setattr(label_query, "urlopen", fake_urlopen)
    assert label_query.fetch_json("https://ozone.example.test/xrpc/x") == {"labels": []}
    request, timeout = seen[0]
    assert request.get_method() == "GET" and request.data is None
    assert "Authorization" not in request.headers and timeout == label_query.TIMEOUT_SECONDS


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (HTTPError("u", 400, "Bad", None, io.BytesIO(b'{"error":"RecordNotFound","message":"gone"}')),
         "HTTP 400 RecordNotFound: gone"),
        (HTTPError("u", 500, "Bad", None, io.BytesIO(b"<html>")), "HTTP 500"),
        (URLError("name resolution"), "URLError: name resolution"),
    ],
)
def test_fetch_json_maps_failures(
    monkeypatch: pytest.MonkeyPatch, error: Exception, message: str,
) -> None:
    def fake_urlopen(_request: Any, timeout: float) -> _Response:
        del timeout
        raise error

    monkeypatch.setattr(label_query, "urlopen", fake_urlopen)
    with pytest.raises(LabelLookupError) as raised:
        label_query.fetch_json("https://ozone.example.test/xrpc/x")
    assert str(raised.value) == message


def test_main_prints_evidence_and_exit_status(capsys: pytest.CaptureFixture[str]) -> None:
    network = FakeNetwork(
        {"pos": _record("pos")},
        {_uri("pos"): [{"labels": [_label("pos", "2026-12-06T17:01:00Z")]}]},
    )
    arguments = ["--service-url", SERVICE + "/", "--labeler-did", LABELER, "--positive", _uri("pos")]
    assert label_query.main(arguments, fetch=network) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "verified"

    failing = FakeNetwork({"pos": _record("pos")}, {})
    assert label_query.main(arguments, fetch=failing) == 1
    assert json.loads(capsys.readouterr().out)["posts"][0]["result"] == "fail"


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (["--service-url", "http://ozone.example.test", "--labeler-did", LABELER,
          "--positive", "at://did:plc:a/app.bsky.feed.post/b"], "https://"),
        (["--service-url", SERVICE, "--labeler-did", "labeler",
          "--positive", "at://did:plc:a/app.bsky.feed.post/b"], "did:plc"),
        (["--service-url", SERVICE, "--labeler-did", LABELER], "at least one"),
        (["--service-url", SERVICE, "--labeler-did", LABELER, "--negative", "nope"], "expected"),
        (["--service-url", SERVICE, "--labeler-did", LABELER, "--appview", "https://x.test/xrpc",
          "--positive", "at://did:plc:a/app.bsky.feed.post/b"], "--appview"),
    ],
)
def test_main_rejects_invalid_arguments(
    arguments: list[str], message: str, capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as raised:
        label_query.main(arguments, fetch=FakeNetwork({}, {}))
    assert raised.value.code == 2
    assert message in capsys.readouterr().err
