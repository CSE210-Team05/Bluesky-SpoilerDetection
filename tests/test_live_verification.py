"""Tests for conservative live-test evidence decisions."""

from datetime import datetime, timezone

import pytest

from live_verification import check_configuration, check_health, matching_label

NOW = datetime(2026, 12, 8, 18, 0, tzinfo=timezone.utc)
APPROVED = "did:plc:approved"
OTHER = "did:plc:other"


def config():
    return {"reader": {"author_dids": [APPROVED]},
            "publishers": {"mode": "controlled", "author_dids": [APPROVED]}}


def snapshot():
    return {"generated_at": NOW.isoformat(), "stream": {"connected": True, "caught_up": True},
            "supervision": {"publishers": {"state": "running"}},
            "workers": {"publishers": {"configured": 1}}}


def test_requires_both_independent_allowlists():
    check_configuration(config(), APPROVED, OTHER)
    bad = config()
    bad["publishers"]["author_dids"] = [APPROVED, OTHER]
    with pytest.raises(ValueError):
        check_configuration(bad, APPROVED, OTHER)
    bad = config()
    bad["reader"]["author_dids"] = []
    with pytest.raises(ValueError):
        check_configuration(bad, APPROVED, OTHER)
    bad = config()
    bad["publishers"]["mode"] = "dry-run"
    with pytest.raises(ValueError):
        check_configuration(bad, APPROVED, OTHER)


def test_fresh_stream_and_publisher_health_required():
    check_health(snapshot(), NOW)
    bad = snapshot()
    bad["stream"]["caught_up"] = False
    with pytest.raises(ValueError):
        check_health(bad, NOW)
    bad = snapshot()
    bad["generated_at"] = "2026-12-08T17:59:00+00:00"
    with pytest.raises(ValueError):
        check_health(bad, NOW)
    bad = snapshot()
    bad["supervision"] = {}
    with pytest.raises(ValueError):
        check_health(bad, NOW)


def test_label_requires_exact_source_uri_cid_and_active_value():
    label = {"src": "did:plc:labeler", "uri": "at://post", "cid": "cid1",
             "val": "spoiler", "cts": "2026-12-08T17:59:00Z"}
    args = ("did:plc:labeler", "at://post", "cid1", "spoiler", NOW)
    assert matching_label([label], *args)
    assert not matching_label([{**label, "cid": "other"}], *args)
    assert not matching_label([{**label, "src": "did:plc:other"}], *args)
    assert not matching_label([label, {**label, "neg": True, "cts": "2026-12-08T17:59:30Z"}], *args)


def test_jetstream_event_requires_exact_post_version():
    from live_verification import event_post
    event = {"kind": "commit", "did": APPROVED, "time_us": 12,
             "commit": {"operation": "create", "collection": "app.bsky.feed.post",
                        "rkey": "abc", "cid": "cid1"}}
    assert event_post(event) == (f"at://{APPROVED}/app.bsky.feed.post/abc", "cid1", 12)
    event["commit"]["operation"] = "update"
    assert event_post(event) is None


def test_active_label_retraction_and_invalid_timestamp():
    from live_verification import active_labels
    label = {"src": "did:plc:labeler", "uri": "at://post", "cid": "cid1",
             "val": "spoiler", "cts": "2026-12-08T17:59:00Z"}
    assert active_labels([label], "did:plc:labeler", "at://post", NOW) == [label]
    negation = {**label, "cid": None, "neg": True, "cts": "2026-12-08T17:59:30Z"}
    assert not active_labels([label, negation], "did:plc:labeler", "at://post", NOW)
    with pytest.raises(ValueError):
        active_labels([{**label, "cts": "invalid"}], "did:plc:labeler", "at://post", NOW)


def test_report_creation_does_not_overwrite_existing_file(tmp_path):
    from live_verification import write_report
    path = tmp_path / "report.json"
    write_report(path, {"status": "first"}, create=True)
    with pytest.raises(FileExistsError):
        write_report(path, {"status": "second"}, create=True)
    assert 'first' in path.read_text()
    assert path.stat().st_mode & 0o777 == 0o600


def test_label_query_follows_pages_and_rejects_repeated_cursor(monkeypatch):
    import live_verification as live
    calls = []
    def fetch(url):
        calls.append(url)
        return {"labels": [{"val": str(len(calls))}], "cursor": "same"}
    monkeypatch.setattr(live, "request_json", fetch)
    with pytest.raises(ValueError, match="cursor"):
        live.query_labels("https://labels.test", "did:plc:labeler", "at://post")
    assert len(calls) == 2


@pytest.mark.parametrize("case", ["success", "negative_label", "missing_event", "label_outage", "unhealthy", "edited_post"])
def test_observation_verifies_exact_posts_and_bounded_negative(tmp_path, monkeypatch, case):
    import asyncio
    import json
    import time
    from types import SimpleNamespace
    import live_verification as live
    import websockets.asyncio.client
    from spoiler_interface.spoiler_core.spoiler_detector import KeywordSpoilerDetector

    config_path = tmp_path / "config.json"
    config_bytes = b"config"
    config_path.write_bytes(config_bytes)
    config = {"metrics": {"port": 8765}, "reader": {"endpoints": ["wss://example.test/subscribe"]},
              "publishers": {"live": {"labeler_did": "did:plc:labeler"}}}
    sessions = [{"did": APPROVED, "pds": "https://approved.test", "token": "secret1"},
                {"did": OTHER, "pds": "https://other.test", "token": "secret2"}]
    report = {"status": "inconclusive", "posts": {}}
    events = [{"kind": "identity"}]
    posts = {}
    class Socket:
        async def __aenter__(self):
            return self
        async def __aexit__(self, *_args):
            return False
        async def recv(self):
            while not events:
                await asyncio.sleep(0.001)
            return json.dumps(events.pop(0))
    def fake_request(url, payload=None, token=None):
        if url.endswith("/health"):
            if case == "unhealthy" and len(posts) == 2:
                raise RuntimeError("unavailable")
            return {"status": "active", "snapshot_error": None, "snapshot_age_seconds": 0}
        if url.endswith("/metrics"):
            return {"generated_at": datetime.now(timezone.utc).isoformat(),
                    "stream": {"connected": True, "caught_up": True, "source_lag_seconds": 0},
                    "supervision": {"publishers": {"state": "running"}},
                    "workers": {"publishers": {"configured": 1}},
                    "recent_spoilers": [{"post_uri": posts[APPROVED]["uri"],
                                         "post_cid": "cid1", "label_value": "spoiler"}] if APPROVED in posts else []}
        if "/xrpc/com.atproto.repo.getRecord?" in url:
            result = posts[APPROVED] if url.startswith("https://approved.test") else posts[OTHER]
            return {**result, "cid": "edited"} if case == "edited_post" else result
        did = payload["repo"]
        rkey = "approved" if did == APPROVED else "unapproved"
        cid = "cid1" if did == APPROVED else "cid2"
        uri = f"at://{did}/app.bsky.feed.post/{rkey}"
        posts[did] = {"uri": uri, "cid": cid}
        if not (case == "missing_event" and did == OTHER):
            events.append({"kind": "commit", "did": did, "time_us": int((time.time() - 1) * 1e6),
                           "commit": {"operation": "create", "collection": "app.bsky.feed.post",
                                      "rkey": rkey, "cid": cid}})
        return posts[did]
    def fake_labels(_service, source, uri):
        if case == "label_outage":
            raise RuntimeError("label service unavailable")
        if uri != posts[APPROVED]["uri"]:
            if case == "negative_label":
                return [{"src": source, "uri": uri, "cid": "cid2", "val": "spoiler",
                         "cts": "2026-01-01T00:00:00Z"}]
            return []
        return [{"src": source, "uri": uri, "cid": "cid1", "val": "spoiler",
                 "cts": "2026-01-01T00:00:00Z"}]
    monkeypatch.setattr(websockets.asyncio.client, "connect", lambda *_a, **_k: Socket())
    monkeypatch.setattr(live, "service_identity", lambda _path: 12)
    monkeypatch.setattr(live, "request_json", fake_request)
    monkeypatch.setattr(live, "query_labels", fake_labels)
    args = SimpleNamespace(config=str(config_path), label_service="https://labels.test",
                           positive_timeout=0.2, negative_window=0.03, poll_interval=0.01)
    path = tmp_path / "report.json"
    live.write_report(path, report, create=True)
    if case in {"unhealthy", "label_outage", "edited_post"}:
        with pytest.raises((RuntimeError, ValueError)):
            asyncio.run(live.observe(args, config, sessions, KeywordSpoilerDetector(["spoiler"]),
                                     report, path, config_bytes, 12))
        assert report["status"] == "inconclusive"
    else:
        asyncio.run(live.observe(args, config, sessions, KeywordSpoilerDetector(["spoiler"]),
                                 report, path, config_bytes, 12))
        assert report["status"] == {"success": "verified", "negative_label": "failed",
                                    "missing_event": "inconclusive"}[case]
    if case == "success":
        assert report["negative_observation_seconds"] >= 0.03
        assert report["posts"]["positive"]["jetstream_time_us"]
        assert report["posts"]["negative"]["jetstream_time_us"]
    assert "secret" not in path.read_text()


def test_command_preserves_existing_evidence_and_never_prompts(tmp_path, monkeypatch):
    import getpass
    import json
    import os
    from pathlib import Path
    import live_verification as live
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps({"reader": {"input": None, "enabled": True},
                                      "metrics": {"host": "127.0.0.1", "enabled": True},
                                      "detectors": {"tag_config": str(tmp_path / "tags.json")},
                                      "publishers": {"live": {"labeler_did": "did:plc:labeler"}}}))
    (tmp_path / "tags.json").write_text('{"tags": ["spoiler"]}')
    report_path = tmp_path / "evidence.json"
    report_path.write_text('existing evidence')
    old_read = Path.read_bytes
    def read_bytes(path):
        if str(path) == "/proc/123/cmdline":
            return b"python\0--config\0" + os.fsencode(config_path) + b"\0"
        return old_read(path)
    monkeypatch.setattr(Path, "read_bytes", read_bytes)
    monkeypatch.setattr(os.path, "samefile", lambda *_args: True)
    monkeypatch.setattr(live, "service_identity", lambda _path: 123)
    monkeypatch.setattr(getpass, "getpass", lambda _prompt: pytest.fail("must not prompt"))
    result = live.main(["--config", str(config_path), "--release-dir", str(tmp_path),
                        "--label-service", "https://labels.test", "--approved", "approved",
                        "--unapproved", "other", "--report", str(report_path)])
    assert result == 1
    assert report_path.read_text() == "existing evidence"


def test_request_urls_must_not_send_credentials_to_insecure_destinations():
    from live_verification import https_origin
    assert https_origin("https://pds.example/") == "https://pds.example"
    for unsafe in ("http://pds.example", "https://user:secret@pds.example", "https://pds.example/path"):
        with pytest.raises(ValueError):
            https_origin(unsafe)


def test_session_routes_repo_requests_to_authenticated_pds():
    from live_verification import session_pds
    session = {"did": APPROVED, "didDoc": {"id": APPROVED, "service": [
        {"id": "#atproto_pds", "type": "AtprotoPersonalDataServer",
         "serviceEndpoint": "https://actual-pds.example"}]}}
    assert session_pds(session, "https://bsky.social") == "https://actual-pds.example"
    assert session_pds({"did": APPROVED}, "https://fallback.example") == "https://fallback.example"
    session["didDoc"]["id"] = OTHER
    with pytest.raises(ValueError):
        session_pds(session, "https://fallback.example")
    session["didDoc"]["id"] = APPROVED
    session["didDoc"]["service"][0]["serviceEndpoint"] = "http://unsafe.example"
    with pytest.raises(ValueError):
        session_pds(session, "https://fallback.example")
