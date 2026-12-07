"""US-02: a spoiler post from Jetstream automatically becomes one Ozone label.

These tests drive the real reader, detector handoff, label queue, publisher,
and ``OzoneLabelClient`` against temporary databases. Only the HTTP transport is
replaced: ``FakeOzone`` answers ``createSession`` and ``emitEvent`` and records
every request in files, so a separate process can share its state.

``FakeOzone`` models the service behavior recorded in
``documentation/ozone-publication-evidence.md``: an ``emitEvent`` whose
``externalId`` was already accepted for the same subject is answered with
HTTP 400 ``DuplicateExternalId``.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any, Iterable, Mapping

import pytest

import coordinator
from Bluesky_interface.post_fetcher_core import post_fetcher
from Bluesky_interface.post_fetcher_interface import PostQueue
from label_publisher import publisher
from label_publisher.ozone_client import EMIT_EVENT, HttpResponse, OzoneLabelClient
from spoiler_interface.spoiler_core import spoiler_detector
from spoiler_interface.spoiler_interface import LabelJob, LabelQueue, SpoilerWorkerInterface
from test_ozone_client import ACCESS, BOT_DID, SETTINGS, _error, _json, _session
from test_runtime_paths import _ControlledConnection, _ControlledSocket, _event


TAG_CONFIG = coordinator.PROJECT_ROOT / "config/spoiler_tags.json"
TESTER = "did:plc:us02tester"
STRANGER = "did:plc:us02stranger"
POSITIVE_TEXT = "Big spoiler: the lighthouse keeper was the captain all along."
NEGATIVE_TEXT = "Lovely weather for a walk along the harbour today."


def post_event(sequence: int, *, rkey: str, text: str, did: str = TESTER) -> dict[str, Any]:
    """A Jetstream v1 post-create event, as the live reader receives it."""
    event = _event(sequence)
    event.pop("seq")
    event["time_us"] = 1_765_000_000_000_000 + sequence
    event["did"] = did
    event["commit"].update(
        rev=f"3us02rev{sequence}",
        rkey=rkey,
        cid=f"bafyreius02{rkey}",
        record={
            "$type": "app.bsky.feed.post",
            "text": text,
            "createdAt": "2026-12-06T12:00:00.000Z",
            "langs": ["en"],
        },
    )
    return event


def post_uri(rkey: str, did: str = TESTER) -> str:
    return f"at://{did}/app.bsky.feed.post/{rkey}"


class FakeOzone:
    """File-backed stand-in for the labeler PDS proxy and Ozone ``emitEvent``."""

    def __init__(self, directory: Path):
        directory.mkdir(parents=True, exist_ok=True)
        self.attempts_path = directory / "emit-attempts.jsonl"
        self.accepted_path = directory / "accepted-events.jsonl"

    @staticmethod
    def _read(path: Path) -> list[dict[str, Any]]:
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    @staticmethod
    def _append(path: Path, record: Mapping[str, Any]) -> None:
        with path.open("a", encoding="utf-8") as output:
            output.write(json.dumps(record) + "\n")
            output.flush()

    @property
    def attempts(self) -> list[dict[str, Any]]:
        return self._read(self.attempts_path)

    @property
    def accepted(self) -> list[dict[str, Any]]:
        return self._read(self.accepted_path)

    def post(
        self, url: str, *, headers: Mapping[str, str], body: bytes, timeout: float
    ) -> HttpResponse:
        del timeout
        nsid = url.rsplit("/xrpc/", 1)[1]
        if nsid == "com.atproto.server.createSession":
            return _session()
        if nsid != EMIT_EVENT:
            return _error(501, "MethodNotImplemented")
        request = {"url": url, "headers": dict(headers), "body": json.loads(body)}
        self._append(self.attempts_path, request)
        payload = request["body"]
        identity = (payload["externalId"], payload["subject"]["uri"])
        if any(
            (event["body"]["externalId"], event["body"]["subject"]["uri"]) == identity
            for event in self.accepted
        ):
            return _error(400, "DuplicateExternalId", "An event with the same external ID exists")
        self._append(self.accepted_path, request)
        return _json(200, {"id": len(self.accepted), "event": payload["event"]})


def live_client(ozone: FakeOzone) -> OzoneLabelClient:
    return OzoneLabelClient(SETTINGS, identifier="bot.test", password="unused", transport=ozone)


def ingest_from_websocket(
    posts: PostQueue,
    events: Iterable[dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
    *,
    author_dids: Iterable[str] | None = (TESTER,),
    stream_id: str = "us02-jetstream",
) -> dict[str, int]:
    """Feed events through the live Jetstream reader over a controlled socket."""
    messages = [json.dumps(event).encode() for event in events]
    monkeypatch.setattr(
        "websockets.asyncio.client.connect",
        lambda _url, **_kwargs: _ControlledConnection(_ControlledSocket(list(messages))),
    )
    reader = post_fetcher.PostReader(posts, stream_id, author_dids=author_dids)
    return asyncio.run(post_fetcher.run_live_reader(
        reader, ["wss://jetstream.example.test/subscribe"], max_events=len(messages),
    ))


def detect_all(posts: PostQueue, labels: LabelQueue) -> dict[str, int]:
    detector = spoiler_detector.load_detector(TAG_CONFIG)
    with SpoilerWorkerInterface(
        posts, labels, "us02-detector",
        label_value=detector.label_value, detector_version=detector.version,
    ) as worker:
        spoiler_detector.process_once(worker, detector, batch_size=100)
        return worker.flush()


def publish_all(labels: LabelQueue, client: OzoneLabelClient, worker_id: str) -> dict[str, float]:
    totals = {"claimed": 0, "published": 0, "failed": 0, "dead_lettered": 0, "deferred": 0}
    while True:
        counts = publisher.process_once(
            labels, client, worker_id,
            batch_size=1,
            lease_seconds=60.0,
            per_job_budget_seconds=SETTINGS.worst_case_publish_seconds,
        )
        if counts["claimed"] == 0:
            return totals
        for key in totals:
            totals[key] += counts[key]


def expected_job_id(rkey: str, did: str = TESTER) -> str:
    return LabelJob.create(
        post_uri=post_uri(rkey, did),
        post_cid=f"bafyreius02{rkey}",
        label_value="spoiler",
        detector_version="unused",
    ).job_id


def test_jetstream_spoiler_post_becomes_exactly_one_cid_scoped_ozone_label(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    detector = spoiler_detector.load_detector(TAG_CONFIG)
    assert detector.detect(POSITIVE_TEXT).is_spoiler
    assert not detector.detect(NEGATIVE_TEXT).is_spoiler
    posts = PostQueue(tmp_path / "posts.sqlite3")
    labels = LabelQueue(tmp_path / "labels.sqlite3")
    ozone = FakeOzone(tmp_path / "ozone")

    intake = ingest_from_websocket(posts, [
        post_event(1, rkey="positive", text=POSITIVE_TEXT),
        post_event(2, rkey="negative", text=NEGATIVE_TEXT),
        # Matches the rules, but its author is outside the allowlist.
        post_event(3, rkey="stranger", text=POSITIVE_TEXT, did=STRANGER),
    ], monkeypatch)
    assert intake == {"received": 3, "accepted": 2, "invalid": 0}
    assert detect_all(posts, labels) == {"positive": 1, "negative": 1, "failed": 0}
    assert publish_all(labels, live_client(ozone), "us02-publisher")["published"] == 1

    assert len(ozone.attempts) == 1
    [request] = ozone.accepted
    assert request["url"] == f"{SETTINGS.pds_url}/xrpc/{EMIT_EVENT}"
    assert request["headers"]["atproto-proxy"] == "did:plc:ozonelabeler#atproto_labeler"
    assert request["headers"]["Authorization"] == f"Bearer {ACCESS}"
    body = request["body"]
    assert body["subject"] == {
        "$type": "com.atproto.repo.strongRef",
        "uri": post_uri("positive"),
        "cid": "bafyreius02positive",
    }
    assert body["event"] == {
        "$type": "tools.ozone.moderation.defs#modEventLabel",
        "createLabelVals": ["spoiler"],
        "negateLabelVals": [],
    }
    assert body["externalId"] == expected_job_id("positive")
    assert body["createdBy"] == BOT_DID
    assert body["modTool"]["meta"]["detectorVersion"] == detector.version

    subjects = {attempt["body"]["subject"]["uri"] for attempt in ozone.attempts}
    assert post_uri("negative") not in subjects, "negative control is never sent"
    assert post_uri("stranger", STRANGER) not in subjects

    post_metrics, label_metrics = posts.metrics(), labels.metrics()
    assert post_metrics["ingested_total"] == post_metrics["acknowledged_total"] == 2
    assert label_metrics["enqueued_total"] == label_metrics["published_total"] == 1
    for metrics in (post_metrics, label_metrics):
        assert metrics["available"] == metrics["leased"] == metrics["dead"] == 0
    assert [item["post_uri"] for item in labels.recent_spoilers()] == [post_uri("positive")]


def test_negative_only_stream_sends_nothing_to_ozone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    posts = PostQueue(tmp_path / "posts.sqlite3")
    labels = LabelQueue(tmp_path / "labels.sqlite3")
    ozone = FakeOzone(tmp_path / "ozone")

    ingest_from_websocket(posts, [
        post_event(1, rkey="calm", text=NEGATIVE_TEXT),
        post_event(2, rkey="plural", text="No spoilers here, promise."),
        post_event(3, rkey="substring", text="The car has a rear spoilerkit."),
    ], monkeypatch)
    assert detect_all(posts, labels) == {"positive": 0, "negative": 3, "failed": 0}
    assert publish_all(labels, live_client(ozone), "us02-publisher")["claimed"] == 0

    assert ozone.attempts == []
    assert labels.metrics()["enqueued_total"] == 0
    assert posts.metrics()["acknowledged_total"] == 3
