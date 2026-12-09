"""US-02: a spoiler post from Jetstream automatically becomes one Ozone label.

These tests drive the real reader, detector handoff, label queue, publisher,
and ``OzoneLabelClient`` against temporary databases. Only the HTTP transport is
replaced: ``FakeOzone`` answers ``createSession`` and ``emitEvent`` and records
every request in files, so a separate process can share its state.

``FakeOzone`` models the service behavior recorded in
``documentation/ozone/ozone-publication-evidence.md``: an ``emitEvent`` whose
``externalId`` was already accepted for the same subject is answered with
HTTP 400 ``DuplicateExternalId``.
"""

from __future__ import annotations

import asyncio
import json
import multiprocessing
import os
from pathlib import Path
import time
from typing import Any, Callable, Iterable, Mapping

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

    def __init__(self, directory: Path, *, exit_after_accept: int | None = None):
        directory.mkdir(parents=True, exist_ok=True)
        self.attempts_path = directory / "emit-attempts.jsonl"
        self.accepted_path = directory / "accepted-events.jsonl"
        self.exit_after_accept = exit_after_accept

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
        if self.exit_after_accept is not None:
            # The publisher process dies after Ozone committed the event and
            # before the response reaches the label queue.
            os._exit(self.exit_after_accept)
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


def publish_all(
    labels: LabelQueue,
    client: OzoneLabelClient,
    worker_id: str,
    *,
    clock: Callable[[], float] = time.time,
) -> dict[str, float]:
    totals = {"claimed": 0, "published": 0, "failed": 0, "dead_lettered": 0, "deferred": 0}
    while True:
        counts = publisher.process_once(
            labels, client, worker_id,
            batch_size=1,
            lease_seconds=60.0,
            per_job_budget_seconds=SETTINGS.worst_case_publish_seconds,
            clock=clock,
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


CRASH_EXIT = 23


def _publisher_dies_after_ozone_accepts(label_path: str, ozone_directory: str) -> None:
    """Spawned publisher process: one batch whose Ozone response is never seen."""
    labels = LabelQueue(label_path)
    ozone = FakeOzone(Path(ozone_directory), exit_after_accept=CRASH_EXIT)
    publish_all(labels, live_client(ozone), "publisher-1")


def test_publisher_crash_after_ozone_accepts_keeps_one_logical_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    posts = PostQueue(tmp_path / "posts.sqlite3")
    labels = LabelQueue(tmp_path / "labels.sqlite3")
    ingest_from_websocket(posts, [post_event(1, rkey="positive", text=POSITIVE_TEXT)], monkeypatch)
    assert detect_all(posts, labels)["positive"] == 1

    process = multiprocessing.get_context("spawn").Process(
        target=_publisher_dies_after_ozone_accepts,
        args=(str(labels.database), str(tmp_path / "ozone")),
    )
    process.start()
    process.join(timeout=60)
    assert process.exitcode == CRASH_EXIT, "the publisher died before acknowledging"
    process.close()

    ozone = FakeOzone(tmp_path / "ozone")
    assert len(ozone.accepted) == 1
    pending = LabelQueue(labels.database).metrics()
    assert (pending["leased"], pending["published_total"], pending["dead"]) == (1, 0, 0)

    # The coordinator restarts the worker under the same name. After the dead
    # process's lease expires, a fresh queue adapter and client resend the job.
    later = time.time() + 3600
    monkeypatch.setattr("time.time", lambda: later)
    restarted = LabelQueue(labels.database)
    totals = publish_all(restarted, live_client(ozone), "publisher-1", clock=lambda: later)

    assert totals["published"] == 1 and totals["failed"] == 0
    assert len(ozone.attempts) == 2, "the restart resent the same job"
    assert {attempt["body"]["externalId"] for attempt in ozone.attempts} == {
        expected_job_id("positive")
    }
    assert len(ozone.accepted) == 1, "DuplicateExternalId kept one logical publication"
    final = restarted.metrics()
    assert (final["available"], final["leased"], final["dead"]) == (0, 0, 0)
    assert final["enqueued_total"] == final["published_total"] == 1
    assert [item["post_uri"] for item in restarted.recent_spoilers()] == [post_uri("positive")]


@pytest.mark.parametrize("redelivered", ["before_publication", "after_publication"])
def test_same_post_from_two_jetstream_sequences_is_published_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, redelivered: str,
) -> None:
    """Failover to another Jetstream host replays a post under a new cursor."""
    posts = PostQueue(tmp_path / "posts.sqlite3")
    labels = LabelQueue(tmp_path / "labels.sqlite3")
    ozone = FakeOzone(tmp_path / "ozone")
    first = post_event(1, rkey="positive", text=POSITIVE_TEXT)
    replayed = post_event(2, rkey="positive", text=POSITIVE_TEXT)

    if redelivered == "before_publication":
        ingest_from_websocket(posts, [first, replayed], monkeypatch)
        assert detect_all(posts, labels)["positive"] == 2
        publish_all(labels, live_client(ozone), "publisher-1")
    else:
        ingest_from_websocket(posts, [first], monkeypatch)
        detect_all(posts, labels)
        publish_all(labels, live_client(ozone), "publisher-1")
        ingest_from_websocket(posts, [replayed], monkeypatch)
        assert detect_all(posts, labels)["positive"] == 1
        assert publish_all(labels, live_client(ozone), "publisher-1")["claimed"] == 0

    post_metrics, label_metrics = posts.metrics(), labels.metrics()
    assert post_metrics["ingested_total"] == post_metrics["acknowledged_total"] == 2
    assert label_metrics["enqueued_total"] == label_metrics["published_total"] == 1
    assert len(ozone.attempts) == len(ozone.accepted) == 1
    assert ozone.accepted[0]["body"]["externalId"] == expected_job_id("positive")


def test_controlled_publisher_filters_after_public_ingestion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both authors are detected, but only the approved one reaches Ozone."""
    posts = PostQueue(tmp_path / "posts.sqlite3")
    labels = LabelQueue(tmp_path / "labels.sqlite3")
    ozone = FakeOzone(tmp_path / "ozone")
    events = [
        post_event(1, rkey="approved", text=POSITIVE_TEXT),
        post_event(2, rkey="stranger", text=POSITIVE_TEXT, did=STRANGER),
    ]
    for event in events:
        event["commit"]["cid"] = "bafyreibwzif2mcxw"
    assert ingest_from_websocket(posts, events, monkeypatch, author_dids=None)["accepted"] == 2
    assert detect_all(posts, labels)["positive"] == 2
    result = publisher.process_once(
        labels, live_client(ozone), "controlled-publisher", batch_size=2,
        author_dids=frozenset({TESTER}),
    )
    assert result["published"] == result["skipped"] == 1
    assert [entry["body"]["subject"]["uri"] for entry in ozone.accepted] == [
        post_uri("approved")
    ]
    metrics = labels.metrics()
    assert metrics["available"] == metrics["leased"] == 0
    assert metrics["published_total"] == 1
