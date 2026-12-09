from __future__ import annotations

import asyncio
from contextlib import closing
from dataclasses import replace
from io import BytesIO
import json
import multiprocessing
from pathlib import Path
import sqlite3
import threading
import time
from types import SimpleNamespace
from urllib.request import urlopen

import pytest

from Bluesky_interface.post_fetcher_core.post_fetcher import (
    PostReader,
    build_jetstream_url,
    parse_jetstream_event,
    receive_jetstream_message,
)
from Bluesky_interface.post_fetcher_interface import (
    PostJob,
    PostQueue,
    ShardedPostQueue,
    rectify_post_shards,
)
from coordinator import (
    ComponentSpec,
    Coordinator,
    SupervisionSettings,
    build_component_specs,
    load_config,
    load_supervision_settings,
)
from label_publisher.publisher import DryRunLabelClient, process_once as publish_once
from metrics.gateway import (
    LiveRateTracker,
    MetricsHTTPServer,
    SnapshotProvider,
    run_gateway,
)
from metrics.snapshot import build_snapshot
from spoiler_interface.rules import ScheduledRule
from spoiler_interface.spoiler_core.spoiler_detector import (
    KeywordSpoilerDetector,
    isSpoiler,
    load_detector,
    process_once as detect_once,
)
from spoiler_interface.spoiler_interface import (
    LabelJob,
    LabelQueue,
    PostIdentifier,
    ShardedLabelQueue,
    SpoilerItem,
    SpoilerWorkerInterface,
    rectify_label_shards,
)


def post_job(sequence: int = 1, text: str = "This contains a spoiler") -> PostJob:
    return PostJob.create(
        stream_id="test-stream",
        sequence=sequence,
        operation_index=0,
        post_uri=f"at://did:plc:test/app.bsky.feed.post/{sequence}",
        post_cid=f"cid-{sequence}",
        author_did="did:plc:test",
        text=text,
        received_at=100.0,
    )


def test_post_queue_checkpoints_and_deduplicates(tmp_path: Path) -> None:
    queue = PostQueue(tmp_path / "posts.sqlite3")
    job = post_job()

    assert queue.enqueue_and_checkpoint([job], stream_id="test-stream", sequence=1, now=100.0) == 1
    assert queue.enqueue_and_checkpoint([job], stream_id="test-stream", sequence=1, now=101.0) == 0
    assert queue.get_cursor("test-stream") == 1

    first = queue.claim("worker-a", now=102.0, lease_seconds=5)
    assert [delivery.job for delivery in first] == [job]
    assert queue.claim("worker-b", now=103.0) == []

    redelivered = queue.claim("worker-b", now=108.0)
    assert redelivered[0].job.job_id == job.job_id
    assert redelivered[0].attempt_count == 2
    assert queue.acknowledge(
        job.job_id, "worker-b", outcome="positive", attempt_count=redelivered[0].attempt_count, now=109.0,
    )
    assert queue.metrics(now=110.0)["available"] == 0
    assert queue.enqueue_and_checkpoint([job], stream_id="test-stream", sequence=1, now=111.0) == 0
    assert queue.metrics(now=112.0)["available"] == 0


@pytest.mark.parametrize("replacement_worker", ["old", "new"])
@pytest.mark.parametrize("operation", ["acknowledge", "retry"])
def test_stale_claim_cannot_modify_replacement_lease(
    tmp_path: Path, replacement_worker: str, operation: str,
) -> None:
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts:
        job = post_job()
        posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=1, now=100)
        old = posts.claim("old", now=101, lease_seconds=1)[0]
        replacement = posts.claim(replacement_worker, now=103, lease_seconds=10)[0]
        assert replacement.attempt_count == old.attempt_count + 1
        if operation == "acknowledge":
            assert not posts.acknowledge(
                job.job_id, "old", outcome="positive", attempt_count=old.attempt_count, now=104,
            )
        else:
            assert not posts.retry(job.job_id, "old", "stale", attempt_count=old.attempt_count, now=104)
        assert posts.metrics(now=104)["leased"] == 1
        assert posts.metrics(now=104)["acknowledged_total"] == 0
        assert posts.metrics(now=104)["retried_total"] == 0
        assert posts.acknowledge(
            job.job_id, replacement_worker, outcome="positive",
            attempt_count=replacement.attempt_count, now=104,
        )


def test_post_queue_migrates_existing_stream_health_for_source_lag(tmp_path: Path) -> None:
    database = tmp_path / "posts.sqlite3"
    with sqlite3.connect(database) as connection:
        connection.execute(
            """
            CREATE TABLE stream_health (
                stream_id TEXT PRIMARY KEY,
                connected INTEGER NOT NULL DEFAULT 0,
                reconnect_count INTEGER NOT NULL DEFAULT 0,
                received_total INTEGER NOT NULL DEFAULT 0,
                invalid_total INTEGER NOT NULL DEFAULT 0,
                last_event_at REAL,
                updated_at REAL NOT NULL
            )
            """
        )

    PostQueue(database)

    with sqlite3.connect(database) as connection:
        columns = {row[1] for row in connection.execute("PRAGMA table_info(stream_health)")}
    assert "source_event_at" in columns


def test_label_queue_migrates_pipeline_start_timestamp(tmp_path: Path) -> None:
    database = tmp_path / "legacy-labels.sqlite3"
    queue = LabelQueue(database)
    job = LabelJob.create(
        post_uri="at://did:plc:test/app.bsky.feed.post/legacy",
        post_cid="legacy-cid",
        label_value="spoiler",
        detector_version="legacy-v1",
        detected_at=50.0,
        pipeline_started_at=40.0,
    )
    assert queue.enqueue(job, now=51.0)
    with sqlite3.connect(database) as connection:
        connection.execute("ALTER TABLE label_jobs DROP COLUMN pipeline_started_at")

    migrated = LabelQueue(database)
    claimed = migrated.claim("publisher-a", now=52.0)

    assert len(claimed) == 1
    assert claimed[0].job.pipeline_started_at == 50.0


def test_metrics_adapters_can_open_without_schema_writes(tmp_path: Path) -> None:
    post_database = tmp_path / "posts.sqlite3"
    label_database = tmp_path / "labels.sqlite3"

    PostQueue(post_database, migrate=False)
    LabelQueue(label_database, migrate=False)

    assert not post_database.exists()
    assert not label_database.exists()


@pytest.mark.parametrize("queue_kind", ["post", "label"])
@pytest.mark.parametrize("sharded", [False, True])
def test_queue_close_releases_wal_and_preserves_durable_jobs(
    tmp_path: Path, queue_kind: str, sharded: bool,
) -> None:
    paths = [tmp_path / f"queue-{index}.sqlite3" for index in range(2 if sharded else 1)]
    if queue_kind == "post":
        factory = ShardedPostQueue if sharded else PostQueue
        metric = "ingested_total"
    else:
        factory = ShardedLabelQueue if sharded else LabelQueue
        metric = "enqueued_total"
    argument = paths if sharded else paths[0]
    queue = factory(argument)
    try:
        if queue_kind == "post":
            assert queue.enqueue_and_checkpoint([post_job()], stream_id="test-stream", sequence=1) == 1
        else:
            assert queue.enqueue(LabelJob.create(
                post_uri="at://did:plc:test/app.bsky.feed.post/1", post_cid="cid-1",
                label_value="spoiler", detector_version="close-test-v1",
            ))
        members = queue.shards if sharded else [queue]
        populated = [member for member in members if member.metrics()[metric] == 1]
        assert len(populated) == 1
        wal_path = Path(f"{populated[0].database}-wal")
        assert wal_path.is_file()
    finally:
        queue.close()
    queue.close()
    assert not wal_path.exists()
    reopened = factory(argument, migrate=False)
    try:
        assert reopened.metrics()[metric] == 1
    finally:
        reopened.close()


def test_rectification_upgrades_active_shards_before_read_only_metrics(
    tmp_path: Path,
) -> None:
    post_database = tmp_path / "posts.sqlite3"
    label_database = tmp_path / "labels.sqlite3"
    post_paths = rectify_post_shards(post_database, 2)
    label_paths = rectify_label_shards(label_database, 2)

    for database in (*post_paths, *label_paths):
        table = (
            "post_metric_buckets"
            if database in post_paths
            else "label_metric_buckets"
        )
        with sqlite3.connect(database) as connection:
            connection.execute(f"ALTER TABLE {table} DROP COLUMN completed")
            connection.execute(f"ALTER TABLE {table} DROP COLUMN traversal_seconds")

    assert rectify_post_shards(post_database, 2) == post_paths
    assert rectify_label_shards(label_database, 2) == label_paths

    post_metrics = ShardedPostQueue(post_paths, migrate=False).metrics()
    label_metrics = ShardedLabelQueue(label_paths, migrate=False).metrics()

    assert post_metrics["recent_completed"] == 0
    assert post_metrics["average_traversal_seconds"] is None
    assert label_metrics["recent_completed"] == 0
    assert label_metrics["average_traversal_seconds"] is None


def test_post_database_rectification_migrates_backlog_and_replaces_generation(
    tmp_path: Path,
) -> None:
    legacy_database = tmp_path / "posts.sqlite3"
    legacy = PostQueue(legacy_database)
    jobs = [post_job(sequence) for sequence in range(1, 21)]
    for job in jobs:
        legacy.enqueue_and_checkpoint(
            [job],
            stream_id="test-stream",
            sequence=job.sequence,
            source_event_at=float(job.sequence),
            now=float(job.sequence),
        )
    completed = legacy.claim("completed-worker", limit=3, now=30.0)
    for delivery in completed:
        assert legacy.acknowledge(
            delivery.job.job_id,
            "completed-worker",
            outcome="positive",
            attempt_count=delivery.attempt_count,
            now=31.0,
        )
    abandoned = legacy.claim("stopped-worker", limit=1, now=32.0)
    assert len(abandoned) == 1
    legacy.close()

    four_shards = rectify_post_shards(legacy_database, 4)
    sharded = ShardedPostQueue(four_shards, migrate=False)
    migrated_metrics = sharded.metrics(now=33.0)

    assert len(four_shards) == 4
    assert not legacy_database.exists()
    assert (tmp_path / "posts.sqlite3.shards.json").is_file()
    assert migrated_metrics["ingested_total"] == 20
    assert migrated_metrics["acknowledged_total"] == 3
    assert migrated_metrics["available"] == 17
    assert migrated_metrics["leased"] == 0
    assert sharded.get_cursor("test-stream") == 20

    remaining_ids: set[str] = set()
    populated_shards = 0
    for index, shard in enumerate(sharded.shards):
        deliveries = shard.claim(f"detector-{index}", limit=100, now=34.0)
        if deliveries:
            populated_shards += 1
        remaining_ids.update(delivery.job.job_id for delivery in deliveries)
    assert remaining_ids == {job.job_id for job in jobs[3:]}
    assert populated_shards > 1

    assert rectify_post_shards(legacy_database, 4) == four_shards
    two_shards = rectify_post_shards(legacy_database, 2)
    reshaped = ShardedPostQueue(two_shards, migrate=False)

    assert len(two_shards) == 2
    assert all(not path.exists() for path in four_shards)
    assert reshaped.metrics(now=35.0)["available"] == 17


def test_failed_post_rectification_keeps_legacy_database(tmp_path: Path) -> None:
    legacy_database = tmp_path / "posts.sqlite3"
    legacy_database.write_bytes(b"not a sqlite database")

    with pytest.raises(sqlite3.DatabaseError):
        rectify_post_shards(legacy_database, 2)

    assert legacy_database.read_bytes() == b"not a sqlite database"
    assert not (tmp_path / "posts.sqlite3.shards.json").exists()


def test_label_database_rectification_preserves_backlog_and_publication_history(
    tmp_path: Path,
) -> None:
    legacy_database = tmp_path / "labels.sqlite3"
    legacy = LabelQueue(legacy_database)
    jobs = [
        LabelJob.create(
            post_uri=f"at://did:plc:test/app.bsky.feed.post/{index}",
            post_cid=f"cid-{index}",
            label_value="spoiler",
            detector_version="test-v1",
            detected_at=float(index),
        )
        for index in range(1, 21)
    ]
    for index, job in enumerate(jobs, start=1):
        assert legacy.enqueue(job, now=float(index))
    completed = legacy.claim("completed-publisher", limit=3, now=30.0)
    for delivery in completed:
        assert legacy.acknowledge(
            delivery.job.job_id,
            "completed-publisher",
            claim_token=delivery.claim_token,
            now=31.0,
        )
    assert len(legacy.claim("stopped-publisher", limit=1, now=32.0)) == 1
    legacy.close()
    # Rectification must accept a database from before claim tokens existed.
    with sqlite3.connect(legacy_database) as connection:
        connection.execute("ALTER TABLE label_jobs DROP COLUMN claim_token")

    four_shards = rectify_label_shards(legacy_database, 4)
    sharded = ShardedLabelQueue(four_shards, migrate=False)
    migrated_metrics = sharded.metrics(now=33.0)

    assert len(four_shards) == 4
    assert not legacy_database.exists()
    assert (tmp_path / "labels.sqlite3.shards.json").is_file()
    assert migrated_metrics["enqueued_total"] == 20
    assert migrated_metrics["published_total"] == 3
    assert migrated_metrics["available"] == 17
    assert migrated_metrics["leased"] == 0

    published_ids: set[str] = set()
    remaining_ids: set[str] = set()
    for index, shard in enumerate(sharded.shards):
        with closing(sqlite3.connect(shard.database)) as connection:
            published_ids.update(
                str(row[0]) for row in connection.execute("SELECT job_id FROM published_labels")
            )
        remaining_ids.update(
            delivery.job.job_id
            for delivery in shard.claim(f"publisher-{index}", limit=100, now=34.0)
        )
    assert published_ids == {job.job_id for job in jobs[:3]}
    assert remaining_ids == {job.job_id for job in jobs[3:]}

    assert rectify_label_shards(legacy_database, 4) == four_shards
    two_shards = rectify_label_shards(legacy_database, 2)
    reshaped = ShardedLabelQueue(two_shards, migrate=False)

    assert len(two_shards) == 2
    assert all(not path.exists() for path in four_shards)
    assert reshaped.metrics(now=35.0)["available"] == 17


def test_failed_label_rectification_keeps_legacy_database(tmp_path: Path) -> None:
    legacy_database = tmp_path / "labels.sqlite3"
    legacy_database.write_bytes(b"not a sqlite database")

    with pytest.raises(sqlite3.DatabaseError):
        rectify_label_shards(legacy_database, 2)

    assert legacy_database.read_bytes() == b"not a sqlite database"
    assert not (tmp_path / "labels.sqlite3.shards.json").exists()


def test_reader_accepts_only_post_creates_and_checkpoints_every_event(tmp_path: Path) -> None:
    queue = PostQueue(tmp_path / "posts.sqlite3")
    reader = PostReader(queue, "jetstream-test")
    create = {
        "kind": "commit",
        "seq": 10,
        "time_us": 10_000_000,
        "did": "did:plc:alice",
        "commit": {
            "operation": "create",
            "collection": "app.bsky.feed.post",
            "rkey": "abc",
            "cid": "bafy-post",
            "record": {"text": "finale spoiler", "createdAt": "2026-01-01T00:00:00Z"},
        },
    }
    update = {
        "kind": "commit",
        "seq": 11,
        "did": "did:plc:alice",
        "commit": {
            "operation": "update",
            "collection": "app.bsky.feed.post",
            "rkey": "abc",
            "cid": "bafy-updated",
            "record": {"text": "edited"},
        },
    }

    assert reader.process_event(create) == 1
    assert reader.process_event(update) == 0
    assert queue.get_cursor("jetstream-test") == 11
    assert queue.metrics(now=11.0)["stream_source_lag_seconds"] == 1.0
    claimed = queue.claim("detector", now=10_000_000_000.0)
    assert claimed[0].job.post_uri == "at://did:plc:alice/app.bsky.feed.post/abc"
    assert claimed[0].job.post_cid == "bafy-post"


def test_jetstream_url_uses_post_filter_and_durable_cursor() -> None:
    url = build_jetstream_url(
        "wss://jetstream.example/subscribe?unrelated=value&wantedCollections=old",
        cursor=123456,
    )

    assert url == (
        "wss://jetstream.example/subscribe?unrelated=value&"
        "wantedCollections=app.bsky.feed.post&cursor=123456"
    )


def test_jetstream_idle_timeout_detects_a_silent_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class SilentWebsocket:
        async def recv(self) -> str:
            return "never reached"

    async def raise_timeout(awaitable, *, timeout):
        awaitable.close()
        raise TimeoutError

    monkeypatch.setattr(asyncio, "wait_for", raise_timeout)
    receive = receive_jetstream_message(SilentWebsocket(), 0.01)
    with pytest.raises(RuntimeError, match="delivered no events"):
        receive.send(None)


def test_detector_handoff_is_idempotent(tmp_path: Path) -> None:
    posts = PostQueue(tmp_path / "posts.sqlite3")
    labels = LabelQueue(tmp_path / "labels.sqlite3")
    detector = KeywordSpoilerDetector(["spoiler"], version="test-v1")
    positive = post_job(1, "A spoiler appears here")
    negative = post_job(2, "A harmless observation")
    posts.enqueue_and_checkpoint([positive], stream_id="test-stream", sequence=1)
    posts.enqueue_and_checkpoint([negative], stream_id="test-stream", sequence=2)

    with SpoilerWorkerInterface(
        posts,
        labels,
        "detector-a",
        label_value=detector.label_value,
        detector_version=detector.version,
    ) as worker_interface:
        result = detect_once(worker_interface, detector, batch_size=10)
        persisted = worker_interface.flush()

    assert result == {"claimed": 2, "positive": 1, "negative": 1, "failed": 0}
    assert persisted == {"positive": 1, "negative": 1, "failed": 0}
    assert posts.metrics()["available"] == 0
    assert posts.metrics()["acknowledged_total"] == 2
    assert labels.metrics()["enqueued_total"] == 1

    claimed = labels.claim("publisher-a", limit=10)
    assert len(claimed) == 1
    assert claimed[0].job.post_uri == positive.post_uri
    assert claimed[0].job.post_cid == positive.post_cid
    assert claimed[0].job.label_value == detector.label_value
    assert claimed[0].job.detector_version == detector.version
    assert claimed[0].job.pipeline_started_at == positive.received_at
    assert claimed[0].job.text == positive.text
    assert {delivery.job.label_value for delivery in claimed} == {"spoiler"}

    duplicate = LabelJob.create(
        post_uri=positive.post_uri,
        post_cid=positive.post_cid,
        label_value="spoiler",
        detector_version="different-version",
    )
    assert not labels.enqueue(duplicate)
    assert claimed[0].job.job_id == duplicate.job_id
    assert labels.metrics()["enqueued_total"] == 1


def test_mixed_classifier_failure_retries_then_preserves_dead_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(time, "time", lambda: 101.0)
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts, closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        jobs = [post_job(1), post_job(2, "ordinary"), post_job(3, "broken spoiler")]
        for job in jobs:
            posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=job.sequence, now=100)

        class BrokenItemDetector(KeywordSpoilerDetector):
            def detect(self, text: str, *, evaluation_time: float | None = None):
                assert evaluation_time == 100.0
                if text.startswith("broken"):
                    raise RuntimeError("controlled classification failure")
                return super().detect(text, evaluation_time=evaluation_time)

        with SpoilerWorkerInterface(
            posts, labels, "mixed-failure", label_value="spoiler", detector_version="recovery-v1",
            retry_delay_seconds=0, max_attempts=2,
        ) as worker:
            counts = detect_once(worker, BrokenItemDetector(["spoiler"]), batch_size=3)
            assert counts == {"claimed": 3, "positive": 1, "negative": 1, "failed": 1}
            assert worker.flush() == {"positive": 1, "negative": 1, "failed": 1}
            assert posts.metrics()["acknowledged_total"] == 2
            assert posts.metrics()["retried_total"] == 1
            assert labels.metrics()["enqueued_total"] == 1
            assert detect_once(worker, BrokenItemDetector(["spoiler"])) == {
                "claimed": 1, "positive": 0, "negative": 0, "failed": 1,
            }
            assert worker.flush() == {"positive": 1, "negative": 1, "failed": 2}
        assert posts.metrics()["dead"] == posts.metrics()["dead_lettered_total"] == 1
        assert posts.claim("after-dead") == []
        assert posts.metrics()["acknowledged_total"] == 2
        assert [delivery.job.post_cid for delivery in labels.claim("observer")] == ["cid-1"]


@pytest.mark.parametrize("failure_point", ["enqueue", "acknowledge"])
def test_failed_handoff_recreates_worker_without_duplicate_label(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure_point: str,
) -> None:
    monkeypatch.setattr(time, "time", lambda: 101.0)
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts, closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        job = post_job()
        posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=1, now=100)
        enqueue, acknowledge = labels.enqueue, posts.acknowledge
        enqueue_calls: list[str] = []
        ack_calls = 0

        def fail_enqueue_once(label: LabelJob, *, now: float | None = None) -> bool:
            enqueue_calls.append(label.job_id)
            if failure_point == "enqueue" and len(enqueue_calls) == 1:
                raise RuntimeError("controlled precommit failure")
            return enqueue(label, now=now)

        def fail_ack_once(*args, **kwargs) -> bool:
            nonlocal ack_calls
            ack_calls += 1
            if failure_point == "acknowledge" and ack_calls == 1:
                return False
            return acknowledge(*args, **kwargs)

        monkeypatch.setattr(labels, "enqueue", fail_enqueue_once)
        monkeypatch.setattr(posts, "acknowledge", fail_ack_once)
        with SpoilerWorkerInterface(
            posts, labels, "recreated", label_value="spoiler", detector_version="recovery-v1", retry_delay_seconds=0,
        ) as worker:
            assert detect_once(worker, KeywordSpoilerDetector(["spoiler"]))["positive"] == 1
            assert worker.flush() == {"positive": 0, "negative": 0, "failed": 1}
        assert posts.metrics()["acknowledged_total"] == 0
        assert posts.metrics()["retried_total"] == posts.metrics()["available"] == 1
        assert labels.metrics()["enqueued_total"] == (1 if failure_point == "acknowledge" else 0)
        # Cursor replay is suppressed; the retry below is detector redelivery.
        assert posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=1) == 0
        with SpoilerWorkerInterface(
            posts, labels, "recreated", label_value="spoiler", detector_version="recovery-v2", retry_delay_seconds=0,
        ) as replacement:
            assert detect_once(replacement, KeywordSpoilerDetector(["spoiler"]))["claimed"] == 1
            assert replacement.flush() == {"positive": 1, "negative": 0, "failed": 0}
        assert len(enqueue_calls) == 2 and enqueue_calls[0] == enqueue_calls[1]
        assert posts.metrics()["acknowledged_total"] == 1
        assert posts.metrics()["dead"] == posts.metrics()["available"] == 0
        deliveries = labels.claim("observer", limit=10)
        assert len(deliveries) == labels.metrics()["enqueued_total"] == 1
        assert (deliveries[0].job.post_uri, deliveries[0].job.post_cid, deliveries[0].job.label_value) == (
            job.post_uri, job.post_cid, "spoiler",
        )
        assert deliveries[0].job.pipeline_started_at == job.received_at
        assert deliveries[0].job.detector_version == (
            "recovery-v1" if failure_point == "acknowledge" else "recovery-v2"
        )


@pytest.mark.parametrize("operation", ["acknowledge", "retry"])
def test_expired_claim_cannot_complete_before_reclaim(tmp_path: Path, operation: str) -> None:
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts:
        job = post_job()
        posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=1, now=100)
        delivery = posts.claim("expired", now=101, lease_seconds=1)[0]
        if operation == "acknowledge":
            assert not posts.acknowledge(
                job.job_id, "expired", outcome="positive", attempt_count=delivery.attempt_count, now=102,
            )
        else:
            assert not posts.retry(job.job_id, "expired", "late", attempt_count=delivery.attempt_count, now=102)
        assert posts.claim("replacement", now=102)[0].attempt_count == 2
        assert posts.metrics(now=102)["acknowledged_total"] == posts.metrics(now=102)["retried_total"] == 0


def test_async_old_completion_cannot_modify_same_worker_reclaim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [101.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts, closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        job = post_job()
        posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=1, now=100)
        writing, release = threading.Event(), threading.Event()
        enqueue = labels.enqueue

        def blocked_enqueue(label: LabelJob, *, now: float | None = None) -> bool:
            writing.set()
            if not release.wait(timeout=5):
                raise RuntimeError("test writer was not released")
            return enqueue(label, now=now)

        monkeypatch.setattr(labels, "enqueue", blocked_enqueue)
        with SpoilerWorkerInterface(
            posts, labels, "same-id", label_value="spoiler", detector_version="recovery-v1", lease_seconds=1,
        ) as old_worker:
            item = old_worker.get_items()[0]
            old_worker.submit_result(item.id, True)
            try:
                assert writing.wait(timeout=2)
                assert posts.metrics()["acknowledged_total"] == labels.metrics()["enqueued_total"] == 0
                clock[0] = 103
                replacement = posts.claim("same-id", lease_seconds=10)[0]
                assert replacement.attempt_count == 2
            finally:
                release.set()
            assert old_worker.flush() == {"positive": 0, "negative": 0, "failed": 1}
        assert posts.metrics()["leased"] == 1
        assert posts.metrics()["acknowledged_total"] == posts.metrics()["retried_total"] == 0
        assert labels.metrics()["enqueued_total"] == 1
        assert posts.acknowledge(
            job.job_id, "same-id", outcome="positive", attempt_count=replacement.attempt_count,
        )


def _crash_handoff_worker(post_path: str, label_path: str, barrier, window: str) -> None:
    # Fresh queues and a spawned process; no live SQLite connection crosses processes.
    time.time = lambda: 101.0

    class BarrierLabels(LabelQueue):
        def enqueue(self, job: LabelJob, *, now: float | None = None) -> bool:
            if window == "before-commit":
                barrier.send(window)
                barrier.recv()
            return super().enqueue(job, now=now)

    class BarrierPosts(PostQueue):
        def acknowledge(self, *args, **kwargs) -> bool:
            if window == "after-commit":
                barrier.send(window)
                barrier.recv()
            return super().acknowledge(*args, **kwargs)

    with SpoilerWorkerInterface(
        BarrierPosts(post_path), BarrierLabels(label_path), "crash-worker",
        label_value="spoiler", detector_version="crash-v1", lease_seconds=1,
    ) as worker:
        detect_once(worker, KeywordSpoilerDetector(["spoiler"]))
        worker.flush()


@pytest.mark.parametrize("window", ["before-commit", "after-commit"])
def test_abrupt_worker_crash_preserves_one_logical_positive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, window: str,
) -> None:
    post_path, label_path = tmp_path / "posts.sqlite3", tmp_path / "labels.sqlite3"
    with closing(PostQueue(post_path)) as posts, closing(LabelQueue(label_path)) as labels:
        job = post_job()
        posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=1, now=100)
        context = multiprocessing.get_context("spawn")
        parent_barrier, child_barrier = context.Pipe()
        process = context.Process(
            target=_crash_handoff_worker,
            args=(str(post_path), str(label_path), child_barrier, window),
        )
        process.start()
        child_barrier.close()
        try:
            assert parent_barrier.poll(10), "worker did not reach the crash window"
            assert parent_barrier.recv() == window
            assert posts.metrics(now=101)["leased"] == 1
            assert posts.metrics(now=101)["acknowledged_total"] == 0
            assert labels.metrics(now=101)["enqueued_total"] == (1 if window == "after-commit" else 0)
            process.kill()
            process.join(timeout=5)
            assert not process.is_alive() and process.exitcode != 0
            monkeypatch.setattr(time, "time", lambda: 103.0)
            with SpoilerWorkerInterface(
                posts, labels, "crash-worker", label_value="spoiler", detector_version="crash-v2",
            ) as replacement:
                assert detect_once(replacement, KeywordSpoilerDetector(["spoiler"]))["positive"] == 1
                assert replacement.flush() == {"positive": 1, "negative": 0, "failed": 0}
            assert posts.metrics()["acknowledged_total"] == 1
            assert posts.metrics()["available"] == posts.metrics()["dead"] == 0
            deliveries = labels.claim("observer", limit=10)
            assert len(deliveries) == labels.metrics()["enqueued_total"] == 1
            assert deliveries[0].job.post_uri == job.post_uri
            assert deliveries[0].job.post_cid == job.post_cid
            assert deliveries[0].job.label_value == "spoiler"
            assert deliveries[0].job.pipeline_started_at == job.received_at
            assert deliveries[0].job.detector_version == (
                "crash-v1" if window == "after-commit" else "crash-v2"
            )
        finally:
            if process.is_alive():
                process.kill()
            process.join(timeout=5)
            parent_barrier.close()
            assert not process.is_alive()
            process.close()


def test_negative_results_complete_without_label_jobs(tmp_path: Path) -> None:
    posts = PostQueue(tmp_path / "posts.sqlite3")
    labels = LabelQueue(tmp_path / "labels.sqlite3")
    detector = KeywordSpoilerDetector(["spoiler"])
    job = post_job(text="An ordinary observation")
    posts.enqueue_and_checkpoint([job], stream_id="test-stream", sequence=1)
    with SpoilerWorkerInterface(
        posts, labels, "negative-worker",
        label_value=detector.label_value, detector_version=detector.version,
    ) as worker:
        counts = detect_once(worker, detector)
        persisted = worker.flush()

    assert counts == {"claimed": 1, "positive": 0, "negative": 1, "failed": 0}
    assert persisted == {"positive": 0, "negative": 1, "failed": 0}
    metrics = posts.metrics(window_seconds=60)
    assert metrics["ingested_total"] == 1
    assert metrics["acknowledged_total"] == 1
    assert metrics["available"] == 0
    assert metrics["dead"] == 0
    assert metrics["detection_rate_per_second"] == 1 / 60
    assert metrics["label_rate_per_second"] == 0
    assert labels.metrics()["enqueued_total"] == 0
    assert labels.claim("negative-observer") == []


def test_mixed_classification_across_post_and_label_shards(tmp_path: Path) -> None:
    posts = ShardedPostQueue(rectify_post_shards(tmp_path / "posts.sqlite3", 3))
    labels = ShardedLabelQueue(rectify_label_shards(tmp_path / "labels.sqlite3", 2))
    detector = KeywordSpoilerDetector(["spoiler"], version="sharded-v1")
    jobs = [
        post_job(sequence, "SPOILER!" if sequence % 2 else "An ordinary observation")
        for sequence in range(1, 13)
    ]
    for job in jobs:
        assert posts.enqueue_and_checkpoint(
            [job], stream_id="test-stream", sequence=job.sequence
        ) == 1
    assert all(shard.metrics()["ingested_total"] > 0 for shard in posts.shards)

    totals = {"claimed": 0, "positive": 0, "negative": 0, "failed": 0}
    for index, shard in enumerate(posts.shards):
        with SpoilerWorkerInterface(
            shard, labels, f"sharded-worker-{index}",
            label_value=detector.label_value, detector_version=detector.version,
        ) as worker:
            counts = detect_once(worker, detector, batch_size=len(jobs))
            assert worker.flush() == {
                "positive": counts["positive"], "negative": counts["negative"], "failed": 0,
            }
        for name, value in counts.items():
            totals[name] += value

    assert totals == {"claimed": 12, "positive": 6, "negative": 6, "failed": 0}
    metrics = posts.metrics()
    assert metrics["ingested_total"] == metrics["acknowledged_total"] == 12
    assert metrics["available"] == metrics["dead"] == 0
    assert metrics["detection_rate_per_second"] == pytest.approx(12 / 60)
    assert metrics["label_rate_per_second"] == pytest.approx(6 / 60)
    assert labels.metrics()["enqueued_total"] == 6
    assert labels.metrics()["dead"] == 0
    assert all(shard.metrics()["enqueued_total"] > 0 for shard in labels.shards)
    claimed = labels.claim("sharded-observer", limit=12)
    assert len(claimed) == 6
    assert {
        (delivery.job.post_uri, delivery.job.post_cid, delivery.job.label_value)
        for delivery in claimed
    } == {
        (job.post_uri, job.post_cid, "spoiler") for job in jobs if job.sequence % 2
    }
    assert all(delivery.job.detector_version == "sharded-v1" for delivery in claimed)
    assert all(delivery.job.pipeline_started_at == 100.0 for delivery in claimed)


@pytest.mark.parametrize(
    ("text", "expected_tags"),
    [
        ("SPOILER!", ("spoiler",)),
        ("(spoiler)", ("spoiler",)),
        ("The finale is here", ("finale",)),
        ("The FINALE spoiler is here", ("spoiler", "finale")),
        ("This spoilerish word is harmless", ()),
        ("spoiler_2", ()),
        ("An ordinary observation", ()),
        ("", ()),
    ],
)
def test_keyword_detector_matches_labels_without_substring_false_positives(
    text: str, expected_tags: tuple[str, ...]
) -> None:
    detector = KeywordSpoilerDetector(["spoiler", "finale"])
    result = detector.detect(text)
    assert result.is_spoiler is bool(expected_tags)
    assert result.matched_tags == expected_tags


@pytest.mark.parametrize(
    ("text", "expected_decision"),
    [("This contains a spoiler", True), ("An ordinary observation", False)],
)
def test_detector_function_returns_only_id_and_decision(
    tmp_path: Path, text: str, expected_decision: bool
) -> None:
    posts = PostQueue(tmp_path / "posts.sqlite3")
    labels = LabelQueue(tmp_path / "labels.sqlite3")
    detector = KeywordSpoilerDetector(["spoiler"])
    job = post_job(text=text)
    posts.enqueue_and_checkpoint([job], stream_id="test-stream", sequence=1)

    with SpoilerWorkerInterface(
        posts,
        labels,
        "detector-a",
        label_value=detector.label_value,
        detector_version=detector.version,
    ) as worker_interface:
        item = worker_interface.get_items()[0]
        identifier, decision = isSpoiler(item, detector)
        worker_interface.submit_result(identifier, decision)

    assert identifier == item.id
    assert identifier.job_id == job.job_id
    assert identifier.post_uri == job.post_uri
    assert identifier.post_cid == job.post_cid
    assert decision is expected_decision
    assert item.evaluation_time == job.received_at


@pytest.mark.parametrize(("text", "expected"), [("SPOILER!", True), ("ordinary", False)])
def test_two_argument_spoiler_item_preserves_unscheduled_classification(text: str, expected: bool) -> None:
    identifier = PostIdentifier("legacy-job", "at://post", "cid")
    item = SpoilerItem(identifier, text)
    assert item.evaluation_time is None
    assert isSpoiler(item, KeywordSpoilerDetector(["spoiler"])) == (identifier, expected)


@pytest.mark.parametrize("evaluation_time", [None, 0.0, 100.25, -1.0])
def test_is_spoiler_forwards_the_exact_evaluation_time(
    monkeypatch: pytest.MonkeyPatch, evaluation_time: float | None,
) -> None:
    identifier = PostIdentifier("timed-job", "at://post", "cid")
    item = SpoilerItem(identifier, "SPOILER!", evaluation_time=evaluation_time)
    detector = KeywordSpoilerDetector(["spoiler"])
    original_detect = detector.detect
    observed: list[tuple[str, float | None]] = []

    def record_time(text: str, *, evaluation_time: float | None):
        observed.append((text, evaluation_time))
        return original_detect(text, evaluation_time=evaluation_time)

    monkeypatch.setattr(detector, "detect", record_time)
    assert isSpoiler(item, detector) == (identifier, True)
    assert observed == [(item.text, evaluation_time)]


@pytest.mark.parametrize("received_at", [0.0, 100.25])
def test_worker_items_preserve_intake_time_through_classification_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, received_at: float,
) -> None:
    clock = [1_000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts, closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        job = replace(post_job(), received_at=received_at)
        posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=job.sequence)
        detector = KeywordSpoilerDetector(["spoiler"])
        with SpoilerWorkerInterface(
            posts, labels, "timed-retry", label_value=detector.label_value,
            detector_version=detector.version, retry_delay_seconds=0,
        ) as worker:
            first = worker.get_items()[0]
            assert first.evaluation_time == received_at
            worker.submit_error(first.id, RuntimeError("controlled classification failure"))
            assert worker.flush() == {"positive": 0, "negative": 0, "failed": 1}
            clock[0] += 100
            retried = worker.get_items()[0]
            assert retried == first
            worker.submit_result(*isSpoiler(retried, detector))
            assert worker.flush() == {"positive": 1, "negative": 0, "failed": 1}
        assert posts.metrics()["acknowledged_total"] == 1
        assert posts.metrics()["retried_total"] == 1
        published = labels.claim("observer")
        assert len(published) == labels.metrics()["enqueued_total"] == 1
        assert published[0].job.pipeline_started_at == received_at
        assert (published[0].job.post_uri, published[0].job.post_cid) == (job.post_uri, job.post_cid)


def test_reclaimed_worker_items_keep_timestamp_and_original_claim_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [15.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts, closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        job = replace(post_job(), received_at=12.5)
        posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=job.sequence)
        detector = KeywordSpoilerDetector([], scheduled_rules=[ScheduledRule(("spoiler",), 10, 20)])
        with SpoilerWorkerInterface(
            posts, labels, "same-worker", label_value="spoiler", detector_version="test-v1", lease_seconds=1,
        ) as old, SpoilerWorkerInterface(
            posts, labels, "same-worker", label_value="spoiler", detector_version="test-v1",
        ) as replacement:
            first = old.get_items()[0]
            assert isSpoiler(first, detector) == (first.id, True)
            clock[0] = 21.0
            reclaimed = replacement.get_items()[0]
            assert reclaimed == first
            assert reclaimed.evaluation_time == 12.5
            assert isSpoiler(reclaimed, detector) == (reclaimed.id, True)
            old.submit_error(first.id, RuntimeError("expired classification"))
            assert old.flush()["failed"] == 1
            assert posts.metrics()["leased"] == 1
            assert posts.metrics()["retried_total"] == 0
            replacement.submit_result(*isSpoiler(reclaimed, detector))
            assert replacement.flush() == {"positive": 1, "negative": 0, "failed": 0}
        assert posts.metrics()["acknowledged_total"] == 1
        assert labels.metrics()["enqueued_total"] == 1
        assert labels.claim("lease-observer")[0].job.pipeline_started_at == 12.5


@pytest.mark.parametrize(("failure", "received_at", "retry_at", "expected"), [
    ("classification", 99.0, 104.0, False), ("classification", 105.0, 111.0, True),
    ("enqueue", 105.0, 111.0, True), ("acknowledge", 105.0, 111.0, True),
])
def test_scheduled_failures_retry_across_boundaries_with_one_logical_label(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str,
    received_at: float, retry_at: float, expected: bool,
) -> None:
    clock = [received_at]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    tags = tmp_path / "tags.json"
    tags.write_text(json.dumps({
        "tags": [], "label_value": "spoiler", "version": "schedule-failure-v1",
        "scheduled_rules": [{"tags": ["spoiler"], "starts_at": "1970-01-01T00:01:40Z",
                             "ends_at": "1970-01-01T00:01:50Z"}],
    }), encoding="utf-8")
    saved_rules = tags.read_bytes()
    detector = load_detector(tags)
    original_detect = detector.detect
    observed: list[tuple[float | None, bool]] = []

    def detect_then_fail_once(text: str, *, evaluation_time: float | None = None):
        result = original_detect(text, evaluation_time=evaluation_time)
        observed.append((evaluation_time, result.is_spoiler))
        if failure == "classification" and len(observed) == 1:
            raise RuntimeError("controlled classification failure")
        return result

    monkeypatch.setattr(detector, "detect", detect_then_fail_once)
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts, closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        job = replace(post_job(), received_at=received_at)
        assert posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=job.sequence) == 1
        enqueue, acknowledge = labels.enqueue, posts.acknowledge
        attempted: list[LabelJob] = []
        ack_calls = 0

        def enqueue_then_fail_once(label: LabelJob, *, now: float | None = None) -> bool:
            attempted.append(label)
            if failure == "enqueue" and len(attempted) == 1:
                raise RuntimeError("controlled label insertion failure")
            return enqueue(label, now=now)

        def acknowledge_after_durability(*args, **kwargs) -> bool:
            nonlocal ack_calls
            ack_calls += 1
            assert labels.metrics()["enqueued_total"] == int(expected)
            if failure == "acknowledge" and ack_calls == 1:
                return False
            return acknowledge(*args, **kwargs)

        monkeypatch.setattr(labels, "enqueue", enqueue_then_fail_once)
        monkeypatch.setattr(posts, "acknowledge", acknowledge_after_durability)
        with SpoilerWorkerInterface(posts, labels, "scheduled-retry", label_value=detector.label_value,
                                    detector_version=detector.version, retry_delay_seconds=0) as worker:
            first = detect_once(worker, detector)
            assert first["claimed"] == 1 and first["failed"] == int(failure == "classification")
            assert worker.flush() == {"positive": 0, "negative": 0, "failed": 1}
            assert posts.metrics()["acknowledged_total"] == 0
            assert labels.metrics()["enqueued_total"] == int(failure == "acknowledge")
            clock[0] = retry_at
            assert detect_once(worker, detector) == {
                "claimed": 1, "positive": int(expected), "negative": int(not expected), "failed": 0,
            }
            assert worker.flush() == {"positive": int(expected), "negative": int(not expected), "failed": 1}
        assert observed == [(received_at, expected), (received_at, expected)]
        assert posts.metrics()["ingested_total"] == posts.metrics()["acknowledged_total"] == 1
        assert posts.metrics()["retried_total"] == 1 and posts.metrics()["dead"] == 0
        delivered = labels.claim("observer", limit=10)
        assert len(delivered) == labels.metrics()["enqueued_total"] == int(expected)
        if expected:
            assert {label.job_id for label in attempted} == {delivered[0].job.job_id}
            assert delivered[0].job.pipeline_started_at == received_at
            assert (delivered[0].job.post_uri, delivered[0].job.post_cid) == (job.post_uri, job.post_cid)
    assert tags.read_bytes() == saved_rules


def test_label_write_does_not_block_classification_worker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    posts = PostQueue(tmp_path / "posts.sqlite3")
    labels = LabelQueue(tmp_path / "labels.sqlite3")
    job = post_job()
    posts.enqueue_and_checkpoint([job], stream_id="test-stream", sequence=1)
    write_started = threading.Event()
    allow_write = threading.Event()
    enqueue = labels.enqueue

    def slow_enqueue(label: LabelJob, *, now: float | None = None) -> bool:
        write_started.set()
        assert allow_write.wait(timeout=2)
        return enqueue(label, now=now)

    monkeypatch.setattr(labels, "enqueue", slow_enqueue)
    with SpoilerWorkerInterface(
        posts,
        labels,
        "detector-a",
        label_value="spoiler",
        detector_version="test-v1",
    ) as worker_interface:
        item = worker_interface.get_items()[0]
        worker_interface.submit_result(item.id, True)
        try:
            assert write_started.wait(timeout=1)
            assert posts.metrics()["leased"] == 1
            assert posts.metrics()["acknowledged_total"] == 0
            assert labels.metrics()["enqueued_total"] == 0
            assert labels.claim("before-commit-observer") == []
        finally:
            allow_write.set()
        assert worker_interface.flush() == {
            "positive": 1,
            "negative": 0,
            "failed": 0,
        }

    assert posts.metrics()["available"] == 0
    assert labels.metrics()["available"] == 1
    assert posts.metrics()["acknowledged_total"] == 1
    claimed = labels.claim("after-commit-observer")
    assert len(claimed) == 1
    assert claimed[0].job.post_uri == job.post_uri
    assert claimed[0].job.post_cid == job.post_cid


class RecordingClient:
    def __init__(self) -> None:
        self.jobs: list[LabelJob] = []

    def publish(self, job: LabelJob) -> None:
        self.jobs.append(job)


def test_publisher_acknowledges_success(tmp_path: Path) -> None:
    labels = LabelQueue(tmp_path / "labels.sqlite3")
    job = LabelJob.create(
        post_uri="at://did:plc:test/app.bsky.feed.post/1",
        post_cid="cid-1",
        label_value="spoiler",
        detector_version="test-v1",
    )
    labels.enqueue(job)
    client = RecordingClient()

    result = publish_once(labels, client, "publisher-a")
    assert result == {
        "claimed": 1,
        "published": 1,
        "failed": 0,
        "dead_lettered": 0,
        "deferred": 0,
        "pause_seconds": 0.0,
    }
    assert client.jobs == [job]
    assert labels.metrics()["published_total"] == 1
    assert not labels.enqueue(job)
    assert labels.metrics()["available"] == 0


def test_dry_run_publisher_logs_each_output(capsys) -> None:
    client = DryRunLabelClient()
    job = LabelJob.create(
        post_uri="at://did:plc:test/app.bsky.feed.post/1",
        post_cid="cid-1",
        label_value="spoiler",
        detector_version="test-v1",
    )

    client.publish(job)

    output = json.loads(capsys.readouterr().out)
    assert output == {
        "dry_run_published": 1,
        "post_uri": job.post_uri,
        "post_cid": job.post_cid,
        "label": "spoiler",
    }


def test_metrics_snapshot_combines_both_interfaces(tmp_path: Path) -> None:
    posts = PostQueue(tmp_path / "posts.sqlite3")
    labels = LabelQueue(tmp_path / "labels.sqlite3")
    config = tmp_path / "tags.json"
    config.write_text(
        '{"label_value":"spoiler","version":"test-v1","tags":["finale"]}',
        encoding="utf-8",
    )
    job = post_job()
    posts.enqueue_and_checkpoint(
        [job],
        stream_id="test-stream",
        sequence=1,
        source_event_at=99.0,
        now=100.0,
    )

    snapshot = build_snapshot(
        posts,
        labels,
        config,
        window_seconds=60,
        detector_workers=10,
        publisher_workers=2,
        now=105.0,
    )
    assert snapshot["configuration"]["tags"] == ["finale"]
    assert snapshot["queues"]["posts"]["available"] == 1
    assert snapshot["totals"]["ingested"] == 1
    assert snapshot["rates"]["ingestion_per_second"] == 1 / 60
    assert snapshot["stream"]["caught_up"]
    assert snapshot["stream"]["source_lag_seconds"] == 6.0
    assert snapshot["workers"]["detectors"]["configured"] == 10
    assert snapshot["workers"]["detectors"]["shards"] == 1
    assert snapshot["workers"]["publishers"]["configured"] == 2
    assert snapshot["workers"]["window_seconds"] == 60


def test_queue_metrics_report_busy_workers_and_completion_traversal(
    tmp_path: Path,
) -> None:
    posts = PostQueue(tmp_path / "worker-posts.sqlite3")
    post = post_job()
    posts.enqueue_and_checkpoint(
        [post],
        stream_id="test-stream",
        sequence=1,
        now=100.0,
    )
    delivery = posts.claim("detector-a", now=105.0)[0]
    assert posts.metrics(window_seconds=60, now=105.0)["busy_workers"] == 1
    assert posts.acknowledge(
        post.job_id, "detector-a", outcome="positive", attempt_count=delivery.attempt_count, now=108.0,
    )
    post_metrics = posts.metrics(window_seconds=60, now=108.0)

    labels = LabelQueue(tmp_path / "worker-labels.sqlite3")
    label = LabelJob.create(
        post_uri=post.post_uri,
        post_cid=post.post_cid,
        label_value="spoiler",
        detector_version="test-v1",
        detected_at=199.0,
        pipeline_started_at=190.0,
    )
    assert labels.enqueue(label, now=200.0)
    claimed_label = labels.claim("publisher-a", now=203.0)[0]
    assert labels.metrics(window_seconds=60, now=203.0)["busy_workers"] == 1
    assert labels.acknowledge(label.job_id, "publisher-a", claim_token=claimed_label.claim_token, now=209.0)
    label_metrics = labels.metrics(window_seconds=60, now=209.0)

    assert post_metrics["busy_workers"] == 0
    assert post_metrics["average_queue_wait_seconds"] == 5.0
    assert post_metrics["average_traversal_seconds"] == 8.0
    assert float(post_metrics["average_claim_seconds"]) >= 0
    assert label_metrics["busy_workers"] == 0
    assert label_metrics["average_queue_wait_seconds"] == 3.0
    assert label_metrics["average_traversal_seconds"] == 19.0
    assert float(label_metrics["average_claim_seconds"]) >= 0


def test_parser_rejects_missing_cursor() -> None:
    try:
        parse_jetstream_event({"kind": "commit"}, "stream")
    except ValueError as error:
        assert "cursor" in str(error)
    else:
        raise AssertionError("missing cursor was accepted")


def test_metrics_http_port_reuses_closed_address_not_active_listener(
    tmp_path: Path,
) -> None:
    dashboard = tmp_path / "restart-dashboard"
    dashboard.mkdir()
    (dashboard / "index.html").write_text("restart test", encoding="utf-8")
    (dashboard / "app.js").write_text("", encoding="utf-8")
    (dashboard / "styles.css").write_text("", encoding="utf-8")

    class ReadyProvider:
        @staticmethod
        def status() -> dict:
            return {
                "snapshot_ready": True,
                "snapshot_age_seconds": 0.1,
                "snapshot_error": None,
            }

        @staticmethod
        def get() -> dict:
            return {"generated_at": "test"}

    first = MetricsHTTPServer(
        ("127.0.0.1", 0),
        dashboard_directory=dashboard,
        snapshot_provider=ReadyProvider(),  # type: ignore[arg-type]
    )
    port = int(first.server_address[1])
    thread = threading.Thread(target=first.serve_forever, daemon=True)
    thread.start()
    try:
        with pytest.raises(OSError):
            MetricsHTTPServer(
                ("127.0.0.1", port),
                dashboard_directory=dashboard,
                snapshot_provider=ReadyProvider(),  # type: ignore[arg-type]
            )
        with urlopen(f"http://127.0.0.1:{port}/", timeout=1) as response:
            assert response.read() == b"restart test"
    finally:
        first.shutdown()
        first.server_close()
        thread.join(timeout=1)

    restarted = MetricsHTTPServer(
        ("127.0.0.1", port),
        dashboard_directory=dashboard,
        snapshot_provider=ReadyProvider(),  # type: ignore[arg-type]
    )
    restarted.server_close()

    assert MetricsHTTPServer.allow_reuse_address is True
    assert MetricsHTTPServer.allow_reuse_port is False


def test_metrics_gateway_rejects_non_loopback_host() -> None:
    with pytest.raises(ValueError, match="loopback"):
        run_gateway(SimpleNamespace(host="0.0.0.0"))  # type: ignore[arg-type]


def test_metrics_server_hosts_dashboard_and_snapshot_on_one_origin(
    tmp_path: Path,
) -> None:
    dashboard = tmp_path / "docs"
    dashboard.mkdir()
    (dashboard / "index.html").write_text("<h1>Local dashboard</h1>", encoding="utf-8")
    (dashboard / "app.js").write_text("fetch('/metrics')", encoding="utf-8")
    (dashboard / "styles.css").write_text("body {}", encoding="utf-8")

    class ReadyProvider:
        @staticmethod
        def status() -> dict:
            return {
                "snapshot_ready": True,
                "snapshot_age_seconds": 0.1,
                "snapshot_error": None,
            }

        @staticmethod
        def get() -> dict:
            return {"generated_at": "test", "totals": {"ingested": 1}}

    server = MetricsHTTPServer(
        ("127.0.0.1", 0),
        dashboard_directory=dashboard,
        snapshot_provider=ReadyProvider(),  # type: ignore[arg-type]
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    origin = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urlopen(f"{origin}/", timeout=1) as response:
            assert response.headers.get_content_type() == "text/html"
            assert b"Local dashboard" in response.read()
        with urlopen(f"{origin}/metrics", timeout=1) as response:
            assert json.load(response)["totals"]["ingested"] == 1
        with urlopen(f"{origin}/health", timeout=1) as response:
            assert json.load(response)["status"] == "active"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=1)


def test_live_rates_respond_to_recent_counter_changes() -> None:
    tracker = LiveRateTracker(window_seconds=10)

    def snapshot(ingested: int, detected: int, labeled: int, published: int) -> dict:
        return {
            "rates": {},
            "totals": {
                "ingested": ingested,
                "detected": detected,
                "labels_enqueued": labeled,
                "published": published,
            },
        }

    first = tracker.update(snapshot(100, 90, 80, 70), now=100.0)
    second = tracker.update(snapshot(150, 140, 130, 120), now=105.0)

    assert first["rates"]["ingestion_per_second"] == 0
    assert second["rates"] == {
        "ingestion_per_second": 10,
        "label_per_second": 10,
        "publish_per_second": 10,
        "detection_per_second": 10,
    }
    assert second["window_seconds"] == 10


def test_metrics_requests_use_cached_snapshot_while_refresh_is_blocked(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    second_refresh_started = threading.Event()
    allow_second_refresh = threading.Event()
    calls = 0

    def build_test_snapshot(*_args, now: float, **_kwargs) -> dict:
        nonlocal calls
        calls += 1
        if calls == 2:
            second_refresh_started.set()
            assert allow_second_refresh.wait(timeout=2)
        return {
            "generated_at": str(now),
            "rates": {},
            "totals": {
                "ingested": calls,
                "detected": calls,
                "labels_enqueued": calls,
                "published": calls,
            },
        }

    monkeypatch.setattr("metrics.gateway.build_snapshot", build_test_snapshot)
    provider = SnapshotProvider(
        [tmp_path / "posts.sqlite3"],
        [tmp_path / "labels.sqlite3"],
        tmp_path / "tags.json",
        window_seconds=60,
        minimum_refresh_seconds=0.01,
    )
    provider.start()
    try:
        assert provider.wait_until_ready(timeout=1)
        first = provider.get()
        assert second_refresh_started.wait(timeout=1)

        started_at = time.monotonic()
        cached = provider.get()
        elapsed = time.monotonic() - started_at

        assert cached is first
        assert elapsed < 0.05
        assert provider.status()["snapshot_ready"] is True
    finally:
        allow_second_refresh.set()
        provider.stop()


def test_coordinator_builds_complete_process_group(tmp_path: Path) -> None:
    config = load_config(Path("config/pipeline.json"))
    source = tmp_path / "events.jsonl"
    specs = build_component_specs(
        config,
        python_executable="python-test",
        input_override=source,
    )

    assert [spec.name for spec in specs] == [
        "metrics",
        *(f"detector-{index + 1}" for index in range(config["detectors"]["workers"])),
        *(f"publisher-{index + 1}" for index in range(config["publishers"]["workers"])),
        "reader",
    ]
    assert specs[-1].is_reader
    assert not specs[-1].restart
    assert str(source) in specs[-1].command
    assert "--dry-run" in specs[-2].command
    assert specs[1].command[specs[1].command.index("--write-buffer-size") + 1] == "100"
    assert load_supervision_settings(config).max_restarts == 5

    detectors = [spec for spec in specs if spec.name.startswith("detector-")]
    detector_databases = [
        spec.command[spec.command.index("--post-database") + 1]
        for spec in detectors
    ]
    assert len(set(detector_databases)) == config["databases"]["post_shards"]
    expected_maximum = (
        config["detectors"]["workers"] + config["databases"]["post_shards"] - 1
    ) // config["databases"]["post_shards"]
    assert (
        max(detector_databases.count(path) for path in set(detector_databases))
        == expected_maximum
    )
    metrics = next(spec for spec in specs if spec.name == "metrics")
    reader = next(spec for spec in specs if spec.is_reader)
    assert metrics.command.count("--post-database") == config["databases"]["post_shards"]
    assert metrics.command.count("--label-database") == config["databases"]["label_shards"]
    assert reader.command.count("--database") == config["databases"]["post_shards"]
    assert all(
        spec.command.count("--label-database") == config["databases"]["label_shards"]
        for spec in detectors
    )
    publishers = [spec for spec in specs if spec.name.startswith("publisher-")]
    publisher_databases = [
        spec.command[spec.command.index("--database") + 1]
        for spec in publishers
    ]
    assert len(set(publisher_databases)) == config["databases"]["label_shards"]


def test_coordinator_does_not_require_reader_input_file() -> None:
    config = load_config(Path("config/pipeline.json"))
    specs = build_component_specs(config, python_executable="python-test")
    reader = next(spec for spec in specs if spec.is_reader)

    assert "--input" not in reader.command
    assert "--endpoint" in reader.command
    endpoint_values = [
        reader.command[index + 1]
        for index, value in enumerate(reader.command)
        if value == "--endpoint"
    ]
    assert endpoint_values == config["reader"]["endpoints"]


def test_coordinator_can_bound_live_smoke_test() -> None:
    config = load_config(Path("config/pipeline.json"))
    specs = build_component_specs(
        config,
        python_executable="python-test",
        max_events_override=25,
    )
    reader = next(spec for spec in specs if spec.is_reader)

    assert reader.command[reader.command.index("--max-events") + 1] == "25"
    assert reader.command[reader.command.index("--idle-timeout") + 1] == "30"


def test_coordinator_runs_local_metrics_dashboard() -> None:
    pipeline = load_config(Path("config/pipeline.json"))
    specs = build_component_specs(pipeline, python_executable="python-test")
    metrics = next(spec for spec in specs if spec.name == "metrics")

    assert pipeline["metrics"]["dashboard_directory"] == "docs"
    assert "metrics.gateway" in metrics.command
    assert metrics.critical
    assert not metrics.restart
    assert "--dashboard-directory" in metrics.command
    assert metrics.command[metrics.command.index("--host") + 1] == "127.0.0.1"
    assert metrics.command[metrics.command.index("--port") + 1] == "8765"
    assert metrics.command[metrics.command.index("--live-rate-window-seconds") + 1] == "10"
    assert metrics.command[metrics.command.index("--caught-up-lag-seconds") + 1] == "10"
    assert metrics.command[metrics.command.index("--detector-workers") + 1] == str(
        pipeline["detectors"]["workers"]
    )
    assert metrics.command[metrics.command.index("--publisher-workers") + 1] == str(
        pipeline["publishers"]["workers"]
    )
    assert "--repository" not in metrics.command
    assert "--cloudflared" not in metrics.command
    assert metrics.readiness_statuses == ("active",)
    assert metrics.open_in_browser


def test_coordinator_opens_ready_local_dashboard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dashboard_url = "http://127.0.0.1:8765/"
    monkeypatch.setattr(
        "coordinator.urlopen",
        lambda *_args, **_kwargs: BytesIO(
            json.dumps(
                {"status": "active", "dashboard_url": dashboard_url}
            ).encode()
        ),
    )
    opened: list[tuple[str, int]] = []
    monkeypatch.setattr(
        "coordinator.webbrowser.open",
        lambda url, *, new: opened.append((url, new)) or True,
    )

    spec = ComponentSpec(
        name="metrics",
        command=("metrics",),
        readiness_url=f"{dashboard_url}health",
        startup_timeout_seconds=1,
        open_in_browser=True,
    )
    coordinator = Coordinator(
        [spec],
        post_queue=PostQueue(tmp_path / "posts.sqlite3"),
        label_queue=LabelQueue(tmp_path / "labels.sqlite3"),
        settings=SupervisionSettings(),
    )

    class RunningProcess:
        @staticmethod
        def poll() -> None:
            return None

    coordinator.processes[spec.name] = RunningProcess()  # type: ignore[assignment]

    assert coordinator._wait_until_ready(spec)  # pylint: disable=protected-access
    assert opened == [(dashboard_url, 2)]


def test_dashboard_polls_same_origin_live_metrics() -> None:
    app = Path("docs/app.js").read_text(encoding="utf-8")
    index = Path("docs/index.html").read_text(encoding="utf-8")

    assert 'const metricsSource = "/metrics"' in app
    assert "raw.githubusercontent.com" not in app
    assert "endpointRegistry" not in app
    assert "window.setInterval(refresh, 1_000)" in app
    assert 'src="app.js?v=13"' in index
    assert 'href="styles.css?v=4"' in index
    assert 'id="publisher-halt"' in index
    assert "renderSupervision(data.supervision)" in app
    assert '<span class="environment">Local</span>' in index
    assert "Worker pools" in index
    assert 'id="detector-workers"' in index
    assert 'id="detector-shards"' in index
    assert 'id="publisher-workers"' in index
    assert "average_traversal_seconds" in app
    assert "average_queue_wait_seconds" not in app
    assert "average_claim_seconds" in app
    assert 'id="detector-traversal"' in index
    assert 'id="publisher-traversal"' in index
    assert 'id="detection-rate"' in index
    assert "rates.detection_per_second" in app
    assert "Detector throughput" in index
    assert "Positive and negative classifications completed" in index
    assert "Posts matching a configured spoiler tag" in index
    assert "Up to date" in app
    assert "Catching up" in app
    assert "AbortController" in app
    assert "refreshInFlight" in app
    assert "updateWatchdog" in app
    assert "Reader stream is not advancing" in app
    assert not Path(".github/workflows/deploy-pages.yml").exists()
    assert not Path("docs/metrics-endpoint.json").exists()


def test_rendered_documentation_has_a_public_deployment() -> None:
    workflow = Path(".github/workflows/documentation.yml").read_text(
        encoding="utf-8"
    )
    readme = Path("README.md").read_text(encoding="utf-8")
    mkdocs = Path("mkdocs.yml").read_text(encoding="utf-8")

    site_url = "https://cse210-team05.github.io/Bluesky-SpoilerDetection/"
    assert "python -m mkdocs build --strict" in workflow
    assert "actions/upload-pages-artifact@v5" in workflow
    assert "actions/deploy-pages@v5" in workflow
    assert site_url in workflow
    assert "[Project documentation](documentation/index.md)" in readme
    assert "rendered documentation from `main`" in readme
    assert site_url in readme
    assert f"site_url: {site_url}" in mkdocs


def test_agent_guide_is_discoverable_and_tracks_core_contracts() -> None:
    guide = Path("AGENTS.md").read_text(encoding="utf-8")
    contributing = Path("CONTRIBUTING.md").read_text(encoding="utf-8")

    assert "[`AGENTS.md`](AGENTS.md)" in contributing
    assert "Detector throughput" in guide
    assert "Publisher traversal" in guide
    assert "config/performance.json" in guide
    assert 'python -m pytest -m "not e2e and not performance"' in guide
    assert "Required quality gate" in guide


def test_label_job_preserves_original_text() -> None:
    job = LabelJob.create(
        post_uri="at://did:plc:test/app.bsky.feed.post/1",
        post_cid="cid-1",
        label_value="spoiler",
        detector_version="test-v1",
        text="A finale spoiler",
    )

    assert job.text == "A finale spoiler"


def test_recent_spoilers_empty(tmp_path: Path) -> None:
    with closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        assert labels.recent_spoilers() == []


def test_recent_spoilers_only_includes_published_jobs(tmp_path: Path) -> None:
    with closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        job = LabelJob.create(
            post_uri="at://did:plc:test/app.bsky.feed.post/1",
            post_cid="cid-1",
            label_value="spoiler",
            detector_version="test-v1",
            text="A finale spoiler",
        )

        assert labels.enqueue(job)
        assert labels.recent_spoilers() == []

        claimed = labels.claim("publisher-a")
        assert len(claimed) == 1
        assert claimed[0].job.text == job.text
        assert labels.recent_spoilers() == []

        assert labels.acknowledge(job.job_id, "publisher-a", claim_token=claimed[0].claim_token)

        recent = labels.recent_spoilers()
        assert len(recent) == 1
        assert recent[0]["text"] == job.text
        assert recent[0]["label_value"] == "spoiler"

        assert not labels.enqueue(job)
        assert len(labels.recent_spoilers()) == 1


def test_recent_spoilers_are_ordered_and_limited(tmp_path: Path) -> None:
    with closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        for index in range(60):
            timestamp = 100.0 + index * 10
            job = LabelJob.create(
                post_uri=f"at://did:plc:test/app.bsky.feed.post/{index}",
                post_cid=f"cid-{index}",
                label_value="spoiler",
                detector_version="test-v1",
                detected_at=timestamp,
                text=f"Spoiler message {index}",
            )

            assert labels.enqueue(job, now=timestamp)
            claimed = labels.claim("publisher-a", now=timestamp + 1)[0]
            assert labels.acknowledge(
                job.job_id, "publisher-a", claim_token=claimed.claim_token, now=timestamp + 2,
            )

        recent = labels.recent_spoilers()

        assert len(recent) == 50
        assert [entry["text"] for entry in recent] == [
            f"Spoiler message {index}"
            for index in range(59, 9, -1)
        ]
        assert labels.metrics()["published_total"] == 60


def test_recent_spoilers_survive_reopening(tmp_path: Path) -> None:
    database = tmp_path / "labels.sqlite3"

    with closing(LabelQueue(database)) as labels:
        job = LabelJob.create(
            post_uri="at://did:plc:test/app.bsky.feed.post/1",
            post_cid="cid-1",
            label_value="spoiler",
            detector_version="test-v1",
            text="A persistent spoiler",
        )

        assert labels.enqueue(job)
        claimed = labels.claim("publisher-a")[0]
        assert labels.acknowledge(job.job_id, "publisher-a", claim_token=claimed.claim_token)

    with closing(LabelQueue(database, migrate=False)) as reopened:
        recent = reopened.recent_spoilers()
        assert len(recent) == 1
        assert recent[0]["text"] == "A persistent spoiler"


def test_recent_spoilers_excludes_failed_publications(tmp_path: Path) -> None:
    class FailingClient:
        def publish(self, job: LabelJob) -> None:
            raise RuntimeError("controlled publication failure")

    with closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        job = LabelJob.create(
            post_uri="at://did:plc:test/app.bsky.feed.post/1",
            post_cid="cid-1",
            label_value="spoiler",
            detector_version="test-v1",
            text="A failed spoiler publication",
        )

        assert labels.enqueue(job)

        result = publish_once(labels, FailingClient(), "publisher-a")

        assert result["claimed"] == 1
        assert result["published"] == 0
        assert result["failed"] == 1
        assert labels.recent_spoilers() == []


def test_recent_spoilers_survive_shard_rectification(tmp_path: Path) -> None:
    database = tmp_path / "labels.sqlite3"

    with closing(LabelQueue(database)) as labels:
        for index in range(10):
            timestamp = 100.0 + index * 10
            job = LabelJob.create(
                post_uri=f"at://did:plc:test/app.bsky.feed.post/{index}",
                post_cid=f"cid-{index}",
                label_value="spoiler",
                detector_version="test-v1",
                detected_at=timestamp,
                text=f"Spoiler message {index}",
            )

            assert labels.enqueue(job, now=timestamp)
            claimed = labels.claim("publisher-a", now=timestamp + 1)[0]
            assert labels.acknowledge(
                job.job_id, "publisher-a", claim_token=claimed.claim_token, now=timestamp + 2,
            )

        expected = labels.recent_spoilers()

    paths = rectify_label_shards(database, 4)

    with closing(ShardedLabelQueue(paths, migrate=False)) as labels:
        assert labels.recent_spoilers() == expected
        assert labels.metrics()["published_total"] == 10

    paths = rectify_label_shards(database, 2)

    with closing(ShardedLabelQueue(paths, migrate=False)) as labels:
        assert labels.recent_spoilers() == expected
        assert labels.metrics()["published_total"] == 10


def test_metrics_snapshot_includes_recent_spoilers(tmp_path: Path) -> None:
    config = tmp_path / "tags.json"
    config.write_text(
        '{"label_value":"spoiler","version":"test-v1","tags":["finale"]}',
        encoding="utf-8",
    )

    with (
        closing(PostQueue(tmp_path / "posts.sqlite3")) as posts,
        closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels,
    ):
        job = LabelJob.create(
            post_uri="at://did:plc:test/app.bsky.feed.post/1",
            post_cid="cid-1",
            label_value="spoiler",
            detector_version="test-v1",
            text="A spoiler for the dashboard",
        )

        assert labels.enqueue(job)
        claimed = labels.claim("publisher-a")[0]
        assert labels.acknowledge(job.job_id, "publisher-a", claim_token=claimed.claim_token)

        snapshot = build_snapshot(posts, labels, config)

        assert snapshot["recent_spoilers"] == labels.recent_spoilers()
        assert len(snapshot["recent_spoilers"]) == 1
        assert snapshot["recent_spoilers"][0]["text"] == job.text
        assert snapshot["totals"]["published"] == 1
