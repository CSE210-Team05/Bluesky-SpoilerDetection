"""Regression tests for post-queue writer contention."""
import sqlite3

import pytest

from Bluesky_interface import post_fetcher_interface as posts_module
from spoiler_interface.spoiler_core import spoiler_detector


def make_job():
    return posts_module.PostJob.create(
        stream_id="test", sequence=1, operation_index=0,
        post_uri="at://did:plc:test/app.bsky.feed.post/one", post_cid="cid",
        author_did="did:plc:test", text="spoiler", received_at=1.0,
    )


def test_busy_claim_reports_retryable_without_losing_post(tmp_path):
    path = tmp_path / "posts.sqlite"
    queue = posts_module.PostQueue(path, busy_timeout=0.02)
    job = make_job()
    queue.enqueue_and_checkpoint([job], stream_id="test", sequence=1, now=1)
    lock = sqlite3.connect(path, isolation_level=None)
    lock.execute("BEGIN IMMEDIATE")
    try:
        with pytest.raises(posts_module.PostQueueBusy):
            queue.claim("worker", now=2)
    finally:
        lock.rollback()
        lock.close()
    claimed = queue.claim("worker", now=2)
    assert [item.job.job_id for item in claimed] == [job.job_id]
    assert claimed[0].attempt_count == 1
    queue.close()


def test_lease_starts_after_claim_lock_acquired(tmp_path, monkeypatch):
    queue = posts_module.PostQueue(tmp_path / "posts.sqlite")
    queue.enqueue_and_checkpoint([make_job()], stream_id="test", sequence=1, now=1)
    clock = [10.0]
    begin = queue._begin
    def delayed_begin(connection):
        begin(connection)
        clock[0] = 15.0
    monkeypatch.setattr(queue, "_begin", delayed_begin)
    monkeypatch.setattr(posts_module.time, "time", lambda: clock[0])
    claim = queue.claim("worker", lease_seconds=10)[0]
    assert claim.lease_until == 25.0
    queue.close()


def test_acknowledge_checks_expiry_after_acquiring_lock(tmp_path, monkeypatch):
    queue = posts_module.PostQueue(tmp_path / "posts.sqlite")
    job = make_job()
    queue.enqueue_and_checkpoint([job], stream_id="test", sequence=1, now=1)
    claim = queue.claim("worker", lease_seconds=10, now=10)[0]
    clock = [19.0]
    begin = queue._begin
    def delayed_begin(connection):
        begin(connection)
        clock[0] = 21.0
    monkeypatch.setattr(queue, "_begin", delayed_begin)
    monkeypatch.setattr(posts_module.time, "time", lambda: clock[0])
    assert not queue.acknowledge(job.job_id, "worker", outcome="negative", attempt_count=claim.attempt_count)
    queue.close()


def test_detector_once_retries_temporary_claim_conflict(monkeypatch, tmp_path, capsys):
    calls = []
    original = spoiler_detector.process_once
    def flaky(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise posts_module.PostQueueBusy("busy")
        return original(*args, **kwargs)
    monkeypatch.setattr(spoiler_detector, "process_once", flaky)
    monkeypatch.setattr(spoiler_detector.time, "sleep", lambda _seconds: None)
    config = tmp_path / "tags.json"
    config.write_text('{"tags": ["spoiler"]}', encoding="utf-8")
    assert spoiler_detector.main(["--post-database", str(tmp_path / "posts"),
                                  "--label-database", str(tmp_path / "labels"),
                                  "--config", str(config), "--once"]) == 0
    assert len(calls) == 2
    assert '"claimed": 0' in capsys.readouterr().out


def test_claim_propagates_non_lock_database_errors(tmp_path, monkeypatch):
    queue = posts_module.PostQueue(tmp_path / "posts.sqlite")
    def broken(_connection):
        raise sqlite3.OperationalError("disk I/O error")
    monkeypatch.setattr(queue, "_begin", broken)
    with pytest.raises(sqlite3.OperationalError, match="disk I/O"):
        queue.claim("worker")
    queue.close()


def test_retry_checks_expiry_after_acquiring_lock(tmp_path, monkeypatch):
    queue = posts_module.PostQueue(tmp_path / "posts.sqlite")
    job = make_job()
    queue.enqueue_and_checkpoint([job], stream_id="test", sequence=1, now=1)
    claim = queue.claim("worker", lease_seconds=10, now=10)[0]
    clock = [19.0]
    begin = queue._begin
    def delayed_begin(connection):
        begin(connection)
        clock[0] = 21.0
    monkeypatch.setattr(queue, "_begin", delayed_begin)
    monkeypatch.setattr(posts_module.time, "time", lambda: clock[0])
    assert not queue.retry(job.job_id, "worker", "error", attempt_count=claim.attempt_count)
    queue.close()


def test_temporary_lock_during_ack_retries_without_charging_post(tmp_path, monkeypatch):
    import threading
    from spoiler_interface.spoiler_interface import LabelQueue, SpoilerWorkerInterface

    path = tmp_path / "posts.sqlite"
    queue = posts_module.PostQueue(path, busy_timeout=0.02)
    labels = LabelQueue(tmp_path / "labels.sqlite")
    queue.enqueue_and_checkpoint([make_job()], stream_id="test", sequence=1)
    lock_failed = threading.Event()
    original = queue._begin
    def track_busy(connection):
        try:
            original(connection)
        except posts_module.PostQueueBusy:
            lock_failed.set()
            raise
    monkeypatch.setattr(queue, "_begin", track_busy)
    with SpoilerWorkerInterface(queue, labels, "worker", label_value="spoiler", detector_version="test") as worker:
        item = worker.get_items()[0]
        lock = sqlite3.connect(path, isolation_level=None)
        lock.execute("BEGIN IMMEDIATE")
        try:
            worker.submit_result(item.id, True)
            assert lock_failed.wait(2)
        finally:
            lock.rollback()
            lock.close()
        worker.flush()
    assert queue.metrics()["acknowledged_total"] == 1
    assert queue.metrics()["retried_total"] == 0
    assert labels.metrics()["enqueued_total"] == 1
    queue.close()
    labels.close()


def test_persistent_ack_contention_preserves_lease_for_redelivery(tmp_path, monkeypatch):
    import threading
    import time
    from spoiler_interface.spoiler_interface import LabelQueue, SpoilerWorkerInterface

    path = tmp_path / "posts.sqlite"
    queue = posts_module.PostQueue(path, busy_timeout=0.02)
    labels = LabelQueue(tmp_path / "labels.sqlite")
    job = make_job()
    queue.enqueue_and_checkpoint([job], stream_id="test", sequence=1)
    failures = []
    twice = threading.Event()
    original = queue._begin
    def track_busy(connection):
        try:
            original(connection)
        except posts_module.PostQueueBusy:
            failures.append(1)
            if len(failures) == 2:
                twice.set()
            raise
    monkeypatch.setattr(queue, "_begin", track_busy)
    worker = SpoilerWorkerInterface(queue, labels, "worker", label_value="spoiler", detector_version="test")
    item = worker.get_items()[0]
    lock = sqlite3.connect(path, isolation_level=None)
    lock.execute("BEGIN IMMEDIATE")
    try:
        worker.submit_result(item.id, True)
        assert twice.wait(2)
    finally:
        lock.rollback()
        lock.close()
    with pytest.raises(RuntimeError, match="asynchronous result writer failed"):
        worker.close()
    assert queue.metrics()["retried_total"] == 0
    assert queue.metrics()["acknowledged_total"] == 0
    redelivery = queue.claim("other", now=time.time() + 120)
    assert [delivery.job.job_id for delivery in redelivery] == [job.job_id]
    assert labels.metrics()["enqueued_total"] == 1
    queue.close()
    labels.close()


def test_detector_stops_while_claim_is_busy(monkeypatch, tmp_path):
    import signal
    def busy(*_args, **_kwargs):
        signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)
        raise posts_module.PostQueueBusy("busy")
    monkeypatch.setattr(spoiler_detector, "process_once", busy)
    monkeypatch.setattr(spoiler_detector.time, "sleep", lambda _seconds: pytest.fail("must stop promptly"))
    config = tmp_path / "tags.json"
    config.write_text('{"tags": ["spoiler"]}', encoding="utf-8")
    assert spoiler_detector.main(["--post-database", str(tmp_path / "posts"),
                                  "--label-database", str(tmp_path / "labels"),
                                  "--config", str(config)]) == 0


def test_concurrent_synthetic_probe_drains_all_work():
    from benchmarks.concurrent_sqlite import run
    result = run(1, 20, "config/spoiler_tags.json")
    assert not result["errors"] and not result["timed_out"]
    assert result["exit_codes"] == [0, 0, 0]
    assert result["ingested"] == result["classified"] == 20
    assert result["post_available"] == result["post_leased"] == result["post_dead"] == 0
    assert result["labels_enqueued"] == result["outcomes"]["publisher_skipped"] == 2
    assert result["label_available"] == result["label_leased"] == result["label_dead"] == 0
