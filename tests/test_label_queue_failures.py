"""Failure-handling operations on the label queue used by the live publisher."""

from __future__ import annotations

from pathlib import Path

from spoiler_interface.spoiler_interface import LabelJob, LabelQueue, ShardedLabelQueue


def _job(index: int = 1) -> LabelJob:
    return LabelJob.create(
        post_uri=f"at://did:plc:test/app.bsky.feed.post/{index}",
        post_cid=f"cid-{index}",
        label_value="spoiler",
        detector_version="test-v1",
        detected_at=10.0,
    )


def _attempts(queue: LabelQueue, job_id: str) -> int:
    with queue._connect() as connection:  # pylint: disable=protected-access
        row = connection.execute(
            "SELECT attempt_count FROM label_jobs WHERE job_id = ?",
            (job_id,),
        ).fetchone()
    return int(row["attempt_count"])


def _status(queue: LabelQueue, job_id: str) -> tuple[str, str | None]:
    with queue._connect() as connection:  # pylint: disable=protected-access
        row = connection.execute(
            "SELECT status, last_error FROM label_jobs WHERE job_id = ?",
            (job_id,),
        ).fetchone()
    return str(row["status"]), row["last_error"]


def test_attempt_neutral_release_never_dead_letters(tmp_path: Path) -> None:
    queue = LabelQueue(tmp_path / "labels.sqlite3")
    job = _job()
    queue.enqueue(job, now=10.0)

    # Far more releases than any attempt budget: none of them is charged.
    for round_number in range(10):
        now = 20.0 + round_number * 10
        assert len(queue.claim("publisher", now=now)) == 1
        assert queue.retry(
            job.job_id,
            "publisher",
            "rate limited",
            delay_seconds=1.0,
            max_attempts=1,
            count_attempt=False,
            now=now,
        )
        assert _attempts(queue, job.job_id) == 0

    assert _status(queue, job.job_id) == ("pending", "rate limited")
    metrics = queue.metrics(now=200.0)
    assert metrics["dead"] == 0
    assert metrics["available"] == 1
    assert metrics["retried_total"] == 10


def test_attempt_neutral_release_respects_delay(tmp_path: Path) -> None:
    queue = LabelQueue(tmp_path / "labels.sqlite3")
    job = _job()
    queue.enqueue(job, now=10.0)
    queue.claim("publisher", now=20.0)
    queue.retry(
        job.job_id,
        "publisher",
        "rate limited",
        delay_seconds=30.0,
        count_attempt=False,
        now=20.0,
    )

    assert queue.claim("publisher", now=49.0) == []
    assert len(queue.claim("publisher", now=50.0)) == 1


def test_counted_retry_still_dead_letters_at_budget(tmp_path: Path) -> None:
    queue = LabelQueue(tmp_path / "labels.sqlite3")
    job = _job()
    queue.enqueue(job, now=10.0)

    queue.claim("publisher", now=20.0)
    queue.retry(job.job_id, "publisher", "timeout", delay_seconds=0, max_attempts=2, now=20.0)
    assert _status(queue, job.job_id)[0] == "pending"
    queue.claim("publisher", now=21.0)
    queue.retry(job.job_id, "publisher", "timeout", delay_seconds=0, max_attempts=2, now=21.0)
    assert _status(queue, job.job_id) == ("dead", "timeout")


def test_dead_letter_is_immediate_and_preserves_job(tmp_path: Path) -> None:
    queue = LabelQueue(tmp_path / "labels.sqlite3")
    job = _job()
    queue.enqueue(job, now=10.0)
    queue.claim("publisher", now=20.0)

    assert queue.dead_letter(job.job_id, "publisher", "400 InvalidRequest", now=21.0)

    assert _status(queue, job.job_id) == ("dead", "400 InvalidRequest")
    assert queue.claim("publisher", now=1_000.0) == []
    metrics = queue.metrics(now=30.0)
    assert metrics["dead"] == 1
    assert metrics["dead_lettered_total"] == 1
    assert metrics["available"] == 0
    # The dead job keeps its unique identity, so re-detection cannot create a
    # second logical job for the same post version.
    assert not queue.enqueue(job, now=40.0)


def test_failure_operations_require_the_current_lease(tmp_path: Path) -> None:
    queue = LabelQueue(tmp_path / "labels.sqlite3")
    job = _job()
    queue.enqueue(job, now=10.0)
    queue.claim("publisher-a", lease_seconds=5.0, now=20.0)
    # The lease expired and another worker now owns the job.
    queue.claim("publisher-b", now=30.0)

    assert not queue.dead_letter(job.job_id, "publisher-a", "late", now=31.0)
    assert not queue.retry(job.job_id, "publisher-a", "late", count_attempt=False, now=31.0)
    assert _status(queue, job.job_id) == ("leased", None)


def test_sharded_queue_routes_failure_operations(tmp_path: Path) -> None:
    queue = ShardedLabelQueue(
        [tmp_path / "shard-0.sqlite3", tmp_path / "shard-1.sqlite3"]
    )
    jobs = [_job(index) for index in range(1, 7)]
    for job in jobs:
        queue.enqueue(job, now=10.0)
    deliveries = queue.claim("publisher", limit=len(jobs), now=20.0)
    assert len(deliveries) == len(jobs)

    released, dead = deliveries[0].job, deliveries[1].job
    assert queue.retry(
        released.job_id, "publisher", "paused", delay_seconds=0, count_attempt=False, now=21.0
    )
    assert queue.dead_letter(dead.job_id, "publisher", "permanent", now=21.0)

    metrics = queue.metrics(now=22.0)
    assert metrics["dead"] == 1
    assert metrics["available"] == 1
    assert metrics["leased"] == len(jobs) - 2
