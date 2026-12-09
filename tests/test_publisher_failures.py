"""Publisher mapping of classified failures onto label-queue operations."""

from __future__ import annotations

import json
from pathlib import Path
import time
from typing import Any

import pytest

from label_publisher import ozone_client, publisher
from label_publisher.errors import (
    EXIT_LABELER_REJECTED,
    EXIT_LOGIN_RATE_LIMITED,
    PermanentPublicationError,
    PublisherHalt,
    RateLimitedPublicationError,
    TransientPublicationError,
)
from label_publisher.ozone_client import HttpResponse
from spoiler_interface.spoiler_interface import LabelJob, LabelQueue


PASSWORD = "publisher-secret-sentinel"


def _job(index: int) -> LabelJob:
    return LabelJob.create(
        post_uri=f"at://did:plc:author/app.bsky.feed.post/{index}",
        post_cid=f"cid-{index}",
        label_value="spoiler",
        detector_version="test-v1",
        detected_at=float(index),
    )


def _queue(tmp_path: Path, count: int) -> tuple[LabelQueue, list[LabelJob]]:
    queue = LabelQueue(tmp_path / "labels.sqlite3")
    jobs = [_job(index) for index in range(1, count + 1)]
    for job in jobs:
        queue.enqueue(job)
    return queue, jobs


def _row(queue: LabelQueue, job: LabelJob) -> dict[str, Any] | None:
    with queue._connect() as connection:  # pylint: disable=protected-access
        row = connection.execute(
            "SELECT status, attempt_count, available_at, last_error FROM label_jobs WHERE job_id = ?",
            (job.job_id,),
        ).fetchone()
    return None if row is None else dict(row)


class ScriptedClient:
    def __init__(self, *outcomes: Exception | None):
        self.outcomes = list(outcomes)
        self.published: list[LabelJob] = []

    def publish(self, job: LabelJob) -> None:
        self.published.append(job)
        outcome = self.outcomes.pop(0) if self.outcomes else None
        if outcome is not None:
            raise outcome


def test_rate_limit_defers_the_batch_without_spending_attempts(tmp_path: Path) -> None:
    queue, jobs = _queue(tmp_path, 3)
    client = ScriptedClient(RateLimitedPublicationError("429", retry_after_seconds=7))

    started = time.time()
    counts = publisher.process_once(queue, client, "p", batch_size=3, retry_max_seconds=300)

    assert counts["deferred"] == 3
    assert counts["failed"] == 0
    assert counts["pause_seconds"] == 7
    assert client.published == [jobs[0]], "the worker must stop sending after a 429"
    for job in jobs:
        row = _row(queue, job)
        assert row is not None
        assert row["status"] == "pending"
        assert row["attempt_count"] == 0
        assert row["available_at"] >= started + 7


def test_rate_limit_delay_is_capped_and_has_a_fallback(tmp_path: Path) -> None:
    queue, _jobs = _queue(tmp_path, 1)
    counts = publisher.process_once(
        queue,
        ScriptedClient(RateLimitedPublicationError("429", retry_after_seconds=86_400)),
        "p",
        retry_max_seconds=300,
    )
    assert counts["pause_seconds"] == 300

    queue2, _jobs2 = _queue(tmp_path / "second", 1)
    counts = publisher.process_once(
        queue2,
        ScriptedClient(RateLimitedPublicationError("429")),
        "p",
        retry_delay_seconds=5,
        retry_max_seconds=300,
    )
    assert counts["pause_seconds"] == 5


def test_transient_failure_backs_off_exponentially_and_dead_letters(tmp_path: Path) -> None:
    queue, jobs = _queue(tmp_path, 1)
    job = jobs[0]
    delays = []
    for _attempt in range(3):
        with queue._connect() as connection:  # pylint: disable=protected-access
            connection.execute("UPDATE label_jobs SET available_at = 0 WHERE job_id = ?", (job.job_id,))
        counts = publisher.process_once(
            queue,
            ScriptedClient(TransientPublicationError("503")),
            "p",
            retry_delay_seconds=5,
            retry_max_seconds=12,
            max_attempts=3,
        )
        assert counts["failed"] == 1
        delays.append(counts["pause_seconds"])

    assert delays == [5, 10, 12]
    row = _row(queue, job)
    assert row is not None and row["status"] == "dead"
    assert "503" in row["last_error"]


def test_transient_failure_defers_the_rest_of_the_batch_uncharged(tmp_path: Path) -> None:
    queue, jobs = _queue(tmp_path, 3)
    client = ScriptedClient(None, TransientPublicationError("timeout", retry_after_seconds=20))

    counts = publisher.process_once(queue, client, "p", batch_size=3, retry_max_seconds=300)

    assert counts == {
        "claimed": 3,
        "published": 1,
        "failed": 1,
        "dead_lettered": 0,
        "deferred": 1,
        "pause_seconds": 20,
    }
    assert _row(queue, jobs[0]) is None
    assert _row(queue, jobs[1])["attempt_count"] == 1  # type: ignore[index]
    assert _row(queue, jobs[2])["attempt_count"] == 0  # type: ignore[index]


def test_permanent_failure_dead_letters_and_continues(tmp_path: Path) -> None:
    queue, jobs = _queue(tmp_path, 2)
    client = ScriptedClient(PermanentPublicationError("400 SubjectHasAction"))

    counts = publisher.process_once(queue, client, "p", batch_size=2)

    assert counts["dead_lettered"] == 1
    assert counts["published"] == 1
    row = _row(queue, jobs[0])
    assert row is not None
    assert (row["status"], row["last_error"]) == ("dead", "400 SubjectHasAction")
    assert queue.metrics()["dead"] == 1


def test_halt_releases_the_batch_and_propagates(tmp_path: Path) -> None:
    queue, jobs = _queue(tmp_path, 3)
    client = ScriptedClient(None, PublisherHalt(EXIT_LABELER_REJECTED, "401 AuthRequired"))

    with pytest.raises(PublisherHalt):
        publisher.process_once(queue, client, "p", batch_size=3)

    assert _row(queue, jobs[0]) is None
    for job in jobs[1:]:
        row = _row(queue, job)
        assert row is not None
        assert (row["status"], row["attempt_count"]) == ("pending", 0)
    assert queue.metrics()["dead"] == 0


@pytest.mark.parametrize("outcome", ["success", "rate_limit", "permanent"])
def test_stale_publisher_cannot_change_reclaimed_same_worker_job(
    tmp_path: Path, outcome: str
) -> None:
    queue, jobs = _queue(tmp_path, 1)

    class ReclaimingClient:
        replacement = None

        def publish(self, _job: LabelJob) -> None:
            self.replacement = queue.claim("publisher", lease_seconds=60, now=time.time() + 2)[0]
            if outcome == "rate_limit":
                raise RateLimitedPublicationError("limited", retry_after_seconds=1)
            if outcome == "permanent":
                raise PermanentPublicationError("rejected")

    client = ReclaimingClient()
    counts = publisher.process_once(queue, client, "publisher", batch_size=1, lease_seconds=1)
    assert client.replacement is not None
    assert counts["published"] == 0
    assert counts["dead_lettered"] == 0
    assert counts["deferred"] == 0
    assert queue.metrics()["leased"] == 1
    assert queue.acknowledge(jobs[0].job_id, "publisher", claim_token=client.replacement.claim_token)


class SlowClient:
    def __init__(self, seconds: float, *, competitor: LabelQueue | None = None):
        self.seconds = seconds
        self.competitor = competitor
        self.published: list[LabelJob] = []

    def publish(self, job: LabelJob) -> None:
        time.sleep(self.seconds)
        if self.competitor is not None and self.published:
            # While this slow request was in flight, the job's lease expired
            # and a second publisher claimed it.
            self.competitor.claim("publisher-b", limit=1)
        self.published.append(job)


def test_slow_batch_outliving_its_lease_is_published_twice(tmp_path: Path) -> None:
    """The hazard that the lease guard and coordinator validation prevent."""
    queue, jobs = _queue(tmp_path, 2)
    client = SlowClient(0.6, competitor=queue)

    counts = publisher.process_once(queue, client, "p", batch_size=2, lease_seconds=1.0)

    # The second label was sent, but its expired lease now belongs to
    # publisher-b, so this worker cannot acknowledge it and publisher-b will
    # send it again (made harmless only by the service-side externalId).
    assert client.published == jobs
    assert counts["published"] == 1
    assert counts["failed"] == 1
    row = _row(queue, jobs[1])
    assert row is not None and row["status"] == "leased"
    assert row["attempt_count"] == 2


def test_lease_guard_defers_jobs_the_lease_cannot_cover(tmp_path: Path) -> None:
    queue, jobs = _queue(tmp_path, 2)
    client = SlowClient(0.6)

    counts = publisher.process_once(
        queue,
        client,
        "p",
        batch_size=2,
        lease_seconds=1.0,
        per_job_budget_seconds=0.6,
    )

    assert client.published == [jobs[0]]
    assert counts["published"] == 1
    assert counts["deferred"] == 1
    assert counts["failed"] == 0
    row = _row(queue, jobs[1])
    assert row is not None
    assert (row["status"], row["attempt_count"]) == ("pending", 0)


def test_main_requires_an_explicit_mode(tmp_path: Path) -> None:
    with pytest.raises(SystemExit):
        publisher.main(["--database", str(tmp_path / "labels.sqlite3"), "--once"])
    with pytest.raises(SystemExit):
        publisher.main(
            ["--database", str(tmp_path / "labels.sqlite3"), "--dry-run", "--live", "--once"]
        )


LIVE_ARGS = [
    "--live",
    "--publication-scope",
    "unrestricted",
    "--pds-url",
    "https://pds.example.test",
    "--labeler-did",
    "did:plc:ozonelabeler",
    "--batch-size",
    "1",
]


def test_live_main_halts_on_missing_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("SPOILER_LABELER_IDENTIFIER", raising=False)
    monkeypatch.delenv("SPOILER_LABELER_APP_PASSWORD", raising=False)

    code = publisher.main(["--database", str(tmp_path / "labels.sqlite3"), *LIVE_ARGS])

    assert code == EXIT_LABELER_REJECTED
    halt = json.loads(capsys.readouterr().err)
    assert halt["publisher_halt"] == EXIT_LABELER_REJECTED
    assert "SPOILER_LABELER_APP_PASSWORD" in halt["reason"]


def test_live_main_rejects_a_batch_that_outlives_the_lease(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("SPOILER_LABELER_IDENTIFIER", "bot.test")
    monkeypatch.setenv("SPOILER_LABELER_APP_PASSWORD", PASSWORD)

    code = publisher.main(
        [
            "--database",
            str(tmp_path / "labels.sqlite3"),
            *LIVE_ARGS[:-1],
            "2",
            "--request-timeout",
            "10",
            "--lease-seconds",
            "60",
        ]
    )

    assert code == EXIT_LABELER_REJECTED
    assert "lease" in json.loads(capsys.readouterr().err)["reason"]


class _RecordingTransport:
    def __init__(self, *responses: HttpResponse):
        self.responses = list(responses)
        self.urls: list[str] = []

    def post(self, url: str, **_kwargs: Any) -> HttpResponse:
        self.urls.append(url)
        return self.responses.pop(0)


def _install_transport(monkeypatch: pytest.MonkeyPatch, transport: _RecordingTransport) -> None:
    original = ozone_client.OzoneLabelClient

    def factory(*args: Any, **kwargs: Any) -> ozone_client.OzoneLabelClient:
        return original(*args, transport=transport, **kwargs)

    monkeypatch.setattr(ozone_client, "OzoneLabelClient", factory)
    monkeypatch.setenv("SPOILER_LABELER_IDENTIFIER", "bot.test")
    monkeypatch.setenv("SPOILER_LABELER_APP_PASSWORD", PASSWORD)


def test_live_worker_stops_after_one_rate_limited_login(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    queue, jobs = _queue(tmp_path, 3)
    transport = _RecordingTransport(
        HttpResponse(429, {"retry-after": "300"}, b'{"error":"RateLimitExceeded"}')
    )
    _install_transport(monkeypatch, transport)

    # Not --once: a looping worker would keep calling createSession.
    code = publisher.main(["--database", str(queue.database), *LIVE_ARGS])

    assert code == EXIT_LOGIN_RATE_LIMITED
    assert transport.urls == ["https://pds.example.test/xrpc/com.atproto.server.createSession"]
    assert json.loads(capsys.readouterr().err)["publisher_halt"] == EXIT_LOGIN_RATE_LIMITED
    for job in jobs:
        row = _row(queue, job)
        assert row is not None
        assert (row["status"], row["attempt_count"]) == ("pending", 0)


def test_live_worker_publishes_and_never_logs_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    queue, jobs = _queue(tmp_path, 2)
    session = json.dumps(
        {"accessJwt": "access-sentinel", "refreshJwt": "refresh-sentinel", "did": "did:plc:bot"}
    ).encode()
    echoed = json.dumps(
        {"error": "InvalidRequest", "message": f"bad {PASSWORD} access-sentinel"}
    ).encode()
    transport = _RecordingTransport(
        HttpResponse(200, {}, session),
        HttpResponse(200, {}, b"{}"),
        HttpResponse(400, {}, echoed),
        HttpResponse(401, {}, json.dumps({"error": "AuthRequired", "message": PASSWORD}).encode()),
    )
    _install_transport(monkeypatch, transport)
    queue.enqueue(_job(3))

    code = publisher.main(["--database", str(queue.database), *LIVE_ARGS])

    assert code == EXIT_LABELER_REJECTED
    output = capsys.readouterr()
    assert _row(queue, jobs[0]) is None
    dead = _row(queue, jobs[1])
    assert dead is not None and dead["status"] == "dead"
    released = _row(queue, _job(3))
    assert released is not None and (released["status"], released["attempt_count"]) == ("pending", 0)
    stored_errors = " ".join(
        str(row["last_error"]) for row in (dead, released) if row is not None
    )
    for secret in (PASSWORD, "access-sentinel", "refresh-sentinel"):
        assert secret not in output.out
        assert secret not in output.err
        assert secret not in stored_errors
