"""Behavioral checks for controlled publication and safe configuration."""

import pytest

import coordinator
from label_publisher.publisher import main, process_once
from spoiler_interface.spoiler_interface import (
    LabelJob, LabelQueue, ShardedLabelQueue, rectify_label_shards,
)


class RecordingClient:
    def __init__(self):
        self.jobs = []

    def publish(self, job):
        self.jobs.append(job)


def job(uri):
    return LabelJob.create(post_uri=uri, post_cid="bafyreibwzif2mcxw", label_value="spoiler", detector_version="test")


def test_controlled_publication_skips_unapproved_and_allows_replay(tmp_path):
    queue = LabelQueue(tmp_path / "labels.sqlite")
    client = RecordingClient()
    approved = job("at://did:plc:approved/app.bsky.feed.post/one")
    excluded = job("at://did:plc:other/app.bsky.feed.post/two")
    malformed = job("at://did:plc:approved/app.bsky.feed.post/one/extra")
    for item in (approved, excluded, malformed):
        assert queue.enqueue(item)
    result = process_once(queue, client, "worker", batch_size=3, author_dids=frozenset({"did:plc:approved"}))
    assert client.jobs == [approved]
    assert result["skipped"] == 2
    assert queue.metrics()["published_total"] == 1
    assert queue.metrics()["available"] == 0
    assert queue.enqueue(excluded)
    result = process_once(queue, client, "worker", author_dids=frozenset({"did:plc:other"}))
    assert result["published"] == 1
    assert client.jobs[-1] == excluded


def test_skip_rejects_expired_or_replaced_claim(tmp_path):
    queue = LabelQueue(tmp_path / "labels.sqlite")
    item = job("at://did:plc:other/app.bsky.feed.post/one")
    queue.enqueue(item, now=1)
    first = queue.claim("worker", lease_seconds=2, now=1)[0]
    second = queue.claim("worker", lease_seconds=2, now=4)[0]
    assert not queue.skip(item.job_id, "worker", claim_token=first.claim_token, now=4)
    assert queue.skip(item.job_id, "worker", claim_token=second.claim_token, now=4)


@pytest.mark.parametrize("publishers", [
    {"mode": "controlled"},
    {"mode": "controlled", "author_dids": []},
    {"mode": "controlled", "author_dids": ["example.com"]},
    {"mode": "unrestricted", "author_dids": ["did:plc:approved"]},
    {"mode": "unrestricted", "author_dids": None},
    {"mode": "unrestricted", "dry_run": True},
    {"dry_run": False},
    {"mode": "unknown"},
])
def test_invalid_modes_are_rejected(publishers):
    with pytest.raises(ValueError):
        coordinator.publishing_scope(publishers)


def test_default_is_dry_run_and_unrestricted_is_explicit():
    assert coordinator.publishing_scope({}) == ("dry-run", None)
    assert coordinator.publishing_scope({"mode": "unrestricted"}) == ("unrestricted", None)


@pytest.mark.parametrize("arguments", [
    ["--live"],
    ["--live", "--publication-scope", "controlled"],
    ["--live", "--publication-scope", "unrestricted", "--allowed-author-did", "did:plc:test"],
    ["--dry-run", "--publication-scope", "controlled", "--allowed-author-did", "did:plc:test"],
])
def test_worker_rejects_unsafe_scope_before_opening_queue(tmp_path, arguments):
    database = tmp_path / "labels.sqlite"
    with pytest.raises(SystemExit):
        main(["--database", str(database), *arguments])
    assert not database.exists()


def test_malformed_cid_never_reaches_client(tmp_path):
    queue = LabelQueue(tmp_path / "labels.sqlite")
    client = RecordingClient()
    item = LabelJob.create(post_uri="at://did:plc:approved/app.bsky.feed.post/one",
                           post_cid="not-a-cid", label_value="spoiler", detector_version="test")
    queue.enqueue(item)
    result = process_once(queue, client, "worker", author_dids=frozenset({"did:plc:approved"}))
    assert not client.jobs
    assert result["skipped"] == 1
    assert queue.metrics()["published_total"] == 0
    assert queue.recent_spoilers() == []


def test_skips_leave_no_backlog_after_resharding(tmp_path):
    database = tmp_path / "labels.sqlite"
    queue = ShardedLabelQueue(rectify_label_shards(database, 1))
    queue.enqueue(job("at://did:plc:other/app.bsky.feed.post/one"))
    assert process_once(queue, RecordingClient(), "worker", author_dids=frozenset({"did:plc:test"}))["skipped"] == 1
    queue.close()
    reshaped = ShardedLabelQueue(rectify_label_shards(database, 2))
    assert reshaped.metrics()["available"] == 0
    assert reshaped.metrics()["published_total"] == 0
    reshaped.close()
