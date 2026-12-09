"""Behavioral tests for the opt-in live reader sample limit."""
import json
from pathlib import Path

import pytest

import coordinator
from Bluesky_interface.post_fetcher_core import post_fetcher
from Bluesky_interface.post_fetcher_interface import PostQueue


def event(seq):
    return {"kind": "commit", "seq": seq, "time_us": seq * 1000000,
            "did": "did:plc:sample", "commit": {"operation": "create",
            "collection": "app.bsky.feed.post", "rkey": str(seq), "cid": "cid",
            "record": {"text": "spoiler"}}}


def test_sample_limit_skips_excess_and_commits_accepted_with_cursor(tmp_path, monkeypatch):
    clock = [10.0]
    monkeypatch.setattr(post_fetcher.time, "monotonic", lambda: clock[0])
    queue = PostQueue(tmp_path / "posts")
    reader = post_fetcher.PostReader(queue, "test", max_posts_per_second=10)
    assert reader.process_event(event(1)) == 1
    clock[0] = 10.05
    assert reader.process_event(event(2)) == 0
    assert queue.get_cursor("test") == 1
    clock[0] = 10.11
    assert reader.process_event(event(3)) == 1
    assert queue.get_cursor("test") == 3
    assert len(queue.claim("worker", limit=10)) == 2
    assert queue.metrics()["stream_received_total"] == 3
    queue.close()


def test_sampled_events_checkpoint_without_queueing_on_clean_shutdown(tmp_path, monkeypatch):
    clock = [10.0]
    monkeypatch.setattr(post_fetcher.time, "monotonic", lambda: clock[0])
    queue = PostQueue(tmp_path / "posts")
    reader = post_fetcher.PostReader(queue, "test", max_posts_per_second=10)
    reader.process_event(event(1))
    clock[0] = 10.01
    reader.process_event(event(2))
    reader.flush_checkpoint()
    assert queue.get_cursor("test") == 2
    assert queue.metrics()["ingested_total"] == 1
    assert queue.metrics()["stream_received_total"] == 2
    queue.close()


@pytest.mark.parametrize("value", [0, -1, True, "10", float("nan"), float("inf")])
def test_invalid_sample_rate_rejected(value):
    with pytest.raises(ValueError, match="max_posts_per_second"):
        post_fetcher.PostReader(None, "test", max_posts_per_second=value)


def test_coordinator_passes_live_sample_limit_and_rejects_replay(tmp_path):
    config = json.loads(Path("config/pipeline.json").read_text())
    config["reader"]["max_posts_per_second"] = 10
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config))
    loaded = coordinator.load_config(path)
    coordinator.validate_labeling_scope(loaded)
    reader = next(x for x in coordinator.build_component_specs(loaded) if x.name == "reader")
    index = reader.command.index("--max-posts-per-second")
    assert float(reader.command[index + 1]) == 10
    with pytest.raises(ValueError, match="live"):
        coordinator.validate_labeling_scope(loaded, input_override="replay.jsonl")


def test_sampled_concurrent_workload_advances_cursor_and_drains():
    from benchmarks.concurrent_sqlite import run
    result = run(2, 40, "config/spoiler_tags.json", sample_rate=10)
    assert not result["errors"] and not result["timed_out"] and not result["stop_reason"]
    assert 0 < result["ingested"] <= 21 < result["requested"]
    assert result["cursor"] == result["requested"] * 1000000
    assert result["classified"] == result["ingested"]
    assert result["post_available"] == result["post_leased"] == 0
    assert result["outcomes"]["publisher_skipped"] == result["labels_enqueued"]


def test_unlimited_reader_keeps_existing_behavior(tmp_path, monkeypatch):
    monkeypatch.setattr(post_fetcher.time, "monotonic", lambda: 10.0)
    queue = PostQueue(tmp_path / "posts")
    reader = post_fetcher.PostReader(queue, "test")
    assert reader.process_event(event(1)) == 1
    assert reader.process_event(event(2)) == 1
    assert queue.metrics()["ingested_total"] == 2
    queue.close()


def test_failed_accepted_insert_does_not_advance_past_post(tmp_path, monkeypatch):
    clock = [10.0]
    monkeypatch.setattr(post_fetcher.time, "monotonic", lambda: clock[0])
    queue = PostQueue(tmp_path / "posts")
    reader = post_fetcher.PostReader(queue, "test", max_posts_per_second=10)
    reader.process_event(event(1))
    clock[0] = 10.01
    reader.process_event(event(2))
    clock[0] = 10.2
    original = queue._increment_metric
    def fail(*_args, **_kwargs):
        raise RuntimeError("injected before commit")
    monkeypatch.setattr(queue, "_increment_metric", fail)
    with pytest.raises(RuntimeError, match="injected"):
        reader.process_event(event(3))
    assert queue.get_cursor("test") == 1
    monkeypatch.setattr(queue, "_increment_metric", original)
    reader.flush_checkpoint()
    assert queue.get_cursor("test") == 2
    assert reader.process_event(event(3)) == 1
    assert queue.get_cursor("test") == 3
    assert queue.metrics()["ingested_total"] == 2
    queue.close()


def test_unapproved_author_does_not_consume_sampling_slot(tmp_path, monkeypatch):
    monkeypatch.setattr(post_fetcher.time, "monotonic", lambda: 10.0)
    queue = PostQueue(tmp_path / "posts")
    reader = post_fetcher.PostReader(queue, "test", author_dids=["did:plc:sample"], max_posts_per_second=10)
    other = event(1)
    other["did"] = "did:plc:other"
    assert reader.process_event(other) == 0
    assert reader.process_event(event(2)) == 1
    assert queue.metrics()["stream_received_total"] == 2
    queue.close()


def test_direct_reader_rejects_sampling_in_replay(tmp_path):
    replay = tmp_path / "replay.jsonl"
    replay.write_text(json.dumps(event(1)))
    with pytest.raises(SystemExit):
        post_fetcher.main(["--database", str(tmp_path / "posts"), "--input", str(replay),
                           "--max-posts-per-second", "10"])
