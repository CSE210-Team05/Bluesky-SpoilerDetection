"""Filtered feed checkpoint batching preserves accepted posts and health."""
from Bluesky_interface.post_fetcher_core import post_fetcher
from Bluesky_interface.post_fetcher_interface import PostQueue


def event(seq, author):
    return {"kind": "commit", "seq": seq, "time_us": seq * 1_000_000,
            "did": author, "commit": {"operation": "create", "collection": "app.bsky.feed.post",
            "rkey": str(seq), "cid": "cid", "record": {"text": "spoiler"}}}


def test_filtered_events_batch_and_accepted_post_commits_atomically(tmp_path, monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(post_fetcher.time, "monotonic", lambda: clock[0])
    queue = PostQueue(tmp_path / "posts")
    reader = post_fetcher.PostReader(queue, "test", author_dids=["did:plc:approved"])
    reader.process_event(event(1, "did:plc:other"))
    reader.process_event(event(2, "did:plc:other"))
    assert queue.get_cursor("test") is None
    assert reader.process_event(event(3, "did:plc:approved")) == 1
    assert queue.get_cursor("test") == 3
    assert len(queue.claim("worker")) == 1
    assert queue.metrics()["stream_received_total"] == 3
    queue.close()


def test_filtered_checkpoint_flush_and_replay(tmp_path, monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(post_fetcher.time, "monotonic", lambda: clock[0])
    queue = PostQueue(tmp_path / "posts")
    reader = post_fetcher.PostReader(queue, "test", author_dids=["did:plc:approved"])
    reader.process_event(event(1, "did:plc:other"))
    clock[0] = 0.6
    reader.process_event(event(2, "did:plc:other"))
    assert queue.get_cursor("test") == 2
    assert queue.metrics()["stream_received_total"] == 2
    reader.process_event(event(3, "did:plc:other"))
    reader.flush_checkpoint()
    assert queue.get_cursor("test") == 3
    assert queue.metrics()["stream_received_total"] == 3
    queue.close()
