"""Coverage for runtime entry points, recovery paths, and operator errors."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import closing
from io import BytesIO
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

import coordinator
from Bluesky_interface.post_fetcher_core import post_fetcher
from Bluesky_interface.post_fetcher_interface import PostJob, PostQueue
from label_publisher import publisher
from metrics import gateway, snapshot
from spoiler_interface.rules import ScheduledRule
from spoiler_interface.spoiler_core import spoiler_detector
from spoiler_interface.spoiler_interface import (
    LabelJob,
    LabelQueue,
    PostIdentifier,
    SpoilerItem,
    SpoilerWorkerInterface,
    ShardedLabelQueue,
)
from Bluesky_interface.post_fetcher_interface import ShardedPostQueue
from process_harness import group_is_running, owned_process
import scheduled_runtime_fixture
from jetstream_smoke import verify_counts


def _event(sequence: int = 1) -> dict:
    return {
        "kind": "commit",
        "seq": sequence,
        "did": "did:plc:runtime-test",
        "commit": {
            "operation": "create",
            "collection": "app.bsky.feed.post",
            "rkey": str(sequence),
            "cid": f"cid-{sequence}",
            "record": {"text": "runtime spoiler test"},
        },
    }


def _mixed_runtime_events() -> list[dict]:
    events = [_event(sequence) for sequence in range(1, 7)]
    events[0]["commit"]["record"]["text"] = "ORBITFALL! A synthetic ending."
    events[1]["commit"]["record"]["text"] = "An ordinary observation"
    events[2]["commit"]["record"]["text"] = "(orbitfall) is announced."
    events[3]["commit"]["operation"] = "update"
    events[4]["commit"]["operation"] = "delete"
    events[5]["commit"]["collection"] = "app.bsky.feed.like"
    for event in events[3:]:
        event["commit"]["record"]["text"] = "ORBITFALL! Ignored input."
    events.append({"seq": 7, "kind": "identity", "did": "did:plc:runtime-test"})
    return events


def _runtime_queues(directory: Path) -> tuple[PostQueue, LabelQueue, Path]:
    directory.mkdir(parents=True, exist_ok=True)
    tag_config = directory / "tags.json"
    tag_config.write_text(json.dumps({
        "tags": ["orbitfall"], "label_value": "spoiler", "version": "runtime-fixture-v1",
    }), encoding="utf-8")
    return PostQueue(directory / "posts.sqlite3"), LabelQueue(directory / "labels.sqlite3"), tag_config


def _classify_runtime_posts(posts: PostQueue, labels: LabelQueue, tag_config: Path) -> dict:
    decisions: dict[tuple[str, str], bool] = {}

    class RecordingWorker(SpoilerWorkerInterface):
        def submit_result(self, identifier: PostIdentifier, is_spoiler: bool) -> None:
            decisions[(identifier.post_uri, identifier.post_cid)] = is_spoiler
            super().submit_result(identifier, is_spoiler)

    detector = spoiler_detector.load_detector(tag_config)
    with RecordingWorker(
        posts, labels, "runtime-classifier",
        label_value=detector.label_value, detector_version=detector.version,
    ) as worker:
        counts = spoiler_detector.process_once(worker, detector, batch_size=100)
        persisted = worker.flush()
    return {
        "decisions": decisions, "counts": counts, "persisted": persisted,
        "posts": posts.metrics(), "labels": labels.metrics(),
        "label_jobs": [delivery.job for delivery in labels.claim("runtime-observer", limit=100)],
    }


def _assert_mixed_runtime_result(result: dict) -> None:
    assert result["counts"] == {"claimed": 3, "positive": 2, "negative": 1, "failed": 0}
    assert result["persisted"] == {"positive": 2, "negative": 1, "failed": 0}
    assert result["decisions"] == {
        ("at://did:plc:runtime-test/app.bsky.feed.post/1", "cid-1"): True,
        ("at://did:plc:runtime-test/app.bsky.feed.post/2", "cid-2"): False,
        ("at://did:plc:runtime-test/app.bsky.feed.post/3", "cid-3"): True,
    }
    assert result["posts"]["ingested_total"] == result["posts"]["acknowledged_total"] == 3
    assert result["posts"]["available"] == result["posts"]["dead"] == 0
    assert result["labels"]["enqueued_total"] == 2
    assert result["labels"]["dead"] == 0
    jobs = result["label_jobs"]
    assert len(jobs) == 2
    assert {(job.post_uri, job.post_cid, job.label_value) for job in jobs} == {
        ("at://did:plc:runtime-test/app.bsky.feed.post/1", "cid-1", "spoiler"),
        ("at://did:plc:runtime-test/app.bsky.feed.post/3", "cid-3", "spoiler"),
    }
    assert all(job.detector_version == "runtime-fixture-v1" for job in jobs)
    assert all(job.pipeline_started_at == 1000.0 for job in jobs)


def test_mixed_replay_automatically_classifies_configured_text(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("time.time", lambda: 1000.0)
    posts, labels, tag_config = _runtime_queues(tmp_path)
    replay = tmp_path / "events.jsonl"
    replay.write_text("\n".join(json.dumps(event) for event in _mixed_runtime_events()), encoding="utf-8")
    with replay.open(encoding="utf-8") as source:
        assert post_fetcher.PostReader(posts, "runtime-mixed").run(
            post_fetcher.json_line_events(source)
        ) == 3
    assert posts.get_cursor("runtime-mixed") == 7
    _assert_mixed_runtime_result(_classify_runtime_posts(posts, labels, tag_config))


@pytest.mark.parametrize(
    ("event", "error"),
    [
        ({}, "cursor"),
        ({"seq": 1, "kind": "commit", "commit": {"operation": "create", "collection": "app.bsky.feed.post"}}, "did"),
        ({"seq": 1, "kind": "commit", "did": "did:test", "commit": {"operation": "create", "collection": "app.bsky.feed.post", "rkey": "a", "cid": "c", "record": {}}}, "record text"),
    ],
)
def test_jetstream_parser_rejects_malformed_creates(event: dict, error: str) -> None:
    with pytest.raises(ValueError, match=error):
        post_fetcher.parse_jetstream_event(event, "runtime")


@pytest.mark.parametrize(
    "event",
    [
        {"seq": 1, "kind": "identity"},
        {"seq": 1, "kind": "commit", "commit": None},
        {"seq": 1, "kind": "commit", "commit": {"operation": "update"}},
    ],
)
def test_jetstream_parser_ignores_non_create_events(event: dict) -> None:
    assert post_fetcher.parse_jetstream_event(event, "runtime") == (1, [])


def test_jetstream_parser_supports_time_cursor_and_action_alias() -> None:
    event = _event()
    event.pop("seq")
    event["time_us"] = 42
    event["commit"]["action"] = event["commit"].pop("operation")
    sequence, jobs = post_fetcher.parse_jetstream_event(event, "runtime")
    assert sequence == 42
    assert jobs[0].post_uri.endswith("/1")


def test_json_line_reader_reports_line_specific_errors() -> None:
    assert list(post_fetcher.json_line_events(["\n", json.dumps(_event())])) == [
        _event()
    ]
    with pytest.raises(ValueError, match="line 2"):
        list(post_fetcher.json_line_events(["\n", "not-json"]))
    with pytest.raises(ValueError, match="not an object"):
        list(post_fetcher.json_line_events(["[]"]))


def test_reader_run_accumulates_accepted_posts(tmp_path: Path) -> None:
    queue = PostQueue(tmp_path / "posts.sqlite3")
    reader = post_fetcher.PostReader(queue, "runtime")
    assert reader.run([_event(1), {"seq": 2, "kind": "identity"}]) == 1
    assert queue.get_cursor("runtime") == 2


def test_reader_author_allowlist_drops_other_authors_but_checkpoints(tmp_path: Path) -> None:
    queue = PostQueue(tmp_path / "posts.sqlite3")
    reader = post_fetcher.PostReader(
        queue, "runtime", author_dids=[" did:plc:controlled ", "did:web:tester.example"],
    )
    allowed = _event(1)
    allowed["did"] = "did:plc:controlled"
    stranger = _event(2)
    stranger["did"] = "did:plc:stranger"

    assert reader.run([allowed, stranger]) == 1
    assert queue.get_cursor("runtime") == 2, "dropped events still advance the cursor"
    claimed = queue.claim("observer", limit=10)
    assert [delivery.job.post_uri for delivery in claimed] == [
        "at://did:plc:controlled/app.bsky.feed.post/1"
    ]
    assert queue.metrics()["ingested_total"] == 1


@pytest.mark.parametrize(
    ("raw", "error"),
    [
        ([], "must not be empty"),
        ("did:plc:controlled", "array"),
        ({"did": "did:plc:controlled"}, "array"),
        (["did:key:z6Mk"], "invalid"),
        (["did:plc:controlled", 7], "invalid"),
    ],
)
def test_author_allowlist_rejects_ambiguous_values(raw: object, error: str) -> None:
    with pytest.raises(ValueError, match=error):
        post_fetcher.normalize_author_dids(raw)


def test_author_allowlist_defaults_to_every_author() -> None:
    assert post_fetcher.normalize_author_dids(None) is None
    assert post_fetcher.normalize_author_dids(("did:plc:a",)) == frozenset({"did:plc:a"})


def test_post_fetcher_main_applies_and_validates_author_dids(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    replay = tmp_path / "events.jsonl"
    replay.write_text(json.dumps(_event()) + "\n", encoding="utf-8")
    database = tmp_path / "posts.sqlite3"

    assert post_fetcher.main([
        "--database", str(database), "--input", str(replay),
        "--author-did", "did:plc:someone-else",
    ]) == 0
    assert json.loads(capsys.readouterr().out) == {"accepted_posts": 0, "cursor": 1}
    with pytest.raises(SystemExit):
        post_fetcher.main(["--database", str(database), "--author-did", "not-a-did"])
    assert "invalid did" in capsys.readouterr().err


def test_jetstream_url_and_receive_validate_inputs() -> None:
    with pytest.raises(ValueError, match="ws"):
        post_fetcher.build_jetstream_url("https://example.test/subscribe")
    with pytest.raises(ValueError, match="positive"):
        asyncio.run(post_fetcher.receive_jetstream_message(SimpleNamespace(), 0))


class _ControlledSocket:
    def __init__(self, messages: list[str | bytes]):
        self.messages = list(messages)

    async def recv(self) -> str | bytes:
        return self.messages.pop(0)


class _ControlledConnection:
    def __init__(self, socket: _ControlledSocket | None = None, error: Exception | None = None):
        self.socket = socket
        self.error = error

    async def __aenter__(self) -> _ControlledSocket:
        if self.error is not None:
            raise self.error
        assert self.socket is not None
        return self.socket

    async def __aexit__(self, *_args: object) -> None:
        return None


def test_live_reader_rotates_endpoints_and_records_invalid_messages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("time.time", lambda: 1000.0)
    posts, labels, tag_config = _runtime_queues(tmp_path)
    messages: list[str | bytes] = [json.dumps(event).encode() for event in _mixed_runtime_events()]
    messages.append("[]")

    attempts = 0
    connection_states: list[bool] = []

    class ObservedSocket(_ControlledSocket):
        async def recv(self) -> str | bytes:
            connection_states.append(bool(posts.metrics()["stream_connected"]))
            return await super().recv()

    def connect(_url: str, **_kwargs: object) -> _ControlledConnection:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return _ControlledConnection(error=OSError("first endpoint unavailable"))
        return _ControlledConnection(socket=ObservedSocket(messages))

    async def no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr("websockets.asyncio.client.connect", connect)
    monkeypatch.setattr(post_fetcher.asyncio, "sleep", no_sleep)
    result = asyncio.run(
        post_fetcher.run_live_reader(
            post_fetcher.PostReader(posts, "runtime-mixed"),
            ["wss://one.test/subscribe", "wss://two.test/subscribe"],
            max_events=len(messages),
            initial_backoff=0.01,
        )
    )

    assert result == {"received": 8, "accepted": 3, "invalid": 1}
    assert posts.metrics()["stream_invalid_total"] == 1
    assert posts.metrics()["stream_connected"] is False
    assert posts.get_cursor("runtime-mixed") == 7
    assert attempts == 2
    assert connection_states == [True] * 8
    _assert_mixed_runtime_result(_classify_runtime_posts(posts, labels, tag_config))


def test_live_reader_rejects_empty_endpoint_list() -> None:
    reader = post_fetcher.PostReader(SimpleNamespace(), "runtime")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="at least one"):
        asyncio.run(post_fetcher.run_live_reader(reader, []))


def test_post_fetcher_main_supports_replay_and_live_modes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    replay = tmp_path / "events.jsonl"
    replay.write_text(json.dumps(_event()) + "\n", encoding="utf-8")
    database = tmp_path / "posts.sqlite3"

    assert post_fetcher.main(
        ["--database", str(database), "--input", str(replay), "--stream-id", "replay"]
    ) == 0
    assert json.loads(capsys.readouterr().out)["accepted_posts"] == 1

    async def fake_live(*_args: object, **_kwargs: object) -> dict[str, int]:
        return {"received": 0, "accepted": 0, "invalid": 0}

    monkeypatch.setattr(post_fetcher, "run_live_reader", fake_live)
    assert post_fetcher.main(
        ["--database", str(tmp_path / "live.sqlite3"), "--endpoint", "wss://x.test"]
    ) == 0
    assert json.loads(capsys.readouterr().out)["received"] == 0


def test_replay_and_websocket_produce_identical_classifications_and_labels(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("time.time", lambda: 1000.0)
    events = _mixed_runtime_events()
    replay_posts, replay_labels, replay_tags = _runtime_queues(tmp_path / "replay")
    assert post_fetcher.PostReader(replay_posts, "runtime-mixed").run(
        post_fetcher.json_line_events(json.dumps(event) for event in events)
    ) == 3
    replay_result = _classify_runtime_posts(replay_posts, replay_labels, replay_tags)

    live_posts, live_labels, live_tags = _runtime_queues(tmp_path / "websocket")
    socket = _ControlledSocket([json.dumps(event).encode() for event in events])
    monkeypatch.setattr(
        "websockets.asyncio.client.connect",
        lambda _url, **_kwargs: _ControlledConnection(socket),
    )
    assert asyncio.run(post_fetcher.run_live_reader(
        post_fetcher.PostReader(live_posts, "runtime-mixed"),
        ["wss://controlled.test/subscribe"], max_events=len(events),
    )) == {"received": 7, "accepted": 3, "invalid": 0}
    live_result = _classify_runtime_posts(live_posts, live_labels, live_tags)

    for result in (replay_result, live_result):
        _assert_mixed_runtime_result(result)
    for field in ("decisions", "counts", "persisted"):
        assert replay_result[field] == live_result[field]
    assert replay_result["posts"]["acknowledged_total"] == live_result["posts"]["acknowledged_total"] == 3
    assert {
        (job.job_id, job.post_uri, job.post_cid, job.label_value)
        for job in replay_result["label_jobs"]
    } == {
        (job.job_id, job.post_uri, job.post_cid, job.label_value)
        for job in live_result["label_jobs"]
    }


def _pipeline_config(tmp_path: Path) -> dict:
    return {
        "databases": {
            "posts": str(tmp_path / "posts.sqlite3"),
            "labels": str(tmp_path / "labels.sqlite3"),
            "post_shards": 1,
            "label_shards": 1,
        },
        "reader": {"enabled": False},
        "detectors": {"workers": 0},
        "publishers": {"workers": 0},
        "metrics": {"enabled": False},
        "supervision": {"poll_seconds": 0, "restart_delay_seconds": 0},
    }


def test_coordinator_detector_command_uses_custom_rules(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    posts, labels, tags = _runtime_queues(tmp_path)
    try:
        default = spoiler_detector.load_detector(coordinator.PROJECT_ROOT / "config/spoiler_tags.json")
        assert not default.detect("ORBITFALL!").is_spoiler
        assert post_fetcher.PostReader(posts, "custom-rules").run(_mixed_runtime_events()) == 3
        config = _pipeline_config(tmp_path)
        config["detectors"].update(workers=1, tag_config=str(tags))
        path = tmp_path / "pipeline.json"
        path.write_text(json.dumps(config), encoding="utf-8")
        specs = coordinator.build_component_specs(
            coordinator.load_config(path),
            post_database_paths=[tmp_path / "posts.sqlite3"],
            label_database_paths=[tmp_path / "labels.sqlite3"],
        )
        assert len(specs) == 1
        command = specs[0].command
        assert command[command.index("--config") + 1] == str(tags)
        assert spoiler_detector.main([*command[3:], "--once"]) == 0
        assert json.loads(capsys.readouterr().out) == {
            "claimed": 3, "positive": 2, "negative": 1, "failed": 0,
        }
        assert posts.metrics()["acknowledged_total"] == 3
        jobs = [delivery.job for delivery in labels.claim("custom-observer", limit=10)]
        assert {(job.post_cid, job.label_value, job.detector_version) for job in jobs} == {
            ("cid-1", "spoiler", "runtime-fixture-v1"),
            ("cid-3", "spoiler", "runtime-fixture-v1"),
        }
    finally:
        posts.close()
        labels.close()


def _bounded_pipeline_config(directory: Path, tags: Path) -> Path:
    config = _pipeline_config(directory)
    config["databases"].update(post_shards=2, label_shards=2)
    config["reader"].update(enabled=True, stream_id="runtime-bounded")
    config["detectors"].update(workers=2, tag_config=str(tags), poll_seconds=0.01)
    config["publishers"].update(workers=2, dry_run=True, poll_seconds=0.01)
    config["metrics"].update(open_browser=False)
    config["supervision"].update(
        poll_seconds=0.01, max_restarts=0, shutdown_timeout_seconds=3,
        status_file=str(directory / "supervisor-status.json"),
    )
    path = directory / "pipeline.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    coordinator.load_config(path)
    return path


def test_bounded_fixture_keeps_supervision_state_in_temporary_directory(tmp_path: Path) -> None:
    tags = tmp_path / "tags.json"
    tags.write_text(json.dumps({"tags": ["orbitfall"]}), encoding="utf-8")
    path = _bounded_pipeline_config(tmp_path, tags)
    assert coordinator.status_file_path(coordinator.load_config(path)).parent == tmp_path


@pytest.mark.skipif(os.name != "posix", reason="bounded harness owns POSIX process groups")
def test_bounded_coordinator_replay_completes_unique_posts(tmp_path: Path) -> None:
    tags = tmp_path / "tags.json"
    tags.write_text(json.dumps({
        "tags": ["orbitfall"], "label_value": "spoiler", "version": "runtime-fixture-v1",
    }), encoding="utf-8")
    config = _bounded_pipeline_config(tmp_path, tags)
    replay = tmp_path / "events.jsonl"
    events = _mixed_runtime_events()
    replay.write_text("\n".join(json.dumps(event) for event in [events[0], *events]), encoding="utf-8")
    output = tmp_path / "coordinator.log"
    with owned_process(
        [sys.executable, "coordinator.py", "--config", str(config), "--input", str(replay)],
        cwd=coordinator.PROJECT_ROOT, output=output,
    ) as process:
        assert process.wait(timeout=30) == 0, output.read_text(encoding="utf-8")
        log = output.read_text(encoding="utf-8")
        assert "reader exited with status 0" in log
        assert "reader finished and queues are drained" in log
        assert "Traceback" not in log and "exceeded restart limit" not in log
        publications = [json.loads(line) for line in log.splitlines() if line.startswith("{")]
        identities = {
            (item["post_uri"], item["post_cid"], item["label"])
            for item in publications if "dry_run_published" in item
        }
        assert identities == {
            ("at://did:plc:runtime-test/app.bsky.feed.post/1", "cid-1", "spoiler"),
            ("at://did:plc:runtime-test/app.bsky.feed.post/3", "cid-3", "spoiler"),
        }
    assert not group_is_running(process.pid)
    settings = coordinator.load_config(config)["databases"]
    posts = ShardedPostQueue(coordinator.configured_post_shard_paths(settings["posts"], 2), migrate=False)
    labels = ShardedLabelQueue(coordinator.configured_label_shard_paths(settings["labels"], 2), migrate=False)
    try:
        post_metrics, label_metrics = posts.metrics(), labels.metrics()
        assert post_metrics["ingested_total"] == post_metrics["acknowledged_total"] == 3
        assert label_metrics["enqueued_total"] == label_metrics["published_total"] == 2
        for metrics in (post_metrics, label_metrics):
            assert metrics["available"] == metrics["leased"] == metrics["dead"] == 0
    finally:
        posts.close()
        labels.close()


@pytest.mark.parametrize("hold", [True, False])
def test_scheduled_fixture_preserves_component_arguments(tmp_path: Path, hold: bool) -> None:
    original = (sys.executable, "-m", "spoiler_interface.spoiler_core.spoiler_detector",
                "--config", str(tmp_path / "tags.json"), "--post-database", str(tmp_path / "posts.sqlite3"))
    wrapped = scheduled_runtime_fixture.fixture_command(
        original, clock_file=tmp_path / "clock.txt", probe_file=tmp_path / "probe.json", hold=hold,
    )
    assert wrapped[0] == original[0]
    assert wrapped[wrapped.index("--module") + 1] == original[2]
    assert wrapped[wrapped.index("--") + 1:] == original[3:]
    assert ("--hold" in wrapped) is hold


def test_scheduled_fixture_rejects_unknown_commands(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="known Python module"):
        scheduled_runtime_fixture.fixture_command(
            (sys.executable, "-c", "pass"), clock_file=tmp_path / "clock.txt", probe_file=tmp_path / "probe.json", hold=False,
        )


@pytest.mark.parametrize(("evaluation_time", "expected"), [(15.0, True), (25.0, False)])
def test_scheduled_fixture_observes_real_classification_without_replacing_it(
    tmp_path: Path, evaluation_time: float, expected: bool,
) -> None:
    class LocalDetector(spoiler_detector.KeywordSpoilerDetector):
        pass

    clock, probe = tmp_path / "clock.txt", tmp_path / "probe.json"
    clock.write_text("100", encoding="utf-8")
    scheduled_runtime_fixture.record_detection(
        SimpleNamespace(KeywordSpoilerDetector=LocalDetector), clock_file=clock, probe_file=probe, hold=False,
    )
    detector = LocalDetector([], scheduled_rules=[ScheduledRule(("orbitfall",), 10, 20)])
    assert detector.detect("held orbitfall", evaluation_time=evaluation_time).is_spoiler is expected
    observed = json.loads(probe.read_text(encoding="utf-8"))
    assert observed["evaluation_time"] == evaluation_time and observed["processing_time"] == 100.0
    assert observed["state"] == "classified" and observed["decision"] is expected
    assert not detector.detect("ordinary", evaluation_time=15).is_spoiler
    assert json.loads(probe.read_text(encoding="utf-8")) == observed


@pytest.mark.skipif(os.name != "posix", reason="bounded harness owns POSIX process groups")
def test_bounded_scheduled_coordinator_restart_keeps_unfinished_intake_context(tmp_path: Path) -> None:
    tags = tmp_path / "tags.json"
    tags.write_text(json.dumps({
        "tags": [], "label_value": "spoiler", "version": "scheduled-restart-v1",
        "scheduled_rules": [{"tags": ["orbitfall"], "starts_at": "1970-01-01T00:00:10Z",
                             "ends_at": "1970-01-01T00:00:20Z"}],
    }), encoding="utf-8")
    saved_rules = tags.read_bytes()
    config = _pipeline_config(tmp_path)
    config["reader"].update(enabled=True, stream_id="scheduled-restart")
    config["detectors"].update(workers=2, batch_size=1, poll_seconds=0.01, tag_config=str(tags))
    config["publishers"].update(workers=1, dry_run=True, poll_seconds=0.01)
    config["supervision"].update(poll_seconds=0.01, max_restarts=0, shutdown_timeout_seconds=1,
                                 status_file=str(tmp_path / "status.json"))
    config_path, replay = tmp_path / "pipeline.json", tmp_path / "empty.jsonl"
    config_path.write_text(json.dumps(config), encoding="utf-8")
    replay.write_text("", encoding="utf-8")
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts:
        seeded = []
        for sequence, received_at, text in ((1, 9.0, "before orbitfall"), (2, 15.0, "held orbitfall")):
            job = PostJob.create(
                stream_id="scheduled-restart", sequence=sequence, operation_index=0,
                post_uri=f"at://did:plc:fixture/app.bsky.feed.post/{sequence}", post_cid=f"cid-{sequence}",
                author_did="did:plc:fixture", text=text, received_at=received_at,
            )
            assert posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=sequence, now=received_at) == 1
            seeded.append(job)

    def state(now: float) -> tuple[dict, dict]:
        post_paths = coordinator.configured_post_shard_paths(tmp_path / "posts.sqlite3", 1)
        label_paths = coordinator.configured_label_shard_paths(tmp_path / "labels.sqlite3", 1)
        with closing(ShardedPostQueue(post_paths, migrate=False)) as posts, closing(ShardedLabelQueue(label_paths, migrate=False)) as labels:
            return posts.metrics(now=now), labels.metrics(now=now)

    clock, first_probe, second_probe = tmp_path / "clock.txt", tmp_path / "first.json", tmp_path / "second.json"
    clock.write_text("15", encoding="utf-8")
    launcher = str(Path(scheduled_runtime_fixture.__file__).resolve())
    production_args = ("--config", str(config_path), "--input", str(replay))
    with owned_process(
        [sys.executable, launcher, "--clock-file", str(clock), "--probe-file", str(first_probe),
         "--hold", "--", *production_args], cwd=coordinator.PROJECT_ROOT, output=tmp_path / "first.log",
    ) as first:
        deadline = coordinator.time.monotonic() + 15
        while True:
            assert first.poll() is None, (tmp_path / "first.log").read_text(encoding="utf-8")
            if first_probe.exists():
                post_metrics, label_metrics = state(15)
                if post_metrics["acknowledged_total"] == 1 and post_metrics["leased"] == 1:
                    assert label_metrics["enqueued_total"] == 0
                    break
            assert coordinator.time.monotonic() < deadline, "scheduled worker did not reach the held item"
            coordinator.time.sleep(0.02)
        observed = json.loads(first_probe.read_text(encoding="utf-8"))
        assert observed["state"] == "claimed" and observed["evaluation_time"] == 15.0
        first.send_signal(signal.SIGTERM)
        assert first.wait(timeout=10) == 0
    assert not group_is_running(first.pid)
    post_metrics, label_metrics = state(15)
    assert post_metrics["acknowledged_total"] == 1 and post_metrics["leased"] == 1
    assert post_metrics["available"] == post_metrics["dead"] == 0
    assert label_metrics["enqueued_total"] == 0
    # Cross the schedule end and the stopped worker's lease expiry deterministically.
    clock.write_text("100", encoding="utf-8")
    post_metrics, _ = state(100)
    assert post_metrics["available"] == 1 and post_metrics["leased"] == 0
    with owned_process(
        [sys.executable, launcher, "--clock-file", str(clock), "--probe-file", str(second_probe),
         "--", *production_args], cwd=coordinator.PROJECT_ROOT, output=tmp_path / "second.log",
    ) as second:
        assert second.wait(timeout=20) == 0, (tmp_path / "second.log").read_text(encoding="utf-8")
    assert not group_is_running(second.pid)
    observed = json.loads(second_probe.read_text(encoding="utf-8"))
    assert observed["state"] == "classified" and observed["decision"] is True
    assert observed["evaluation_time"] == 15.0 and observed["processing_time"] == 100.0
    assert tags.read_bytes() == saved_rules
    post_metrics, label_metrics = state(100)
    assert post_metrics["ingested_total"] == post_metrics["acknowledged_total"] == 2
    assert label_metrics["enqueued_total"] == label_metrics["published_total"] == 1
    for metrics in (post_metrics, label_metrics):
        assert metrics["available"] == metrics["leased"] == metrics["dead"] == 0
    with closing(ShardedLabelQueue(coordinator.configured_label_shard_paths(tmp_path / "labels.sqlite3", 1), migrate=False)) as labels:
        expected = LabelJob.create(post_uri=seeded[1].post_uri, post_cid=seeded[1].post_cid,
                                   label_value="spoiler", detector_version="scheduled-restart-v1",
                                   pipeline_started_at=15, text=seeded[1].text)
        assert not labels.enqueue(expected)
        history = labels.recent_spoilers()
        assert len(history) == 1 and history[0]["text"] == seeded[1].text


@pytest.mark.skipif(os.name != "posix", reason="bounded harness owns POSIX process groups")
def test_owned_process_cleans_descendants_on_assertion_failure(tmp_path: Path) -> None:
    child_pid = tmp_path / "child.pid"
    command = [sys.executable, "-c", (
        "import subprocess,sys,time; "
        "child=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)']); "
        "open(sys.argv[1],'w',encoding='utf-8').write(str(child.pid)); time.sleep(60)"
    ), str(child_pid)]
    with pytest.raises(AssertionError, match="forced assertion"):
        with owned_process(command, cwd=tmp_path, output=tmp_path / "cleanup.log") as process:
            deadline = coordinator.time.monotonic() + 5
            while not child_pid.exists() and coordinator.time.monotonic() < deadline:
                coordinator.time.sleep(0.01)
            assert child_pid.exists()
            assert group_is_running(process.pid)
            raise AssertionError("forced assertion")
    assert process.poll() is not None
    assert not group_is_running(process.pid)


@pytest.mark.parametrize("failure", [None, "no-intake", "unacknowledged", "dead", "unpublished", "backlog"])
def test_live_smoke_requires_intake_completion_and_no_dead_jobs(failure: str | None) -> None:
    reader = {"received": 100, "accepted": 3}
    posts = {"ingested_total": 3, "acknowledged_total": 3, "dead": 0, "available": 0, "leased": 0}
    labels = {"enqueued_total": 2, "published_total": 2, "dead": 0, "available": 0, "leased": 0}
    if failure == "no-intake":
        reader["accepted"] = posts["ingested_total"] = posts["acknowledged_total"] = 0
    elif failure == "unacknowledged":
        posts["acknowledged_total"] = 2
    elif failure == "dead":
        labels["dead"] = 1
    elif failure == "unpublished":
        labels["published_total"] = 1
    elif failure == "backlog":
        posts["leased"] = 1
    assert verify_counts(reader, posts, labels) is (failure is None)


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda config: config.clear(), "missing"),
        (lambda config: config["detectors"].update(workers=-1), "workers"),
        (lambda config: config["databases"].update(post_shards=0), "post_shards"),
        (lambda config: config["databases"].update(label_shards=0), "label_shards"),
        (lambda config: config["detectors"].update(workers=1) or config["databases"].update(post_shards=2), "detector"),
        (lambda config: config["publishers"].update(workers=1) or config["databases"].update(label_shards=2), "publisher"),
    ],
)
def test_config_validation_rejects_invalid_capacity(
    tmp_path: Path, mutate, message: str
) -> None:
    config = _pipeline_config(tmp_path)
    mutate(config)
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    with pytest.raises(ValueError, match=message):
        coordinator.load_config(path)


def test_config_validation_requires_json_object(tmp_path: Path) -> None:
    path = tmp_path / "pipeline.json"
    path.write_text("[]", encoding="utf-8")
    with pytest.raises(ValueError, match="JSON object"):
        coordinator.load_config(path)


@pytest.mark.parametrize("dry_run", [True, False])
@pytest.mark.parametrize("relative_path", [True, False])
def test_invalid_schedules_stop_coordinator_before_queues_or_children(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    dry_run: bool, relative_path: bool,
) -> None:
    monkeypatch.setattr(coordinator, "PROJECT_ROOT", tmp_path)
    tags = tmp_path / "tags.json"
    tags.write_text(json.dumps({
        "tags": ["spoiler"],
        "scheduled_rules": [{
            "tags": ["finale"], "starts_at": "1970-01-01T00:00:00",
            "ends_at": "1970-01-01T00:00:01Z",
        }],
    }), encoding="utf-8")
    config = _pipeline_config(tmp_path)
    config["detectors"].update(workers=1, tag_config="tags.json" if relative_path else str(tags))
    config["publishers"].update(workers=1, dry_run=dry_run, live={
        "pds_url": "https://pds.example.test", "labeler_did": "did:plc:ozonelabeler",
    })
    settings = tmp_path / "settings"
    settings.mkdir()
    path = settings / "pipeline.json"
    path.write_text(json.dumps(config), encoding="utf-8")

    def forbidden(*_args: object, **_kwargs: object) -> None:
        pytest.fail("invalid schedules reached queue rectification or child startup")

    monkeypatch.setattr(coordinator, "rectify_post_shards", forbidden)
    monkeypatch.setattr(coordinator, "rectify_label_shards", forbidden)
    monkeypatch.setattr(coordinator.Coordinator, "__init__", forbidden)
    with pytest.raises(ValueError, match=r"scheduled_rules\[0\]\.starts_at"):
        coordinator.load_config(path)
    assert coordinator.main(["--config", str(path)]) == 2
    assert "scheduled_rules[0].starts_at" in capsys.readouterr().err
    assert not (tmp_path / "posts.sqlite3").exists()
    assert not (tmp_path / "labels.sqlite3").exists()


def test_missing_default_tag_file_stops_coordinator_before_rectification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(coordinator, "PROJECT_ROOT", tmp_path)
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps(_pipeline_config(tmp_path)), encoding="utf-8")

    def forbidden(*_args: object, **_kwargs: object) -> None:
        pytest.fail("missing default tag file reached queue rectification")

    monkeypatch.setattr(coordinator, "rectify_post_shards", forbidden)
    assert coordinator.main(["--config", str(path)]) == 2
    assert "spoiler_tags.json" in capsys.readouterr().err


def test_saved_schedules_validate_in_coordinator_and_worker_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(coordinator, "PROJECT_ROOT", tmp_path)
    tags = tmp_path / "tags.json"
    tags.write_text(json.dumps({
        "tags": [" spoiler "], "label_value": "cw", "version": "scheduled-config-v1",
        "scheduled_rules": [{
            "tags": ["finale"], "starts_at": "1970-01-01T00:00:00Z",
            "ends_at": "1970-01-01T00:00:01Z",
        }],
    }), encoding="utf-8")
    config = _pipeline_config(tmp_path)
    config["detectors"].update(tag_config="tags.json")
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    assert coordinator.load_config(path) == config
    detector = spoiler_detector.load_detector(tags)
    assert (detector.tags, detector.label_value, detector.version) == (
        ("spoiler",), "cw", "scheduled-config-v1",
    )
    monkeypatch.setattr(coordinator.time, "time", lambda: 100.0)
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts:
        for sequence, received_at in ((1, 0.0), (2, 1.0)):
            job = PostJob.create(
                stream_id="saved-cli", sequence=sequence, operation_index=0,
                post_uri=f"at://did:plc:fixture/app.bsky.feed.post/{sequence}", post_cid=f"cid-{sequence}",
                author_did="did:plc:fixture", text="FINALE!", received_at=received_at,
            )
            assert posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=sequence, now=received_at) == 1
    assert spoiler_detector.main([
        "--config", str(tags), "--post-database", str(tmp_path / "posts.sqlite3"),
        "--label-database", str(tmp_path / "labels.sqlite3"), "--once",
    ]) == 0
    assert json.loads(capsys.readouterr().out) == {"claimed": 2, "positive": 1, "negative": 1, "failed": 0}
    with closing(PostQueue(tmp_path / "posts.sqlite3", migrate=False)) as posts, closing(LabelQueue(tmp_path / "labels.sqlite3", migrate=False)) as labels:
        assert posts.metrics()["acknowledged_total"] == 2
        delivered = labels.claim("observer", limit=10)
        assert len(delivered) == labels.metrics()["enqueued_total"] == 1
        assert delivered[0].job.post_cid == "cid-1" and delivered[0].job.pipeline_started_at == 0.0
        assert delivered[0].job.label_value == "cw" and delivered[0].job.detector_version == "scheduled-config-v1"


def test_worker_rejects_schedules_before_creating_queues(tmp_path: Path) -> None:
    tags = tmp_path / "tags.json"
    tags.write_text(json.dumps({"tags": [], "scheduled_rules": [{"tags": ["finale"]}]}),
                    encoding="utf-8")
    with pytest.raises(ValueError, match=r"scheduled_rules\[0\]\.ends_at is required"):
        spoiler_detector.main([
            "--config", str(tags), "--post-database", str(tmp_path / "posts.sqlite3"),
            "--label-database", str(tmp_path / "labels.sqlite3"), "--once",
        ])
    assert not (tmp_path / "posts.sqlite3").exists()
    assert not (tmp_path / "labels.sqlite3").exists()


def test_component_specs_cover_disabled_and_legacy_endpoint_branches(tmp_path: Path) -> None:
    config = _pipeline_config(tmp_path)
    config["detectors"]["workers"] = 1
    config["publishers"]["workers"] = 1
    config["publishers"].pop("dry_run", None)
    config["publishers"]["mode"] = "controlled"
    config["publishers"]["author_dids"] = ["did:plc:tester"]
    config["publishers"]["live"] = {
        "pds_url": "https://pds.example.test",
        "labeler_did": "did:plc:ozonelabeler",
    }
    # Live publishing from a live stream requires a labeling scope.
    scope = {"author_dids": ["did:plc:tester"]}
    config["reader"] = {"enabled": True, "endpoint": "wss://legacy.test", **scope}
    specs = coordinator.build_component_specs(config, python_executable="python-test")

    assert not any(spec.name == "metrics" for spec in specs)
    publisher_command = next(
        spec.command for spec in specs if spec.name.startswith("publisher")
    )
    assert "--dry-run" not in publisher_command
    assert "--live" in publisher_command
    reader = next(spec for spec in specs if spec.is_reader)
    assert "wss://legacy.test" in reader.command

    config["reader"] = {"enabled": True, "endpoints": "not-a-list", **scope}
    with pytest.raises(ValueError, match="non-empty array"):
        coordinator.build_component_specs(config)


class _MetricsQueue:
    def __init__(self, available: int = 0, leased: int = 0):
        self.available = available
        self.leased = leased

    def metrics(self) -> dict[str, int]:
        return {"available": self.available, "leased": self.leased}


class _Process:
    def __init__(self, return_code: int | None):
        self.return_code = return_code
        self.pid = 123
        self.terminated = False
        self.killed = False

    def poll(self) -> int | None:
        return self.return_code

    def terminate(self) -> None:
        self.terminated = True

    def send_signal(self, _signum: int) -> None:
        self.terminated = True

    def wait(self, timeout: float | None = None) -> int:
        del timeout
        return self.return_code or 0

    def kill(self) -> None:
        self.killed = True
        self.return_code = -9


def _coordinator(specs: list[coordinator.ComponentSpec]) -> coordinator.Coordinator:
    return coordinator.Coordinator(
        specs,
        post_queue=_MetricsQueue(),  # type: ignore[arg-type]
        label_queue=_MetricsQueue(),  # type: ignore[arg-type]
        settings=coordinator.SupervisionSettings(
            poll_seconds=0, restart_delay_seconds=0, max_restarts=0
        ),
    )


@pytest.mark.parametrize(
    ("spec", "return_code", "expected"),
    [
        (coordinator.ComponentSpec("critical", ("x",), critical=True), 2, 2),
        (coordinator.ComponentSpec("reader", ("x",), is_reader=True), 3, 3),
        (coordinator.ComponentSpec("worker", ("x",)), 4, 4),
        (coordinator.ComponentSpec("reader", ("x",), is_reader=True), 0, 0),
    ],
)
def test_coordinator_handles_component_exit_modes(
    monkeypatch: pytest.MonkeyPatch,
    spec: coordinator.ComponentSpec,
    return_code: int,
    expected: int,
) -> None:
    instance = _coordinator([spec])

    def start(started_spec: coordinator.ComponentSpec) -> None:
        instance.processes[started_spec.name] = _Process(return_code)  # type: ignore[assignment]

    monkeypatch.setattr(instance, "_start", start)
    assert instance.run() == expected


def test_coordinator_readiness_and_shutdown_failure_paths(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    spec = coordinator.ComponentSpec(
        "metrics", ("x",), readiness_url="http://test/health", startup_timeout_seconds=1
    )
    instance = _coordinator([spec])
    instance.processes[spec.name] = _Process(9)  # type: ignore[assignment]
    assert not instance._wait_until_ready(spec)  # pylint: disable=protected-access
    assert "failed during startup" in capsys.readouterr().err

    class HungProcess(_Process):
        def wait(self, timeout: float | None = None) -> int:
            if not self.killed and timeout is not None:
                raise subprocess.TimeoutExpired("worker", timeout)
            return super().wait(timeout)

    hung = HungProcess(None)
    instance.processes["hung"] = hung  # type: ignore[assignment]
    instance.shutdown()
    assert hung.terminated and hung.killed

    monkeypatch.setattr(coordinator.subprocess, "Popen", lambda *_a, **_k: _Process(None))
    instance._start(coordinator.ComponentSpec("started", ("x",)))  # pylint: disable=protected-access
    assert "started" in instance.processes


def test_coordinator_main_rectifies_and_runs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config = _pipeline_config(tmp_path)
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    monkeypatch.setattr(coordinator.Coordinator, "run", lambda _self: 7)
    assert coordinator.main(["--config", str(path)]) == 7
    assert (tmp_path / "posts.sqlite3.shards.json").is_file()
    assert (tmp_path / "labels.sqlite3.shards.json").is_file()


def test_publisher_retries_client_and_lease_failures(tmp_path: Path) -> None:
    labels = LabelQueue(tmp_path / "labels.sqlite3")
    first = LabelJob.create(
        post_uri="at://did:test/app.bsky.feed.post/1",
        post_cid="cid-1",
        label_value="spoiler",
        detector_version="test",
    )
    labels.enqueue(first)

    class FailingClient:
        @staticmethod
        def publish(_job: LabelJob) -> None:
            raise RuntimeError("publisher unavailable")

    result = publisher.process_once(
        labels, FailingClient(), "publisher", retry_delay_seconds=0
    )
    assert result == {
        "claimed": 1,
        "published": 0,
        "failed": 1,
        "dead_lettered": 0,
        "deferred": 0,
        "pause_seconds": 0.0,
    }
    assert labels.metrics()["retried_total"] == 1

    class LostLeaseQueue:
        @staticmethod
        def claim(*_args: object, **_kwargs: object):
            return labels.claim("publisher", limit=1)

        @staticmethod
        def acknowledge(*_args: object, **_kwargs: object) -> bool:
            return False

        @staticmethod
        def retry(*_args: object, **_kwargs: object) -> bool:
            return True

    class Client:
        @staticmethod
        def publish(_job: LabelJob) -> None:
            return None

    assert publisher.process_once(LostLeaseQueue(), Client(), "publisher")["failed"] == 1  # type: ignore[arg-type]


def test_publisher_main_once_and_requires_dry_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    database = tmp_path / "labels.sqlite3"
    with pytest.raises(SystemExit):
        publisher.main(["--database", str(database), "--once"])
    assert publisher.main(["--database", str(database), "--dry-run", "--once"]) == 0
    assert json.loads(capsys.readouterr().out)["claimed"] == 0


@pytest.mark.parametrize(
    ("tags", "expected_tags", "text", "expected_decision"),
    [
        ([" finale ", "finale", ""], ("finale",), "FINALE!", True),
        ([], (), "finale spoiler", False),
        ([" plot.twist ", "plot.twist"], ("plot.twist",), "PLOT.TWIST!", True),
        (["plot.twist"], ("plot.twist",), "plotXtwist", False),
        (["c++"], ("c++",), "C++!", True),
    ],
)
def test_detector_config_processing_and_main(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    tags: list[str],
    expected_tags: tuple[str, ...],
    text: str,
    expected_decision: bool,
) -> None:
    invalid = tmp_path / "invalid.json"
    invalid.write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="tags array"):
        spoiler_detector.load_detector(invalid)

    config = tmp_path / "tags.json"
    config.write_text(
        json.dumps({"tags": tags, "label_value": "cw"}),
        encoding="utf-8",
    )
    detector = spoiler_detector.load_detector(config)
    assert detector.tags == expected_tags
    assert detector.label_value == "cw"
    assert detector.version == "keyword-v1"
    assert detector.detect(text).is_spoiler is expected_decision
    assert spoiler_detector.main(
        [
            "--post-database",
            str(tmp_path / "posts.sqlite3"),
            "--label-database",
            str(tmp_path / "labels.sqlite3"),
            "--config",
            str(config),
            "--once",
        ]
    ) == 0
    assert json.loads(capsys.readouterr().out)["claimed"] == 0


def test_detector_process_once_submits_classification_errors() -> None:
    identifier = PostIdentifier("job", "at://post", "cid")
    item = SpoilerItem(identifier, "text", evaluation_time=100.0)

    class Interface:
        errors: list[tuple[PostIdentifier, BaseException]] = []

        @staticmethod
        def get_items(*, limit: int) -> list[SpoilerItem]:
            assert limit == 3
            return [item]

        @staticmethod
        def submit_result(_identifier: PostIdentifier, _result: bool) -> None:
            return None

        @classmethod
        def submit_error(cls, submitted: PostIdentifier, error: BaseException) -> None:
            cls.errors.append((submitted, error))

    class BrokenDetector:
        @staticmethod
        def detect(_text: str, *, evaluation_time: float | None = None):
            assert evaluation_time == 100.0
            raise RuntimeError("classification failed")

    result = spoiler_detector.process_once(Interface(), BrokenDetector(), batch_size=3)  # type: ignore[arg-type]
    assert result == {"claimed": 1, "positive": 0, "negative": 0, "failed": 1}
    assert Interface.errors[0][0] == identifier
    assert str(Interface.errors[0][1]) == "classification failed"


def test_snapshot_config_write_and_main(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    invalid = tmp_path / "invalid-tags.json"
    invalid.write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="tags array"):
        snapshot.load_tag_config(invalid)

    tags = tmp_path / "tags.json"
    tags.write_text('{"tags":["finale"]}', encoding="utf-8")
    posts = tmp_path / "posts.sqlite3"
    labels = tmp_path / "labels.sqlite3"
    PostQueue(posts)
    LabelQueue(labels)
    output = tmp_path / "nested" / "metrics.json"
    assert snapshot.main(
        [
            "--post-database",
            str(posts),
            "--label-database",
            str(labels),
            "--config",
            str(tags),
            "--output",
            str(output),
        ]
    ) == 0
    assert json.loads(output.read_text(encoding="utf-8"))["configuration"]["tags"] == [
        "finale"
    ]
    assert json.loads(capsys.readouterr().out)["output"] == str(output)


def test_snapshot_provider_and_rate_tracker_error_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    provider = gateway.SnapshotProvider(
        [tmp_path / "posts.sqlite3"],
        [tmp_path / "labels.sqlite3"],
        tmp_path / "tags.json",
        window_seconds=60,
    )
    with pytest.raises(RuntimeError, match="not ready"):
        provider.get()
    provider._report_refresh_error(ValueError("bad snapshot"))  # pylint: disable=protected-access
    provider._report_refresh_error(ValueError("bad snapshot"))  # pylint: disable=protected-access
    with pytest.raises(RuntimeError, match="ValueError"):
        provider.get()
    assert capsys.readouterr().err.count("refresh delayed") == 1
    provider.stop()

    with pytest.raises(ValueError, match="positive"):
        gateway.LiveRateTracker(0)
    tracker = gateway.LiveRateTracker(1)
    base = {"totals": {"ingested": 10, "labels_enqueued": 10, "published": 10, "detected": 10}}
    tracker.update({**base, "rates": {}}, now=1)
    tracker.update({**base, "rates": {}}, now=2)
    latest = gateway.LiveRateTracker(1).update({**base, "rates": {}}, now=2)
    assert latest["rates"]["ingestion_per_second"] == 0


def test_metrics_http_error_head_and_not_found_paths(tmp_path: Path) -> None:
    dashboard = tmp_path / "docs"
    dashboard.mkdir()
    for name in ("index.html", "app.js", "styles.css"):
        (dashboard / name).write_text(name, encoding="utf-8")

    class NotReady:
        @staticmethod
        def status() -> dict:
            return {"snapshot_ready": False, "snapshot_age_seconds": None, "snapshot_error": None}

        @staticmethod
        def get() -> dict:
            raise RuntimeError("warming up")

    server = gateway.MetricsHTTPServer(
        ("127.0.0.1", 0),
        dashboard_directory=dashboard,
        snapshot_provider=NotReady(),  # type: ignore[arg-type]
    )
    thread = gateway.threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    origin = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urlopen(f"{origin}/health", timeout=1) as response:
            assert json.load(response)["status"] == "starting"
        with pytest.raises(HTTPError) as missing:
            urlopen(f"{origin}/missing", timeout=1)
        assert missing.value.code == 404
        with pytest.raises(HTTPError) as unavailable:
            urlopen(f"{origin}/metrics", timeout=1)
        assert unavailable.value.code == 503
        request = Request(f"{origin}/app.js", method="HEAD")
        with urlopen(request, timeout=1) as response:
            assert response.read() == b""
        (dashboard / "app.js").unlink()
        with pytest.raises(HTTPError) as asset_error:
            urlopen(f"{origin}/app.js", timeout=1)
        assert asset_error.value.code == 500
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=1)


def test_gateway_validation_success_cleanup_and_main_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    dashboard = tmp_path / "docs"
    dashboard.mkdir()
    for name in ("index.html", "app.js", "styles.css"):
        (dashboard / name).write_text(name, encoding="utf-8")

    args = argparse.Namespace(
        host="localhost",
        port=1234,
        dashboard_directory=dashboard,
        post_database=[],
        label_database=[],
        config=tmp_path / "tags.json",
        window_seconds=60,
        detector_workers=1,
        publisher_workers=1,
        live_rate_window_seconds=10,
        caught_up_lag_seconds=10,
    )

    class Provider:
        def __init__(self, *_args: object, **_kwargs: object):
            self.started = False
            self.stopped = False

        def start(self) -> None:
            self.started = True

        def stop(self) -> None:
            self.stopped = True

    class Server:
        server_address = ("localhost", 1234)

        def __init__(self, *_args: object, **_kwargs: object):
            self.closed = False

        @staticmethod
        def serve_forever() -> None:
            return None

        @staticmethod
        def shutdown() -> None:
            return None

        def server_close(self) -> None:
            self.closed = True

    monkeypatch.setattr(gateway, "SnapshotProvider", Provider)
    monkeypatch.setattr(gateway, "MetricsHTTPServer", Server)

    def install_signal(signum: int, handler):
        if callable(handler):
            handler(signum, None)
        return signal.SIG_DFL

    monkeypatch.setattr(gateway.signal, "signal", install_signal)
    assert gateway.run_gateway(args) == 0

    empty = tmp_path / "empty"
    empty.mkdir()
    args.dashboard_directory = empty
    with pytest.raises(ValueError, match="missing required assets"):
        gateway.run_gateway(args)

    assert gateway.main(["--host", "not-a-host", "--dashboard-directory", str(dashboard)]) == 2
    assert "loopback" in capsys.readouterr().err
