"""Configuration and eligibility contracts for scheduled detector rules."""

from contextlib import closing
from dataclasses import FrozenInstanceError
import json
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace
from typing import Any

import pytest

from spoiler_interface.rules import DetectorRules, ScheduledRule, load_rules
from Bluesky_interface.post_fetcher_core.post_fetcher import PostReader, json_line_events
from Bluesky_interface.post_fetcher_interface import PostJob, PostQueue, ShardedPostQueue, rectify_post_shards
from spoiler_interface.spoiler_core import spoiler_detector
from spoiler_interface.spoiler_core.spoiler_detector import KeywordSpoilerDetector, isSpoiler, load_detector
from spoiler_interface.spoiler_interface import LabelQueue, PostIdentifier, SpoilerItem, SpoilerWorkerInterface


def _rule(**overrides: Any) -> dict[str, Any]:
    return {
        "tags": ["example movie"],
        "starts_at": "1970-01-01T00:00:00Z",
        "ends_at": "1970-01-01T00:00:01Z",
        **overrides,
    }


def _save(tmp_path: Path, config: Any) -> Path:
    path = tmp_path / "tags.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    return path


@pytest.mark.parametrize("schedules", [{}, {"scheduled_rules": []}])
def test_omitted_and_empty_schedules_preserve_unscheduled_defaults(
    tmp_path: Path, schedules: dict[str, Any],
) -> None:
    path = _save(tmp_path, {"tags": [" spoiler ", "", "spoiler", "Spoiler"], **schedules})
    assert load_rules(path) == DetectorRules(tags=("spoiler", "Spoiler"))
    detector = load_detector(path)
    assert (detector.tags, detector.label_value, detector.version) == (
        ("spoiler", "Spoiler"), "spoiler", "keyword-v1",
    )
    assert detector.detect("SPOILER!").is_spoiler
    assert not detector.detect("unmatched").is_spoiler


def test_legacy_coercion_empty_tags_and_extra_top_level_fields(tmp_path: Path) -> None:
    path = _save(tmp_path, {
        "tags": [23, None, False], "label_value": 42, "version": None, "extra": "allowed",
    })
    assert load_rules(path) == DetectorRules(
        tags=("23", "None", "False"), label_value="42", version="None",
    )
    assert not load_detector(_save(tmp_path, {"tags": []})).detect("spoiler").is_spoiler


def test_rules_normalize_keywords_and_equivalent_offsets_to_immutable_values(tmp_path: Path) -> None:
    path = _save(tmp_path, {
        "tags": ["always"], "label_value": "cw", "version": "scheduled-config-v1",
        "scheduled_rules": [
            _rule(tags=[" movie ", "", "movie", "Movie", " \t "]),
            _rule(tags=["movie"], starts_at="1969-12-31T16:00:00-08:00",
                  ends_at="1969-12-31T16:00:01-08:00"),
            _rule(tags=["movie"], starts_at="1970-01-01T01:00:00+01:00",
                  ends_at="1970-01-01T01:00:01+01:00"),
            _rule(tags=["movie"], starts_at="1970-01-01T23:59:00+23:59",
                  ends_at="1970-01-01T23:59:01+23:59"),
        ],
    })
    rules = load_rules(path)
    assert rules.tags == ("always",)
    assert (rules.label_value, rules.version) == ("cw", "scheduled-config-v1")
    assert rules.scheduled_rules[0] == ScheduledRule(("movie", "Movie"), 0, 1)
    assert rules.scheduled_rules[1:] == (ScheduledRule(("movie",), 0, 1),) * 3
    with pytest.raises(FrozenInstanceError):
        rules.version = "changed"  # type: ignore[misc]
    with pytest.raises(FrozenInstanceError):
        rules.scheduled_rules[0].starts_at = 10  # type: ignore[misc]


@pytest.mark.parametrize(
    ("start", "end", "seconds"),
    [
        ("0001-01-01T00:00:00Z", "0001-01-01T00:00:01Z", -62_135_596_800),
        ("9999-12-31T23:59:58Z", "9999-12-31T23:59:59Z", 253_402_300_798),
    ],
)
def test_supported_utc_limits_retain_distinct_integer_seconds(
    tmp_path: Path, start: str, end: str, seconds: int,
) -> None:
    rules = load_rules(_save(tmp_path, {
        "tags": [], "scheduled_rules": [_rule(starts_at=start, ends_at=end)],
    }))
    assert rules.scheduled_rules[0].starts_at == seconds
    assert rules.scheduled_rules[0].ends_at == seconds + 1
    assert isinstance(rules.scheduled_rules[0].starts_at, int)
    assert isinstance(rules.scheduled_rules[0].ends_at, int)
    detector = KeywordSpoilerDetector([], scheduled_rules=rules.scheduled_rules)
    assert detector.detect("example movie", evaluation_time=seconds).is_spoiler
    assert not detector.detect("example movie", evaluation_time=seconds + 1).is_spoiler


@pytest.mark.parametrize("config", [[], None, {}, {"tags": "spoiler"}, {"tags": None}])
def test_invalid_unscheduled_shape_keeps_the_existing_error(tmp_path: Path, config: Any) -> None:
    with pytest.raises(ValueError, match="tags array"):
        load_rules(_save(tmp_path, config))


@pytest.mark.parametrize("scheduled", [None, {}, "rules", 1, True])
def test_schedules_must_be_an_array(tmp_path: Path, scheduled: Any) -> None:
    with pytest.raises(ValueError, match="scheduled_rules must be an array"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": scheduled}))


@pytest.mark.parametrize("raw", [None, [], "rule", 1])
def test_rule_must_be_an_object_and_error_names_its_index(tmp_path: Path, raw: Any) -> None:
    with pytest.raises(ValueError, match=r"scheduled_rules\[1\].*tags, starts_at, and ends_at"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": [_rule(), raw]}))


@pytest.mark.parametrize("field", ["tags", "starts_at", "ends_at"])
def test_missing_rule_field_is_named(tmp_path: Path, field: str) -> None:
    raw = _rule()
    del raw[field]
    with pytest.raises(ValueError, match=rf"scheduled_rules\[1\]\.{field} is required"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": [_rule(), raw]}))


def test_unknown_rule_field_cannot_override_the_file_label(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"scheduled_rules\[0\]\.label_value is not permitted"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": [_rule(label_value="other")]}))


@pytest.mark.parametrize("tags", [None, "movie", {}, [], [" ", ""], ["movie", 1], [None], [True]])
def test_scheduled_keywords_must_remain_nonempty_strings(tmp_path: Path, tags: Any) -> None:
    with pytest.raises(ValueError, match=r"scheduled_rules\[0\]\.tags"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": [_rule(tags=tags)]}))


@pytest.mark.parametrize("field", ["starts_at", "ends_at"])
@pytest.mark.parametrize("timestamp", [
    None, 0, True, "", "1970-01-01T00:00:00", "1970-01-01 00:00:00Z",
    "1970-01-01t00:00:00Z", "1970-01-01T00:00:00z", "1970-01-01T00:00:00.1Z",
    "1970-01-01T00:00:60Z", "1970-01-01T24:00:00Z", "1970-01-01T00:60:00Z",
    "1970-01-01T00:00:00+0000", "1970-01-01T00:00:00+00:60",
    "1970-01-01T00:00:00+24:00", "1970-01-01T00:00:00+00:00:01",
    "1970-01-01T00:00:00Z\n", "1970-13-01T00:00:00Z", "1970-02-29T00:00:00Z",
    "0000-01-01T00:00:00Z", "0001-01-01T00:00:00+00:01",
    "9999-12-31T23:59:59-00:01",
])
def test_invalid_timestamps_name_rule_index_and_field(
    tmp_path: Path, field: str, timestamp: Any,
) -> None:
    with pytest.raises(ValueError, match=rf"scheduled_rules\[1\]\.{field}"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": [_rule(), _rule(**{field: timestamp})]}))


@pytest.mark.parametrize("end", ["1970-01-01T00:00:00Z", "1969-12-31T23:59:59Z",
                                 "1970-01-01T01:00:00+01:00"])
def test_equal_or_reversed_utc_windows_are_rejected(tmp_path: Path, end: str) -> None:
    with pytest.raises(ValueError, match=r"scheduled_rules\[0\]\.ends_at.*starts_at"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": [_rule(ends_at=end)]}))


def test_detector_loader_uses_scheduled_validation(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"scheduled_rules\[0\]\.ends_at"):
        load_detector(_save(tmp_path, {"tags": ["spoiler"], "scheduled_rules": [_rule(ends_at=None)]}))


@pytest.mark.parametrize(("timestamp", "expected"), [
    (9, False), (10, True), (11, True), (19, True), (20, False), (21, False),
    (9.999, False), (19.999, True),
])
def test_scheduled_keywords_include_start_and_exclude_end(timestamp: float, expected: bool) -> None:
    detector = KeywordSpoilerDetector([], scheduled_rules=[ScheduledRule(("example movie",), 10, 20)])
    result = detector.detect("EXAMPLE MOVIE!", evaluation_time=timestamp)
    assert result.is_spoiler is expected
    assert result.matched_tags == (("example movie",) if expected else ())


@pytest.mark.parametrize(("text", "expected"), [
    ("EXAMPLE MOVIE!", True), ("(example movie)", True), ("example movieish", False),
    ("preexample movie", False), ("example movie_2", False), ("ordinary", False),
])
def test_eligible_windows_still_require_whole_word_matching(text: str, expected: bool) -> None:
    detector = KeywordSpoilerDetector([], scheduled_rules=[ScheduledRule(("example movie",), 10, 20)])
    assert detector.detect(text, evaluation_time=15).is_spoiler is expected


def test_overlaps_preserve_configuration_order_and_remove_exact_duplicate_matches() -> None:
    detector = KeywordSpoilerDetector(["always", "shared"], scheduled_rules=[
        ScheduledRule(("shared", "second", "Movie"), 10, 20),
        ScheduledRule(("first", "second", "movie"), 5, 25),
    ])
    text = "first second movie shared always"
    assert detector.detect(text, evaluation_time=15).matched_tags == (
        "always", "shared", "second", "Movie", "first", "movie",
    )
    assert detector.detect(text, evaluation_time=20).matched_tags == (
        "always", "shared", "first", "second", "movie",
    )
    assert detector.detect(text, evaluation_time=25).matched_tags == ("always", "shared")


@pytest.mark.parametrize("timestamp", [None, True, False, "10", {}, [], float("nan"),
                                       float("inf"), float("-inf"), complex(10, 0)])
def test_scheduled_detectors_reject_missing_or_nonfinite_numeric_context(timestamp: Any) -> None:
    detector = KeywordSpoilerDetector(["always"], scheduled_rules=[ScheduledRule(("movie",), 10, 20)])
    with pytest.raises(ValueError, match="evaluation_time must be a finite numeric timestamp"):
        detector.detect("always", evaluation_time=timestamp)


def test_scheduled_items_require_time_while_legacy_unscheduled_items_remain_compatible() -> None:
    identifier = PostIdentifier("job", "at://post", "cid")
    item = SpoilerItem(identifier, "movie")
    scheduled = KeywordSpoilerDetector([], scheduled_rules=[ScheduledRule(("movie",), 0, 1)])
    with pytest.raises(ValueError, match="evaluation_time"):
        isSpoiler(item, scheduled)
    assert isSpoiler(SpoilerItem(identifier, "movie", evaluation_time=0), scheduled) == (identifier, True)
    assert isSpoiler(item, KeywordSpoilerDetector(["movie"])) == (identifier, True)


@pytest.mark.parametrize("timestamp", [10**1000, 1e300])
def test_finite_out_of_window_times_are_negative_without_float_coercion(timestamp: float) -> None:
    detector = KeywordSpoilerDetector([], scheduled_rules=[ScheduledRule(("movie",), 0, 1)])
    assert not detector.detect("movie", evaluation_time=timestamp).is_spoiler


def test_loader_applies_saved_normalized_schedules_and_shared_label_value(tmp_path: Path) -> None:
    detector = load_detector(_save(tmp_path, {
        "tags": [], "label_value": "cw", "version": "window-v1", "scheduled_rules": [
            _rule(starts_at="1969-12-31T16:00:00-08:00", ends_at="1969-12-31T16:00:01-08:00"),
        ],
    }))
    assert detector.scheduled_rules == (ScheduledRule(("example movie",), 0, 1),)
    assert (detector.label_value, detector.version) == ("cw", "window-v1")
    assert detector.detect("EXAMPLE MOVIE!", evaluation_time=0).is_spoiler
    assert not detector.detect("EXAMPLE MOVIE!", evaluation_time=1).is_spoiler


def test_patterns_compile_once_and_classification_never_reads_the_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    original_compile = spoiler_detector.re.compile
    compiled: list[str] = []

    def record_compile(pattern: str, flags: int = 0):
        compiled.append(pattern)
        return original_compile(pattern, flags)

    def forbidden(*_args: Any, **_kwargs: Any):
        pytest.fail("classification read the clock or recompiled a pattern")

    with monkeypatch.context() as local:
        local.setattr(spoiler_detector.re, "compile", record_compile)
        detector = KeywordSpoilerDetector(["always", "shared"], scheduled_rules=[
            ScheduledRule(("shared", "movie"), 10, 20),
            ScheduledRule(("movie",), 10, 20),
        ])
        assert len(compiled) == 3
        local.setattr(spoiler_detector.re, "compile", forbidden)
        local.setattr(spoiler_detector, "time", SimpleNamespace(time=forbidden))
        for timestamp in (9, 10, 19, 20):
            result = detector.detect("always movie", evaluation_time=timestamp)
            assert result.matched_tags == (("always", "movie") if 10 <= timestamp < 20 else ("always",))
        with pytest.raises(ValueError):
            detector.detect("always")


@pytest.mark.parametrize("batch", [False, True])
def test_one_worker_evaluates_each_stored_intake_and_applies_transitions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, batch: bool,
) -> None:
    detector = load_detector(_save(tmp_path, {
        "tags": [], "label_value": "cw", "version": "window-worker-v1", "scheduled_rules": [
            _rule(starts_at="1970-01-01T00:00:10Z", ends_at="1970-01-01T00:00:20Z"),
        ],
    }))
    clock = [30.0 if batch else 9.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts, closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        with SpoilerWorkerInterface(
            posts, labels, "window-worker", label_value=detector.label_value, detector_version=detector.version,
        ) as worker:
            for sequence, received_at in enumerate((9.0, 10.0, 11.0, 19.0, 20.0, 21.0), start=1):
                if not batch:
                    clock[0] = received_at
                job = PostJob.create(
                    stream_id="window-intake", sequence=sequence, operation_index=0,
                    post_uri=f"at://did:plc:fixture/app.bsky.feed.post/{sequence}",
                    post_cid=f"cid-{sequence}", author_did="did:plc:fixture",
                    text="EXAMPLE MOVIE!", received_at=received_at,
                )
                assert posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=sequence) == 1
                if not batch:
                    counts = spoiler_detector.process_once(worker, detector)
                    assert counts == {"claimed": 1, "positive": int(sequence in (2, 3, 4)),
                                      "negative": int(sequence in (1, 5, 6)), "failed": 0}
                    worker.flush()
            if batch:
                assert spoiler_detector.process_once(worker, detector, batch_size=6) == {
                    "claimed": 6, "positive": 3, "negative": 3, "failed": 0,
                }
            assert worker.flush() == {"positive": 3, "negative": 3, "failed": 0}
        assert posts.metrics()["acknowledged_total"] == 6
        jobs = [delivery.job for delivery in labels.claim("observer", limit=10)]
        assert len(jobs) == labels.metrics()["enqueued_total"] == 3
        assert {job.post_cid for job in jobs} == {"cid-2", "cid-3", "cid-4"}
        assert {job.pipeline_started_at for job in jobs} == {10.0, 11.0, 19.0}
        assert {job.label_value for job in jobs} == {"cw"}
        assert {job.detector_version for job in jobs} == {"window-worker-v1"}


def _window_detector(tmp_path: Path) -> KeywordSpoilerDetector:
    return load_detector(_save(tmp_path, {
        "tags": [], "label_value": "spoiler", "version": "controlled-time-v1",
        "scheduled_rules": [_rule(starts_at="1970-01-01T00:00:10Z", ends_at="1970-01-01T00:00:20Z")],
    }))


def _timed_job(received_at: float, sequence: int = 1) -> PostJob:
    return PostJob.create(
        stream_id="controlled-window", sequence=sequence, operation_index=0,
        post_uri=f"at://did:plc:fixture/app.bsky.feed.post/{sequence}",
        post_cid=f"cid-{sequence}", author_did="did:plc:fixture",
        text="example movie", created_at="1970-01-01T00:00:01Z", received_at=received_at,
    )


def _old_replay_event(cursor: int = 1_000_000, rkey: str = "replayed") -> dict[str, Any]:
    return {
        "kind": "commit", "time_us": cursor, "did": "did:plc:fixture",
        "commit": {"operation": "create", "collection": "app.bsky.feed.post", "rkey": rkey,
                   "cid": "replay-cid", "record": {"text": "example movie",
                                                   "createdAt": "1970-01-01T00:00:01Z"}},
    }


@pytest.mark.parametrize(("received_at", "processing_at", "expected"), [
    (9.0, 15.0, False), (9.0, 25.0, False), (10.0, 25.0, True),
    (19.0, 25.0, True), (20.0, 25.0, False),
])
def test_backlog_crossing_boundaries_uses_only_stored_intake(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, received_at: float, processing_at: float, expected: bool,
) -> None:
    detector = _window_detector(tmp_path)
    monkeypatch.setattr(time, "time", lambda: processing_at)
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts, closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        job = _timed_job(received_at)
        assert posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=1, now=received_at) == 1
        with SpoilerWorkerInterface(posts, labels, "backlog", label_value="spoiler", detector_version=detector.version) as worker:
            item = worker.get_items()[0]
            assert item.evaluation_time == received_at
            assert isSpoiler(item, detector) == (item.id, expected)
            worker.submit_result(item.id, expected)
            worker.flush()
        assert posts.metrics()["acknowledged_total"] == 1
        assert labels.metrics()["enqueued_total"] == int(expected)
        if expected:
            assert labels.claim("observer")[0].job.pipeline_started_at == received_at


@pytest.mark.parametrize(("received_at", "expected"), [(9.0, False), (15.0, True), (21.0, False)])
def test_fresh_replay_uses_intake_clock_instead_of_old_source_times(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, received_at: float, expected: bool,
) -> None:
    detector = _window_detector(tmp_path)
    clock = [received_at]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    replay = tmp_path / "events.jsonl"
    replay.write_text(json.dumps(_old_replay_event()) + "\n", encoding="utf-8")
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts, closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        with replay.open(encoding="utf-8") as source:
            assert PostReader(posts, "replay-window").run(json_line_events(source)) == 1
        assert posts.get_cursor("replay-window") == 1_000_000
        clock[0] = 25.0
        with SpoilerWorkerInterface(posts, labels, "replay", label_value="spoiler", detector_version=detector.version) as worker:
            item = worker.get_items()[0]
            assert item.evaluation_time == received_at
            assert isSpoiler(item, detector) == (item.id, expected)
            worker.submit_result(item.id, expected)
            worker.flush()
        assert posts.metrics()["ingested_total"] == posts.metrics()["acknowledged_total"] == 1
        assert labels.metrics()["enqueued_total"] == int(expected)


def test_cursor_suppressed_replays_keep_pending_intake_context(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    detector = _window_detector(tmp_path)
    clock = [15.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    with closing(PostQueue(tmp_path / "posts.sqlite3")) as posts, closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        reader = PostReader(posts, "cursor-window")
        assert reader.process_event(_old_replay_event()) == 1
        clock[0] = 25.0
        assert reader.process_event(_old_replay_event()) == 0
        assert reader.process_event(_old_replay_event(999_999, "unseen-but-old")) == 0
        assert posts.get_cursor("cursor-window") == 1_000_000
        assert posts.metrics()["ingested_total"] == posts.metrics()["available"] == 1
        with SpoilerWorkerInterface(posts, labels, "cursor", label_value="spoiler", detector_version=detector.version) as worker:
            items = worker.get_items(limit=10)
            assert len(items) == 1 and items[0].evaluation_time == 15.0
            worker.submit_result(*isSpoiler(items[0], detector))
            assert worker.flush() == {"positive": 1, "negative": 0, "failed": 0}
        assert posts.metrics()["acknowledged_total"] == labels.metrics()["enqueued_total"] == 1


def _post_schema(database: Path) -> tuple:
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as connection:
        return tuple(connection.execute("PRAGMA table_info(post_jobs)"))


def test_reopen_existing_unscheduled_queues_and_reload_rules_preserves_decision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [15.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    post_path, label_path = tmp_path / "posts.sqlite3", tmp_path / "labels.sqlite3"
    # Seed the ordinary pre-scheduling schema through its public interface.
    with closing(PostQueue(post_path)) as posts, closing(LabelQueue(label_path)) as labels:
        job = _timed_job(15.0)
        posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=1)
        original_schema = _post_schema(post_path)
        detector = _window_detector(tmp_path)
        saved_rules = (tmp_path / "tags.json").read_bytes()
        with SpoilerWorkerInterface(posts, labels, "before-restart", label_value="spoiler",
                                    detector_version=detector.version, retry_delay_seconds=0) as worker:
            original = worker.get_items()[0]
            assert isSpoiler(original, detector) == (original.id, True)
            # Leave the known item unfinished; close returns it for redelivery.
        assert posts.metrics()["acknowledged_total"] == labels.metrics()["enqueued_total"] == 0
    clock[0] = 25.0
    reloaded = load_detector(tmp_path / "tags.json")
    assert reloaded.scheduled_rules == detector.scheduled_rules
    with closing(PostQueue(post_path, migrate=False)) as posts, closing(LabelQueue(label_path, migrate=False)) as labels:
        with SpoilerWorkerInterface(posts, labels, "after-restart", label_value="spoiler", detector_version=reloaded.version) as worker:
            item = worker.get_items()[0]
            assert item == original and item.evaluation_time == 15.0
            worker.submit_result(*isSpoiler(item, reloaded))
            assert worker.flush() == {"positive": 1, "negative": 0, "failed": 0}
        assert posts.metrics()["ingested_total"] == posts.metrics()["acknowledged_total"] == 1
        delivery = labels.claim("publisher")[0]
        assert delivery.job.pipeline_started_at == 15.0
        assert labels.acknowledge(delivery.job.job_id, "publisher", claim_token=delivery.claim_token)
    assert _post_schema(post_path) == original_schema
    assert (tmp_path / "tags.json").read_bytes() == saved_rules
    with closing(LabelQueue(label_path, migrate=False)) as labels:
        assert not labels.enqueue(delivery.job)
        assert labels.metrics()["enqueued_total"] == labels.metrics()["published_total"] == 1
        assert labels.recent_spoilers()[0]["text"] == job.text


def test_post_shard_rectification_preserves_scheduled_context_and_outcomes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [9.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    detector = _window_detector(tmp_path)
    base = tmp_path / "posts.sqlite3"
    with closing(PostQueue(base)) as posts:
        jobs = [_timed_job(timestamp, sequence) for sequence, timestamp in enumerate((9.0, 10.0, 19.0, 20.0), start=1)]
        for job in jobs:
            clock[0] = job.received_at
            posts.enqueue_and_checkpoint([job], stream_id=job.stream_id, sequence=job.sequence)
        schema = _post_schema(base)
        assert len(posts.claim("stopped-generation", limit=10, now=25, lease_seconds=60)) == 4
    clock[0] = 30.0
    paths = rectify_post_shards(base, 2)
    assert all(_post_schema(path) == schema for path in paths)
    clock[0] = 40.0
    observed: dict[str, bool] = {}
    with closing(ShardedPostQueue(paths, migrate=False)) as sharded, closing(LabelQueue(tmp_path / "labels.sqlite3")) as labels:
        for index, shard in enumerate(sharded.shards):
            with SpoilerWorkerInterface(shard, labels, f"shard-{index}", label_value="spoiler", detector_version=detector.version) as worker:
                for item in worker.get_items(limit=10):
                    original = next(job for job in jobs if job.job_id == item.id.job_id)
                    assert item.evaluation_time == original.received_at
                    identifier, decision = isSpoiler(item, detector)
                    observed[identifier.post_cid] = decision
                    worker.submit_result(identifier, decision)
                worker.flush()
        assert observed == {"cid-1": False, "cid-2": True, "cid-3": True, "cid-4": False}
        assert sharded.get_cursor("controlled-window") == 4
        assert sharded.metrics()["ingested_total"] == sharded.metrics()["acknowledged_total"] == 4
        published = labels.claim("observer", limit=10)
        assert len(published) == labels.metrics()["enqueued_total"] == 2
        assert {delivery.job.pipeline_started_at for delivery in published} == {10.0, 19.0}
