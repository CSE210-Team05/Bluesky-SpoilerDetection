"""Verify supplementary evidence uses the real schedule and durable pipeline."""

from contextlib import closing
import json
from pathlib import Path
import time

import pytest

from benchmarks import scheduled_throughput
from benchmarks.pipeline_throughput import run_pipeline_benchmark
from Bluesky_interface.post_fetcher_interface import PostQueue
from spoiler_interface.spoiler_core.spoiler_detector import KeywordSpoilerDetector
from spoiler_interface.spoiler_interface import LabelQueue


def test_scheduled_measurement_preserves_intake_and_publishes_every_real_match(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(time, "time", lambda: 100.0)
    original = KeywordSpoilerDetector.detect
    observed = []

    def record_match(self, text, *, evaluation_time=None):
        result = original(self, text, evaluation_time=evaluation_time)
        observed.append((evaluation_time, result.matched_tags))
        return result

    monkeypatch.setattr(KeywordSpoilerDetector, "detect", record_match)
    result = scheduled_throughput.run_scheduled_benchmark(
        tmp_path / "queues", requirements={"pipeline_events": 2,
            "minimum_pipeline_throughput_per_second": 1e9, "benchmark_version": 2},
        source_commit="fixture-commit", profile_path=tmp_path / "scheduled_pipeline.prof",
    )
    assert observed == [(15.0, ("spoiler",))] * 2
    assert result["configuration"] == {"tags": (), "label_value": "spoiler",
        "version": "scheduled-throughput-v1", "scheduled_rules": (
            {"tags": ("spoiler",), "starts_at": 10, "ends_at": 20},)}
    assert result["rule_count"] == 1 and result["received_at"] == 15
    assert result["completion"] == {"ingested": 2, "acknowledged": 2,
                                    "positive_labels": 2, "published": 2, "remaining": 0}
    assert result["source_commit"] == "fixture-commit" and result["gating"] is False
    assert result["result"]["events"] == 2 and result["result"]["passed"] is False
    with closing(PostQueue(tmp_path / "queues/posts.sqlite3", migrate=False)) as posts, closing(LabelQueue(tmp_path / "queues/labels.sqlite3", migrate=False)) as labels:
        assert posts.metrics()["ingested_total"] == posts.metrics()["acknowledged_total"] == 2
        assert labels.metrics()["enqueued_total"] == labels.metrics()["published_total"] == 2
        assert len(labels.recent_spoilers()) == 2
    assert (tmp_path / "scheduled_pipeline.prof").is_file()
    assert (tmp_path / "scheduled_pipeline.txt").is_file()


def test_baseline_defaults_keep_the_unscheduled_workload(tmp_path: Path) -> None:
    result = run_pipeline_benchmark(tmp_path, event_count=2, minimum_throughput=1e9, benchmark_version=2)
    assert result.events == 2 and result.benchmark_version == 2
    with closing(LabelQueue(tmp_path / "labels.sqlite3", migrate=False)) as labels:
        history = labels.recent_spoilers()
        assert len(history) == 2
        assert {entry["label_value"] for entry in history} == {"spoiler"}


def test_scheduled_cli_records_a_slow_measurement_without_creating_a_gate(tmp_path: Path) -> None:
    requirements = tmp_path / "performance.json"
    requirements.write_text(json.dumps({"pipeline_events": 1,
        "minimum_pipeline_throughput_per_second": 1e9, "benchmark_version": 2}), encoding="utf-8")
    output = tmp_path / "results"
    assert scheduled_throughput.main([
        "--requirements", str(requirements), "--source-commit", "fixture-commit",
        "--output-directory", str(output),
    ]) == 0
    result = json.loads((output / "scheduled_pipeline.json").read_text(encoding="utf-8"))
    assert result["gating"] is False and result["result"]["passed"] is False
    assert result["result"]["minimum_throughput_per_second"] == 1e9
