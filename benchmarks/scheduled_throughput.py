"""Collect supplementary scheduled throughput without changing the baseline gate."""

from __future__ import annotations

import argparse
from contextlib import closing
from dataclasses import asdict
import json
from pathlib import Path
import platform
import tempfile
from typing import Any

from benchmarks.pipeline_throughput import load_requirements, run_pipeline_benchmark
from Bluesky_interface.post_fetcher_interface import PostQueue
from spoiler_interface.rules import load_rules
from spoiler_interface.spoiler_core.spoiler_detector import load_detector
from spoiler_interface.spoiler_interface import LabelQueue


_CONFIGURATION = {
    "tags": [], "label_value": "spoiler", "version": "scheduled-throughput-v1",
    "scheduled_rules": [{
        "tags": ["spoiler"], "starts_at": "1970-01-01T00:00:10Z",
        "ends_at": "1970-01-01T00:00:20Z",
    }],
}
_RECEIVED_AT = 15.0


def run_scheduled_benchmark(
    directory: str | Path, *, requirements: dict[str, Any],
    source_commit: str, profile_path: str | Path,
) -> dict[str, Any]:
    """Use the ordinary durable benchmark with fixed intake and real scheduled rules."""
    path = Path(directory)
    path.mkdir(parents=True, exist_ok=True)
    tag_file = path / "tags.json"
    tag_file.write_text(json.dumps(_CONFIGURATION), encoding="utf-8")
    rules = load_rules(tag_file)
    detector = load_detector(tag_file)
    result = run_pipeline_benchmark(
        path, event_count=int(requirements["pipeline_events"]),
        minimum_throughput=float(requirements["minimum_pipeline_throughput_per_second"]),
        benchmark_version=int(requirements["benchmark_version"]),
        profile_path=profile_path, detector=detector, received_at=_RECEIVED_AT,
    )
    with closing(PostQueue(path / "posts.sqlite3", migrate=False)) as posts, closing(LabelQueue(path / "labels.sqlite3", migrate=False)) as labels:
        post_metrics, label_metrics = posts.metrics(), labels.metrics()
    completion = {
        "ingested": post_metrics["ingested_total"], "acknowledged": post_metrics["acknowledged_total"],
        "positive_labels": label_metrics["enqueued_total"], "published": label_metrics["published_total"],
        "remaining": sum(metrics[name] for metrics in (post_metrics, label_metrics)
                         for name in ("available", "leased", "dead")),
    }
    return {
        "measurement": "supplementary-scheduled", "gating": False,
        "source_commit": source_commit,
        "runtime": {"python": platform.python_version(), "platform": platform.platform()},
        "configuration": asdict(rules), "rule_count": len(rules.scheduled_rules),
        "received_at": _RECEIVED_AT, "completion": completion, "result": asdict(result),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--requirements", type=Path, default=Path("config/performance.json"))
    parser.add_argument("--source-commit", required=True)
    parser.add_argument("--output-directory", type=Path, default=Path("performance-results"))
    args = parser.parse_args(argv)
    requirements = load_requirements(args.requirements)
    args.output_directory.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="scheduled-throughput-") as temporary:
        result = run_scheduled_benchmark(
            temporary, requirements=requirements, source_commit=args.source_commit,
            profile_path=args.output_directory / "scheduled_pipeline.prof",
        )
    rendered = json.dumps(result, indent=2) + "\n"
    (args.output_directory / "scheduled_pipeline.json").write_text(rendered, encoding="utf-8")
    print(rendered, end="")
    # Completion proves every event traversed the real positive path. The
    # recorded comparison with the baseline threshold adds no scheduled gate.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
