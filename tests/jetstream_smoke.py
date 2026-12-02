"""Run bounded public intake verification and emit aggregate-only evidence."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

import coordinator
from Bluesky_interface.post_fetcher_interface import ShardedPostQueue
from spoiler_interface.spoiler_core.spoiler_detector import load_detector
from spoiler_interface.spoiler_interface import ShardedLabelQueue
from process_harness import owned_process


def verify_counts(reader: dict, posts: dict, labels: dict) -> bool:
    """An empty queue alone cannot establish successful automatic processing."""
    return (
        reader.get("received") == 100
        and reader.get("accepted", 0) > 0
        and posts["ingested_total"] == reader["accepted"] == posts["acknowledged_total"]
        and labels["enqueued_total"] == labels["published_total"]
        and all(metrics[key] == 0 for metrics in (posts, labels) for key in ("dead", "available", "leased"))
    )


def run_smoke(*, commit: str, timeout: float) -> dict:
    root = coordinator.PROJECT_ROOT
    detector = load_detector(root / "config/spoiler_tags.json")
    normalized = {"tags": list(detector.tags), "label_value": detector.label_value, "version": detector.version}
    evidence = {
        "commit": commit, "python": sys.version.split()[0],
        "recorded_at": datetime.now(timezone.utc).isoformat(),
        "detector": normalized, "timeout_seconds": timeout, "status": "unverified",
    }
    with TemporaryDirectory(prefix="issue18-live-") as temporary:
        directory = Path(temporary)
        tags = directory / "tags.json"
        tags.write_text(json.dumps(normalized), encoding="utf-8")
        config = coordinator.load_config(root / "config/pipeline.json")
        config["databases"].update(
            posts=str(directory / "posts.sqlite3"), labels=str(directory / "labels.sqlite3"),
            post_shards=2, label_shards=2,
        )
        config["detectors"].update(workers=2, tag_config=str(tags), poll_seconds=0.01)
        config["publishers"].update(workers=2, dry_run=True, poll_seconds=0.01)
        config["metrics"].update(enabled=False, open_browser=False, tag_config=str(tags))
        config["reader"].update(enabled=True, input=None, stream_id="issue18-public-smoke")
        config["supervision"].update(max_restarts=0, poll_seconds=0.01, shutdown_timeout_seconds=3)
        path = directory / "pipeline.json"
        path.write_text(json.dumps(config), encoding="utf-8")
        coordinator.load_config(path)
        evidence["pipeline"] = {
            "post_shards": 2, "label_shards": 2, "detectors": 2, "publishers": 2,
            "dry_run": True, "metrics": False, "endpoints": config["reader"]["endpoints"],
        }
        output = directory / "coordinator.log"
        started = time.monotonic()
        with owned_process(
            [sys.executable, "coordinator.py", "--config", str(path), "--max-events", "100"],
            cwd=root, output=output,
        ) as process:
            try:
                evidence["exit_code"] = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                evidence["reason"] = "wall-clock timeout"
                return evidence
        evidence["elapsed_seconds"] = round(time.monotonic() - started, 3)
        log = output.read_text(encoding="utf-8")
        if (
            evidence["exit_code"] != 0 or "Traceback" in log
            or "reader exited with status 0" not in log
            or re.search(r"exited with status (?!0\b)", log)
        ):
            evidence["reason"] = "unexpected component failure or missing natural reader exit"
            return evidence
        reader = next((
            item for line in log.splitlines() if line.startswith("{")
            for item in [json.loads(line)] if "received" in item and "accepted" in item
        ), {})
        databases = config["databases"]
        posts = ShardedPostQueue(coordinator.configured_post_shard_paths(databases["posts"], 2), migrate=False)
        labels = ShardedLabelQueue(coordinator.configured_label_shard_paths(databases["labels"], 2), migrate=False)
        try:
            post_metrics, label_metrics = posts.metrics(), labels.metrics()
            evidence["reader"] = reader
            evidence["posts"] = {key: post_metrics[key] for key in ("ingested_total", "acknowledged_total", "dead", "available", "leased")}
            evidence["labels"] = {key: label_metrics[key] for key in ("enqueued_total", "published_total", "dead", "available", "leased")}
            if verify_counts(reader, post_metrics, label_metrics):
                evidence["status"] = "verified"
            else:
                evidence["reason"] = "no accepted posts or incomplete durable processing"
        finally:
            posts.close()
            labels.close()
    return evidence


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--commit", required=True, help="source commit used for this run")
    parser.add_argument("--timeout", type=float, default=60)
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("timeout must be positive")
    result = run_smoke(commit=args.commit, timeout=args.timeout)
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "verified" else 1


if __name__ == "__main__":
    raise SystemExit(main())
