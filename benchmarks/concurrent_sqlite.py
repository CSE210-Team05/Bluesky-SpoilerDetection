"""Run a concurrent, synthetic SQLite contention diagnostic in temporary databases.

This is separate from the versioned sequential throughput gate. It never uses
live queues or publishes labels. Example: python -m benchmarks.concurrent_sqlite
"""
from __future__ import annotations

import argparse
import json
import multiprocessing as mp
from pathlib import Path
import queue
import tempfile
import time

from Bluesky_interface.post_fetcher_core.post_fetcher import PostReader
from Bluesky_interface.post_fetcher_interface import PostQueue, PostQueueBusy
from label_publisher.publisher import DryRunLabelClient, process_once as publish_once
from spoiler_interface.spoiler_core.spoiler_detector import load_detector, process_once
from spoiler_interface.spoiler_interface import LabelQueue, SpoilerWorkerInterface


def _reader(path, total, rate, sample_rate, done, errors, results):
    try:
        posts = PostQueue(path)
        reader = PostReader(posts, "concurrent-probe", max_posts_per_second=sample_rate)
        start = time.monotonic()
        for sequence in range(1, total + 1):
            delay = start + (sequence - 1) / rate - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            reader.process_event({"kind": "commit", "time_us": sequence * 1000000,
                "did": "did:plc:probe", "commit": {"operation": "create",
                "collection": "app.bsky.feed.post", "rkey": str(sequence),
                "cid": "bafyreicj3ifoz5ptxfysi6xyqta5gda5cmhglukprnslxj24ian5t245f4",
                "record": {"text": "spoiler" if sequence % 10 == 0 else "ordinary text"}}})
        reader.flush_checkpoint()
        results.put(("reader_elapsed_seconds", round(time.monotonic() - start, 3)))
        posts.close()
    except Exception as error:
        errors.put(("reader", type(error).__name__, str(error)))
    finally:
        done.set()


def _detector(path, label_path, done, detector_done, rules, errors, results):
    try:
        posts, labels = PostQueue(path), LabelQueue(label_path)
        detector = load_detector(rules)
        busy = 0
        with SpoilerWorkerInterface(posts, labels, "detector", label_value=detector.label_value,
                                    detector_version=detector.version) as worker:
            while True:
                try:
                    counts = process_once(worker, detector, batch_size=10)
                except PostQueueBusy:
                    busy += 1
                    time.sleep(0.1)
                    continue
                if not counts["claimed"]:
                    worker.flush()
                    stats = posts.metrics()
                    if done.is_set() and not stats["available"] and not stats["leased"]:
                        break
                    time.sleep(0.01)
        results.put(("detector_busy", busy))
        posts.close()
        labels.close()
    except Exception as error:
        errors.put(("detector", type(error).__name__, str(error)))
    finally:
        detector_done.set()


def _publisher(label_path, detector_done, errors, results):
    try:
        labels = LabelQueue(label_path)
        client = DryRunLabelClient()
        skipped = 0
        while True:
            counts = publish_once(labels, client, "publisher", author_dids=frozenset({"did:plc:approved"}))
            skipped += int(counts.get("skipped", 0))
            if not counts["claimed"]:
                stats = labels.metrics()
                if detector_done.is_set() and not stats["available"] and not stats["leased"]:
                    break
                time.sleep(0.05)
        results.put(("publisher_skipped", skipped))
        labels.close()
    except Exception as error:
        errors.put(("publisher", type(error).__name__, str(error)))


def run(seconds: int, rate: int, rules: str, sample_rate: float | None = None) -> dict:
    """Run a paced synthetic workload and report progress and drained state."""
    if seconds < 1 or rate < 1:
        raise ValueError("seconds and rate must be positive")
    with tempfile.TemporaryDirectory(prefix="sqlite-contention-probe-") as root:
        post_path, label_path = str(Path(root) / "posts.sqlite"), str(Path(root) / "labels.sqlite")
        PostQueue(post_path).close()
        LabelQueue(label_path).close()
        ctx = mp.get_context("spawn")
        reader_done, detector_done = ctx.Event(), ctx.Event()
        errors, results = ctx.Queue(), ctx.Queue()
        children = [ctx.Process(target=_reader, args=(post_path, seconds * rate, rate, sample_rate, reader_done, errors, results)),
                    ctx.Process(target=_detector, args=(post_path, label_path, reader_done, detector_done, rules, errors, results)),
                    ctx.Process(target=_publisher, args=(label_path, detector_done, errors, results))]
        started = time.monotonic()
        for child in children:
            child.start()
        monitor = PostQueue(post_path, migrate=False)
        peak_depth, peak_age = 0, 0.0
        deadline = started + seconds + 60
        stop_reason = None
        try:
            while any(child.is_alive() for child in children) and time.monotonic() < deadline:
                stats = monitor.metrics()
                peak_depth = max(peak_depth, stats["available"] + stats["leased"])
                peak_age = max(peak_age, stats["oldest_job_age_seconds"] or 0.0)
                if peak_age > 60:
                    stop_reason = "oldest post exceeded 60 seconds"
                    break
                time.sleep(1)
            timed_out = any(child.is_alive() for child in children) and stop_reason is None
        finally:
            for child in children:
                if child.is_alive():
                    child.terminate()
                child.join()
        post_stats, cursor = monitor.metrics(), monitor.get_cursor("concurrent-probe")
        monitor.close()
        label_queue = LabelQueue(label_path)
        label_stats = label_queue.metrics()
        label_queue.close()
        failures, outcomes = [], {}
        while True:
            try: failures.append(errors.get_nowait())
            except queue.Empty: break
        while True:
            try:
                key, value = results.get_nowait()
                outcomes[key] = value
            except queue.Empty: break
        return {"requested": seconds * rate, "rate_per_second": rate, "sample_rate": sample_rate,
                "elapsed_seconds": round(time.monotonic() - started, 2), "cursor": cursor,
                "ingested": post_stats["ingested_total"], "classified": post_stats["acknowledged_total"],
                "post_available": post_stats["available"], "post_leased": post_stats["leased"],
                "post_dead": post_stats["dead"], "post_retries": post_stats["retried_total"],
                "labels_enqueued": label_stats["enqueued_total"], "label_available": label_stats["available"],
                "label_leased": label_stats["leased"], "label_dead": label_stats["dead"],
                "peak_post_depth": peak_depth, "peak_post_age_seconds": round(peak_age, 2),
                "outcomes": outcomes, "errors": failures, "timed_out": timed_out, "stop_reason": stop_reason,
                "exit_codes": [child.exitcode for child in children]}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--rate", type=int, default=40)
    parser.add_argument("--rules", default="config/spoiler_tags.json")
    parser.add_argument("--sample-rate", type=float, help="maximum admitted posts per second")
    args = parser.parse_args()
    result = run(args.seconds, args.rate, args.rules, args.sample_rate)
    print(json.dumps(result, indent=2))
    expected = result["requested"]
    return int(result["timed_out"] or result["stop_reason"] is not None or bool(result["errors"]) or any(result["exit_codes"]) or
               (args.sample_rate is None and result["ingested"] != expected) or
               (args.sample_rate is not None and (result["ingested"] < 1 or
                result["ingested"] > args.seconds * args.sample_rate + 1)) or
               result["cursor"] != expected * 1000000 or result["classified"] != result["ingested"] or
               result["post_available"] or result["post_leased"] or result["post_dead"] or
               result["label_available"] or result["label_leased"] or result["label_dead"] or
               result["peak_post_age_seconds"] > 60 or
               result["outcomes"].get("publisher_skipped") != result["labels_enqueued"] or
               result["outcomes"].get("reader_elapsed_seconds", float("inf")) > args.seconds * 1.1 + 2)


if __name__ == "__main__":
    raise SystemExit(main())
