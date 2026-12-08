"""Label publisher worker.

The worker depends on a small client protocol so queue behaviour is the same
for the dry-run client and the live Ozone client. Failure classes raised by a
client (see ``label_publisher.errors``) decide whether a job is retried with
backoff, deferred without spending an attempt, dead-lettered, or whether the
whole publisher stops.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
import os
import re
from pathlib import Path
import socket
import sys
import time
from typing import Callable, Protocol, Sequence

from label_publisher.errors import (
    EXIT_LABELER_REJECTED,
    PermanentPublicationError,
    PublisherHalt,
    RateLimitedPublicationError,
    TransientPublicationError,
)
from spoiler_interface.spoiler_interface import ClaimedLabel, LabelJob, LabelQueue
from Bluesky_interface.post_fetcher_interface import normalize_author_dids


class LabelClient(Protocol):
    def publish(self, job: LabelJob) -> None: ...


@dataclass
class DryRunLabelClient:
    """Constant-memory development client that doesn't publish externally."""

    published_count: int = 0

    def publish(self, job: LabelJob) -> None:
        self.published_count += 1
        print(
            json.dumps(
                {
                    "dry_run_published": self.published_count,
                    "post_uri": job.post_uri,
                    "post_cid": job.post_cid,
                    "label": job.label_value,
                }
            ),
            flush=True,
        )


def _backoff_seconds(
    attempt_count: int,
    base_seconds: float,
    maximum_seconds: float | None,
) -> float:
    if maximum_seconds is None:
        return base_seconds
    exponent = max(0, attempt_count - 1)
    return min(maximum_seconds, base_seconds * (2 ** min(exponent, 30)))


def _defer(
    queue: LabelQueue,
    deliveries: Sequence[ClaimedLabel],
    worker_id: str,
    reason: str,
    delay_seconds: float,
) -> int:
    """Release leased jobs without charging an attempt."""
    deferred = 0
    for delivery in deliveries:
        if queue.retry(
            delivery.job.job_id,
            worker_id,
            reason,
            claim_token=delivery.claim_token,
            delay_seconds=delay_seconds,
            count_attempt=False,
        ):
            deferred += 1
    return deferred


def process_once(
    queue: LabelQueue,
    client: LabelClient,
    worker_id: str,
    *,
    batch_size: int = 10,
    lease_seconds: float = 60.0,
    retry_delay_seconds: float = 5.0,
    max_attempts: int = 5,
    retry_max_seconds: float | None = None,
    per_job_budget_seconds: float | None = None,
    clock: Callable[[], float] = time.time,
    author_dids: frozenset[str] | None = None,
) -> dict[str, float]:
    """Claim one batch and publish it.

    ``retry_max_seconds`` enables exponential backoff for transient failures.
    ``per_job_budget_seconds`` is the worst-case time one publish can take; a
    job is deferred, not attempted, when that budget would outlive its lease,
    because a late acknowledgement is rejected and the job redelivered.
    A ``PublisherHalt`` releases the unfinished batch and propagates.
    """
    claimed = queue.claim(worker_id, limit=batch_size, lease_seconds=lease_seconds)
    counts: dict[str, float] = {
        "claimed": len(claimed),
        "published": 0,
        "failed": 0,
        "dead_lettered": 0,
        "deferred": 0,
        "pause_seconds": 0.0,
    }
    for index, delivery in enumerate(claimed):
        job = delivery.job
        if author_dids is not None:
            match = re.fullmatch(
                r"at://(did:(?:plc|web):[A-Za-z0-9._:%-]+)/app\.bsky\.feed\.post/([A-Za-z0-9._~:-]+)",
                job.post_uri,
            )
            cid_is_valid = re.fullmatch(r"b[a-z2-7]{10,}", job.post_cid) is not None
            if (match is None or match.group(1) not in author_dids
                    or match.group(2) in (".", "..") or not cid_is_valid):
                if queue.skip(job.job_id, worker_id, claim_token=delivery.claim_token):
                    counts["skipped"] = counts.get("skipped", 0) + 1
                continue
        if (
            per_job_budget_seconds is not None
            and clock() + per_job_budget_seconds > delivery.lease_until
        ):
            counts["deferred"] += _defer(
                queue, claimed[index:], worker_id, "lease too short for publication budget", 0.0
            )
            break
        try:
            client.publish(job)
            if not queue.acknowledge(job.job_id, worker_id, claim_token=delivery.claim_token):
                raise RuntimeError("label lease was lost before acknowledgement")
            counts["published"] += 1
        except PublisherHalt as halt:
            _defer(queue, claimed[index:], worker_id, f"publisher halted: {halt.reason}", 0.0)
            raise
        except RateLimitedPublicationError as error:
            delay = error.retry_after_seconds
            if delay is None:
                delay = _backoff_seconds(1, retry_delay_seconds, retry_max_seconds)
            if retry_max_seconds is not None:
                delay = min(delay, retry_max_seconds)
            counts["deferred"] += _defer(queue, claimed[index:], worker_id, str(error), delay)
            counts["pause_seconds"] = delay
            break
        except TransientPublicationError as error:
            delay = _backoff_seconds(delivery.attempt_count, retry_delay_seconds, retry_max_seconds)
            if error.retry_after_seconds is not None:
                delay = max(delay, error.retry_after_seconds)
            queue.retry(
                job.job_id,
                worker_id,
                str(error),
                claim_token=delivery.claim_token,
                delay_seconds=delay,
                max_attempts=max_attempts,
            )
            counts["failed"] += 1
            counts["deferred"] += _defer(queue, claimed[index + 1:], worker_id, str(error), delay)
            counts["pause_seconds"] = delay
            break
        except PermanentPublicationError as error:
            if queue.dead_letter(job.job_id, worker_id, str(error), claim_token=delivery.claim_token):
                counts["dead_lettered"] += 1
            counts["failed"] += 1
        except Exception as error:
            queue.retry(
                job.job_id,
                worker_id,
                str(error),
                claim_token=delivery.claim_token,
                delay_seconds=retry_delay_seconds,
                max_attempts=max_attempts,
            )
            counts["failed"] += 1
    return counts


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run a label publisher worker")
    parser.add_argument("--database", type=Path, default=Path("data/labels.sqlite3"))
    parser.add_argument("--worker-id", default=f"publisher-{socket.gethostname()}")
    parser.add_argument("--batch-size", type=int, default=10)
    parser.add_argument("--poll-seconds", type=float, default=0.5)
    parser.add_argument("--once", action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="print and acknowledge labels without contacting Bluesky",
    )
    mode.add_argument(
        "--live",
        action="store_true",
        help="publish through Ozone; credentials come from the environment",
    )
    parser.add_argument("--publication-scope", choices=("controlled", "unrestricted"))
    parser.add_argument("--allowed-author-did", action="append")
    retry = parser.add_argument_group("retry policy (live mode)")
    retry.add_argument("--lease-seconds", type=float, default=60.0)
    retry.add_argument("--max-attempts", type=int, default=5)
    retry.add_argument("--retry-base-seconds", type=float, default=5.0)
    retry.add_argument("--retry-max-seconds", type=float, default=300.0)
    live = parser.add_argument_group("live labeler (non-secret settings)")
    live.add_argument("--pds-url")
    live.add_argument("--labeler-did")
    live.add_argument("--service-id", default="atproto_labeler")
    live.add_argument("--request-timeout", type=float, default=10.0)
    live.add_argument("--mod-tool-name", default="bluesky-spoiler-detection")
    live.add_argument("--login-min-interval", type=float, default=60.0)
    return parser


def _halt(exit_code: int, reason: str) -> int:
    print(
        json.dumps({"publisher_halt": exit_code, "reason": reason}),
        file=sys.stderr,
        flush=True,
    )
    return exit_code


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if not args.dry_run and not args.live:
        parser.error("choose --dry-run for local verification or --live to publish through Ozone")

    try:
        allowed_dids = normalize_author_dids(args.allowed_author_did)
        if args.live and args.publication_scope is None:
            raise ValueError("live publishing requires --publication-scope")
        if args.publication_scope == "controlled" and allowed_dids is None:
            raise ValueError("controlled publishing requires --allowed-author-did")
        if args.publication_scope != "controlled" and allowed_dids is not None:
            raise ValueError("allowed authors require controlled publishing")
        if args.dry_run and args.publication_scope:
            raise ValueError("publication scope is only valid with --live")
    except ValueError as error:
        parser.error(str(error))

    queue = LabelQueue(args.database)
    client: LabelClient
    options: dict[str, float | int | None] = {}
    if args.dry_run:
        client = DryRunLabelClient()
    else:
        # Imported lazily so the dry-run path keeps its original dependencies.
        from label_publisher.ozone_client import (  # pylint: disable=import-outside-toplevel
            LiveLabelerSettings,
            OzoneLabelClient,
            credentials_from_environment,
        )

        try:
            settings = LiveLabelerSettings.from_config(
                {
                    "pds_url": args.pds_url or "",
                    "labeler_did": args.labeler_did or "",
                    "service_id": args.service_id,
                    "request_timeout_seconds": args.request_timeout,
                    "mod_tool_name": args.mod_tool_name,
                    "login_min_interval_seconds": args.login_min_interval,
                }
            )
            identifier, password = credentials_from_environment(os.environ)
            budget = settings.worst_case_publish_seconds
            if args.batch_size * budget >= args.lease_seconds:
                raise ValueError(
                    f"batch size {args.batch_size} x worst-case publish {budget:g}s "
                    f"must be shorter than the {args.lease_seconds:g}s lease"
                )
        except ValueError as error:
            return _halt(EXIT_LABELER_REJECTED, str(error))
        client = OzoneLabelClient(settings, identifier=identifier, password=password)
        options = {
            "lease_seconds": args.lease_seconds,
            "max_attempts": args.max_attempts,
            "retry_delay_seconds": args.retry_base_seconds,
            "retry_max_seconds": args.retry_max_seconds,
            "per_job_budget_seconds": budget,
        }

    while True:
        try:
            counts = process_once(
                queue,
                client,
                args.worker_id,
                batch_size=args.batch_size,
                author_dids=allowed_dids,
                **options,  # type: ignore[arg-type]
            )
        except PublisherHalt as halt:
            return _halt(halt.exit_code, halt.reason)
        if counts.get("skipped", 0):
            print(json.dumps({"controlled_skipped": counts["skipped"]}), flush=True)
        if args.once:
            print(json.dumps(counts))
            return 0
        if counts["pause_seconds"] > 0:
            time.sleep(float(counts["pause_seconds"]))
        elif counts["claimed"] == 0:
            time.sleep(args.poll_seconds)


if __name__ == "__main__":
    raise SystemExit(main())
