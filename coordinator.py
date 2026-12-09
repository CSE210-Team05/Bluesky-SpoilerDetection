"""Process supervisor for the complete spoiler detection pipeline."""

from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import json
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
from typing import Any, Mapping, Sequence
from urllib.request import urlopen
import webbrowser

try:
    import fcntl
except ImportError:  # Windows has no POSIX flock.
    fcntl = None

from Bluesky_interface.post_fetcher_interface import (
    PostQueue,
    ShardedPostQueue,
    configured_post_shard_paths,
    normalize_author_dids,
    normalize_max_posts_per_second,
    rectify_post_shards,
)
from label_publisher.errors import PUBLISHER_HALT_EXIT_CODES
from label_publisher.ozone_client import LiveLabelerSettings, credentials_from_environment
from spoiler_interface.rules import load_rules
from spoiler_interface.spoiler_interface import (
    LabelQueue,
    ShardedLabelQueue,
    configured_label_shard_paths,
    rectify_label_shards,
)


PROJECT_ROOT = Path(__file__).resolve().parent
PUBLISHER_GROUP = "publisher"
DEFAULT_STATUS_FILE = "data/supervisor-status.json"
_LABEL_VALUE_PATTERN = re.compile(r"^[a-z-]+$")


@dataclass(frozen=True, slots=True)
class ComponentSpec:
    name: str
    command: tuple[str, ...]
    restart: bool = True
    is_reader: bool = False
    critical: bool = False
    readiness_url: str | None = None
    startup_timeout_seconds: float = 0.0
    readiness_statuses: tuple[str, ...] = ("active",)
    open_in_browser: bool = False
    group: str | None = None


@dataclass(frozen=True, slots=True)
class LivePublisherPolicy:
    """Validated settings for live publication."""

    settings: LiveLabelerSettings
    batch_size: int
    max_workers: int
    lease_seconds: float
    max_attempts: int
    retry_base_seconds: float
    retry_max_seconds: float


def publishing_scope(publishers: dict[str, Any]) -> tuple[str, frozenset[str] | None]:
    """Validate explicit publication scope; old live flags cannot enable publication."""
    mode = publishers.get("mode", "dry-run")
    if mode not in ("dry-run", "controlled", "unrestricted"):
        raise ValueError("publishers.mode must be dry-run, controlled, or unrestricted")
    if "dry_run" in publishers:
        if publishers["dry_run"] is not True or "mode" in publishers:
            raise ValueError("replace publishers.dry_run with publishers.mode")
    if "allow_public_labeling" in publishers:
        raise ValueError("replace publishers.allow_public_labeling with publishers.mode")
    raw = publishers.get("author_dids")
    dids = normalize_author_dids(raw)
    if mode == "controlled" and dids is None:
        raise ValueError("publishers.author_dids is required in controlled mode")
    if mode != "controlled" and "author_dids" in publishers:
        raise ValueError("publishers.author_dids is only valid in controlled mode")
    return mode, dids


def live_publisher_policy(config: dict[str, Any]) -> LivePublisherPolicy | None:
    """Validate live publishing settings; ``None`` when publishing is dry-run.

    Live mode keeps the publisher pool small because every publisher process
    logs in to the labeler account separately, and the account's login budget
    is limited. It also keeps each claimed batch inside its lease.
    """
    publishers = config["publishers"]
    mode, _ = publishing_scope(publishers)
    if mode == "dry-run" or int(publishers.get("workers", 0)) == 0:
        return None
    raw_live = publishers.get("live")
    settings = LiveLabelerSettings.from_config(raw_live)
    assert isinstance(raw_live, dict)
    policy = LivePublisherPolicy(
        settings=settings,
        batch_size=raw_live.get("batch_size", 1),
        max_workers=raw_live.get("max_workers", 1),
        lease_seconds=float(publishers.get("lease_seconds", 60.0)),
        max_attempts=publishers.get("max_attempts", 8),
        retry_base_seconds=float(publishers.get("retry_base_seconds", 5.0)),
        retry_max_seconds=float(publishers.get("retry_max_seconds", 300.0)),
    )
    for name, value in (
        ("publishers.live.batch_size", policy.batch_size),
        ("publishers.live.max_workers", policy.max_workers),
        ("publishers.max_attempts", policy.max_attempts),
    ):
        if not isinstance(value, int) or isinstance(value, bool) or value < 1:
            raise ValueError(f"{name} must be a positive integer")
    if int(publishers["workers"]) > policy.max_workers:
        raise ValueError(
            f"publishers.workers ({publishers['workers']}) exceeds "
            f"publishers.live.max_workers ({policy.max_workers}); each live publisher "
            "logs in separately. Lower publishers.workers and databases.label_shards."
        )
    worst_case = policy.batch_size * settings.worst_case_publish_seconds
    if worst_case >= policy.lease_seconds:
        raise ValueError(
            f"publishers.live.batch_size ({policy.batch_size}) x worst-case publish "
            f"({settings.worst_case_publish_seconds:g}s) must be shorter than "
            f"publishers.lease_seconds ({policy.lease_seconds:g}s)"
        )
    if policy.retry_base_seconds <= 0 or policy.retry_max_seconds < policy.retry_base_seconds:
        raise ValueError(
            "publishers.retry_base_seconds must be positive and not exceed retry_max_seconds"
        )
    tag_config = config["detectors"].get("tag_config", "config/spoiler_tags.json")
    label_value = load_rules(_path_argument(tag_config)).label_value
    if not _LABEL_VALUE_PATTERN.match(label_value) or len(label_value.encode()) > 128:
        raise ValueError(
            f"label value {label_value!r} must match ^[a-z-]+$ and be at most 128 bytes"
        )
    return policy


def reader_reads_live_stream(
    config: dict[str, Any],
    input_override: str | Path | None = None,
) -> bool:
    """Whether the reader would subscribe to public Jetstream (no replay file)."""
    reader = config["reader"]
    if not reader.get("enabled", True):
        return False
    configured_input = input_override if input_override is not None else reader.get("input")
    return not configured_input and bool(reader.get("endpoints") or reader.get("endpoint"))


def validate_labeling_scope(
    config: dict[str, Any],
    input_override: str | Path | None = None,
) -> None:
    """Validate publication scope independently of the input source."""
    rate = normalize_max_posts_per_second(config["reader"].get("max_posts_per_second"))
    if rate is not None and not reader_reads_live_stream(config, input_override):
        raise ValueError("reader.max_posts_per_second requires live Jetstream input")
    normalize_author_dids(config["reader"].get("author_dids"))
    publishing_scope(config["publishers"])


def validate_live_environment(
    config: dict[str, Any],
    environ: Mapping[str, str] | None = None,
) -> None:
    """Require live credentials to be present without reading them into logs."""
    if live_publisher_policy(config) is None:
        return
    credentials_from_environment(os.environ if environ is None else environ)


@dataclass(frozen=True, slots=True)
class SupervisionSettings:
    poll_seconds: float = 0.5
    restart_delay_seconds: float = 1.0
    max_restarts: int = 5
    shutdown_timeout_seconds: float = 5.0


def load_config(path: str | Path) -> dict[str, Any]:
    with Path(path).open(encoding="utf-8") as source:
        config = json.load(source)
    if not isinstance(config, dict):
        raise ValueError("pipeline config must be a JSON object")

    for section in ("databases", "reader", "detectors", "publishers", "metrics"):
        if not isinstance(config.get(section), dict):
            raise ValueError(f"pipeline config is missing the {section!r} object")

    for pool in ("detectors", "publishers"):
        workers = config[pool].get("workers")
        if not isinstance(workers, int) or workers < 0:
            raise ValueError(f"{pool}.workers must be a non-negative integer")
    post_shards = config["databases"].get("post_shards", 1)
    if not isinstance(post_shards, int) or post_shards < 1:
        raise ValueError("databases.post_shards must be a positive integer")
    detector_workers = int(config["detectors"]["workers"])
    if detector_workers > 0 and post_shards > detector_workers:
        raise ValueError(
            "databases.post_shards cannot exceed detectors.workers; every shard "
            "requires at least one detector"
        )
    label_shards = config["databases"].get("label_shards", 1)
    if not isinstance(label_shards, int) or label_shards < 1:
        raise ValueError("databases.label_shards must be a positive integer")
    publisher_workers = int(config["publishers"]["workers"])
    if publisher_workers > 0 and label_shards > publisher_workers:
        raise ValueError(
            "databases.label_shards cannot exceed publishers.workers; every shard "
            "requires at least one publisher"
        )
    tag_config = config["detectors"].get("tag_config", "config/spoiler_tags.json")
    load_rules(_path_argument(tag_config))
    live_publisher_policy(config)
    normalize_author_dids(config["reader"].get("author_dids"))
    normalize_max_posts_per_second(config["reader"].get("max_posts_per_second"))
    publishing_scope(config["publishers"])
    return config


def status_file_path(config: dict[str, Any]) -> Path:
    raw = config.get("supervision", {}).get("status_file", DEFAULT_STATUS_FILE)
    return Path(_path_argument(raw))


def _path_argument(value: str | Path) -> str:
    path = Path(value)
    return str(path if path.is_absolute() else PROJECT_ROOT / path)


def build_component_specs(
    config: dict[str, Any],
    *,
    python_executable: str = sys.executable,
    input_override: str | Path | None = None,
    max_events_override: int | None = None,
    post_database_paths: Sequence[str | Path] | None = None,
    label_database_paths: Sequence[str | Path] | None = None,
) -> list[ComponentSpec]:
    databases = config["databases"]
    post_database_base = Path(_path_argument(databases["posts"]))
    post_databases = [
        str(path)
        for path in (
            post_database_paths
            if post_database_paths is not None
            else configured_post_shard_paths(
                post_database_base,
                int(databases.get("post_shards", 1)),
            )
        )
    ]
    label_database_base = Path(_path_argument(databases["labels"]))
    label_databases = [
        str(path)
        for path in (
            label_database_paths
            if label_database_paths is not None
            else configured_label_shard_paths(
                label_database_base,
                int(databases.get("label_shards", 1)),
            )
        )
    ]
    specs: list[ComponentSpec] = []

    metrics = config["metrics"]
    if metrics.get("enabled", True):
        command = [
            python_executable,
            "-m",
            "metrics.gateway",
            "--config",
            _path_argument(metrics.get("tag_config", "config/spoiler_tags.json")),
            "--dashboard-directory",
            _path_argument(metrics.get("dashboard_directory", "docs")),
            "--host",
            str(metrics.get("host", "127.0.0.1")),
            "--port",
            str(metrics.get("port", 8765)),
            "--window-seconds",
            str(metrics.get("window_seconds", 300)),
            "--detector-workers",
            str(config["detectors"]["workers"]),
            "--publisher-workers",
            str(config["publishers"]["workers"]),
            "--live-rate-window-seconds",
            str(metrics.get("live_rate_window_seconds", 10)),
            "--caught-up-lag-seconds",
            str(metrics.get("caught_up_lag_seconds", 10)),
            "--supervisor-status",
            str(status_file_path(config)),
        ]
        for post_database in post_databases:
            command.extend(("--post-database", post_database))
        for label_database in label_databases:
            command.extend(("--label-database", label_database))
        specs.append(
            ComponentSpec(
                name="metrics",
                command=tuple(command),
                restart=False,
                critical=True,
                readiness_url=(
                    f"http://{metrics.get('host', '127.0.0.1')}:"
                    f"{metrics.get('port', 8765)}/health"
                ),
                startup_timeout_seconds=float(metrics.get("startup_timeout_seconds", 60)),
                open_in_browser=bool(metrics.get("open_browser", True)),
            )
        )

    detectors = config["detectors"]
    for index in range(int(detectors["workers"])):
        post_database = post_databases[index % len(post_databases)]
        command = [
            python_executable,
            "-m",
            "spoiler_interface.spoiler_core.spoiler_detector",
            "--post-database",
            post_database,
            "--config",
            _path_argument(detectors.get("tag_config", "config/spoiler_tags.json")),
            "--worker-id",
            f"detector-{index + 1}",
            "--batch-size",
            str(detectors.get("batch_size", 10)),
            "--write-buffer-size",
            str(detectors.get("write_buffer_size", 100)),
            "--poll-seconds",
            str(detectors.get("poll_seconds", 0.5)),
        ]
        for label_database in label_databases:
            command.extend(("--label-database", label_database))
        specs.append(
            ComponentSpec(
                name=f"detector-{index + 1}",
                command=tuple(command),
            )
        )

    publishers = config["publishers"]
    validate_labeling_scope(config, input_override)
    live = live_publisher_policy(config)
    if live is None:
        mode_arguments = ["--dry-run"]
        batch_size = publishers.get("batch_size", 10)
    else:
        # Only non-secret settings travel on the command line, which other
        # local users can read; credentials are inherited from the environment.
        mode, allowed_dids = publishing_scope(publishers)
        mode_arguments = [
            "--live",
            "--publication-scope", mode,
            "--pds-url", live.settings.pds_url,
            "--labeler-did", live.settings.labeler_did,
            "--service-id", live.settings.service_id,
            "--request-timeout", str(live.settings.request_timeout_seconds),
            "--mod-tool-name", live.settings.mod_tool_name,
            "--login-min-interval", str(live.settings.login_min_interval_seconds),
            "--lease-seconds", str(live.lease_seconds),
            "--max-attempts", str(live.max_attempts),
            "--retry-base-seconds", str(live.retry_base_seconds),
            "--retry-max-seconds", str(live.retry_max_seconds),
        ]
        for did in sorted(allowed_dids or ()):
            mode_arguments.extend(("--allowed-author-did", did))
        batch_size = live.batch_size
    for index in range(int(publishers["workers"])):
        label_database = label_databases[index % len(label_databases)]
        command = [
            python_executable,
            "-m",
            "label_publisher.publisher",
            "--database",
            label_database,
            "--worker-id",
            f"publisher-{index + 1}",
            "--batch-size",
            str(batch_size),
            "--poll-seconds",
            str(publishers.get("poll_seconds", 0.5)),
            *mode_arguments,
        ]
        specs.append(
            ComponentSpec(
                name=f"publisher-{index + 1}",
                command=tuple(command),
                group=PUBLISHER_GROUP,
            )
        )

    reader = config["reader"]
    if reader.get("enabled", True):
        command = [
            python_executable,
            "-m",
            "Bluesky_interface.post_fetcher_core.post_fetcher",
            "--stream-id",
            str(reader.get("stream_id", "jetstream-jsonl")),
        ]
        for post_database in post_databases:
            command.extend(("--database", post_database))
        configured_input = input_override if input_override is not None else reader.get("input")
        max_rate = normalize_max_posts_per_second(reader.get("max_posts_per_second"))
        if max_rate is not None:
            command.extend(("--max-posts-per-second", str(max_rate)))
        author_dids = normalize_author_dids(reader.get("author_dids"))
        for author_did in sorted(author_dids or ()):
            command.extend(("--author-did", author_did))
        if configured_input:
            command.extend(("--input", _path_argument(configured_input)))
        elif reader.get("endpoints") or reader.get("endpoint"):
            configured_endpoints = reader.get("endpoints")
            if configured_endpoints is None:
                configured_endpoints = [reader["endpoint"]]
            if not isinstance(configured_endpoints, list) or not configured_endpoints:
                raise ValueError("reader.endpoints must be a non-empty array")
            for endpoint in configured_endpoints:
                command.extend(("--endpoint", str(endpoint)))
            command.extend(
                (
                    "--collection",
                    str(reader.get("collection", "app.bsky.feed.post")),
                    "--open-timeout",
                    str(reader.get("open_timeout", 10)),
                    "--ping-interval",
                    str(reader.get("ping_interval", 20)),
                    "--ping-timeout",
                    str(reader.get("ping_timeout", 20)),
                    "--idle-timeout",
                    str(reader.get("idle_timeout_seconds", 30)),
                    "--max-message-bytes",
                    str(reader.get("max_message_bytes", 4 * 1024 * 1024)),
                )
            )
            max_events = (
                max_events_override
                if max_events_override is not None
                else reader.get("max_events")
            )
            if max_events is not None:
                command.extend(("--max-events", str(max_events)))
        specs.append(
            ComponentSpec(
                name="reader",
                command=tuple(command),
                restart=False,
                is_reader=True,
            )
        )
    return specs


def load_supervision_settings(config: dict[str, Any]) -> SupervisionSettings:
    raw = config.get("supervision", {})
    return SupervisionSettings(
        poll_seconds=float(raw.get("poll_seconds", 0.5)),
        restart_delay_seconds=float(raw.get("restart_delay_seconds", 1.0)),
        max_restarts=int(raw.get("max_restarts", 5)),
        shutdown_timeout_seconds=float(raw.get("shutdown_timeout_seconds", 5.0)),
    )


class Coordinator:
    def __init__(
        self,
        specs: Sequence[ComponentSpec],
        *,
        post_queue: PostQueue | ShardedPostQueue,
        label_queue: LabelQueue | ShardedLabelQueue,
        settings: SupervisionSettings,
        status_path: Path | None = None,
    ):
        self.specs = {spec.name: spec for spec in specs}
        self.post_queue = post_queue
        self.label_queue = label_queue
        self.settings = settings
        self.status_path = status_path
        self.processes: dict[str, subprocess.Popen[bytes]] = {}
        self.restart_counts: dict[str, int] = {name: 0 for name in self.specs}
        self.stop_requested = False
        self.reader_finished = False
        self.halted_groups: dict[str, dict[str, Any]] = {}

    def request_stop(self, signum: int, _frame: object) -> None:
        print(f"[coordinator] received signal {signum}; shutting down", flush=True)
        self.stop_requested = True

    def _write_status(self) -> None:
        """Publish supervision state for the read-only metrics gateway."""
        if self.status_path is None:
            return
        publishers = self.halted_groups.get(PUBLISHER_GROUP, {"state": "running"})
        payload = {"publishers": publishers}
        self.status_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.status_path.with_name(f".{self.status_path.name}.{os.getpid()}.tmp")
        temporary.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
        temporary.replace(self.status_path)

    @staticmethod
    def _signal_stop(process: subprocess.Popen[bytes]) -> None:
        if os.name == "nt":
            process.send_signal(signal.CTRL_BREAK_EVENT)
        else:
            process.terminate()

    def _halt_group(self, group: str, component: str, exit_code: int) -> None:
        """Stop one worker group without restarting it; others keep running.

        Publishers stop on credential, permission, endpoint, or login-rate
        failures. Restarting them would log in again and could exhaust the
        labeler account's login budget, so the reader and detectors keep
        filling the durable label queue until an operator fixes the cause.
        """
        reason = PUBLISHER_HALT_EXIT_CODES.get(exit_code, f"exit status {exit_code}")
        self.halted_groups[group] = {
            "state": "halted",
            "component": component,
            "exit_code": exit_code,
            "reason": reason,
            "halted_at": datetime.now(timezone.utc).isoformat(),
        }
        print(
            f"[coordinator] {group}s halted by {component} (exit {exit_code}): {reason}; "
            "labels remain queued. Fix the labeler configuration and restart the "
            "coordinator. See the publisher's stderr for details.",
            file=sys.stderr,
            flush=True,
        )
        peers = [
            (name, process)
            for name, process in self.processes.items()
            if self.specs[name].group == group
        ]
        for name, process in peers:
            del self.processes[name]
            if process.poll() is None:
                self._signal_stop(process)
        deadline = time.monotonic() + self.settings.shutdown_timeout_seconds
        for _name, process in peers:
            try:
                process.wait(timeout=max(0.0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        self._write_status()

    def _post_queue_drained(self) -> bool:
        post_metrics = self.post_queue.metrics()
        return int(post_metrics["available"]) + int(post_metrics["leased"]) == 0

    def _start(self, spec: ComponentSpec) -> None:
        creationflags = (
            subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
        )
        process = subprocess.Popen(
            spec.command,
            cwd=PROJECT_ROOT,
            creationflags=creationflags,
        )
        self.processes[spec.name] = process
        print(f"[coordinator] started {spec.name} pid={process.pid}", flush=True)

    def _wait_until_ready(self, spec: ComponentSpec) -> bool:
        if spec.readiness_url is None:
            return True
        process = self.processes[spec.name]
        deadline = time.monotonic() + spec.startup_timeout_seconds
        while time.monotonic() < deadline and not self.stop_requested:
            return_code = process.poll()
            if return_code is not None:
                print(
                    f"[coordinator] {spec.name} failed during startup with status {return_code}",
                    file=sys.stderr,
                    flush=True,
                )
                return False
            try:
                with urlopen(spec.readiness_url, timeout=0.5) as response:
                    payload = json.load(response)
                if payload.get("status") in spec.readiness_statuses:
                    print(f"[coordinator] {spec.name} is ready", flush=True)
                    dashboard_url = payload.get("dashboard_url")
                    if isinstance(dashboard_url, str):
                        print(
                            f"[coordinator] local dashboard: {dashboard_url}",
                            flush=True,
                        )
                        if spec.open_in_browser:
                            try:
                                opened = webbrowser.open(dashboard_url, new=2)
                            except (OSError, webbrowser.Error) as error:
                                print(
                                    f"[coordinator] could not open dashboard: {error}",
                                    file=sys.stderr,
                                    flush=True,
                                )
                            else:
                                if not opened:
                                    print(
                                        "[coordinator] no browser accepted the dashboard URL; "
                                        "open it manually",
                                        file=sys.stderr,
                                        flush=True,
                                    )
                    return True
            except (OSError, ValueError):
                pass
            time.sleep(0.1)
        print(
            f"[coordinator] {spec.name} did not become ready within "
            f"{spec.startup_timeout_seconds:g}s",
            file=sys.stderr,
            flush=True,
        )
        return False

    def _queues_are_drained(self) -> bool:
        post_metrics = self.post_queue.metrics()
        label_metrics = self.label_queue.metrics()
        post_depth = int(post_metrics["available"]) + int(post_metrics["leased"])
        label_depth = int(label_metrics["available"]) + int(label_metrics["leased"])
        return post_depth == 0 and label_depth == 0

    def run(self) -> int:
        previous_handlers: dict[int, Any] = {}
        for signum in (signal.SIGINT, signal.SIGTERM):
            previous_handlers[signum] = signal.getsignal(signum)
            signal.signal(signum, self.request_stop)

        try:
            self._write_status()
            for spec in self.specs.values():
                self._start(spec)
                if not self._wait_until_ready(spec):
                    return self.processes[spec.name].poll() or 1

            while not self.stop_requested:
                for name, process in list(self.processes.items()):
                    if name not in self.processes:
                        # Removed while halting its group earlier in this pass.
                        continue
                    return_code = process.poll()
                    if return_code is None:
                        continue
                    del self.processes[name]
                    spec = self.specs[name]
                    print(
                        f"[coordinator] {name} exited with status {return_code}",
                        flush=True,
                    )

                    if spec.critical:
                        print(
                            f"[coordinator] critical component {name} stopped; refusing to run",
                            file=sys.stderr,
                            flush=True,
                        )
                        return return_code or 1

                    if spec.is_reader:
                        if return_code != 0:
                            return return_code
                        self.reader_finished = True
                        continue

                    if spec.group is not None and spec.group in self.halted_groups:
                        continue
                    if (
                        spec.group == PUBLISHER_GROUP
                        and return_code in PUBLISHER_HALT_EXIT_CODES
                    ):
                        self._halt_group(spec.group, name, return_code)
                        continue

                    if spec.restart and not self.stop_requested:
                        self.restart_counts[name] += 1
                        if self.restart_counts[name] > self.settings.max_restarts:
                            print(
                                f"[coordinator] {name} exceeded restart limit",
                                file=sys.stderr,
                                flush=True,
                            )
                            return return_code or 1
                        time.sleep(self.settings.restart_delay_seconds)
                        self._start(spec)

                publishers_halted = self.halted_groups.get(PUBLISHER_GROUP)
                if (
                    self.reader_finished
                    and publishers_halted is not None
                    and self._post_queue_drained()
                ):
                    print(
                        "[coordinator] reader finished and detection drained, but "
                        "publishers are halted; the label backlog remains queued",
                        file=sys.stderr,
                        flush=True,
                    )
                    return int(publishers_halted["exit_code"])
                if self.reader_finished and self._queues_are_drained():
                    print("[coordinator] reader finished and queues are drained", flush=True)
                    return 0
                if not self.processes and not self.reader_finished:
                    return 0
                time.sleep(self.settings.poll_seconds)
            return 0
        finally:
            self.shutdown()
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)

    def shutdown(self) -> None:
        running = [process for process in self.processes.values() if process.poll() is None]
        for process in running:
            self._signal_stop(process)

        deadline = time.monotonic() + self.settings.shutdown_timeout_seconds
        for process in running:
            remaining = max(0.0, deadline - time.monotonic())
            try:
                process.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                process.kill()
        for process in running:
            if process.poll() is None:
                process.wait()
        self.processes.clear()


@contextmanager
def queue_locks(paths: Sequence[Path]):
    """Hold one persistent advisory lock per logical queue on local disk."""
    if fcntl is None:
        raise RuntimeError("queue locking requires Linux or macOS")
    lock_paths = sorted({Path(str(path.resolve()) + ".lock") for path in paths})
    with ExitStack() as stack:
        for lock_path in lock_paths:
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            lock_file = stack.enter_context(lock_path.open("a+", encoding="utf-8"))
            try:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise RuntimeError(f"queue lock is already held: {lock_path}") from error
        yield

def _run_pipeline(config: dict[str, Any], args: argparse.Namespace) -> int:
    databases = config["databases"]
    post_database_base = Path(_path_argument(databases["posts"]))
    print(
        "[coordinator] rectifying post queue for "
        f"{int(databases.get('post_shards', 1))} shard(s)",
        flush=True,
    )
    post_databases = rectify_post_shards(
        post_database_base,
        int(databases.get("post_shards", 1)),
    )
    print(
        f"[coordinator] post queue ready across {len(post_databases)} shard(s)",
        flush=True,
    )
    label_database_base = Path(_path_argument(databases["labels"]))
    print(
        "[coordinator] rectifying label queue for "
        f"{int(databases.get('label_shards', 1))} shard(s)",
        flush=True,
    )
    label_databases = rectify_label_shards(
        label_database_base,
        int(databases.get("label_shards", 1)),
    )
    print(
        f"[coordinator] label queue ready across {len(label_databases)} shard(s)",
        flush=True,
    )
    specs = build_component_specs(
        config,
        input_override=args.input,
        max_events_override=args.max_events,
        post_database_paths=post_databases,
        label_database_paths=label_databases,
    )
    coordinator = Coordinator(
        specs,
        post_queue=ShardedPostQueue(post_databases, migrate=False),
        label_queue=ShardedLabelQueue(label_databases, migrate=False),
        settings=load_supervision_settings(config),
        status_path=status_file_path(config),
    )
    return coordinator.run()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Start and supervise the spoiler pipeline")
    parser.add_argument("--config", type=Path, default=Path("config/pipeline.json"))
    parser.add_argument("--input", type=Path, help="override reader JSON Lines input")
    parser.add_argument(
        "--max-events",
        type=int,
        help="live smoke test: stop after this many Jetstream messages",
    )
    args = parser.parse_args(argv)

    try:
        config = load_config(args.config)
        validate_labeling_scope(config, args.input)
        validate_live_environment(config)
    except (OSError, ValueError) as error:
        print(f"[coordinator] {error}", file=sys.stderr, flush=True)
        return 2
    databases = config["databases"]
    paths = [Path(_path_argument(databases[name])) for name in ("posts", "labels")]
    with ExitStack() as stack:
        try:
            stack.enter_context(queue_locks(paths))
        except (OSError, RuntimeError) as error:
            print(f"[coordinator] queue lock error: {error}", file=sys.stderr, flush=True)
            return 2
        return _run_pipeline(config, args)


if __name__ == "__main__":
    raise SystemExit(main())
