"""Coordinator validation and supervision for live label publishing."""

from __future__ import annotations

import json
from pathlib import Path
import sys
from typing import Any

import pytest

import coordinator
from label_publisher.errors import EXIT_LABELER_REJECTED, EXIT_LOGIN_RATE_LIMITED
from metrics.snapshot import build_snapshot, load_supervisor_status
from spoiler_interface.spoiler_interface import LabelQueue
from Bluesky_interface.post_fetcher_interface import PostQueue


SECRET = "coordinator-secret-sentinel"


def _config(tmp_path: Path, **publisher_overrides: Any) -> dict[str, Any]:
    publishers: dict[str, Any] = {
        "workers": 1,
        "dry_run": False,
        "live": {
            "pds_url": "https://pds.example.test",
            "labeler_did": "did:plc:ozonelabeler",
        },
    }
    publishers.update(publisher_overrides)
    return {
        "databases": {
            "posts": str(tmp_path / "posts.sqlite3"),
            "labels": str(tmp_path / "labels.sqlite3"),
            "post_shards": 1,
            "label_shards": 1,
        },
        "reader": {"enabled": False},
        "detectors": {"workers": 1, "tag_config": str(tmp_path / "tags.json")},
        "publishers": publishers,
        "metrics": {"enabled": False},
        "supervision": {"status_file": str(tmp_path / "status.json")},
    }


@pytest.fixture(autouse=True)
def _tags(tmp_path: Path) -> None:
    (tmp_path / "tags.json").write_text(
        json.dumps({"label_value": "spoiler", "tags": ["spoiler"]}), encoding="utf-8"
    )


def test_dry_run_and_idle_publishers_need_no_live_settings(tmp_path: Path) -> None:
    assert coordinator.live_publisher_policy(_config(tmp_path, dry_run=True, live=None)) is None
    assert coordinator.live_publisher_policy(_config(tmp_path, workers=0, live=None)) is None


def test_missing_dry_run_stays_simulated_even_with_live_settings(tmp_path: Path) -> None:
    config = _config(tmp_path)
    del config["publishers"]["dry_run"]
    config_path = tmp_path / "missing-mode.json"
    config_path.write_text(json.dumps(config), encoding="utf-8")

    loaded = coordinator.load_config(config_path)
    coordinator.validate_live_environment(loaded, {})
    command = next(
        spec.command
        for spec in coordinator.build_component_specs(loaded, python_executable="python-test")
        if spec.name == "publisher-1"
    )
    assert "--dry-run" in command
    assert "--live" not in command


@pytest.mark.parametrize("value", [None, "false", 0, 1])
def test_dry_run_rejects_non_boolean_values(tmp_path: Path, value: Any) -> None:
    config = _config(tmp_path, dry_run=value)
    with pytest.raises(ValueError, match="publishers.dry_run must be a boolean"):
        coordinator.live_publisher_policy(config)


def test_live_policy_defaults_to_one_worker_and_batch_of_one(tmp_path: Path) -> None:
    policy = coordinator.live_publisher_policy(_config(tmp_path))
    assert policy is not None
    assert (policy.batch_size, policy.max_workers) == (1, 1)
    assert policy.batch_size * policy.settings.worst_case_publish_seconds < policy.lease_seconds


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"live": None}, "publishers.live must be an object"),
        ({"live": {"pds_url": "https://pds.example.test", "labeler_did": "did:plc:REPLACE_ME"}}, "labeler_did"),
        ({"workers": 2}, "max_workers"),
        (
            {"live": {"pds_url": "https://p.test", "labeler_did": "did:plc:x", "batch_size": 2}},
            "lease",
        ),
        (
            {"live": {"pds_url": "https://p.test", "labeler_did": "did:plc:x", "request_timeout_seconds": 15}},
            "lease",
        ),
        ({"live": {"pds_url": "https://p.test", "labeler_did": "did:plc:x", "batch_size": 0}}, "batch_size"),
        ({"max_attempts": 0}, "max_attempts"),
        ({"retry_base_seconds": 10, "retry_max_seconds": 5}, "retry_base_seconds"),
    ],
)
def test_live_policy_rejects_unsafe_settings(
    tmp_path: Path, overrides: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        coordinator.live_publisher_policy(_config(tmp_path, **overrides))


def test_live_policy_allows_raising_the_worker_limit_explicitly(tmp_path: Path) -> None:
    config = _config(
        tmp_path,
        workers=2,
        live={"pds_url": "https://p.test", "labeler_did": "did:plc:x", "max_workers": 2},
    )
    assert coordinator.live_publisher_policy(config) is not None


def test_live_policy_rejects_invalid_label_values(tmp_path: Path) -> None:
    (tmp_path / "tags.json").write_text(
        json.dumps({"label_value": "Spoiler!", "tags": ["spoiler"]}), encoding="utf-8"
    )
    with pytest.raises(ValueError, match="label value"):
        coordinator.live_publisher_policy(_config(tmp_path))


def test_load_config_validates_live_settings(tmp_path: Path) -> None:
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps(_config(tmp_path, workers=3)), encoding="utf-8")
    with pytest.raises(ValueError, match="max_workers"):
        coordinator.load_config(path)


def test_live_environment_names_missing_variables_only(tmp_path: Path) -> None:
    config = _config(tmp_path)
    with pytest.raises(ValueError, match="SPOILER_LABELER_IDENTIFIER"):
        coordinator.validate_live_environment(config, {})
    coordinator.validate_live_environment(
        config,
        {"SPOILER_LABELER_IDENTIFIER": "bot.test", "SPOILER_LABELER_APP_PASSWORD": SECRET},
    )
    coordinator.validate_live_environment(_config(tmp_path, dry_run=True), {})


def test_coordinator_main_refuses_live_start_without_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("SPOILER_LABELER_IDENTIFIER", raising=False)
    monkeypatch.delenv("SPOILER_LABELER_APP_PASSWORD", raising=False)
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps(_config(tmp_path)), encoding="utf-8")

    assert coordinator.main(["--config", str(path)]) == 2
    assert "SPOILER_LABELER_APP_PASSWORD" in capsys.readouterr().err
    assert not (tmp_path / "posts.sqlite3.shards.json").exists(), "nothing starts"


LIVE_READER = {"enabled": True, "endpoints": ["wss://jetstream.example.test/subscribe"]}


def _live_stream_config(tmp_path: Path, **reader_overrides: Any) -> dict[str, Any]:
    config = _config(tmp_path)
    config["reader"] = {**LIVE_READER, **reader_overrides}
    return config


def test_live_publishing_from_live_jetstream_requires_a_scope(tmp_path: Path) -> None:
    config = _live_stream_config(tmp_path)
    with pytest.raises(ValueError, match="author_dids"):
        coordinator.validate_labeling_scope(config)
    with pytest.raises(ValueError, match="allow_public_labeling"):
        coordinator.build_component_specs(config, python_executable="python-test")


def test_author_allowlist_permits_live_jetstream_and_reaches_the_reader(tmp_path: Path) -> None:
    config = _live_stream_config(tmp_path, author_dids=["did:plc:tester", "did:plc:control"])
    coordinator.validate_labeling_scope(config)
    reader = next(
        spec.command
        for spec in coordinator.build_component_specs(config, python_executable="python-test")
        if spec.name == "reader"
    )
    flags = [reader[index + 1] for index, part in enumerate(reader) if part == "--author-did"]
    assert flags == ["did:plc:control", "did:plc:tester"]
    assert "--endpoint" in reader and "--input" not in reader


def test_explicit_public_labeling_permits_live_jetstream(tmp_path: Path) -> None:
    config = _live_stream_config(tmp_path)
    config["publishers"]["allow_public_labeling"] = True
    coordinator.validate_labeling_scope(config)
    reader = next(
        spec.command
        for spec in coordinator.build_component_specs(config, python_executable="python-test")
        if spec.name == "reader"
    )
    assert "--author-did" not in reader


@pytest.mark.parametrize("case", ["dry_run", "input_override", "configured_input", "reader_disabled"])
def test_labeling_scope_is_unrestricted_without_live_public_labeling(
    tmp_path: Path, case: str
) -> None:
    config = _live_stream_config(tmp_path)
    input_override = None
    if case == "dry_run":
        config["publishers"]["dry_run"] = True
    elif case == "input_override":
        input_override = tmp_path / "event.jsonl"
    elif case == "configured_input":
        config["reader"]["input"] = str(tmp_path / "event.jsonl")
    else:
        config["reader"]["enabled"] = False
    coordinator.validate_labeling_scope(config, input_override)


@pytest.mark.parametrize(
    ("reader", "publishers", "error"),
    [
        ({"author_dids": []}, {}, "must not be empty"),
        ({"author_dids": ["handle.bsky.social"]}, {}, "invalid"),
        ({}, {"allow_public_labeling": "true"}, "must be a boolean"),
    ],
)
def test_load_config_rejects_invalid_labeling_scope(
    tmp_path: Path, reader: dict[str, Any], publishers: dict[str, Any], error: str
) -> None:
    config = _config(tmp_path, dry_run=True, **publishers)
    config["reader"].update(reader)
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    with pytest.raises(ValueError, match=error):
        coordinator.load_config(path)


def test_coordinator_main_refuses_unscoped_public_labeling_before_rectifying(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("SPOILER_LABELER_IDENTIFIER", "bot.test")
    monkeypatch.setenv("SPOILER_LABELER_APP_PASSWORD", SECRET)
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps(_live_stream_config(tmp_path)), encoding="utf-8")

    assert coordinator.main(["--config", str(path)]) == 2
    error = capsys.readouterr().err
    assert "reader.author_dids" in error and SECRET not in error
    assert not (tmp_path / "posts.sqlite3.shards.json").exists(), "nothing starts"


def test_live_specs_pass_settings_but_never_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SPOILER_LABELER_APP_PASSWORD", SECRET)
    config = _config(tmp_path)
    config["metrics"] = {"enabled": True}
    specs = coordinator.build_component_specs(config, python_executable="python-test")

    publisher_spec = next(spec for spec in specs if spec.name == "publisher-1")
    command = publisher_spec.command
    assert publisher_spec.group == coordinator.PUBLISHER_GROUP
    assert "--live" in command and "--dry-run" not in command
    assert command[command.index("--batch-size") + 1] == "1"
    assert command[command.index("--labeler-did") + 1] == "did:plc:ozonelabeler"
    assert command[command.index("--pds-url") + 1] == "https://pds.example.test"
    assert all(SECRET not in part for spec in specs for part in spec.command)

    metrics = next(spec for spec in specs if spec.name == "metrics")
    assert metrics.command[metrics.command.index("--supervisor-status") + 1] == str(
        tmp_path / "status.json"
    )


def test_dry_run_specs_are_unchanged(tmp_path: Path) -> None:
    config = _config(tmp_path, dry_run=True, batch_size=10)
    command = next(
        spec.command
        for spec in coordinator.build_component_specs(config, python_executable="python-test")
        if spec.name == "publisher-1"
    )
    assert command[-1] == "--dry-run"
    assert command[command.index("--batch-size") + 1] == "10"
    assert "--live" not in command


class _DrainedQueue:
    @staticmethod
    def metrics() -> dict[str, int]:
        return {"available": 0, "leased": 0}


class _BacklogQueue:
    @staticmethod
    def metrics() -> dict[str, int]:
        return {"available": 5, "leased": 0}


class _ProbeCoordinator(coordinator.Coordinator):
    alive_at_shutdown: list[str]

    def shutdown(self) -> None:
        self.alive_at_shutdown = sorted(
            name for name, process in self.processes.items() if process.poll() is None
        )
        super().shutdown()


def _script(source: str) -> tuple[str, ...]:
    return (sys.executable, "-c", source)


def _count_start(marker: Path) -> str:
    return f"open({str(marker)!r}, 'a').write('start\\n');"


@pytest.mark.parametrize("exit_code", [EXIT_LABELER_REJECTED, EXIT_LOGIN_RATE_LIMITED])
def test_publisher_halt_stops_only_publishers_and_keeps_buffering(
    tmp_path: Path, exit_code: int
) -> None:
    failing_marker = tmp_path / "publisher-1.starts"
    peer_marker = tmp_path / "publisher-2.starts"
    status = tmp_path / "status.json"
    specs = [
        coordinator.ComponentSpec(
            "publisher-1",
            _script(f"{_count_start(failing_marker)} raise SystemExit({exit_code})"),
            group=coordinator.PUBLISHER_GROUP,
        ),
        coordinator.ComponentSpec(
            "publisher-2",
            _script(f"{_count_start(peer_marker)} import time; time.sleep(60)"),
            group=coordinator.PUBLISHER_GROUP,
        ),
        coordinator.ComponentSpec("detector-1", _script("import time; time.sleep(60)")),
        # The finite reader exits after the publisher halt has been handled.
        coordinator.ComponentSpec(
            "reader", _script("import time; time.sleep(3)"), restart=False, is_reader=True
        ),
    ]
    instance = _ProbeCoordinator(
        specs,
        post_queue=_DrainedQueue(),  # type: ignore[arg-type]
        label_queue=_BacklogQueue(),  # type: ignore[arg-type]
        settings=coordinator.SupervisionSettings(
            poll_seconds=0.05, restart_delay_seconds=0, max_restarts=5, shutdown_timeout_seconds=5
        ),
        status_path=status,
    )

    result = instance.run()

    # The label backlog is retained, so a finite run reports the halt instead
    # of claiming success.
    assert result == exit_code
    # Detection was still running when the run ended; no publisher was.
    assert instance.alive_at_shutdown == ["detector-1"]
    # Neither publisher was restarted, so the failing one logged in once.
    assert failing_marker.read_text(encoding="utf-8").count("start") == 1
    assert peer_marker.read_text(encoding="utf-8").count("start") == 1
    assert instance.restart_counts["publisher-1"] == 0
    assert instance.restart_counts["publisher-2"] == 0

    state = json.loads(status.read_text(encoding="utf-8"))["publishers"]
    assert state["state"] == "halted"
    assert state["component"] == "publisher-1"
    assert state["exit_code"] == exit_code
    assert state["reason"]


def test_ordinary_publisher_crash_still_restarts(tmp_path: Path) -> None:
    marker = tmp_path / "starts"
    specs = [
        coordinator.ComponentSpec(
            "publisher-1",
            _script(f"{_count_start(marker)} raise SystemExit(1)"),
            group=coordinator.PUBLISHER_GROUP,
        ),
    ]
    instance = coordinator.Coordinator(
        specs,
        post_queue=_DrainedQueue(),  # type: ignore[arg-type]
        label_queue=_DrainedQueue(),  # type: ignore[arg-type]
        settings=coordinator.SupervisionSettings(
            poll_seconds=0.05, restart_delay_seconds=0, max_restarts=2
        ),
        status_path=tmp_path / "status.json",
    )

    assert instance.run() == 1
    assert marker.read_text(encoding="utf-8").count("start") == 3
    assert json.loads((tmp_path / "status.json").read_text(encoding="utf-8")) == {
        "publishers": {"state": "running"}
    }


def test_supervisor_status_reaches_the_dashboard_snapshot(tmp_path: Path) -> None:
    status = tmp_path / "status.json"
    status.write_text(
        json.dumps(
            {
                "publishers": {
                    "state": "halted",
                    "component": "publisher-1",
                    "exit_code": 78,
                    "reason": "labeler rejected the publisher's credentials",
                    "halted_at": "2026-12-01T00:00:00+00:00",
                    "unexpected": "not exposed",
                }
            }
        ),
        encoding="utf-8",
    )
    snapshot = build_snapshot(
        PostQueue(tmp_path / "posts.sqlite3"),
        LabelQueue(tmp_path / "labels.sqlite3"),
        tmp_path / "tags.json",
        supervisor_status=status,
        now=100.0,
    )

    publishers = snapshot["supervision"]["publishers"]
    assert publishers["state"] == "halted"
    assert publishers["exit_code"] == 78
    assert "unexpected" not in publishers


def test_supervisor_status_tolerates_missing_and_corrupt_files(tmp_path: Path) -> None:
    assert load_supervisor_status(None) == {}
    assert load_supervisor_status(tmp_path / "missing.json") == {}
    corrupt = tmp_path / "corrupt.json"
    corrupt.write_text("{", encoding="utf-8")
    assert load_supervisor_status(corrupt) == {"publishers": {"state": "unknown"}}
    corrupt.write_text("[]", encoding="utf-8")
    assert load_supervisor_status(corrupt) == {}
