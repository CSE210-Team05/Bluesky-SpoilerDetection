"""Coordinator queue locks protect startup and release after shutdown."""

import json
import subprocess
import sys
from pathlib import Path

import pytest

import coordinator


def test_overlapping_queue_fails_before_rectification(tmp_path, monkeypatch, capsys):
    """Sharing either logical queue must prevent a second coordinator startup."""
    post = tmp_path / "posts.sqlite3"
    label = tmp_path / "labels.sqlite3"
    with coordinator.queue_locks([post, label]):
        config = {"databases": {"posts": str(post), "labels": str(tmp_path / "other")}}
        config_path = tmp_path / "config.json"
        config_path.write_text(json.dumps(config), encoding="utf-8")
        monkeypatch.setattr(coordinator, "load_config", lambda _path: config)
        monkeypatch.setattr(coordinator, "validate_labeling_scope", lambda *_args: None)
        monkeypatch.setattr(coordinator, "validate_live_environment", lambda *_args: None)
        monkeypatch.setattr(coordinator, "rectify_post_shards", lambda *_args: pytest.fail("rectified"))
        assert coordinator.main(["--config", str(config_path)]) == 2
        assert "lock" in capsys.readouterr().err.lower()


def test_lock_is_cross_process_and_released(tmp_path):
    """A separate process cannot acquire a held lock, then can after release."""
    post = tmp_path / "posts.sqlite3"
    label = tmp_path / "labels.sqlite3"
    script = (
        "import sys; from pathlib import Path; from coordinator import queue_locks; "
        "ctx = queue_locks([Path(sys.argv[1]), Path(sys.argv[2])]); "
        "ctx.__enter__(); ctx.__exit__(None, None, None)"
    )
    command = [sys.executable, "-c", script, str(post), str(tmp_path / "other")]
    with coordinator.queue_locks([post, label]):
        blocked = subprocess.run(command, check=False, capture_output=True, text=True)
        assert blocked.returncode != 0
        assert "lock" in blocked.stderr.lower()
    assert subprocess.run(command, check=False, capture_output=True).returncode == 0


def test_locks_release_after_partial_acquisition(tmp_path):
    """Failure to acquire the second lock must not leave the first locked."""
    first = tmp_path / "a.sqlite3"
    second = tmp_path / "b.sqlite3"
    with coordinator.queue_locks([second]):
        with pytest.raises(RuntimeError, match="lock"):
            with coordinator.queue_locks([first, second]):
                pytest.fail("lock unexpectedly acquired")
        with coordinator.queue_locks([first]):
            pass


def test_lock_paths_resolve_symlinked_directories(tmp_path):
    """Equivalent paths must refer to the same lock even through a symlink."""
    directory = tmp_path / "queues"
    directory.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(directory, target_is_directory=True)
    with coordinator.queue_locks([directory / "posts"]):
        with pytest.raises(RuntimeError, match="lock"):
            with coordinator.queue_locks([alias / "posts"]):
                pytest.fail("lock unexpectedly acquired")
