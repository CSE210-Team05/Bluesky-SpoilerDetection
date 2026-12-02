"""Bounded POSIX subprocess ownership for runtime verification."""

from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path
import signal
import subprocess
import time
from typing import Iterator, Sequence


def group_is_running(group: int) -> bool:
    """Exclude already-dead zombies while checking every owned group member."""
    result = subprocess.run(
        ["ps", "-eo", "pgid=,stat="], capture_output=True, text=True, check=True, timeout=2,
    )
    return any(
        int(fields[0]) == group and not fields[1].startswith("Z")
        for line in result.stdout.splitlines() if len(fields := line.split()) == 2
    )


def _signal_group(group: int, signum: int) -> None:
    try:
        os.killpg(group, signum)
    except ProcessLookupError:
        pass


@contextmanager
def owned_process(
    command: Sequence[str], *, cwd: Path, output: Path, cleanup_seconds: float = 5,
) -> Iterator[subprocess.Popen]:
    """Own the coordinator and descendants, including after timeout/assertion failure.

    Callers must bound their wait separately. Logs use a file so an orphaned
    child's inherited stdout cannot block communicate(). POSIX children inherit
    this process group; Windows callers need a Job Object instead.
    """
    if os.name != "posix":
        raise RuntimeError("runtime process harness requires POSIX process groups")
    with output.open("w", encoding="utf-8") as log:
        process = subprocess.Popen(
            command, cwd=cwd, stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
        )
        try:
            yield process
        finally:
            # Signal the whole group even when its original leader has exited.
            _signal_group(process.pid, signal.SIGTERM)
            deadline = time.monotonic() + cleanup_seconds
            while group_is_running(process.pid) and time.monotonic() < deadline:
                process.poll()
                time.sleep(0.02)
            if group_is_running(process.pid):
                _signal_group(process.pid, signal.SIGKILL)
            process.wait(timeout=2)
            deadline = time.monotonic() + 2
            while group_is_running(process.pid) and time.monotonic() < deadline:
                time.sleep(0.02)
            if group_is_running(process.pid):
                raise RuntimeError("owned subprocess descendants did not stop")
