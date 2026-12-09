"""Test-only POSIX launcher for controlled clocks and unfinished detection."""

from __future__ import annotations

import argparse
from dataclasses import replace
from importlib import import_module
import json
import os
from pathlib import Path
import sys
import time
from typing import Any, Sequence


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

_MODULES = (
    "coordinator", "Bluesky_interface.post_fetcher_core.post_fetcher",
    "spoiler_interface.spoiler_core.spoiler_detector", "label_publisher.publisher", "metrics.gateway",
)


def fixture_command(
    command: Sequence[str], *, clock_file: Path, probe_file: Path, hold: bool,
) -> tuple[str, ...]:
    """Preserve production component arguments inside the owned test launcher."""
    if len(command) < 3 or command[1] != "-m" or command[2] not in _MODULES:
        raise ValueError("fixture requires a known Python module command")
    return (
        command[0], str(Path(__file__).resolve()), "--module", command[2],
        "--clock-file", str(clock_file), "--probe-file", str(probe_file),
        *(("--hold",) if hold else ()), "--", *command[3:],
    )


def record_detection(module: Any, *, clock_file: Path, probe_file: Path, hold: bool) -> None:
    """Observe the selected synthetic post, optionally holding it before classification."""
    original_detect = module.KeywordSpoilerDetector.detect

    def write_probe(payload: dict[str, Any]) -> None:
        temporary = probe_file.with_name(f".{probe_file.name}.{os.getpid()}.tmp")
        temporary.write_text(json.dumps(payload), encoding="utf-8")
        temporary.replace(probe_file)

    def observed_detect(self, text: str, *, evaluation_time: float | None = None):
        selected = text.startswith("held ")
        payload = {"evaluation_time": evaluation_time, "processing_time": float(clock_file.read_text(encoding="utf-8")),
                   "pid": os.getpid(), "state": "claimed"}
        if selected:
            write_probe(payload)
            deadline = time.monotonic() + 30
            while hold:
                if time.monotonic() >= deadline:
                    raise RuntimeError("held test classification was not interrupted")
                time.sleep(0.01)
        result = original_detect(self, text, evaluation_time=evaluation_time)
        if selected:
            write_probe({**payload, "state": "classified", "decision": result.is_spoiler})
        return result

    module.KeywordSpoilerDetector.detect = observed_detect


def main(argv: list[str] | None = None) -> int:
    if os.name != "posix":
        raise RuntimeError("scheduled runtime fixture requires POSIX owned_process")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--module", choices=_MODULES, default="coordinator")
    parser.add_argument("--clock-file", type=Path, required=True)
    parser.add_argument("--probe-file", type=Path, required=True)
    parser.add_argument("--hold", action="store_true")
    args, runtime_args = parser.parse_known_args(argv)
    if runtime_args[:1] == ["--"]:
        runtime_args = runtime_args[1:]

    # Patch only this owned process. Monotonic deadlines and cleanup stay real.
    time.time = lambda: float(args.clock_file.read_text(encoding="utf-8"))
    module = import_module(args.module)
    if args.module == "coordinator":
        original_specs = module.build_component_specs

        def wrapped_specs(*positional: Any, **keywords: Any):
            return [replace(spec, command=fixture_command(
                spec.command, clock_file=args.clock_file, probe_file=args.probe_file, hold=args.hold,
            )) for spec in original_specs(*positional, **keywords)]

        module.build_component_specs = wrapped_specs
    elif args.module == "spoiler_interface.spoiler_core.spoiler_detector":
        record_detection(module, clock_file=args.clock_file, probe_file=args.probe_file, hold=args.hold)
    return module.main(runtime_args)


if __name__ == "__main__":
    raise SystemExit(main())
