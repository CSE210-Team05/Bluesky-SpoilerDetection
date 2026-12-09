"""Public parser for immutable, normalized detector configuration."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import re
from typing import Any, Iterable


_TIMESTAMP_PATTERN = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]"
    r"(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)
_RULE_FIELDS = frozenset({"tags", "starts_at", "ends_at"})
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True, slots=True)
class ScheduledRule:
    """Keyword window with boundaries stored as integer UTC Unix seconds."""

    tags: tuple[str, ...]
    starts_at: int
    ends_at: int


@dataclass(frozen=True, slots=True)
class DetectorRules:
    """Normalized tag-file values shared by startup validation and workers."""

    tags: tuple[str, ...]
    label_value: str = "spoiler"
    version: str = "keyword-v1"
    scheduled_rules: tuple[ScheduledRule, ...] = ()


def _normalize_tags(tags: Iterable[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(tag.strip() for tag in tags if tag.strip()))


def _utc_seconds(value: Any, *, field: str) -> int:
    if not isinstance(value, str) or not _TIMESTAMP_PATTERN.fullmatch(value):
        raise ValueError(
            f"{field} must be whole-second RFC 3339: YYYY-MM-DDTHH:MM:SSZ "
            "or YYYY-MM-DDTHH:MM:SS±HH:MM"
        )
    try:
        normalized = datetime.fromisoformat(value).astimezone(timezone.utc)
    except (ValueError, OverflowError) as error:
        raise ValueError(f"{field} must be a valid timestamp within UTC years 0001–9999") from error
    elapsed = normalized - _EPOCH
    return elapsed.days * 86_400 + elapsed.seconds


def _scheduled_rule(raw: Any, index: int) -> ScheduledRule:
    location = f"scheduled_rules[{index}]"
    if not isinstance(raw, dict):
        raise ValueError(f"{location} must be an object with tags, starts_at, and ends_at")
    missing = _RULE_FIELDS - raw.keys()
    if missing:
        raise ValueError(f"{location}.{sorted(missing)[0]} is required")
    unknown = raw.keys() - _RULE_FIELDS
    if unknown:
        raise ValueError(f"{location}.{sorted(unknown)[0]} is not permitted")
    raw_tags = raw["tags"]
    if not isinstance(raw_tags, list):
        raise ValueError(f"{location}.tags must be a non-empty array of keyword strings")
    if any(not isinstance(tag, str) for tag in raw_tags):
        raise ValueError(f"{location}.tags must contain only keyword strings")
    tags = _normalize_tags(raw_tags)
    if not tags:
        raise ValueError(f"{location}.tags must contain at least one non-blank keyword")
    starts_at = _utc_seconds(raw["starts_at"], field=f"{location}.starts_at")
    ends_at = _utc_seconds(raw["ends_at"], field=f"{location}.ends_at")
    if starts_at >= ends_at:
        raise ValueError(f"{location}.ends_at must be later than {location}.starts_at")
    return ScheduledRule(tags=tags, starts_at=starts_at, ends_at=ends_at)


def load_rules(path: str | Path) -> DetectorRules:
    """Load a tag file, preserving legacy unscheduled coercion and defaults."""
    with Path(path).open(encoding="utf-8") as source:
        config = json.load(source)
    if not isinstance(config, dict) or not isinstance(config.get("tags"), list):
        raise ValueError("detector config must contain a tags array")
    scheduled = config.get("scheduled_rules", [])
    if not isinstance(scheduled, list):
        raise ValueError("scheduled_rules must be an array")
    return DetectorRules(
        tags=_normalize_tags(str(tag) for tag in config["tags"]),
        label_value=str(config.get("label_value", "spoiler")),
        version=str(config.get("version", "keyword-v1")),
        scheduled_rules=tuple(_scheduled_rule(raw, index) for index, raw in enumerate(scheduled)),
    )
