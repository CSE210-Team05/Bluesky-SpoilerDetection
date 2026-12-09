"""Configuration contracts for scheduled detector rules."""

from dataclasses import FrozenInstanceError
import json
from pathlib import Path
from typing import Any

import pytest

from spoiler_interface.rules import DetectorRules, ScheduledRule, load_rules
from spoiler_interface.spoiler_core.spoiler_detector import load_detector


def _rule(**overrides: Any) -> dict[str, Any]:
    return {
        "tags": ["example movie"],
        "starts_at": "1970-01-01T00:00:00Z",
        "ends_at": "1970-01-01T00:00:01Z",
        **overrides,
    }


def _save(tmp_path: Path, config: Any) -> Path:
    path = tmp_path / "tags.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    return path


@pytest.mark.parametrize("schedules", [{}, {"scheduled_rules": []}])
def test_omitted_and_empty_schedules_preserve_unscheduled_defaults(
    tmp_path: Path, schedules: dict[str, Any],
) -> None:
    path = _save(tmp_path, {"tags": [" spoiler ", "", "spoiler", "Spoiler"], **schedules})
    assert load_rules(path) == DetectorRules(tags=("spoiler", "Spoiler"))
    detector = load_detector(path)
    assert (detector.tags, detector.label_value, detector.version) == (
        ("spoiler", "Spoiler"), "spoiler", "keyword-v1",
    )
    assert detector.detect("SPOILER!").is_spoiler
    assert not detector.detect("unmatched").is_spoiler


def test_legacy_coercion_empty_tags_and_extra_top_level_fields(tmp_path: Path) -> None:
    path = _save(tmp_path, {
        "tags": [23, None, False], "label_value": 42, "version": None, "extra": "allowed",
    })
    assert load_rules(path) == DetectorRules(
        tags=("23", "None", "False"), label_value="42", version="None",
    )
    assert not load_detector(_save(tmp_path, {"tags": []})).detect("spoiler").is_spoiler


def test_rules_normalize_keywords_and_equivalent_offsets_to_immutable_values(tmp_path: Path) -> None:
    path = _save(tmp_path, {
        "tags": ["always"], "label_value": "cw", "version": "scheduled-config-v1",
        "scheduled_rules": [
            _rule(tags=[" movie ", "", "movie", "Movie", " \t "]),
            _rule(tags=["movie"], starts_at="1969-12-31T16:00:00-08:00",
                  ends_at="1969-12-31T16:00:01-08:00"),
            _rule(tags=["movie"], starts_at="1970-01-01T01:00:00+01:00",
                  ends_at="1970-01-01T01:00:01+01:00"),
            _rule(tags=["movie"], starts_at="1970-01-01T23:59:00+23:59",
                  ends_at="1970-01-01T23:59:01+23:59"),
        ],
    })
    rules = load_rules(path)
    assert rules.tags == ("always",)
    assert (rules.label_value, rules.version) == ("cw", "scheduled-config-v1")
    assert rules.scheduled_rules[0] == ScheduledRule(("movie", "Movie"), 0, 1)
    assert rules.scheduled_rules[1:] == (ScheduledRule(("movie",), 0, 1),) * 3
    with pytest.raises(FrozenInstanceError):
        rules.version = "changed"  # type: ignore[misc]
    with pytest.raises(FrozenInstanceError):
        rules.scheduled_rules[0].starts_at = 10  # type: ignore[misc]


@pytest.mark.parametrize(
    ("start", "end", "seconds"),
    [
        ("0001-01-01T00:00:00Z", "0001-01-01T00:00:01Z", -62_135_596_800),
        ("9999-12-31T23:59:58Z", "9999-12-31T23:59:59Z", 253_402_300_798),
    ],
)
def test_supported_utc_limits_retain_distinct_integer_seconds(
    tmp_path: Path, start: str, end: str, seconds: int,
) -> None:
    rules = load_rules(_save(tmp_path, {
        "tags": [], "scheduled_rules": [_rule(starts_at=start, ends_at=end)],
    }))
    assert rules.scheduled_rules[0].starts_at == seconds
    assert rules.scheduled_rules[0].ends_at == seconds + 1
    assert isinstance(rules.scheduled_rules[0].starts_at, int)
    assert isinstance(rules.scheduled_rules[0].ends_at, int)


@pytest.mark.parametrize("config", [[], None, {}, {"tags": "spoiler"}, {"tags": None}])
def test_invalid_unscheduled_shape_keeps_the_existing_error(tmp_path: Path, config: Any) -> None:
    with pytest.raises(ValueError, match="tags array"):
        load_rules(_save(tmp_path, config))


@pytest.mark.parametrize("scheduled", [None, {}, "rules", 1, True])
def test_schedules_must_be_an_array(tmp_path: Path, scheduled: Any) -> None:
    with pytest.raises(ValueError, match="scheduled_rules must be an array"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": scheduled}))


@pytest.mark.parametrize("raw", [None, [], "rule", 1])
def test_rule_must_be_an_object_and_error_names_its_index(tmp_path: Path, raw: Any) -> None:
    with pytest.raises(ValueError, match=r"scheduled_rules\[1\].*tags, starts_at, and ends_at"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": [_rule(), raw]}))


@pytest.mark.parametrize("field", ["tags", "starts_at", "ends_at"])
def test_missing_rule_field_is_named(tmp_path: Path, field: str) -> None:
    raw = _rule()
    del raw[field]
    with pytest.raises(ValueError, match=rf"scheduled_rules\[1\]\.{field} is required"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": [_rule(), raw]}))


def test_unknown_rule_field_cannot_override_the_file_label(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"scheduled_rules\[0\]\.label_value is not permitted"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": [_rule(label_value="other")]}))


@pytest.mark.parametrize("tags", [None, "movie", {}, [], [" ", ""], ["movie", 1], [None], [True]])
def test_scheduled_keywords_must_remain_nonempty_strings(tmp_path: Path, tags: Any) -> None:
    with pytest.raises(ValueError, match=r"scheduled_rules\[0\]\.tags"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": [_rule(tags=tags)]}))


@pytest.mark.parametrize("field", ["starts_at", "ends_at"])
@pytest.mark.parametrize("timestamp", [
    None, 0, True, "", "1970-01-01T00:00:00", "1970-01-01 00:00:00Z",
    "1970-01-01t00:00:00Z", "1970-01-01T00:00:00z", "1970-01-01T00:00:00.1Z",
    "1970-01-01T00:00:60Z", "1970-01-01T24:00:00Z", "1970-01-01T00:60:00Z",
    "1970-01-01T00:00:00+0000", "1970-01-01T00:00:00+00:60",
    "1970-01-01T00:00:00+24:00", "1970-01-01T00:00:00+00:00:01",
    "1970-01-01T00:00:00Z\n", "1970-13-01T00:00:00Z", "1970-02-29T00:00:00Z",
    "0000-01-01T00:00:00Z", "0001-01-01T00:00:00+00:01",
    "9999-12-31T23:59:59-00:01",
])
def test_invalid_timestamps_name_rule_index_and_field(
    tmp_path: Path, field: str, timestamp: Any,
) -> None:
    with pytest.raises(ValueError, match=rf"scheduled_rules\[1\]\.{field}"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": [_rule(), _rule(**{field: timestamp})]}))


@pytest.mark.parametrize("end", ["1970-01-01T00:00:00Z", "1969-12-31T23:59:59Z",
                                 "1970-01-01T01:00:00+01:00"])
def test_equal_or_reversed_utc_windows_are_rejected(tmp_path: Path, end: str) -> None:
    with pytest.raises(ValueError, match=r"scheduled_rules\[0\]\.ends_at.*starts_at"):
        load_rules(_save(tmp_path, {"tags": [], "scheduled_rules": [_rule(ends_at=end)]}))


def test_detector_loader_uses_scheduled_validation(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"scheduled_rules\[0\]\.ends_at"):
        load_detector(_save(tmp_path, {"tags": ["spoiler"], "scheduled_rules": [_rule(ends_at=None)]}))
