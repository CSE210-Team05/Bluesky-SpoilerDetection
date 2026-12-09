"""Default spoiler word list."""

import json

import pytest

import coordinator
from spoiler_interface.spoiler_core.spoiler_detector import load_detector


TAG_FILE = coordinator.PROJECT_ROOT / "config/spoiler_tags.json"


@pytest.fixture(scope="module")
def detector():
    return load_detector(TAG_FILE)


def test_tag_file_has_no_duplicates_or_blank_tags():
    tags = json.loads(TAG_FILE.read_text(encoding="utf-8"))["tags"]
    assert all(tag.strip() == tag and tag for tag in tags)
    assert len({tag.lower() for tag in tags}) == len(tags)


@pytest.mark.parametrize("text", [
    "SPOILER ALERT: don't read this yet",
    "can't believe Ned dies in episode 9",
    "the main character was killed off in the finale",
    "that plot twist at the end was insane",
    "wait for the post-credits scene",
    "turns out the butler is the killer",
    "Vader is his father??",
    "she was eliminated last night",
])
def test_spoiler_posts_are_flagged(detector, text):
    assert detector.detect(text).is_spoiler


@pytest.mark.parametrize("text", [
    "Lovely weather for a walk along the harbour today.",
    "just finished my homework, going to bed",
    "studies show coffee is good for you",
    "the deadline is tomorrow",
    "No spoilers here, promise.",
])
def test_normal_posts_are_not_flagged(detector, text):
    assert not detector.detect(text).is_spoiler


def test_matching_is_whole_word_only(detector):
    assert not detector.detect("studies").is_spoiler
    assert not detector.detect("diesel prices").is_spoiler
    assert detector.detect("he DIES.").is_spoiler
