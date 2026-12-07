"""Read-only label evidence for US-02 live verification.

For each controlled post this script:

1. resolves its current AT URI and CID with the public, unauthenticated
   ``com.atproto.repo.getRecord`` query (lexicon:
   lexicons/com/atproto/repo/getRecord.json, "Does not require auth"); and
2. asks the labeler service for its labels on that URI with the public
   ``com.atproto.label.queryLabels`` query (lexicon:
   lexicons/com/atproto/label/queryLabels.json), filtered to the labeler DID.

Both lexicons are in https://github.com/bluesky-social/atproto. Label fields and
negation follow https://atproto.com/specs/label: a label with ``neg: true``
retracts an earlier label with the same source, subject, and value, and the
newest ``cts`` identifies the current record.

The script sends GET requests without credentials and writes nothing. It
prints dated JSON evidence and exits 0 only when every positive post has an
active ``spoiler`` label on its exact current CID and every negative post has
no active label from the labeler. A deleted post or a failed lookup is reported
as an error, never as "no label".

Example::

    python tests/label_query.py \\
        --service-url https://<ozone-host> --labeler-did did:plc:<labeler> \\
        --positive https://bsky.app/profile/<handle>/post/<rkey> \\
        --negative at://did:plc:<author>/app.bsky.feed.post/<rkey>
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import re
import sys
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen


POST_COLLECTION = "app.bsky.feed.post"
DEFAULT_APPVIEW = "https://public.api.bsky.app"
LABEL_VALUE = "spoiler"
PAGE_LIMIT = 250
MAX_PAGES = 20
TIMEOUT_SECONDS = 20.0
_DID = re.compile(r"^did:(plc|web):[A-Za-z0-9._:%-]+$")
_RKEY = re.compile(r"^[A-Za-z0-9._:~-]{1,512}$")

Fetch = Callable[[str], Any]


class LabelLookupError(Exception):
    """A record or label lookup failed; the result is unknown, not negative."""


def https_origin(value: str, name: str) -> str:
    parts = urlsplit(value.strip())
    if (
        parts.scheme != "https" or not parts.hostname or parts.username or parts.password
        or parts.path not in ("", "/") or parts.query or parts.fragment
    ):
        raise ValueError(f"{name} must be an https:// origin without credentials or a path")
    return value.strip().rstrip("/")


def parse_post_reference(reference: str) -> tuple[str, str]:
    """Return (repo handle or DID, rkey) from a bsky.app link or post AT URI."""
    text = reference.strip()
    if text.startswith("at://"):
        parts = text.removeprefix("at://").split("/")
        if len(parts) == 3 and parts[1] == POST_COLLECTION and _RKEY.match(parts[2]):
            return parts[0], parts[2]
    else:
        url = urlsplit(text)
        parts = url.path.strip("/").split("/")
        if (
            url.scheme == "https" and url.netloc == "bsky.app" and len(parts) == 4
            and parts[0] == "profile" and parts[2] == "post" and _RKEY.match(parts[3])
        ):
            return parts[1], parts[3]
    raise ValueError(
        f"expected https://bsky.app/profile/<handle-or-did>/post/<rkey> or "
        f"at://<did>/{POST_COLLECTION}/<rkey>, got {reference!r}"
    )


def fetch_json(url: str) -> Any:
    """Unauthenticated GET; XRPC errors become ``LabelLookupError``."""
    request = Request(url, headers={
        "Accept": "application/json", "User-Agent": "spoiler-label-evidence/1",
    })
    try:
        with urlopen(request, timeout=TIMEOUT_SECONDS) as response:
            return json.load(response)
    except HTTPError as error:
        try:
            payload = json.loads(error.read().decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            payload = {}
        finally:
            error.close()
        name = payload.get("error") if isinstance(payload, dict) else None
        message = payload.get("message") if isinstance(payload, dict) else None
        raise LabelLookupError(
            f"HTTP {error.code}" + (f" {name}" if name else "") + (f": {message}" if message else "")
        ) from None
    except (URLError, TimeoutError, OSError, json.JSONDecodeError) as error:
        raise LabelLookupError(f"{type(error).__name__}: {getattr(error, 'reason', error)}") from None


def resolve_post(reference: str, appview: str, fetch: Fetch) -> dict[str, Any]:
    repo, rkey = parse_post_reference(reference)
    query = urlencode({"repo": repo, "collection": POST_COLLECTION, "rkey": rkey})
    try:
        record = fetch(f"{appview}/xrpc/com.atproto.repo.getRecord?{query}")
    except LabelLookupError as error:
        if "RecordNotFound" in str(error):
            raise LabelLookupError(
                f"post not found (deleted or never created): {error}"
            ) from None
        raise LabelLookupError(f"getRecord failed: {error}") from None
    uri, cid = record.get("uri"), record.get("cid")
    if not isinstance(uri, str) or not uri.startswith("at://") or not isinstance(cid, str) or not cid:
        raise LabelLookupError("getRecord response did not contain the post URI and CID")
    value = record.get("value") if isinstance(record.get("value"), dict) else {}
    return {"uri": uri, "cid": cid, "created_at": value.get("createdAt")}


def query_labels(service: str, labeler_did: str, uri: str, fetch: Fetch) -> list[dict[str, Any]]:
    labels: list[dict[str, Any]] = []
    cursor: str | None = None
    for _page in range(MAX_PAGES):
        params: dict[str, Any] = {"uriPatterns": uri, "sources": labeler_did, "limit": PAGE_LIMIT}
        if cursor:
            params["cursor"] = cursor
        try:
            page = fetch(f"{service}/xrpc/com.atproto.label.queryLabels?{urlencode(params)}")
        except LabelLookupError as error:
            raise LabelLookupError(f"queryLabels failed: {error}") from None
        batch = page.get("labels") if isinstance(page, dict) else None
        if not isinstance(batch, list):
            raise LabelLookupError("queryLabels response did not contain a labels array")
        labels.extend(label for label in batch if isinstance(label, dict))
        cursor = page.get("cursor")
        if not batch or not cursor:
            return labels
    raise LabelLookupError(f"queryLabels returned more than {MAX_PAGES} pages")


def _timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def active_labels(labels: list[dict[str, Any]], now: datetime) -> list[dict[str, Any]]:
    """Current, unexpired, non-negated record for each (value, CID)."""
    latest: dict[tuple[Any, Any], dict[str, Any]] = {}
    for label in labels:
        key = (label.get("val"), label.get("cid"))
        stamp = _timestamp(label.get("cts"))
        current = latest.get(key)
        if stamp is not None and (current is None or stamp > _timestamp(current.get("cts"))):
            latest[key] = label
    # A negation without a CID retracts that value for every version.
    uncid_negations = {
        val: _timestamp(label.get("cts")) for (val, cid), label in latest.items()
        if cid is None and label.get("neg")
    }
    active = []
    for (val, _cid), label in latest.items():
        expires = _timestamp(label.get("exp"))
        retracted_at = uncid_negations.get(val)
        if (
            not label.get("neg")
            and (expires is None or expires > now)
            and (retracted_at is None or _timestamp(label.get("cts")) > retracted_at)
        ):
            active.append(label)
    return active


def _summary(label: dict[str, Any]) -> dict[str, Any]:
    return {key: label.get(key) for key in ("val", "cid", "neg", "cts", "exp")}


def check_post(
    role: str, reference: str, *, service: str, appview: str, labeler_did: str,
    fetch: Fetch, now: datetime,
) -> dict[str, Any]:
    result: dict[str, Any] = {"role": role, "reference": reference}
    try:
        post = resolve_post(reference, appview, fetch)
        result.update(post)
        labels = [
            label for label in query_labels(service, labeler_did, post["uri"], fetch)
            if label.get("src") == labeler_did and label.get("uri") == post["uri"]
        ]
    except LabelLookupError as error:
        result.update(result="error", error=str(error))
        return result
    active = active_labels(labels, now)
    exact = [
        label for label in active
        if label.get("val") == LABEL_VALUE and label.get("cid") == post["cid"]
    ]
    result.update(
        labels=[_summary(label) for label in labels],
        active_labels=[_summary(label) for label in active],
        active_spoiler_on_exact_cid=bool(exact),
    )
    passed = bool(exact) if role == "positive" else not active
    result["result"] = "pass" if passed else "fail"
    return result


def build_evidence(
    *, service: str, labeler_did: str, positives: list[str], negatives: list[str],
    appview: str = DEFAULT_APPVIEW, fetch: Fetch = fetch_json,
    now: datetime | None = None,
) -> dict[str, Any]:
    current = now or datetime.now(timezone.utc)
    posts = [
        check_post(role, reference, service=service, appview=appview,
                   labeler_did=labeler_did, fetch=fetch, now=current)
        for role, references in (("positive", positives), ("negative", negatives))
        for reference in references
    ]
    verified = bool(posts) and all(post["result"] == "pass" for post in posts)
    return {
        "recorded_at": current.isoformat(),
        "service_url": service,
        "labeler_did": labeler_did,
        "appview": appview,
        "label_value": LABEL_VALUE,
        "status": "verified" if verified else "unverified",
        "posts": posts,
    }


def main(argv: list[str] | None = None, *, fetch: Fetch = fetch_json) -> int:
    parser = argparse.ArgumentParser(
        description="Report the labeler's labels for controlled posts (read-only).",
    )
    parser.add_argument("--service-url", required=True, help="labeler (Ozone) HTTPS origin")
    parser.add_argument("--labeler-did", required=True, help="labeler service DID")
    parser.add_argument("--positive", action="append", default=[], help="post expected to be labeled")
    parser.add_argument("--negative", action="append", default=[], help="post expected to have no label")
    parser.add_argument("--appview", default=DEFAULT_APPVIEW, help="public getRecord HTTPS origin")
    args = parser.parse_args(argv)
    try:
        service = https_origin(args.service_url, "--service-url")
        appview = https_origin(args.appview, "--appview")
        if not _DID.match(args.labeler_did):
            raise ValueError("--labeler-did must be a did:plc or did:web")
        if not args.positive and not args.negative:
            raise ValueError("give at least one --positive or --negative post")
        for reference in (*args.positive, *args.negative):
            parse_post_reference(reference)
    except ValueError as error:
        parser.error(str(error))
    evidence = build_evidence(
        service=service, labeler_did=args.labeler_did, positives=args.positive,
        negatives=args.negative, appview=appview, fetch=fetch,
    )
    print(json.dumps(evidence, indent=2))
    return 0 if evidence["status"] == "verified" else 1


if __name__ == "__main__":
    sys.exit(main())
