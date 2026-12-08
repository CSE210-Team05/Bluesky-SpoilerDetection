"""Conservative evidence checks for the explicitly initiated live test."""
from datetime import datetime, timezone


class VerificationError(ValueError):
    """A safe, non-secret explanation of an inconclusive test."""


def check_configuration(config, approved, other):
    """Require the two authors to be on opposite sides of both guards."""
    if approved == other:
        raise VerificationError("test authors must be different")
    reader = config.get("reader", {}).get("author_dids")
    publishers = config.get("publishers", {})
    allowed = publishers.get("author_dids")
    if (publishers.get("mode") != "controlled" or not isinstance(reader, list)
            or not isinstance(allowed, list) or approved not in reader
            or approved not in allowed or other in reader or other in allowed):
        raise VerificationError("controlled mode and both author allowlists must match the test")


def check_health(snapshot, now):
    """Reject missing, stale, disconnected or halted telemetry."""
    try:
        generated = datetime.fromisoformat(snapshot["generated_at"].replace("Z", "+00:00"))
        age = (now - generated).total_seconds()
        stream = snapshot["stream"]
        running = snapshot["supervision"]["publishers"]["state"] == "running"
        configured = snapshot["workers"]["publishers"]["configured"] > 0
        if not 0 <= age <= 15 or not stream["connected"] or not stream["caught_up"] or not running or not configured:
            raise VerificationError("pipeline telemetry is stale or unhealthy")
    except (KeyError, TypeError, AttributeError) as error:
        raise VerificationError("pipeline telemetry is incomplete") from error


def _date(value):
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return None


def matching_label(labels, source, uri, cid, value, now):
    """Check the latest non-expired label, including CID-wide negations."""
    return any(label.get("cid") == cid and label.get("val") == value
               for label in active_labels(labels, source, uri, now))


def event_post(event):
    """Extract a create event's immutable identity, if present."""
    commit = event.get("commit", {})
    if (event.get("kind") != "commit" or not isinstance(commit, dict)
            or commit.get("operation") != "create"
            or commit.get("collection") != "app.bsky.feed.post"):
        return None
    did, rkey, cid, stamp = event.get("did"), commit.get("rkey"), commit.get("cid"), event.get("time_us")
    if not all(isinstance(item, str) and item for item in (did, rkey, cid)) or not isinstance(stamp, int):
        return None
    return f"at://{did}/app.bsky.feed.post/{rkey}", cid, stamp


def active_labels(labels, source, uri, now):
    """Return currently active labels, rejecting malformed relevant evidence."""
    latest = {}
    for label in labels:
        if not isinstance(label, dict):
            raise VerificationError("invalid label record")
        if not isinstance(label.get("src"), str) or not isinstance(label.get("uri"), str):
            raise VerificationError("label record lacks source or URI")
        if label.get("src") != source or label.get("uri") != uri:
            continue
        stamp = _date(label.get("cts"))
        expiry = _date(label.get("exp")) if label.get("exp") is not None else None
        if (stamp is None or stamp.tzinfo is None or not isinstance(label.get("val"), str)
                or ("neg" in label and not isinstance(label["neg"], bool))
                or (label.get("cid") is not None and not isinstance(label["cid"], str))
                or (label.get("exp") is not None and (expiry is None or expiry.tzinfo is None))):
            raise VerificationError("invalid label timestamp or value")
        key = (label["val"], label.get("cid"))
        if key in latest and stamp == _date(latest[key]["cts"]) and label != latest[key]:
            raise VerificationError("conflicting labels share a timestamp")
        if key not in latest or stamp > _date(latest[key]["cts"]):
            latest[key] = label
    result = []
    for (value, cid), label in latest.items():
        expiry = _date(label.get("exp"))
        revoke = latest.get((value, None)) if cid is not None else None
        if (not label.get("neg") and (expiry is None or expiry > now)
                and (not revoke or not revoke.get("neg") or _date(revoke["cts"]) < _date(label["cts"]))):
            result.append(label)
    return result


def https_origin(value):
    """Accept only HTTPS origins for requests carrying credentials."""
    from urllib.parse import urlsplit
    parts = urlsplit(value)
    if (parts.scheme != "https" or not parts.hostname or parts.username or parts.password
            or parts.path not in ("", "/") or parts.query or parts.fragment):
        raise VerificationError("service URLs must be HTTPS origins")
    return value.rstrip("/")


def session_pds(session, fallback):
    """Use the PDS in the authenticated DID document when one is supplied."""
    document = session.get("didDoc")
    if document is None:
        return https_origin(fallback)
    if not isinstance(document, dict) or document.get("id") != session.get("did"):
        raise VerificationError("session DID document does not match the author")
    services = document.get("service", [])
    if not isinstance(services, list):
        raise VerificationError("session DID document has invalid services")
    matches = [item for item in services if isinstance(item, dict)
               and item.get("id") in ("#atproto_pds", session["did"] + "#atproto_pds")
               and item.get("type") == "AtprotoPersonalDataServer"]
    if len(matches) > 1:
        raise VerificationError("session DID document has multiple personal data servers")
    if not matches:
        return https_origin(fallback)
    endpoint = matches[0].get("serviceEndpoint")
    if not isinstance(endpoint, str):
        raise VerificationError("session DID document has an invalid personal data server")
    return https_origin(endpoint)


def request_json(url, payload=None, token=None):
    """Perform one bounded request; do not expose server bodies or tokens on errors."""
    import json
    from urllib.request import HTTPRedirectHandler, Request, build_opener

    class NoRedirect(HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None

    headers = {"Accept": "application/json"}
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    if token:
        headers["Authorization"] = "Bearer " + token
    try:
        with build_opener(NoRedirect()).open(Request(url, data=data, headers=headers), timeout=10) as response:
            result = json.load(response)
    except Exception as error:
        raise RuntimeError(f"request failed ({type(error).__name__})") from None
    if not isinstance(result, dict):
        raise VerificationError("request returned invalid JSON object")
    return result


def query_labels(service, source, uri):
    """Fetch every page; a failed or incomplete query is never a negative result."""
    from urllib.parse import urlencode
    import time
    deadline = time.monotonic() + 10
    labels, cursor, seen = [], None, set()
    for _ in range(20):
        if time.monotonic() >= deadline:
            raise TimeoutError("label query timed out")
        query = {"uriPatterns": uri, "sources": source, "limit": 250}
        if cursor:
            query["cursor"] = cursor
        page = request_json(f"{service}/xrpc/com.atproto.label.queryLabels?{urlencode(query)}")
        if not isinstance(page.get("labels"), list):
            raise VerificationError("label query omitted labels")
        labels.extend(page["labels"])
        cursor = page.get("cursor")
        if not cursor:
            return labels
        if not isinstance(cursor, str) or cursor in seen:
            raise VerificationError("label query returned an invalid cursor")
        seen.add(cursor)
    raise VerificationError("label query exceeded page limit")


def service_identity(config_path):
    """Read systemd PID and verify configuration predates that process."""
    import os
    from pathlib import Path
    import subprocess
    import time
    pid = int(subprocess.check_output(
        ["systemctl", "show", "spoiler-pipeline.service", "--property=MainPID", "--value"],
        text=True, timeout=5).strip())
    if pid <= 0:
        raise VerificationError("pipeline service is not running")
    stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    ticks = int(stat[stat.rfind(")") + 2:].split()[19])
    uptime = float(Path("/proc/uptime").read_text(encoding="utf-8").split()[0])
    start = time.time() - uptime + ticks / os.sysconf("SC_CLK_TCK")
    if Path(config_path).stat().st_mtime > start:
        raise VerificationError("configuration changed after service start; cannot verify active settings")
    return pid


def write_report(path, report, *, create=False):
    """Keep public identifiers in a private report and persist partial evidence."""
    import json
    import os
    flags = os.O_WRONLY | os.O_CREAT | (os.O_EXCL if create else os.O_TRUNC)
    fd = os.open(path, flags, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as out:
        json.dump(report, out, indent=2)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())


async def observe(args, config, sessions, detector, report, report_path, config_bytes, pid):
    """Create the posts after stream readiness, then collect bounded evidence."""
    import asyncio
    import hashlib
    import json
    import time
    from pathlib import Path
    from urllib.parse import urlencode
    from websockets.asyncio.client import connect
    from Bluesky_interface.post_fetcher_interface import jetstream_subscription_url

    def get_health():
        if Path(args.config).read_bytes() != config_bytes or service_identity(args.config) != pid:
            raise VerificationError("configuration or service changed during the test")
        tag_file = getattr(args, "tag_file", None)
        if tag_file is not None and (Path(tag_file).read_bytes() != args.tag_bytes
                                     or service_identity(tag_file) != pid):
            raise VerificationError("detector rules or service changed during the test")
        health = request_json(f"http://127.0.0.1:{config['metrics']['port']}/health")
        if (health.get("status") != "active" or health.get("snapshot_error") is not None
                or not isinstance(health.get("snapshot_age_seconds"), (int, float))
                or health["snapshot_age_seconds"] > 15):
            raise VerificationError("metrics gateway is unhealthy")
        snap = request_json(f"http://127.0.0.1:{config['metrics']['port']}/metrics")
        check_health(snap, datetime.now(timezone.utc))
        return snap

    reader = config["reader"]
    endpoint = reader["endpoints"][0]
    if not endpoint.startswith("wss://"):
        raise VerificationError("test Jetstream endpoint must use wss")
    initial_health = await asyncio.to_thread(get_health)
    report["initial_health"] = {"generated_at": initial_health["generated_at"], "stream": initial_health["stream"],
                                "supervision": initial_health["supervision"]}
    seen = {}
    ready = asyncio.Event()
    wanted = {session["did"] for session in sessions}

    async def receive(ws):
        while True:
            raw = await asyncio.wait_for(ws.recv(), timeout=30)
            event = json.loads(raw)
            if not isinstance(event, dict):
                raise VerificationError("invalid Jetstream event")
            ready.set()
            if event.get("did") in wanted:
                post = event_post(event)
                if post:
                    seen[(post[0], post[1])] = post[2]

    url = jetstream_subscription_url(endpoint)
    async with connect(url, open_timeout=10, ping_interval=20, ping_timeout=20,
                       max_size=reader.get("max_message_bytes", 4194304)) as ws:
        task = asyncio.create_task(receive(ws))
        try:
            await asyncio.wait_for(ready.wait(), timeout=30)
            if task.done():
                task.result()
            await asyncio.to_thread(get_health)
            for role, session in zip(("positive", "negative"), sessions):
                marker = hashlib.sha256(f"{time.time_ns()}-{role}".encode()).hexdigest()[:16]
                text = f"Controlled test {marker}: {detector.tags[0]}"
                if not detector.detect(text).is_spoiler:
                    raise VerificationError("configured tag does not match generated post")
                record = {"$type": "app.bsky.feed.post", "text": text,
                          "createdAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")}
                result = await asyncio.to_thread(
                    request_json, session["pds"] + "/xrpc/com.atproto.repo.createRecord",
                    {"repo": session["did"], "collection": "app.bsky.feed.post", "record": record},
                    session["token"])
                uri, cid = result.get("uri"), result.get("cid")
                if (not isinstance(uri, str) or not uri.startswith(f"at://{session['did']}/app.bsky.feed.post/")
                        or len(uri.rsplit("/", 1)[-1]) == 0 or not isinstance(cid, str) or not cid):
                    raise VerificationError("post creation response lacks the expected URI and CID")
                report["posts"][role] = {"uri": uri, "cid": cid, "marker": marker,
                                         "created_at": record["createdAt"]}
                print(f"Created {role} post: {uri} (CID {cid})", flush=True)
                write_report(report_path, report)
            started = time.monotonic()
            negative_seen_at = None
            positive_ok = False
            report["health_samples"] = 0
            source = config["publishers"]["live"]["labeler_did"]
            while time.monotonic() - started <= args.positive_timeout:
                if task.done():
                    task.result()
                    raise VerificationError("Jetstream observer stopped")
                snap = await asyncio.to_thread(get_health)
                report["health_samples"] += 1
                report["last_health"] = {"generated_at": snap["generated_at"], "stream": snap["stream"],
                                         "supervision": snap["supervision"]}
                now = datetime.now(timezone.utc)
                positive = report["posts"]["positive"]
                negative = report["posts"]["negative"]
                for role, post in (("positive", positive), ("negative", negative)):
                    stamp = seen.get((post["uri"], post["cid"]))
                    if stamp:
                        post["jetstream_time_us"] = stamp
                positive_labels = await asyncio.to_thread(query_labels, args.label_service, source, positive["uri"])
                active_positive = active_labels(positive_labels, source, positive["uri"], now)
                recent = snap.get("recent_spoilers", [])
                positive_ok = ("jetstream_time_us" in positive
                    and any(item.get("cid") == positive["cid"] and item.get("val") == detector.label_value
                            for item in active_positive)
                    and any(item.get("post_uri") == positive["uri"] and item.get("post_cid") == positive["cid"]
                            and item.get("label_value") == detector.label_value for item in recent))
                negative_labels = await asyncio.to_thread(query_labels, args.label_service, source, negative["uri"])
                if active_labels(negative_labels, source, negative["uri"], now):
                    report["status"] = "failed"
                    report["reason"] = "unapproved author received an active label"
                    return
                snap = await asyncio.to_thread(get_health)
                if time.monotonic() - started > args.positive_timeout:
                    break
                if "jetstream_time_us" in negative:
                    stream = snap["stream"]
                    lag = stream.get("source_lag_seconds")
                    generated = datetime.fromisoformat(snap["generated_at"].replace("Z", "+00:00"))
                    if isinstance(lag, (int, float)) and (generated.timestamp() - lag) * 1_000_000 >= negative["jetstream_time_us"]:
                        if negative_seen_at is None:
                            negative_seen_at = time.monotonic()
                if positive_ok and negative_seen_at is not None and time.monotonic() - negative_seen_at >= args.negative_window:
                    for role, session in zip(("positive", "negative"), sessions):
                        post = report["posts"][role]
                        query = urlencode({"repo": session["did"], "collection": "app.bsky.feed.post",
                                           "rkey": post["uri"].rsplit("/", 1)[-1]})
                        current = await asyncio.to_thread(request_json,
                            session["pds"] + "/xrpc/com.atproto.repo.getRecord?" + query)
                        if current.get("uri") != post["uri"] or current.get("cid") != post["cid"]:
                            raise VerificationError("test post was edited, deleted, or could not be verified")
                    final_negative = await asyncio.to_thread(query_labels, args.label_service, source, negative["uri"])
                    if active_labels(final_negative, source, negative["uri"], datetime.now(timezone.utc)):
                        report["status"] = "failed"
                        report["reason"] = "unapproved author received an active label"
                        return
                    await asyncio.to_thread(get_health)
                    if task.done():
                        task.result()
                        raise VerificationError("Jetstream observer stopped")
                    if time.monotonic() - started > args.positive_timeout:
                        break
                    report["status"] = "verified"
                    report["positive_publication_observed"] = True
                    report["negative_observation_seconds"] = time.monotonic() - negative_seen_at
                    report["reason"] = "positive label and bounded negative observation verified"
                    return
                await asyncio.sleep(args.poll_interval)
            report["reason"] = "timed out waiting for complete evidence"
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


def main(argv=None):
    """Run only on explicit invocation; credentials are entered privately."""
    import argparse
    import asyncio
    import getpass
    import hashlib
    import json
    import math
    from pathlib import Path
    import sys
    from spoiler_interface.spoiler_interface import load_keyword_detector

    parser = argparse.ArgumentParser(description="Create two public posts and verify the controlled live pipeline")
    parser.add_argument("--config", default="/etc/spoiler-pipeline/pipeline.json")
    parser.add_argument("--release-dir", default="/opt/spoiler-pipeline/current")
    parser.add_argument("--label-service", required=True, help="public Ozone HTTPS origin")
    parser.add_argument("--approved", required=True, help="approved account handle or DID")
    parser.add_argument("--unapproved", required=True, help="unapproved account handle or DID")
    parser.add_argument("--approved-pds", default="https://bsky.social")
    parser.add_argument("--unapproved-pds", default="https://bsky.social")
    parser.add_argument("--report", required=True, help="new private JSON evidence file")
    parser.add_argument("--positive-timeout", type=float, default=300)
    parser.add_argument("--negative-window", type=float, default=120)
    parser.add_argument("--poll-interval", type=float, default=5)
    args = parser.parse_args(argv)
    if (not all(math.isfinite(x) for x in (args.negative_window, args.poll_interval, args.positive_timeout))
            or args.negative_window <= 0 or args.poll_interval <= 0
            or args.positive_timeout <= args.negative_window):
        parser.error("timeouts must be positive and positive timeout must exceed negative window")
    report_created = False
    report = {"status": "inconclusive", "reason": "test did not complete", "posts": {},
              "started_at": datetime.now(timezone.utc).isoformat(),
              "limitations": ["A negative result is a bounded observation, not proof of future absence.",
                              "Publisher guard behavior is covered separately by isolated tests.",
                              "Subscriber warning display requires manual confirmation."]}
    try:
        args.label_service = https_origin(args.label_service)
        pdss = [https_origin(args.approved_pds), https_origin(args.unapproved_pds)]
        config_bytes = Path(args.config).read_bytes()
        config = json.loads(config_bytes)
        if (config["reader"].get("input") is not None or not config["reader"].get("enabled")
                or config["metrics"].get("host") != "127.0.0.1" or not config["metrics"].get("enabled")):
            raise VerificationError("live reader and loopback metrics must be enabled")
        pid = service_identity(args.config)
        import os
        command = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
        if (b"--config" not in command or command.index(b"--config") + 1 >= len(command)
                or os.fsdecode(command[command.index(b"--config") + 1]) != args.config
                or not os.path.samefile(f"/proc/{pid}/cwd", args.release_dir)):
            raise VerificationError("service config or release does not match the requested test")
        tags = Path(config["detectors"]["tag_config"])
        if not tags.is_absolute():
            tags = Path(args.release_dir) / tags
        args.tag_file = tags
        args.tag_bytes = tags.read_bytes()
        if service_identity(tags) != pid:
            raise VerificationError("service changed before reading detector rules")
        detector = load_keyword_detector(tags)
        if not detector.tags or not detector.label_value:
            raise VerificationError("detector must have a tag and label value")
        report.update(config_sha256=hashlib.sha256(config_bytes).hexdigest(),
                      detector_rules_sha256=hashlib.sha256(args.tag_bytes).hexdigest(), service_pid=pid,
                      labeler_did=config["publishers"]["live"]["labeler_did"],
                      label_service=args.label_service, label_value=detector.label_value)
        release_commit = Path(args.release_dir) / "COMMIT"
        if release_commit.is_file():
            report["release_commit"] = release_commit.read_text(encoding="utf-8").strip()
        write_report(args.report, report, create=True)
        report_created = True
        if not sys.stdin.isatty():
            raise VerificationError("an interactive terminal is required for hidden password entry")
        sessions = []
        for role, identifier, pds in zip(("approved", "unapproved"), (args.approved, args.unapproved), pdss):
            password = getpass.getpass(f"{role} author app password (input hidden): ")
            result = request_json(pds + "/xrpc/com.atproto.server.createSession",
                                  {"identifier": identifier, "password": password})
            del password
            did, token = result.get("did"), result.get("accessJwt")
            if not isinstance(did, str) or not did.startswith("did:") or not isinstance(token, str) or not token:
                raise VerificationError("author session response is incomplete")
            sessions.append({"did": did, "token": token, "pds": session_pds(result, pds)})
        check_configuration(config, sessions[0]["did"], sessions[1]["did"])
        report["author_dids"] = {"approved": sessions[0]["did"], "unapproved": sessions[1]["did"]}
        report["allowlists"] = {"reader": config["reader"]["author_dids"],
                                "publisher": config["publishers"]["author_dids"]}
        write_report(args.report, report)
        asyncio.run(observe(args, config, sessions, detector, report, args.report, config_bytes, pid))
    except (Exception, KeyboardInterrupt) as error:
        detail = str(error) if isinstance(error, VerificationError) else type(error).__name__
        report["reason"] = f"inconclusive: {detail}"
        print(f"Live test did not complete: {detail}", file=sys.stderr)
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        if report_created:
            try:
                write_report(args.report, report)
            except OSError:
                report["status"] = "inconclusive"
                print("Unable to update evidence report; preserve any earlier copy.", file=sys.stderr)
    print(f"Result: {report['status']}; report: {args.report}")
    return 0 if report["status"] == "verified" else 1


if __name__ == "__main__":
    raise SystemExit(main())
