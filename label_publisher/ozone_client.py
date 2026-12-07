"""Live label client that emits CID-scoped labels through an Ozone labeler.

The client authenticates as a labeler team member (moderator role) on its own
PDS with ``com.atproto.server.createSession`` and sends
``tools.ozone.moderation.emitEvent`` to that PDS with an ``atproto-proxy``
header naming the Ozone service. Each request carries the label job ID as
``externalId`` so a resend after a lost response is reported by Ozone as
``DuplicateExternalId`` instead of creating a second moderation event.

References:

* XRPC methods, proxying, error bodies, and status codes:
  https://atproto.com/specs/xrpc
* emitEvent input and errors: lexicons/tools/ozone/moderation/emitEvent.json
* modEventLabel and modTool: lexicons/tools/ozone/moderation/defs.json
* createSession / refreshSession:
  lexicons/com/atproto/server/createSession.json and refreshSession.json
  (all in https://github.com/bluesky-social/atproto)

Credentials are read from the environment by the caller and are never
included in exception messages, ``repr`` output, or logs.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
import http.client
import json
import re
import time
from typing import Any, Callable, Mapping, Protocol
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from label_publisher.errors import (
    EXIT_LABELER_REJECTED,
    EXIT_LOGIN_RATE_LIMITED,
    PermanentPublicationError,
    PublisherHalt,
    RateLimitedPublicationError,
    TransientPublicationError,
)
from spoiler_interface.spoiler_interface import LabelJob


IDENTIFIER_ENV = "SPOILER_LABELER_IDENTIFIER"
PASSWORD_ENV = "SPOILER_LABELER_APP_PASSWORD"

CREATE_SESSION = "com.atproto.server.createSession"
REFRESH_SESSION = "com.atproto.server.refreshSession"
EMIT_EVENT = "tools.ozone.moderation.emitEvent"

# Upper bound of HTTP requests one publish() can make: emitEvent, then on an
# expired access token refreshSession, a re-login if the refresh token is also
# rejected, and the resend. A first-time login replaces the leading emitEvent
# slot because a re-login is never allowed within the login interval. The
# coordinator multiplies this by the request timeout to keep a claimed batch
# inside its lease.
WORST_CASE_REQUESTS_PER_PUBLISH = 4

_TRANSIENT_STATUSES = {500, 502, 503, 504}
_DID_PATTERN = re.compile(r"^did:(plc|web):[A-Za-z0-9._:%-]+$")
_SERVICE_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")
_MAX_ERROR_TEXT = 300


@dataclass(frozen=True, slots=True)
class HttpResponse:
    status: int
    headers: Mapping[str, str]
    body: bytes


class TransportError(Exception):
    """The request did not produce an HTTP response (timeout, DNS, reset)."""


class HttpTransport(Protocol):
    def post(
        self,
        url: str,
        *,
        headers: Mapping[str, str],
        body: bytes,
        timeout: float,
    ) -> HttpResponse: ...


class _NoRedirect(HTTPRedirectHandler):
    """Return redirect responses without forwarding credentials to another URL."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class UrllibTransport:
    """Standard-library HTTPS transport; every HTTP status becomes a response."""

    def post(
        self,
        url: str,
        *,
        headers: Mapping[str, str],
        body: bytes,
        timeout: float,
    ) -> HttpResponse:
        request = Request(url, data=body, headers=dict(headers), method="POST")
        try:
            with build_opener(_NoRedirect()).open(request, timeout=timeout) as response:
                return HttpResponse(
                    status=int(response.status),
                    headers={key.lower(): value for key, value in response.headers.items()},
                    body=response.read(),
                )
        except HTTPError as error:
            try:
                error_body = error.read()
            finally:
                error.close()
            return HttpResponse(
                status=int(error.code),
                headers={key.lower(): value for key, value in (error.headers or {}).items()},
                body=error_body,
            )
        except (URLError, TimeoutError, OSError, http.client.HTTPException) as error:
            reason = getattr(error, "reason", error)
            raise TransportError(f"{type(error).__name__}: {reason}") from None


@dataclass(frozen=True, slots=True)
class LiveLabelerSettings:
    """Non-secret live publisher settings from ``publishers.live``."""

    pds_url: str
    labeler_did: str
    service_id: str = "atproto_labeler"
    request_timeout_seconds: float = 10.0
    mod_tool_name: str = "bluesky-spoiler-detection"
    login_min_interval_seconds: float = 60.0

    @classmethod
    def from_config(cls, raw: Any) -> "LiveLabelerSettings":
        if not isinstance(raw, dict):
            raise ValueError("publishers.live must be an object when dry_run is false")
        try:
            settings = cls(
                pds_url=str(raw["pds_url"]),
                labeler_did=str(raw["labeler_did"]),
                service_id=str(raw.get("service_id", "atproto_labeler")),
                request_timeout_seconds=float(raw.get("request_timeout_seconds", 10.0)),
                mod_tool_name=str(raw.get("mod_tool_name", "bluesky-spoiler-detection")),
                login_min_interval_seconds=float(
                    raw.get("login_min_interval_seconds", 60.0)
                ),
            )
        except KeyError as error:
            raise ValueError(f"publishers.live.{error.args[0]} is required") from None
        settings.validate()
        return settings

    def validate(self) -> None:
        try:
            parts = urlsplit(self.pds_url)
            # Accessing port validates its syntax and range.
            _port = parts.port
            valid_origin = (
                parts.scheme == "https"
                and bool(parts.hostname)
                and parts.username is None
                and parts.password is None
                and parts.path in ("", "/")
                and "?" not in self.pds_url
                and "#" not in self.pds_url
                and not any(char.isspace() for char in self.pds_url)
                and "REPLACE" not in self.pds_url.upper()
            )
        except ValueError:
            valid_origin = False
        if not valid_origin:
            raise ValueError("publishers.live.pds_url must be an https:// PDS origin without credentials or a path")
        if not _DID_PATTERN.match(self.labeler_did) or "REPLACE" in self.labeler_did.upper():
            raise ValueError("publishers.live.labeler_did must be the Ozone service did:plc or did:web")
        if not _SERVICE_ID_PATTERN.match(self.service_id):
            raise ValueError("publishers.live.service_id must be a DID service fragment without '#'")
        if self.request_timeout_seconds <= 0:
            raise ValueError("publishers.live.request_timeout_seconds must be positive")
        if not self.mod_tool_name.strip():
            raise ValueError("publishers.live.mod_tool_name must not be empty")
        if self.login_min_interval_seconds < 0:
            raise ValueError("publishers.live.login_min_interval_seconds must not be negative")

    @property
    def proxy_header(self) -> str:
        return f"{self.labeler_did}#{self.service_id}"

    @property
    def worst_case_publish_seconds(self) -> float:
        return WORST_CASE_REQUESTS_PER_PUBLISH * self.request_timeout_seconds

    def endpoint(self, nsid: str) -> str:
        return f"{self.pds_url.rstrip('/')}/xrpc/{nsid}"


def credentials_from_environment(environ: Mapping[str, str]) -> tuple[str, str]:
    """Return (identifier, app password) or name the missing variables."""
    missing = [name for name in (IDENTIFIER_ENV, PASSWORD_ENV) if not environ.get(name, "").strip()]
    if missing:
        raise ValueError(
            "live publishing requires environment variable(s): " + ", ".join(missing)
        )
    return environ[IDENTIFIER_ENV].strip(), environ[PASSWORD_ENV]


def parse_retry_after(value: str | None, *, now: float | None = None) -> float | None:
    """Parse ``Retry-After`` as delta-seconds or an HTTP date."""
    if value is None or not value.strip():
        return None
    text = value.strip()
    if text.isdigit():
        return float(text)
    try:
        target = parsedate_to_datetime(text)
    except (TypeError, ValueError, IndexError):
        return None
    if target is None or target.tzinfo is None:
        return None
    current = time.time() if now is None else now
    return max(0.0, target.timestamp() - current)


@dataclass(slots=True)
class _Session:
    access_jwt: str = field(repr=False)
    refresh_jwt: str = field(repr=False)
    did: str


def _xrpc_error(response: HttpResponse) -> tuple[str | None, str]:
    """Return the XRPC error name and message; non-JSON bodies have no name."""
    try:
        payload = json.loads(response.body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None, ""
    if not isinstance(payload, dict):
        return None, ""
    name = payload.get("error")
    message = payload.get("message")
    return (
        name if isinstance(name, str) else None,
        message if isinstance(message, str) else "",
    )


class OzoneLabelClient:
    """``LabelClient`` that publishes through Ozone's emitEvent procedure."""

    def __init__(
        self,
        settings: LiveLabelerSettings,
        *,
        identifier: str,
        password: str,
        transport: HttpTransport | None = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        settings.validate()
        if not identifier or not password:
            raise ValueError("labeler identifier and app password are required")
        self.settings = settings
        self._identifier = identifier
        self._password = password
        self._transport = transport if transport is not None else UrllibTransport()
        self._clock = clock
        self._session: _Session | None = None
        self._last_login_at: float | None = None
        self.login_attempts = 0

    def __repr__(self) -> str:
        return (
            f"OzoneLabelClient(pds_url={self.settings.pds_url!r}, "
            f"labeler_did={self.settings.labeler_did!r}, "
            f"authenticated={self._session is not None})"
        )

    # -- secret hygiene -------------------------------------------------

    def _redact(self, text: str) -> str:
        secrets = [self._password]
        if self._session is not None:
            secrets.extend((self._session.access_jwt, self._session.refresh_jwt))
        for secret in secrets:
            if secret:
                text = text.replace(secret, "[redacted]")
        return text

    def _describe(self, nsid: str, response: HttpResponse) -> str:
        name, message = _xrpc_error(response)
        detail = f"{nsid} HTTP {response.status}"
        if name:
            detail += f" {name}"
        if message:
            detail += f": {message[:_MAX_ERROR_TEXT]}"
        return self._redact(detail)

    # -- transport ------------------------------------------------------

    def _post(
        self,
        nsid: str,
        *,
        payload: dict[str, Any] | None,
        bearer: str | None,
        proxy: bool = False,
    ) -> HttpResponse:
        headers = {"Accept": "application/json"}
        body = b""
        if payload is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        if bearer is not None:
            headers["Authorization"] = f"Bearer {bearer}"
        if proxy:
            headers["atproto-proxy"] = self.settings.proxy_header
        try:
            return self._transport.post(
                self.settings.endpoint(nsid),
                headers=headers,
                body=body,
                timeout=self.settings.request_timeout_seconds,
            )
        except TransportError as error:
            raise TransientPublicationError(
                self._redact(f"{nsid} request failed: {error}")
            ) from None

    # -- session --------------------------------------------------------

    def _login(self) -> _Session:
        now = self._clock()
        if (
            self._last_login_at is not None
            and now - self._last_login_at < self.settings.login_min_interval_seconds
        ):
            # Never spend the account's createSession budget in a loop. The job
            # is retried after the interval instead of logging in again now.
            raise TransientPublicationError(
                "labeler login deferred by the minimum login interval",
                retry_after_seconds=self.settings.login_min_interval_seconds
                - (now - self._last_login_at),
            )
        self._last_login_at = now
        self.login_attempts += 1
        self._session = None
        response = self._post(
            CREATE_SESSION,
            payload={"identifier": self._identifier, "password": self._password},
            bearer=None,
        )
        if response.status == 429:
            raise PublisherHalt(
                EXIT_LOGIN_RATE_LIMITED,
                self._describe(CREATE_SESSION, response),
            )
        if response.status in _TRANSIENT_STATUSES:
            raise TransientPublicationError(self._describe(CREATE_SESSION, response))
        if response.status != 200:
            raise PublisherHalt(
                EXIT_LABELER_REJECTED,
                self._describe(CREATE_SESSION, response),
            )
        self._session = self._parse_session(response)
        return self._session

    def _parse_session(self, response: HttpResponse) -> _Session:
        try:
            payload = json.loads(response.body.decode("utf-8"))
            session = _Session(
                access_jwt=payload["accessJwt"],
                refresh_jwt=payload["refreshJwt"],
                did=payload["did"],
            )
        except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError):
            raise PublisherHalt(
                EXIT_LABELER_REJECTED,
                "labeler session response did not contain accessJwt, refreshJwt, and did",
            ) from None
        if not all(
            isinstance(value, str) and value
            for value in (session.access_jwt, session.refresh_jwt, session.did)
        ):
            raise PublisherHalt(
                EXIT_LABELER_REJECTED,
                "labeler session response contained invalid token or DID values",
            )
        return session

    def _refresh(self, session: _Session) -> _Session:
        response = self._post(REFRESH_SESSION, payload=None, bearer=session.refresh_jwt)
        if response.status == 200:
            self._session = self._parse_session(response)
            return self._session
        name, _message = _xrpc_error(response)
        if response.status == 429:
            raise RateLimitedPublicationError(
                self._describe(REFRESH_SESSION, response),
                retry_after_seconds=parse_retry_after(response.headers.get("retry-after")),
            )
        if response.status in _TRANSIENT_STATUSES:
            raise TransientPublicationError(self._describe(REFRESH_SESSION, response))
        if name in {"ExpiredToken", "InvalidToken"} or response.status == 401:
            # The refresh token is no longer usable; one gated re-login.
            return self._login()
        raise PublisherHalt(EXIT_LABELER_REJECTED, self._describe(REFRESH_SESSION, response))

    # -- publication ----------------------------------------------------

    def label_request(self, job: LabelJob, session_did: str) -> dict[str, Any]:
        """Build the emitEvent body that applies ``job.label_value``."""
        return {
            "event": {
                "$type": "tools.ozone.moderation.defs#modEventLabel",
                "createLabelVals": [job.label_value],
                "negateLabelVals": [],
            },
            "subject": {
                "$type": "com.atproto.repo.strongRef",
                "uri": job.post_uri,
                "cid": job.post_cid,
            },
            "createdBy": session_did,
            "modTool": {
                "name": self.settings.mod_tool_name,
                "meta": {"jobId": job.job_id, "detectorVersion": job.detector_version},
            },
            "externalId": job.job_id,
        }

    def _emit(self, job: LabelJob, session: _Session) -> HttpResponse:
        return self._post(
            EMIT_EVENT,
            payload=self.label_request(job, session.did),
            bearer=session.access_jwt,
            proxy=True,
        )

    def publish(self, job: LabelJob) -> None:
        session = self._session if self._session is not None else self._login()
        response = self._emit(job, session)
        name, _message = _xrpc_error(response)
        if name == "ExpiredToken":
            session = self._refresh(session)
            response = self._emit(job, session)
            name, _message = _xrpc_error(response)
        self._classify_emit(response, name)

    def _classify_emit(self, response: HttpResponse, name: str | None) -> None:
        status = response.status
        if 200 <= status < 300:
            return
        if 300 <= status < 400:
            raise PublisherHalt(EXIT_LABELER_REJECTED, self._describe(EMIT_EVENT, response))
        if name == "DuplicateExternalId":
            # Ozone already recorded this job's label event: an earlier
            # response was lost. Acknowledging is correct and idempotent.
            return
        description = self._describe(EMIT_EVENT, response)
        if name == "SubjectHasAction":
            raise PermanentPublicationError(description)
        if name == "ExpiredToken":
            raise TransientPublicationError(description)
        if status == 429:
            raise RateLimitedPublicationError(
                description,
                retry_after_seconds=parse_retry_after(response.headers.get("retry-after")),
            )
        if status in {401, 403, 404}:
            raise PublisherHalt(EXIT_LABELER_REJECTED, description)
        if status in _TRANSIENT_STATUSES:
            raise TransientPublicationError(description)
        if 400 <= status < 600:
            # Includes 501, which XRPC says must not be retried.
            raise PermanentPublicationError(description)
        raise TransientPublicationError(description)
