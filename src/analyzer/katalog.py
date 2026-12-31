"""HTTP client for the katalog Spring app: fetch item detail, upload
segments/chapters (with what each read of a header was), bookkeep steps,
fail items, and claim the backfills' titles. JWT token is cached and
re-fetched on 401.

Work is no longer claimed over HTTP — the analyzer is a pure Kafka
consumer (see worker.run_event_consumer). This client only performs the
per-item reads + writes the pipeline needs once an event has told it
which item to process.

Every request asks for names (mounts.ASK). Where an answer holds them, a
file's path is made of its name here, where the answer is read, and what a
report says of a path is the name again."""

from __future__ import annotations

import json
import math
import re
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any

import httpx
import structlog

from . import mounts, names, reasons
from .libv2_records import LIBV2_RECORDS

if TYPE_CHECKING:
    from .pipelines.captions import CaptionsRead

log = structlog.get_logger(__name__)

# Refresh tokens a bit before they expire; Keycloak default is 300s for
# client_credentials, giving us a 30s safety margin.
TOKEN_REFRESH_LEAD_SECONDS = 30


class ClaimTimedOut(Exception):
    """The catalog did not answer a claim in time: it is there, and slow."""


# What says that the catalog is away, or takes nothing from this worker: what
# a gateway answers while nothing answers behind it, or a service that starts
# or stops (502, 503, 504); a caller it does not admit (401: the token; 403:
# the token's roles) and one that is to come later (408, 429). None of these
# is of one title: on the routes this client calls, katalog-manager answers 401
# and 403 before it looks at what is asked about.
AWAY_STATUSES = frozenset({401, 403, 408, 429, 502, 503, 504})

# What a 503 to a record's read says, in its `reason`, of a title that waits
# for its storage: the storage is away, or has no room.
WAITS = frozenset({"storage-away", "no-room"})


class Waits(Exception):
    """The catalog answers that a title waits for its storage: its steps say
    so already, no attempt is counted, and the catalog sends the message
    again. Nothing is reported."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _waits_for(resp: httpx.Response) -> str | None:
    """What a 503 says the title waits for; None for any other."""
    try:
        reason = resp.json()["reason"]
    except (ValueError, KeyError, TypeError):
        return None
    return reason if isinstance(reason, str) and reason in WAITS else None


class Unavailable(Exception):
    """The catalog cannot answer: it (or the token endpoint) is not reached,
    does not answer in time, or answers one of AWAY_STATUSES; for a step list
    also an answer that cannot be read. Nothing is known then, or nothing was
    taken, so the message in hand must not be committed, however long this
    lasts. Any other 4xx is not this (the token endpoint's apart: NoToken, and
    a report of a failure: NotRecorded). Its kind ServerError is waited with
    only so long."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        # The error's class name or the status: never an address.
        self.reason = reason


class ServerError(Unavailable):
    """The catalog is there and answers with a server error none of
    AWAY_STATUSES, a plain 500. That may be of the one title asked about, so
    it is waited with only so long (worker.SERVER_ERROR_WAIT_SECONDS); see
    KatalogClient.server_errors_refused."""


class NoToken(Unavailable):
    """The token endpoint gave no token, whatever it answered, a 4xx too: a
    changed secret or a removed client is no title's fault, and no title may
    fail for it."""


class NotRecorded(Unavailable):
    """The catalog did not take the report of a failure, whatever it answered.
    The message of the title that failed is not committed before it has,
    however long this lasts."""


@dataclass(frozen=True)
class CaptionsJob:
    """An original the captions backfill handed out: the original
    (source_id, what its PUT names) and its title (item_id), where it lies
    (path), how many video packets a window decodes as the claim names it
    (packets, any value it gives; None: it names none - the read reads the
    plan's 48, and fails a claim that names another), the claim's token, and
    the length its source record says (duration_ms, its
    container.durationMs: the read's span falls back on it), and whether the
    catalog asks for the scan of every packet with it (scan: true alone asks,
    anything else is an ordinary read)."""

    source_id: str
    path: str
    token: str
    item_id: str | None = None
    packets: Any = None
    duration_ms: int | None = None
    scan: bool = False
    # Whether the claim named its file, why that name can't be used here
    # (answer, volume), and the names to ask the disk about before a read
    # (mounts.check).
    named: bool = False
    fault: tuple[str, str] | None = None
    opened: tuple[str, ...] = ()


@dataclass(frozen=True)
class CaptionsClaim:
    """The catalog's answer to a captions claim: the originals to read and
    the claim's deadline, or none and why (idle), with how long to wait
    (retry_after_s). malformed counts the originals handed out without a
    sourceId or a path, passed over."""

    jobs: list[CaptionsJob] = field(default_factory=list)
    deadline: float | None = None
    idle: str | None = None
    retry_after_s: float | None = None
    malformed: int = 0


def _revision(value: Any) -> int | None:
    """The match's revision of an item's record; None for anything but a
    whole number, as from a catalog that says none."""
    return value if isinstance(value, int) and not isinstance(value, bool) else None


@dataclass
class ClaimedItem:
    id: str
    type: str
    title: str
    year: int | None
    duration_ms: int | None
    path: str
    # Season + episode coords + TMDB IDs flow through from the item
    # detail so the TIDB pipeline can ask
    # `GET /v2/media?tmdb_id=…&season=…&episode=…`. Movies carry their
    # own TMDB ID; episodes inherit it from the parent series. Either
    # may be None — TIDB pipeline skips the call when there's nothing
    # to ask for.
    season_number: int | None = None
    episode_number: int | None = None
    series_tmdb_id: str | None = None
    movie_tmdb_id: str | None = None
    # Which match of the title (an episode's: of its series) those ids are of,
    # as the catalog counts them; None from a catalog that says none. It goes
    # back with the segments: what was looked up for a match the title no
    # longer has is not taken.
    match_revision: int | None = None
    series_title: str | None = None
    # Whether the item has its OWN poster/backdrop (ignoring the series
    # fallback), so the keyframe pipeline only fills genuine gaps.
    has_own_poster: bool = False
    has_own_backdrop: bool = False
    # library.storage of the record, as it came (storage.parse): the storage
    # the title is on, of several. None with one.
    storage: object = None
    # Of a sibling, in the pass of a title on a storage of several (apart.py):
    # its storage (storage.Storage) where it is another than the title's, and
    # whether that one is not there.
    on: object = None
    away: bool = False
    # Whether the record named its file, why a name of it can't be used here
    # (answer, volume: nothing is opened then), and the names to ask the disk
    # about before a pass (mounts.check).
    named: bool = False
    fault: tuple[str, str] | None = None
    opened: tuple[str, ...] = ()

    @property
    def tmdb_id(self) -> str | None:
        """Pick the TMDB ID applicable to this item's media type."""
        if self.type == "movie":
            return self.movie_tmdb_id
        if self.type == "episode":
            return self.series_tmdb_id
        return None


class KatalogClient:
    def __init__(
        self,
        base_url: str,
        token_url: str,
        client_id: str,
        client_secret: str,
        timeout_seconds: float = 30.0,
    ) -> None:
        self._base = base_url.rstrip("/")
        self._token_url = token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self._http = httpx.Client(timeout=timeout_seconds)
        self._token: str | None = None
        self._token_expires_at: float = 0.0
        # per thread: see server_errors_refused
        self._local = threading.local()

    def close(self) -> None:
        self._http.close()

    # ---------------------------------------------------------------- auth
    def _ensure_token(self) -> str:
        if self._token and time.time() < self._token_expires_at:
            return self._token
        try:
            resp = self._http.post(
                self._token_url,
                data={
                    "grant_type": "client_credentials",
                    "client_id": self._client_id,
                    "client_secret": self._client_secret,
                },
            )
            resp.raise_for_status()
            body = resp.json()
            token = body["access_token"]
            ttl = int(body.get("expires_in", 60))
        except httpx.TransportError:
            raise  # not reached: the caller's to read, as for the catalog
        except Exception as e:
            refused = e.response if isinstance(e, httpx.HTTPStatusError) else None
            reason = f"http {refused.status_code}" if refused is not None else type(e).__name__
            # never what was sent, and of the answer its error code alone
            log.error("oidc.token_refused", reason=reason, error=_oauth_error(refused))
            raise NoToken(reason) from e
        self._token = token
        self._token_expires_at = time.time() + ttl - TOKEN_REFRESH_LEAD_SECONDS
        log.debug("oidc.token_refreshed", expires_in=ttl)
        return self._token

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._ensure_token()}", **mounts.ASK}

    def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        url = f"{self._base}{path}"
        extra = kwargs.pop("extra_headers", None)
        for attempt in range(2):
            headers = self._headers()
            if extra:
                headers.update(extra)
            resp = self._http.request(method, url, headers=headers, **kwargs)
            if resp.status_code == 401 and attempt == 0:
                # Token revoked / rotated; force-refresh and retry once.
                self._token = None
                self._token_expires_at = 0
                continue
            return resp
        return resp  # type: ignore[return-value]

    @contextmanager
    def server_errors_refused(self, refused: bool) -> Iterator[None]:
        """While the body runs, with `refused`: a server error of the
        catalog's own (ServerError) to this thread is waited with no longer,
        and raises httpx.HTTPStatusError, as a refusal does."""
        self._local.refused = refused
        try:
            yield
        finally:
            self._local.refused = False

    def _ask(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        """A request the commit of the message in hand depends on. Raises
        Unavailable when no answer comes, it is one of AWAY_STATUSES or there
        is no token (NoToken), and ServerError for any other 5xx; any other
        status is the caller's to read."""
        try:
            resp = self._request(method, path, **kwargs)
        except httpx.TransportError as e:
            raise Unavailable(type(e).__name__) from e
        if method == "GET" and resp.status_code == 503 \
                and (waits := _waits_for(resp)) is not None:
            raise Waits(waits)
        if resp.status_code in AWAY_STATUSES:
            raise Unavailable(f"http {resp.status_code}")
        if resp.status_code >= 500:
            if getattr(self._local, "refused", False):
                resp.raise_for_status()
            raise ServerError(f"http {resp.status_code}")
        return resp

    # -------------------------------------------------------- item detail
    @staticmethod
    def _item_from_json(
        it: dict[str, Any], headers: httpx.Headers | None = None
    ) -> ClaimedItem:
        """Parse a katalog item-detail JSON object into ClaimedItem.
        Shared by get_item + siblings; tolerates missing optional keys
        so a partial payload never crashes the parse (only `id`, `type`,
        and `path` are load-bearing for the pipeline). headers are the
        answer's: they alone say whether it holds names."""
        record = mounts.read(it, headers, ("path", "library.storage.root"), ("path",))
        it = record.body
        return ClaimedItem(
            named=record.named,
            fault=_fault(record),
            opened=record.opened,
            id=it["id"],
            type=it["type"],
            title=it.get("title") or "",
            year=it.get("year"),
            duration_ms=it.get("durationMs"),
            path=it["path"],
            season_number=it.get("seasonNumber"),
            episode_number=it.get("episodeNumber"),
            series_tmdb_id=it.get("seriesTmdbId"),
            movie_tmdb_id=it.get("movieTmdbId"),
            match_revision=_revision(it.get("matchRevision")),
            series_title=it.get("seriesTitle"),
            has_own_poster=bool(it.get("hasOwnPoster")),
            has_own_backdrop=bool(it.get("hasOwnBackdrop")),
            storage=(it["library"].get("storage")
                     if isinstance(it.get("library"), dict) else None),
        )

    def _spelled(self, record: str, report: dict[str, Any]) -> dict[str, Any] | None:
        """`report`, which names the file it is of ("path"), with that path as the catalog
        spells paths now. Where the title's record held names, the catalog may have been
        rolled back while the file was read: its settings are asked first, a question of no
        title and with no effect, whose answer has the header every answer has. A title's
        record asks more (with several storages, for the room of the title's running step,
        which it holds where there is none), so it is read only where that header is
        missing, for the catalog's own spelling of the file. None where the catalog knows
        the title no longer, or nothing says how it spells this file. Raises Unavailable
        while it can't be asked."""
        path = report.get("path")
        if not isinstance(path, str) or not path or not mounts.holds_names():
            return report
        name = mounts.as_names(path)          # before an answer says how to speak
        try:
            settings = self._ask("GET", "/api/settings")
            if settings.status_code != 404:   # a catalog without settings says no names
                if not settings.is_success:
                    raise Unavailable(f"http {settings.status_code}")
                if mounts.read({}, settings.headers, ()).named:
                    return report             # _as_named writes its name
            resp = self._ask("GET", record)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            now = resp.json()
            named = mounts.read(now, resp.headers, ("path",)).named
            theirs = now.get("path")
        except (Waits, ValueError, AttributeError) as e:
            raise Unavailable(type(e).__name__) from e
        if named:
            return report                     # _as_named writes its name
        relative = name.partition(":")[2]
        if relative and isinstance(theirs, str) and theirs.startswith("/") \
                and theirs.endswith(relative):
            return {**report, "path": theirs}
        # Another file than the record's: this container's own full path, where it has one.
        return report if path.startswith("/") else None

    # ---------------------------------------------------------- uploads
    def upload_segments(
        self, item_id: str, segments: list[dict[str, Any]], *,
        match_revision: int | None = None,
    ) -> bool:
        """Replace an item's segments. match_revision is the one its record
        had when the pass read it (ClaimedItem.match_revision): the catalog
        leaves out tidb's where the title has another match by now, and has
        its step tidb wait again: True says it did. It is not sent where the
        record had none."""
        body: dict[str, Any] = {"segments": segments}
        if match_revision is not None:
            body["matchRevision"] = match_revision
        resp = self._ask(
            "PUT",
            f"/api/segments/items/{item_id}",
            json=body,
        )
        if resp.status_code >= 400:
            log.error(
                "segments.upload_failed",
                item_id=item_id,
                status=resp.status_code,
                body=resp.text[:500],
            )
            resp.raise_for_status()
        try:
            said = resp.json()
        except ValueError:  # no word of it
            return False
        return (match_revision is not None and isinstance(said, dict)
                and bool(said.get("ofAnotherMatch")))

    def put_artwork(
        self, item_id: str, kind: str, data: bytes, content_type: str = "image/jpeg"
    ) -> None:
        """Upload a self-extracted keyframe as the item's poster/backdrop."""
        resp = self._request(
            "PUT",
            f"/api/artwork/{item_id}/{kind}",
            content=data,
            extra_headers={"Content-Type": content_type},
        )
        if resp.status_code >= 400:
            log.error(
                "artwork.upload_failed",
                item_id=item_id,
                kind=kind,
                status=resp.status_code,
                body=resp.text[:300],
            )
            resp.raise_for_status()

    def get_steps(self, item_id: str) -> dict[str, str]:
        """Return the current status of every step on `item_id`. Used by
        the worker to skip pipelines whose step is already done or marked
        not_applicable. A list that cannot be had is unknown, not empty:
        Unavailable, or finished work would be analyzed again. Any other 4xx
        returns {}, so the pass falls through to doing the work. A server error
        waited with no longer (server_errors_refused) raises."""
        return self._step_list(item_id)[0]

    def takes_unstored(self, item_id: str) -> bool:
        """Whether the catalog takes, with the report of a title's failure, the
        steps whose segments are not stored (`fail`): its step list says so. An
        older catalog's does not, and a list that is refused, or keeps failing
        past its wait, says nothing: no. Raises Unavailable while it cannot
        say."""
        try:
            return self._step_list(item_id)[1]
        except httpx.HTTPStatusError:
            return False

    def _step_list(self, item_id: str) -> tuple[dict[str, str], bool]:
        """The statuses of an item's steps, and whether the list says that a
        failure takes the steps whose segments are not stored."""
        try:
            resp = self._ask(
                "GET",
                f"/api/analyze/items/{item_id}/steps",
            )
            if resp.status_code >= 400:
                log.warning(
                    "steps.get_failed",
                    item_id=item_id,
                    status=resp.status_code,
                    body=resp.text[:200],
                )
                return {}, False
            body = resp.json()
            steps = body.get("steps") or {}
            return ({str(k): str(v) for k, v in steps.items()},
                    body.get("takesUnstoredSteps") is True)
        except (Unavailable, httpx.HTTPStatusError):
            raise
        except Exception as e:
            raise Unavailable(type(e).__name__) from e

    def mark_steps_not_applicable(
        self, item_id: str, steps: list[str], reason: str | None = None
    ) -> None:
        """Bulk-mark steps as not_applicable. Best-effort; failures are
        logged and swallowed so a short-circuit hiccup doesn't crash
        the worker — the at-worst-case is the per_file pass running on
        an item TIDB already handled, which is wasteful but correct."""
        if not steps:
            return
        try:
            resp = self._request(
                "POST",
                f"/api/analyze/items/{item_id}/steps/skip",
                json={"steps": steps, "reason": mounts.as_names(reason or "")},
            )
            if resp.status_code >= 400:
                log.warning(
                    "steps.skip_failed",
                    item_id=item_id,
                    steps=steps,
                    status=resp.status_code,
                    body=resp.text[:200],
                )
        except Exception as e:
            log.warning(
                "steps.skip_exception",
                item_id=item_id,
                steps=steps,
                error=str(e)[:200],
            )

    def put_chapters(
        self,
        item_id: str,
        chapters: list[dict[str, Any]],
        *,
        read: dict[str, Any] | None = None,
        token: str | None = None,
    ) -> dict[str, Any] | None:
        """Replace the chapter set for an item with what a read of its
        original found, and say what the read was (`read`: chapters.ChapterRead
        .report()), which the catalog keeps with them (migration 055); token
        is the backfill's claim the read was for. Chapters are file-internal
        structural markers (Cold Open / Act 1) read by ffprobe and live in
        com_nalet_katalog_itemchapters — separate from the TIDB-aligned
        MediaSegments. See migration 018 for the split. Raises when the
        catalog did not take them; answers the title's read as it is now
        (None from a catalog that keeps no reads)."""
        body: dict[str, Any] = {"chapters": chapters}
        if read is not None:
            spelled = self._spelled(f"/api/analyze/items/{item_id}", read)
            if spelled is None:
                return None
            body["read"] = _as_named(spelled, "path", "error", "note")
        if token:
            body["token"] = token
        resp = self._request("PUT", f"/api/chapters/items/{item_id}", json=body)
        if resp.status_code >= 400:
            log.error(
                "chapters.upload_failed",
                item_id=item_id,
                status=resp.status_code,
                body=resp.text[:500],
            )
            resp.raise_for_status()
        try:
            return resp.json().get("read")
        except (ValueError, AttributeError):
            return None

    def get_chapters(self, item_id: str) -> list[dict[str, Any]] | None:
        """The chapters the catalog keeps of an item (GET
        /api/chapters/items/{id}): [{"startMs", "endMs", "title", "ordinal"}].
        None when it can't say (an older catalog, or a failure)."""
        try:
            resp = self._request("GET", f"/api/chapters/items/{item_id}")
        except Exception as e:
            log.warning("chapters.get_exception", item_id=item_id, error=str(e)[:200])
            return None
        if resp.status_code != 200:
            return None
        try:
            chs = resp.json().get("chapters")
        except (ValueError, AttributeError):
            return None
        return chs if isinstance(chs, list) else None

    def report_chapters_failed(
        self, item_id: str, read: dict[str, Any], *, token: str | None = None
    ) -> bool:
        """Say that a read of an item's original failed (`read` with its
        "error"): the catalog leaves its chapters as they are and counts the
        failure. Best-effort: False when the catalog did not take it (one
        older than migration 055 keeps no reads)."""
        try:
            spelled = self._spelled(f"/api/analyze/items/{item_id}", read)
            if spelled is None:
                return False
            body: dict[str, Any] = {"read": _as_named(spelled, "path", "error", "note")}
            if token:
                body["token"] = token
            resp = self._request("PUT", f"/api/chapters/items/{item_id}", json=body)
        except Exception as e:
            log.warning("chapters.report_exception", item_id=item_id, error=str(e)[:200])
            return False
        if resp.status_code >= 400:
            log.warning("chapters.report_failed", item_id=item_id, status=resp.status_code,
                        body=resp.text[:300])
            return False
        return True

    def release_chapters(self, item_id: str, token: str) -> bool:
        """Give a title the chapter backfill handed out back unread.
        Best-effort."""
        try:
            resp = self._request("PUT", f"/api/chapters/items/{item_id}",
                                 json={"released": True, "token": token})
        except Exception as e:
            log.warning("chapters.release_exception", item_id=item_id, error=str(e)[:200])
            return False
        return resp.status_code < 400

    def claim_chapters(
        self, worker: str, limit: int = 1, timeout: float | None = None
    ) -> dict[str, Any] | None:
        """The chapter backfill's next titles to read (POST
        /api/chapters/claim): {"items": [{"id", "type", "path", "sourceId",
        "durationMs", "token"}], "deadline"}, or no items and "idle" with
        "retryAfterSeconds". None when the catalog has no chapter backfill
        (404, an older one; 503, its migration missing) or fails. timeout is
        how long its answer is waited for (the client's own when None): a
        claim not answered by then raises ClaimTimedOut."""
        try:
            resp = self._request(
                "POST",
                "/api/chapters/claim",
                json={"worker": worker, "limit": limit},
                **({} if timeout is None else {"timeout": timeout}),
            )
        except httpx.TimeoutException as e:
            log.warning("chapters.claim_timeout", error=str(e)[:200], timeout_s=timeout)
            raise ClaimTimedOut(str(e)) from e
        except Exception as e:
            log.warning("chapters.claim_exception", error=str(e)[:200])
            return None
        if resp.status_code != 200:
            if resp.status_code != 404:
                log.warning("chapters.claim_failed", status=resp.status_code, body=resp.text[:300])
            return None
        try:
            return _jobs_placed(resp.json(), resp.headers)
        except ValueError:
            return None

    # ---------------------------------------------------- closed captions
    # The captions backfill's side of the catalog, all of it here: the paths,
    # the claim's answer and the body of a PUT, as katalog-manager's handler
    # takes them (internal/rest/captions.go; the body's types, captions.Report
    # and FileReport, in internal/captions, its windows library.CaptionWindow;
    # its README's "Closed captions"):
    #
    #   POST /api/captions/claim {"worker", "limit"}
    #     200 {"items": [{"sourceId", "itemId", "path", "packets", "token",
    #                     "durationMs"}],
    #          "deadline"}
    #         or {"items": [], "idle", "retryAfterSeconds"}
    #     404 no captions backfill (an older catalog), 503 its migration missing
    #   PUT /api/captions/sources/{sourceId}
    #     {"token", "original": READ}                    what the read found
    #     {"token", "released": true, "reason", "seconds"?}
    #                                                    given back, no result:
    #         "stopping", "away", or "deadline" with the seconds it ran
    #   and, for the scan of every packet, which the catalog asks of one
    #   original at a time (the README's "The scan of every packet" is that
    #   contract; a catalog without it never asks, and is never sent any of it):
    #     claim: {..., "scan": true} this worker can make one;
    #     item:  {..., "scan": true} make it of this original
    #     PUT {"token", "scanning": true}                it goes on
    #     READ: "scan", "scanOf", "scanError"
    #   READ = {"captionWindows", "duration", "span", "gop", "ffprobe",
    #           "sizeBytes", "qh1", "captionStreams", "offList", "captionsKnown"?,
    #           "reason"?}                               its windows
    #       "captionsKnown": false and "reason" ("hevc: needs the packets'
    #       signature") of a picture whose windows can't tell captions: HEVC
    #       that showed none (the gate holds it until the record's
    #       captionSignature releases it)
    #       or {"error", "ffprobe", "sizeBytes"?, "captionStreams"?, "offList"?,
    #           "gop"?}                                  a file it could not read
    #       "sizeBytes" the size of the file read (where it was found), and
    #       "qh1" its qh1 (a source record's file.fixity.qh1), both of the open
    #       file its windows were read of,
    #       "captionStreams" its streams of closed captions of their own and
    #       "offList" what is off the closed lists (where the header probe ran),
    #       "gop" the longest group of pictures among its picture's first 1200
    #       packets, in seconds at its frame step (0: fewer than two keyframes;
    #       where they were listed)
    #   captionWindows = [{"at", "start", "end", "frames", "captions",
    #       "interlacedFrames", "repeatFrames", "keyframeBefore"}], every
    #       window the read placed: "at" the plan's own fraction (0 its
    #       start, then 0.1 ... 0.9: a window the tail caps, placed at most
    #       30 s short of the end, still says its fraction; six, never
    #       merged, or one whole read: at 0, "whole": true, its "packets"
    #       and its "leading" ones, before its first keyframe), "start" and "end" the
    #       presentation seconds of its first and last decoded frame, on the
    #       file's own timeline, "frames" how many it decoded, "captions"
    #       whether one showed them; a window that failed decoded 0 frames,
    #       its times, captions and counts null, and says why ("error", which
    #       the catalog's window doesn't read: it says why that window failed
    #       of its own): it is never one without captions
    #   "duration" is the length, in seconds, its file gives: the catalog
    #       holds it to its record's, and it places no window; "span"
    #       {"start", "end"} the picture's span as the read measured it: the
    #       first frame of its start, the end of its last video packet (the
    #       windows are placed over the span its records state: its start_time
    #       and duration, else the claim's durationMs, else the format's
    #       duration; the span measured within a frame step and 0.5 s of it at
    #       both ends); "gop" sets how far from its place a window may lie
    #       (max(10 s, gop + 0.5 s); of a gop of 0, or none said, a frame step
    #       and 0.5 s) and which picture is read whole
    #
    # "ffprobe" is the ffprobe that read it, its version line ("ffprobe
    # version n7.1.5-12-g1fdbca85aa-20260731"): the catalog takes 7.1 alone.
    # Whether the original has captions, and how many frames were decoded, is
    # the catalog's to work out of the windows. A read that failed as a whole
    # (no file, no video, no length, frames without times, a length that
    # can't be the video's, a file that changed under it, out of time,
    # stopped) is a file it could not read. A read whose ffprobe can't be
    # named is no report: put_captions refuses it, and the backfill gives the
    # original back. The catalog (FileReport.check) answers 409 for a
    # token that is neither the claim's nor the one whose lease ended last,
    # and refuses (400, nothing changed) a report that gives a key of its own
    # twice, a read that names no ffprobe or one that is not 7.1, a negative
    # captionStreams or sizeBytes, one of more than 64 windows, a window that
    # carries the catalog's own "unreadable", a span that is not {start, end}
    # of numbers, end after start, a gop that is no number from 0, a read
    # with neither windows nor an error, a duration not above 0, and a read
    # of frames that doesn't say sizeBytes. Anything else it keeps: a window
    # that is no window (a value of another type, an "at" outside 0 to 1, an
    # end before its start, captions in no frame) as a failed window, said and
    # never left out; a read none of whose windows decoded a frame, or whose
    # windows lie out of their places, miss one or decoded too few frames, as
    # a failed read, read again.
    def claim_captions(
        self, worker: str, limit: int = 1, timeout: float | None = None, scan: bool = False
    ) -> CaptionsClaim | None:
        """The captions backfill's next originals to read (POST
        /api/captions/claim); scan says this worker can make the scan of
        every packet of one. None when the catalog has no captions backfill
        (404, an older one; 503, its migration missing) or fails. timeout is
        how long its answer is waited for (the client's own when None): a
        claim not answered by then raises ClaimTimedOut."""
        try:
            resp = self._request(
                "POST",
                "/api/captions/claim",
                json={"worker": worker, "limit": limit, **({"scan": True} if scan else {})},
                **({} if timeout is None else {"timeout": timeout}),
            )
        except httpx.TimeoutException as e:
            log.warning("captions.claim_timeout", error=str(e)[:200], timeout_s=timeout)
            raise ClaimTimedOut(str(e)) from e
        except Exception as e:
            log.warning("captions.claim_exception", error=str(e)[:200])
            return None
        if resp.status_code != 200:
            if resp.status_code != 404:
                log.warning("captions.claim_failed", status=resp.status_code, body=resp.text[:300])
            return None
        try:
            # NaN and Infinity refused: no number the catalog states
            body = json.loads(resp.content, parse_constant=_no_constant)
        except ValueError:
            return None
        if not isinstance(body, dict):
            return None
        return _captions_claim(body, resp.headers)

    def put_captions(self, job: CaptionsJob, original: CaptionsRead) -> bool:
        """Report what the read of a handed-out original found, or why it
        failed, with the claim's token (PUT /api/captions/sources/{sourceId}).
        Best-effort: False when the catalog did not take it (its lease ends,
        and the catalog hands the original out again). Raises ValueError,
        sending nothing, for a read that names no ffprobe."""
        return _taken(self.report_captions(job, original))

    def report_captions(self, job: CaptionsJob, original: CaptionsRead) -> int | None:
        """put_captions, answering the catalog's status (None: it could not
        be asked)."""
        return self._put_captions(job, {"token": job.token, "original": _captions_read(original)})

    def release_captions(self, job: CaptionsJob, reason: str, seconds: int | None = None) -> bool:
        """Give an original the captions backfill handed out back with no
        result: reason is "stopping", "deadline" (seconds: how long it ran, 0
        where it was not started) or "away". Best-effort."""
        body = {"token": job.token, "released": True, "reason": reason}
        if seconds is not None:
            body["seconds"] = seconds
        return _taken(self._put_captions(job, body))

    def hold_captions(self, job: CaptionsJob, timeout: float) -> int | None:
        """Say that the scan of a handed-out original goes on, so its lease
        begins again: the catalog's status (None: it could not be asked)."""
        return self._put_captions(job, {"token": job.token, "scanning": True}, timeout)

    def _put_captions(
        self, job: CaptionsJob, body: dict[str, Any], timeout: float | None = None
    ) -> int | None:
        body = _as_named(body, "error", "reason", "scanError")
        try:
            # never a NaN or an Infinity on the wire
            content = json.dumps(body, allow_nan=False)
        except ValueError as e:
            log.warning("captions.put_not_finite", source_id=job.source_id, error=str(e)[:200])
            return None
        try:
            resp = self._request(
                "PUT",
                f"/api/captions/sources/{job.source_id}",
                content=content,
                extra_headers={"Content-Type": "application/json"},
                **({} if timeout is None else {"timeout": timeout}),
            )
        except Exception as e:
            log.warning("captions.put_exception", source_id=job.source_id, error=str(e)[:200])
            return None
        if resp.status_code >= 400:
            log.warning("captions.put_failed", source_id=job.source_id, status=resp.status_code,
                        body=resp.text[:300])
        return resp.status_code

    # ------------------------------------------------------ picture areas
    def picture_area(self, kind: str, item_id: str) -> dict[str, Any] | None:
        """The catalog's picture area of an item (kind "items") or an extra
        ("extras"), and whether it is of what the title plays now
        ("current"); None when it has none, or the catalog can't say (an
        older one without the endpoint answers 404 too)."""
        try:
            resp = self._request("GET", f"/api/picture/{kind}/{item_id}")
        except Exception as e:
            log.warning("picture.get_exception", item_id=item_id, error=str(e)[:200])
            return None
        if resp.status_code != 200:
            return None
        try:
            return resp.json()
        except ValueError:
            return None

    def put_picture_area(self, kind: str, item_id: str, body: dict[str, Any]) -> bool:
        """Report a measurement of an item's or an extra's picture area (the
        analyzer's picture.Measurement.report(), or {"released": true} for a
        claim given back unmeasured; with the claim's token when it is the
        backfill's). Best-effort: False when the catalog did not take it."""
        try:
            # A claim given back stores no path: nothing is asked for it.
            if not body.get("released"):
                spelled = self._spelled(f"/api/analyze/{kind}/{item_id}", body)
                if spelled is None:
                    return False
                body = spelled
            body = _as_named(body, "path", "error", "reason")
            resp = self._request("PUT", f"/api/picture/{kind}/{item_id}", json=body)
        except Exception as e:
            log.warning("picture.put_exception", item_id=item_id, error=str(e)[:200])
            return False
        if resp.status_code >= 400:
            log.warning("picture.put_failed", item_id=item_id, status=resp.status_code,
                        body=resp.text[:300])
            return False
        return True

    def claim_picture_areas(
        self, worker: str, limit: int = 1, method: str | None = None
    ) -> dict[str, Any] | None:
        """The backfill's next titles to measure (POST /api/picture/claim):
        {"items": [{"kind", "id", "itemId", "type", "path", "durationMs",
        "token"}], "deadline"}, or no items and "idle" with
        "retryAfterSeconds". method names the analyzer's measurement: the
        catalog measures again an area of another. None when the catalog
        has no backfill (404, an older one) or fails."""
        body: dict[str, Any] = {"worker": worker, "limit": limit}
        if method:
            body["method"] = method
        try:
            resp = self._request("POST", "/api/picture/claim", json=body)
        except Exception as e:
            log.warning("picture.claim_exception", error=str(e)[:200])
            return None
        if resp.status_code != 200:
            if resp.status_code != 404:
                log.warning("picture.claim_failed", status=resp.status_code, body=resp.text[:300])
            return None
        try:
            return _jobs_placed(resp.json(), resp.headers)
        except ValueError:
            return None

    def get_item(self, item_id: str) -> ClaimedItem | None:
        """Fetch one item's FULL analyze detail with its primary playback
        path. Returns None when the item is unknown or has no primary
        asset. The endpoint returns
        {id,type,title,year,durationMs,path,seasonNumber,episodeNumber,
        seriesTitle,seriesTmdbId,movieTmdbId} — all of which we parse so
        the TIDB / chromaprint pipelines have the season/episode coords +
        TMDB ids they need. Used by both the Kafka event consumer (to
        resolve the item behind an `itemId`) and the packager flow."""
        resp = self._ask("GET", f"/api/analyze/items/{item_id}")
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        return self._item_from_json(resp.json(), resp.headers)

    def siblings(self, item_id: str, limit: int = 5) -> list[ClaimedItem]:
        """Return up to N sibling episodes of the same series + season,
        with primary playback paths attached. Used by the chromaprint
        pipeline to find a recurring intro / credit-roll across the
        episodes that share a theme tune. Empty list when the item has
        no siblings (movie, only-episode show, etc.)."""
        resp = self._ask(
            "GET",
            f"/api/analyze/items/{item_id}/siblings?limit={limit}",
        )
        if resp.status_code == 404:
            return []
        resp.raise_for_status()
        items = resp.json().get("items", [])
        return [self._item_from_json(it, resp.headers) for it in items]

    def upsert_step(
        self,
        item_id: str,
        step: str,
        status: str,
        *,
        error: str | None = None,
        details: str | None = None,
        reason_code: str | None = None,
        match_revision: int | None = None,
    ) -> bool:
        """Upsert one processing-step row on the katalog side, and say whether
        the catalog took it. A status that ends the pass names its
        `reason_code`, any other none (reasons.check).
        match_revision is, of the step tidb, the match it looked up
        (upload_segments): of one the title has no more the step waits again.

        Best-effort: failures are logged and swallowed so a flaky step
        bookkeeping call doesn't crash the worker mid-analysis. The
        underlying katalog endpoint is idempotent (ON CONFLICT (item_id,
        step) DO UPDATE …), so re-tries on retry are safe.
        """
        reasons.check(status, reason_code)
        body: dict[str, Any] = {"status": status}
        if reason_code is not None:
            body["reasonCode"] = reason_code
        if error is not None:
            body["error"] = mounts.as_names(error)[:500]
        if details is not None:
            body["details"] = mounts.as_names(details)
        if match_revision is not None:
            body["matchRevision"] = match_revision
        try:
            resp = self._request(
                "PUT",
                f"/api/analyze/items/{item_id}/steps/{step}",
                json=body,
            )
            if resp.status_code >= 400:
                log.warning(
                    "step.upsert_failed",
                    item_id=item_id,
                    step=step,
                    status=status,
                    http=resp.status_code,
                    body=resp.text[:300],
                )
                return False
        except Exception as e:
            log.warning("step.upsert_exception", item_id=item_id, step=step, error=str(e)[:200])
            return False
        return True

    def mark_step_done(
        self, item_id: str, step: str, details: str | None = None, *, reason_code: str,
        match_revision: int | None = None,
    ) -> None:
        """Report done a step that found segments, once they are stored. Raises
        Unavailable while the catalog cannot answer, so the message in hand is
        not committed. An answer that refuses is logged, as upsert_step does:
        the step stays in progress, and the catalog's reaper retries it.
        match_revision: as upsert_step's."""
        reasons.check("done", reason_code)
        body: dict[str, Any] = {"status": "done", "reasonCode": reason_code}
        if details is not None:
            body["details"] = mounts.as_names(details)
        if match_revision is not None:
            body["matchRevision"] = match_revision
        try:
            resp = self._ask("PUT", f"/api/analyze/items/{item_id}/steps/{step}", json=body)
        except httpx.HTTPStatusError as e:  # a server error waited with no longer
            resp = e.response
        if not resp.is_success:
            log.warning(
                "step.upsert_failed",
                item_id=item_id,
                step=step,
                status="done",
                http=resp.status_code,
                body=resp.text[:300],
            )

    def mark_step_waiting(self, item_id: str, step: str, waits: str) -> None:
        """Report a step that waits for its title's storage (`waits`, one of
        WAITS): pending, with what for, no failure and no attempt. The commit
        waits for this one (_record)."""
        self._record(item_id, "PUT", f"/api/analyze/items/{item_id}/steps/{step}",
                     {"status": "pending", "details": f"waits_for={waits}"})

    def mark_step_failed(self, item_id: str, step: str, error: str, *, reason_code: str) -> None:
        """Report failed a step whose segments are not stored. The commit waits
        for this one (_record), unlike upsert_step."""
        reasons.check("failed", reason_code)
        self._record(item_id, "PUT", f"/api/analyze/items/{item_id}/steps/{step}",
                     {"status": "failed", "reasonCode": reason_code,
                      "error": mounts.as_names(_sendable(error))[:500]})

    def fail(
        self, item_id: str, reason: str, unstored: tuple[str, ...] = (), *, reason_code: str,
    ) -> bool:
        """Report an item failed, naming in `unstored` the steps whose segments
        are not stored, which the catalog then fails with it (`takes_unstored`).
        The commit waits for this one (_record). False when steps were named
        and the answer does not list those it failed: an older catalog
        answered, which skipped them."""
        reasons.check("failed", reason_code)
        body: dict[str, Any] = {"reason": mounts.as_names(_sendable(reason)),
                                "reasonCode": reason_code}
        if unstored:
            body["unstoredSteps"] = list(unstored)
        resp = self._record(item_id, "POST", f"/api/analyze/items/{item_id}/fail", body)
        if not unstored or resp is None:
            return True
        try:
            return "unstoredSteps" in resp.json()
        except (ValueError, TypeError):
            return False

    def _record(
        self, item_id: str, method: str, path: str, body: dict[str, Any],
    ) -> httpx.Response | None:
        """A report of a failure, which the commit of the message in hand
        depends on. Returns the answer once the catalog has taken it, or None
        when it says that it does not know the item: 404 to the report, or to a
        read of the item (a title gone meanwhile may have its report refused
        otherwise). Raises Unavailable until then: a message committed
        unrecorded loses the title."""
        try:
            resp = self._ask(method, path, json=body)
        except httpx.HTTPStatusError as e:  # a server error waited with no longer
            resp = e.response
        if resp.is_success:
            return resp
        if resp.status_code == 404 or self._unknown(item_id):
            log.warning("fail.item_unknown", item_id=item_id, status=resp.status_code)
            return None
        log.warning(
            "fail.report_failed",
            item_id=item_id,
            status=resp.status_code,
            body=resp.text[:300],
        )
        raise NotRecorded(f"http {resp.status_code}")

    def _unknown(self, item_id: str) -> bool:
        """Whether the catalog says it does not know the item. Raises
        Unavailable while it cannot say."""
        try:
            return self.get_item(item_id) is None
        except Unavailable:
            raise
        except Exception:
            return False


def _oauth_error(refused: httpx.Response | None) -> str | None:
    """The error code of a token endpoint's refusal (RFC 6749, 5.2), when it
    names one: nothing else of the answer is logged."""
    try:
        code = refused.json().get("error") if refused is not None else None
    except (ValueError, AttributeError):
        return None
    return code if isinstance(code, str) and re.fullmatch(r"[a-z_]{1,40}", code) else None


def _sendable(text: str) -> str:
    """`text` as the catalog can take it: no NUL (its database has none) and
    no lone surrogate (no UTF-8). A report it could never take would be waited
    for without end."""
    return text.replace("\x00", "").encode("utf-8", "replace").decode("utf-8")


def unusable(answer: str) -> str:
    """Why a name that is no file's here fails what was to be done with it, in words; no
    name, no path."""
    if answer == names.MALFORMED:
        return "worker record: a name in it is not a file's name (malformed)"
    return "worker record: a name in it leads out of the volumes this analyzer reads (outside)"


def _fault(record: mounts.Record) -> tuple[str, str] | None:
    """Why a name of a record can't be used here, as plain data: it goes into a pass's
    own process with the record (apart.py)."""
    return None if record.fault is None else (record.fault.answer, record.fault.volume)


def _jobs_placed(body: Any, headers: httpx.Headers) -> Any:
    """A claim's answer with every job's file a path of this container. A job of an answer
    with names also says "named", "fault" and "opened" (ClaimedItem)."""
    if not isinstance(body, dict) or not isinstance(body.get("items"), list):
        return body
    jobs = []
    for job in body["items"]:
        record = mounts.read(job, headers, ("path",), ("path",))
        if record.named and isinstance(record.body, dict):
            job = {**record.body, "named": True, "fault": _fault(record),
                   "opened": record.opened}
        jobs.append(job)
    return {**body, "items": jobs}


def _as_named(body: Any, *fields: str) -> Any:
    """`body` with the paths that its `fields` speak of written as names, at any depth, where
    the record they are of had names (mounts.as_names)."""
    if isinstance(body, dict):
        return {k: mounts.as_names(v) if k in fields and isinstance(v, str)
                else _as_named(v, *fields) for k, v in body.items()}
    if isinstance(body, list | tuple):
        return [_as_named(v, *fields) for v in body]
    return body


def _taken(status: int | None) -> bool:
    """Whether the catalog took a PUT that it answered status."""
    return status is not None and status < 400


def _captions_read(r: CaptionsRead) -> dict[str, Any]:
    """A read as a captions PUT carries it: its windows, the length its
    file gives and the picture's span they were placed over, or why it could
    not read the file; and the ffprobe that read it (ValueError when it
    names none)."""
    if not r.probe:
        raise ValueError("a read names the ffprobe that read it")
    # the size of the file read, where it was found (the catalog takes a read
    # of the file it handed out alone); what the header probe found, where it
    # ran: streams of captions of their own, and what is off the closed lists
    head: dict[str, Any] = {}
    if r.file_size is not None:
        head["sizeBytes"] = r.file_size
    # the qh1 of the file its windows were read of, the same before the first
    # and after the last: what binds them to a file
    if r.qh1 is not None:
        head["qh1"] = r.qh1
    if r.caption_streams is not None:
        head |= {"captionStreams": r.caption_streams, "offList": list(r.off_list)}
    # the longest group of pictures among its picture's first packets, where
    # the read listed them (the plan's gop: where its windows may lie, and
    # which picture is read whole, are of it), a failed read's too
    if r.gop is not None:
        head["gop"] = r.gop
    if r.unreadable or not r.windows or not r.duration or r.timed_out or r.interrupted:
        return {"error": r.error or "the captions could not be read", "ffprobe": r.probe, **head}
    # a picture whose windows can't tell captions at all (HEVC that showed
    # none): its windows as read, captionsKnown false and why
    known = {} if r.captions_known else {"captionsKnown": False, "reason": r.reason}
    return {"captionWindows": [_caption_window(w) for w in r.windows], "duration": r.duration,
            **({"span": r.span} if r.span is not None else {}),
            "ffprobe": r.probe, **head, **known, **_packet_scan(r.scan)}  # fmt: skip


def _packet_scan(s: Any) -> dict[str, Any]:
    """The scan of every packet as a captions PUT carries it: its record as
    the plan has it (scan), what it was made of (scanOf), why it is not
    complete (scanError), and the record logic it was made by (scanLogic).
    That one stands beside the record, not in it: the record logic reads no
    record with a key the plan's doesn't have."""
    if s is None:
        return {}
    said = {k: v for k, v in (("scan", s.record), ("scanOf", s.of),
                              ("scanError", s.error)) if v is not None}  # fmt: skip
    return {**said, "scanLogic": LIBV2_RECORDS} if said else {}


def _no_constant(constant: str) -> None:
    """NaN, Infinity and -Infinity in an answer: refused, no number it states."""
    raise ValueError(f"{constant} is no number the catalog states")


def _caption_window(w: Any) -> dict[str, Any]:
    """A window of a read as a captions PUT carries it: one that failed
    decoded no frame, and shows no time and no captions, never "none"."""
    if w.error or not w.frames or w.start is None or w.end is None:
        return {"at": w.at, "start": None, "end": None, "frames": 0, "captions": None,
                "interlacedFrames": None, "repeatFrames": None, "keyframeBefore": None,
                "error": w.error or "the window decoded no frame"}  # fmt: skip
    whole = (
        {"whole": True, "packets": w.packets, "leading": w.leading}
        if getattr(w, "whole", False)
        else {}
    )
    return {"at": w.at, "start": w.start, "end": w.end, "frames": w.frames,
            "captions": bool(w.captions), "interlacedFrames": w.interlaced,
            "repeatFrames": w.repeats, "keyframeBefore": bool(w.keyframe_before),
            **whole}  # fmt: skip


def _captions_claim(
    body: dict[str, Any], headers: httpx.Headers | None = None
) -> CaptionsClaim:
    """The CaptionsClaim of a captions claim's answer: the originals with a
    sourceId and a path, the rest counted and logged. headers are the
    answer's: they alone say whether it holds names."""
    jobs: list[CaptionsJob] = []
    malformed = 0
    for it in body.get("items") or []:
        if not isinstance(it, dict) or not it.get("sourceId") or not it.get("path"):
            malformed += 1
            # its keys alone: an item carries the claim's token and a path
            keys = sorted(map(str, it)) if isinstance(it, dict) else type(it).__name__
            log.warning("captions.claim_malformed", keys=keys)
            continue
        # as the claim names it: the read reads the plan's count, and a claim
        # that names another is one it can't serve (it fails, said so)
        record = mounts.read(it, headers, ("path",), ("path",))
        it = record.body
        packets = it.get("packets")
        ms = it.get("durationMs")
        duration_ms = ms if type(ms) in (int, float) and math.isfinite(ms) and ms > 0 else None
        jobs.append(
            CaptionsJob(
                source_id=str(it["sourceId"]),
                path=str(it["path"]),
                token=str(it.get("token") or ""),
                item_id=str(it.get("itemId") or "") or None,
                packets=packets,
                duration_ms=duration_ms,
                scan=it.get("scan") is True,
                named=record.named,
                fault=_fault(record),
                opened=record.opened,
            )
        )
    retry: float | None
    try:
        retry = float(body["retryAfterSeconds"]) if body.get("retryAfterSeconds") else None
    except (TypeError, ValueError):
        retry = None
    idle = body.get("idle")
    return CaptionsClaim(
        jobs=jobs,
        deadline=_rfc3339(body.get("deadline")),
        idle=str(idle) if idle else None,
        retry_after_s=retry,
        malformed=malformed,
    )


def _rfc3339(v: Any) -> float | None:
    """An RFC 3339 time as seconds since the epoch; None when there is none."""
    if not isinstance(v, str) or not v:
        return None
    try:
        return datetime.fromisoformat(v.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None
