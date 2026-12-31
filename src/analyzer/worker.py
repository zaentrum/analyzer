"""Event-driven analyzer worker.

Each process runs ONE Kafka consumer in the `analyzer-workers` group:
CONSUME `stube.catalog.item.enriched` -> run the per-file pipeline
(`analyze_one`, which itself runs tidb + chapters + subtitle + blackframe
+ silence + chromaprint and writes segments/chapters + step statuses)
-> PRODUCE `stube.catalog.item.analyzed` for the transcoder. Replicas
scale linearly because the consumer group hands each partition to exactly
one worker; per-item ordering is preserved by keying every event on the
item id.

Idempotency: offsets are committed only AFTER the item is fully processed
AND the broker has taken the next event, so a crash mid-work reprocesses.
A step that found segments is reported done only once they are stored, so
one that crashed in between runs again.
While the broker refuses, or the catalog can't be reached, the message
stays uncommitted and comes again; what is done already isn't done again.
So too while the disk of a title's original is not there (media), its steps
reported in progress meanwhile.
Rework is safe because the katalog (item_id, step) unique index + the
per-pipeline step-status short-circuit make a second pass a no-op, and a
pass that skips passes keeps the segments they found. A retry the catalog
sends runs only the passes that aren't finished."""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

import httpx
import structlog
from confluent_kafka import Consumer, Producer

from . import apart, kafka, media, mounts, names, reasons, storage
from .katalog import (
    ClaimedItem,
    KatalogClient,
    NotRecorded,
    ServerError,
    Unavailable,
    Waits,
    unusable,
)
from .pipelines import (
    blackframe,
    chapters,
    chromaprint,
    fuser,
    keyframe,
    length,
    silence,
    subtitles,
    tidb,
)

# Segment kinds that don't make sense for a given media type. Movies are
# standalone — they have no recurring theme tune or "Previously on…"
# preamble, so chromaprint / recap heuristics are noise for them; only
# the credits roll at the tail is useful. Series episodes legitimately
# carry intro + recap + credits.
SUPPRESSED_KINDS = {
    "movie": {"intro", "recap"},
}

log = structlog.get_logger(__name__)

# A file at least this many times its episode's runtime in the catalog holds
# several episodes: what knows one episode's times goes by that runtime.
SEVERAL_EPISODES = 1.5

# How often a pass that runs long says again that its step is in progress.
# The catalog's reaper takes a step silent for longer than its timeout
# (2 h for the analyzer's) for a dead run, and retries it — a second run
# beside the live one. A beat every 10 minutes keeps a live run far
# inside that, through a few failed beats; a pass shorter than that never
# beats. STEP_HEARTBEAT_SECONDS overrides it (keep it well under the
# catalog's KATALOG_STEP_TIMEOUTS).
HEARTBEAT_SECONDS = 600.0

# How long a message waits before it is read again when the catalog cannot
# answer (katalog.Unavailable). A stop ends the wait.
CATALOG_PAUSE_SECONDS = 30.0

# How long, in all, one message is waited with over a server error of the
# catalog's own (katalog.ServerError, a plain 500). It may be of this one
# title, which would hold its partition for ever: from then on it counts as
# a refusal does, and the title fails. A catalog that is away (no answer, 502,
# 503, 504, no token) or takes nothing from this worker (401, 403, 408, 429)
# is waited for without end, and so is one that has not recorded a failure:
# the message of a failed title is committed once it has.
SERVER_ERROR_WAIT_SECONDS = 300.0

# What is left to do for a consumed message before its offset is committed:
# called with the producer, it does that and returns what follows the commit.
# One that raises Unavailable or kafka.Undelivered is called again when the
# message comes again, and does not repeat what it has done.
Owed = Callable[[Producer], Callable[[], None]]


def _heartbeat_seconds() -> float:
    try:
        every = float(os.environ.get("STEP_HEARTBEAT_SECONDS") or HEARTBEAT_SECONDS)
    except ValueError:
        return HEARTBEAT_SECONDS
    return every if every > 0 else HEARTBEAT_SECONDS


class PassSteps:
    """What a pass has of its item's steps. `held` found segments, each with
    the details of its end, and are not done yet. `known` are those whose word
    the catalog has, in progress or finished: none of them reads `pending`
    unless the catalog set it waiting again (a series reset, another file),
    and then what the pass found is not of the title as it is."""

    def __init__(self, client: KatalogClient | None, item_id: str) -> None:
        self.client = client
        self.item_id = item_id
        self.held: dict[str, str | None] = {}
        self.known: set[str] = set()
        self._reset = False

    def set_waiting(self) -> bool:
        """Whether the catalog has set a known step waiting again; once it
        has, so it stays. Raises Unavailable while the catalog cannot say; a
        step list it refuses tells nothing."""
        if not self._reset and self.client is not None:
            known = list(self.known)  # before the read: each was taken by then
            if not known:
                return False
            try:
                now = self.client.get_steps(self.item_id)
            except httpx.HTTPStatusError:
                return False
            again = sorted(step for step in known if now.get(step) == "pending")
            if again:
                self._reset = True
                log.warning("analyze.steps_set_waiting", item_id=self.item_id, steps=again)
        return self._reset

    def beat(self, steps: Iterable[str]) -> None:
        """Report `steps` in progress again, unless that would take back a
        step set waiting. Best-effort: nothing while the catalog cannot say."""
        try:
            if self.set_waiting():
                return
        except Unavailable as e:
            log.warning("pipeline.heartbeat_skipped", item_id=self.item_id, reason=e.reason)
            return
        for step in list(steps):
            self.client.upsert_step(self.item_id, step, "in_progress")
            log.info("pipeline.heartbeat", pipeline=step, item_id=self.item_id)


@contextmanager
def _heartbeat(of: PassSteps, steps: Iterable[str], every: float) -> Iterator[None]:
    """While the body runs, report each of `steps` (as they are at that
    time: the body may add to them) in progress again every `every` seconds.
    The beat has stopped, its last report landed, when the body is left —
    before the caller writes a step's end, which no beat can follow."""
    if of.client is None:
        yield
        return
    stop = threading.Event()

    def beat() -> None:
        while not stop.wait(every):
            if steps:
                of.beat(steps)

    thread = threading.Thread(target=beat, name="heartbeat", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()


@dataclass
class AnalyzeResult:
    """Output of `analyze_one`: the segments to post, and the chapters the
    pass's chapter step read. `segments` is None when the pass leaves the
    catalog's segments as they are (see `_fuse`); `chapters` is None when
    its chapter step did not run (finished before), or could not read the
    header: the catalog's chapters stay as they are. `steps` holds those this
    pass ran that found segments: the pass leaves them in progress, and they
    are done once the segments are stored (_hand_over). None: no pass."""
    segments: list[dict] | None
    chapters: list[dict] | None
    steps: PassSteps | None = None


class ChapterReadFailed(RuntimeError):
    """The header of the file could not be read: its chapters are unknown,
    which is no file without chapters."""

    def __init__(self, message: str, reason_code: str = reasons.OTHER) -> None:
        super().__init__(message)
        self.reason_code = reason_code


def analyze_one(
    item: ClaimedItem,
    client: KatalogClient | None = None,
    *,
    short_circuit: frozenset[str] | None = None,
    steps: PassSteps | None = None,
    patient: bool = True,
) -> AnalyzeResult:
    """Run every per-file pipeline against `item.path` and return both
    the fused skippable-segments list (TIDB vocabulary) and the raw
    chapter atoms list. Designed to be exception-safe: an individual
    pipeline raising returns an empty contribution but doesn't kill
    the worker. A pipeline whose step has a status in `short_circuit`
    (default SHORT_CIRCUIT; a retry passes FINISHED_STATUSES) is skipped.

    Series episodes additionally get a chromaprint pass that fingerprints
    the file's head + tail and asks katalog for sibling episodes of the
    same season; the longest fingerprint match across siblings localises
    the recurring intro / credit-roll. Movies skip that pass since they
    have no siblings.

    Raises media.NotReady where the disk of the file (or of a sibling that is
    to be compared) is not there, also in the middle of the pass: what a
    detector made of it then is nothing, not "none". So media.Interrupted
    where a detector says the disk failed its read; not patient (it did so
    again and again while the disk is there), that detector's step fails."""
    media.require(item.path)
    # a record with names: what the disk says of them, before anything is read
    if (fault := _name_fault(item)) is not None:
        raise NameRefused(*fault)
    if not os.path.exists(item.path):
        media.require(item.path)  # gone between the two looks, or the file
        log.warning("analyze.missing_file", item_id=item.id, path=item.path)
        raise FileNotFoundError(item.path)

    # Chapters runs in a separate path: ffprobe reads the file's header
    # (nothing decoded) for its structural chapter marks (Cold Open / Act 1
    # / Tag) and also lifts any title-labelled intro / credits / recap
    # chapters into the fused segments stream. The marks themselves are
    # written by the chapter step, with what the read was, to the sibling
    # ItemChapters entity via PUT /api/chapters — see migration 018 for the
    # split rationale, and the catalog's 055 for the reads. A header that
    # could not be read fails the step (the catalog retries it) and writes
    # nothing: it is no file without chapters.
    chapter_result = chapters.detect(item.path, item.duration_ms)
    chapter_segments = chapter_result.segments
    chapter_atoms    = chapter_result.chapters
    media.require(item.path)
    # a header read the disk failed is made again; under no root it is a
    # failed read, which fails the chapter step below and ends no pass
    if patient and not chapter_result.ok and media.said_lost(item.path, chapter_result.error or ""):
        media.heard(item.path, chapter_result.error)

    # The file's length, measured once: every rule about the title's end goes
    # by it, the catalog's runtime only where it can't be measured.
    unmeasured: media.ReadFailed | None = None
    try:
        duration_ms = length.of(
            item.path, chapter_result.read.length_ms if chapter_result.read else None,
            item.duration_ms, item_id=item.id,
        )
    except media.ReadFailed as e:  # no length of a read that was cut short
        if _of_the_disk(e, patient):
            raise
        # nor is the catalog's runtime one to mark a file by that was not
        # measured for a failed read: what goes by the length fails with it
        unmeasured, duration_ms = e, None
    media.require(item.path)

    def measured(run: Callable[[], list[dict]]) -> Callable[[], list[dict]]:
        def by_length() -> list[dict]:
            if unmeasured is not None:
                raise unmeasured
            return run()

        return by_length

    # A file of several episodes is as long as all of them, but the community's
    # times (tidb) are one episode's: for them the catalog's runtime stays the
    # end, so an open end of the first one's credits does not run over the next.
    episode_ms = duration_ms
    if (item.type == "episode" and item.duration_ms and duration_ms
            and duration_ms >= SEVERAL_EPISODES * item.duration_ms):
        episode_ms = item.duration_ms

    def chapter_signal() -> list[dict]:
        if not chapter_result.ok:
            raise ChapterReadFailed(
                chapter_result.error or "the header could not be read",
                chapter_result.read.reason_code if chapter_result.read else reasons.OTHER)
        return chapter_segments

    def kept_chapter_signal() -> list[dict]:
        # A done chapter step's share of the segments, as the fuser takes
        # it from a pass that writes the whole set: of the header, read now;
        # else of the chapters the catalog keeps (the step wrote them); else
        # nothing, and the other steps' segments are written all the same.
        if chapter_result.ok:
            return chapter_segments
        stored = client.get_chapters(item.id) if client is not None else None
        if stored is None:
            log.warning("segments.chapter_share_unknown", item_id=item.id,
                        error=(chapter_result.error or "")[:200])
            return []
        return chapters.segments_of(stored)

    # TIDB runs FIRST among the network/per-file detectors. It's a cheap
    # (~0.5 s) call that, on a hit, gives us segments at confidence 0.98
    # — strictly better than anything the local detectors can produce.
    # We still run the local pipelines below; the fuser ranks them under
    # TIDB and only ships whichever the decider picks per kind. This
    # keeps the analyzer correct for the long tail of niche shows TIDB
    # doesn't carry.
    pipelines: list[tuple[str, Any]] = [
        (
            "tidb",
            measured(lambda: tidb.detect(
                tmdb_id=item.tmdb_id,
                season=item.season_number,
                episode=item.episode_number,
                duration_ms=episode_ms,
                media_type="movie" if item.type == "movie" else "tv",
            )),
        ),
        # NOTE: pipeline names here are singular to match the
        # ItemProcessingSteps `step` column whitelist on the katalog
        # side. The Python modules are still chapters / subtitles
        # (plural) — only the labels change. The `chapter` step is
        # bookkept here even though we already invoked the chapters
        # detector above: the step writes the chapters, and says the
        # catalog holds what the header holds.
        ("chapter",    chapter_signal),
        ("subtitle",   measured(lambda: subtitles.detect(item.path, duration_ms))),
        ("blackframe", measured(lambda: blackframe.detect(item.path, duration_ms))),
        ("silence",    measured(lambda: silence.detect(item.path, duration_ms))),
    ]
    # Skip pipelines whose step has already been answered by a previous
    # pass — `done` (someone wrote the result) or `not_applicable` (the
    # tidb_first short-circuit told us TIDB already covers this item);
    # on a retry also `skipped`. Saves us a full ML cycle on every
    # TIDB-handled item; on a fresh ingest the map is empty so nothing is
    # skipped.
    pre_existing_status: dict[str, str] = {}
    if client is not None:
        pre_existing_status = client.get_steps(item.id)
    if short_circuit is None:
        short_circuit = SHORT_CIRCUIT

    siblings_error: str | None = None
    siblings_away: str | None = None  # too many on a storage that is not there
    others: list[str] = []  # the siblings' files chromaprint compares with
    sibling_paths: list[str] = []
    if item.type == "episode" and client is not None:
        siblings = []
        try:
            siblings = client.siblings(item.id, limit=5)
        except Unavailable:
            raise  # unknown, not none: no pass until the catalog answers
        except Exception as e:
            siblings_error = str(e)[:200]
            log.warning("chromaprint.siblings_failed", item_id=item.id, error=siblings_error)
        # a sibling whose name can't be opened here is left out too
        siblings = _openable(item, siblings)
        # Of several storages, a sibling whose storage is not there is left out
        # (apart.py). Where what is left can't agree on anything, that the
        # pass found nothing would be no answer.
        away = sum(s.away for s in siblings)
        siblings = [s for s in siblings if not s.away]
        if away and len(siblings) < chromaprint.MIN_SIBLING_AGREEMENT:
            siblings_away = f"{away} of the season's episodes to compare with are on a " \
                            "storage that is not there"
            log.warning("chromaprint.siblings_away", item_id=item.id, away=away)
            siblings = []
        if siblings:
            # A sibling on a disk that is away is no sibling less: the
            # step would say there is nothing to compare with.
            if pre_existing_status.get("chromaprint") not in short_circuit - {"done"}:
                others = [s.path for s in siblings]
                media.require(*others)
            sibling_paths = [s.path for s in siblings if os.path.exists(s.path)]
            pipelines.append((
                "chromaprint",
                measured(lambda: chromaprint.detect(item.path, duration_ms, sibling_paths)),
            ))

    # A chromaprint step that waits for a run (a retry claimed it, a run
    # died, a run failed) which this pass can't make — the episode has no
    # siblings now, or the catalog couldn't list them — gets its answer
    # here, rather than wait in vain until the reaper times it out. Siblings
    # there are but none to read fail the step, a new one too: the catalog
    # tries it again.
    if client is not None and all(name != "chromaprint" for name, _ in pipelines):
        prior = pre_existing_status.get("chromaprint")
        if siblings_away is not None and prior not in short_circuit:
            client.upsert_step(item.id, "chromaprint", "failed",
                               error=f"sibling episodes: {siblings_away}",
                               reason_code=reasons.OTHER)
        elif prior not in WAITING_STATUSES:
            pass
        elif siblings_error is not None:
            client.upsert_step(item.id, "chromaprint", "failed",
                               error=f"sibling episodes: {siblings_error}",
                               reason_code=reasons.OTHER)
        else:
            client.upsert_step(item.id, "chromaprint", "skipped",
                               details="no sibling episodes to fingerprint against",
                               reason_code=reasons.NO_SIBLINGS)

    beat_every = _heartbeat_seconds()
    signals: list[tuple[str, list[dict]]] = []
    # Pipelines short-circuited as `done`: they found segments in an earlier
    # pass, which the catalog holds and this pass doesn't (see _fuse).
    kept: list[tuple[str, Callable[[], list[dict]]]] = []
    # The chapters this pass's chapter step read (and wrote, with a client):
    # None while it has not, or could not read the header.
    chapters_read: list[dict] | None = None
    steps = PassSteps(client, item.id) if steps is None else steps
    # A done chromaprint this pass can't make (no sibling episodes listed now,
    # or the list refused) can't find its segments again: the set is not
    # written without them (_fuse).
    if (pre_existing_status.get("chromaprint") == "done"
            and all(name != "chromaprint" for name, _ in pipelines)):
        kept.append(("chromaprint", lambda: []))
        steps.known.add("chromaprint")
    for name, run in pipelines:
        # which match the lookup is of: the catalog takes no end of another's
        match = item.match_revision if name == "tidb" else None
        prior = pre_existing_status.get(name)
        if prior in short_circuit:
            steps.known.add(name)
            log.info(
                "pipeline.short_circuit",
                pipeline=name,
                item_id=item.id,
                prior_status=prior,
            )
            if prior == "done":
                kept.append((name, kept_chapter_signal if name == "chapter" else run))
            continue
        # Step bookkeeping: flip to in_progress before, then done/failed/
        # skipped after, and in_progress again every beat_every while the
        # run lasts (so the reaper never takes it for dead). Cheap network
        # calls; the worker's main hot path is ffmpeg, not these PUTs.
        if client is not None and client.upsert_step(item.id, name, "in_progress"):
            steps.known.add(name)
        try:
            t0 = time.monotonic()
            with _heartbeat(steps, (name,), beat_every):
                sig = run()
                # a disk that went meanwhile makes this no result
                media.require(item.path, *(others if name == "chromaprint" else ()))
                if name == "chapter":
                    # The chapters first, then the step: a done or skipped
                    # chapter step says the catalog holds what the header
                    # holds. A write that fails fails the step.
                    if client is not None:
                        client.put_chapters(item.id, chapter_atoms,
                                            read=chapter_result.report(item.path))
                    chapters_read = chapter_atoms
            signals.append((name, sig))
            log.info(
                "pipeline.done",
                pipeline=name,
                item_id=item.id,
                seconds=round(time.monotonic() - t0, 2),
                count=len(sig),
            )
            if client is not None:
                # "skipped" instead of "done" when the pipeline ran cleanly
                # but produced zero rows AND the input data was missing — eg.
                # tidb 404 (no tmdb match), chromaprint no siblings, subtitles
                # no SRT. Distinguishing skipped from done makes the Fiori
                # checklist read truthfully. The chapter step is marked
                # "done" when the file had any chapters at all, even if none
                # of them were title-classified as intro/credits/recap,
                # since the chapters themselves are useful, and "skipped"
                # when its header holds none with a length.
                details = None
                if name == "chapter":
                    step_status = "done" if chapter_atoms else "skipped"
                    details = _chapter_details(chapter_result)
                else:
                    step_status = "done" if sig else "skipped"
                if sig:
                    # Not done while what it found is not stored: a restart
                    # in between must run the step again.
                    steps.held[name] = details
                else:
                    # why it is empty, where the detector said it
                    why = getattr(sig, "reason_code", reasons.NOTHING_FOUND)
                    if name == "chromaprint" and not sibling_paths:
                        why = reasons.NO_SIBLINGS  # none whose file is here
                    error = None
                    if why == reasons.LOOKUP_FAILED:
                        step_status, error = "failed", "the lookup of intro times gave no answer"
                    elif step_status == "done":
                        why = reasons.COMPLETE  # chapters, none of them a mark
                    if step_status == "failed":
                        steps.known.discard(name)  # its retry's claim sets it pending
                    if match is not None:
                        steps.known.discard(name)  # set waiting for a newer match, alone
                    client.upsert_step(item.id, name, step_status, details=details,
                                       error=error, reason_code=why, match_revision=match)
        except Exception as e:
            # (a tool that gave no result on a storage of several ends the pass)
            # (and so does a catalog that can't be asked how it spells a path: the
            # message waits, as for any read before a report)
            if isinstance(e, storage.NoResult | Unavailable) or _of_the_disk(e, patient):
                raise
            media.require(item.path)  # the disk's failure, not the pipeline's
            log.exception("pipeline.failed", pipeline=name, item_id=item.id, error=str(e)[:300])
            signals.append((name, []))
            if client is not None:
                if name == "chapter" and not chapter_result.ok:
                    # the catalog counts the failed read (055): a title
                    # whose reads fail again and again is settled
                    client.report_chapters_failed(item.id, chapter_result.report(item.path))
                steps.known.discard(name)  # its retry's claim sets it pending
                client.upsert_step(item.id, name, "failed", error=str(e)[:300],
                                   reason_code=reasons.of_run(e, item.path),
                                   match_revision=match)
    fused = _fuse(item, signals, kept, duration_ms, patient=patient, others=others)

    # Self-thumbnail fallback: for an item TMDB/fanart had no image for, extract a
    # representative keyframe (avoiding intro/credits + black frames, from the
    # segments just fused) and submit it as artwork. Best-effort — never fails the
    # analyze pass.
    if client is not None:
        # a picture is no mark: without a measured length it goes by the
        # catalog's runtime
        _maybe_extract_keyframe(item, fused or [], client,
                                item.duration_ms if unmeasured else duration_ms, patient=patient)

    return AnalyzeResult(segments=fused, chapters=chapters_read, steps=steps)


def _chapter_details(result: chapters.ChapterResult) -> str:
    """What the chapter step read, as its details say it: the chapters
    written, and the marks the header held."""
    found = result.read.found if result.read is not None else len(result.chapters)
    if result.chapters:
        return f"chapters={len(result.chapters)} found={found}"
    if found:
        return f"chapters=0 found={found}: no mark has a length"
    return "chapters=0: the header holds none"


def _fuse(
    item: ClaimedItem,
    signals: list[tuple[str, list[dict]]],
    kept: list[tuple[str, Callable[[], list[dict]]]],
    duration_ms: int | None,
    *,
    patient: bool = True,
    others: list[str] | None = None,
) -> list[dict] | None:
    """The item's segments from what this pass's pipelines found, or None to
    leave the catalog's as they are.

    The catalog replaces an item's whole segment set, so a pass that
    short-circuited `done` pipelines (`kept`: a redelivery after a crash, a
    retry of one pass) must not write what its own pipelines found alone —
    that dropped what the others had found, and all of it when this pass
    found nothing. Such a pass leaves the segments alone when its pipelines
    found nothing (they had contributed nothing either: they hadn't run, or
    failed), and otherwise runs the kept pipelines' detectors again, without
    touching their steps, to write the whole item's set — for the chapter
    step's segments alone too, which its step is done with only once they are
    stored. A kept pipeline that can't find again what it found (it fails, or
    finds nothing — tidb answers an outage with nothing) leaves the segments
    alone rather than have them written without its share. (`chapter` is done
    for a file with chapters, segments or not, and its detector already ran
    above; a done one whose header can't be read now gives the segments of
    the chapters the catalog keeps, or none, and never keeps the others' from
    being written.)"""
    if kept:
        if not any(sig for _, sig in signals):
            log.info("segments.kept", item_id=item.id, reason="nothing new",
                     pipelines=[name for name, _ in kept])
            return None
        for name, run in kept:
            try:
                found = run()
                media.require(item.path, *((others or []) if name == "chromaprint" else ()))
            except Exception as e:
                if isinstance(e, storage.NoResult) or _of_the_disk(e, patient):
                    raise
                log.warning("segments.kept", item_id=item.id, reason=f"{name} failed",
                            error=str(e)[:300])
                return None
            if not found and name != "chapter":
                log.warning("segments.kept", item_id=item.id, reason=f"{name} found nothing")
                return None
            signals = [*signals, (name, found)]
    # The length bounds an intro and a recap too (a quarter of it at most).
    fused = fuser.merge([sig for _, sig in signals], duration_ms=duration_ms)
    # Drop segments that don't apply to this media type (e.g. intro on a
    # movie is always noise — movies aren't a recurring series).
    drop_kinds = SUPPRESSED_KINDS.get(item.type, set())
    if drop_kinds:
        fused = [s for s in fused if s["kind"] not in drop_kinds]
    return fused


class _NoPictureYet(media.NotReady):
    """The disk went by the time the title's picture was to be made. Its steps
    may all be finished by then, so the pass has to be remembered as not done
    (run_event_consumer)."""


class _PictureReadFailed(media.Interrupted):
    """The disk failed a read for the title's picture, and is there: the pass
    is remembered as not done, as with _NoPictureYet."""


def _maybe_extract_keyframe(
    item: ClaimedItem, segments: list[dict], client: KatalogClient, duration_ms: int | None,
    *, patient: bool = True,
) -> None:
    """Fill a missing poster/backdrop from a video keyframe. Episodes get it as
    their BACKDROP (poster stays the series image, so each episode shows a unique
    still); a poster-less movie/series gets it as poster+backdrop. Off via
    KEYFRAME_ARTWORK=false."""
    if os.environ.get("KEYFRAME_ARTWORK", "true").lower() == "false":
        return
    if item.type == "episode":
        kinds = [] if item.has_own_backdrop else ["backdrop"]
    else:  # movie / series
        kinds = [] if (item.has_own_poster or item.has_own_backdrop) else ["poster", "backdrop"]
    if not kinds:
        return
    jpeg = failed = None
    try:
        jpeg = keyframe.extract(item.path, duration_ms, segments)
    except Exception as e:  # noqa: BLE001 - best-effort, must not fail analyze
        failed = e
    try:
        media.require(item.path)  # no picture of a disk that went is not final
    except media.NotReady as e:
        raise _NoPictureYet(e.root, e.reason) from None
    if patient and isinstance(failed, media.Interrupted):
        raise _PictureReadFailed(failed.path, failed.said)
    if failed is not None:
        log.warning("keyframe.extract_failed", item_id=item.id, error=str(failed)[:200])
        return
    if not jpeg:
        log.info("keyframe.no_usable_frame", item_id=item.id)
        return
    for kind in kinds:
        try:
            client.put_artwork(item.id, kind, jpeg, "image/jpeg")
            log.info("keyframe.uploaded", item_id=item.id, kind=kind, bytes=len(jpeg))
        except Exception as e:  # noqa: BLE001
            log.warning("keyframe.upload_failed", item_id=item.id, kind=kind, error=str(e)[:200])


# --- Event-driven consumer -------------------------------------------
# Steps whose terminal status means "this item's analysis pass already
# ran". These are exactly the pipelines analyze_one bookkeeps. When ALL
# of them are already in a terminal state we skip the (expensive) rework
# but STILL produce the analyzed event so the chain isn't stuck.
# chromaprint counts only for an item that has a chromaprint step: it only
# exists for series episodes with siblings and legitimately never appears
# for movies / single-episode items, so requiring it would wedge those
# items forever — but one that has it isn't analyzed while it waits for a
# run (a retry the catalog sent claims it as pending, and the analyzer
# used to answer that retry "already analyzed" until the reaper timed the
# step out).
ANALYZER_STEPS = ("tidb", "chapter", "subtitle", "blackframe", "silence")
OPTIONAL_STEPS = ("chromaprint",)
TERMINAL_STATUSES = {"done", "skipped", "not_applicable", "failed"}
# A step that waits for a run: not started yet, started by a run that may
# have died, or failed.
WAITING_STATUSES = {"pending", "in_progress", "failed"}
# The statuses a pass leaves alone. A first pass or a redelivery: done and
# not_applicable (a skipped pass, which found nothing, runs again). A
# retry — the catalog sent the trigger again for failed or silent steps —
# leaves every finished one alone: the catalog retries none of them.
SHORT_CIRCUIT = frozenset({"done", "not_applicable"})
FINISHED_STATUSES = frozenset({"done", "skipped", "not_applicable"})


def _unfinished(steps: dict[str, str]) -> list[str]:
    """The analyzer's steps a retry has work for: those not finished
    (chromaprint only for an item that has the step)."""
    names = [*ANALYZER_STEPS, *(name for name in OPTIONAL_STEPS if name in steps)]
    return [name for name in names if steps.get(name) not in FINISHED_STATUSES]


def _already_analyzed(steps: dict[str, str]) -> bool:
    """True when every analyzer step has a terminal status recorded — the
    item was analyzed in a prior pass (e.g. a crash after producing the
    event but before committing the offset). We still re-emit the next
    event so the chain progresses, but skip the ffmpeg work."""
    if not steps:
        return False
    names = [*ANALYZER_STEPS, *(name for name in OPTIONAL_STEPS if name in steps)]
    return all(steps.get(name) in TERMINAL_STATUSES for name in names)


def _of_the_disk(error: Exception, patient: bool) -> bool:
    """Whether an error ends the pass for the disk's sake: the message is
    waited with, and no step is failed for it."""
    return isinstance(error, media.NotReady) or (patient and isinstance(error, media.Interrupted))


def _process_item(
    item: ClaimedItem, client: KatalogClient, *, retry: bool = False, patient: bool = True,
    again: bool = False,
) -> AnalyzeResult:
    """Run the per-item analysis and return what it found, the segments to
    write among it (None: the catalog's stay). Raises on an unrecoverable
    per-item error so the caller can mark it failed. A retry runs only the
    passes that aren't finished; `again`, a pass that lacked the picture
    only, none that has its answer, failed ones too."""
    # The steps that found segments are in progress until those are stored:
    # they beat while the passes after them, and what follows, run.
    steps = PassSteps(client, item.id)
    short_circuit = FINISHED_STATUSES if retry else SHORT_CIRCUIT
    with _heartbeat(steps, steps.held, _heartbeat_seconds()):
        result = analyze_one(item, client=client, steps=steps, patient=patient,
                             short_circuit=TERMINAL_STATUSES if again else short_circuit)
    # (the chapters were written by their step, before it said so; a pass
    # that did not run the step, or could not read the header, leaves the
    # catalog's as they are)
    log.info(
        "worker.item_done",
        item_id=item.id,
        title=item.title,
        segments=len(result.segments) if result.segments is not None else "kept",
        chapters=len(result.chapters) if result.chapters is not None else "kept",
    )
    return result


def run_event_consumer(
    client: KatalogClient,
    brokers: str,
    group_id: str,
    consume_topic: str,
    produce_topic: str,
    security_protocol: str,
    produce_step: str,
    error_sleep: float,
    stop: threading.Event,
    pictures: Callable[[ClaimedItem], Any] | None = None,
) -> None:
    """Blocking Kafka consume->analyze->produce loop. Exits when `stop`
    is set (or the process is killed). pictures takes a title whose
    analyzed event is sent to the picture worker (pictures.PictureWorker
    .submit), which measures its picture area on its own thread.

    Per-message flow (replaces the old claim-poll loop):
      1. Parse the value -> itemId. Malformed messages are logged +
         committed + skipped (poison messages must not wedge a partition).
      2. client.get_item(itemId) -> full detail. None/404 => log + commit
         + skip.
      3. Idempotency guard: if every analyzer step is already terminal,
         skip the work but STILL produce the analyzed event, then commit.
         A retry (the catalog sent the event again for failed or silent
         steps) whose steps have all finished since does the same while the
         next step has not started, and is only committed, with one log
         line, once it has; otherwise it runs the unfinished passes.
      4. Run analyze_one (all katalog step/segment/chapter writes are
         preserved — they are the state the Activity monitor reads).
      5. Success: write the segments, produce the analyzed event, and
         commit once the broker has taken it. Failure: mark the item
         failed, and commit once the catalog has recorded that, or says it
         does not know the item. The offset is only committed once we're
         done, so a crash mid-work reprocesses.
      6. The title goes to the picture worker (not on a retry), which
         never holds the next message up.

    A title whose disk is not there (media.NotReady) is not failed: its
    message stays uncommitted, its steps are reported in progress (_Waits),
    and it comes again until the disk is back. So once more, a few times at
    most in a row, a pass whose read a disk that is there failed
    (media.Interrupted).

    A broker that does not take the event (kafka.Undelivered, after a
    round of tries) and a catalog that cannot answer or has not recorded a
    failure (Unavailable) leave the message uncommitted: it is rewound and
    comes again. What was done for it is kept (`owed`), so only what is left
    is done then: the analysis never runs again for that. A catalog that is
    away is waited for without end; a plain 500 of its own (ServerError) for
    SERVER_ERROR_WAIT_SECONDS a message, then it counts as a refusal.
    """
    consumer: Consumer | None = None
    producer: Producer | None = None
    waits = _Waits(client, _heartbeat_seconds())
    try:
        producer = kafka.build_producer(brokers, security_protocol)
        consumer = kafka.build_consumer(brokers, group_id, security_protocol)
        # A partition taken away takes its waiting message with it.
        consumer.subscribe([consume_topic], on_revoke=lambda *_: waits.clear())
        log.info(
            "consumer.started",
            brokers=brokers,
            group_id=group_id,
            consume_topic=consume_topic,
            produce_topic=produce_topic,
        )

        # What is left of the messages not committed yet, by the message
        # itself: partition, offset and value. The value, because a broker
        # that lost its log gives the offset to another message.
        owed: dict[tuple[int, int, bytes], Owed] = {}
        # How long each was waited with over a server error.
        waited: dict[tuple[int, int, bytes], float] = {}
        # How often in a row a disk that is there failed each one's reads.
        failed_reads = media.Moments()
        # Those whose pass lacks the picture only (_NoPictureYet): it runs
        # again for them, whatever their steps say.
        again: set[tuple[int, int, bytes]] = set()
        while not stop.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            err = msg.error()
            if err is not None:
                if kafka.is_partition_eof(err):
                    continue
                log.warning("consumer.poll_error", error=str(err))
                stop.wait(error_sleep)
                continue

            place = _place(msg)
            beaten = waits.take(place)  # no beat of its wait beside a pass
            try:
                with client.server_errors_refused(
                        waited.get(place, 0.0) >= SERVER_ERROR_WAIT_SECONDS):
                    _handle_message(consumer, producer, client, msg, produce_topic,
                                    produce_step, stop, owed, pictures,
                                    patient=not failed_reads.spent(place),
                                    again=place in again)
                waited.pop(place, None)
                failed_reads.over(place)
                again.discard(place)
            except media.NotReady as e:
                # The log and the metrics say the wait, once for the disk.
                if isinstance(e, _NoPictureYet):
                    again.add(place)
                failed_reads.over(place)
                waits.hold(place, kafka.parse_item_id(msg.value()), beaten)
                kafka.rewind(consumer, msg)
                stop.wait(media.LOOK_EVERY_S)
            except media.Interrupted as e:
                if isinstance(e, _PictureReadFailed):
                    again.add(place)
                failed_reads.add(place)
                log.warning("consumer.read_failed_by_disk",
                            item_id=kafka.parse_item_id(msg.value()), said=e.said)
                kafka.rewind(consumer, msg)
                stop.wait(media.LOOK_EVERY_S)
            except kafka.Undelivered as e:
                # Not a failure of the item: its steps stand as reported.
                log.error("consumer.handover_undelivered",
                          item_id=kafka.parse_item_id(msg.value()), step=produce_step,
                          reason=e.reason, tries=e.tries)
                if not stop.is_set():
                    # A new producer for the next round: one that met a fatal
                    # error (a broker that lost what it knew of it) sends
                    # nothing ever again.
                    producer = kafka.build_producer(brokers, security_protocol)
                kafka.rewind(consumer, msg)
            except Unavailable as e:
                log.error("consumer.catalog_unavailable",
                          item_id=kafka.parse_item_id(msg.value()), reason=e.reason)
                kafka.rewind(consumer, msg)
                stop.wait(CATALOG_PAUSE_SECONDS)
                if isinstance(e, ServerError):
                    waited[place] = waited.get(place, 0.0) + CATALOG_PAUSE_SECONDS
    except Exception as e:
        # A failure here is fatal to the consumer thread; main's /readyz
        # goes red once the thread dies so k8s restarts the pod.
        log.exception("consumer.fatal", error=str(e)[:300])
        raise
    finally:
        waits.close()
        if producer is not None:
            try:
                # short: with a stop's SEND_STOP_SECONDS before it, inside
                # the 15 s main waits for this thread
                producer.flush(5)
            except Exception:
                log.warning("consumer.producer_flush_failed")
        if consumer is not None:
            consumer.close()
        log.info("consumer.stopped")


def _place(msg: Any) -> tuple[int, int, bytes]:
    """What a consumed message is known by until it is committed."""
    return msg.partition(), msg.offset(), msg.value()


class _Waits:
    """The messages that wait for a disk. The unfinished steps of each one's
    title are reported in progress, as a running step's are, when its wait
    begins and every `every` seconds at most from then on, so the catalog
    takes none for dead and sends none again. A thread of its own keeps that
    up while another partition's title is analyzed. A message in hand is not
    held (take): no beat beside its pass."""

    def __init__(self, client: KatalogClient, every: float) -> None:
        self._client, self._every = client, every
        # by message: its item, and when its steps were last reported
        self._held: dict[tuple[int, int, bytes], tuple[str, float | None]] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._keep, name="waiting", daemon=True)
        self._thread.start()

    def take(self, place: tuple[int, int, bytes]) -> float | None:
        """Stop holding a message; when its steps were last reported."""
        with self._lock:
            return self._held.pop(place, (None, None))[1]

    def hold(self, place: tuple[int, int, bytes], item_id: str, beaten: float | None) -> None:
        with self._lock:
            self._held[place] = (item_id, self._beat(item_id, beaten))

    def clear(self) -> None:
        with self._lock:
            self._held.clear()

    def close(self) -> None:
        self._stop.set()
        self._thread.join()

    def _keep(self) -> None:
        while not self._stop.wait(self._every / 10):
            with self._lock:
                for place, (item_id, beaten) in list(self._held.items()):
                    self._held[place] = (item_id, self._beat(item_id, beaten))

    def _beat(self, item_id: str, beaten: float | None) -> float | None:
        """Report the steps that wait in progress, when that is due. A step
        finished is left, and so is a failed one: the catalog retries it."""
        if beaten is not None and time.monotonic() - beaten < self._every * 0.9:
            return beaten
        try:
            steps = self._client.get_steps(item_id)
            for step in _unfinished(steps):
                if steps.get(step) != "failed":
                    self._client.upsert_step(item_id, step, "in_progress")
        except (Unavailable, httpx.HTTPStatusError) as e:
            log.warning("pipeline.heartbeat_skipped", item_id=item_id, reason=str(e)[:200])
            return beaten
        return time.monotonic()


def _handle_message(
    consumer: Consumer,
    producer: Producer,
    client: KatalogClient,
    msg: Any,
    produce_topic: str,
    produce_step: str,
    stop: threading.Event,
    owed: dict[tuple[int, int, bytes], Owed],
    pictures: Callable[[ClaimedItem], Any] | None = None,
    *,
    patient: bool = True,
    again: bool = False,
) -> None:
    """Process one consumed message end-to-end, committing its offset
    exactly once when done (success, skip, or handled failure). Errors
    are contained so one bad item can't kill the loop. Raises Unavailable
    or kafka.Undelivered, nothing committed, with what is left of the
    message in `owed`; media.NotReady or media.Interrupted, nothing
    committed and nothing kept, where the title's disk is in the way."""
    item_id = kafka.parse_item_id(msg.value())
    if item_id is None:
        log.warning("consumer.malformed", value=str(msg.value())[:200])
        consumer.commit(message=msg)
        return

    place = _place(msg)
    rest = owed.get(place)
    if rest is None:
        rest = owed[place] = _work(
            client, msg.value(), item_id, produce_topic, produce_step, stop, pictures,
            patient=patient, again=again)
    try:
        then = rest(producer)
    except (Unavailable, kafka.Undelivered):
        raise
    except Exception as e:
        log.exception("consumer.item_failed", item_id=item_id, error=str(e)[:300])
        rest = owed[place] = _failed(
            client, item_id, str(e), e if isinstance(e, SegmentsNotStored) else None,
            reason_code=reasons.code_of(e))
        then = rest(producer)
    del owed[place]
    consumer.commit(message=msg)
    then()


def _work(
    client: KatalogClient,
    value: bytes,
    item_id: str,
    produce_topic: str,
    produce_step: str,
    stop: threading.Event,
    pictures: Callable[[ClaimedItem], Any] | None,
    *,
    patient: bool = True,
    again: bool = False,
) -> Owed:
    """Do a message's work, the analysis, and return what is left of it
    before the commit. Raises Unavailable while the catalog can't say what
    there is to do: nothing has been decoded or written then. Raises
    media.NotReady or media.Interrupted where the title's disk is in the way
    of the pass (analyze_one): a title is not failed for that."""
    retry = kafka.is_retry(kafka.parse_envelope(value))
    t0 = time.monotonic()
    item = None
    of: storage.Storage | None = None
    try:
        item = client.get_item(item_id)
        if item is None:
            log.warning("consumer.item_missing", item_id=item_id)
            return _nothing_left
        if item.storage is not None and item.fault is None:
            try:
                of = storage.parse(item.storage)
            except ValueError as e:
                return _failed(client, item.id, f"worker record: library.storage {e}",
                               reason_code=reasons.OTHER)

        steps = client.get_steps(item.id)
        finished = retry and not again and not _unfinished(steps)
        if finished and steps.get(produce_step) not in (None, "pending"):
            # The catalog retried passes that have finished since (a run
            # the reaper took for dead reported its end after all), and the
            # next step has the title: one log line, nothing else. While it
            # has not started, the event goes again below: the finished run
            # may not have got it to the broker before a restart.
            log.info("consumer.retry_already_finished", item_id=item.id)
            return _nothing_left
        # Idempotency guard: skip the expensive rework if the item was
        # already fully analyzed, but still emit the next event so the
        # pipeline advances. A retry has unfinished passes: it runs them.
        result = AnalyzeResult(segments=None, chapters=None)  # no pass
        if finished or (not retry and not again and _already_analyzed(steps)):
            log.info("consumer.already_analyzed", item_id=item.id, title=item.title)
        else:
            if item.fault is not None:
                return _unplaced(client, item.id, *item.fault)
            try:
                if of is None:
                    result = _process_item(item, client, retry=retry, patient=patient,
                                           again=again)
                else:
                    # in a process of its own, its storage watched (apart.py)
                    result = apart.process(of, item, client, retry=retry, patient=patient,
                                           again=again)
            except FileNotFoundError as e:
                if of is None:
                    media.require(item.path)
                return _failed(client, item.id, f"file missing: {e}",
                               reason_code=reasons.FILE_MISSING)
    except (Unavailable, media.NotReady, media.Interrupted):
        raise
    except Waits as e:
        log.warning("consumer.storage_waits", item_id=item_id, reason=e.reason)
        return _nothing_left
    except apart.Away:
        return _wait_for_storage(client, item_id)
    except NameRefused as e:
        return _unplaced(client, item_id, e.answer, e.volume)
    except Exception as e:
        # Unrecoverable per-item error: mark failed and commit so we don't
        # spin on a poison item. The katalog step rows already carry the
        # per-pipeline failures analyze_one recorded.
        if item is not None and of is None:
            media.require(item.path)  # the disk's failure, not the title's
        log.exception("consumer.item_failed", item_id=item_id, error=str(e)[:300])
        code = reasons.code_of(e) if item is None else reasons.of_run(e, item.path)
        return _failed(client, item_id, str(e), reason_code=code)

    def then() -> None:
        log.info(
            "consumer.item_complete",
            item_id=item.id,
            seconds=round(time.monotonic() - t0, 2),
        )
        # The picture area, once the transcoder has its event: the picture
        # worker measures it on its own thread. A retry runs only the
        # passes that failed.
        if not retry and pictures is not None and item.fault is None:
            try:
                pictures(item)
            except Exception as e:  # never fails the item
                log.warning("picture.handover_failed", item_id=item.id, error=str(e)[:300])

    return _hand_over(client, item, result, produce_topic, produce_step, stop, then)


def _hand_over(
    client: KatalogClient,
    item: ClaimedItem,
    result: AnalyzeResult,
    produce_topic: str,
    produce_step: str,
    stop: threading.Event,
    then: Callable[[], None],
) -> Owed:
    """What a pass leaves to do: write its segments, report done the steps
    that found them, then send the analyzed event (keyed by itemId) until the
    broker has taken it. The offset is committed only after that, so the next
    stage has the event before we forget we processed this item. While the
    catalog cannot take the segments, their steps beat as running ones do.
    Steps the catalog has set waiting again meanwhile get no report, and the
    pass's segments are not written: they are not of the title as it is."""
    event = kafka.build_event(
        item.id,
        step=produce_step,
        status="done",
        type_=item.type,
        source="analyzer",
    )
    segments = result.segments
    steps = result.steps
    held = dict(steps.held) if steps is not None else {}
    beat_every = _heartbeat_seconds()
    beaten = time.monotonic()
    refused = False  # no beat after it: it would take a failed step back

    def drop_if_set_waiting() -> None:
        nonlocal segments
        if held and steps.set_waiting():
            held.clear()
            segments = None

    def hand_over(producer: Producer) -> Callable[[], None]:
        nonlocal segments, beaten, refused
        drop_if_set_waiting()
        if result.segments is None:
            # The catalog's set stays as it is (_fuse): what these steps
            # found is not in it. Nothing is said of them: in progress, the
            # catalog's reaper retries them at its own spacing, which an
            # outside source that answers nothing may need. The chapter
            # step's chapters are stored: it is done.
            for step in [step for step in held if step != "chapter"]:
                del held[step]
        if segments is not None:
            try:
                if client.upload_segments(item.id, segments,
                                          match_revision=item.match_revision):
                    # tidb looked up a match the title has no more, and waits
                    # again: the others' segments are stored.
                    held.pop("tidb", None)
                    if steps is not None:
                        steps.known.discard("tidb")
            except Unavailable:
                if not refused and time.monotonic() - beaten >= beat_every:
                    steps.beat(held)
                    beaten = time.monotonic()
                raise
            except Exception as e:
                # (an empty set too: left in progress, the steps would be
                # skipped with the title's failure, and never retried)
                refused = True
                status = e.response.status_code if isinstance(e, httpx.HTTPStatusError) else None
                why = f"http {status}" if status else type(e).__name__
                # A catalog that takes them hears of the steps with the title's
                # failure, in one report: a restart before it is taken finds
                # them unfinished. Not so a step it never had a word of: it
                # reads pending there, as one set waiting again does.
                together: tuple[str, ...] = ()
                if held and client.takes_unstored(item.id):
                    together = tuple(step for step in held if step in steps.known)
                alone = tuple(step for step in held if step not in together)
                if steps is not None:
                    steps.known.difference_update(alone)  # failed, and claimed
                _fail_steps(client, item.id, alone, why)
                if together:
                    raise SegmentsNotStored(e, together, why) from e
                raise
            segments = None  # taken: not written again
            drop_if_set_waiting()  # before the done reports
        for step in list(held):
            client.mark_step_done(item.id, step, held[step], reason_code=reasons.COMPLETE,
                                  match_revision=item.match_revision if step == "tidb" else None)
            del held[step]  # reported: not reported again
        kafka.produce_event(producer, produce_topic, event, stop)
        return then

    return hand_over


def _fail_steps(
    client: KatalogClient, item_id: str, steps: tuple[str, ...], why: str,
) -> None:
    """The catalog refused a pass's segments, for `why`: the steps that found
    them are failed, not done, so the catalog retries them. Raises Unavailable
    until it has taken each report: the segments are then sent again with the
    next try, and are stored after all or refused and reported again."""
    for step in steps:
        try:
            client.mark_step_failed(item_id, step, f"segments not stored: {why}",
                                    reason_code=reasons.OTHER)
        except Exception as e:
            log.error("segments.step_not_marked", item_id=item_id, step=step,
                      error=str(e)[:200])
            if isinstance(e, Unavailable):
                raise
            raise NotRecorded(type(e).__name__) from e


class SegmentsNotStored(Exception):
    """The catalog refused a pass's segments (`cause`), and takes the steps
    that found them, `steps`, with the title's failure."""

    def __init__(self, cause: Exception, steps: tuple[str, ...], why: str) -> None:
        super().__init__(str(cause))
        self.steps = steps
        self.why = why


def _failed(
    client: KatalogClient, item_id: str, reason: str,
    unstored: SegmentsNotStored | None = None,
    *,
    reason_code: str,
) -> Owed:
    """What a failed item leaves to do: tell the catalog, naming the steps of
    `unstored`. Raises Unavailable until it has recorded that, or says it does
    not know the item."""
    reasons.check("failed", reason_code)

    def report(_producer: Producer) -> Callable[[], None]:
        try:
            taken = client.fail(item_id, mounts.as_names(reason)[:500],
                                unstored.steps if unstored else (), reason_code=reason_code)
        except Unavailable:
            raise
        except Exception as e:
            log.exception("consumer.fail_report_failed", item_id=item_id)
            raise NotRecorded(type(e).__name__) from e
        if unstored and not taken:
            # An older catalog answered (one rolled out or back meanwhile): it
            # skipped the named steps. Reported failed now, they are retried.
            _fail_steps(client, item_id, unstored.steps, unstored.why)
        return _nothing

    return report


def _wait_for_storage(
    client: KatalogClient, item_id: str, waits: str = storage.WAITS_AWAY
) -> Owed:
    """What a title whose storage is away leaves to do: each unfinished step
    of the analyzer's says that it waits (`waits`: what for), and no event goes
    on: the catalog sends the title again. Raises Unavailable until it has
    taken that."""

    def report(_producer: Producer) -> Callable[[], None]:
        steps = client.get_steps(item_id)
        for step in _unfinished(steps):
            if steps.get(step) != "failed":
                client.mark_step_waiting(item_id, step, waits)
        return _nothing

    return report


class NameRefused(Exception):
    """A name of the title's record can't be opened here: the answer of the
    naming rule, and the volume where it names one."""

    def __init__(self, answer: str, volume: str = "") -> None:
        super().__init__(answer, volume)
        self.answer, self.volume = answer, volume


def _name_fault(item: ClaimedItem) -> tuple[str, str] | None:
    """Why a file a record names can't be opened here, as (answer, volume):
    what reading its names found, else what the disk says of them
    (mounts.check, which waits as long as the storage does)."""
    if item.fault is not None:
        return item.fault
    found = mounts.check(item.opened)
    return None if found is None else (found.answer, found.volume)


def _openable(item: ClaimedItem, siblings: list[ClaimedItem]) -> list[ClaimedItem]:
    """The siblings to compare with. One on a volume this analyzer has not got,
    or on a storage that is away, is marked so, as one of another storage is;
    one whose name is no file's here is left out."""
    kept = []
    for sibling in siblings:
        fault = None if sibling.away else _name_fault(sibling)
        if fault is not None:
            if fault[0] not in (names.NOT_MOUNTED, names.STORAGE_AWAY):
                log.warning("chromaprint.sibling_left_out", item_id=item.id,
                            sibling_id=sibling.id, reason=fault[0])
                continue
            sibling.away = True
        kept.append(sibling)
    return kept


def _unplaced(client: KatalogClient, item_id: str, answer: str, volume: str) -> Owed:
    """What a title whose record names a file that can't be opened here leaves
    to do: a volume this analyzer has not got, or a storage that is away, is
    waited for (no failure, no attempt); a name that is none fails the title
    with the reason. Nothing is touched."""
    log.warning("consumer.name_refused", item_id=item_id, reason=answer, volume=volume or None)
    if answer == names.NOT_MOUNTED:
        return _wait_for_storage(client, item_id, f"not-mounted:{volume}")
    if answer == names.STORAGE_AWAY:
        return _wait_for_storage(client, item_id)
    return _failed(client, item_id, unusable(answer), reason_code=reasons.OTHER)


def _nothing() -> None:
    pass


def _nothing_left(_producer: Producer) -> Callable[[], None]:
    """Nothing to do before the commit, nor after it."""
    return _nothing
