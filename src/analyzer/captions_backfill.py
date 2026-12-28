"""The captions backfill: the thread that reads whether the originals the
catalog hands out carry closed captions, off the event consumer's.

An original that carries closed captions (CEA-608/708 as A53 SEI), or whose
captions are not known, is not retired: its source record comes from a probe
that decodes no frame, and can't tell. The catalog never opens a media file,
so it hands out (POST /api/captions/claim) the originals on disk no read
settled, and the worker reads each (pipelines.captions.read: 48 video packets
decoded in each of its windows - the picture's start, from its first
keyframe, and 10, 30, 50, 70 and 90 % of its own span in - with the
pipeline's ffprobe 7.1, niced and bounded) and reports it with the claim's
token (PUT /api/captions/sources/{sourceId}): window by window, with the
length its file gives and the span the windows were placed over, or why the
read failed.
Only "none" has to be true: a read that can't vouch for its windows is a
failed read, never "no captions", and the catalog keeps the original while it
is. The paths and the JSON are katalog.py's (KatalogClient.claim_captions).

The backfill refuses to start with any other ffprobe than the 7.1 release
(CAPTIONS_FFPROBE, /opt/ffmpeg-7.1/bin/ffprobe in the image; never the PATH's,
the image's 4.4.2): it logs why and asks for nothing.

Which originals, how many an hour and when is the catalog's, so this thread
only asks, as the chapter backfill does: when the catalog hands out nothing it
waits as long as the catalog says. A read is started only before its claim's
deadline (the window's end, or the lease's), and never runs past it: one the
deadline or the worker's stop cuts short gives its original back, which is no
failure of it. Everything the backfill needs to resume lives in the catalog,
so a restart loses at most the original in hand, which the catalog hands out
again once its lease ends.

An original whose disk is not there (media) is given back unread, which is no
read that failed, and nothing more is claimed until that disk is back.

The catalog may ask for more of one original: the scan of every packet
(pipelines.scan), which "none" needs before an original is ever deleted, and
which reads all of it. It is made only where the item says "scan": true, and
only a worker whose claim said it can make one (the pipeline's ffmpeg 7.1 is
there) is handed such an item. The windows are read first, and the scan only
where they leave it to say; while it runs this thread does nothing else, and
says every HOLD_S that it goes on, so the claim's lease begins again. A claim
the catalog says is no longer this worker's ends the work, which is then
reported to nobody.
"""

from __future__ import annotations

import math
import os
import threading
import time

import structlog

from . import media, mounts, names
from .katalog import CaptionsJob, ClaimTimedOut, KatalogClient, unusable
from .pipelines import captions, scan

log = structlog.get_logger(__name__)

# How long to wait when the catalog has no captions backfill (an older one),
# or can't be asked; the bounds of a wait the catalog asks for when it hands
# out nothing (the least also the wait after a claim it did not answer in
# time: it is there, and slow), and the least wait between two claims.
NO_BACKFILL_WAIT_S = 600.0
WAIT_MIN_S, WAIT_MAX_S = 30.0, 3600.0
CLAIM_GAP_S = 1.0
# How long a claim's answer is waited for: well past the catalog's own bound
# of a claim.
CLAIM_TIMEOUT_S = 60.0
# A read is started only this long before its claim's deadline at the
# latest: 48 packets take seconds.
MIN_READ_S = 10.0
# The catalog's answer to a report it can't take (400): that body will never
# be taken, so it is never sent again as it is - the read is reported as a
# failed one in its place, at once, with the same claim's token.
REFUSED = 400
# The catalog's answer to a report it failed to keep (500): the read is
# kept, and sent again when the catalog hands the same file out again, never
# the file read again; how many such reads are kept at most (the oldest go
# first).
UNKEPT = 500
REFUSED_KEPT = 256
# Answers to a report with a scan that say nothing of the report itself (who
# may ask, or that it asks too often or too slowly): it is kept as after a
# 5xx, and the whole file is not read again for them.
KEPT = (401, 403, 408, 429)
# A scan is started only with this much of its window left: ten minutes, or
# what its three reads of the file take at a slow storage's pace, whichever is
# longer.
SCAN_LEAST_S = 600.0
SCAN_READS = 3
SCAN_LEAST_BYTES_S = 50e6
# Why an original is given back with no result: the worker stops (or can't go
# on: its tools are no longer the pipeline's), the claim's deadline, its disk.
STOPPING, DEADLINE, AWAY = "stopping", "deadline", "away"
# How often a claim with a scan says that its work goes on (well within the
# shortest lease), how long that waits for its answer, and the answers that
# say the claim is no longer this worker's.
HOLD_S = 60.0
HOLD_TIMEOUT_S = 10.0
LOST = (404, 409, 410)
# How long a claim is held at the longest: past every bound of its work (an
# hour of its windows at most, the scan's own time), so work that hangs for
# good on a disk lets its lease end.
HOLD_LONGEST_S = scan.TIMEOUT_S + 2 * 3600.0


class CaptionsBackfill:
    """The captions backfill of one analyzer: run() is its thread. ffprobe
    is the ffprobe it reads with (captions.ffprobe_path() when None), ffmpeg
    the one it scans with (scan.ffmpeg_path())."""

    def __init__(
        self,
        client: KatalogClient,
        stop: threading.Event,
        worker: str,
        *,
        ffprobe: str | None = None,
        ffmpeg: str | None = None,
    ) -> None:
        self.client, self.stop, self.worker = client, stop, worker
        self.ffprobe = ffprobe or captions.ffprobe_path()
        self.ffmpeg = ffmpeg or scan.ffmpeg_path()
        # reads the catalog failed to keep (UNKEPT; one with a scan, whatever
        # kept it from the catalog), by source: the identity of the file that
        # was read, and the read
        self.refused: dict[str, tuple[tuple | None, captions.CaptionsRead]] = {}
        self.hold: _Hold | None = None  # the claim with a scan in hand
        self._blocked: str | None = None  # the root an original was given back for
        self._failed_reads = media.Moments()
        self._waited = False  # an original of this claim was given back unopened

    def refusal(self) -> str | None:
        """Why this backfill does not start: its ffprobe is not the 7.1
        release. None when it starts."""
        return captions.probe(self.ffprobe).refusal()

    def run(self) -> None:
        """Ask, read and report until stop is set; nothing at all with an
        ffprobe other than the 7.1 release."""
        why = self.refusal()
        if why:
            log.error("captions.backfill_refused", worker=self.worker, ffprobe=self.ffprobe,
                      why=why)
            return
        log.info(
            "captions.backfill_started",
            worker=self.worker,
            ffprobe=self.ffprobe,
            probe=captions.probe(self.ffprobe).name,
            no_scan=scan.refusal(self.ffmpeg),  # why it makes no scan; None: it can
        )
        wait = 0.0
        while not self.stop.wait(wait):
            try:
                wait = self.claim_once()
            except captions.WrongProbe as e:  # it changed under the worker
                log.error("captions.backfill_refused", worker=self.worker, ffprobe=self.ffprobe,
                          why=str(e))
                return
            except Exception as e:  # the worker outlives any one original
                log.exception("captions.backfill_failed", error=str(e)[:300])
                wait = WAIT_MIN_S
        log.info("captions.backfill_stopped", worker=self.worker)

    def claim_once(self) -> float:
        """One claim: its originals read and reported. Returns how long to
        wait before the next one (0: at once)."""
        if self._blocked is not None:
            if media.check(self._blocked) is not None:
                return media.LOOK_EVERY_S
            self._blocked = None
        try:
            can = {} if scan.refusal(self.ffmpeg) else {"scan": True}
            claim = self.client.claim_captions(self.worker, limit=1, timeout=CLAIM_TIMEOUT_S, **can)
        except ClaimTimedOut:
            # not "can't be asked": the catalog is slow, and is asked again soon
            return WAIT_MIN_S
        if claim is None:
            return NO_BACKFILL_WAIT_S
        if not claim.jobs:
            if claim.malformed:
                return CLAIM_GAP_S
            wait = claim.retry_after_s or WAIT_MAX_S
            log.info("captions.backfill_idle", why=claim.idle, wait_s=round(wait))
            return min(max(wait, WAIT_MIN_S), WAIT_MAX_S)
        self._waited = False
        for job in claim.jobs:
            self.read_job(job, claim.deadline)
        # never a claim straight after a claim: an original the catalog hands
        # out again at once costs a second at least (longer where it was given
        # back because this analyzer can't open it)
        return media.LOOK_EVERY_S if self._waited else CLAIM_GAP_S

    def read_job(self, job: CaptionsJob, deadline: float | None) -> None:
        """Read one original the catalog handed out (again, where it read it
        already: the newer read replaces the older) and report it with the
        claim's token; give it back unread when its deadline is too near, or
        cuts the read short, or the worker stops, and when the read can't
        name its ffprobe."""
        fault = job.fault
        if fault is None and job.opened and media.there(job.path):
            found = mounts.check(job.opened)
            fault = None if found is None else (found.answer, found.volume)
        if fault is not None:
            self._unplaced(job, fault)
            return
        if not media.there(job.path):
            self._give_back(job)
            return
        if job.scan:
            why = scan.refusal(self.ffmpeg)
            if why:  # it said it could when it asked: its ffmpeg changed under it
                self._release(job, STOPPING, why)
                return
            try:
                with _Hold(self.client, job) as self.hold:
                    self._read_job(job, deadline)
            finally:
                self.hold = None
        else:
            self._read_job(job, deadline)

    def _unplaced(self, job: CaptionsJob, fault: tuple[str, str]) -> None:
        """An original that can't be opened here: given back where this
        analyzer has not got its volume or the storage is away, reported
        failed with the reason where its name is none."""
        answer, volume = fault
        log.warning("captions.backfill_name_refused", source_id=job.source_id, reason=answer,
                    volume=volume or None)  # fmt: skip
        probe = captions.probe(self.ffprobe).name
        if answer in (names.NOT_MOUNTED, names.STORAGE_AWAY) or not probe:
            self._waited = True
            self._release(job, AWAY, f"its file can't be opened here ({answer})")
            return
        self.client.report_captions(job, captions.CaptionsRead(
            path=job.path, ok=False, probe=probe, unreadable=True, error=unusable(answer)))

    def _read_job(self, job: CaptionsJob, deadline: float | None) -> None:
        kept = self.refused.get(job.source_id)
        r: captions.CaptionsRead | None
        if (
            kept is not None
            and kept[0] is not None
            and kept[0] == captions.identity(job.path)
            and not (job.scan and to_scan(kept[1]) and kept[1].scan is None)
        ):
            # the catalog failed to keep this read of this very file: sent
            # again, the file not read again
            r = kept[1]
            log.info("captions.backfill_refused_read_again", source_id=job.source_id)
        else:
            try:
                r = self._read(job, deadline)
                if r is not None and job.scan and to_scan(r):
                    r = self._scan(job, r, deadline)
            except captions.WrongProbe:
                self._release(job, STOPPING, "its ffprobe is not the pipeline's 7.1")
                raise
            except Exception as e:  # a read that broke is reported failed, never left
                log.exception("captions.backfill_read_broke", source_id=job.source_id,
                              error=str(e)[:300])  # fmt: skip
                name = captions.probe(self.ffprobe).name
                if not name:
                    self._release(job, STOPPING, "its read broke, and its ffprobe can't be named")
                    return
                r = captions.CaptionsRead(
                    path=job.path, ok=False, probe=name, unreadable=True,
                    error=f"the read broke: {type(e).__name__}: {e}"[:300],
                )  # fmt: skip
        if r is None:
            return  # given back
        if self._lost():
            log.warning("captions.backfill_claim_lost", source_id=job.source_id)
            return
        if not r.probe:
            # no result without the ffprobe that read it
            log.error("captions.backfill_unnamed_ffprobe", source_id=job.source_id,
                      ffprobe=self.ffprobe)  # fmt: skip
            self._release(job, STOPPING, "its read can't name its ffprobe")
            return
        # not "none", and no failed read or scan, of a disk that went
        if self._failed_reads.lost(job.source_id, job.path, failed_for(r)):
            self._give_back(job)
            return
        for w in r.windows:
            if w.error:
                log.warning("captions.backfill_window_failed", source_id=job.source_id,
                            window=w.label, why=w.error)  # fmt: skip
        status = self.client.report_captions(job, r)
        if status == REFUSED:
            # a body the catalog can't take is no report of the read: never
            # sent again as it is, it is reported as a failed read instead
            self.refused.pop(job.source_id, None)
            log.warning("captions.backfill_report_refused", source_id=job.source_id, status=status)
            r = refused_read(r)
            status = self.client.report_captions(job, r)
            if status is None or status >= 400:
                # not even that is taken: its lease ends, and the catalog
                # hands it out again to be read again
                log.warning("captions.backfill_report_failed", source_id=job.source_id,
                            status=status)  # fmt: skip
                return
        if (
            status == UNKEPT
            or r.scan is not None
            and (status is None or status > UNKEPT or status in KEPT)
        ):
            # kept: the catalog hands the original out again once its lease
            # ends, and this read is what is sent then (the same file)
            self._keep_refused(job, r)
            log.warning("captions.backfill_report_unkept", source_id=job.source_id, status=status)
            return
        if status is None or status >= 400:
            # its lease ends, and the catalog hands it out again; a report
            # with a scan that is not taken for good is not sent again
            if r.scan is not None:
                self.refused.pop(job.source_id, None)
            log.warning("captions.backfill_report_failed", source_id=job.source_id, status=status)
            return
        self.refused.pop(job.source_id, None)
        log.info(
            "captions.backfill_read",
            source_id=job.source_id,
            item_id=job.item_id,
            captions=r.captions,
            scan=None if r.scan is None else r.scan.record,
            scan_error=None if r.scan is None else r.scan.error,
            windows=len(r.windows),
            frames=r.frames,
            error=r.error,
            seconds=round(r.seconds, 2),
        )

    def _read(self, job: CaptionsJob, deadline: float | None) -> captions.CaptionsRead | None:
        """A read of job's original, no longer than its deadline; None when
        the original is given back instead (its deadline too near, or cutting
        the read short; the worker stopping)."""
        bound = self._bound(job, deadline, captions.read_timeout())
        if bound is None:
            return None
        limit, cut = bound
        r = captions.read(
            job.path,
            # the plan's count; a claim that names another is failed by the read
            packets=captions.PACKETS if job.packets is None else job.packets,
            timeout=limit,
            stop=self._stops,
            ffprobe=self.ffprobe,
            duration_ms=job.duration_ms,
        )
        if self._ended(job, r, r.timed_out and cut, r.seconds):
            return None
        return r

    def _bound(
        self, job: CaptionsJob, deadline: float | None, limit: float
    ) -> tuple[float, bool] | None:
        """How long work on job may take: limit, or as long as its claim's
        deadline leaves (True: it cuts it); None where the original is given
        back instead, not started: the worker stops, or the deadline is too
        near for a read, or for the scan the item asks for."""
        if self._stops():
            self._release(job, STOPPING, "the worker stops")
            return None
        if deadline is None:
            return limit, False
        left = deadline - time.time()
        if left < (scan_least(job.path) if job.scan else MIN_READ_S):
            self._release(job, DEADLINE, "its deadline is too near", 0)
            return None
        return min(left, limit), left < limit

    def _ended(
        self, job: CaptionsJob, work: captions.CaptionsRead | scan.PacketScan, cut: bool, ran: float
    ) -> bool:
        """Whether work on job was ended by the worker's stop, or after ran
        seconds by the claim's deadline (cut): then it is given back."""
        if work.interrupted:
            self._release(job, STOPPING, work.error or "")
        elif cut:
            self._release(job, DEADLINE, work.error or "", max(1, math.ceil(ran)))
        return work.interrupted or cut

    def _scan(
        self, job: CaptionsJob, r: captions.CaptionsRead, deadline: float | None
    ) -> captions.CaptionsRead | None:
        """r with the scan of every packet of the file it read. A scan that
        ended for what the file is, or for its own bounds, is reported so: not
        complete, and why. One that the worker's stop or the claim's deadline
        ended gives the original back, no failure of it (None). A file that is
        another than the one whose windows were read gives neither: the read
        failed. Whether its disk ended it is told after it, as of any read."""
        bound = self._bound(job, deadline, scan.TIMEOUT_S)
        if bound is None:
            return None
        limit, cut = bound
        s = scan.scan(job.path, ffprobe=self.ffprobe, ffmpeg=self.ffmpeg, timeout=limit,
                      stop=self._stops)  # fmt: skip
        over = s.timed_out and cut and s.seconds >= limit
        if self._ended(job, s, over, r.seconds + s.seconds):
            return None
        # a whole scan names its file; one that never opened it can't
        if s.changed or (s.identity != r.identity and (s.identity or not s.error)):
            return captions.CaptionsRead(
                path=r.path, ok=False, probe=r.probe, unreadable=True, transient=True,
                file_size=r.file_size, seconds=r.seconds + s.seconds,
                error="the file changed while it was read: its windows and its scan are not of "
                "one file",
            )  # fmt: skip
        r.scan, r.seconds = s, r.seconds + s.seconds
        return r

    def _lost(self) -> bool:
        return self.hold is not None and self.hold.lost.is_set()

    def _stops(self) -> bool:
        """Whether the work in hand is to end: the worker's stop, or a claim
        that is no longer this worker's."""
        return self.stop.is_set() or self._lost()

    def _give_back(self, job: CaptionsJob) -> None:
        """Give back an original whose disk is in the way, and claim no more
        while its root is not there."""
        if not media.there(job.path):
            self._blocked = media.root_of(job.path)
        self._release(job, AWAY, "its disk is not there, or failed the read")

    def _release(self, job: CaptionsJob, reason: str, why: str, seconds: int | None = None) -> None:
        """Give an original back with no result: reason, and the seconds it
        ran, for the catalog; why for the log."""
        if self._lost():  # not this worker's to give back
            log.warning("captions.backfill_claim_lost", source_id=job.source_id)
            return
        self.client.release_captions(job, reason, seconds)
        log.info("captions.backfill_released", source_id=job.source_id, reason=reason, why=why,
                 seconds=seconds)  # fmt: skip

    def _keep_refused(self, job: CaptionsJob, r: captions.CaptionsRead) -> None:
        """Keep a read the catalog failed to keep, with the identity of the
        file it read (a file that is another then is read again), REFUSED_KEPT
        at most."""
        if job.source_id not in self.refused and len(self.refused) >= REFUSED_KEPT:
            self.refused.pop(next(iter(self.refused)))
        self.refused[job.source_id] = (r.identity or captions.identity(job.path), r)


class _Hold:
    """A claim with a scan, held while its work goes on: said to the catalog
    at once and every HOLD_S, from a thread of its own, as the work has none to
    spare. lost: the catalog says the claim is no longer this worker's. An
    answer of any other kind, and none, change nothing: the scan goes on."""

    def __init__(self, client: KatalogClient, job: CaptionsJob) -> None:
        self.client, self.job = client, job
        self.lost, self.done = threading.Event(), threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True, name="analyzer-captions-hold")

    def __enter__(self) -> _Hold:
        self._say()
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.done.set()
        self.thread.join(timeout=5)

    def _say(self) -> None:
        if self.client.hold_captions(self.job, HOLD_TIMEOUT_S) in LOST:
            self.lost.set()

    def _run(self) -> None:
        until = time.monotonic() + HOLD_LONGEST_S
        while not self.lost.is_set() and not self.done.wait(HOLD_S):
            if time.monotonic() >= until:
                log.error("captions.backfill_hold_ended", source_id=self.job.source_id)
                return
            self._say()


def failed_for(r: captions.CaptionsRead) -> str | None:
    """Why a read, or its scan, failed, for media to tell whether the disk
    failed it; None where it did not, or it shows captions all the same. Of a
    read with a scan it is the scan's failure: its windows failed nowhere, and
    an error they have (HEVC's: they can't tell) is not of the disk. The
    scan has told an error of the disk already, from the errors of its own
    reads too (storage): it is said in the disk's own words."""
    s = r.scan
    if r.captions or (s is not None and s.record and s.record["captions"]):
        return None
    if s is None:
        return r.error
    return "Input/output error" if s.storage else s.error


def scan_least(path: str) -> float:
    """How much of its window the scan of this original needs to be started."""
    try:
        size = os.stat(path).st_size
    except OSError:  # the read says so
        size = 0
    return max(SCAN_LEAST_S, SCAN_READS * size / SCAN_LEAST_BYTES_S)


def to_scan(r: captions.CaptionsRead) -> bool:
    """Whether a read leaves it to the scan of every packet to say "none": it
    read all its windows, none shows captions, and no stream is captions of
    its own. Anything else is told without reading the whole file."""
    return (
        not r.unreadable
        and not r.captions
        and bool(r.windows)
        and not any(w.error for w in r.windows)
        and r.codec in scan.CODECS
        and r.identity is not None
    )


def refused_read(r: captions.CaptionsRead) -> captions.CaptionsRead:
    """The failed read reported in place of a read whose report the catalog
    refused (400): what it can't take is a read that says nothing, and is not
    known - only the ffprobe that read it and the size of the file read, which
    the catalog checks for themselves."""
    return captions.CaptionsRead(
        path=r.path, ok=False, probe=r.probe, unreadable=True, file_size=r.file_size,
        error="the catalog refused its report (400): a report it can't take is a failed read",
    )  # fmt: skip


def enabled() -> bool:
    """Whether this analyzer asks the catalog for originals to read
    (CAPTIONS_BACKFILL, true unless false): the catalog decides whether it
    hands any out."""
    return os.environ.get("CAPTIONS_BACKFILL", "true").lower() != "false"
