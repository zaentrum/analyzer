"""The length of a title's file.

Every rule about where a title ends (the detectors' scan windows, the
fuser's shares of the runtime, a segment that runs to the end) goes by the
length measured on the file: that of its picture and its sound. A subtitle
that runs on past them makes the container longer, not the title. The
catalog's runtime can be its metadata provider's, in whole minutes, of
another cut or at another speed: it is used only where the file's can't be
measured. A file of several episodes is one thing to play, and its length is
that whole file's."""

from __future__ import annotations

import json
import re
import subprocess

import structlog

from .. import media, reasons, storage

log = structlog.get_logger(__name__)

# No title's file is longer than a day: a header that says so is broken.
LONGEST_MS = 24 * 3600 * 1000

# What ffprobe is asked for `stated` (-show_entries). Matroska says a stream's
# length in its DURATION tag alone.
ENTRIES = (
    "format=duration,start_time:stream=codec_type,duration:stream_tags"
    ":stream_disposition=attached_pic"
)
_TAG = re.compile(r"(\d+):(\d\d):(\d\d(?:\.\d+)?)")


def of(path: str, header_ms: int | None, catalog_ms: int | None, *, item_id: str) -> int | None:
    """The length of the file at `path`, in ms: what its header says
    (`header_ms`, as the chapter read found it), else what ffprobe works out
    of the file (probe), else the catalog's runtime, else None."""
    for measured in (lambda: header_ms, lambda: probe(path)):
        ms = measured()
        if _sensible(ms):
            return ms
    fallback = catalog_ms if _sensible(catalog_ms) else None
    log.warning("length.from_catalog", item_id=item_id, path=path, length_ms=fallback,
                reason="the file's length can't be measured")
    return fallback


def stated(probed: dict) -> int | None:
    """The length in ms that ffprobe's JSON (ENTRIES) states: the longest
    video or audio stream's, an attached picture (a cover) being no video;
    the container's duration only when no such stream states one; else
    None."""
    streams = [
        ms
        for stream in probed.get("streams") or []
        if isinstance(stream, dict) and _plays(stream)
        for ms in [_stream_ms(stream)]
        if _sensible(ms)
    ]
    if streams:
        return max(streams)
    duration = _ms((probed.get("format") or {}).get("duration"))
    return duration if duration is not None and duration > 0 else None


def probe(path: str) -> int | None:
    """The length ffprobe works out of the file, in ms (stated); None on
    failure. Raises storage.NoResult for a failure in the pass of a title on a
    storage of several."""
    cmd = ["ffprobe", "-v", "error", "-show_entries", ENTRIES, "-of", "json", path]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, errors="replace", timeout=30)
        media.heard(path, r.stderr, code=r.returncode)
        probed = json.loads(r.stdout)
    except (subprocess.TimeoutExpired, OSError, ValueError) as e:
        storage.no_result(f"ffprobe could not say a file's length ({type(e).__name__}): {path}",
                          reasons.code_of(e))
        return None
    return stated(probed) if isinstance(probed, dict) else None


def _plays(stream: dict) -> bool:
    """Whether a stream is picture or sound."""
    if (stream.get("disposition") or {}).get("attached_pic"):
        return False
    return stream.get("codec_type") in ("video", "audio")


def _stream_ms(stream: dict) -> int | None:
    """A stream's length as stated: its duration, else its DURATION tag (the
    one with a language, which mkvmerge wrote and a later remux may carry
    over unchanged, only where there is no other)."""
    duration = _ms(stream.get("duration"))
    if duration is not None and duration > 0:
        return duration
    tags = {str(k).upper(): v for k, v in (stream.get("tags") or {}).items()}
    names = sorted(k for k in tags if k == "DURATION" or k.startswith("DURATION-"))
    for name in names:  # "DURATION" sorts first
        found = _TAG.fullmatch(str(tags[name]).strip())
        if found:
            hours, minutes, seconds = found.groups()
            return int((int(hours) * 3600 + int(minutes) * 60 + float(seconds)) * 1000)
    return None


def _ms(seconds: object) -> int | None:
    try:
        return int(float(seconds) * 1000)  # type: ignore[arg-type]
    except (TypeError, ValueError, OverflowError):
        return None


def _sensible(ms: int | None) -> bool:
    return ms is not None and 0 < ms <= LONGEST_MS
