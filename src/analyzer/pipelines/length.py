"""The length of a title's file.

Every rule about where a title ends (the detectors' scan windows, the
fuser's shares of the runtime, a segment that runs to the end) goes by the
length measured on the file. The catalog's runtime can be its metadata
provider's, in whole minutes, of another cut or at another speed: it is used
only where the file's can't be measured. A file of several episodes is one
thing to play, and its length is that whole file's."""

from __future__ import annotations

import subprocess

import structlog

log = structlog.get_logger(__name__)

# No title's file is longer than a day: a header that says so is broken.
LONGEST_MS = 24 * 3600 * 1000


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


def probe(path: str) -> int | None:
    """ffprobe the container duration in ms; None on failure."""
    cmd = [
        "ffprobe", "-v", "error",
        "-show_entries", "format=duration",
        "-of", "default=noprint_wrappers=1:nokey=1",
        path,
    ]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        return int(float(r.stdout.strip()) * 1000)
    except (subprocess.TimeoutExpired, OSError, ValueError, OverflowError):
        return None


def _sensible(ms: int | None) -> bool:
    return ms is not None and 0 < ms <= LONGEST_MS
