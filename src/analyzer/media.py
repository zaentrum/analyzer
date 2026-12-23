"""Whether the disk an original lies on is there.

MEDIA_ROOTS names the folders the originals lie under, separated by a colon:
the media library, and each further volume a library may lie on. Empty (the
default), nothing here does anything.

A root is not ready when it is missing, empty, or answers ESTALE, ENOTCONN or
EIO, or does not answer: then a file under it is not missing, and its title is
waited for (NotReady). A file missing under a root that is there and holds
something is really gone, and a file under no root is as it ever was. A tool
may also say that the disk failed it while it read, and the disk be back
before anybody looks: what it read is then no result (Interrupted).

A root is looked at only when a title under it asks: by its first entry, on a
thread of its own, which is given up after LOOK_TIMEOUT_S. A wait for a root is
said once when it starts and once when it ends, in the log and in the metrics,
whoever waits."""

from __future__ import annotations

import errno
import os
import re
import threading
import time
from collections.abc import Callable
from functools import partial
from typing import Any

import structlog

log = structlog.get_logger(__name__)

# Why a root is not ready: the only values the metrics' label takes.
REASONS = ("missing", "empty", "stale", "disconnected", "io_error", "no_answer")
_ERRNOS = {
    errno.ENOENT: "missing",
    errno.ENOTDIR: "missing",
    errno.ESTALE: "stale",
    errno.ENOTCONN: "disconnected",
    errno.EIO: "io_error",
}
# How long a look at a root is waited for, and how often one that is waited for
# is looked at again: a wait ends within a minute of the disk being back.
LOOK_TIMEOUT_S = 10.0
LOOK_EVERY_S = 10.0
# How often in a row a read is started again because the disk failed it while
# its root is there: from then on it is that file's doing.
MOMENTS = 3

# What ffmpeg, ffprobe and PyAV say of a read the disk failed; and of a file
# that is not there, which counts only where the line names it.
_FAILED = re.compile(
    r"Input/output error|Stale (?:NFS )?file handle"
    r"|(?:Transport endpoint|Socket) is not connected"
)
_GONE = "No such file or directory"
# Lines of ffmpeg's that repeat what the file says of itself (its title, its
# chapters, its name), which may say anything.
_ABOUT = (" ", "\t", "Input #", "Output #")


class NotReady(Exception):
    """The root a file lies under is not there (reason, one of REASONS)."""

    def __init__(self, root: str, reason: str) -> None:
        super().__init__(f"media root {reason}: {root}")
        self.root = root
        self.reason = reason


class Interrupted(Exception):
    """A tool that read a file under a root says the disk failed it (said)."""

    def __init__(self, path: str, said: str) -> None:
        super().__init__(f"the disk failed the read: {said}")
        self.path = path
        self.said = said


class _Call(threading.Thread):
    """A call that may hang, on a thread of its own."""

    def __init__(self, call: Callable[[], Any]) -> None:
        super().__init__(daemon=True, name="media-look")
        self.call = call
        self.value: Any = None
        self.error: OSError | None = None

    def run(self) -> None:
        try:
            self.value = self.call()
        except OSError as e:
            self.error = e


_lock = threading.Lock()
# The looks that have not returned, by root: none is started beside one.
_looks: dict[str, _Call] = {}
# The roots waited for: why the wait began, and when.
_waiting: dict[str, tuple[str, float]] = {}
_waits: dict[str, int] = dict.fromkeys(REASONS, 0)


def roots() -> list[str]:
    """MEDIA_ROOTS, absolute paths alone."""
    named = (r.strip() for r in os.environ.get("MEDIA_ROOTS", "").split(os.pathsep))
    return [os.path.normpath(r) for r in named if os.path.isabs(r)]


def root_of(path: str) -> str | None:
    """The root path lies under, the deepest where one lies in another; None
    where it lies under none. Told by the path alone: no disk is asked."""
    at = os.path.normpath(path)
    under = [r for r in roots() if at.startswith(r.rstrip(os.sep) + os.sep)]
    return max(under, key=len, default=None)


def _first_entry(root: str) -> object:
    with os.scandir(root) as entries:
        return next(entries, None)


def look(root: str) -> str | None:
    """Why the root is not ready, one of REASONS; None when it is (an error
    none of them names leaves it to the read, as ever)."""
    with _lock:
        call = _looks.get(root)
        if call is None or not call.is_alive():
            call = _looks[root] = _Call(partial(_first_entry, root))
            call.start()
    call.join(LOOK_TIMEOUT_S)
    if call.is_alive():
        return "no_answer"
    if call.error is not None:
        return _ERRNOS.get(call.error.errno)
    return "empty" if call.value is None else None


def check(root: str) -> str | None:
    """look(), saying that a wait for the root starts or ends."""
    reason = look(root)
    with _lock:
        was = _waiting.get(root)
        if reason is not None and was is None:
            _waiting[root] = (reason, time.monotonic())
            _waits[reason] += 1
            log.warning("media.waiting", root=root, reason=reason)
        elif reason is None and was is not None:
            del _waiting[root]
            log.info("media.back", root=root, reason=was[0],
                     seconds=round(time.monotonic() - was[1], 1))
    return reason


def require(*paths: str) -> None:
    """Raises NotReady where the root of one of the paths is not ready."""
    for path in paths:
        root = root_of(path)
        if root is None:
            continue
        reason = check(root)
        if reason is not None:
            raise NotReady(root, reason)


def there(path: str) -> bool:
    """Whether the root of path is ready, or it lies under none."""
    root = root_of(path)
    return root is None or check(root) is None


def said_lost(path: str, said: str) -> str | None:
    """The line by which a tool that read path says the disk failed it; None
    where it says none, or path lies under no root."""
    if root_of(path) is None:
        return None
    for line in said.splitlines():
        if line.startswith(_ABOUT):
            continue
        if _FAILED.search(line) or (_GONE in line and path in line):
            return line.strip()[-300:]
    return None


def heard(path: str, said: str | None) -> None:
    """Raises Interrupted where what a tool said of its read of path is that
    the disk failed it."""
    line = said_lost(path, said or "")
    if line is not None:
        raise Interrupted(path, line)


class Moments:
    """How often in a row each read was failed by a disk that is there."""

    def __init__(self) -> None:
        self._seen: dict[object, int] = {}

    def add(self, key: object) -> None:
        self._seen[key] = self._seen.get(key, 0) + 1

    def spent(self, key: object) -> bool:
        return self._seen.get(key, 0) >= MOMENTS

    def over(self, key: object) -> None:
        self._seen.pop(key, None)

    def lost(self, key: object, path: str, error: str | None) -> bool:
        """Whether what a read of path found, or why it failed (error), is no
        result, to be read again: its root is gone, or the disk failed the read
        (MOMENTS times in a row at most)."""
        if not there(path):
            self.over(key)
            return True
        if error and not self.spent(key) and said_lost(path, error) is not None:
            self.add(key)
            return True
        self.over(key)
        return False


def wait_for(path: str, stop: threading.Event) -> bool:
    """Wait until the root of path is ready: False when stop is set first."""
    while not stop.is_set():
        if there(path):
            return True
        stop.wait(LOOK_EVERY_S)
    return False


def watch(stop: threading.Event) -> None:
    """Look again at the roots waited for, so that a wait ends, and is said to,
    though nobody asks any more."""
    while not stop.wait(LOOK_EVERY_S):
        with _lock:
            waited = list(_waiting)
        for root in waited:
            check(root)


def waiting() -> list[dict[str, Any]]:
    """The roots waited for now, as the health answer says them."""
    with _lock:
        return [{"root": root, "reason": reason} for root, (reason, _) in _waiting.items()]


def metrics() -> str:
    """The waits in Prometheus's text format."""
    with _lock:
        now = [reason for reason, _ in _waiting.values()]
        begun = dict(_waits)
    lines = [
        "# HELP analyzer_media_waiting Media roots waited for, by why the wait began.",
        "# TYPE analyzer_media_waiting gauge",
        *(f'analyzer_media_waiting{{reason="{r}"}} {now.count(r)}' for r in REASONS),
        "# HELP analyzer_media_waits_total Waits for a media root begun, by why.",
        "# TYPE analyzer_media_waits_total counter",
        *(f'analyzer_media_waits_total{{reason="{r}"}} {begun[r]}' for r in REASONS),
    ]
    return "\n".join(lines) + "\n"
