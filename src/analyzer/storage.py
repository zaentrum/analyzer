"""The storage a title is on, where the catalog keeps titles on several.

The item's record then names it as library.storage; with one storage it names
none, and nothing here is asked. Such a storage is a network share that may
be away: an access to it then waits, with no error, until its server is back.
A pass over a title on one is made in a process of its own (apart.py), which
can be ended; here is the storage's mark, which says whether it is there.

(media.py asks whether a disk that MEDIA_ROOTS names is there, by what its
root holds, and waits with the title. A storage of several says by its mark
who it is, and its title is left to the catalog, which sends it again.)"""

from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from . import reasons

# A storage's mark, at its top: {"platform", "storage", "name"}.
MARK = ".storage.json"
# How long a mark may take to answer.
MARK_SECONDS = 10.0
# What a title waits for, in the catalog's words.
WAITS_AWAY = "storage-away"
# What a look says that got no answer in time.
NO_ANSWER = "it does not answer"


@dataclass(frozen=True)
class Storage:
    id: str
    name: str
    platform: str
    root: str

    def holds(self, path: str | os.PathLike[str]) -> bool:
        """Whether a path is on the storage, by its name alone."""
        return Path(os.path.normpath(path)).is_relative_to(self.root)


def parse(raw: Any) -> Storage:
    """library.storage of an item's record; ValueError where it can't be
    checked against a mark."""
    if not isinstance(raw, dict):
        raise ValueError("is not an object")
    said = {}
    for key in ("id", "name", "platform", "root"):
        value = raw.get(key)
        if not isinstance(value, str) or not value:
            raise ValueError(f"names no {key}")
        said[key] = value
    if not os.path.isabs(said["root"]) or os.path.normpath(said["root"]) != said["root"]:
        raise ValueError(f"root is not an absolute path: {said['root']!r}")
    return Storage(**said)


# The storage of the pass of this process: set in a pass's own process
# (apart.py), None everywhere else and with one storage.
current: Storage | None = None
# The other storages the pass reads: those of the sibling episodes it compares
# its title with. Waited for and watched as the title's own.
beside: tuple[Storage, ...] = ()


class NoResult(Exception):
    """A tool ran into its time limit, or could not say a file's length: what it
    gave is no "nothing". Raised for a title on a storage of several alone,
    where the storage may be why: it ends the pass."""

    def __init__(self, why: str, reason_code: str = reasons.OTHER) -> None:
        super().__init__(why)
        self.reason_code = reason_code


def no_result(why: str, reason_code: str = reasons.OTHER) -> None:
    """Raise NoResult where the pass is of a title on a storage of several."""
    if current is not None:
        raise NoResult(why, reason_code)


def _read(root: str) -> tuple[Any, str | None]:
    """The mark at the top of `root`, and None; else why not: "" where none
    is there. The volume is asked for its room after it, which a share's
    client answers from no cache. Waits as long as the storage does."""
    try:
        doc = json.loads((Path(root) / MARK).read_bytes())
        os.statvfs(root)
    except (FileNotFoundError, NotADirectoryError):
        return None, ""
    except (OSError, ValueError) as e:
        return None, str(e)[:200]
    return doc, None


def _judged(of: Storage, doc: Any, why: str | None) -> str | None:
    if why == "":
        return "its mark is not there"
    if why is not None:
        return why if why == NO_ANSWER else f"its mark can't be read: {why}"
    if not isinstance(doc, dict) or doc.get("platform") != of.platform \
            or doc.get("storage") != of.id:
        return "another storage's mark is in its place"
    return None


def find(path: str, platform: str) -> Storage | None:
    """The storage of `platform` whose mark lies above the file at `path`, the
    nearest one; None where no mark does. Raises TimeoutError where one on the
    way does not answer within MARK_SECONDS. Looked for from the top down: a
    storage that does not answer hangs at its own root, where one read is out
    for all its files."""
    deadline = time.monotonic() + MARK_SECONDS
    found = None
    for top in reversed(Path(os.path.normpath(path)).parents):
        asked, own = _asked(str(top))
        if (not own and time.monotonic() - asked.began >= MARK_SECONDS) \
                or not asked.done.wait(max(0.0, deadline - time.monotonic())):
            raise TimeoutError(f"{NO_ANSWER}: {top}")
        doc = asked.doc
        if asked.why is None and isinstance(doc, dict) and doc.get("platform") == platform \
                and isinstance(doc.get("storage"), str):
            found = Storage(doc["storage"], str(doc.get("name") or doc["storage"]), platform,
                            str(top))
    return found


def mark_fault(of: Storage) -> str | None:
    """None where the storage's own mark is there; else why not. Waits as
    long as the storage does: for a pass's own process, which can be ended."""
    return _judged(of, *_read(of.root))


class _Look:
    """One read of the mark at the top of `root`, on a thread of its own, for as
    long as it takes."""

    def __init__(self, root: str, of: Storage | None = None) -> None:
        self.began = time.monotonic()
        self.done = threading.Event()
        self.doc: Any = None
        self.why: str | None = None
        threading.Thread(target=self._ask, args=(root, of), daemon=True,
                         name="analyzer-mark").start()

    def _ask(self, root: str, of: Storage | None) -> None:
        self.doc, self.why = _read(root)
        if of is not None and _judged(of, self.doc, self.why) is None:
            _right[of] = time.monotonic()        # late or not: it is there
        self.done.set()


_looks: dict[str, _Look] = {}
_looks_lock = threading.Lock()
# When a storage's mark last answered that it is there.
_right: dict[Storage, float] = {}


def answered(of: Storage) -> float:
    """When the storage's own mark was last read, however long that read took;
    0.0 where none was."""
    return _right.get(of, 0.0)


def _asked(root: str, of: Storage | None = None) -> tuple[_Look, bool]:
    """The read of the mark at `root` to wait for, and whether it begins now:
    while one is out, no other is begun."""
    with _looks_lock:
        look = _looks.get(root)
        if look is not None and not look.done.is_set():
            return look, False
        look = _looks[root] = _Look(root, of)
        return look, True


def fault(of: Storage) -> str | None:
    """mark_fault with a limit, MARK_SECONDS, by a read begun after this
    call: for whoever must go on. While a read of a storage's mark is out, no
    other is begun: one that is over its limit is answered at once."""
    deadline = time.monotonic() + MARK_SECONDS
    while True:
        asked, own = _asked(of.root, of)
        if not own and time.monotonic() - asked.began >= MARK_SECONDS:
            return NO_ANSWER
        if not asked.done.wait(max(0.0, deadline - time.monotonic())):
            return NO_ANSWER
        if own:
            return _judged(of, asked.doc, asked.why)
        if time.monotonic() >= deadline:
            return NO_ANSWER


def wait_there() -> bool:
    """In a pass's own process: wait while its storage, or one beside it, is not
    there, and say whether one was away. Whoever watches the pass ends it when
    that is too long (apart.GRACE_SECONDS)."""
    away = False
    while current is not None and any(mark_fault(of) is not None for of in (current, *beside)):
        away = True
        time.sleep(1)
    return away
