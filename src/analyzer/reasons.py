"""Why a pass of a step ended, as the code a report names in `reasonCode`
(the catalog's table of reasons). The code is set where the thing happens:
an argument of the report, or an attribute of what is raised or returned
there. No code is read out of a text; what has none is OTHER."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

COMPLETE = "complete"
NOTHING_FOUND = "nothing-found"
NO_MATCH = "no-match"
NO_SIBLINGS = "no-siblings"
SWITCHED_OFF = "switched-off"
FILE_MISSING = "file-missing"
FILE_UNREADABLE = "file-unreadable"
DISC_IMAGE = "disc-image"
TIMED_OUT = "timed-out"
LOOKUP_FAILED = "lookup-failed"
OTHER = "other"

# The codes a report may name, by the status that ends the pass. A status that
# is none of these (in_progress, pending) ends nothing and names no code.
BY_STATUS: dict[str, frozenset[str]] = {
    "done": frozenset({COMPLETE}),
    "skipped": frozenset({NOTHING_FOUND, NO_MATCH, NO_SIBLINGS, SWITCHED_OFF, OTHER}),
    "failed": frozenset({FILE_MISSING, FILE_UNREADABLE, DISC_IMAGE, TIMED_OUT, LOOKUP_FAILED,
                         OTHER}),
}

# A disc image, by its file's extension, as the catalog tells one.
DISC_IMAGE_SUFFIXES = frozenset({".iso", ".img"})


def check(status: str, code: str | None) -> None:
    """TypeError where a report of `status` can't name `code`: a status that
    ends a pass without one of its codes, any other with one."""
    allowed = BY_STATUS.get(status)
    if allowed is None:
        if code is not None:
            raise TypeError(f"a {status} report ends nothing: it names no reason code")
    elif code not in allowed:
        raise TypeError(f"a {status} report needs a reason code of its own, not {code!r}")


def code_of(error: object) -> str:
    """The code of what ended a pass: the one it carries, else that of a tool
    that ran out of its time or of a file that is not there; OTHER for
    none."""
    code = getattr(error, "reason_code", None)
    if code is not None:
        return code
    if isinstance(error, subprocess.TimeoutExpired):
        return TIMED_OUT
    if isinstance(error, FileNotFoundError):
        return FILE_MISSING
    return OTHER


def unread(path: str | os.PathLike[str]) -> str:
    """The code of a file that could not be read."""
    try:
        os.stat(path)
    except (FileNotFoundError, NotADirectoryError):
        return FILE_MISSING
    except OSError:
        pass
    if Path(path).suffix.lower() in DISC_IMAGE_SUFFIXES:
        return DISC_IMAGE
    return FILE_UNREADABLE


def of_run(error: BaseException, path: str) -> str:
    """The code of a pass over the file at `path` that `error` ended. One
    whose code says a file could not be read is looked at: gone, or a disc
    image (`error.path` where it was another file, a sibling's)."""
    code = code_of(error)
    if code == FILE_UNREADABLE:
        return unread(getattr(error, "path", path))
    return code
