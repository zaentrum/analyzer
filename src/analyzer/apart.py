"""A pass over a title on a storage of several, in a process of its own.

A thread that waits for a share whose server is off can't be ended, and it
would hold the consumer for as long as the server stays off. A process can be
ended. So the pass of a title on such a storage (worker._process_item) is made
in one, in a group of its own with the tools it starts, and the loop that
started it watches the storage's mark:

  * the mark not there, or not answering, for GRACE_SECONDS: the group is
    killed, and the title's steps wait for the storage. A tool that is merely
    slow says nothing of the storage: only the mark does.
  * a process that does not end stays on the books (lingering): no title of
    its storage is begun while it does.

The pass's calls to the catalog are made by the loop's own client, asked over
the pipe. What the pass says of a step, or writes, is said only while the mark
is there: an empty mount answers at once, with nothing where the title was."""

from __future__ import annotations

import multiprocessing
import os
import shutil
import signal
import tempfile
import threading
import time
from contextlib import suppress
from typing import Any

import httpx
import structlog

from . import media, storage
from .katalog import NoToken, NotRecorded, ServerError, Unavailable

log = structlog.get_logger(__name__)

# How a pass's process starts: from a server with no threads of its own.
START_METHOD = "forkserver"
# How long a storage that goes away under a pass is waited for.
GRACE_SECONDS = 120.0
# How often its mark is read while a pass runs.
PROBE_SECONDS = 5.0
# How long a killed process is given to end.
KILL_SECONDS = 10.0
# The catalog calls that only read: made whatever the mark says.
READS = frozenset({"get_steps", "get_chapters", "siblings"})


class Away(Exception):
    """The title waits for its storage: its steps are to say so, no failure."""


class _WasAway(BaseException):
    """The storage was not there while the pass ran: what it made of the title
    is nothing. Not an Exception: no detector's handler takes it for its own."""


# ---------------------------------------------------------------- the process

def _packed(error: Exception) -> tuple:
    """An error as the pipe carries it, to be raised again on the other side."""
    kind = type(error).__name__
    if isinstance(error, media.NotReady):
        return ("not-ready", kind, error.root, error.reason)
    if isinstance(error, media.ReadFailed):
        return ("read-failed", kind, error.path, error.said)
    if isinstance(error, Unavailable):
        return ("unavailable", kind, error.reason)
    if isinstance(error, httpx.HTTPStatusError):
        return ("refused", str(error), error.response.status_code)
    if isinstance(error, FileNotFoundError):
        return ("missing", str(error))
    return ("error", str(error)[:500])


def _raised(packed: tuple) -> Exception:
    """The error of _packed."""
    from . import worker

    kind = packed[0]
    if kind == "not-ready":
        types = {"_NoPictureYet": worker._NoPictureYet}
        return types.get(packed[1], media.NotReady)(packed[2], packed[3])
    if kind == "read-failed":
        types = {"_PictureReadFailed": worker._PictureReadFailed,
                 "Interrupted": media.Interrupted}
        return types.get(packed[1], media.ReadFailed)(packed[2], packed[3])
    if kind == "unavailable":
        types = {t.__name__: t for t in (ServerError, NoToken, NotRecorded)}
        return types.get(packed[1], Unavailable)(packed[2])
    if kind == "refused":
        request = httpx.Request("GET", "http://catalog")
        return httpx.HTTPStatusError(packed[1], request=request,
                                     response=httpx.Response(packed[2], request=request))
    if kind == "missing":
        return FileNotFoundError(packed[1])
    return RuntimeError(packed[1])


class _Catalog:
    """The catalog client of a pass's process: every call is made by the
    loop's own client."""

    def __init__(self, pipe: Any) -> None:
        self._pipe, self._lock = pipe, threading.Lock()  # the heartbeat calls too

    def __getattr__(self, name: str) -> Any:
        def call(*args: Any, **kwargs: Any) -> Any:
            heartbeat = name == "upsert_step" and args[2:3] == ("in_progress",)
            if name not in READS and not heartbeat and storage.wait_there():
                raise _WasAway
            with self._lock:
                self._pipe.send(("call", name, args, kwargs))
                said, value = self._pipe.recv()
            if said == "raised":
                raise _raised(value)
            return value

        return call


def _run_here(pipe: Any, item: Any, how: dict[str, Any]) -> tuple:
    """The pass, and what became of it, as the loop is told."""
    from . import worker

    try:
        result = worker._process_item(item, _Catalog(pipe), **how)
        if storage.wait_there():
            return ("was-away",)
        steps = result.steps
        return ("ran", result.segments, result.chapters,
                (steps.held, steps.known) if steps is not None else None)
    except _WasAway:
        return ("was-away",)
    except Exception as e:
        if storage.wait_there():
            return ("was-away",)
        return ("raised", _packed(e))


def _child(pipe: Any, of: storage.Storage, item: Any, how: dict[str, Any], tmp: str) -> None:
    os.setsid()                     # its tools end with it
    for number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(number, signal.SIG_DFL)
    os.environ["TMPDIR"] = tempfile.tempdir = tmp
    storage.current = of
    if START_METHOD != "fork":
        from .main import _configure_logging

        _configure_logging()
    pipe.send(("end", _run_here(pipe, item, how)))


# ---------------------------------------------------------------- its watcher

def _group_left(pid: int) -> bool:
    """Whether a process of the group `pid` led is still there. Orphans of it
    that are this process's to reap (the analyzer as a container's first) are
    reaped."""
    with suppress(ChildProcessError):
        while os.waitpid(-pid, os.WNOHANG)[0]:
            pass
    try:
        os.killpg(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:       # macOS: only what has ended is left
        return False
    return True


class _Run:
    """One pass's process."""

    def __init__(self, of: storage.Storage, item: Any, how: dict[str, Any]) -> None:
        self.of, self.id = of, item.id
        self._tmp = tempfile.mkdtemp(prefix="analyzer-run-")
        context = multiprocessing.get_context(START_METHOD)
        self.pipe, theirs = context.Pipe()
        self._process = context.Process(target=_child, args=(theirs, of, item, how, self._tmp),
                                        daemon=True)
        self._process.start()
        theirs.close()

    def left(self) -> bool:
        """Whether something of the pass is still there; what was not is
        cleared away."""
        if self._process.is_alive() or _group_left(self._process.pid or 0):
            return True
        shutil.rmtree(self._tmp, ignore_errors=True)      # this machine's, no storage
        return False

    def end(self) -> None:
        """Kill what is there of the pass. What does not end is kept on the
        books of its storage."""
        if pid := self._process.pid:
            with suppress(ProcessLookupError, PermissionError):
                os.killpg(pid, signal.SIGKILL)
        if self._process.is_alive():      # it may not lead its group yet
            self._process.kill()
        deadline = time.monotonic() + KILL_SECONDS
        self._process.join(KILL_SECONDS)
        while self.left():
            if time.monotonic() >= deadline:
                with _lingering_lock:
                    _lingering.setdefault(self.of.id, []).append(self)
                log.error("storage.run_left", storage=self.of.name, item_id=self.id)
                return
            time.sleep(0.05)


_lingering: dict[str, list[_Run]] = {}
_lingering_lock = threading.Lock()


def lingering(of: storage.Storage) -> bool:
    """Whether a pass that was killed on the storage is still there."""
    with _lingering_lock:
        left = [run for run in _lingering.get(of.id, []) if run.left()]
        _lingering[of.id] = left
        return bool(left)


def before(of: storage.Storage) -> str | None:
    """Why no pass over a title of the storage is begun now; None where one
    may."""
    if lingering(of):
        return "a pass that was ended is still there"
    return storage.fault(of)


def _asked(client: Any, name: str, args: tuple, kwargs: dict[str, Any]) -> tuple:
    try:
        return ("returned", getattr(client, name)(*args, **kwargs))
    except Exception as e:
        return ("raised", _packed(e))


def _watched(run: _Run, client: Any) -> tuple:
    """The pass's last word, its catalog calls made meanwhile, and its storage
    watched: Away where that is gone too long."""
    gone: float | None = None
    looked = 0.0
    while True:
        if time.monotonic() - looked >= PROBE_SECONDS:
            looked = time.monotonic()
            why = storage.fault(run.of)
            if why is None:
                gone = None
            elif gone is None:
                gone = looked
                log.warning("storage.not_there", storage=run.of.name, why=why)
        if gone is not None and time.monotonic() - gone >= GRACE_SECONDS:
            log.error("storage.run_ended", storage=run.of.name, item_id=run.id)
            raise Away
        if run.pipe.poll(min(PROBE_SECONDS, 1.0)):
            said = run.pipe.recv()
            if said[0] == "end":
                return said[1]
            run.pipe.send(_asked(client, *said[1:]))


def process(of: storage.Storage, item: Any, client: Any, *, retry: bool = False,
            patient: bool = True, again: bool = False) -> Any:
    """worker._process_item of a title on the storage `of`, in a process of
    its own: the same result and the same errors. Raises Away where the title
    waits for its storage."""
    from . import worker

    if (why := before(of)) is not None:
        log.warning("storage.away", storage=of.name, why=why, item_id=item.id)
        raise Away
    run = _Run(of, item, {"retry": retry, "patient": patient, "again": again})
    try:
        outcome = _watched(run, client)
    except (EOFError, ConnectionError):
        # Ended from outside (memory, say): no word on the title.
        raise Unavailable("the pass's process ended without a word") from None
    finally:
        run.end()
    if outcome[0] == "was-away":
        # There again: the message comes again, and the pass with it.
        raise Unavailable("the storage was away")
    if outcome[0] == "raised":
        raise _raised(outcome[1])
    _, segments, chapters, held = outcome
    steps = worker.PassSteps(client, item.id)
    if held is not None:
        steps.held, steps.known = held
    return worker.AnalyzeResult(segments=segments, chapters=chapters,
                                steps=steps if held is not None else None)
