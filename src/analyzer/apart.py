"""A pass over a title on a storage of several, in a process of its own.

A thread that waits for a share whose server is off can't be ended, and it
would hold the consumer for as long as the server stays off. A process can be
ended. So the pass of a title on such a storage (worker._process_item) is made
in one, in a group of its own with the tools it starts, and the loop that
started it watches the mark of the title's storage, and of the storages of the
sibling episodes it is compared with:

  * a mark that answers that its storage is not there: nothing more the pass
    says is taken, and the title's steps wait for the storage, also where it is
    back by then. The catalog sends the title again.
  * a mark that does not answer: waited for. A slow storage is not away: every
    right answer counts, however late it comes. None for GRACE_SECONDS, and the
    group is killed and the title waits. A tool that is merely slow says
    nothing of the storage: only the mark does.
  * a process that does not end stays on the books (lingering): no title of
    its storage is begun while it does.

The pass's calls to the catalog are made by the loop's own client, asked over
the pipe. What the pass says of a step, or writes, is said only while the marks
are there: an empty mount answers at once, with nothing where the title was."""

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

from . import media, mounts, reasons, storage
from .katalog import NoToken, NotRecorded, ServerError, Unavailable

log = structlog.get_logger(__name__)

# How a pass's process starts: from a server with no threads of its own.
START_METHOD = "forkserver"
# How long a storage that does not answer under a pass is waited for, from its
# mark's last right answer.
GRACE_SECONDS = 120.0
# How often the marks are read while a pass runs.
PROBE_SECONDS = 5.0
# How long a killed process is given to end.
KILL_SECONDS = 10.0
# The catalog calls that only read: made whatever the marks say.
READS = frozenset({"get_steps", "get_chapters", "siblings"})


class Away(Exception):
    """The title waits for its storage: its steps are to say so, no failure."""


class _WasAway(BaseException):
    """A storage was not there while the pass ran: what it made of the title
    is nothing. Not an Exception: no detector's handler takes it for its own."""


# ---------------------------------------------------------------- the process

def _packed(error: Exception) -> tuple:
    """An error as the pipe carries it, to be raised again on the other side."""
    kind = type(error).__name__
    from . import worker

    if isinstance(error, worker.NameRefused):
        return ("name", error.answer, error.volume)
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
    if isinstance(error, storage.NoResult):
        return ("no-result", str(error)[:500], reasons.code_of(error))
    return ("error", str(error)[:500], reasons.code_of(error))


def _raised(packed: tuple) -> Exception:
    """The error of _packed."""
    from . import worker

    kind = packed[0]
    if kind == "name":
        return worker.NameRefused(packed[1], packed[2])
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
    if kind == "no-result":
        return storage.NoResult(packed[1], packed[2])
    error = RuntimeError(packed[1])
    error.reason_code = packed[2]  # type: ignore[attr-defined]
    return error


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
            if said == "away":                # the loop saw a storage gone
                raise _WasAway
            if said == "raised":
                raise _raised(value)
            if name == "siblings":            # theirs are waited for too
                storage.beside = tuple({s.on for s in value if s.on is not None})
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
    mounts.speaking(item.named)     # its logs write names where the record had them
    pipe.send(("end", _run_here(pipe, item, how)))


# ---------------------------------------------------------------- its watcher

class _Watch:
    """The marks of a pass's storages: the title's own, and its siblings'."""

    def __init__(self, of: storage.Storage) -> None:
        self.of = of
        self.wrong = False    # a mark answered that its storage is not there
        self.late = False     # a mark did not answer in time
        self._on: dict[storage.Storage, float] = {}  # since when each is watched
        self._not_there: set[storage.Storage] = set()
        self._looked = 0.0
        self.add(of)

    def add(self, of: storage.Storage) -> None:
        self._on.setdefault(of, time.monotonic())  # it was there just now

    def look(self) -> None:
        """Read the marks, every PROBE_SECONDS."""
        if time.monotonic() - self._looked < PROBE_SECONDS:
            return
        self._looked = time.monotonic()
        for of in self._on:
            why = storage.fault(of)
            if why is None:
                self._not_there.discard(of)
                continue
            if why == storage.NO_ANSWER:
                self.late = True
            else:
                self.wrong = True
            if of not in self._not_there:
                self._not_there.add(of)
                log.warning("storage.not_there", storage=of.name, why=why)

    def gone(self) -> storage.Storage | None:
        """A storage whose mark has not answered right for GRACE_SECONDS."""
        now = time.monotonic()
        return next((of for of, since in self._on.items()
                     if of in self._not_there
                     and now - max(since, storage.answered(of)) >= GRACE_SECONDS), None)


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


def _placed(watch: _Watch, siblings: list) -> list:
    """The siblings, each on another storage than the title's told which, and
    that one watched from here on; one whose storage is not there now is marked
    away. A file that is there with no mark above it is compared: the first
    storage has folders beside its top."""
    for sibling in siblings:
        # a name that could not be made a path is walked nowhere (worker._openable)
        if sibling.fault is not None or watch.of.holds(sibling.path):
            continue
        try:
            sibling.on = storage.find(sibling.path, watch.of.platform)
        except TimeoutError:
            sibling.away = True
            continue
        if sibling.on is not None:
            watch.add(sibling.on)
        elif not os.path.exists(sibling.path):  # as an empty mount point has it
            sibling.away = True
    return siblings


def _asked(client: Any, watch: _Watch, name: str, args: tuple, kwargs: dict[str, Any]) -> tuple:
    if watch.wrong and name not in READS:
        # nothing more of this pass is taken; a heartbeat is only not passed on
        heartbeat = name == "upsert_step" and args[2:3] == ("in_progress",)
        return ("returned", True) if heartbeat else ("away", None)
    try:
        value = getattr(client, name)(*args, **kwargs)
        return ("returned", _placed(watch, value) if name == "siblings" else value)
    except Exception as e:
        return ("raised", _packed(e))


def _watched(run: _Run, client: Any, watch: _Watch) -> tuple:
    """The pass's last word, its catalog calls made meanwhile, and its storages
    watched: Away where one does not answer for too long."""
    while True:
        watch.look()
        if (gone := watch.gone()) is not None:
            log.error("storage.run_ended", storage=gone.name, item_id=run.id)
            raise Away
        if run.pipe.poll(min(PROBE_SECONDS, 1.0)):
            said = run.pipe.recv()
            if said[0] == "end":
                return said[1]
            run.pipe.send(_asked(client, watch, *said[1:]))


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
    watch = _Watch(of)
    try:
        outcome = _watched(run, client, watch)
    except (EOFError, ConnectionError):
        # Ended from outside (memory, say): no word on the title.
        raise Unavailable("the pass's process ended without a word") from None
    finally:
        run.end()
    if watch.wrong or outcome[0] == "was-away":
        log.warning("storage.away", storage=of.name, item_id=item.id,
                    why="it was not there while the pass ran")
        raise Away
    if outcome[0] == "raised":
        error = _raised(outcome[1])
        if isinstance(error, storage.NoResult) and watch.late:
            log.warning("storage.away", storage=of.name, item_id=item.id, why=str(error)[:200])
            raise Away
        if isinstance(error, media.NotReady):
            media.check(error.root)       # the health answer says the wait
        raise error
    _, segments, chapters, held = outcome
    steps = worker.PassSteps(client, item.id)
    if held is not None:
        steps.held, steps.known = held
    return worker.AnalyzeResult(segments=segments, chapters=chapters,
                                steps=steps if held is not None else None)
