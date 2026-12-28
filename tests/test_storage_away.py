"""A title on a storage of several (library.storage in its record): its pass is
made in a process of its own, and a storage that is missing, empty, another
one's or does not answer is never taken for one that lost its files. With one
storage, nothing of this: the record names none.

The catalog and the detectors' stand-ins are test_redelivery.py's. The catalog
lives in the loop's process, which alone talks to it; the stand-ins are carried
into the pass's process by starting it as a fork (one test starts it as it is
started in the image). A storage that does not answer is a FIFO in the mark's
place: reading it blocks, as reading a share does whose server is off."""

from __future__ import annotations

import errno
import json
import os
import signal
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import suppress
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi import HTTPException
from structlog.testing import capture_logs
from test_redelivery import BASE, ITEM, SIBLING, THEME, Broker, Catalog, Detectors, event, retry

from analyzer import apart, kafka, media, storage, worker
from analyzer.katalog import (
    KatalogClient,
    NoToken,
    NotRecorded,
    ServerError,
    Unavailable,
    Waits,
)
from analyzer.pipelines import blackframe, chapters, chromaprint, length, subtitles

PLATFORM, STORAGE_ID = "6b1f0f9e-platform", "1d9c4a7b-storage"
SECOND_ID = "8e2a5c31-storage"
ANALYZER_STEPS = ["tidb", "chapter", "subtitle", "blackframe", "silence"]
AWAY = "waits_for=storage-away"
SUBTITLES = subtitles.detect          # before a test puts its stand-in there


@pytest.fixture(autouse=True)
def quick(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """The limits of a few seconds, and nothing of one test left to the next."""
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.delenv("MEDIA_ROOTS", raising=False)
    monkeypatch.setattr(apart, "START_METHOD", "fork")
    monkeypatch.setattr(apart, "PROBE_SECONDS", 0.1)
    monkeypatch.setattr(apart, "GRACE_SECONDS", 1.5)
    monkeypatch.setattr(storage, "MARK_SECONDS", 0.5)
    monkeypatch.setattr(worker, "CATALOG_PAUSE_SECONDS", 0.05)
    monkeypatch.setattr(storage, "_looks", {})
    monkeypatch.setattr(storage, "_right", {})
    monkeypatch.setattr(storage, "beside", ())
    monkeypatch.setattr(apart, "_lingering", {})
    monkeypatch.setattr(media, "_looks", {})
    monkeypatch.setattr(media, "_waiting", {})
    yield


def mark(root: Path, storage_id: str = STORAGE_ID, platform: str = PLATFORM) -> None:
    path = root / storage.MARK
    path.unlink(missing_ok=True)
    path.write_text(json.dumps({"platform": platform, "storage": storage_id, "name": "media"}))


def hang(root: Path) -> Path:
    path = root / storage.MARK
    path.unlink(missing_ok=True)
    os.mkfifo(path)
    return path


def release(fifo: Path) -> None:
    with suppress(OSError):
        os.close(os.open(fifo, os.O_WRONLY | os.O_NONBLOCK))


def of_(root: Path, storage_id: str = STORAGE_ID) -> storage.Storage:
    return storage.Storage(storage_id, "media", PLATFORM, str(root))


def server_off(monkeypatch: pytest.MonkeyPatch, flag: Path) -> None:
    """While `flag` is there a read of a mark does not return, as on a share
    whose server is off; then it answers what is there."""
    real = storage._read

    def read(root: str):
        while flag.exists():
            time.sleep(0.02)
        return real(root)

    monkeypatch.setattr(storage, "_read", read)


class Share(Catalog):
    """An episode on a storage of several, and its sibling."""

    def __init__(self, tmp_path: Path, steps: dict | None = None, *, several: bool = True,
                 siblings: bool = False) -> None:
        self.root = tmp_path / "katalog"
        clip = self.root / "media" / "clip.mkv"
        clip.parent.mkdir(parents=True)
        clip.write_bytes(b"\x1a\x45\xdf\xa3")
        super().__init__(clip, steps or {}, siblings=siblings)
        self.storage = None
        if several:
            self.storage = {"id": STORAGE_ID, "name": "media", "platform": PLATFORM,
                            "root": str(self.root)}
            mark(self.root)
        self.record: httpx.Response | None = None
        self.sibling_paths: list[str] = []   # where the siblings lie, when said
        self.says: dict[str, str] = {}       # the details of the steps that wait

    def detail(self, item_id: str) -> dict:
        record = super().detail(item_id)
        if self.storage is not None:
            record["library"] = {"storage": self.storage}
        return record

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if self.record is not None and request.method == "GET" \
                and path == f"/api/analyze/items/{ITEM}":
            return self.record
        if self.sibling_paths and path.endswith("/siblings"):
            # a sibling's record names no storage, as the catalog's does not
            items = [{"id": f"{SIBLING}-{n}", "type": "episode", "path": path}
                     for n, path in enumerate(self.sibling_paths)]
            return httpx.Response(200, json={"itemId": ITEM, "items": items})
        if request.method == "PUT" and "/steps/" in path:
            body = json.loads(request.content)
            if body["status"] == "pending" and str(body.get("details")).startswith("waits_for="):
                return self._waits(path, body)
        return super().__call__(request)

    def _waits(self, path: str, body: dict) -> httpx.Response:
        """A report that a step waits, as the catalog takes it: a row is made
        where there is none, one that is finished or failed stays as it is."""
        self.writes.append(("PUT", path, body))
        step = path.rsplit("/", 1)[1]
        if self.steps.get(step, "pending") in ("pending", "in_progress"):
            self.steps[step], self.says[step] = "pending", body["details"]
        return httpx.Response(200, json={})

    def reported(self) -> list[tuple[str, str, str | None]]:
        """Every step write that is no heartbeat, as (step, status, details)."""
        return [(path.rsplit("/", 1)[1], body["status"], body.get("details"))
                for _, path, body in self.writes
                if "/steps/" in path and body["status"] != "in_progress"]


class Seen(Detectors):
    """test_redelivery's detectors, who ran them noted where the test sees it,
    and what happens inside one (blackframe)."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, share: Share) -> None:
        super().__init__(monkeypatch)
        self.log = share.root.parent / "ran"
        self.during: list = []
        real = blackframe.detect

        def detect(*args: object, **kwargs: object) -> list[dict]:
            with open(self.log, "a") as f:
                f.write(f"{os.getpid()}\n")
            for hook in self.during:
                hook()
            return real(*args, **kwargs)

        monkeypatch.setattr(blackframe, "detect", detect)

    def builders(self) -> list[int]:
        return [int(line) for line in self.log.read_text().split()] if self.log.exists() else []


def run(monkeypatch: pytest.MonkeyPatch, share: Share, events: int = 1,
        trigger: Callable[[], dict] = event) -> Broker:
    stop = threading.Event()
    broker = Broker([trigger() for _ in range(events)], stop)
    broker.rewound = 0
    handed = list(broker.pending)

    def seek(to: object) -> None:
        broker.rewound += 1
        broker.pending.insert(0, handed[to.offset])

    broker.seek = seek
    for message in handed:
        message.topic = lambda: "enriched"
    monkeypatch.setattr(kafka, "build_consumer", lambda *a, **k: broker)
    monkeypatch.setattr(kafka, "build_producer", lambda *a, **k: broker)
    client = KatalogClient(BASE, f"{BASE}/token", "worker", "not-a-secret")
    client._http = httpx.Client(transport=httpx.MockTransport(share))
    worker.run_event_consumer(client, "broker.test:9092", "analyzer-workers", "enriched",
                              "analyzed", "PLAINTEXT", "transcode", 0.0, stop, None)
    return broker


def waited_away(share: Share, broker: Broker, steps: list[str] = ANALYZER_STEPS) -> None:
    """Each unfinished step waits for the storage, none failed, nothing sent on,
    the message done with."""
    waits = [w for w in share.reported() if w[2] == AWAY]
    assert waits == [(step, "pending", AWAY) for step in steps]
    assert not [w for w in share.reported() if w[1] == "failed"]
    assert broker.committed == [0] and broker.produced == []
    assert share.segment_writes() == []


def _ended(pid: int) -> bool:
    for _ in range(100):
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        time.sleep(0.05)
    return False


# ---------------------------------------------------------------- one storage

def test_one_storage_is_as_before_and_several_say_the_same(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    one = Share(tmp_path / "one", several=False)
    seen = Seen(monkeypatch, one)

    def never(*_args: object) -> None:
        raise AssertionError("asked of one storage")

    with monkeypatch.context() as m:             # not one access more
        m.setattr(storage, "_read", never)
        m.setattr(apart, "_Run", never)
        first = run(monkeypatch, one)
    assert seen.builders() == [os.getpid()] and first.committed == [0]

    several = Share(tmp_path / "several")
    seen = Seen(monkeypatch, several)
    second = run(monkeypatch, several)
    assert len(seen.builders()) == 1 and seen.builders() != [os.getpid()]
    assert [w[:2] for w in several.writes] == [w[:2] for w in one.writes]    # the same calls
    assert several.reported() == one.reported()
    assert several.segment_writes() == one.segment_writes()
    assert [t for t, _ in second.produced] == [t for t, _ in first.produced]
    assert second.committed == [0]


def test_a_pass_started_as_in_the_image(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Not as a fork: what a pass's process is started with reaches it."""
    monkeypatch.setattr(apart, "START_METHOD", "forkserver")
    monkeypatch.setattr(apart, "GRACE_SECONDS", 60.0)
    share = Share(tmp_path)
    share.path = share.root / "media" / "not-there.mkv"
    broker = run(monkeypatch, share)
    [body] = [b for m, p, b in share.writes if p.endswith("/fail")]
    assert "not-there.mkv" in body["reason"] and broker.committed == [0]


# ---------------------------------------------------------------- before a pass

@pytest.mark.parametrize("reason", ["storage-away", "no-room"])
def test_a_503_that_says_it_waits_fails_nothing(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reason: str) -> None:
    share = Share(tmp_path)
    share.record = httpx.Response(503, json={"error": "it waits", "reason": reason})
    broker = run(monkeypatch, share)
    assert broker.committed == [0] and broker.rewound == 0
    assert share.writes == [] and broker.produced == []


def test_any_other_503_keeps_the_message(tmp_path: Path) -> None:
    share = Share(tmp_path)
    client = KatalogClient(BASE, f"{BASE}/token", "worker", "not-a-secret")
    client._http = httpx.Client(transport=httpx.MockTransport(share))
    for body in ({"error": "starting"}, {"reason": "starting"}):
        share.record = httpx.Response(503, json=body)
        with pytest.raises(Unavailable):
            client.get_item(ITEM)
    share.record = httpx.Response(503, json={"reason": "no-room"})
    with pytest.raises(Waits):
        client.get_item(ITEM)


@pytest.mark.parametrize("how", ["missing", "empty", "other platform", "other storage", "hangs",
                                 "garbage"])
def test_a_storage_that_is_not_there_gets_no_pass(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str) -> None:
    share = Share(tmp_path)
    seen = Seen(monkeypatch, share)
    if how == "missing":
        (share.root / storage.MARK).unlink()
    elif how == "empty":
        for path in sorted(share.root.rglob("*"), reverse=True):
            path.unlink() if path.is_file() else path.rmdir()
    elif how == "other platform":
        mark(share.root, platform="another")
    elif how == "other storage":
        mark(share.root, storage_id="another")
    elif how == "garbage":
        (share.root / storage.MARK).write_text("{")
    elif how == "hangs":
        fifo = hang(share.root)
    monkeypatch.setattr(apart, "GRACE_SECONDS", 30.0)        # said at once, not after it
    began = time.monotonic()
    broker = run(monkeypatch, share)
    assert time.monotonic() - began < 10
    waited_away(share, broker)
    assert seen.calls == [] and seen.builders() == []
    if how == "hangs":
        release(fifo)


def test_only_the_unfinished_steps_wait(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path, {"tidb": "done", "chapter": "skipped", "subtitle": "failed",
                             "blackframe": "in_progress", "silence": "pending"})
    (share.root / storage.MARK).unlink()
    broker = run(monkeypatch, share)
    waited_away(share, broker, ["blackframe", "silence"])


def test_the_next_title_is_taken(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    (share.root / storage.MARK).unlink()
    reads = threading.active_count()
    broker = run(monkeypatch, share, events=3)
    assert broker.committed == [0, 1, 2] and broker.rewound == 0
    assert threading.active_count() <= reads + 1


def test_one_read_of_a_mark_is_out_at_a_time(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    fifo = hang(share.root)
    reads = threading.active_count()
    for _ in range(3):
        run(monkeypatch, share)
    assert threading.active_count() <= reads + 1
    release(fifo)


# ---------------------------------------------------------------- under a pass

@pytest.mark.parametrize("how", ["missing", "hangs"])
def test_a_storage_that_goes_under_a_pass_ends_it(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str) -> None:
    share = Share(tmp_path)
    seen = Seen(monkeypatch, share)

    def goes() -> None:
        tool = subprocess.Popen(["sleep", "60"])
        (tmp_path / "tool").write_text(str(tool.pid))
        if how == "missing":
            (share.root / storage.MARK).unlink()
        else:
            hang(share.root)
        time.sleep(30)          # a call that does not return: longer than any wait here

    seen.during.append(goes)
    began = time.monotonic()
    broker = run(monkeypatch, share)
    assert apart.GRACE_SECONDS <= time.monotonic() - began < 30
    # What the pass had said done or skipped stays; the rest waits.
    waits = [step for step, _, details in share.reported() if details == AWAY]
    assert waits and "blackframe" in waits and "silence" in waits
    assert not [w for w in share.reported() if w[1] == "failed"]
    assert broker.committed == [0] and broker.produced == []
    [pid] = seen.builders()
    assert _ended(pid) and _ended(int((tmp_path / "tool").read_text()))
    assert apart._lingering.get(STORAGE_ID, []) == []
    if how == "hangs":
        release(share.root / storage.MARK)


def test_a_mark_that_answers_again_in_time_is_waited_for(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    seen = Seen(monkeypatch, share)
    off = tmp_path / "server-off"
    server_off(monkeypatch, off)

    def goes_quiet() -> None:
        off.touch()
        threading.Timer(1.0, off.unlink).start()
        time.sleep(1.2)

    seen.during.append(goes_quiet)
    with capture_logs() as logs:
        broker = run(monkeypatch, share)
    assert any(e["event"] == "storage.not_there" for e in logs)
    assert broker.committed == [0] and len(broker.produced) == 1 and len(seen.builders()) == 1
    assert not [w for w in share.reported() if w[2] == AWAY]


def test_a_storage_that_answers_every_read_late_is_not_away(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Each read over its limit, for longer than the grace, and each right."""
    slow = tmp_path / "slow"
    real = storage._read

    def read(root: str):
        if slow.exists():
            time.sleep(storage.MARK_SECONDS * 1.4)
        return real(root)

    monkeypatch.setattr(storage, "_read", read)
    share = Share(tmp_path)

    def works() -> None:
        slow.touch()
        time.sleep(apart.GRACE_SECONDS * 3)

    Seen(monkeypatch, share).during.append(works)
    broker = run(monkeypatch, share)
    assert len(broker.produced) == 1 and not [w for w in share.reported() if w[2] == AWAY]


def test_a_mark_once_gone_under_a_pass_makes_nothing_of_it(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Back again before the pass says another word: it is not taken."""
    share = Share(tmp_path)
    seen = Seen(monkeypatch, share)

    def blinks() -> None:
        kept = share.root / "kept-mark"
        os.rename(share.root / storage.MARK, kept)
        time.sleep(0.5)
        os.rename(kept, share.root / storage.MARK)

    seen.during.append(blinks)
    with capture_logs() as logs:
        broker = run(monkeypatch, share)
    waits = [step for step, _, details in share.reported() if details == AWAY]
    assert "blackframe" in waits and "silence" in waits
    assert not [w for w in share.reported() if w[0] == "silence" and w[1] == "skipped"]
    assert not [w for w in share.reported() if w[1] == "failed"]
    assert share.segment_writes() == []
    assert broker.committed == [0] and broker.produced == [] and broker.rewound == 0
    events = [e["event"] for e in logs]
    assert "storage.away" in events and "consumer.catalog_unavailable" not in events


@pytest.mark.parametrize("fails", [False, True])
def test_what_a_pass_made_is_not_said_if_the_storage_was_away_at_its_end(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fails: bool) -> None:
    """The pass looks itself, whether the loop saw the storage go or not."""
    monkeypatch.setattr(apart, "PROBE_SECONDS", 60.0)        # the loop looks once
    share = Share(tmp_path)
    Seen(monkeypatch, share)
    real = worker.fuser.merge

    def merge(*args: object, **kwargs: object) -> list[dict]:
        kept = share.root / "kept-mark"
        os.rename(share.root / storage.MARK, kept)
        threading.Timer(0.6, os.rename, (kept, share.root / storage.MARK)).start()
        if fails:
            raise RuntimeError("nothing to fuse")
        return real(*args, **kwargs)

    monkeypatch.setattr(worker.fuser, "merge", merge)
    broker = run(monkeypatch, share)
    assert share.segment_writes() == [] and broker.produced == []
    assert not [w for w in share.writes if w[1].endswith("/fail")]
    assert any(details == AWAY for _, _, details in share.reported())


def test_a_blink_only_the_loop_saw_makes_nothing_of_the_pass(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Gone and back after the pass's last write: its end finds the mark there."""
    share = Share(tmp_path)
    Seen(monkeypatch, share)
    real = worker.fuser.merge

    def merge(*args: object, **kwargs: object) -> list[dict]:
        kept = share.root / "kept-mark"
        os.rename(share.root / storage.MARK, kept)
        time.sleep(0.5)
        os.rename(kept, share.root / storage.MARK)
        return real(*args, **kwargs)

    monkeypatch.setattr(worker.fuser, "merge", merge)
    broker = run(monkeypatch, share)
    assert share.segment_writes() == [] and broker.produced == []
    assert broker.committed == [0] and share.says["blackframe"] != "done"


def test_a_tool_that_is_slow_is_no_storage_that_is_away(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    Seen(monkeypatch, share).during.append(lambda: time.sleep(apart.GRACE_SECONDS * 2))
    broker = run(monkeypatch, share)
    assert len(broker.produced) == 1 and not [w for w in share.reported() if w[2] == AWAY]


@pytest.mark.parametrize("gone", [False, True])
def test_a_detector_that_fails_with_the_storage_gone_fails_no_step(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, gone: bool) -> None:
    """An empty mount answers at once: an error, not a hang."""
    share = Share(tmp_path)
    seen = Seen(monkeypatch, share)

    def fails() -> None:
        if gone:
            (share.root / storage.MARK).unlink()
        raise RuntimeError("ffmpeg exited 1: No such file or directory")

    seen.during.append(fails)
    run(monkeypatch, share)
    failed = [step for step, status, _ in share.reported() if status == "failed"]
    assert failed == ([] if gone else ["blackframe"])


def test_a_header_read_stays_in_the_pass_s_group(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A read with a session of its own would outlive the pass that is ended."""
    asked: list[bool] = []

    def popen(*_args: object, **kwargs: object) -> None:
        asked.append(kwargs["start_new_session"])
        raise OSError("not run")

    clip = tmp_path / "clip.mkv"
    clip.write_bytes(b"x")
    monkeypatch.setattr(chapters, "probe_version", lambda: None)
    monkeypatch.setattr(chapters.subprocess, "Popen", popen)
    chapters.read(str(clip))                                  # one storage: its own
    monkeypatch.setattr(storage, "current",
                        storage.Storage(STORAGE_ID, "media", PLATFORM, str(tmp_path)))
    chapters.read(str(clip))
    assert asked == [True, False]


def test_nothing_found_while_the_storage_was_gone_is_no_answer(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    seen = Seen(monkeypatch, share)
    seen.found["subtitle"] = []
    real = subtitles.detect

    def no_files(*args: object) -> list[dict]:
        (share.root / storage.MARK).unlink()
        return real(*args)

    monkeypatch.setattr(subtitles, "detect", no_files)
    run(monkeypatch, share)
    assert [s for s, status, _ in share.reported() if status == "skipped"] == []


def test_a_pass_the_storage_left_waits_though_it_is_back(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The catalog sends the title again: the message is done with."""
    share = Share(tmp_path)
    seen = Seen(monkeypatch, share)

    def fails() -> None:
        kept = share.root / "kept-mark"
        os.rename(share.root / storage.MARK, kept)
        threading.Timer(0.6, os.rename, (kept, share.root / storage.MARK)).start()
        raise RuntimeError("ffmpeg exited 1")

    seen.during.append(fails)
    broker = run(monkeypatch, share)
    assert broker.committed == [0] and broker.rewound == 0 and broker.produced == []
    assert len(seen.builders()) == 1
    assert not [w for w in share.reported() if w[1] == "failed"]
    assert share.says["blackframe"] == AWAY


def test_a_pass_whose_process_ends_by_itself_is_made_again(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    seen = Seen(monkeypatch, share)

    def dies_once() -> None:
        flag = tmp_path / "died"
        if not flag.exists():
            flag.touch()
            os.kill(os.getpid(), signal.SIGKILL)

    seen.during.append(dies_once)
    broker = run(monkeypatch, share)
    assert broker.rewound == 1 and len(seen.builders()) == 2 and len(broker.produced) == 1


def test_a_pass_that_does_not_end_stays_on_the_books(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    seen = Seen(monkeypatch, share)

    def goes() -> None:
        (share.root / storage.MARK).unlink()
        time.sleep(30)

    real = apart._group_left
    monkeypatch.setattr(apart, "KILL_SECONDS", 0.2)
    monkeypatch.setattr(apart, "_group_left", lambda _pid: True)
    seen.during.append(goes)
    run(monkeypatch, share)
    assert len(apart._lingering[STORAGE_ID]) == 1
    mark(share.root)                             # back, with the pass still there
    seen.during.clear()
    broker = run(monkeypatch, share)
    assert broker.produced == [] and len(seen.builders()) == 1
    monkeypatch.setattr(apart, "_group_left", real)
    share.steps.clear()
    broker = run(monkeypatch, share)
    assert len(broker.produced) == 1


# ---------------------------------------------------------------- a series on two

def second(tmp_path: Path, *, there: bool = True) -> tuple[Path, str]:
    """Another storage of the platform, mounted or not, and an episode on it."""
    root = tmp_path / "volumes" / "second"
    sibling = root / "series" / "sibling.mkv"
    sibling.parent.mkdir(parents=True)          # an empty mount point, when not
    if there:
        mark(root, SECOND_ID)
        sibling.write_bytes(b"x")
    return root, str(sibling)


def own(share: Share, name: str) -> str:
    """An episode beside the title, on its storage."""
    path = share.root / "media" / name
    path.write_bytes(b"x")
    return str(path)


def compared(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Callable[[], list[str]]:
    """What chromaprint was given to compare with; it finds an intro."""
    given = tmp_path / "compared"

    def detect(_path: str, _length: int, siblings: list[str]) -> list[dict]:
        given.write_text(json.dumps(siblings))
        return [dict(THEME)]

    monkeypatch.setattr(chromaprint, "detect", detect)
    return lambda: json.loads(given.read_text()) if given.exists() else []


def chromaprint_said(share: Share) -> list[tuple[str, str | None]]:
    return [(body["status"], body.get("error")) for _, path, body in share.writes
            if path.endswith("/steps/chromaprint") and body["status"] != "in_progress"]


def intro_sources(share: Share) -> list[str]:
    [segments] = share.segment_writes()
    return [s["source"] for s in segments]


@pytest.mark.parametrize("new", [False, True])
@pytest.mark.parametrize("there", [False, True])
def test_a_sibling_on_another_storage_is_compared_where_it_is_there(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, there: bool, new: bool) -> None:
    """One that is not is no sibling less: the step fails, to be tried again,
    and what else the pass found is written."""
    steps = {} if new else dict.fromkeys([*ANALYZER_STEPS, "chromaprint"], "pending")
    share = Share(tmp_path, steps, siblings=True)
    Seen(monkeypatch, share)
    _, sibling = second(tmp_path, there=there)
    share.sibling_paths = [sibling]
    given = compared(monkeypatch, tmp_path)
    broker = run(monkeypatch, share)
    assert len(broker.produced) == 1
    assert ("blackframe", "done") in [w[:2] for w in share.reported()]
    if there:
        assert given() == [sibling]
        assert chromaprint_said(share) == [("done", None)]
    else:
        assert given() == []
        [(status, error)] = chromaprint_said(share)
        assert status == "failed" and "on a storage that is not there" in error
        assert "blackframe" in intro_sources(share)


def test_the_siblings_that_are_there_are_compared(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path, siblings=True)
    Seen(monkeypatch, share)
    _, away = second(tmp_path, there=False)
    share.sibling_paths = [own(share, "e1.mkv"), away, own(share, "e3.mkv")]
    given = compared(monkeypatch, tmp_path)
    run(monkeypatch, share)
    assert given() == [share.sibling_paths[0], share.sibling_paths[2]]
    assert chromaprint_said(share) == [("done", None)]


@pytest.mark.parametrize("there", [False, True])
def test_an_intro_found_earlier_stays(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, there: bool) -> None:
    """A retry of the black frames: the set is written with the intro the
    comparison finds again, or not at all."""
    steps = {**dict.fromkeys(ANALYZER_STEPS, "done"), "chromaprint": "done",
             "blackframe": "failed", "silence": "skipped", "tidb": "skipped"}
    share = Share(tmp_path, steps, siblings=True)
    Seen(monkeypatch, share)
    _, sibling = second(tmp_path, there=there)
    share.sibling_paths = [sibling]
    compared(monkeypatch, tmp_path)
    run(monkeypatch, share, trigger=retry)
    assert chromaprint_said(share) == []
    if there:
        assert ("blackframe", "done") in [w[:2] for w in share.reported()]
        assert "chromaprint" in intro_sources(share)
    else:
        assert share.segment_writes() == []


@pytest.mark.parametrize("how", ["missing", "hangs"])
def test_a_sibling_s_storage_is_watched_as_the_title_s(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str) -> None:
    share = Share(tmp_path, siblings=True)
    seen = Seen(monkeypatch, share)
    root, sibling = second(tmp_path)
    share.sibling_paths = [sibling]

    def goes() -> None:
        if how == "missing":
            (root / storage.MARK).unlink()
        else:
            hang(root)
        time.sleep(30)

    seen.during.append(goes)
    began = time.monotonic()
    broker = run(monkeypatch, share)
    assert apart.GRACE_SECONDS <= time.monotonic() - began < 30
    assert broker.committed == [0] and broker.produced == []
    assert share.says["blackframe"] == AWAY
    assert not [w for w in share.reported() if w[1] == "failed"]
    if how == "hangs":
        release(root / storage.MARK)


def test_a_pass_waits_for_a_sibling_s_storage_before_it_says_anything(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A blink the loop's own look did not fall into."""
    monkeypatch.setattr(apart, "PROBE_SECONDS", 60.0)
    share = Share(tmp_path, siblings=True)
    seen = Seen(monkeypatch, share)
    root, sibling = second(tmp_path)
    share.sibling_paths = [sibling]

    def blinks() -> None:
        kept = root / "kept-mark"
        os.rename(root / storage.MARK, kept)
        threading.Timer(0.6, os.rename, (kept, root / storage.MARK)).start()

    seen.during.append(blinks)
    broker = run(monkeypatch, share)
    assert broker.produced == [] and share.segment_writes() == []
    assert share.says["silence"] == AWAY


def test_a_file_s_storage_is_told_by_the_mark_above_it(tmp_path: Path) -> None:
    mark(tmp_path, SECOND_ID)
    deep = tmp_path / "series" / "one" / "e1.mkv"
    found = storage.find(str(deep), PLATFORM)
    assert (found.id, found.root) == (SECOND_ID, str(tmp_path))
    assert storage.find(str(deep), "another platform") is None
    (tmp_path / "series").mkdir()
    mark(tmp_path / "series")                          # one storage in another
    assert storage.find(str(deep), PLATFORM).id == STORAGE_ID
    (tmp_path / "other").mkdir()
    fifos = [hang(tmp_path), hang(tmp_path / "other")]     # the whole of it hangs
    reads = sum(t.name == "analyzer-mark" for t in threading.enumerate())
    began = time.monotonic()
    with pytest.raises(TimeoutError):
        storage.find(str(deep), PLATFORM)
    assert storage.MARK_SECONDS <= time.monotonic() - began < 3 * storage.MARK_SECONDS
    began = time.monotonic()          # the one read is out for the whole storage
    with pytest.raises(TimeoutError):
        storage.find(str(tmp_path / "other" / "e2.mkv"), PLATFORM)
    assert time.monotonic() - began < storage.MARK_SECONDS / 2
    assert sum(t.name == "analyzer-mark" for t in threading.enumerate()) == reads + 1
    for fifo in fifos:
        release(fifo)


def test_a_sibling_beside_the_storages_tops_is_compared(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The first storage has folders that no mark lies above."""
    share = Share(tmp_path, siblings=True)
    Seen(monkeypatch, share)
    sibling = tmp_path / "originals" / "sibling.mkv"
    sibling.parent.mkdir()
    sibling.write_bytes(b"x")
    share.sibling_paths = [str(sibling)]
    given = compared(monkeypatch, tmp_path)
    run(monkeypatch, share)
    assert given() == [str(sibling)]
    assert chromaprint_said(share) == [("done", None)]


def test_a_sibling_on_a_storage_that_hangs_is_left_out(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path, siblings=True)
    Seen(monkeypatch, share)
    root, sibling = second(tmp_path)
    share.sibling_paths = [sibling]
    fifo = hang(root)
    given = compared(monkeypatch, tmp_path)
    broker = run(monkeypatch, share)
    assert len(broker.produced) == 1 and given() == []
    [(status, error)] = chromaprint_said(share)
    assert status == "failed" and "on a storage that is not there" in error
    release(fifo)


# ---------------------------------------------------------------- time limits

@pytest.mark.parametrize("hung", [False, True])
def test_a_tool_over_its_time_limit_is_no_empty_result(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, hung: bool) -> None:
    """The subtitle probe: the storage answering, the title fails; its mark
    not answering meanwhile, it waits."""
    share = Share(tmp_path)
    Seen(monkeypatch, share)
    off = tmp_path / "server-off"
    server_off(monkeypatch, off)

    def over_its_limit(cmd: list[str], **_: object) -> None:
        if hung:
            off.touch()
            threading.Timer(1.2, off.unlink).start()
            time.sleep(1.0)
        raise subprocess.TimeoutExpired(cmd, 30)

    monkeypatch.setattr(subtitles, "detect", SUBTITLES)
    monkeypatch.setattr(subtitles, "subprocess", SimpleNamespace(
        run=over_its_limit, TimeoutExpired=subprocess.TimeoutExpired,
        CalledProcessError=subprocess.CalledProcessError))
    broker = run(monkeypatch, share)
    assert broker.committed == [0] and broker.produced == []
    assert not [w for w in share.reported() if w[:2] == ("subtitle", "skipped")]
    failed = [body for _, path, body in share.writes if path.endswith("/fail")]
    if hung:
        assert failed == [] and share.says["subtitle"] == AWAY
    else:
        [body] = failed
        assert "did not list the subtitle streams" in body["reason"]


def test_a_detector_run_again_for_its_share_ends_the_pass_the_same(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A retry of one step runs the done ones again, to write the whole set."""
    steps = {**dict.fromkeys(ANALYZER_STEPS, "done"), "blackframe": "failed"}
    share = Share(tmp_path, steps)
    Seen(monkeypatch, share)

    def over_its_limit(*_: object) -> list[dict]:
        storage.no_result("ffmpeg did not read the subtitles in 120 s")
        return []

    monkeypatch.setattr(subtitles, "detect", over_its_limit)
    run(monkeypatch, share, trigger=retry)
    assert [path for _, path, _ in share.writes if path.endswith("/fail")]
    assert share.segment_writes() == []


@pytest.mark.parametrize("several", [False, True])
def test_each_time_limit_says_nothing_on_a_storage_of_several(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, several: bool) -> None:
    monkeypatch.setattr(storage, "current", of_(tmp_path) if several else None)

    def over_its_limit(cmd: list[str], **_: object) -> None:
        raise subprocess.TimeoutExpired(cmd, 30)

    monkeypatch.setattr(subprocess, "run", over_its_limit)
    clip = str(tmp_path / "clip.mkv")
    reads: list[tuple[Callable[[], object], object]] = [
        (lambda: length.probe(clip), None),                  # and a sibling's length
        (lambda: chromaprint._file_duration(clip), 0.0),
        (lambda: subtitles._first_text_subtitle_stream(clip), None),
    ]
    for read, nothing in reads:
        if several:
            with pytest.raises(storage.NoResult):
                read()
        else:
            assert read() == nothing
    monkeypatch.setattr(subtitles, "_first_text_subtitle_stream", lambda _path: 2)
    if several:
        with pytest.raises(storage.NoResult):
            subtitles._extract_cues(clip)
    else:
        assert subtitles._extract_cues(clip) == []


def test_a_sibling_whose_length_cannot_be_read_is_left_out() -> None:
    def unread() -> list[int]:
        raise storage.NoResult("ffprobe could not say a file's length")

    left_out: list[Exception] = []
    assert chromaprint._of_sibling("e1.mkv", unread, left_out) == [] and len(left_out) == 1


# ---------------------------------------------------------------- the watching

def test_the_absence_is_counted_from_the_mark_s_last_right_answer(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    now, says, right = [1000.0], [None], [0.0]
    monkeypatch.setattr(apart, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr(storage, "fault", lambda _of: says[0])
    monkeypatch.setattr(storage, "answered", lambda _of: right[0])
    of = of_(tmp_path)
    watch = apart._Watch(of)

    def at(second: float, answer: str | None) -> storage.Storage | None:
        now[0], says[0] = second, answer
        watch.look()
        return watch.gone()

    assert at(1000.0, None) is None
    right[0] = 1001.0                                # a late answer, a right one
    assert at(1002.4, storage.NO_ANSWER) is None
    assert watch.late and not watch.wrong
    assert at(1002.6, storage.NO_ANSWER) == of
    assert at(1002.8, None) is None                  # seen again: the absence ends
    right[0] = 1002.8
    assert at(1003.0, "its mark is not there") is None and watch.wrong


def test_nothing_is_taken_once_a_mark_was_gone(tmp_path: Path) -> None:
    mark(tmp_path)
    watch = apart._Watch(of_(tmp_path))
    watch.wrong = True
    beat = ("upsert_step", (ITEM, "silence", "in_progress"), {})
    assert apart._asked(None, watch, *beat) == ("returned", True)       # not passed on
    assert apart._asked(None, watch, "upload_segments", (ITEM, []), {}) == ("away", None)


def test_a_heartbeat_does_not_wait_for_the_mark(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(storage, "current", of_(tmp_path))          # no mark there
    pipe = SimpleNamespace(send=lambda _m: None, recv=lambda: ("returned", True))
    said: list[object] = []
    beat = threading.Thread(daemon=True, target=lambda: said.append(
        apart._Catalog(pipe).upsert_step(ITEM, "silence", "in_progress")))
    beat.start()
    beat.join(2)
    assert said == [True]


def test_the_volume_is_asked_for_its_room_after_the_mark(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    mark(tmp_path)

    def statvfs(_: str) -> None:
        raise OSError(errno.ESTALE, "Stale file handle")

    monkeypatch.setattr(storage.os, "statvfs", statvfs)
    assert "Stale file handle" in storage.mark_fault(of_(tmp_path))


def test_a_read_over_its_limit_is_answered_at_once(tmp_path: Path) -> None:
    fifo = hang(tmp_path)
    assert storage.fault(of_(tmp_path)) == storage.NO_ANSWER
    began = time.monotonic()
    assert storage.fault(of_(tmp_path)) == storage.NO_ANSWER
    assert time.monotonic() - began < storage.MARK_SECONDS / 2
    release(fifo)


def test_a_pass_s_temporary_folder_is_cleared(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    Seen(monkeypatch, share).during.append(
        lambda: (tmp_path / "tmpdir").write_text(tempfile.gettempdir()))
    run(monkeypatch, share)
    used = Path((tmp_path / "tmpdir").read_text())
    assert used.name.startswith("analyzer-run-") and not used.exists()


def test_a_pass_that_does_not_lead_its_group_yet_is_killed(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(apart, "_child", lambda *_: time.sleep(600))
    monkeypatch.setattr(apart, "KILL_SECONDS", 2.0)
    made = apart._Run(of_(tmp_path), SimpleNamespace(id=ITEM), {})
    try:
        made.end()
        assert not made._process.is_alive()
    finally:
        made._process.kill()


def test_a_disk_the_pass_waited_for_is_said_by_the_health(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    monkeypatch.setenv("MEDIA_ROOTS", str(share.root / "media"))
    Seen(monkeypatch, share).during.append(share.path.unlink)       # the root is empty
    client = KatalogClient(BASE, f"{BASE}/token", "worker", "not-a-secret")
    client._http = httpx.Client(transport=httpx.MockTransport(share))
    with pytest.raises(media.NotReady):
        apart.process(storage.parse(share.storage), client.get_item(ITEM), client)
    assert media.waiting() == [{"root": str(share.root / "media"), "reason": "empty"}]


def test_a_failed_title_of_a_further_storage_is_not_held_by_the_media_roots(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Its mark says whether it is there, not what MEDIA_ROOTS looks at."""
    share = Share(tmp_path)
    monkeypatch.setenv("MEDIA_ROOTS", str(share.root / "media"))
    Seen(monkeypatch, share)

    def merge(*_: object, **__: object) -> list[dict]:
        share.path.unlink()
        raise RuntimeError("nothing to fuse")

    monkeypatch.setattr(worker.fuser, "merge", merge)
    broker = run(monkeypatch, share)
    assert broker.committed == [0] and broker.rewound == 0
    assert [path for _, path, _ in share.writes if path.endswith("/fail")]


@pytest.mark.parametrize("error", [
    media.NotReady("/volumes/one", "stale"),
    worker._NoPictureYet("/volumes/one", "missing"),
    media.ReadFailed("/volumes/one/a.mkv", "I/O error"),
    media.Interrupted("/volumes/one/a.mkv", "I/O error"),
    worker._PictureReadFailed("/volumes/one/a.mkv", "I/O error"),
    Unavailable("ConnectError"), ServerError("http 500"), NoToken("http 401"),
    NotRecorded("http 409"), FileNotFoundError("/volumes/one/a.mkv"),
    storage.NoResult("ffprobe did not answer"),
], ids=lambda e: type(e).__name__)
def test_an_error_crosses_the_pipe_as_itself(error: Exception) -> None:
    other = apart._raised(apart._packed(error))
    assert type(other) is type(error) and str(other) == str(error)
    for name in ("root", "reason", "path", "said"):
        assert getattr(other, name, None) == getattr(error, name, None)


def test_only_a_record_s_read_says_that_a_title_waits() -> None:
    def answers(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/token":
            return httpx.Response(200, json={"access_token": "t", "expires_in": 300})
        return httpx.Response(503, json={"reason": "no-room"})

    client = KatalogClient(BASE, f"{BASE}/token", "worker", "not-a-secret")
    client._http = httpx.Client(transport=httpx.MockTransport(answers))
    with pytest.raises(Waits):
        client.get_item(ITEM)
    with pytest.raises(Unavailable):
        client.upload_segments(ITEM, [])


def test_a_new_title_whose_storage_is_away_has_steps_that_wait(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    (share.root / storage.MARK).unlink()
    run(monkeypatch, share)
    assert share.says == dict.fromkeys(ANALYZER_STEPS, AWAY)
    assert share.steps == dict.fromkeys(ANALYZER_STEPS, "pending")


@pytest.mark.parametrize("root", ["volumes/one", "/volumes/../one", "/volumes/one/"])
def test_a_storage_s_root_is_an_absolute_clean_path(root: str) -> None:
    with pytest.raises(ValueError, match="not an absolute path"):
        storage.parse({"id": STORAGE_ID, "name": "media", "platform": PLATFORM, "root": root})


# ---------------------------------------------------------------- the record

def test_a_storage_that_names_no_root_fails_the_title(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    del share.storage["root"]
    seen = Seen(monkeypatch, share)
    run(monkeypatch, share)
    [body] = [b for _, p, b in share.writes if p.endswith("/fail")]
    assert "names no root" in body["reason"] and seen.calls == []


def test_the_on_demand_packaging_is_not_made_for_a_title_on_a_storage(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """main's endpoint writes into the package store, whatever the storage."""
    import uvicorn

    from analyzer import main as service

    share = Share(tmp_path)
    answered: list[int] = []

    def serve(app: object, **_: object) -> None:
        """Ask the endpoint while the service runs: main closes its client after."""
        [enqueue] = [r.endpoint for r in app.routes
                     if r.path == "/api/package/{item_id}" and "POST" in r.methods]
        for record in (None, httpx.Response(503, json={"reason": "storage-away"})):
            share.record = record
            try:
                enqueue(ITEM)
            except HTTPException as said:
                answered.append(said.status_code)

    monkeypatch.setattr(uvicorn, "run", serve)
    monkeypatch.setattr(service, "run_event_consumer", lambda *a, **k: None)
    for name in ("PICTURE_AREA", "PICTURE_BACKFILL", "CHAPTER_BACKFILL", "CAPTIONS_BACKFILL"):
        monkeypatch.setenv(name, "false")
    for name in ("KATALOG_API_URL", "OIDC_TOKEN_URL", "OIDC_CLIENT_ID", "OIDC_CLIENT_SECRET"):
        monkeypatch.setenv(name, BASE)

    def client(**_: str) -> KatalogClient:
        made = KatalogClient(BASE, f"{BASE}/token", "worker", "not-a-secret")
        made._http = httpx.Client(transport=httpx.MockTransport(share))
        return made

    monkeypatch.setattr(service, "KatalogClient", client)
    before = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
    try:
        service.main()
    finally:
        for number, handler in before.items():
            signal.signal(number, handler)
    assert answered == [409, 503]
