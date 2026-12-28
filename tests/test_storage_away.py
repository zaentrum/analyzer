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

import json
import os
import signal
import subprocess
import threading
import time
from collections.abc import Iterator
from contextlib import suppress
from pathlib import Path

import httpx
import pytest
from fastapi import HTTPException
from test_redelivery import BASE, ITEM, SIBLING, Broker, Catalog, Detectors, event

from analyzer import apart, kafka, storage, worker
from analyzer.katalog import KatalogClient, Unavailable, Waits
from analyzer.pipelines import blackframe, chapters, chromaprint, subtitles

PLATFORM, STORAGE_ID = "6b1f0f9e-platform", "1d9c4a7b-storage"
ANALYZER_STEPS = ["tidb", "chapter", "subtitle", "blackframe", "silence"]
AWAY = "waits_for=storage-away"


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
    monkeypatch.setattr(apart, "_lingering", {})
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
        self.sibling_path: str | None = None

    def detail(self, item_id: str) -> dict:
        record = super().detail(item_id)
        if self.storage is not None:
            record["library"] = {"storage": self.storage}
        if item_id == SIBLING and self.sibling_path is not None:
            record["path"] = self.sibling_path
        return record

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if self.record is not None and request.method == "GET" \
                and request.url.path == f"/api/analyze/items/{ITEM}":
            return self.record
        return super().__call__(request)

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


def run(monkeypatch: pytest.MonkeyPatch, share: Share, events: int = 1) -> Broker:
    stop = threading.Event()
    broker = Broker([event() for _ in range(events)], stop)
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
        time.sleep(600)                          # a call that does not return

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


def test_a_storage_that_comes_back_in_time_is_waited_for(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    seen = Seen(monkeypatch, share)

    def blinks() -> None:
        kept = share.root / "kept-mark"
        os.rename(share.root / storage.MARK, kept)
        time.sleep(0.5)
        os.rename(kept, share.root / storage.MARK)

    seen.during.append(blinks)
    broker = run(monkeypatch, share)
    assert broker.committed == [0] and len(broker.produced) == 1 and len(seen.builders()) == 1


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


def test_a_storage_back_after_a_failed_pass_is_tried_again(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    share = Share(tmp_path)
    seen = Seen(monkeypatch, share)

    def fails_once() -> None:
        flag = tmp_path / "failed"
        if flag.exists():
            return
        flag.touch()
        kept = share.root / "kept-mark"
        os.rename(share.root / storage.MARK, kept)
        threading.Timer(0.6, os.rename, (kept, share.root / storage.MARK)).start()
        raise RuntimeError("ffmpeg exited 1")

    seen.during.append(fails_once)
    broker = run(monkeypatch, share)
    assert broker.rewound == 1 and len(seen.builders()) == 2 and len(broker.produced) == 1
    assert not [w for w in share.reported() if w[1] == "failed"]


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
        time.sleep(600)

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


@pytest.mark.parametrize("elsewhere", [False, True])
def test_only_a_sibling_on_the_same_storage_is_compared(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, elsewhere: bool) -> None:
    share = Share(tmp_path, siblings=True)
    Seen(monkeypatch, share)
    sibling = (tmp_path / "volumes" if elsewhere else share.root) / "sibling.mkv"
    sibling.parent.mkdir(exist_ok=True)
    sibling.write_bytes(b"x")
    share.sibling_path = str(sibling)
    compared = tmp_path / "compared"

    def detect(_path: str, _length: int, siblings: list[str]) -> list[dict]:
        compared.write_text(json.dumps(siblings))
        return []

    monkeypatch.setattr(chromaprint, "detect", detect)
    run(monkeypatch, share)
    given = json.loads(compared.read_text()) if compared.exists() else []
    assert given == ([] if elsewhere else [str(sibling)])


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
