"""A disk that goes between two of the worker's steps, and what goes on around
a wait: the thread that ends one, the counts of failed reads, a picture that
waits. The disk, the catalog and the broker are test_disk_away's.
"""

# ruff: noqa: F811 - the fixtures are test_disk_away's, imported and taken by name

from __future__ import annotations

import errno
import os
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from structlog.testing import capture_logs
from test_delivery import AwayCatalog, Loop
from test_disk_away import (  # noqa: F401 - fixtures among them
    CaptionsCatalog,
    Disk,
    back_after,
    captions_claim,
    disk,
    fresh,
    loop,
    statuses,
)
from test_redelivery import ITEM, SIBLING, event, retry

from analyzer import captions_backfill, main, media, pictures, worker
from analyzer.katalog import KatalogClient
from analyzer.pipelines import (
    blackframe,
    captions,
    chapters,
    chromaprint,
    keyframe,
    length,
    subtitles,
)


def quiet_main(monkeypatch: pytest.MonkeyPatch) -> None:
    """main() with nothing but its own threads: no broker, no backfill."""
    for key in ("KATALOG_API_URL", "OIDC_TOKEN_URL", "OIDC_CLIENT_ID", "OIDC_CLIENT_SECRET"):
        monkeypatch.setenv(key, "http://catalog.test")
    for key in ("CHAPTER_BACKFILL", "CAPTIONS_BACKFILL", "PICTURE_AREA", "PICTURE_BACKFILL"):
        monkeypatch.setenv(key, "false")
    monkeypatch.setattr(media, "LOOK_EVERY_S", 0.01)
    monkeypatch.setattr(main, "run_event_consumer", lambda **_kwargs: None)
    monkeypatch.setattr(main, "_configure_logging", lambda: None)
    monkeypatch.setattr(main.signal, "signal", lambda *_args: None)


def until(true: Any) -> None:
    deadline = time.monotonic() + 3
    while not true():
        assert time.monotonic() < deadline
        time.sleep(0.01)


def test_main_starts_the_thread_that_ends_a_wait(monkeypatch: pytest.MonkeyPatch,
                                                 disk: Disk) -> None:
    quiet_main(monkeypatch)

    def serve(_app: Any, **_kwargs: object) -> None:
        disk.empty()
        media.check(str(disk.root))
        disk.back()
        until(lambda: not media.waiting())

    monkeypatch.setattr(main.uvicorn, "run", serve)
    main.main()


def test_main_warns_of_an_entry_it_does_not_look_at(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    quiet_main(monkeypatch)
    monkeypatch.setenv("MEDIA_ROOTS", f"{disk.root}{os.pathsep}media")
    monkeypatch.setattr(main.uvicorn, "run", lambda *_a, **_k: None)
    with capture_logs() as logs:
        main.main()
    assert [e["entry"] for e in logs if e["event"] == "media.root_ignored"] == ["media"]


def test_a_stop_while_a_packaging_waits_packages_nothing(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    quiet_main(monkeypatch)
    packaged: list[str] = []
    monkeypatch.setattr(main, "package_item", lambda _id, src, **_k: packaged.append(src))
    monkeypatch.setattr(KatalogClient, "get_item", lambda *_a: worker.ClaimedItem(
        id=ITEM, type="movie", title="Clip", year=None, duration_ms=None, path=str(disk.clip)))
    disk.empty()

    def serve(app: Any, **_kwargs: object) -> None:
        routes = {r.path: r.endpoint for r in app.routes if "POST" in r.methods}
        routes["/api/package/{item_id}"](ITEM)
        until(media.waiting)  # the packaging thread has looked

    monkeypatch.setattr(main.uvicorn, "run", serve)
    main.main()  # which stops its threads and waits for them
    assert packaged == []


def test_the_thread_that_keeps_the_waiting_ends_with_the_consumer(loop: Loop, disk: Disk) -> None:
    before = set(threading.enumerate())
    disk.empty()
    broker = loop.broker()
    broker.stop.on_wait = lambda _n: broker.stop.set()
    loop.run(broker)
    assert [t for t in set(threading.enumerate()) - before if t.name == "waiting"] == []


def test_a_file_under_a_disk_that_goes_between_the_two_looks(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    real = worker.os.path.exists
    gone: list[int] = []

    def exists(path: str) -> bool:
        if str(path) == str(disk.clip) and not gone:
            gone.append(1)
            disk.empty()
        return real(path)

    monkeypatch.setattr(worker.os.path, "exists", exists)
    broker = loop.broker()
    back_after(broker, disk, 2)
    logs = loop.run(broker)
    assert loop.catalog.failures() == []
    assert [e for e in logs if e["event"] == "analyze.missing_file"] == []


def test_a_file_found_missing_later_in_the_pass_with_the_disk_gone_fails_no_title(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    runs: list[int] = []

    def of(*_a: object, **_k: object) -> int:
        runs.append(1)
        if len(runs) == 1:
            disk.empty()
            raise FileNotFoundError(errno.ENOENT, "No such file or directory", str(disk.clip))
        return 2_600_000

    monkeypatch.setattr(length, "of", of)
    broker = loop.broker()
    back_after(broker, disk, 2)
    loop.run(broker)
    assert loop.catalog.failures() == []
    assert broker.committed() == [0]


def test_an_item_failure_while_the_disk_is_away_fails_no_title(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    # something outside the detectors breaks with the disk gone
    runs: list[int] = []
    real = worker._fuse

    def fuse(*args: Any, **kwargs: Any) -> Any:
        runs.append(1)
        if len(runs) == 1:
            disk.empty()
            raise OSError(errno.EIO, "Input/output error")
        return real(*args, **kwargs)

    monkeypatch.setattr(worker, "_fuse", fuse)
    broker = loop.broker()
    back_after(broker, disk, 2)
    loop.run(broker)
    assert loop.catalog.failures() == []
    assert broker.committed() == [0]


def test_a_disk_that_goes_while_the_length_is_measured_runs_no_detector(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    runs: list[int] = []

    def of(*_a: object, **_k: object) -> int:
        runs.append(1)
        if len(runs) == 1:
            disk.empty()
        return 2_600_000

    monkeypatch.setattr(length, "of", of)
    broker = loop.broker()
    seen: list[list[str]] = []
    broker.stop.on_wait = lambda n: (
        seen.append(list(loop.found.calls)), disk.back() if n == 1 else None)
    loop.run(broker)
    assert seen[0] == []


def test_a_header_read_on_a_disk_that_went_is_asked_no_length(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    asked: list[int] = []
    runs: list[int] = []

    def detect(*_a: object) -> chapters.ChapterResult:
        runs.append(1)
        if len(runs) == 1:
            disk.empty()
        return chapters.ChapterResult(segments=[], chapters=[])

    monkeypatch.setattr(chapters, "detect", detect)
    monkeypatch.setattr(length, "of", lambda *_a, **_k: asked.append(1) or 2_600_000)
    broker = loop.broker()
    seen: list[int] = []
    broker.stop.on_wait = lambda n: (seen.append(len(asked)), disk.back() if n == 1 else None)
    loop.run(broker)
    assert seen[0] == 0


def test_a_header_read_the_disk_failed_is_made_again(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    runs: list[int] = []

    def detect(path: str, *_a: object) -> chapters.ChapterResult:
        runs.append(1)
        read = None
        if len(runs) == 1:
            read = chapters.ChapterRead(
                path=path, ok=False, error=f"ffprobe exited 1: {path}: Input/output error")
        return chapters.ChapterResult(segments=[], chapters=[], read=read)

    monkeypatch.setattr(chapters, "detect", detect)
    broker = loop.broker()
    loop.run(broker)
    assert len(runs) == 2
    assert "failed" not in statuses(loop.catalog)
    assert broker.committed() == [0]


def failing_reads(monkeypatch: pytest.MonkeyPatch, failed: set[int],
                  on: dict[int, Any]) -> list[int]:
    """blackframe, whose runs numbered in `failed` the disk fails."""
    runs: list[int] = []

    def detect(path: str, _duration: object) -> list[dict]:
        runs.append(1)
        on.get(len(runs), lambda: None)()
        if len(runs) in failed:
            media.heard(path, f"{path}: Input/output error")
        return []

    monkeypatch.setattr(blackframe, "detect", detect)
    return runs


def test_a_wait_for_the_disk_starts_the_count_of_failed_reads_anew(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    runs = failing_reads(monkeypatch, {1, 2, 4, 5}, {3: disk.empty})
    broker = loop.broker()
    back_after(broker, disk, 3)
    loop.run(broker)
    assert len(runs) == 6
    assert "failed" not in statuses(loop.catalog)


def test_a_message_read_again_after_its_commit_starts_the_count_anew(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    runs = failing_reads(monkeypatch, {1, 2, 4, 5}, {})
    broker = loop.broker()
    commit = broker.commit

    def lost_once(message: Any) -> None:
        commit(message)
        if len(broker.committed()) == 1:  # the partition is read from before it
            broker.position = 0
            loop.catalog.steps = {}

    broker.commit = lost_once  # type: ignore[method-assign]
    loop.run(broker)
    assert len(runs) == 6
    assert "failed" not in statuses(loop.catalog)


class Siblings(AwayCatalog):
    """An episode whose sibling lies on another volume."""

    def __init__(self, path: Path, sibling: Path) -> None:
        super().__init__(path)
        self.sibling, self.siblings = sibling, True

    def detail(self, item_id: str) -> dict:
        path = str(self.sibling if item_id == SIBLING else self.path)
        return {**super().detail(item_id), "path": path}


def two_volumes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, disk: Disk) -> tuple[Loop, Path]:
    further = tmp_path / "kids"
    further.mkdir()
    sibling = further / "other.mkv"
    monkeypatch.setenv("MEDIA_ROOTS", f"{disk.root}{os.pathsep}{further}")
    loop = Loop(monkeypatch, disk.clip)
    loop.catalog = Siblings(disk.clip, sibling)
    return loop, sibling


@pytest.mark.parametrize("prior", ["first pass", "kept"])
def test_a_siblings_disk_that_goes_during_chromaprint_leaves_no_none(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, disk: Disk, prior: str
) -> None:
    loop, sibling = two_volumes(monkeypatch, tmp_path, disk)
    sibling.write_bytes(b"x")
    events = [event()]
    if prior == "kept":
        loop.catalog.steps = {**dict.fromkeys(worker.ANALYZER_STEPS, "done"),
                              "blackframe": "failed", "chromaprint": "done"}
        events = [retry()]
        # every kept detector must find its share again, silence too
        loop.found.found["silence"] = [
            {**loop.found.found["blackframe"][0], "source": "silence"}]
    runs: list[int] = []

    def detect(*_args: object) -> list[dict]:
        runs.append(1)
        if len(runs) == 1:
            sibling.unlink()  # the further volume is now an empty mount point
        return [dict(s) for s in loop.found.found["blackframe"]]

    monkeypatch.setattr(chromaprint, "detect", detect)
    broker = loop.broker(events=events)
    broker.stop.on_wait = lambda n: sibling.write_bytes(b"x") if n == 2 else None
    loop.run(broker)
    assert len(runs) == 2


def test_no_siblings_disk_is_waited_for_where_chromaprint_will_not_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, disk: Disk
) -> None:
    loop, _sibling = two_volumes(monkeypatch, tmp_path, disk)  # an empty volume
    loop.catalog.steps = {"chromaprint": "not_applicable"}
    broker = loop.broker()
    loop.run(broker)
    assert broker.stop.waited == [] and broker.committed() == [0]


def test_a_captions_original_on_a_disk_that_is_away_is_not_read(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    reads: list[str] = []
    monkeypatch.setattr(captions, "read", lambda path, **_k: reads.append(path))
    catalog = CaptionsCatalog(captions_claim(disk.clip))
    disk.empty()
    captions_backfill.CaptionsBackfill(catalog, threading.Event(), "a").claim_once()  # type: ignore[arg-type]
    assert (reads, catalog.released) == ([], ["s1"])


def test_the_pictures_that_wait_are_bounded_and_their_disk_looked_at_once(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    worker_of_pictures = pictures.PictureWorker(None, threading.Event(), "a")  # type: ignore[arg-type]
    title = worker.ClaimedItem(id=ITEM, type="movie", title="Clip", year=None,
                               duration_ms=None, path=str(disk.clip))
    monkeypatch.setattr(pictures, "QUEUE_MAX", 3)
    for _ in range(5):
        worker_of_pictures._wait_for_disk(title)
    assert len(worker_of_pictures._away) == 3
    disk.empty()
    asked = disk.looks
    assert worker_of_pictures._back() is None
    assert disk.looks == asked + 1


class Unillustrated(AwayCatalog):
    """An episode with no picture of its own."""

    def detail(self, item_id: str) -> dict:
        return {**super().detail(item_id), "hasOwnBackdrop": False}


@pytest.mark.parametrize("sent, cut", [("first", "no frame"), ("as a retry", "raises")])
def test_a_picture_not_made_for_the_disk_is_made_when_it_is_back(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk, sent: str, cut: str
) -> None:
    # every step has its answer by then: without the picture's own memory the
    # redelivery would find the title analyzed
    loop.catalog = Unillustrated(disk.clip)
    loop.found.found.update({name: [] for name in ("tidb", "subtitle", "blackframe", "silence")})
    reads: list[int] = []
    # sent first, the step fails; as a retry it answers, and all are finished
    answer = "failed" if sent == "first" else "skipped"

    def read(*_args: object) -> list[dict]:
        reads.append(1)
        if answer == "failed":
            raise RuntimeError("no such stream")
        return []

    monkeypatch.setattr(subtitles, "detect", read)
    events = [event()]
    if sent == "as a retry":
        loop.catalog.steps = {**dict.fromkeys(worker.ANALYZER_STEPS, "done"), "subtitle": "failed"}
        events = [retry()]
    pictured: list[str] = []
    monkeypatch.setattr(KatalogClient, "put_artwork",
                        lambda _self, _id, kind, *_a: pictured.append(kind))
    cuts: list[int] = []

    def extract(*_args: object) -> bytes | None:
        cuts.append(1)
        if len(cuts) > 1:
            return b"jpeg"
        disk.empty()
        if cut == "raises":
            raise OSError(errno.EIO, "Input/output error")
        return None

    monkeypatch.setattr(keyframe, "extract", extract)
    broker = loop.broker(events=events)
    back_after(broker, disk, 2)
    loop.run(broker)
    assert (pictured, len(cuts)) == (["backdrop"], 2)
    assert broker.committed() == [0]
    # run once, not twice: a failed step is the catalog's to retry
    assert len(reads) == 1
    assert loop.catalog.step_writes("subtitle") == [
        ("subtitle", "in_progress"), ("subtitle", answer)]
