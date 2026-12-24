"""With the originals' disk away the worker waits instead of failing a title:
MEDIA_ROOTS names the roots, and a root that is missing, empty, stale,
disconnected, failing or silent is "not ready", never "file missing".

The broker is test_delivery's (a position a seek moves, a clock a wait
advances), the catalog and the detectors test_redelivery's. A root's errors are
raised by a made-up os.scandir; a disk that hangs is one that waits for an
event of the test's.
"""

from __future__ import annotations

import errno
import os
import subprocess
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from structlog.testing import capture_logs
from test_chapter_backfill import Catalog as ChapterCatalog
from test_chapter_backfill import job as chapter_job
from test_delivery import AwayCatalog, Loop
from test_redelivery import BASE, ITEM, SIBLING, Catalog, retry

from analyzer import captions_backfill, chapter_backfill, main, media, pictures, worker
from analyzer.katalog import CaptionsClaim, CaptionsJob, KatalogClient
from analyzer.pipelines import (
    blackframe,
    captions,
    chapters,
    chromaprint,
    length,
    picture,
    silence,
    subtitles,
)

ANALYZER_STEPS = list(worker.ANALYZER_STEPS)
real_scandir = os.scandir


@pytest.fixture(autouse=True)
def fresh(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """No wait left over from another test, and no root unless a test sets one."""
    monkeypatch.delenv("MEDIA_ROOTS", raising=False)
    monkeypatch.setattr(media, "_looks", {})
    monkeypatch.setattr(media, "_hung", {})
    monkeypatch.setattr(media, "_waiting", {})
    monkeypatch.setattr(media, "_waits", dict.fromkeys(media.REASONS, 0))
    yield


class Disk:
    """A media root and the clip on it, and what may happen to them."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, root: Path) -> None:
        self.root = root
        root.mkdir()
        self.clip = root / "clip.mkv"
        self.clip.write_bytes(b"\x1a\x45\xdf\xa3")
        self.looks = 0
        self.failing: int | None = None
        self.hang: threading.Event | None = None
        monkeypatch.setattr(media.os, "scandir", self.scandir)
        monkeypatch.setenv("MEDIA_ROOTS", str(root))

    def scandir(self, path: Any) -> Any:
        if str(path) == str(self.root):
            self.looks += 1
            if self.hang is not None:
                self.hang.wait(30)
            if self.failing is not None:
                raise OSError(self.failing, os.strerror(self.failing), str(path))
        return real_scandir(path)

    def empty(self) -> None:
        """The mount point of a disk that is not mounted."""
        self.root.rename(self.root.with_name("elsewhere"))
        self.root.mkdir()

    def gone(self) -> None:
        self.root.rename(self.root.with_name("elsewhere"))

    def back(self) -> None:
        self.failing = None
        if self.root.exists() and not any(self.root.iterdir()):
            self.root.rmdir()
        if not self.root.exists():
            self.root.with_name("elsewhere").rename(self.root)


AWAY: dict[str, Callable[[Disk], None]] = {
    "missing": Disk.gone,
    "empty": Disk.empty,
    "stale": lambda d: setattr(d, "failing", errno.ESTALE),
    "disconnected": lambda d: setattr(d, "failing", errno.ENOTCONN),
    "io_error": lambda d: setattr(d, "failing", errno.EIO),
}


@pytest.fixture
def disk(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Disk:
    return Disk(monkeypatch, tmp_path / "media")


@pytest.fixture
def loop(monkeypatch: pytest.MonkeyPatch, disk: Disk) -> Loop:
    return Loop(monkeypatch, disk.clip)


def lines(logs: list[dict], name: str) -> list[dict]:
    return [e for e in logs if e["event"] == name]


def statuses(catalog: Catalog) -> set[str]:
    return {status for _step, status in catalog.step_writes()}


def back_after(broker: Any, disk: Disk, waits: int) -> None:
    broker.stop.on_wait = lambda n: disk.back() if n == waits else None


# --- the roots -------------------------------------------------------------


@pytest.mark.parametrize("why", AWAY)
def test_a_root_that_is_away_is_not_ready_and_says_why(disk: Disk, why: str) -> None:
    assert media.look(str(disk.root)) is None
    AWAY[why](disk)
    assert media.look(str(disk.root)) == why
    with pytest.raises(media.NotReady) as raised:
        media.require(str(disk.clip))
    assert (raised.value.root, raised.value.reason) == (str(disk.root), why)
    disk.back()
    media.require(str(disk.clip))


def test_a_file_gone_from_a_root_that_holds_something_is_no_disk(disk: Disk) -> None:
    (disk.root / "other.mkv").write_bytes(b"x")
    disk.clip.unlink()
    media.require(str(disk.clip))
    assert media.waiting() == []


def test_several_roots_each_their_own(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    library, further = tmp_path / "media", tmp_path / "volumes" / "kids"
    library.mkdir()
    further.mkdir(parents=True)
    (library / "a.mkv").write_bytes(b"x")
    monkeypatch.setenv("MEDIA_ROOTS", f"{library}{os.pathsep}{further}{os.pathsep}")
    assert media.roots() == [str(library), str(further)]
    media.require(str(library / "a.mkv"))  # the empty volume holds no title of it
    with pytest.raises(media.NotReady) as raised:
        media.require(str(library / "a.mkv"), str(further / "b.mkv"))
    assert raised.value.root == str(further)


def test_the_deepest_root_is_a_files_and_a_name_that_begins_alike_is_none(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("MEDIA_ROOTS", f"{tmp_path}{os.pathsep}{tmp_path}/media")
    assert media.root_of(f"{tmp_path}/media/a.mkv") == f"{tmp_path}/media"
    monkeypatch.setenv("MEDIA_ROOTS", f"{tmp_path}/media")
    assert media.root_of(f"{tmp_path}/media-old/a.mkv") is None


@pytest.mark.parametrize("setting", ["", "relative/media"])
def test_without_a_root_nothing_is_looked_at(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, setting: str
) -> None:
    monkeypatch.setenv("MEDIA_ROOTS", setting)
    monkeypatch.setattr(media.os, "scandir", lambda _p: pytest.fail("looked"))
    media.require(str(tmp_path / "gone" / "a.mkv"))
    path, said = str(tmp_path / "a.mkv"), f"{tmp_path}/a.mkv: Input/output error"
    assert media.said_lost(path, said) is None
    with pytest.raises(media.ReadFailed) as raised:  # no result, and nothing to wait for
        media.heard(path, said)
    assert not isinstance(raised.value, media.Interrupted)


def test_a_look_reads_the_root_up_to_its_first_content_alone(
    disk: Disk, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[str] = []
    taken: list[str] = []

    class Entry:
        def __init__(self, name: str) -> None:
            self.name = name
            taken.append(name)

    class Entries:
        def __enter__(self) -> Iterator[Entry]:
            return (Entry(name) for name in (".a", "lost+found", "a", "b", "c"))

        def __exit__(self, *_exc: object) -> None:
            pass

    monkeypatch.setattr(media.os, "scandir", lambda p: asked.append(p) or Entries())
    assert media.look(str(disk.root)) is None
    assert (asked, taken) == ([str(disk.root)], [".a", "lost+found", "a"])


@pytest.mark.parametrize("name", [
    ".snapshot", ".DS_Store", "lost+found", "@eaDir", "@Recycle", "#recycle",
    "System Volume Information",
])
def test_a_root_that_holds_only_what_a_system_puts_there_is_empty(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str
) -> None:
    root = tmp_path / "volume"
    (root / name).mkdir(parents=True)
    monkeypatch.setenv("MEDIA_ROOTS", str(root))
    assert media.look(str(root)) == "empty"
    (root / "show").mkdir()
    assert media.look(str(root)) is None


@pytest.mark.parametrize("code, why", [
    (errno.ETIMEDOUT, "no_answer"),
    (errno.EHOSTDOWN, "disconnected"),
    (errno.EHOSTUNREACH, "disconnected"),
    (errno.ENODEV, "disconnected"),
    (errno.ENXIO, "disconnected"),
    (errno.EACCES, None),
])
def test_what_a_root_answers_says_whether_it_is_waited_for(
    disk: Disk, code: int, why: str | None
) -> None:
    disk.failing = code
    assert media.look(str(disk.root)) == why


def test_a_root_that_may_not_be_read_fails_its_missing_file_as_before(
    loop: Loop, disk: Disk
) -> None:
    disk.failing = errno.EACCES
    disk.clip.unlink()
    broker = loop.broker()
    loop.run(broker)
    assert broker.stop.waited == [] and broker.committed() == [0]
    assert [f.startswith("file missing:") for f in loop.catalog.failures()] == [True]


def test_an_entry_that_is_no_absolute_path_is_warned_of(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    monkeypatch.setenv("MEDIA_ROOTS", os.pathsep.join([str(disk.root), "media", "~/media", ""]))
    with capture_logs() as logs:
        media.warn_ignored()
    assert [(e["event"], e["log_level"], e["entry"]) for e in logs] == [
        ("media.root_ignored", "warning", "media"),
        ("media.root_ignored", "warning", "~/media")]


def test_a_look_that_does_not_answer_is_given_up_and_none_is_started_beside_it(
    disk: Disk, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(media, "LOOK_TIMEOUT_S", 0.05)
    disk.hang = threading.Event()
    try:
        t0 = time.monotonic()
        assert [media.check(str(disk.root)) for _ in range(3)] == ["no_answer"] * 3
        assert time.monotonic() - t0 < 5
        assert disk.looks == 1
    finally:
        disk.hang.set()
    deadline = time.monotonic() + 5
    while media.check(str(disk.root)) is not None:
        assert time.monotonic() < deadline


def test_a_disk_that_answers_again_is_noticed_beside_a_look_that_never_returns(
    disk: Disk, monkeypatch: pytest.MonkeyPatch
) -> None:
    # wide apart, so that a busy machine decides nothing
    monkeypatch.setattr(media, "LOOK_TIMEOUT_S", 0.5)
    monkeypatch.setattr(media, "LOOK_ANEW_S", 1.0)
    disk.hang = hung = threading.Event()
    try:
        assert media.look(str(disk.root)) == "no_answer"
        disk.hang = None  # what is asked from now on is answered
        assert (media.look(str(disk.root)), disk.looks) == ("no_answer", 1)
        time.sleep(0.2)
        assert (media.look(str(disk.root)), disk.looks) == (None, 2)
    finally:
        hung.set()


def test_no_root_has_more_than_two_looks_that_hang(
    disk: Disk, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(media, "LOOK_TIMEOUT_S", 0.05)
    monkeypatch.setattr(media, "LOOK_ANEW_S", 0.1)
    disk.hang = threading.Event()
    try:
        for _ in range(4):
            assert media.look(str(disk.root)) == "no_answer"
            time.sleep(0.1)
        assert disk.looks == 2
    finally:
        disk.hang.set()


@pytest.mark.parametrize("said", [
    "Connection timed out", "Operation timed out", "Host is down", "No route to host",
    "No such device", "No such device or address", "Device not configured",
    "Operation not supported by device",
])
def test_a_read_that_says_the_disk_is_away_is_no_result(disk: Disk, said: str) -> None:
    with pytest.raises(media.Interrupted):
        media.heard(str(disk.clip), f"[in#0/matroska,webm @ 0x1] Error during demuxing: {said}")


OUT = "/var/out/title"


@pytest.mark.parametrize("line", [
    "av_interleaved_write_frame(): Input/output error",
    "[out#0/mp4 @ 0x1] Error writing trailer: Input/output error",
    "[out#0/mp4 @ 0x1] Error closing file: Input/output error",
    "[vost#0:0/libx264 @ 0x1] Error submitting a packet to the muxer: Input/output error",
    "[mp4 @ 0x1] Unable to write the header: Stale file handle",
    "Error opening output files: Input/output error",
    "[AVHWDeviceContext @ 0x1] Failed to open the device: No such device",
    "Device creation failed: -19 (No such device).",
    "[vf#0:0 @ 0x1] Error sending frames to consumers: Operation timed out",
    "[vf#0:0 @ 0x1] Task finished with error code: -5 (Input/output error)",
    "[af#0:1 @ 0x1] Terminating thread with return code -5 (Input/output error)",
    f"{OUT}/x.partial: Stale file handle",
])
def test_what_a_tool_says_of_its_own_writing_is_no_loss_of_the_original(
    disk: Disk, line: str
) -> None:
    path = str(disk.clip)
    assert media.said_lost(path, line, outputs=(OUT,)) is None
    media.heard(path, line, outputs=(OUT,))
    # a read's own line beside it counts, though it does not name the file
    read = "[matroska,webm @ 0x2] Read error: Input/output error"
    assert media.said_lost(path, f"{line}\n{read}", outputs=(OUT,)) == read
    assert not media.Moments().lost("key", path, line, outputs=(OUT,))


def test_the_originals_own_name_is_no_word_about_an_output(disk: Disk) -> None:
    path = str(disk.root / "hwaccel pipe: muxer.mkv")
    line = f"{path}: Input/output error"
    # an output folder that the original lies in as well
    assert media.said_lost(path, line, outputs=(str(disk.root), "-", "")) == line


def test_the_metrics_are_named_by_who_asks(disk: Disk) -> None:
    disk.empty()
    media.check(str(disk.root))
    text = media.metrics("packager")
    assert 'packager_media_waiting{reason="empty"} 1\n' in text
    assert 'packager_media_waits_total{reason="empty"} 1\n' in text
    code = Path(media.__file__).read_text(encoding="utf-8")
    assert "analyzer" not in text + code


def test_the_wait_is_said_once_when_it_starts_and_once_when_it_ends(disk: Disk) -> None:
    disk.empty()
    with capture_logs() as logs:
        for _ in range(3):
            media.check(str(disk.root))
        disk.back()
        for _ in range(3):
            media.check(str(disk.root))
    assert [(e["event"], e["reason"]) for e in logs] == [
        ("media.waiting", "empty"), ("media.back", "empty")]
    text = media.metrics("analyzer")
    assert 'analyzer_media_waits_total{reason="empty"} 1\n' in text
    assert 'analyzer_media_waiting{reason="empty"} 0\n' in text
    assert media.REASONS == (
        "missing", "empty", "stale", "disconnected", "io_error", "no_answer")
    assert sorted(set(line.split('"')[1] for line in text.splitlines() if "reason=" in line)) == (
        sorted(media.REASONS))
    assert str(disk.root) not in text


def test_a_wait_nobody_asks_about_any_more_ends_all_the_same(
    disk: Disk, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(media, "LOOK_EVERY_S", 0.01)
    disk.empty()
    media.check(str(disk.root))
    disk.back()
    stop = threading.Event()
    watcher = threading.Thread(target=media.watch, args=(stop,), daemon=True)
    with capture_logs() as logs:
        watcher.start()
        deadline = time.monotonic() + 5
        while media.waiting():
            assert time.monotonic() < deadline
            time.sleep(0.01)
    stop.set()
    watcher.join(5)
    assert [e["event"] for e in logs] == ["media.back"]


def test_a_wait_ends_within_a_minute_of_the_disk_being_back() -> None:
    assert media.LOOK_EVERY_S + media.LOOK_TIMEOUT_S < 60
    assert worker.HEARTBEAT_SECONDS <= 600


def test_health_answers_what_is_waited_for_and_metrics_count_it(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    for key in ("KATALOG_API_URL", "OIDC_TOKEN_URL", "OIDC_CLIENT_ID", "OIDC_CLIENT_SECRET"):
        monkeypatch.setenv(key, "http://catalog.test")
    for key in ("CHAPTER_BACKFILL", "CAPTIONS_BACKFILL", "PICTURE_AREA", "PICTURE_BACKFILL"):
        monkeypatch.setenv(key, "false")
    monkeypatch.setattr(main, "run_event_consumer", lambda **_kwargs: None)
    monkeypatch.setattr(main, "_configure_logging", lambda: None)
    monkeypatch.setattr(main.signal, "signal", lambda *_args: None)
    said: dict[str, Any] = {}

    def serve(app: Any, **_kwargs: object) -> None:
        routes = {r.path: r.endpoint for r in app.routes}
        said["before"] = routes["/healthz"]()
        disk.empty()
        media.check(str(disk.root))
        said["waiting"] = routes["/healthz"]()
        said["metrics"] = routes["/metrics"]()

    monkeypatch.setattr(main.uvicorn, "run", serve)
    main.main()
    assert said["before"] == {"ok": True}
    assert said["waiting"] == {
        "ok": True, "waiting": [{"root": str(disk.root), "reason": "empty"}]}
    assert 'analyzer_media_waiting{reason="empty"} 1\n' in said["metrics"]


# --- the consumer ----------------------------------------------------------


@pytest.mark.parametrize("why", AWAY)
def test_a_title_whose_disk_is_away_waits_and_goes_on_by_itself(
    loop: Loop, disk: Disk, why: str
) -> None:
    AWAY[why](disk)
    broker = loop.broker()
    held: list[list[int]] = []

    def on_wait(n: int) -> None:
        held.append(broker.committed())
        if n == 4:
            disk.back()

    broker.stop.on_wait = on_wait
    logs = loop.run(broker)
    assert held == [[], [], [], []]  # not committed while it waits
    assert broker.committed() == [0]
    assert broker.taken() == [ITEM]
    assert loop.catalog.failures() == []
    assert "failed" not in statuses(loop.catalog)
    assert loop.found.calls == ["tidb", "subtitle", "blackframe", "silence"]
    assert [e["reason"] for e in lines(logs, "media.waiting")] == [why]
    assert [e["reason"] for e in lines(logs, "media.back")] == [why]
    assert broker.stop.waited == [media.LOOK_EVERY_S] * 4
    assert lines(logs, "analyze.missing_file") == []


def test_the_steps_are_said_to_run_while_it_waits_and_no_attempt_is_used(
    loop: Loop, disk: Disk
) -> None:
    disk.empty()
    broker = loop.broker()
    said: list[list[tuple[str, str]]] = []

    def on_wait(n: int) -> None:
        said.append(loop.catalog.step_writes())
        if n == 3:
            disk.back()

    broker.stop.on_wait = on_wait
    loop.run(broker)
    waiting = [(step, "in_progress") for step in ANALYZER_STEPS]
    # at the start of the wait, and not again at every look
    assert said == [waiting, waiting, waiting]
    # then the pass: never back to pending or failed, which would count a run
    assert statuses(loop.catalog) == {"in_progress", "done", "skipped"}


def test_a_long_wait_reports_the_steps_again_every_beat(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    monkeypatch.setenv("STEP_HEARTBEAT_SECONDS", "0.05")
    loop.catalog.steps = {"tidb": "done", "chapter": "skipped", "subtitle": "failed",
                          "blackframe": "pending"}
    disk.empty()
    broker = loop.broker()
    beats: list[str] = []

    def on_wait(n: int) -> None:
        time.sleep(0.1)  # a real pause: the beats are of real time
        if n == 3:
            beats.extend(s for s, _status in loop.catalog.step_writes())
            disk.back()

    broker.stop.on_wait = on_wait
    loop.run(broker)
    assert beats.count("blackframe") >= 3 and beats.count("silence") >= 3
    assert "tidb" not in beats and "chapter" not in beats  # finished ones stay
    assert "chromaprint" not in beats  # no such step of this title


def test_a_failed_step_is_left_to_the_catalog_while_the_title_waits(
    loop: Loop, disk: Disk
) -> None:
    loop.catalog.steps = {"tidb": "failed", "silence": "pending"}
    disk.empty()
    broker = loop.broker()
    seen: list[list[str]] = []
    broker.stop.on_wait = lambda n: (
        seen.append([s for s, _status in loop.catalog.step_writes()]),
        disk.back() if n == 1 else None,
    )
    loop.run(broker)
    assert "tidb" not in seen[0] and "silence" in seen[0]


def test_one_file_gone_from_a_disk_that_is_there_fails_as_it_did(
    loop: Loop, disk: Disk
) -> None:
    (disk.root / "other.mkv").write_bytes(b"x")
    disk.clip.unlink()
    broker = loop.broker()
    loop.run(broker)
    assert loop.catalog.failures() == [f"file missing: {disk.clip}"]
    assert broker.committed() == [0]


def test_a_file_under_no_root_fails_as_it_did(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, disk: Disk
) -> None:
    (tmp_path / "other").mkdir()
    loop = Loop(monkeypatch, tmp_path / "other" / "gone.mkv")
    broker = loop.broker()
    loop.run(broker)
    assert len(loop.catalog.failures()) == 1
    assert broker.committed() == [0]


def test_without_the_setting_an_empty_disk_fails_the_title_as_it_did(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    monkeypatch.setenv("MEDIA_ROOTS", "")
    disk.empty()
    broker = loop.broker()
    loop.run(broker)
    assert loop.catalog.failures() == [f"file missing: {disk.clip}"]


def test_a_title_already_analysed_goes_on_without_its_disk(loop: Loop, disk: Disk) -> None:
    loop.catalog.steps = dict.fromkeys(ANALYZER_STEPS, "done")
    disk.empty()
    broker = loop.broker()
    loop.run(broker)
    assert broker.committed() == [0]
    assert media.waiting() == []


def test_an_empty_library_on_a_new_installation_holds_nothing_up(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, disk: Disk
) -> None:
    # No title exists then: nothing asks for the root, so nothing waits.
    disk.clip.unlink()
    loop = Loop(monkeypatch, disk.clip)
    broker = loop.broker(events=[])
    logs = loop.run(broker)
    chapter_catalog = ChapterCatalog()
    backfill = chapter_backfill.ChapterBackfill(chapter_catalog, threading.Event(), "a")  # type: ignore[arg-type]
    captions_catalog = CaptionsCatalog()
    captions_worker = captions_backfill.CaptionsBackfill(captions_catalog, threading.Event(), "a")  # type: ignore[arg-type]
    for _ in range(3):
        assert backfill.claim_once() == 3600
        assert captions_worker.claim_once() == 3600
    assert (len(chapter_catalog.asked), captions_catalog.asked) == (3, 3)
    assert disk.looks == 0 and media.waiting() == []
    assert lines(logs, "media.waiting") == []


@pytest.mark.parametrize("detector", [subtitles, blackframe, silence])
def test_a_disk_that_goes_in_the_middle_of_a_pass_leaves_no_none(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk, detector: Any
) -> None:
    name = {subtitles: "subtitle"}.get(detector, detector.__name__.rsplit(".", 1)[1])
    runs: list[int] = []

    def detect(*_args: object) -> list[dict]:
        runs.append(1)
        if len(runs) == 1:
            disk.empty()  # what a read of a disk that went finds: nothing
            return []
        return [dict(s) for s in loop.found.found[name]]

    monkeypatch.setattr(detector, "detect", detect)
    broker = loop.broker()
    said: list[list[tuple[str, str]]] = []
    broker.stop.on_wait = lambda n: (
        said.append(loop.catalog.step_writes(name)), disk.back() if n == 2 else None)
    loop.run(broker)
    assert said[0] == [(name, "in_progress")] * len(said[0])  # no end said of it
    assert ("skipped" in [s for _n, s in loop.catalog.step_writes(name)]) == (
        name == "silence")  # silence finds nothing on the whole disk too
    assert len(runs) == 2
    assert loop.catalog.failures() == []
    assert broker.committed() == [0]


def test_a_detector_that_breaks_with_the_disk_gone_fails_no_step(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    runs: list[int] = []

    def detect(*_args: object) -> list[dict]:
        runs.append(1)
        if len(runs) == 1:
            disk.gone()
            raise OSError("it went")
        return []

    monkeypatch.setattr(blackframe, "detect", detect)
    broker = loop.broker()
    back_after(broker, disk, 2)
    loop.run(broker)
    assert "failed" not in statuses(loop.catalog)
    assert broker.committed() == [0]


def test_a_disk_that_goes_while_the_header_is_read_fails_no_chapter_step(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    runs: list[int] = []

    def detect(path: str, _duration: object) -> chapters.ChapterResult:
        runs.append(1)
        if len(runs) == 1:
            disk.gone()
            return chapters.ChapterResult(segments=[], chapters=[], read=chapters.ChapterRead(
                path=path, ok=False, error="no file to read", transient=True))
        return chapters.ChapterResult(segments=[], chapters=[])

    monkeypatch.setattr(chapters, "detect", detect)
    broker = loop.broker()
    back_after(broker, disk, 2)
    loop.run(broker)
    assert loop.catalog.chapter_writes() == [
        {"chapters": [], "read": {"path": str(disk.clip), "found": 0}}]
    assert "failed" not in statuses(loop.catalog)


def test_a_read_the_disk_failed_is_made_again_though_the_disk_is_there(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    # gone and back before anybody looked: the tool's own word tells
    runs: list[int] = []

    def detect(path: str, _duration: object) -> list[dict]:
        runs.append(1)
        if len(runs) == 1:
            media.heard(path, f"{path}: Input/output error")
        return []

    monkeypatch.setattr(blackframe, "detect", detect)
    broker = loop.broker()
    logs = loop.run(broker)
    assert len(runs) == 2
    assert "failed" not in statuses(loop.catalog)
    assert [e["said"] for e in lines(logs, "consumer.read_failed_by_disk")] == [
        f"{disk.clip}: Input/output error"]
    assert broker.committed() == [0]


def test_a_file_the_disk_keeps_failing_fails_its_step_never_skipped(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    def detect(path: str, _duration: object) -> list[dict]:
        media.heard(path, f"{path}: Input/output error")
        return []

    monkeypatch.setattr(blackframe, "detect", detect)
    broker = loop.broker()
    logs = loop.run(broker)
    assert len(lines(logs, "consumer.read_failed_by_disk")) == media.MOMENTS
    assert loop.catalog.step_writes("blackframe")[-1] == ("blackframe", "failed")
    assert ("blackframe", "skipped") not in loop.catalog.step_writes()
    assert broker.committed() == [0]


def test_a_length_the_disk_keeps_failing_holds_no_title_up(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    def of(path: str, *_args: object, **_kwargs: object) -> int:
        media.heard(path, f"{path}: Input/output error")
        return 1

    monkeypatch.setattr(length, "of", of)
    broker = loop.broker()
    logs = loop.run(broker)
    assert len(lines(logs, "consumer.read_failed_by_disk")) == media.MOMENTS
    assert loop.catalog.failures() == []
    assert broker.committed() == [0]


def test_a_done_pass_run_again_without_its_disk_writes_no_set(
    monkeypatch: pytest.MonkeyPatch, loop: Loop, disk: Disk
) -> None:
    loop.catalog.steps = {**dict.fromkeys(ANALYZER_STEPS, "done"), "blackframe": "failed"}
    loop.found.found["silence"] = [{**loop.found.found["blackframe"][0], "source": "silence"}]
    runs: list[int] = []

    def detect(*_args: object) -> list[dict]:
        runs.append(1)
        if len(runs) == 1:
            disk.empty()
            return []
        return [dict(s) for s in loop.found.found["subtitle"]]

    monkeypatch.setattr(subtitles, "detect", detect)  # done: run for its share
    broker = loop.broker(events=[retry()])
    written: list[int] = []
    broker.stop.on_wait = lambda n: (
        written.append(len(loop.catalog.segment_writes())), disk.back() if n == 2 else None)
    loop.run(broker)
    assert written[0] == 0
    [segments] = loop.catalog.segment_writes()
    assert {"tidb", "subtitle"} <= {s["source"] for s in segments}  # the done ones' too


@pytest.mark.parametrize("siblings_root", ["gone", "back"])
def test_a_sibling_on_a_disk_that_is_away_is_waited_for_not_left_out(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, disk: Disk, siblings_root: str
) -> None:
    further = tmp_path / "kids"
    further.mkdir()
    sibling = further / "other.mkv"
    monkeypatch.setenv("MEDIA_ROOTS", f"{disk.root}{os.pathsep}{further}")
    if siblings_root == "back":
        sibling.write_bytes(b"x")

    class Siblings(AwayCatalog):
        def detail(self, item_id: str) -> dict:
            path = str(sibling) if item_id == SIBLING else str(self.path)
            return {**super().detail(item_id), "path": path}

    loop = Loop(monkeypatch, disk.clip)
    loop.catalog = Siblings(disk.clip)
    loop.catalog.siblings = True
    broker = loop.broker()
    broker.stop.on_wait = lambda n: sibling.write_bytes(b"x") if n == 2 else None
    loop.run(broker)
    assert broker.stop.waited == ([media.LOOK_EVERY_S] * 2 if siblings_root == "gone" else [])
    assert loop.catalog.step_writes("chromaprint")[-1] == ("chromaprint", "done")
    assert broker.committed() == [0]


def test_a_title_removed_while_it_waits_is_let_go(loop: Loop, disk: Disk) -> None:
    disk.empty()
    broker = loop.broker()
    broker.stop.on_wait = lambda n: (
        loop.catalog.away.update(item=404) if n == 2 else None)
    loop.run(broker)
    assert broker.stop.waited == [media.LOOK_EVERY_S] * 2
    assert broker.committed() == [0]
    assert loop.found.calls == [] and loop.catalog.failures() == []


def test_a_revoked_partition_takes_its_waiting_message_with_it(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    monkeypatch.setenv("STEP_HEARTBEAT_SECONDS", "0.05")
    loop = Loop(monkeypatch, disk.clip)
    disk.empty()
    broker = loop.broker()
    revoke: list[Callable[..., None]] = []
    broker.subscribe = lambda _t, on_revoke=None: revoke.append(on_revoke)  # type: ignore[method-assign]
    written: list[int] = []

    def on_wait(n: int) -> None:
        if n == 1:
            revoke[0](broker, [])
            broker.position = 1  # another replica's now
            written.append(len(loop.catalog.step_writes()))
            time.sleep(0.2)
            written.append(len(loop.catalog.step_writes()))

    broker.stop.on_wait = on_wait
    loop.run(broker)
    assert written[0] == written[1]


# --- the detectors' own reads ----------------------------------------------


def tool(monkeypatch: pytest.MonkeyPatch, module: Any, stderr: str, code: int = 0) -> None:
    def run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess:
        if code and kwargs.get("check"):
            raise subprocess.CalledProcessError(code, cmd, "", stderr)
        return subprocess.CompletedProcess(cmd, code, "{}", stderr)

    monkeypatch.setattr(module.subprocess, "run", run)


@pytest.mark.parametrize("said", [
    "{path}: Input/output error",
    "{path}: Stale file handle",
    "{path}: Transport endpoint is not connected",
    "{path}: No such file or directory",
])
@pytest.mark.parametrize("read", [
    lambda p: silence.detect(p, 2_600_000),
    lambda p: blackframe.detect(p, 2_600_000),
    lambda p: subtitles._first_text_subtitle_stream(p),
    lambda p: length.probe(p),
], ids=["silence", "blackframe", "subtitle", "length"])
def test_a_tool_that_says_the_disk_failed_is_no_result(
    monkeypatch: pytest.MonkeyPatch, disk: Disk, read: Any, said: str
) -> None:
    for module in (silence, blackframe, subtitles, length):
        tool(monkeypatch, module, said.format(path=disk.clip))
    with pytest.raises(media.Interrupted):
        read(str(disk.clip))


def test_a_subtitle_probe_and_extract_that_fail_for_the_disk_are_no_result(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    tool(monkeypatch, subtitles, f"{disk.clip}: Input/output error", code=1)
    with pytest.raises(media.Interrupted):
        subtitles._first_text_subtitle_stream(str(disk.clip))
    monkeypatch.setattr(subtitles, "_first_text_subtitle_stream", lambda _p: 2)
    with pytest.raises(media.Interrupted):
        subtitles.detect(str(disk.clip), 2_600_000)


def test_what_a_file_says_of_itself_is_no_failure_of_the_disk(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    about = (f"Input #0, matroska,webm, from '{disk.clip}':\n"
             "    title           : Input/output error\n"
             "      title         : Stale file handle\n"
             "[alsa] cannot open: No such file or directory\n")
    tool(monkeypatch, silence, about)
    assert silence.detect(str(disk.clip), 2_600_000) == []


def test_chromaprint_hears_of_the_disk_from_its_ffmpeg(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    class Proc:
        def __init__(self, cmd: list[str], **kwargs: Any) -> None:
            self.stdout, self.returncode = None, 0
            if cmd[0] == "ffmpeg":
                kwargs["stderr"].write(f"{disk.clip}: Input/output error\n".encode())

        def communicate(self, timeout: float) -> tuple[bytes, bytes]:
            return b'{"fingerprint": [1]}', b""

        def wait(self, timeout: float) -> int:
            return 0

    monkeypatch.setattr(chromaprint.subprocess, "Popen", Proc)
    with pytest.raises(media.Interrupted):
        chromaprint._fingerprint(str(disk.clip), 0, 10)


# --- the backfills and the pictures ----------------------------------------


def chapter_read(path: str, **kw: Any) -> chapters.ChapterRead:
    return chapters.ChapterRead(path=path, **{"ok": True, **kw})


def chapter_worker(catalog: ChapterCatalog) -> chapter_backfill.ChapterBackfill:
    return chapter_backfill.ChapterBackfill(catalog, threading.Event(), "a")  # type: ignore[arg-type]


@pytest.mark.parametrize("when", ["before", "during", "during, without a chapter"])
def test_a_chapter_read_without_its_disk_is_given_back_never_reported(
    monkeypatch: pytest.MonkeyPatch, disk: Disk, when: str
) -> None:
    catalog = ChapterCatalog(*[{"items": [chapter_job(str(disk.clip))]}] * 2)
    backfill = chapter_worker(catalog)

    def read(path: str, **_kwargs: Any) -> chapters.ChapterRead:
        if when != "before":
            disk.empty()
        return chapter_read(path, ok=when == "during, without a chapter",
                            error=None if "without" in when else "no file to read")

    monkeypatch.setattr(chapters, "read", read)
    if when == "before":
        disk.empty()
    backfill.claim_once()
    assert (catalog.put, catalog.failed, catalog.released) == ([], [], [("m1", "tok-1")])
    # nothing more is claimed until the disk is back
    assert backfill.claim_once() == media.LOOK_EVERY_S
    assert len(catalog.asked) == 1
    disk.back()
    monkeypatch.setattr(chapters, "read", lambda path, **_k: chapter_read(path))
    backfill.claim_once()
    assert (len(catalog.asked), len(catalog.put)) == (2, 1)


def test_a_chapter_read_the_disk_keeps_failing_is_reported_as_it_was(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    error = f"ffprobe exited 1: {disk.clip}: Input/output error"
    monkeypatch.setattr(chapters, "read", lambda path, **_k: chapter_read(
        path, ok=False, error=error, transient=True))
    catalog = ChapterCatalog(*[{"items": [chapter_job(str(disk.clip))]}] * 4)
    backfill = chapter_worker(catalog)
    for _ in range(4):
        backfill.claim_once()
    assert (len(catalog.released), len(catalog.failed)) == (media.MOMENTS, 1)


class CaptionsCatalog:
    def __init__(self, *claims: CaptionsClaim) -> None:
        self.claims = list(claims)
        self.asked = 0
        self.reported: list[captions.CaptionsRead] = []
        self.released: list[str] = []

    def claim_captions(self, *_args: object, **_kwargs: object) -> CaptionsClaim:
        self.asked += 1
        return self.claims.pop(0) if self.claims else CaptionsClaim(
            idle="done", retry_after_s=3600)

    def report_captions(self, _job: CaptionsJob, read: captions.CaptionsRead) -> int:
        self.reported.append(read)
        return 200

    def release_captions(self, job: CaptionsJob, reason: str, _seconds: int | None = None) -> bool:
        assert reason == "away"
        self.released.append(job.source_id)
        return True


def captions_claim(path: Path) -> CaptionsClaim:
    return CaptionsClaim(jobs=[CaptionsJob(source_id="s1", path=str(path), token="t")])


@pytest.mark.parametrize("when", ["before", "during", "during, showing none"])
def test_a_captions_read_without_its_disk_is_given_back_never_none(
    monkeypatch: pytest.MonkeyPatch, disk: Disk, when: str
) -> None:
    catalog = CaptionsCatalog(captions_claim(disk.clip), captions_claim(disk.clip))
    backfill = captions_backfill.CaptionsBackfill(catalog, threading.Event(), "a")  # type: ignore[arg-type]

    def read(path: str, **_kwargs: Any) -> captions.CaptionsRead:
        if when != "before":
            disk.empty()
        none = when == "during, showing none"
        return captions.CaptionsRead(path=path, ok=none, captions=False if none else None,
                                     probe="7.1", error=None if none else "no file to read")

    monkeypatch.setattr(captions, "read", read)
    if when == "before":
        disk.empty()
    backfill.claim_once()
    assert (catalog.reported, catalog.released) == ([], ["s1"])
    assert backfill.claim_once() == media.LOOK_EVERY_S
    assert catalog.asked == 1
    disk.back()
    monkeypatch.setattr(captions, "read", lambda path, **_k: captions.CaptionsRead(
        path=path, ok=True, captions=False, probe="7.1"))
    backfill.claim_once()
    assert [r.captions for r in catalog.reported] == [False]


def test_a_captions_read_the_disk_failed_is_read_again(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    reads = [captions.CaptionsRead(path=str(disk.clip), ok=False, probe="7.1", transient=True,
                                   error=f"its header probe said: {disk.clip}: Stale file handle"),
             captions.CaptionsRead(path=str(disk.clip), ok=True, captions=False, probe="7.1")]
    monkeypatch.setattr(captions, "read", lambda *_a, **_k: reads.pop(0))
    catalog = CaptionsCatalog(captions_claim(disk.clip), captions_claim(disk.clip))
    backfill = captions_backfill.CaptionsBackfill(catalog, threading.Event(), "a")  # type: ignore[arg-type]
    backfill.claim_once()
    backfill.claim_once()
    assert (catalog.released, [r.captions for r in catalog.reported]) == (["s1"], [False])


class PictureCatalog(Catalog):
    def __init__(self, path: Path, *claims: dict) -> None:
        super().__init__(path, {})
        self.claims = list(claims)
        self.asked = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/picture/claim":
            self.asked += 1
            claim = self.claims.pop(0) if self.claims else {
                "items": [], "retryAfterSeconds": 3600}
            return httpx.Response(200, json=claim)
        return super().__call__(request)


def picture_worker(catalog: Catalog, stop: threading.Event | None = None) -> pictures.PictureWorker:
    client = KatalogClient(BASE, f"{BASE}/token", "worker", "not-a-secret")
    client._http = httpx.Client(transport=httpx.MockTransport(catalog))
    return pictures.PictureWorker(client, stop or threading.Event(), "a")


def picture_job(path: Path, **kw: Any) -> dict:
    return {"items": [{"kind": "item", "id": ITEM, "path": str(path), "token": "t", **kw}]}


def measured(path: str, **kw: Any) -> picture.Measurement:
    return picture.Measurement(path=path, **kw)


@pytest.mark.parametrize("when", ["before", "during", "at its deadline, on the last run"])
def test_a_claimed_picture_without_its_disk_is_given_back_never_unreadable(
    monkeypatch: pytest.MonkeyPatch, disk: Disk, when: str
) -> None:
    def measure(path: str, *_args: object, **_kwargs: object) -> picture.Measurement:
        disk.empty()
        return measured(path, error="the file can't be opened",
                        interrupted=when.startswith("at"))

    monkeypatch.setattr(picture, "measure", measure)
    claim = picture_job(disk.clip, last=when.startswith("at"))
    catalog = PictureCatalog(disk.clip, claim, claim)
    backfill = picture_worker(catalog)
    if when == "before":
        disk.empty()
    backfill.claim_once()
    assert catalog.picture_writes() == [{"released": True, "path": str(disk.clip), "token": "t"}]
    assert backfill.claim_once() == media.LOOK_EVERY_S
    assert catalog.asked == 1
    disk.back()
    monkeypatch.setattr(picture, "measure", lambda path, *_a, **_k: measured(path))
    backfill.claim_once()
    assert (catalog.asked, len(catalog.picture_writes())) == (2, 2)


def test_a_claimed_picture_the_disk_failed_is_given_back(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    monkeypatch.setattr(picture, "measure", lambda path, *_a, **_k: measured(
        path, error="the file can't be opened: [Errno 5] Input/output error"))
    catalog = PictureCatalog(disk.clip, picture_job(disk.clip))
    picture_worker(catalog).claim_once()
    assert [w.get("released") for w in catalog.picture_writes()] == [True]


@pytest.mark.parametrize("when", ["before", "during"])
def test_the_passs_picture_waits_for_its_disk_and_is_measured_then(
    monkeypatch: pytest.MonkeyPatch, disk: Disk, when: str
) -> None:
    monkeypatch.setattr(media, "LOOK_EVERY_S", 0.01)
    runs: list[str] = []

    def measure(path: str, *_args: object, **_kwargs: object) -> picture.Measurement:
        runs.append(path)
        if when == "during" and len(runs) == 1:
            disk.empty()
            return measured(path, error="the file can't be opened")
        return measured(path)

    monkeypatch.setattr(picture, "measure", measure)
    catalog = PictureCatalog(disk.clip)
    stop = threading.Event()
    w = picture_worker(catalog, stop)
    if when == "before":
        disk.empty()
    w.submit(worker.ClaimedItem(id=ITEM, type="movie", title="Clip", year=None,
                                duration_ms=None, path=str(disk.clip)))
    thread = threading.Thread(target=w.run, daemon=True)
    thread.start()
    time.sleep(0.2)
    assert catalog.picture_writes() == []
    assert catalog.asked == 1  # the next claim is at its own time
    disk.back()
    deadline = time.monotonic() + 5
    while not catalog.picture_writes():
        assert time.monotonic() < deadline
        time.sleep(0.01)
    stop.set()
    thread.join(5)
    assert [w.get("error") for w in catalog.picture_writes()] == [None]


def test_the_packaging_of_a_title_waits_for_its_disk(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    for key in ("KATALOG_API_URL", "OIDC_TOKEN_URL", "OIDC_CLIENT_ID", "OIDC_CLIENT_SECRET"):
        monkeypatch.setenv(key, "http://catalog.test")
    for key in ("CHAPTER_BACKFILL", "CAPTIONS_BACKFILL", "PICTURE_AREA", "PICTURE_BACKFILL"):
        monkeypatch.setenv(key, "false")
    monkeypatch.setattr(media, "LOOK_EVERY_S", 0.01)
    monkeypatch.setattr(main, "run_event_consumer", lambda **_kwargs: None)
    monkeypatch.setattr(main, "_configure_logging", lambda: None)
    monkeypatch.setattr(main.signal, "signal", lambda *_args: None)
    packaged: list[str] = []
    monkeypatch.setattr(main, "package_item", lambda _id, src, **_k: packaged.append(src))
    monkeypatch.setattr(KatalogClient, "get_item", lambda *_a: worker.ClaimedItem(
        id=ITEM, type="movie", title="Clip", year=None, duration_ms=None, path=str(disk.clip)))
    disk.empty()

    def serve(app: Any, **_kwargs: object) -> None:
        routes = {r.path: r.endpoint for r in app.routes if "POST" in r.methods}
        routes["/api/package/{item_id}"](ITEM)
        time.sleep(0.3)
        assert packaged == []
        disk.back()
        deadline = time.monotonic() + 5
        while not packaged:
            assert time.monotonic() < deadline
            time.sleep(0.01)

    monkeypatch.setattr(main.uvicorn, "run", serve)
    main.main()
    assert packaged == [str(disk.clip)]
