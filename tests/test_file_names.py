"""A catalog that names files by volume and path (zaentrum#946), against this analyzer's
own mount table: the share is mounted at another place than any catalog's, each pass and
backfill opens the files it opened before, and what goes back is names.

test_one_storage_golden.py holds the run with a catalog that sends no names."""

from __future__ import annotations

import json
import os
import tempfile
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import structlog
from test_one_storage_golden import (
    DEADLINE,
    EPISODE,
    GOLDEN,
    MOVIE,
    SCENARIOS,
    SIBLING,
    World,
)

from analyzer import apart, main, media, mounts, pictures, storage, worker
from analyzer.pipelines import chapters, picture

HEADER = {"Zaentrum-File-Names": "1"}
# Where the older catalog, which sends full paths, has the library.
CATALOG = "/srv/catalog"


def named(body: Any, root: str, volume: str = "media") -> Any:
    """`body` as a catalog that names files answers it: every path below `root` a name of
    `volume`."""
    if isinstance(body, dict):
        return {k: named(v, root, volume) for k, v in body.items()}
    if isinstance(body, list):
        return [named(v, root, volume) for v in body]
    if isinstance(body, str) and (body == root or body.startswith(root + "/")):
        return f"{volume}:/{body[len(root) + 1:]}"
    return body


class NamedWorld(World):
    """The golden test's world, its catalog answering with names. `katalog` is the first
    volume here and `away` the second, which is not there."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        super().__init__(tmp_path, monkeypatch)
        self.asked: list[str | None] = []
        self.claimed: dict[str, str] = {}       # the file of each title handed out
        self.back = False                       # the catalog is the older release now
        self.record_answer: tuple[int, str] | None = None   # what a record's read says then
        self.settings_status: int | None = None     # and what the settings answer then
        # Several storages, and the running step's room taken: a record's read is refused.
        self.full = False
        self.records: list[bool] = []           # of each read of a record: whether it was full

    def _answer(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/token":
            return super()._answer(request)
        self.asked.append(request.headers.get("Zaentrum-File-Names"))
        answer = super()._answer(request)
        parts = request.url.path.strip("/").split("/")
        record = request.method == "GET" and parts[:2] == ["api", "analyze"] and len(parts) == 4
        settings = request.method == "GET" and parts == ["api", "settings"]
        if record:
            self.records.append(self.full)
            if self.full:
                return httpx.Response(503, json={"reason": "no-room"}, headers=HEADER)
        if settings:
            if self.back and self.settings_status:
                return httpx.Response(self.settings_status)
            answer = httpx.Response(200, json={})
        if request.method == "POST" and parts[-1] == "claim":
            self.claimed.update((job.get("id") or job["itemId"], job["path"])
                                for job in self.claims[parts[1]]["items"])
        elif record and answer.status_code == 404 and parts[-1] in self.claimed:
            # a title handed out has its record, which a report to a rolled-back
            # catalog reads
            answer = httpx.Response(200, json={"id": parts[-1],
                                               "path": self.claimed[parts[-1]]})
        if self.back and record and self.record_answer:
            return httpx.Response(self.record_answer[0], text=self.record_answer[1])
        if request.method == "PUT" or request.url.path.endswith("/steps") \
                or answer.status_code != 200:
            return answer
        if self.back:
            return httpx.Response(200, content=answer.content.replace(
                str(self.lib).encode(), CATALOG.encode()))
        body = named(json.loads(answer.content), str(self.lib))
        body = named(body, str(self.tmp / "away"), "far")
        return httpx.Response(200, json=body, headers=HEADER)


@pytest.fixture(autouse=True)
def _clean(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.delenv("MEDIA_VOLUMES", raising=False)
    monkeypatch.setattr(mounts, "_said", threading.local())
    monkeypatch.setattr(mounts, "_last", False)
    yield
    structlog.reset_defaults()


def _listen(w: World) -> None:
    main._configure_logging()
    before = structlog.get_config()
    kept = [p for p in before["processors"][:-1]
            if not isinstance(p, structlog.processors.TimeStamper)]

    def keep(_logger: Any, _method: str, ev: dict) -> dict:
        ev.pop("exc_info", None)
        w.said.append(["log", json.loads(json.dumps(ev, default=str))])
        raise structlog.DropEvent

    structlog.configure(processors=[*kept, keep], wrapper_class=before["wrapper_class"])


def _world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: type[World]) -> World:
    monkeypatch.setenv("MEDIA_VOLUMES",
                       f"media={tmp_path / 'katalog'},far={tmp_path / 'away'}")
    w = kind(tmp_path, monkeypatch)
    _listen(w)
    return w


def _names_a_file(url: str, body: dict) -> bool:
    parts = url.strip("/").split("/")
    if parts[:3] == ["api", "chapters", "items"]:
        return "read" in body
    return parts[:2] == ["api", "picture"] and not body.get("released")


def _by_names(entries: list) -> list:
    """What the golden file holds, with the names a catalog that answers with names hears
    and the log writes, and the catalog's settings asked before each report that names a
    file. A pipeline is still given this container's paths."""
    out = []
    for entry in entries:
        if entry[0] in ("request", "log"):
            text = json.dumps(entry)
            for root, volume in (("{tmp}/katalog", "media"), ("{tmp}/away", "far")):
                text = text.replace(f"{root}/", f"{volume}:/").replace(root, f"{volume}:/")
            entry = json.loads(text)
        if entry[0] == "request" and entry[1] == "PUT" and _names_a_file(entry[2], entry[3]):
            out.append(["request", "GET", "/api/settings", None])
        out.append(entry)
    return out


@pytest.mark.parametrize("scenario", SCENARIOS, ids=[s.__name__ for s in SCENARIOS])
def test_names_make_the_same_run_and_come_back_as_names(
    scenario: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, NamedWorld)
    scenario(w, monkeypatch)
    said = json.loads(w.text())
    golden = json.loads(GOLDEN.read_text())[scenario.__name__]
    assert said == _by_names(golden)
    assert w.asked and set(w.asked) == {"1"}                # every request asks for names
    spoken = json.dumps([e for e in w.said if e[0] in ("request", "log")], default=str)
    assert f"{w.lib}/" not in spoken                        # no path of this container


@pytest.mark.parametrize("scenario", SCENARIOS, ids=[s.__name__ for s in SCENARIOS])
def test_an_answer_without_the_header_is_used_as_before_with_a_table(
    scenario: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, World)
    scenario(w, monkeypatch)
    assert json.loads(w.text()) == json.loads(GOLDEN.read_text())[scenario.__name__]


# ------------------------------------------- what can't be opened

def _steps_said(w: World) -> dict[str, dict]:
    """The last report of each step that is no running one."""
    said = {}
    for e in w.said:
        if e[0] == "request" and e[1] == "PUT" and "/steps/" in e[2]:
            if e[3]["status"] != "in_progress":
                said[e[2].rsplit("/", 1)[1]] = e[3]
    return said


def _refused(w: World, monkeypatch: pytest.MonkeyPatch, path: str) -> dict[str, dict]:
    """A movie's event over a record that names `path`: nothing is opened or sent on."""
    w.steps = {name: "pending" for name in ("tidb", "chapter", "subtitle", "blackframe",
                                            "silence")}
    w.items[MOVIE] = w.item(MOVIE, path)
    w.consume(monkeypatch, MOVIE)
    assert not [e for e in w.said if e[0] in ("open", "event")]
    assert ["committed", [0]] in w.said
    return _steps_said(w)


def _all(said: dict[str, dict], report: dict) -> bool:
    return len(said) == 5 and all(body == report for body in said.values())


@pytest.mark.parametrize("volumes", [None, "media={lib}"], ids=["default-table", "own-table"])
def test_a_volume_this_analyzer_has_not_got_waits(
    volumes: str | None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, NamedWorld)
    if volumes is None:
        monkeypatch.delenv("MEDIA_VOLUMES")
    else:
        monkeypatch.setenv("MEDIA_VOLUMES", volumes.format(lib=w.lib))
    said = _refused(w, monkeypatch, "fast:/movies/7a/original.mkv")
    assert _all(said, {"status": "pending", "details": "waits_for=not-mounted:fast"}), said


def test_a_volume_whose_folder_is_gone_is_away(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, NamedWorld)
    monkeypatch.setenv("MEDIA_VOLUMES", f"media={w.lib},fast={tmp_path / 'gone'}")
    said = _refused(w, monkeypatch, "fast:/movies/7a/original.mkv")
    assert _all(said, {"status": "pending", "details": "waits_for=storage-away"}), said


@pytest.mark.parametrize("name", ["media:/../original.mkv", "original.mkv"])
def test_a_name_that_is_none_fails_the_title(
    name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, NamedWorld)
    _refused(w, monkeypatch, name)
    [fail] = [e[3] for e in w.said if e[0] == "request" and e[2].endswith("/fail")]
    assert fail == {"reason": "worker record: a name in it is not a file's name (malformed)",
                    "reasonCode": "other"}


def test_a_name_that_leads_out_of_the_volumes_fails_the_title(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, NamedWorld)
    elsewhere = tmp_path / "elsewhere.mkv"
    elsewhere.write_bytes(b"not the library's")
    os.symlink(elsewhere, w.lib / "out.mkv")
    _refused(w, monkeypatch, "media:/out.mkv")
    [fail] = [e[3] for e in w.said if e[0] == "request" and e[2].endswith("/fail")]
    assert fail == {"reason": "worker record: a name in it leads out of the volumes this "
                              "analyzer reads (outside)", "reasonCode": "other"}


@pytest.mark.parametrize("path, left_out", [
    ("fast:/s/original.mkv", "chromaprint.siblings_away"),
    ("media:/../original.mkv", "chromaprint.sibling_left_out"),
])
def test_a_sibling_that_cannot_be_opened_is_not_compared(
    path: str, left_out: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, NamedWorld)
    w.items[EPISODE] = w.item(EPISODE, w.episode, "episode")
    w.items[SIBLING] = w.item(SIBLING, path, "episode")
    w.siblings = [SIBLING]
    w.consume(monkeypatch, EPISODE)
    assert not [e for e in w.said if e[0] == "open" and e[1] == "chromaprint"]
    assert [e for e in w.said if e[0] == "log" and e[1]["event"] == left_out]
    assert [e for e in w.said if e[0] == "event"]           # the episode itself is analyzed


def _leads_out(w: World) -> None:
    """A link in the library to a file of no volume."""
    elsewhere = w.tmp / "elsewhere.mkv"
    elsewhere.write_bytes(b"not the library's")
    os.symlink(elsewhere, w.lib / "out.mkv")


@pytest.mark.parametrize("scenario", ["chapters", "captions", "picture"])
@pytest.mark.parametrize("path, waits, why", [
    ("fast:/movies/7a/original.mkv", True, ""),
    ("media:/../original.mkv", False, "not a file's name (malformed)"),
    ("media:/out.mkv", False, "leads out of the volumes"),     # only the disk says so
])
def test_a_claimed_title_that_cannot_be_opened(
    scenario: str, path: str, waits: bool, why: str, tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Given back where the volume is not mounted here, and the next claim is not made at
    once; reported with the reason where the name is none. Nothing is opened."""
    w = _world(tmp_path, monkeypatch, NamedWorld)
    _leads_out(w)
    job = {"id": MOVIE, "itemId": MOVIE, "kind": "item", "type": "movie", "sourceId": "s1",
           "path": path, "durationMs": 60_000, "token": "t1", "packets": 48}
    w.claims[scenario] = {"items": [job], "deadline": "2099-01-01T00:00:00Z"}
    wait = _claim(w, scenario, monkeypatch)
    assert not [e for e in w.said if e[0] == "open"]
    [put] = [e[3] for e in w.said if e[0] == "request" and e[1] == "PUT"]
    said = json.dumps(put)
    assert put["token"] == "t1" and str(tmp_path) not in said
    if waits:
        assert put["released"] is True and wait >= media.LOOK_EVERY_S
    else:
        assert "released" not in put
        assert why in said


def _claim(w: World, scenario: str, monkeypatch: pytest.MonkeyPatch) -> float:
    from analyzer import captions_backfill, chapter_backfill
    from analyzer.pipelines import captions

    stop = threading.Event()
    if scenario == "chapters":
        return chapter_backfill.ChapterBackfill(w.client, stop, "analyzer-0").claim_once()
    if scenario == "picture":
        return pictures.PictureWorker(w.client, stop, "analyzer-0").claim_once()
    monkeypatch.setattr(captions, "probe",
                        lambda _p: SimpleNamespace(name="ffprobe version 7.1"))
    return captions_backfill.CaptionsBackfill(
        w.client, stop, "analyzer-0", ffprobe="ffprobe", ffmpeg="ffmpeg").claim_once()


# ------------------------------------------- the table and the record

def test_the_record_is_turned_into_paths_where_it_is_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, World)
    monkeypatch.setenv("MEDIA_VOLUMES", "media=/srv/a,fast=/srv/b")
    record = {**w.item(MOVIE, "fast:/movies/7a/original.mkv"),
              "library": {"storage": {"root": "fast:/", "id": "s", "platform": "p"}}}
    item = w.client._item_from_json(record, httpx.Headers(HEADER))
    assert item.path == "/srv/b/movies/7a/original.mkv"
    assert item.storage == {"root": "/srv/b", "id": "s", "platform": "p"}
    assert item.named and item.fault is None
    assert item.opened == ("fast:/movies/7a/original.mkv",)


def test_a_volume_of_the_default_table_without_its_folder_is_said_so_at_the_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Known where the record is read, so that a sibling on it, which no run checks on the
    disk, is not opened either."""
    w = _world(tmp_path, monkeypatch, World)
    monkeypatch.delenv("MEDIA_VOLUMES")
    item = w.client._item_from_json(w.item(MOVIE, "fast:/movies/7a/original.mkv"),
                                    httpx.Headers(HEADER))
    assert item.fault == ("not-mounted", "fast")


def test_of_two_volumes_that_hold_a_path_the_named_one_is_opened(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, World)
    other = tmp_path / "other"
    relative = w.movie.relative_to(w.lib)
    (other / relative).parent.mkdir(parents=True)
    (other / relative).write_bytes(b"of the other volume")
    monkeypatch.setenv("MEDIA_VOLUMES", f"media={other},fast={w.lib}")
    monkeypatch.setenv("MEDIA_ROOTS", f"{w.lib}:{other}")
    w.items[MOVIE] = w.item(MOVIE, f"fast:/{relative}")
    answer = w._answer

    def names(request: httpx.Request) -> httpx.Response:
        got = answer(request)
        got.headers.update(HEADER)
        return got

    w.client._http = httpx.Client(transport=httpx.MockTransport(names))
    w.consume(monkeypatch, MOVIE)
    opened = {p for e in w.said if e[0] == "open" for p in e[2:]}
    assert opened == {str(w.movie)}


def test_a_name_that_leads_out_is_refused_in_a_pass_of_its_own_too(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A title on a storage of several: the disk is asked in the pass's process, and its
    answer comes back to the loop."""
    monkeypatch.setattr(apart, "START_METHOD", "fork")
    monkeypatch.setattr(apart, "_lingering", {})
    monkeypatch.setattr(storage, "_looks", {})
    monkeypatch.setattr(storage, "_right", {})
    w = _world(tmp_path, monkeypatch, NamedWorld)
    (w.lib / storage.MARK).write_text(json.dumps(
        {"platform": "p", "storage": "s", "name": "media"}))
    elsewhere = tmp_path / "elsewhere.mkv"
    elsewhere.write_bytes(b"not the library's")
    os.symlink(elsewhere, w.lib / "out.mkv")
    w.steps = {name: "pending" for name in ("tidb", "chapter", "subtitle", "blackframe",
                                            "silence")}
    w.items[MOVIE] = {**w.item(MOVIE, w.lib / "out.mkv"), "library": {"storage": {
        "id": "s", "name": "media", "platform": "p", "root": str(w.lib)}}}
    w.consume(monkeypatch, MOVIE)
    [fail] = [e[3] for e in w.said if e[0] == "request" and e[2].endswith("/fail")]
    assert "leads out of the volumes" in fail["reason"]
    assert not [e for e in w.said if e[0] in ("open", "event")]


# ------------------------------------------- a catalog rolled back meanwhile

def _turns_at(w: World, monkeypatch: pytest.MonkeyPatch, module: Any, name: str,
              what: str) -> None:
    """While the file is read the catalog goes back to the release before names (`what`
    "back"), or its storage fills ("full")."""
    real = getattr(module, name)

    def then(*args: Any, **kwargs: Any) -> Any:
        out = real(*args, **kwargs)
        setattr(w, what, True)
        return out

    monkeypatch.setattr(module, name, then)


REPORTS = ("event", "event-failed", "backfill", "backfill-failed", "picture-pass",
           "picture-claim")


def _read_and_report(w: World, monkeypatch: pytest.MonkeyPatch, how: str,
                     turns: str = "back") -> None:
    if how.startswith("event"):
        w.header_fails = how == "event-failed"
        w.items[MOVIE] = w.item(MOVIE, w.movie)
        _turns_at(w, monkeypatch, chapters, "detect", turns)
        w.consume(monkeypatch, MOVIE)
    elif how.startswith("backfill"):
        w.header_fails = how == "backfill-failed"
        _turns_at(w, monkeypatch, chapters, "read", turns)
        w.claims["chapters"] = {"items": [{
            "id": MOVIE, "type": "movie", "path": str(w.movie), "sourceId": "s1",
            "durationMs": 60_000, "token": "t1"}], "deadline": DEADLINE}
        _claim(w, "chapters", monkeypatch)
    elif how == "picture-pass":
        w.items[MOVIE] = w.item(MOVIE, w.movie)
        pw = pictures.PictureWorker(w.client, threading.Event(), "analyzer-0")
        w.consume(monkeypatch, MOVIE, pw.submit)
        _turns_at(w, monkeypatch, picture, "measure", turns)
        pw.measure_pass(pw._queue.get_nowait())
    else:
        _turns_at(w, monkeypatch, picture, "measure", turns)
        w.claims["picture"] = {"items": [{
            "kind": "item", "id": MOVIE, "itemId": MOVIE, "type": "movie",
            "path": str(w.movie), "durationMs": 60_000, "token": "t1"}], "deadline": DEADLINE}
        _claim(w, "picture", monkeypatch)


def _paths_reported(w: World, how: str) -> list[str]:
    out = []
    for e in w.said:
        if e[0] != "request" or e[1] != "PUT":
            continue
        if how.startswith("picture"):
            if e[2].startswith("/api/picture/") and "path" in e[3]:
                out.append(e[3]["path"])
        elif e[2].startswith("/api/chapters/items/") and "read" in e[3]:
            out.append(e[3]["read"]["path"])
    return out


@pytest.mark.parametrize("how", REPORTS)
def test_a_catalog_rolled_back_while_a_file_is_read_is_told_its_own_path(
    how: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A report of a file in the form the catalog speaks when it is made: its settings say
    that it has no names any more, and the record gives its spelling."""
    w = _world(tmp_path, monkeypatch, NamedWorld)
    _read_and_report(w, monkeypatch, how)
    assert w.back
    assert _paths_reported(w, how) == [f"{CATALOG}/{w.movie.relative_to(w.lib)}"]


@pytest.mark.parametrize("answer", [(503, ""), (200, "no record"), (404, "")],
                         ids=["away", "no-record", "gone"])
@pytest.mark.parametrize("how", REPORTS)
def test_no_path_is_reported_while_the_record_says_nothing(
    how: str, answer: tuple[int, str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The form is never guessed: a record that can't be read, or is gone, sends nothing.
    A message of the analyze pass waits for one that can't be read."""
    w = _world(tmp_path, monkeypatch, NamedWorld)
    w.record_answer = answer
    monkeypatch.setattr(worker, "CATALOG_PAUSE_SECONDS", 0)
    _read_and_report(w, monkeypatch, how)
    assert w.back
    assert _paths_reported(w, how) == []
    if how == "event" and answer[0] != 404:
        assert ["committed", []] in w.said
        assert (_steps_said(w).get("chapter") or {}).get("status") != "failed"


@pytest.mark.parametrize("status", [503, 500, 403, 400])
@pytest.mark.parametrize("how", REPORTS)
def test_no_path_is_reported_while_the_settings_say_nothing(
    how: str, status: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, NamedWorld)
    w.settings_status = status
    monkeypatch.setattr(worker, "CATALOG_PAUSE_SECONDS", 0)
    _read_and_report(w, monkeypatch, how)
    assert w.back
    assert _paths_reported(w, how) == []
    if how == "event":
        assert ["committed", []] in w.said
        assert (_steps_said(w).get("chapter") or {}).get("status") != "failed"


def test_a_catalog_without_settings_says_no_names_of_a_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, NamedWorld)
    w.settings_status = 404
    _read_and_report(w, monkeypatch, "backfill")
    assert _paths_reported(w, "backfill") == [f"{CATALOG}/{w.movie.relative_to(w.lib)}"]


@pytest.mark.parametrize("how", REPORTS)
def test_a_report_asks_for_no_record_though_its_storage_has_filled(
    how: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A read of the record would ask for the room of the step that runs: a report that
    names a file goes out at once, with names, without one."""
    w = _world(tmp_path, monkeypatch, NamedWorld)
    _read_and_report(w, monkeypatch, how, turns="full")
    assert w.full and not any(w.records)
    assert _paths_reported(w, how) == [f"media:/{w.movie.relative_to(w.lib)}"]


# ------------------------------------------- where the disk is asked, and the log

def _analyzed(w: World, path: str) -> None:
    """A movie whose passes are done: its event runs none of them."""
    w.steps = {name: "done" for name in worker.ANALYZER_STEPS}
    w.items[MOVIE] = w.item(MOVIE, path)


def test_an_analyzed_title_that_cannot_be_opened_is_not_handed_to_the_picture_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, NamedWorld)
    _analyzed(w, "fast:/movies/7a/original.mkv")
    handed: list[Any] = []
    w.consume(monkeypatch, MOVIE, handed.append)
    assert ["committed", [0]] in w.said
    assert not handed


def test_the_picture_pass_asks_the_disk_before_it_measures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, NamedWorld)
    _leads_out(w)
    _analyzed(w, "media:/out.mkv")
    pw = pictures.PictureWorker(w.client, threading.Event(), "analyzer-0")
    w.consume(monkeypatch, MOVIE, pw.submit)
    pw.measure_pass(pw._queue.get_nowait())
    assert not [e for e in w.said if e[0] == "open"]
    assert not [e for e in w.said if e[0] == "request" and e[1] == "PUT"]
    assert [e for e in w.said if e[0] == "log" and e[1]["event"] == "picture.name_refused"]


def test_a_packaging_asked_for_a_name_that_leads_out_opens_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _world(tmp_path, monkeypatch, NamedWorld)
    _leads_out(w)
    w.items[MOVIE] = w.item(MOVIE, "media:/out.mkv")
    for key in ("KATALOG_API_URL", "OIDC_TOKEN_URL", "OIDC_CLIENT_ID", "OIDC_CLIENT_SECRET"):
        monkeypatch.setenv(key, "http://catalog.test")
    for key in ("CHAPTER_BACKFILL", "CAPTIONS_BACKFILL", "PICTURE_AREA", "PICTURE_BACKFILL"):
        monkeypatch.setenv(key, "false")
    monkeypatch.setattr(main, "KatalogClient", lambda **_kwargs: w.client)
    monkeypatch.setattr(main, "run_event_consumer", lambda **_kwargs: None)
    monkeypatch.setattr(main, "_configure_logging", lambda: None)
    monkeypatch.setattr(main.signal, "signal", lambda *_args: None)
    monkeypatch.setattr(main, "finished_package", lambda *_args: None)
    monkeypatch.setattr(main, "package_status", lambda _item_id: {})
    packaged: list[tuple] = []
    monkeypatch.setattr(main, "package_item", lambda *args, **_kwargs: packaged.append(args))

    def serve(app: Any, **_kwargs: object) -> None:
        post, status = (next(r.endpoint for r in app.routes
                             if getattr(r, "path", "") == "/api/package/{item_id}"
                             and method in r.methods) for method in ("POST", "GET"))
        assert post(MOVIE)["state"] == "queued"
        deadline = time.monotonic() + 5
        while status(MOVIE)["queued"]:
            assert time.monotonic() < deadline
            time.sleep(0.01)

    monkeypatch.setattr(main.uvicorn, "run", serve)
    main.main()
    assert not packaged
    assert [e for e in w.said if e[0] == "log" and e[1]["event"] == "packager.name_refused"]


def test_the_process_of_a_pass_of_its_own_writes_names_in_its_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """It read no record itself: it is told whether the one it works on holds names."""
    w = _world(tmp_path, monkeypatch, NamedWorld)
    item = w.client._item_from_json(w.item(MOVIE, "media:/movies/7a/x.mkv"),
                                    httpx.Headers(HEADER))
    monkeypatch.setattr(mounts, "_said", threading.local())     # as a new process
    monkeypatch.setattr(mounts, "_last", False)
    monkeypatch.setattr(apart, "START_METHOD", "fork")
    monkeypatch.setattr(apart.os, "setsid", lambda: None)
    monkeypatch.setattr(apart.signal, "signal", lambda *_args: None)
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    monkeypatch.setattr(tempfile, "tempdir", None)
    monkeypatch.setattr(storage, "current", None)
    monkeypatch.setattr(apart, "_run_here", lambda _pipe, it, _how:
                        mounts.log_names(None, "", {"path": it.path}))
    sent: list[tuple] = []
    apart._child(SimpleNamespace(send=sent.append), None, item, {}, str(tmp_path))
    assert sent == [("end", {"path": "media:/movies/7a/x.mkv"})]


def test_a_sibling_whose_name_is_none_is_walked_nowhere(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(storage, "find", lambda *_args: pytest.fail("walked"))
    sibling = SimpleNamespace(fault=("malformed", ""), path="media:/../x.mkv", away=False,
                              on=None)
    watch = SimpleNamespace(of=SimpleNamespace(holds=lambda _path: False, platform="p"))
    apart._placed(watch, [sibling])
    assert not sibling.away and sibling.on is None


def test_a_table_that_is_refused_stops_the_start(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("MEDIA_VOLUMES", "media=relative")
    assert main.main() == 1
    assert "analyzer.mount_table_refused" in capsys.readouterr().out
