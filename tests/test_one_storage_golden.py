"""One storage and a catalog that answers without names: every request's body, every log
line, every file a pipeline is given and every event sent on, as they were before files
were named by volume and path (zaentrum#946). tests/golden/one-storage.json was written
by this test on the code before that change; GOLDEN_WRITE=1 writes it again."""

from __future__ import annotations

import json
import os
import re
import threading
from pathlib import Path
from typing import Any

import httpx
import pytest
import structlog
from test_redelivery import BASE, Broker, event

from analyzer import (
    captions_backfill,
    chapter_backfill,
    kafka,
    main,
    media,
    pictures,
    worker,
)
from analyzer.katalog import KatalogClient
from analyzer.pipelines import (
    blackframe,
    captions,
    chapters,
    chromaprint,
    length,
    picture,
    scan,
    silence,
    subtitles,
    tidb,
)

GOLDEN = Path(__file__).parent / "golden" / "one-storage.json"
MOVIE = "7a1c0de0-0000-4000-8000-000000000003"
SERIES = "a1c0de00-0000-4000-8000-000000000001"
EPISODE = "7a1c0de0-0000-4000-8000-000000000004"
SIBLING = "7a1c0de0-0000-4000-8000-000000000005"
VERSION = "5e1d0000-0000-4000-8000-000000000001"
DEADLINE = "2099-01-01T00:00:00Z"


class World:
    """A library on one share, a catalog over httpx that answers full paths, and
    everything a run says and does, written down."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.tmp = tmp_path
        self.lib = tmp_path / "katalog"
        self.movie = self.original("movies/7a", MOVIE)
        self.episode = self.original(f"series/a1/{SERIES}/episodes", EPISODE)
        self.sibling = self.original(f"series/a1/{SERIES}/episodes", SIBLING)
        self.gone = self.lib / "movies" / "7a" / MOVIE / "versions" / "gone" / "original.mkv"
        # on a disk that is not there
        self.away = tmp_path / "away" / "movies" / "7a" / MOVIE / "original.mkv"
        self.said: list[Any] = []
        self.steps: dict[str, str] = {}
        self.items: dict[str, dict] = {}
        self.siblings: list[str] = []
        self.claims: dict[str, dict] = {}
        self.client = KatalogClient(BASE, f"{BASE}/token", "worker", "not-a-secret")
        self.client._http = httpx.Client(transport=httpx.MockTransport(self._answer))
        monkeypatch.setenv("MEDIA_ROOTS", f"{self.lib}{os.pathsep}{tmp_path / 'away'}")
        monkeypatch.setattr(media, "_looks", {})
        monkeypatch.setattr(media, "_waiting", {})
        self._stubs(monkeypatch)

    def original(self, under: str, item_id: str) -> Path:
        path = self.lib / under / item_id / "versions" / VERSION / "original.mkv"
        path.parent.mkdir(parents=True)
        path.write_bytes(b"\x1a\x45\xdf\xa3")
        return path

    def item(self, item_id: str, path: Path | str, type_: str = "movie") -> dict:
        return {"id": item_id, "type": type_, "title": "Clip", "year": 2020,
                "durationMs": 2_600_000, "path": str(path), "seasonNumber": 1,
                "episodeNumber": 2, "seriesTmdbId": "1", "movieTmdbId": "2",
                "hasOwnPoster": True, "hasOwnBackdrop": True}

    def _answer(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/token":
            return httpx.Response(200, json={"access_token": "t", "expires_in": 3600})
        body = json.loads(request.content) if request.content else None
        query = request.url.query.decode()
        self.said.append(["request", request.method, path + ("?" + query if query else ""), body])
        parts = path.strip("/").split("/")
        if request.method == "GET":
            if parts[:3] == ["api", "analyze", "items"]:
                if parts[-1] == "steps":
                    return httpx.Response(200, json={"steps": self.steps})
                if parts[-1] == "siblings":
                    items = [self.items[i] for i in self.siblings]
                    return httpx.Response(200, json={"items": items})
                if parts[-1] in self.items:
                    return httpx.Response(200, json=self.items[parts[-1]])
            return httpx.Response(404, text="nothing there")
        if request.method == "POST" and parts[-1] == "claim":
            return httpx.Response(200, json=self.claims[parts[1]])
        if request.method == "PUT" and "/steps/" in path:
            self.steps[parts[-1]] = body["status"]
        return httpx.Response(200, json={})

    def _stubs(self, monkeypatch: pytest.MonkeyPatch) -> None:
        here = str(self.tmp)

        def given(name: str, args: tuple) -> None:
            flat: list[str] = []
            for a in args:
                for v in a if isinstance(a, list) else [a]:
                    if isinstance(v, str) and v.startswith(here):
                        flat.append(v)
            self.said.append(["open", name, *flat])

        def detector(name: str, found: list[dict]):
            def detect(*args: object, **_kw: object) -> list[dict]:
                given(name, args)
                return [dict(s) for s in found]
            return detect

        credits = {"kind": "credits", "startMs": 2_500_000, "endMs": 2_600_000,
                   "source": "blackframe", "confidence": 0.7, "label": "black 3.0s"}
        monkeypatch.setattr(tidb, "detect", detector("tidb", []))
        monkeypatch.setattr(subtitles, "detect", detector("subtitle", []))
        monkeypatch.setattr(blackframe, "detect", detector("blackframe", [credits]))
        monkeypatch.setattr(silence, "detect", detector("silence", []))
        monkeypatch.setattr(chromaprint, "detect", detector("chromaprint", []))

        def of(path: str, *_args: object, **_kw: object) -> int:
            given("length", (path,))
            return 2_600_000

        monkeypatch.setattr(length, "of", of)
        self.header_fails = False

        def read(path: str, **_kw: object) -> chapters.ChapterRead:
            given("chapters", (path,))
            if self.header_fails:
                return chapters.ChapterRead(
                    path=path, ok=False, probe="ffprobe 7.1",
                    error=f"ffprobe exited 1: {path}: Invalid data found")
            return chapters.ChapterRead(
                path=path, ok=True, found=1, probe="ffprobe 7.1",
                chapters=[{"title": "Act 1", "startMs": 0, "endMs": 2_600_000, "ordinal": 1}])

        def detect(path: str, _duration_ms: int | None) -> chapters.ChapterResult:
            r = read(path)
            return chapters.ChapterResult(segments=[], chapters=r.chapters, read=r)

        monkeypatch.setattr(chapters, "detect", detect)
        monkeypatch.setattr(chapters, "read", read)
        self.measurements: list[dict[str, Any]] = []

        def measure(path: str, *_args: object, **kwargs: object) -> picture.Measurement:
            given("measure", (path,))
            how = self.measurements.pop(0) if self.measurements else {}
            if kwargs.get("probe"):
                how = {}
            return picture.Measurement(
                path=path, frame=picture.Box(0, 0, 1920, 1080),
                area=picture.Box(0, 138, 1920, 804), samples=240, informative=231, **how)

        monkeypatch.setattr(picture, "measure", measure)

        def captions_read(path: str, **_kw: object) -> captions.CaptionsRead:
            given("captions", (path,))
            return captions.CaptionsRead(
                path=path, ok=False, probe="ffprobe version 7.1", unreadable=True,
                error=f"ffprobe exited 1: {path}: Invalid data found")

        monkeypatch.setattr(captions, "read", captions_read)
        monkeypatch.setattr(scan, "refusal", lambda *_a: "no scan in this test")

    def consume(self, monkeypatch: pytest.MonkeyPatch, item_id: str, pictures_=None) -> None:
        stop = threading.Event()
        broker = Broker([{**event(), "itemId": item_id}], stop)
        broker.seek = lambda _to: None      # a message that waits is not handed out again
        for message in broker.pending:
            message.topic = lambda: "stube.catalog.item.enriched"
        monkeypatch.setattr(media, "LOOK_EVERY_S", 0.05)
        monkeypatch.setattr(kafka, "build_consumer", lambda *a, **k: broker)
        monkeypatch.setattr(kafka, "build_producer", lambda *a, **k: broker)
        worker.run_event_consumer(
            self.client, "broker.test:9092", "analyzer-workers", "stube.catalog.item.enriched",
            "stube.catalog.item.analyzed", "PLAINTEXT", "transcode", 0.0, stop, pictures_)
        for topic, sent in broker.produced:
            self.said.append(["event", topic, {k: v for k, v in sent.items()
                                               if k not in ("eventId", "occurredAt")}])
        self.said.append(["committed", broker.committed])

    def text(self) -> str:
        """Everything said, the run's own folder and times of the moment taken out."""
        out = json.dumps(self.said, indent=1, sort_keys=True, default=str)
        for folder in {os.path.realpath(self.tmp), str(self.tmp)}:
            out = out.replace(folder, "{tmp}")
        return re.sub(r'("(?:seconds|cpuSeconds|wait_s)": )[0-9.]+', r'\1"N"', out)


@pytest.fixture
def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> World:
    w = World(tmp_path, monkeypatch)
    main._configure_logging()
    before = structlog.get_config()
    # The service's own processors, but for the clock and the rendering.
    kept = [p for p in before["processors"][:-1]
            if not isinstance(p, structlog.processors.TimeStamper)]

    def keep(_logger: Any, _method: str, ev: dict) -> dict:
        ev.pop("exc_info", None)
        w.said.append(["log", json.loads(json.dumps(ev, default=str))])
        raise structlog.DropEvent

    structlog.configure(processors=[*kept, keep], wrapper_class=before["wrapper_class"])
    yield w
    structlog.reset_defaults()


def movie_pass(w: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """The analyze pass of a movie, and its picture area."""
    w.items[MOVIE] = w.item(MOVIE, w.movie)
    pw = pictures.PictureWorker(w.client, threading.Event(), "analyzer-0")
    w.consume(monkeypatch, MOVIE, pw.submit)
    w.said.append(["---"])
    pw.measure_pass(pw._queue.get_nowait())


def episode_pass(w: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """An episode, compared with the files of its siblings."""
    w.items[EPISODE] = w.item(EPISODE, w.episode, "episode")
    w.items[SIBLING] = w.item(SIBLING, w.sibling, "episode")
    w.siblings = [SIBLING]
    w.consume(monkeypatch, EPISODE)


def header_fails(w: World, monkeypatch: pytest.MonkeyPatch) -> None:
    w.items[MOVIE] = w.item(MOVIE, w.movie)
    w.header_fails = True
    w.consume(monkeypatch, MOVIE)


def file_missing(w: World, monkeypatch: pytest.MonkeyPatch) -> None:
    w.items[MOVIE] = w.item(MOVIE, w.gone)
    w.consume(monkeypatch, MOVIE)


def disk_away(w: World, monkeypatch: pytest.MonkeyPatch) -> None:
    w.items[MOVIE] = w.item(MOVIE, w.away)
    w.consume(monkeypatch, MOVIE)


def chapter_claims(w: World, _monkeypatch: pytest.MonkeyPatch) -> None:
    def job(item_id: str, path: Path, token: str) -> dict:
        return {"id": item_id, "type": "movie", "path": str(path), "sourceId": "s1",
                "durationMs": 60_000, "token": token}

    b = chapter_backfill.ChapterBackfill(w.client, threading.Event(), "analyzer-0")
    w.claims["chapters"] = {"items": [job(MOVIE, w.movie, "t1")], "deadline": DEADLINE}
    b.claim_once()
    w.header_fails = True
    w.claims["chapters"] = {"items": [job(EPISODE, w.episode, "t2")], "deadline": DEADLINE}
    b.claim_once()
    w.claims["chapters"] = {"items": [job(SIBLING, w.away, "t3")], "deadline": DEADLINE}
    b.claim_once()


def captions_claims(w: World, _monkeypatch: pytest.MonkeyPatch) -> None:
    def job(source_id: str, path: Path, token: str) -> dict:
        return {"sourceId": source_id, "itemId": MOVIE, "path": str(path), "token": token,
                "packets": 48, "durationMs": 60_000}

    b = captions_backfill.CaptionsBackfill(
        w.client, threading.Event(), "analyzer-0", ffprobe="ffprobe", ffmpeg="ffmpeg")
    w.claims["captions"] = {"items": [job("s1", w.movie, "t1")], "deadline": DEADLINE}
    b.claim_once()
    w.claims["captions"] = {"items": [job("s2", w.away, "t2")], "deadline": DEADLINE}
    b.claim_once()


def picture_claims(w: World, _monkeypatch: pytest.MonkeyPatch) -> None:
    def job(item_id: str, path: Path, token: str, **more: Any) -> dict:
        return {"kind": "item", "id": item_id, "itemId": item_id, "type": "movie",
                "path": str(path), "durationMs": 60_000, "token": token, **more}

    pw = pictures.PictureWorker(w.client, threading.Event(), "analyzer-0")
    w.claims["picture"] = {
        "items": [job(MOVIE, w.movie, "t1"), job(EPISODE, w.episode, "t2"),
                  job(SIBLING, w.sibling, "t3", last=True, costlyRuns=2)],
        "deadline": DEADLINE,
    }
    w.measurements = [{}, {"interrupted": True}, {"interrupted": True, "seconds": 600.0}]
    pw.claim_once()
    w.claims["picture"] = {"items": [job(MOVIE, w.away, "t4")], "deadline": DEADLINE}
    pw.claim_once()


SCENARIOS = (movie_pass, episode_pass, header_fails, file_missing, disk_away, chapter_claims,
             captions_claims, picture_claims)


@pytest.mark.parametrize("scenario", SCENARIOS, ids=[s.__name__ for s in SCENARIOS])
def test_one_storage_and_no_names_is_as_before(
    scenario: Any, world: World, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(worker, "CATALOG_PAUSE_SECONDS", 0.05)
    scenario(world, monkeypatch)
    said = json.loads(world.text())
    every = json.loads(GOLDEN.read_text()) if GOLDEN.exists() else {}
    if os.environ.get("GOLDEN_WRITE"):
        every[scenario.__name__] = said
        GOLDEN.parent.mkdir(exist_ok=True)
        GOLDEN.write_text(json.dumps(every, indent=1, sort_keys=True) + "\n")
    assert said == every[scenario.__name__]


def test_the_golden_holds_something_of_every_scenario() -> None:
    every = json.loads(GOLDEN.read_text())
    assert sorted(every) == sorted(s.__name__ for s in SCENARIOS)
    for name, said in every.items():
        assert any(line[0] == "request" and line[1] != "GET" for line in said), name
