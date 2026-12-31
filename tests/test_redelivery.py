"""The consumer loop against a fake broker and a fake catalog API: which
`enriched` events run which passes, what a pass writes back, and what it
leaves alone.

The real KatalogClient talks to the fake catalog through an httpx mock
transport, so the guards read the step statuses exactly as in production
and every write is recorded. The detectors are replaced by recorders that
return fixed signals — they are what the passes find, not what is tested.
"""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path

import httpx
import pytest
from structlog.testing import capture_logs

from analyzer import kafka, pictures, worker
from analyzer.katalog import KatalogClient
from analyzer.pipelines import blackframe, chapters, chromaprint, picture, silence, subtitles, tidb

ITEM = "7a1c0de0-0000-4000-8000-000000000003"
SIBLING = "7a1c0de0-0000-4000-8000-000000000004"
BASE = "http://catalog.test"

INTRO = {"kind": "intro", "startMs": 0, "endMs": 60_000, "source": "tidb",
         "confidence": 0.98, "label": None}
RECAP = {"kind": "recap", "startMs": 60_000, "endMs": 90_000, "source": "subtitle",
         "confidence": 0.9, "label": "previously on"}
CREDITS = {"kind": "credits", "startMs": 2_500_000, "endMs": 2_600_000,
           "source": "blackframe", "confidence": 0.7, "label": "black 3.0s"}
THEME = {"kind": "intro", "startMs": 5_000, "endMs": 55_000, "source": "chromaprint",
         "confidence": 0.8, "label": "chromaprint x1"}

DONE = {"tidb": "done", "chapter": "done", "subtitle": "done", "blackframe": "done",
        "silence": "skipped"}


class Message:
    """A consumed record, as confluent-kafka hands it to the loop."""

    def __init__(self, value: dict, offset: int) -> None:
        self._value = json.dumps(value).encode()
        self._offset = offset

    def value(self) -> bytes:
        return self._value

    def error(self) -> None:
        return None

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return self._offset


class Broker:
    """One partition for the consumer and the topic the producer writes.
    Sets `stop` once every message has been polled, which ends the loop."""

    def __init__(self, events: list[dict], stop: threading.Event) -> None:
        self.pending = [Message(e, i) for i, e in enumerate(events)]
        self.stop = stop
        self.committed: list[int] = []
        self.produced: list[tuple[str, dict]] = []
        self.reports: list = []  # the delivery reports flush() gives

    def subscribe(self, _topics: list[str], **_callbacks: object) -> None:
        pass

    def poll(self, _timeout: float) -> Message | None:
        if not self.pending:
            self.stop.set()
            return None
        return self.pending.pop(0)

    def commit(self, message: Message) -> None:
        self.committed.append(message._offset)

    def close(self) -> None:
        pass

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery=None) -> None:
        self.produced.append((topic, json.loads(value)))
        if on_delivery is not None:
            self.reports.append(on_delivery)

    def flush(self, *_args: object) -> int:
        while self.reports:
            self.reports.pop()(None, None)
        return 0


class Catalog:
    """The catalog's worker protocol. Step writes update the statuses the
    next read returns, as the real one does."""

    def __init__(self, path: Path, steps: dict[str, str], *, siblings: bool | str = False,
                 chapters_status: int = 200, stored: list[dict] | None = None) -> None:
        self.path = path
        self.steps = dict(steps)
        self.siblings = siblings
        self.chapters_status = chapters_status  # what a chapters PUT is answered
        self.stored = stored  # the chapters a GET of them answers (None: 404)
        self.writes: list[tuple[str, str, object]] = []

    def detail(self, item_id: str) -> dict:
        return {"id": item_id, "type": "episode", "title": "Clip", "year": 2020,
                "durationMs": 2_600_000, "path": str(self.path), "seasonNumber": 1,
                "episodeNumber": 2, "seriesTmdbId": "1", "movieTmdbId": "2",
                "hasOwnPoster": True, "hasOwnBackdrop": True}

    def step_writes(self, step: str | None = None) -> list[tuple[str, str]]:
        return [(path.rsplit("/", 1)[1], body["status"]) for method, path, body in self.writes
                if "/steps/" in path and (step is None or path.endswith(f"/{step}"))]

    def segment_writes(self) -> list[list[dict]]:
        return [body["segments"] for _m, path, body in self.writes
                if path.startswith("/api/segments/")]

    def chapter_writes(self) -> list[dict]:
        return [body for method, path, body in self.writes
                if method == "PUT" and path == f"/api/chapters/items/{ITEM}"]

    def picture_writes(self) -> list[dict]:
        return [body for method, path, body in self.writes
                if method == "PUT" and path == f"/api/picture/items/{ITEM}"]

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/token":
            return httpx.Response(200, json={"access_token": "t", "expires_in": 300})
        if request.method == "GET" and path == f"/api/analyze/items/{ITEM}":
            return httpx.Response(200, json=self.detail(ITEM))
        if request.method == "GET" and path == f"/api/analyze/items/{ITEM}/steps":
            return httpx.Response(200, json={"itemId": ITEM, "steps": self.steps})
        if request.method == "GET" and path == f"/api/picture/items/{ITEM}":
            return httpx.Response(404, text="no picture area")
        if request.method == "GET" and path == f"/api/chapters/items/{ITEM}":
            if self.stored is None:
                return httpx.Response(404, text="no such title")
            return httpx.Response(200, json={"itemId": ITEM, "chapters": self.stored})
        if request.method == "GET" and path == f"/api/analyze/items/{ITEM}/siblings":
            if self.siblings == "error":
                return httpx.Response(400, text="no series")
            items = [self.detail(SIBLING)] if self.siblings else []
            return httpx.Response(200, json={"itemId": ITEM, "items": items})
        body = json.loads(request.content or b"null")
        self.writes.append((request.method, path, body))
        if request.method == "PUT" and "/steps/" in path:
            self.steps[path.rsplit("/", 1)[1]] = body["status"]
        refused = self.chapters_status != 200
        if request.method == "PUT" and path.startswith("/api/chapters/") and refused:
            return httpx.Response(self.chapters_status, text="the catalog is busy")
        return httpx.Response(200, json={})


class Detectors:
    """What each pass finds, and which passes were asked."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, slow: dict[str, float] | None = None,
                 **found: list[dict]) -> None:
        self.calls: list[str] = []
        self.found = {"tidb": [INTRO], "subtitle": [RECAP], "blackframe": [CREDITS],
                      "silence": [], "chromaprint": [THEME], **found}
        self.slow = slow or {}
        # The picture areas measured, on the picture worker's thread: what
        # it was asked to measure; a measurement holds while hold is clear.
        self.pictures: list[str] = []
        self.hold = threading.Event()
        self.hold.set()

        def measure(path: str, *_args: object, **_kwargs: object) -> picture.Measurement:
            self.hold.wait(10)
            self.pictures.append(path)
            return picture.Measurement(path=path, frame=picture.Box(0, 0, 1920, 1080),
                                       area=picture.Box(0, 138, 1920, 804), samples=240,
                                       informative=231)

        def recorder(name: str):
            def detect(*_args: object, **_kwargs: object) -> list[dict]:
                self.calls.append(name)
                time.sleep(self.slow.get(name, 0))
                return [dict(s) for s in self.found[name]]
            return detect

        monkeypatch.setattr(tidb, "detect", recorder("tidb"))
        monkeypatch.setattr(subtitles, "detect", recorder("subtitle"))
        monkeypatch.setattr(blackframe, "detect", recorder("blackframe"))
        monkeypatch.setattr(silence, "detect", recorder("silence"))
        monkeypatch.setattr(chromaprint, "detect", recorder("chromaprint"))
        monkeypatch.setattr(chapters, "detect", lambda *_args, **_kwargs: chapters.ChapterResult(
            segments=[], chapters=[{"title": "Act 1", "startMs": 0, "endMs": 2_600_000}]))
        monkeypatch.setattr(picture, "measure", measure)


def event(**fields: str) -> dict:
    """An `enriched` envelope as the catalog produces it."""
    return {"eventId": "e1", "itemId": ITEM, "type": "episode", "step": "analyze",
            "status": "done", "occurredAt": "2026-10-04T00:00:00Z",
            "source": "katalog-manager", **fields}


def retry() -> dict:
    """The same trigger as the catalog's retry sends it again."""
    return event(status="retry", source="retry")


def run(monkeypatch: pytest.MonkeyPatch, catalog: Catalog, events: list[dict],
        pictures=None) -> Broker:
    stop = threading.Event()
    broker = Broker(events, stop)
    monkeypatch.setattr(kafka, "build_consumer", lambda *a, **k: broker)
    monkeypatch.setattr(kafka, "build_producer", lambda *a, **k: broker)
    client = KatalogClient(BASE, f"{BASE}/token", "worker", "not-a-secret")
    client._http = httpx.Client(transport=httpx.MockTransport(catalog))
    worker.run_event_consumer(client, "broker.test:9092", "analyzer-workers",
                              "stube.catalog.item.enriched", "stube.catalog.item.analyzed",
                              "PLAINTEXT", "transcode", 0.0, stop, pictures)
    return broker


@pytest.fixture
def media(tmp_path: Path) -> Path:
    path = tmp_path / "clip.mkv"
    path.write_bytes(b"\x1a\x45\xdf\xa3")
    return path


# ------------------------------------------- a pass that skips done passes
def test_full_pass_writes_what_it_found(monkeypatch, media) -> None:
    catalog = Catalog(media, {})
    found = Detectors(monkeypatch)
    broker = run(monkeypatch, catalog, [event()])
    assert found.calls == ["tidb", "subtitle", "blackframe", "silence"]
    [segments] = catalog.segment_writes()
    assert {s["source"] for s in segments} == {"tidb", "subtitle", "blackframe"}
    assert [t for t, _e in broker.produced] == ["stube.catalog.item.analyzed"]
    assert broker.committed == [0]


@pytest.mark.parametrize(("said", "sent"), [
    ({"matchRevision": 3}, {"matchRevision": 3}),
    ({"matchRevision": 0}, {"matchRevision": 0}),
    ({}, {}),  # an older catalog
    ({"matchRevision": None}, {}),
    ({"matchRevision": True}, {}),
    ({"matchRevision": "3"}, {}),
])
def test_the_segments_name_the_match_they_were_looked_up_for(
    monkeypatch, media, said: dict, sent: dict,
) -> None:
    # The title gets another match while the pass runs: the number that goes
    # back is the one of the record the pass read, never a newer one.
    catalog = Catalog(media, {})
    Detectors(monkeypatch)
    detail = catalog.detail
    catalog.detail = lambda item_id: {**detail(item_id), **said}

    def looked_up(**_kwargs: object) -> list[dict]:
        catalog.detail = lambda item_id: {**detail(item_id), "matchRevision": 9}
        return [dict(INTRO)]

    monkeypatch.setattr(tidb, "detect", looked_up)
    run(monkeypatch, catalog, [event()])
    [body] = [body for _m, path, body in catalog.writes if path.startswith("/api/segments/")]
    assert {key: value for key, value in body.items() if key != "segments"} == sent
    assert "tidb" in {s["source"] for s in body["segments"]}


@pytest.mark.parametrize("revision", [3, None])
@pytest.mark.parametrize("finds", ["marks", "nothing", "an error"])
def test_the_end_of_the_lookup_names_its_match(
    monkeypatch, media, finds: str, revision: int | None,
) -> None:
    # The title gets another match while tidb looks it up: the catalog has the
    # step wait again, and takes what the other steps found, and their end.
    class Matched(Catalog):
        """The catalog of a title that has match 9 by the time tidb answers."""

        def detail(self, item_id: str) -> dict:
            return {**super().detail(item_id), **({"matchRevision": revision} if revision else {})}

        def __call__(self, request: httpx.Request) -> httpx.Response:
            answer = super().__call__(request)
            if request.method != "PUT" or not json.loads(request.content).get("matchRevision"):
                return answer
            self.steps["tidb"] = "pending"
            return httpx.Response(200, json={"ofAnotherMatch": 1, "status": "pending"})

    catalog = Matched(media, {})
    Detectors(monkeypatch, tidb=[INTRO] if finds == "marks" else [])
    if finds == "an error":
        def broken(**_kwargs: object) -> list[dict]:
            raise RuntimeError("no such answer")
        monkeypatch.setattr(tidb, "detect", broken)
    broker = run(monkeypatch, catalog, [event()])

    ends = [body for _m, path, body in catalog.writes
            if path.endswith("/steps/tidb") and body["status"] != "in_progress"]
    if revision is None:  # as an older catalog has it
        [end] = ends
        assert "matchRevision" not in end
        assert catalog.steps["tidb"] == {"marks": "done", "nothing": "skipped"}.get(finds, "failed")
    else:
        assert [end["matchRevision"] for end in ends] == ([] if finds == "marks" else [revision])
        assert catalog.steps["tidb"] == "pending"
    [segments] = catalog.segment_writes()
    assert {"subtitle", "blackframe"} <= {s["source"] for s in segments}
    assert (catalog.steps["subtitle"], catalog.steps["blackframe"]) == ("done", "done")
    assert not any("matchRevision" in body for _m, path, body in catalog.writes
                   if "/steps/" in path and not path.endswith("/tidb"))
    assert broker.committed == [0]


def test_the_lookup_of_the_match_the_title_has_is_done(monkeypatch, media) -> None:
    catalog = Catalog(media, {})
    Detectors(monkeypatch)
    detail = catalog.detail
    catalog.detail = lambda item_id: {**detail(item_id), "matchRevision": 3}
    run(monkeypatch, catalog, [event()])
    [end] = [body for _m, path, body in catalog.writes
             if path.endswith("/steps/tidb") and body["status"] == "done"]
    assert end["matchRevision"] == 3


def test_partial_pass_that_found_nothing_leaves_the_segments(monkeypatch, media) -> None:
    # A redelivery after a crash in blackframe: tidb, chapter and subtitle
    # are done, and their segments are in the catalog. The catalog replaces
    # an item's whole set, so writing what blackframe + silence found —
    # nothing — would have wiped them.
    catalog = Catalog(media, {**DONE, "blackframe": "in_progress", "silence": "pending"})
    found = Detectors(monkeypatch, blackframe=[])
    run(monkeypatch, catalog, [event()])
    assert found.calls == ["blackframe", "silence"]
    assert catalog.segment_writes() == []
    assert catalog.step_writes() == [("blackframe", "in_progress"), ("blackframe", "skipped"),
                                     ("silence", "in_progress"), ("silence", "skipped")]


def test_partial_pass_that_found_something_writes_the_whole_set(monkeypatch, media) -> None:
    # blackframe finds the credits now: the set written must still hold what
    # tidb and subtitle found, so their detectors run again — without a word
    # to their steps.
    catalog = Catalog(media, {**DONE, "blackframe": "in_progress"})
    found = Detectors(monkeypatch)
    run(monkeypatch, catalog, [event()])
    # (silence, skipped, runs again on a redelivery, as before.)
    assert found.calls == ["blackframe", "silence", "tidb", "subtitle"]
    [segments] = catalog.segment_writes()
    assert sorted(s["source"] for s in segments) == ["blackframe", "subtitle", "tidb"]
    assert {step for step, _status in catalog.step_writes()} == {"blackframe", "silence"}


@pytest.mark.parametrize("outage", ["nothing", "error"])
def test_partial_pass_keeps_the_segments_when_a_done_pass_cant_find_them_again(
    monkeypatch, media, outage: str,
) -> None:
    # tidb answers an outage with nothing; writing the set without its intro
    # would lose it.
    catalog = Catalog(media, {**DONE, "blackframe": "in_progress"})
    found = Detectors(monkeypatch, tidb=[])
    if outage == "error":
        def broken(**_kwargs: object) -> list[dict]:
            raise RuntimeError("tidb down")
        monkeypatch.setattr(tidb, "detect", broken)
    broker = run(monkeypatch, catalog, [event()])
    assert "blackframe" in found.calls
    assert catalog.segment_writes() == []
    # what blackframe found is not stored: nothing is said of it, and in
    # progress the catalog's reaper retries it at its own spacing
    assert catalog.step_writes("blackframe") == [("blackframe", "in_progress")]
    # silence found nothing: answered as ever; and the title goes on
    assert catalog.step_writes("silence")[-1] == ("silence", "skipped")
    assert [t for t, _e in broker.produced] == ["stube.catalog.item.analyzed"]
    assert broker.committed == [0]
    assert not any(path.endswith("/fail") for _m, path, _b in catalog.writes)


CREDITS_CHAPTER = {"title": "End Credits", "startMs": 2_550_000, "endMs": 2_600_000, "ordinal": 2}


def marked_credits(monkeypatch: pytest.MonkeyPatch) -> None:
    """The header marks the end credits: the chapter step finds a segment."""
    monkeypatch.setattr(chapters, "detect", lambda *_a, **_k: chapters.ChapterResult(
        segments=chapters.segments_of([CREDITS_CHAPTER]), chapters=[CREDITS_CHAPTER]))


def test_the_chapter_step_is_done_though_its_segments_wait_for_the_others(
    monkeypatch, media,
) -> None:
    # tidb answers nothing: the set stays. The chapters are stored, so the
    # chapter step is done; blackframe, which found segments, is left.
    catalog = Catalog(media, {**DONE, "chapter": "failed", "blackframe": "failed"})
    Detectors(monkeypatch, tidb=[])
    marked_credits(monkeypatch)
    run(monkeypatch, catalog, [retry()])
    assert catalog.segment_writes() == []
    assert catalog.step_writes("chapter") == [("chapter", "in_progress"), ("chapter", "done")]
    assert catalog.step_writes("blackframe") == [("blackframe", "in_progress")]
    assert (catalog.steps["chapter"], catalog.steps["blackframe"]) == ("done", "in_progress")


def test_the_steps_left_in_progress_are_written_by_their_retry(monkeypatch, media) -> None:
    # As the reaper and the catalog's sweep do it later: failed, then waiting.
    catalog = Catalog(media, {**DONE, "blackframe": "failed"})
    found = Detectors(monkeypatch, tidb=[])
    run(monkeypatch, catalog, [retry()])
    assert catalog.steps["blackframe"] == "in_progress"
    catalog.steps["blackframe"] = "pending"
    found.found["tidb"] = [INTRO]
    run(monkeypatch, catalog, [retry()])
    [segments] = catalog.segment_writes()
    assert sorted(s["source"] for s in segments) == ["blackframe", "subtitle", "tidb"]
    assert catalog.steps["blackframe"] == "done"


@pytest.mark.parametrize("siblings", [False, "error"], ids=["none", "refused"])
def test_a_done_chromaprint_that_cant_run_keeps_the_segments(
    monkeypatch, media, siblings,
) -> None:
    # The intro is chromaprint's alone, and it has no sibling to compare with
    # now: the set is not written without it.
    catalog = Catalog(media, {**DONE, "chromaprint": "done", "blackframe": "in_progress"},
                      siblings=siblings)
    Detectors(monkeypatch, tidb=[])
    run(monkeypatch, catalog, [event()])
    assert catalog.segment_writes() == []
    assert catalog.step_writes("blackframe") == [("blackframe", "in_progress")]
    assert catalog.step_writes("chromaprint") == []


def test_a_chapter_retry_keeps_the_segments_of_a_chromaprint_that_cant_run(
    monkeypatch, media,
) -> None:
    catalog = Catalog(media, {**DONE, "chapter": "failed", "chromaprint": "done"})
    Detectors(monkeypatch)
    marked_credits(monkeypatch)
    run(monkeypatch, catalog, [retry()])
    assert catalog.segment_writes() == []
    assert (catalog.steps["chapter"], catalog.steps["chromaprint"]) == ("done", "done")


# ------------------------------------------------- set waiting while analyzed
ANALYSIS = ("tidb", "chapter", "subtitle", "blackframe", "silence")


def set_waiting(catalog: Catalog) -> None:
    """As a series reset or another file does: every analysis step waits."""
    catalog.steps.update(dict.fromkeys(ANALYSIS, "pending"))


@pytest.mark.parametrize(("second", "rerun"), [
    (retry(), ["tidb", "subtitle", "blackframe"]),  # a series reset's trigger
    (event(status="reencode", source="reencode"),  # a replaced file's
     ["tidb", "subtitle", "blackframe", "silence"]),
], ids=["series-reset", "replaced-file"])
def test_steps_set_waiting_during_the_last_pass_stay_waiting(
    monkeypatch, media, second: dict, rerun: list[str],
) -> None:
    catalog = Catalog(media, {})
    found = Detectors(monkeypatch)

    def during_silence(*_args: object) -> list[dict]:
        monkeypatch.setattr(silence, "detect", lambda *_a: found.calls.append("silence") or [])
        set_waiting(catalog)
        return []

    monkeypatch.setattr(silence, "detect", during_silence)
    broker = run(monkeypatch, catalog, [event()])
    # nothing of the old pass is written, and nothing is said done
    assert catalog.segment_writes() == []
    assert [catalog.steps[s] for s in ("tidb", "chapter", "subtitle", "blackframe")] == [
        "pending"] * 4
    assert broker.committed == [0]
    found.calls.clear()
    run(monkeypatch, catalog, [second])
    assert found.calls == rerun
    assert len(catalog.segment_writes()) == 1
    assert {catalog.steps[s] for s in ANALYSIS} == {"done", "skipped"}


def test_no_beat_takes_back_a_step_set_waiting(monkeypatch, media) -> None:
    monkeypatch.setenv("STEP_HEARTBEAT_SECONDS", "0.05")
    catalog = Catalog(media, {})
    Detectors(monkeypatch)
    after: dict[str, str] = {}

    def during_blackframe(*_args: object) -> list[dict]:
        set_waiting(catalog)
        time.sleep(1.0)  # beats are due, of blackframe and of the steps held
        after.update(catalog.steps)
        return [dict(CREDITS)]

    monkeypatch.setattr(blackframe, "detect", during_blackframe)
    run(monkeypatch, catalog, [event()])
    assert [after[s] for s in ("tidb", "subtitle", "blackframe")] == ["pending"] * 3
    assert [catalog.steps[s] for s in ("tidb", "subtitle", "blackframe")] == ["pending"] * 3
    assert catalog.segment_writes() == []


def test_a_failed_step_its_retry_claimed_is_no_reset(monkeypatch, media) -> None:
    # blackframe fails, and the catalog's sweep claims its retry while the pass
    # still runs: what the others found is written all the same.
    catalog = Catalog(media, {})
    Detectors(monkeypatch)

    def crash(*_args: object) -> list[dict]:
        raise RuntimeError("ffmpeg died")

    def claimed(*_args: object) -> list[dict]:
        catalog.steps["blackframe"] = "pending"
        return []

    monkeypatch.setattr(blackframe, "detect", crash)
    monkeypatch.setattr(silence, "detect", claimed)
    run(monkeypatch, catalog, [event()])
    [segments] = catalog.segment_writes()
    assert sorted(s["source"] for s in segments) == ["subtitle", "tidb"]
    assert (catalog.steps["tidb"], catalog.steps["subtitle"]) == ("done", "done")


# ----------------------------------------------- chromaprint waiting to run
@pytest.mark.parametrize(("steps", "analyzed"), [
    (DONE, True),                                   # no chromaprint step: not required
    ({**DONE, "chromaprint": "done"}, True),
    ({**DONE, "chromaprint": "failed"}, True),      # failed is terminal; the retry re-claims it
    ({**DONE, "chromaprint": "pending"}, False),    # a retry claimed it
    ({**DONE, "chromaprint": "in_progress"}, False),
    ({**DONE, "silence": "pending"}, False),
    ({}, False),
])
def test_already_analyzed(steps: dict[str, str], analyzed: bool) -> None:
    assert worker._already_analyzed(steps) is analyzed


def test_a_chromaprint_waiting_for_its_run_runs(monkeypatch, media) -> None:
    # The catalog retried a failed chromaprint: claimed (pending), its
    # trigger sent again. Every other pass is finished, which the guard
    # used to take for "already analyzed": the step stayed pending until
    # the reaper timed it out.
    catalog = Catalog(media, {**DONE, "silence": "done", "chromaprint": "pending"}, siblings=True)
    found = Detectors(monkeypatch, silence=[CREDITS | {"source": "silence"}])
    broker = run(monkeypatch, catalog, [event()])
    assert found.calls[0] == "chromaprint"
    assert catalog.step_writes() == [("chromaprint", "in_progress"), ("chromaprint", "done")]
    [segments] = catalog.segment_writes()
    # The whole set: tidb's intro outranks the fingerprinted one.
    assert sorted((s["kind"], s["source"]) for s in segments) == [
        ("credits", "blackframe"), ("intro", "tidb"), ("recap", "subtitle")]
    assert [t for t, _e in broker.produced] == ["stube.catalog.item.analyzed"]


@pytest.mark.parametrize(("siblings", "answer"), [(False, "skipped"), ("error", "failed")])
def test_a_chromaprint_this_pass_cant_run_gets_its_answer(
    monkeypatch, media, siblings, answer: str,
) -> None:
    # The episode has no siblings any more, or the catalog refuses to list
    # them: the waiting step is answered instead of left pending for the
    # reaper. (A catalog that can't be reached is waited for: test_delivery.)
    catalog = Catalog(media, {**DONE, "silence": "done", "chromaprint": "pending"},
                      siblings=siblings)
    found = Detectors(monkeypatch)
    run(monkeypatch, catalog, [event()])
    assert "chromaprint" not in found.calls
    assert catalog.step_writes() == [("chromaprint", answer)]
    assert catalog.segment_writes() == []  # nothing new: the stored set stays


# ------------------------------------------------------------------ retries
@pytest.mark.parametrize("steps", [
    DONE,
    {**DONE, "chromaprint": "done"},
    {**DONE, "chromaprint": "skipped", "tidb": "not_applicable"},
])
def test_retry_of_finished_passes_is_only_acked(monkeypatch, media, steps) -> None:
    # The reaper took a long run for dead and the catalog sent the trigger
    # again; the run reported its end before the retry was consumed, and the
    # transcoder has the title. The retry runs nothing, writes nothing, sends
    # nothing: one log line.
    catalog = Catalog(media, {**steps, "transcode": "in_progress"}, siblings=True)
    found = Detectors(monkeypatch)
    with capture_logs() as logs:
        broker = run(monkeypatch, catalog, [retry()])
    assert found.calls == []
    assert catalog.writes == []
    assert broker.produced == []
    assert broker.committed == [0]
    assert [e["event"] for e in logs if e.get("item_id") == ITEM] == [
        "consumer.retry_already_finished"]


def test_retry_runs_only_the_unfinished_passes(monkeypatch, media) -> None:
    # blackframe failed and the catalog claimed it for a retry (pending).
    # Unlike a redelivery, the retry leaves the skipped silence pass alone
    # too: the catalog retries none of done, skipped and not_applicable.
    catalog = Catalog(media, {**DONE, "blackframe": "pending"})
    found = Detectors(monkeypatch)
    broker = run(monkeypatch, catalog, [retry()])
    assert found.calls == ["blackframe", "tidb", "subtitle"]  # the last two only to fuse
    assert catalog.step_writes() == [("blackframe", "in_progress"), ("blackframe", "done")]
    [segments] = catalog.segment_writes()
    assert sorted(s["source"] for s in segments) == ["blackframe", "subtitle", "tidb"]
    # A retry that did work passes the chain on; downstream guards skip
    # what is done there.
    assert [t for t, _e in broker.produced] == ["stube.catalog.item.analyzed"]
    assert broker.committed == [0]


# ----------------------------- the markers of a title analysed before
# (README, "Titles analysed before": how a title that holds a marker of each
# silence is mended)

SILENCES = [{"kind": kind, "startMs": at, "endMs": at + 3_000, "source": "silence",
             "confidence": 0.4, "label": "silence 3.0s"}
            for kind, first in (("intro", 70_000), ("credits", 2_300_000))
            for at in range(first, first + 240_000, 10_000)]


def test_a_retried_silence_step_replaces_the_whole_set(monkeypatch, media) -> None:
    catalog = Catalog(media, {**DONE, "silence": "pending"})
    Detectors(monkeypatch, silence=SILENCES)
    run(monkeypatch, catalog, [retry()])
    [segments] = catalog.segment_writes()
    assert [(s["kind"], s["source"]) for s in segments] == [
        ("intro", "tidb"), ("recap", "subtitle"), ("credits", "blackframe")]
    assert ("silence", "done") in catalog.step_writes("silence")


def test_a_pass_that_finds_only_silences_writes_an_empty_set(monkeypatch, media) -> None:
    # as after a series' reset: every step waits, and nothing is kept
    catalog = Catalog(media, {step: "pending" for step in DONE})
    Detectors(monkeypatch, tidb=[], subtitle=[], blackframe=[], silence=SILENCES)
    run(monkeypatch, catalog, [retry()])
    assert catalog.segment_writes() == [[]]


def test_retry_of_a_waiting_chromaprint_runs_it(monkeypatch, media) -> None:
    catalog = Catalog(media, {**DONE, "chromaprint": "pending"}, siblings=True)
    found = Detectors(monkeypatch)
    run(monkeypatch, catalog, [retry()])
    assert found.calls[0] == "chromaprint" and "silence" not in found.calls
    assert catalog.step_writes() == [("chromaprint", "in_progress"), ("chromaprint", "done")]


def test_retry_marker() -> None:
    assert kafka.is_retry(kafka.parse_envelope(json.dumps(retry()).encode()))
    assert not kafka.is_retry(kafka.parse_envelope(json.dumps(event()).encode()))
    assert kafka.parse_envelope(b"not json") == {}
    assert kafka.parse_envelope(b"[1]") == {}
    assert kafka.parse_envelope(None) == {}


# ------------------------------------------------------------ picture area
class Handed:
    """The picture worker's submit, as the consumer sees it: what it was
    handed, and how far the item was then (events sent, offsets committed)."""

    def __init__(self, broker: list) -> None:
        self.items: list[tuple[str, int, list[int]]] = []
        self.broker = broker

    def __call__(self, item) -> bool:
        b = self.broker[0]
        self.items.append((item.id, len(b.produced), list(b.committed)))
        return True


def handed(monkeypatch: pytest.MonkeyPatch, catalog: Catalog, events: list[dict]) -> Handed:
    seen: list = []
    h = Handed(seen)
    real = Broker.__init__

    def init(self, *a, **k) -> None:
        real(self, *a, **k)
        seen.append(self)

    monkeypatch.setattr(Broker, "__init__", init)
    run(monkeypatch, catalog, events, pictures=h)
    return h


def test_a_pass_hands_its_title_to_the_picture_worker_once_it_is_sent(monkeypatch, media) -> None:
    # Once the transcoder has its event and the offset is committed: the
    # picture area holds nothing up.
    catalog = Catalog(media, {})
    Detectors(monkeypatch)
    h = handed(monkeypatch, catalog, [event()])
    assert h.items == [(ITEM, 1, [0])]
    # The picture area is no step: the passes' steps are as they were.
    assert {step for step, _status in catalog.step_writes()} == {"tidb", "chapter", "subtitle",
                                                                 "blackframe", "silence"}


def test_an_item_analyzed_already_is_handed_over_all_the_same(monkeypatch, media) -> None:
    # Its file may have changed since (a new original): the picture worker
    # asks the catalog whether its area is of what it plays now.
    catalog = Catalog(media, DONE)
    found = Detectors(monkeypatch)
    h = handed(monkeypatch, catalog, [event()])
    assert found.calls == [] and [i for i, _p, _c in h.items] == [ITEM]


def test_a_retry_hands_nothing_over(monkeypatch, media) -> None:
    catalog = Catalog(media, {**DONE, "blackframe": "pending"})
    Detectors(monkeypatch)
    assert handed(monkeypatch, catalog, [retry()]).items == []


def test_a_hand_over_that_fails_never_fails_the_item(monkeypatch, media) -> None:
    catalog = Catalog(media, {})
    Detectors(monkeypatch)

    def broken(_item) -> bool:
        raise RuntimeError("the picture worker is gone")

    broker = run(monkeypatch, catalog, [event()], pictures=broken)
    assert not any(path.endswith("/fail") for _m, path, _b in catalog.writes)
    assert broker.committed == [0]


def test_a_measurement_never_holds_the_next_title_up(monkeypatch, media) -> None:
    # The picture worker measures on its own thread: while a measurement
    # runs, the consumer goes on with the next messages.
    catalog = Catalog(media, {})
    found = Detectors(monkeypatch)
    found.hold.clear()
    client = KatalogClient(BASE, f"{BASE}/token", "worker", "not-a-secret")
    client._http = httpx.Client(transport=httpx.MockTransport(catalog))
    pw = pictures.PictureWorker(client, threading.Event(), "analyzer-0", backfill=False)
    t = threading.Thread(target=pw.run)
    t.start()
    try:
        broker = run(monkeypatch, catalog, [event(), event(), event()], pictures=pw.submit)
        assert broker.committed == [0, 1, 2] and found.pictures == []
    finally:
        found.hold.set()
        for _ in range(500):
            if len(found.pictures) == 3:
                break
            time.sleep(0.01)
        pw.stop.set()
        t.join(timeout=5)
    assert found.pictures == [str(media)] * 3 and len(catalog.picture_writes()) == 3


# ------------------------------------------------------------ the chapters
TOO_LATE = "ffprobe did not answer within 120 s"


def unreadable(monkeypatch: pytest.MonkeyPatch, why: str = TOO_LATE) -> None:
    """The file's header can't be read this pass."""
    monkeypatch.setattr(chapters, "detect", lambda *_a, **_k: chapters.ChapterResult(
        segments=[], chapters=[], read=chapters.ChapterRead(path="clip.mkv", ok=False, error=why)))


def test_a_pass_writes_the_chapters_with_its_read_before_their_step(monkeypatch, media) -> None:
    catalog = Catalog(media, {})
    Detectors(monkeypatch)
    run(monkeypatch, catalog, [event()])
    [write] = catalog.chapter_writes()
    assert write["chapters"] == [{"title": "Act 1", "startMs": 0, "endMs": 2_600_000}]
    assert write["read"] == {"path": str(media), "found": 1}
    paths = [(m, p) for m, p, _b in catalog.writes]
    chapter_put = paths.index(("PUT", f"/api/chapters/items/{ITEM}"))
    [done] = [i for i, (m, p, b) in enumerate(catalog.writes)
              if p.endswith("/steps/chapter") and b["status"] == "done"]
    assert chapter_put < done
    [details] = [b.get("details") for _m, p, b in catalog.writes
                 if p.endswith("/steps/chapter") and b["status"] == "done"]
    assert details == "chapters=1 found=1"


def test_a_header_that_cant_be_read_fails_the_chapter_step_and_writes_none(
    monkeypatch, media,
) -> None:
    # A failed read is no file without chapters: the step fails (the catalog
    # retries it), the catalog counts the failed read, and its chapters stay.
    catalog = Catalog(media, {})
    found = Detectors(monkeypatch)
    unreadable(monkeypatch)
    broker = run(monkeypatch, catalog, [event()])
    [write] = catalog.chapter_writes()
    assert "chapters" not in write and write["read"]["error"] == TOO_LATE
    assert catalog.step_writes("chapter") == [("chapter", "in_progress"), ("chapter", "failed")]
    # the other passes run, and the title goes on to the transcoder
    assert found.calls == ["tidb", "subtitle", "blackframe", "silence"]
    assert [t for t, _e in broker.produced] == ["stube.catalog.item.analyzed"]


def test_a_pass_that_skips_a_done_chapter_step_writes_no_chapters(monkeypatch, media) -> None:
    # A redelivery whose header can't be read now: the old pass wrote the
    # empty set it read then, which wiped the chapters the done step had.
    catalog = Catalog(media, {**DONE, "blackframe": "in_progress"})
    Detectors(monkeypatch)
    unreadable(monkeypatch)
    run(monkeypatch, catalog, [event()])
    assert catalog.chapter_writes() == []
    assert catalog.step_writes("chapter") == []
    # the segments blackframe found are written all the same, with the done
    # steps' (the catalog keeps no chapters: the chapter step's share is none)
    [segments] = catalog.segment_writes()
    assert sorted(seg["source"] for seg in segments) == ["blackframe", "subtitle", "tidb"]


def test_a_done_chapter_steps_share_comes_from_the_chapters_the_catalog_keeps(
    monkeypatch, media,
) -> None:
    # A retry of blackframe whose header can't be read now: the done chapter
    # step's share of the segments is of the chapters the catalog keeps.
    credits = {"title": "End Credits", "startMs": 2_550_000, "endMs": 2_600_000, "ordinal": 2}
    catalog = Catalog(media, {**DONE, "blackframe": "failed"}, stored=[
        {"title": "Act 1", "startMs": 0, "endMs": 2_550_000, "ordinal": 1}, credits])
    Detectors(monkeypatch)
    unreadable(monkeypatch)
    run(monkeypatch, catalog, [retry()])
    [segments] = catalog.segment_writes()
    # the end credits the chapter marks (merged with blackframe's), the
    # intro and the recap the done steps found again
    assert [(seg["kind"], seg["source"]) for seg in segments] == [
        ("intro", "tidb"), ("recap", "subtitle"), ("credits", "chapter")]
    assert catalog.step_writes("blackframe")[-1] == ("blackframe", "done")


def test_a_retry_of_the_chapter_step_writes_the_segments_it_found(monkeypatch, media) -> None:
    # The header marks the end credits: the step is done only with them
    # stored, so the done detectors run again for their share of the set.
    catalog = Catalog(media, {**DONE, "chapter": "failed"})
    found = Detectors(monkeypatch)
    credits = {"title": "End Credits", "startMs": 2_550_000, "endMs": 2_600_000, "ordinal": 2}
    monkeypatch.setattr(chapters, "detect", lambda *_a, **_k: chapters.ChapterResult(
        segments=chapters.segments_of([credits]), chapters=[credits]))
    run(monkeypatch, catalog, [retry()])
    assert found.calls == ["tidb", "subtitle", "blackframe"]
    [segments] = catalog.segment_writes()
    assert [(s["kind"], s["source"]) for s in segments] == [
        ("intro", "tidb"), ("recap", "subtitle"), ("credits", "chapter")]
    assert [w["chapters"] for w in catalog.chapter_writes()] == [[credits]]
    assert catalog.step_writes("chapter")[-1] == ("chapter", "done")
    # their steps stay as they were
    assert {step for step, _status in catalog.step_writes()} == {"chapter"}


def test_a_retry_reads_a_failed_chapter_step_again(monkeypatch, media) -> None:
    catalog = Catalog(media, {**DONE, "chapter": "failed"})
    found = Detectors(monkeypatch)
    run(monkeypatch, catalog, [retry()])
    assert found.calls == []
    assert [w["read"]["found"] for w in catalog.chapter_writes()] == [1]
    assert catalog.step_writes("chapter") == [("chapter", "in_progress"), ("chapter", "done")]


def test_a_chapter_write_the_catalog_refuses_fails_the_step(monkeypatch, media) -> None:
    catalog = Catalog(media, {}, chapters_status=503)
    Detectors(monkeypatch)
    run(monkeypatch, catalog, [event()])
    assert catalog.step_writes("chapter")[-1] == ("chapter", "failed")


def test_a_header_without_chapters_skips_the_step_saying_so(monkeypatch, media) -> None:
    catalog = Catalog(media, {})
    Detectors(monkeypatch)
    monkeypatch.setattr(chapters, "detect", lambda *_a, **_k: chapters.ChapterResult(
        segments=[], chapters=[], read=chapters.ChapterRead(path=str(media), ok=True, found=2)))
    run(monkeypatch, catalog, [event()])
    [write] = catalog.chapter_writes()
    assert write["chapters"] == [] and write["read"]["found"] == 2
    [(status, details)] = [(b["status"], b.get("details")) for _m, p, b in catalog.writes
                           if p.endswith("/steps/chapter") and b["status"] != "in_progress"]
    assert (status, details) == ("skipped", "chapters=0 found=2: no mark has a length")


# ---------------------------------------------------------------- heartbeat
def test_a_long_pass_says_it_is_alive_until_it_ends(monkeypatch, media) -> None:
    # The reaper takes a step silent past its timeout for a dead run and
    # retries it beside the live one. A pass that runs long reports in
    # progress again every beat, and no beat lands after its end.
    monkeypatch.setenv("STEP_HEARTBEAT_SECONDS", "0.05")
    catalog = Catalog(media, {})
    Detectors(monkeypatch, slow={"blackframe": 0.4})
    run(monkeypatch, catalog, [event()])
    time.sleep(0.2)  # a beat that outlived its pass would land by now
    beats = catalog.step_writes("blackframe")
    assert beats[0] == ("blackframe", "in_progress")
    assert beats[-1] == ("blackframe", "done")
    assert len(beats) >= 1 + 3 + 1  # the start, beats, the end
    assert set(beats[1:-1]) == {("blackframe", "in_progress")}


def test_a_failing_pass_stops_beating_before_it_reports_failure(monkeypatch, media) -> None:
    monkeypatch.setenv("STEP_HEARTBEAT_SECONDS", "0.05")
    catalog = Catalog(media, {})
    Detectors(monkeypatch)

    def crash(*_args: object) -> list[dict]:
        time.sleep(0.3)
        raise RuntimeError("ffmpeg died")

    monkeypatch.setattr(silence, "detect", crash)
    run(monkeypatch, catalog, [event()])
    time.sleep(0.2)
    beats = catalog.step_writes("silence")
    assert beats[-1] == ("silence", "failed")
    assert len(beats) >= 3 and set(beats[:-1]) == {("silence", "in_progress")}


def test_a_pass_that_waits_for_the_segments_write_says_it_is_alive(monkeypatch, media) -> None:
    # tidb found segments: its step stays in progress while the later passes
    # run, each of them too short to beat for itself.
    monkeypatch.setenv("STEP_HEARTBEAT_SECONDS", "0.05")
    catalog = Catalog(media, {})
    Detectors(monkeypatch, slow={"blackframe": 0.4})
    run(monkeypatch, catalog, [event()])
    time.sleep(0.2)
    beats = catalog.step_writes("tidb")
    assert beats[-1] == ("tidb", "done")
    # its start, a beat at least (a loaded machine gives fewer), its end
    assert len(beats) >= 3
    assert set(beats[:-1]) == {("tidb", "in_progress")}
    # a step that found nothing has its answer, and no beat after it
    assert catalog.step_writes("chapter")[-1] == ("chapter", "done")
    assert len(catalog.step_writes("chapter")) == 2


@pytest.mark.parametrize(("value", "every"), [(None, 600.0), ("120", 120.0), ("0", 600.0),
                                              ("-5", 600.0), ("soon", 600.0)])
def test_heartbeat_interval(monkeypatch, value, every: float) -> None:
    if value is None:
        monkeypatch.delenv("STEP_HEARTBEAT_SECONDS", raising=False)
    else:
        monkeypatch.setenv("STEP_HEARTBEAT_SECONDS", value)
    assert worker._heartbeat_seconds() == every
    # Far inside the reaper's 2 h timeout of the analyzer's steps.
    assert worker.HEARTBEAT_SECONDS * 6 <= 2 * 3600


# ------------------------------------------------------------------- kafka
def test_consumer_keeps_its_partition_through_a_long_pass(monkeypatch) -> None:
    # Evicted mid-pass, a worker's item — offset not committed yet — goes to
    # another replica, which runs the same passes beside the live ones. A
    # pass can outlast the old 30 min, and the heartbeat keeps it alive
    # past the reaper's 2 h: the interval goes up to librdkafka's ceiling.
    seen: dict = {}
    monkeypatch.setattr(kafka, "Consumer", lambda conf: seen.update(conf))
    kafka.build_consumer("broker.test:9092", "analyzer-workers", "PLAINTEXT")
    assert 2 * 3600 * 1000 < seen["max.poll.interval.ms"] <= 86_400_000
    assert seen["enable.auto.commit"] is False
