"""Why a pass of a step ended: every place that reports an end, made to happen,
with its status and its reasonCode; the report functions, which can't be called
for an end without one; and the codes, held against the schema's list."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Callable
from pathlib import Path

import httpx
import pytest
from test_redelivery import (
    BASE,
    DONE,
    ITEM,
    Catalog,
    Detectors,
    event,
    media,  # noqa: F401
    run,
)
from test_tidb import _ok, _patched_httpx_client

from analyzer import apart, reasons, storage, worker
from analyzer import media as disks
from analyzer.katalog import KatalogClient
from analyzer.pipelines import Nothing, ToolDied, blackframe, chapters, silence, tidb


def _ends(catalog: Catalog, step: str) -> list[tuple[str, object]]:
    return [(body["status"], body.get("reasonCode")) for _method, path, body in catalog.writes
            if path.endswith(f"/steps/{step}") and body["status"] != "in_progress"]


def _raising(monkeypatch: pytest.MonkeyPatch, module: object, error: BaseException) -> None:
    def detect(*_args: object, **_kwargs: object) -> list[dict]:
        raise error

    monkeypatch.setattr(module, "detect", detect)


# ---------------------------------------------------------------- the passes

def _lookup_answers(code: str) -> Callable[[pytest.MonkeyPatch], None]:
    def stub(monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(tidb, "detect", lambda **_kw: Nothing(code))

    return stub


def _unchanged(_monkeypatch: pytest.MonkeyPatch) -> None:
    pass


def _chapters_unread(code: str) -> Callable[[pytest.MonkeyPatch], None]:
    def stub(monkeypatch: pytest.MonkeyPatch) -> None:
        def detect(path: str, *_args: object) -> chapters.ChapterResult:
            read = chapters.ChapterRead(path=path, ok=False, error="no", reason_code=code)
            return chapters.ChapterResult(segments=[], chapters=[], read=read)

        monkeypatch.setattr(chapters, "detect", detect)

    return stub


def _no_chapters(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(chapters, "detect",
                        lambda *_a: chapters.ChapterResult(segments=[], chapters=[]))


PASSES = {
    "found and stored": ("tidb", _unchanged, "done", "complete"),
    "chapters without a mark": ("chapter", _unchanged, "done", "complete"),
    "no chapters": ("chapter", _no_chapters, "skipped", "nothing-found"),
    "a pass that found nothing": ("silence", _unchanged, "skipped", "nothing-found"),
    "no such title": ("tidb", _lookup_answers("no-match"), "skipped", "no-match"),
    "the lookup switched off": ("tidb", _lookup_answers("switched-off"), "skipped",
                                "switched-off"),
    "the lookup without an answer": ("tidb", _lookup_answers("lookup-failed"), "failed",
                                     "lookup-failed"),
    "a tool over its time": (
        "silence", lambda mp: _raising(mp, silence, ToolDied("slow", reasons.TIMED_OUT)),
        "failed", "timed-out"),
    "a tool killed": (
        "blackframe", lambda mp: _raising(mp, blackframe, ToolDied("signal 9")), "failed",
        "other"),
    "a read the disk failed": (
        "silence", lambda mp: _raising(mp, silence, disks.ReadFailed("/x.mkv", "I/O error")),
        "failed", "file-missing"),
    "anything else": (
        "silence", lambda mp: _raising(mp, silence, RuntimeError("bug")), "failed", "other"),
    "a header ffprobe refuses": ("chapter", _chapters_unread("file-unreadable"), "failed",
                                 "file-unreadable"),
    "a header read over its time": ("chapter", _chapters_unread("timed-out"), "failed",
                                    "timed-out"),
}


@pytest.mark.parametrize(("step", "stub", "status", "code"), PASSES.values(), ids=PASSES)
def test_a_pass_says_why_it_ended(
    step: str, stub: Callable, status: str, code: str,
    monkeypatch: pytest.MonkeyPatch, media: Path,
) -> None:
    catalog = Catalog(media, {})
    Detectors(monkeypatch)
    stub(monkeypatch)
    run(monkeypatch, catalog, [event()])
    assert _ends(catalog, step) == [(status, code)]
    assert all("reasonCode" not in body for _m, _p, body in catalog.writes
               if isinstance(body, dict) and body.get("status") == "in_progress")


def test_a_lookup_without_an_answer_its_retry_claimed_is_no_reset(
    monkeypatch: pytest.MonkeyPatch, media: Path,
) -> None:
    # The catalog tries a failed step again within a minute, while the other
    # detectors still run: what they found is stored and said all the same.
    catalog = Catalog(media, {})
    Detectors(monkeypatch)
    _lookup_answers("lookup-failed")(monkeypatch)

    def claimed(*_args: object) -> list[dict]:
        catalog.steps["tidb"] = "pending"
        return []

    monkeypatch.setattr(silence, "detect", claimed)
    run(monkeypatch, catalog, [event()])
    [segments] = catalog.segment_writes()
    assert sorted(s["source"] for s in segments) == ["blackframe", "subtitle"]
    assert (catalog.steps["subtitle"], catalog.steps["blackframe"]) == ("done", "done")
    assert catalog.steps["tidb"] == "pending"


@pytest.mark.parametrize(("siblings", "status", "code"), [
    (False, "skipped", "no-siblings"),
    ("error", "failed", "other"),
])
def test_a_fingerprint_pass_that_cannot_run(
    siblings: object, status: str, code: str, monkeypatch: pytest.MonkeyPatch, media: Path,
) -> None:
    catalog = Catalog(media, {**DONE, "silence": "done", "chromaprint": "pending"},
                      siblings=siblings)
    Detectors(monkeypatch)
    run(monkeypatch, catalog, [event()])
    assert _ends(catalog, "chromaprint") == [(status, code)]


# ----------------------------------------------------------- the title's fail

def _failures(catalog: Catalog) -> list[object]:
    return [body.get("reasonCode") for _m, path, body in catalog.writes if path.endswith("/fail")]


def test_a_title_whose_file_is_not_there(monkeypatch: pytest.MonkeyPatch, media: Path) -> None:
    catalog = Catalog(media, {})
    Detectors(monkeypatch)
    media.unlink()
    run(monkeypatch, catalog, [event()])
    assert _failures(catalog) == ["file-missing"]


def test_a_title_the_analysis_breaks_on(monkeypatch: pytest.MonkeyPatch, media: Path) -> None:
    catalog = Catalog(media, {})
    Detectors(monkeypatch)

    def broken(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("bug")

    monkeypatch.setattr(worker, "_fuse", broken)
    run(monkeypatch, catalog, [event()])
    assert _failures(catalog) == ["other"]


# -------------------------------------------------------- what is said where

@pytest.mark.parametrize(("answer", "code"), [
    (httpx.Response(404), "no-match"),
    (httpx.Response(429), "lookup-failed"),
    (httpx.Response(500), "lookup-failed"),
    (httpx.Response(200, text="<html>"), "lookup-failed"),
    (httpx.Response(200, json={}), "nothing-found"),
    (httpx.ConnectError("down"), "lookup-failed"),
])
def test_what_the_lookup_says(answer: object, code: str) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        if isinstance(answer, Exception):
            raise answer
        return answer

    with _patched_httpx_client(handler):
        found = tidb.detect(tmdb_id=1, season=1, episode=1)
    assert found == [] and found.reason_code == code


def test_what_a_lookup_that_was_not_made_says(monkeypatch: pytest.MonkeyPatch) -> None:
    with _patched_httpx_client(_ok):
        assert tidb.detect(tmdb_id=None).reason_code == "no-match"
        assert tidb.detect(tmdb_id=1).reason_code == "other"  # no season, no episode
        monkeypatch.setenv("TIDB_ENABLED", "false")
        assert tidb.detect(tmdb_id=1, season=1, episode=1).reason_code == "switched-off"


@pytest.mark.parametrize(("name", "there", "code"), [
    ("clip.mkv", True, "file-unreadable"),
    ("clip.iso", True, "disc-image"),
    ("clip.mkv", False, "file-missing"),
])
def test_a_read_the_disk_failed(name: str, there: bool, code: str, tmp_path: Path) -> None:
    path = tmp_path / name
    if there:
        path.write_bytes(b"x")
    assert reasons.of_run(disks.ReadFailed(str(path), "I/O error"), str(path)) == code


def test_a_header_of_a_file_that_is_not_there(tmp_path: Path) -> None:
    assert chapters.read(str(tmp_path / "clip.mkv")).reason_code == "file-missing"


@pytest.mark.parametrize("error", [
    RuntimeError("x"),
    ToolDied("slow", reasons.TIMED_OUT),
    chapters.subprocess.TimeoutExpired("ffprobe", 1),
    storage.NoResult("slow", reasons.TIMED_OUT),
    worker.ChapterReadFailed("no", reasons.FILE_UNREADABLE),
], ids=["plain", "tool", "timeout", "no-result", "chapters"])
def test_the_code_crosses_the_pipe_of_a_pass(error: Exception) -> None:
    assert reasons.code_of(apart._raised(apart._packed(error))) == reasons.code_of(error)


def test_a_tool_over_its_time_is_timed_out() -> None:
    assert reasons.code_of(subprocess.TimeoutExpired("ffmpeg", 1)) == "timed-out"


# ------------------------------------------------------------------- the reports

def _client(seen: list[dict]) -> KatalogClient:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/token":
            return httpx.Response(200, json={"access_token": "t", "expires_in": 300})
        seen.append(json.loads(request.content))
        return httpx.Response(200, json={})

    client = KatalogClient(BASE, f"{BASE}/token", "worker", "not-a-secret")
    client._http = httpx.Client(transport=httpx.MockTransport(handler))
    return client


@pytest.mark.parametrize("status", sorted(reasons.BY_STATUS))
def test_an_end_cannot_be_reported_without_its_code(status: str) -> None:
    with pytest.raises(TypeError):
        _client([]).upsert_step(ITEM, "silence", status)


@pytest.mark.parametrize("status", ["in_progress", "pending"])
def test_what_waits_names_no_code(status: str) -> None:
    with pytest.raises(TypeError):
        _client([]).upsert_step(ITEM, "silence", status, reason_code="other")


def test_the_other_reports_cannot_go_without_a_code() -> None:
    client = _client([])
    with pytest.raises(TypeError):
        client.mark_step_done(ITEM, "silence")  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        client.mark_step_failed(ITEM, "silence", "e")  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        client.fail(ITEM, "broke")  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        worker._failed(client, ITEM, "broke")  # type: ignore[call-arg]


def test_a_report_carries_its_code() -> None:
    seen: list[dict] = []
    client = _client(seen)
    client.mark_step_done(ITEM, "silence", reason_code="complete")
    client.mark_step_failed(ITEM, "silence", "e", reason_code="other")
    client.fail(ITEM, "e", reason_code="file-missing")
    assert seen == [{"status": "done", "reasonCode": "complete"},
                    {"status": "failed", "reasonCode": "other", "error": "e"},
                    {"reason": "e", "reasonCode": "file-missing"}]


def test_the_codes_are_those_of_the_schema() -> None:
    schema = json.loads((Path(__file__).parent / "fixtures" / "reason-codes.json").read_text())
    constants = {v for k, v in vars(reasons).items() if k.isupper() and isinstance(v, str)}
    assert constants <= set(schema["reason"])
    assert reasons.BY_STATUS.keys() == {"done", "skipped", "failed"}
    for status, codes in reasons.BY_STATUS.items():
        assert codes <= set(schema[status]), status
