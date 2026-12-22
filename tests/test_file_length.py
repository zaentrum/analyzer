"""Every rule about a title's end goes by the length measured on the file,
not by the catalog's runtime: the same marks whatever the catalog says, and
the catalog's only where the file's can't be measured."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
from structlog.testing import capture_logs

from analyzer import worker
from analyzer.katalog import ClaimedItem
from analyzer.pipelines import (
    blackframe,
    chapters,
    chromaprint,
    fuser,
    keyframe,
    length,
    silence,
    subtitles,
    tidb,
)

needs_ffmpeg = pytest.mark.skipif(
    not (shutil.which("ffmpeg") and shutil.which("ffprobe")), reason="needs ffmpeg and ffprobe")

FILM_S = 600  # the tail of it starts at 510 s


def _item(path: str, catalog_ms: int | None, type_: str = "movie") -> ClaimedItem:
    return ClaimedItem(id="i", type=type_, title="Clip", year=None, duration_ms=catalog_ms,
                       path=path)


def _make(path: Path, seconds: int, black: str = "0", quiet: str = "0") -> str:
    """A film of `seconds`: a test picture and a tone, black and silent where
    the expressions of t say."""
    subprocess.run(
        ["ffmpeg", "-v", "error",
         "-f", "lavfi", "-i", f"testsrc=size=64x36:rate=1:duration={seconds}",
         "-f", "lavfi", "-i", f"sine=frequency=440:sample_rate=8000:duration={seconds}",
         "-vf", f"drawbox=c=black:t=fill:enable='{black}'",
         "-af", f"volume=0:enable='{quiet}'",
         "-c:v", "mpeg4", "-c:a", "aac", str(path)],
        check=True, capture_output=True, timeout=120,
    )
    return str(path)


@pytest.fixture(scope="module")
def film(tmp_path_factory: pytest.TempPathFactory) -> str:
    # a dark scene with its sound (465 to 505 s), before the tail of the file,
    # and the credits on black (525 to 560 s), silent
    return _make(tmp_path_factory.mktemp("film") / "film.mkv", FILM_S,
                 black="between(t,465,504.5)+between(t,525,559.5)", quiet="between(t,525,560)")


def _marks(path: str, catalog_ms: int | None) -> list[tuple[str, int, int]]:
    result = worker.analyze_one(_item(path, catalog_ms))
    return [(s["kind"], round(s["startMs"], -3), round(s["endMs"], -3)) for s in result.segments]


@needs_ffmpeg
@pytest.mark.parametrize("catalog_s", [
    pytest.param(FILM_S, id="the right runtime"),
    pytest.param(625, id="a file 4 % shorter than the catalog says"),
    pytest.param(545, id="a file 10 % longer than the catalog says"),
    pytest.param(None, id="no runtime in the catalog"),
])
def test_the_marks_are_the_files(film: str, catalog_s: int | None) -> None:
    catalog_ms = None if catalog_s is None else catalog_s * 1000
    assert _marks(film, catalog_ms) == [("credits", 525_000, 560_000)]


def test_every_rule_takes_the_measured_length(monkeypatch, tmp_path) -> None:
    measured, catalog_ms = 576_000, 600_000
    seen: dict[str, int | None] = {}

    def at(name: str, position: int):
        def detect(*args: object, **kwargs: object) -> list[dict]:
            seen[name] = kwargs["duration_ms"] if "duration_ms" in kwargs else args[position]
            return []
        return detect

    def header(path: str, _catalog_ms: int | None) -> chapters.ChapterResult:
        read = chapters.ChapterRead(path=path, ok=True, length_ms=measured)
        return chapters.ChapterResult(segments=[], chapters=[], read=read)

    def merge(_signals: list, duration_ms: int | None = None) -> list[dict]:
        seen["fuser"] = duration_ms
        return []

    monkeypatch.setattr(chapters, "detect", header)
    for name, module in (("subtitle", subtitles), ("blackframe", blackframe),
                         ("silence", silence), ("chromaprint", chromaprint),
                         ("keyframe", keyframe)):
        monkeypatch.setattr(module, "extract" if module is keyframe else "detect", at(name, 1))
    monkeypatch.setattr(tidb, "detect", at("tidb", 0))
    monkeypatch.setattr(fuser, "merge", merge)

    path = tmp_path / "episode.mkv"
    path.write_bytes(b"x")
    client = SimpleNamespace(
        siblings=lambda *_a, **_k: [_item(str(path), catalog_ms, "episode")],
        get_steps=lambda _id: {}, upsert_step=lambda *_a, **_k: None,
        put_chapters=lambda *_a, **_k: None,
    )
    worker.analyze_one(_item(str(path), catalog_ms, "episode"), client=client)

    assert seen == dict.fromkeys(
        ("tidb", "subtitle", "blackframe", "silence", "chromaprint", "fuser", "keyframe"),
        measured)


@needs_ffmpeg
def test_a_header_without_a_length_is_measured_from_the_file(tmp_path) -> None:
    # MPEG-TS: its header says no length, and ffprobe works one out
    path = _make(tmp_path / "film.ts", 90)
    header_ms = chapters.detect(path).read.length_ms
    assert header_ms is None
    assert length.of(path, header_ms, 500_000, item_id="i") == pytest.approx(90_000, abs=2_000)


@needs_ffmpeg
def test_the_header_is_read_for_the_length(film: str) -> None:
    assert chapters.detect(film, 1).read.length_ms == pytest.approx(FILM_S * 1000, abs=2_000)


@pytest.mark.parametrize("header_ms", [None, 0, -1, length.LONGEST_MS + 1])
def test_a_file_that_cannot_be_measured_takes_the_catalogs(monkeypatch, header_ms) -> None:
    monkeypatch.setattr(length, "probe", lambda _path: 0)
    with capture_logs() as logs:
        assert length.of("film.mkv", header_ms, 500_000, item_id="i") == 500_000
    assert [(e["event"], e["length_ms"]) for e in logs] == [("length.from_catalog", 500_000)]


@pytest.mark.parametrize("catalog_ms", [None, 0])
def test_no_length_anywhere_is_none(monkeypatch, catalog_ms) -> None:
    monkeypatch.setattr(length, "probe", lambda _path: None)
    assert length.of("film.mkv", None, catalog_ms, item_id="i") is None


def test_a_measured_length_is_not_logged_as_the_catalogs() -> None:
    with capture_logs() as logs:
        assert length.of("film.mkv", 90_000, 500_000, item_id="i") == 90_000
    assert logs == []
