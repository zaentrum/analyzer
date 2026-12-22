"""Every rule about a title's end goes by the length measured on the file,
not by the catalog's runtime: the same marks whatever the catalog says, and
the catalog's only where the file's can't be measured."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import httpx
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


# ------------------------------------- the picture's and sound's, not the container's
def _stream(kind: str, duration: str | None = None, *, picture_of_cover: bool = False,
            **tags: str) -> dict:
    """A stream as ffprobe's JSON says it."""
    out = {"codec_type": kind, "disposition": {"attached_pic": int(picture_of_cover)},
           "tags": {name.replace("_", "-"): value for name, value in tags.items()}}
    return {**out, "duration": duration} if duration else out


@pytest.mark.parametrize(("streams", "ms"), [
    pytest.param([_stream("video", "600.0"), _stream("audio", "600.5"),
                  _stream("subtitle", "720.0")], 600_500, id="the longest of picture and sound"),
    pytest.param([_stream("video", DURATION="00:10:00.000000000"),
                  _stream("audio", DURATION="00:09:59.000000000"),
                  _stream("subtitle", DURATION="00:12:00.900000000")], 600_000,
                 id="matroska's tags"),
    pytest.param([_stream("video", DURATION_eng="00:10:00.000000000")], 600_000,
                 id="a tag with its language"),
    pytest.param([_stream("video", DURATION="00:10:00.000000000",
                          DURATION_eng="00:20:00.000000000")], 600_000,
                 id="the muxer's tag before an older one carried over"),
    pytest.param([_stream("video", "600.0"), _stream("video", "720.0", picture_of_cover=True)],
                 600_000, id="a cover picture is no video"),
    pytest.param([_stream("audio", DURATION="01:00:00.500000000")], 3_600_500, id="hours"),
    pytest.param([_stream("video", "999999.0"), _stream("audio", "600.0")], 600_000,
                 id="a stream of over a day says nothing"),
    pytest.param([_stream("video"), _stream("audio", DURATION="soon"),
                  _stream("subtitle", "700.0")], 720_000, id="none says: the container"),
    pytest.param([_stream("video", "720.0", picture_of_cover=True)], 720_000,
                 id="a cover alone: the container"),
    pytest.param([], 720_000, id="no streams: the container"),
])
def test_the_length_a_header_states(streams: list[dict], ms: int) -> None:
    assert length.stated({"format": {"duration": "720.000000"}, "streams": streams}) == ms


def test_a_header_that_states_nothing_states_none() -> None:
    assert length.stated({"format": {}, "streams": [_stream("video")]}) is None
    assert length.stated({}) is None


def test_the_last_chapter_ends_with_the_picture_not_with_a_stray_cue() -> None:
    probed = {"format": {"duration": "720.0", "start_time": "0.0"},
              "streams": [_stream("video", "600.0"), _stream("subtitle", "720.0")]}
    assert chapters._end_of(probed, None) == 600_000


@pytest.fixture(scope="module", params=["mkv", "mp4"])
def stray_cue(request: pytest.FixtureRequest, film: str,
              tmp_path_factory: pytest.TempPathFactory) -> str:
    """The film with one subtitle cue two minutes past its end."""
    folder = tmp_path_factory.mktemp("cue")
    srt = folder / "cue.srt"
    srt.write_text("1\n00:00:40,000 --> 00:00:42,000\nhello\n\n"
                   "2\n00:12:00,000 --> 00:12:00,900\nend\n\n", encoding="utf-8")
    path = folder / f"film.{request.param}"
    subprocess.run(
        ["ffmpeg", "-v", "error", "-i", film, "-i", str(srt), "-c", "copy",
         "-c:s", "srt" if request.param == "mkv" else "mov_text", str(path)],
        check=True, capture_output=True, timeout=120,
    )
    return str(path)


@needs_ffmpeg
def test_a_stray_cue_does_not_lengthen_the_title(stray_cue: str) -> None:
    assert chapters.detect(stray_cue).read.length_ms == pytest.approx(600_000, abs=2_000)
    assert length.probe(stray_cue) == pytest.approx(600_000, abs=2_000)
    assert chromaprint._file_duration(stray_cue) == pytest.approx(600, abs=2)
    assert _marks(stray_cue, 600_000) == [("credits", 525_000, 560_000)]


# ------------------------------------------------------------- several episodes
@pytest.mark.parametrize(("file_ms", "type_", "end_ms"), [
    pytest.param(2_640_000, "episode", 1_320_000, id="two episodes"),
    pytest.param(1_980_000, "episode", 1_320_000, id="one and a half times the runtime"),
    pytest.param(1_979_000, "episode", 1_979_000, id="one long episode"),
    pytest.param(2_640_000, "movie", 2_640_000, id="a long cut of a movie"),
])
def test_an_open_end_in_a_file_of_several_episodes_closes_at_the_catalogs_runtime(
    monkeypatch: pytest.MonkeyPatch, tmp_path, file_ms: int, type_: str, end_ms: int,
) -> None:
    # the community's times are one episode's: its credits' open end must not
    # run over the episodes after it
    def header(path: str, _catalog_ms: int | None) -> chapters.ChapterResult:
        read = chapters.ChapterRead(path=path, ok=True, length_ms=file_ms)
        return chapters.ChapterResult(segments=[], chapters=[], read=read)

    def community(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"credits": [{"start_ms": 1_260_000, "end_ms": None}]})

    real = httpx.Client
    monkeypatch.setattr(tidb.httpx, "Client", lambda **kwargs: real(
        transport=httpx.MockTransport(community), **kwargs))
    monkeypatch.setattr(chapters, "detect", header)
    for module in (subtitles, blackframe, silence):
        monkeypatch.setattr(module, "detect", lambda *_args, **_kwargs: [])
    path = tmp_path / "double.mkv"
    path.write_bytes(b"x")
    item = ClaimedItem(id="i", type=type_, title="Clip", year=None, duration_ms=1_320_000,
                       path=str(path), series_tmdb_id="1", movie_tmdb_id="1", season_number=1,
                       episode_number=1)
    [credits] = worker.analyze_one(item).segments
    assert (credits["kind"], credits["startMs"], credits["endMs"]) == (
        "credits", 1_260_000, end_ms)

