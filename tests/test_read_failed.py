"""A tool may say a read of the storage failed and exit 0 all the same, having
read the file as far as it got: what it made is no result, under a media root
or not. A file that is simply cut short is read for what it holds.

The tools are stand-ins on the PATH that answer as a run that ended well does,
and say a line of their own besides.
"""

from __future__ import annotations

import errno
import json
import os
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from test_delivery import Loop
from test_disk_away import Disk, lines, statuses
from test_redelivery import ITEM

from analyzer import main, media, packager, worker
from analyzer.katalog import KatalogClient
from analyzer.pipelines import (
    blackframe,
    captions,
    chapters,
    chromaprint,
    keyframe,
    length,
    silence,
    subtitles,
)
from analyzer.pipelines.picture import child, sources

# What the tools say of a read the storage failed.
READ_ERROR = "[matroska,webm @ 0x7f8] Read error at pos. 5160 (0x1428)"
FAILED = [READ_ERROR, "{path}: Input/output error"]
# What they say of a file that is simply cut short, and of one that is well.
CUT = [
    "[matroska,webm @ 0x7f8] File ended prematurely at pos. 5160 (0x1428)",
    "[mov,mp4,m4a,3gp,3g2,mj2 @ 0x7f8] stream 0, offset 0x2bd34: partial file",
    "[matroska,webm @ 0x7f8] Could not find codec parameters for stream 2 (Subtitle: "
    "hdmv_pgs_subtitle (pgssub)): unspecified size",
]


@pytest.fixture(autouse=True)
def fresh(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """No root unless a test sets one, and no wait left over."""
    monkeypatch.delenv("MEDIA_ROOTS", raising=False)
    monkeypatch.setattr(media, "_looks", {})
    monkeypatch.setattr(media, "_hung", {})
    monkeypatch.setattr(media, "_waiting", {})
    monkeypatch.setattr(media, "_waits", dict.fromkeys(media.REASONS, 0))
    chapters.probe_version.cache_clear()
    yield
    chapters.probe_version.cache_clear()


@pytest.fixture
def disk(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Disk:
    return Disk(monkeypatch, tmp_path / "media")


@pytest.fixture
def clip(tmp_path: Path) -> Path:
    path = tmp_path / "clip.mkv"
    path.write_bytes(b"\x1a\x45\xdf\xa3")
    return path


def stand_in(folder: Path, name: str, body: str) -> None:
    tool = folder / name
    tool.write_text(f"#!{sys.executable}\nimport json, os, sys\na = sys.argv[1:]\n{body}\n")
    tool.chmod(0o755)


@pytest.fixture
def tools(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Callable[[str], None]:
    """ffmpeg, ffprobe and fpcalc that end well, each saying `said` besides."""
    folder = tmp_path / "bin"
    folder.mkdir()
    monkeypatch.setenv("PATH", f"{folder}{os.pathsep}{os.environ['PATH']}")

    def make(said: str) -> None:
        say = f"sys.stderr.write({said + chr(10)!r})"
        stand_in(folder, "ffmpeg", (
            f"{say}\n"
            "if 'rawvideo' in a:\n    sys.stdout.buffer.write(bytes(range(256)))\n"
            "elif 'mjpeg' in a:\n    sys.stdout.buffer.write(b'\\xff\\xd8picture')\n"
            "elif 'silencedetect=noise=-30dB:d=1.5' in ' '.join(a):\n"
            "    sys.stderr.write('[silencedetect @ 0x1] silence_end: 9 | silence_duration: 4\\n')"
        ))
        answer = {
            "format": {"duration": "600.000000", "start_time": "0.000000"},
            "streams": [{"index": 2, "codec_type": "subtitle", "codec_name": "subrip"}],
            "chapters": [{"start_time": "0.0", "end_time": "300.0"}],
        }
        stand_in(folder, "ffprobe", (
            "if a == ['-version']:\n    print('ffprobe version 4.4.2'); sys.exit()\n"
            f"{say}\nprint({json.dumps(answer)!r})"
        ))
        stand_in(folder, "fpcalc", "sys.stdin.buffer.read()\nprint('{\"fingerprint\": [7]}')")

    return make


RUNS: dict[str, Callable[[str], Any]] = {
    "silence": lambda p: silence.detect(p, 2_600_000),
    "blackframe": lambda p: blackframe.detect(p, 2_600_000),
    "subtitle probe": lambda p: subtitles._first_text_subtitle_stream(p),
    "subtitle extract": lambda p: subtitles.detect(p, 2_600_000),
    "length": lambda p: length.probe(p),
    "keyframe": lambda p: keyframe.extract(p, 60_000, []),
    "keyframe candidate": lambda p: keyframe._frame_stats(p, 30.0),
    "keyframe picture": lambda p: keyframe._extract_jpeg(p, 30.0),
    "chromaprint": lambda p: chromaprint._fingerprint(p, 0, 10),
}


@pytest.mark.parametrize("said", FAILED)
@pytest.mark.parametrize("run", RUNS)
def test_a_run_that_ends_well_and_says_a_read_failed_is_no_result(
    monkeypatch: pytest.MonkeyPatch, tools: Callable[[str], None], clip: Path, run: str,
    said: str,
) -> None:
    if run == "subtitle extract":  # its probe heard nothing
        monkeypatch.setattr(subtitles, "_first_text_subtitle_stream", lambda _p: 2)
    tools(said.format(path=clip))
    with pytest.raises(media.ReadFailed) as raised:
        RUNS[run](str(clip))
    assert not isinstance(raised.value, media.Interrupted)  # under no root: no wait


@pytest.mark.parametrize("said", CUT)
@pytest.mark.parametrize("run", RUNS)
def test_a_file_that_is_cut_short_is_read_for_what_it_holds(
    tools: Callable[[str], None], clip: Path, run: str, said: str
) -> None:
    tools(said)
    RUNS[run](str(clip))


@pytest.mark.parametrize("name", [
    "EIO", "ESTALE", "ENOTCONN", "ETIMEDOUT", "ECONNRESET", "ENETDOWN", "ENETUNREACH",
    "EHOSTDOWN", "EHOSTUNREACH", "ENODEV", "ENXIO", "EREMOTEIO",
])
def test_the_words_of_the_storages_errors_are_those_of_a_failed_read(name: str) -> None:
    if not hasattr(errno, name):
        pytest.skip(f"this system has no {name}")
    said = f"[in#0 @ 0x1] Error during demuxing: {os.strerror(getattr(errno, name))}"
    assert media.failed_line("/m/a.mkv", said) == said
    assert chapters.STORAGE_ERRORS.search(said)


@pytest.mark.parametrize("said", [READ_ERROR, "[in#0 @ 0x1] I/O error", "Remote I/O error"])
def test_ffmpegs_own_words_are_those_of_a_failed_read(said: str) -> None:
    assert media.failed_line("/m/a.mkv", said) == said


@pytest.mark.parametrize("said", FAILED)
def test_a_chapter_read_that_says_a_read_failed_is_not_all_the_chapters(
    tools: Callable[[str], None], clip: Path, said: str
) -> None:
    tools(said.format(path=clip))
    read = chapters.read(str(clip))
    assert (read.ok, read.transient, read.chapters) == (False, True, [])
    assert media.failed_line(str(clip), read.error or "")  # the backfill's reader of it


@pytest.mark.parametrize("said", CUT)
def test_the_chapters_of_a_cut_file_are_those_it_holds(
    tools: Callable[[str], None], clip: Path, said: str
) -> None:
    tools(said)
    read = chapters.read(str(clip))
    assert (read.ok, len(read.chapters)) == (True, 1)


# --- the look of the analyzer's own -------------------------------------------

MIB = 1 << 20


def failing_reads(monkeypatch: pytest.MonkeyPatch, at: int, code: int = errno.EIO) -> None:
    """media's own reads find a bad place at the byte at: they give what is
    before it, and fail (code) there."""

    def opened(path: str, *args: Any, **kwargs: Any) -> Any:
        f = open(path, *args, **kwargs)

        class Fails:
            def read(self, n: int) -> bytes:
                here = f.tell()
                if here < at:
                    return f.read(min(n, at - here))
                if here < at + 512 and n:
                    raise OSError(code, os.strerror(code))
                return f.read(n)

            def __getattr__(self, name: str) -> Any:
                return getattr(f, name)

            def __enter__(self) -> Any:
                return self

            def __exit__(self, *_: object) -> None:
                f.close()

        return Fails()

    monkeypatch.setattr(media, "open", opened, raising=False)


@pytest.fixture
def long(tmp_path: Path) -> Path:
    path = tmp_path / "long.mkv"
    path.write_bytes(bytes(8 * MIB))
    return path


@pytest.mark.parametrize("said", [
    "[mov,mp4 @ 0x1] stream 0, offset 0x300000: partial file",
    "[matroska,webm @ 0x1] File ended prematurely at pos. 3145728 (0x300000)",
], ids=["partial file", "ended prematurely"])
def test_a_place_that_cannot_be_read_makes_a_short_read_a_failed_one(
    monkeypatch: pytest.MonkeyPatch, long: Path, said: str
) -> None:
    media.heard(str(long), said)  # it reads: a file cut short, or a damaged one
    failing_reads(monkeypatch, 3 * MIB + 5000)
    with pytest.raises(media.ReadFailed) as raised:
        media.heard(str(long), said)
    assert raised.value.said == f"{os.strerror(errno.EIO)}: {long}"


@pytest.mark.parametrize("at", [0, 8 * MIB - 1], ids=["its start", "its end"])
def test_a_run_that_says_nothing_of_a_file_that_cannot_be_read_is_no_result(
    monkeypatch: pytest.MonkeyPatch, long: Path, at: int
) -> None:
    failing_reads(monkeypatch, at)
    with pytest.raises(media.ReadFailed):
        media.heard(str(long), "")


@pytest.mark.parametrize("code", [errno.EACCES, errno.EINVAL])
def test_a_look_that_fails_for_something_else_says_nothing(
    monkeypatch: pytest.MonkeyPatch, long: Path, code: int
) -> None:
    failing_reads(monkeypatch, 0, code)
    media.heard(str(long), "")


def test_a_look_at_a_file_that_is_not_there_says_nothing(tmp_path: Path) -> None:
    media.heard(str(tmp_path / "gone.mkv"), "")


def test_a_look_that_does_not_answer_is_a_failed_read(
    monkeypatch: pytest.MonkeyPatch, long: Path
) -> None:
    monkeypatch.setattr(media, "LOOK_TIMEOUT_S", 0.05)
    monkeypatch.setattr(media, "_read_at", lambda *_: time.sleep(1))
    with pytest.raises(media.ReadFailed, match="timed out"):
        media.heard(str(long), "")


def test_an_answer_cut_short_by_a_failed_read_is_the_disks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path
) -> None:
    folder = tmp_path / "bin"
    folder.mkdir()
    monkeypatch.setenv("PATH", f"{folder}{os.pathsep}{os.environ['PATH']}")
    stand_in(folder, "ffprobe", f"sys.stderr.write({READ_ERROR!r}); print('{{\"chapt')")
    read = chapters.read(str(clip))
    assert (read.ok, read.transient) == (False, True)


@pytest.mark.parametrize("failing_at", [0, None], ids=["the storage's", "the file's"])
def test_a_header_read_that_exits_with_an_error_and_names_no_storage(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path, failing_at: int | None
) -> None:
    folder = tmp_path / "bin"
    folder.mkdir()
    monkeypatch.setenv("PATH", f"{folder}{os.pathsep}{os.environ['PATH']}")
    stand_in(folder, "ffprobe", "sys.stderr.write('moov atom not found'); sys.exit(1)")
    if failing_at is not None:
        failing_reads(monkeypatch, failing_at)
    read = chapters.read(str(clip))
    assert (read.ok, read.transient) == (False, failing_at is not None)


# --- the captions -------------------------------------------------------------

LISTING = "its packets could not be listed: ffprobe exited 1: Read error"


def look(why: str, **kw: Any) -> captions._Look:
    frames = [{"pts_time": f"{100 + n / 25:.3f}", "interlaced_frame": 0, "repeat_pict": 0}
              for n in range(50)]
    return captions._Look(**{"streams": [{"nb_read_packets": "50"}], "frames": frames,
                             "why": why, "fmt": {}, **kw})


@pytest.mark.parametrize("short", [
    {"error": "it decoded 3 frames, fewer than 24", "why": READ_ERROR},
    {"why": "", "keyed": (False, LISTING)},
], ids=["too few frames", "its place not shown"])
def test_a_captions_window_cut_short_by_a_failed_read_is_the_disks(short: dict) -> None:
    keyed = short.pop("keyed", (True, ""))
    aim = 100.0 if short["why"] else 103.0
    w = captions._window(0.5, aim, look(**short), 48, [], keyed)
    assert w.transient and w.captions is None  # a failed window shows neither
    assert media.failed_line("/m/a.mkv", w.error)


def test_a_whole_captions_read_cut_short_by_a_failed_read_is_the_disks() -> None:
    w = captions._whole(look(READ_ERROR), 100.0, 400.0, 0, 1.0, 0.04)
    assert w.transient and w.captions is None and "Read error" in w.error


# --- the picture area ----------------------------------------------------------


def film(path: Path) -> Path:
    """A minute of noise, made with PyAV alone."""
    import av
    import numpy as np

    noise = np.random.default_rng(1)
    with av.open(str(path), "w") as out:
        v = out.add_stream("mpeg4", rate=5)
        v.width, v.height, v.pix_fmt, v.gop_size = 320, 180, "yuv420p", 5
        v.bit_rate = 2_000_000
        for _ in range(300):
            frame = av.VideoFrame.from_ndarray(
                noise.integers(0, 256, (180, 320, 3), dtype=np.uint8), format="rgb24")
            out.mux(v.encode(frame))
        out.mux(v.encode())
    return path


class Failing:
    """A file whose reads fail from a place on."""

    def __init__(self, f: Any, at: int) -> None:
        self.f, self.at = f, at

    def readinto(self, b: Any) -> int:
        if self.f.tell() + len(b) > self.at:
            raise OSError(errno.EIO, os.strerror(errno.EIO))
        return self.f.readinto(b)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.f, name)


@pytest.mark.parametrize("share", [0.0, 0.05, 0.5, 0.9])
def test_a_picture_area_is_not_measured_of_a_file_a_read_of_which_failed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, share: float
) -> None:
    path = film(tmp_path / "noise.mkv")
    real = sources._Counting.__init__

    def broken(self: Any, of: str) -> None:
        real(self, of)
        self._f = Failing(self._f, int(os.path.getsize(of) * share))

    monkeypatch.setattr(sources._Counting, "__init__", broken)
    out = child.run(str(path), None)
    assert "Input/output error" in out.get("error", ""), out
    assert "area" not in out and "reason" not in out


# --- the packaging -------------------------------------------------------------

STEPS = ("probe", "transmux", "subtitles", "trickplay")
OF_ITS_OUTPUT = "what the tool writes"


def packaging(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, step: str, said: str) -> Path:
    """Stand-ins for the packager's tools, the one of `step` saying `said`."""
    folder = tmp_path / "bin"
    folder.mkdir()
    monkeypatch.setenv("PATH", f"{folder}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(packager, "PACKAGES_ROOT", tmp_path / "packages")

    def say(of: str) -> str:
        if of != step:
            return "pass"
        if said == OF_ITS_OUTPUT:
            return "sys.stderr.write(a[-1] + ': Input/output error\\n')"
        return f"sys.stderr.write({said + chr(10)!r})"

    answer = {
        "format": {"format_name": "matroska,webm", "duration": "100.000000"},
        "streams": [{"codec_type": "video", "codec_name": "h264"},
                    {"codec_type": "audio", "codec_name": "aac"},
                    {"codec_type": "subtitle", "codec_name": "subrip"}],
    }
    stand_in(folder, "ffprobe", f"{say('probe')}\nprint({json.dumps(answer)!r})")
    stand_in(folder, "ffmpeg", (
        "if a[-1].endswith('transmux.mp4'):\n"
        f"    {say('transmux')}\n"
        "elif a[-1].endswith('.vtt'):\n"
        f"    {say('subtitles')}\n"
        "else:\n"
        f"    {say('trickplay')}\n"
        "open(a[-1].replace('%04d', '0000'), 'wb').write(b'made')"
    ))
    stand_in(folder, "packager", (
        "if a != ['--version']:\n"  # asked its version, it is in the caller's folder
        "    for d in ('hls/v0', 'hls/a0'):\n        os.makedirs(d, exist_ok=True)\n"
        "print('shaka 3')"
    ))
    return packager._item_root(ITEM, "movie")


@pytest.mark.parametrize("step", STEPS)
def test_no_package_of_a_read_that_failed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path, step: str
) -> None:
    out = packaging(monkeypatch, tmp_path, step, READ_ERROR)
    with pytest.raises(media.ReadFailed):
        packager.package_item(ITEM, str(clip), "movie")
    assert (out / ".failed").exists()
    assert not (out / ".complete").exists() and not (out / "manifest.json").exists()


@pytest.mark.parametrize("step", STEPS)
def test_a_film_whose_tools_say_harmless_things_is_packaged(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path, step: str
) -> None:
    out = packaging(monkeypatch, tmp_path, step, "\n".join(CUT))
    manifest = packager.package_item(ITEM, str(clip), "movie")
    assert (out / ".complete").exists() and manifest["subtitles"] and manifest["trickplay"]


@pytest.mark.parametrize("step", STEPS[1:])
def test_what_a_tool_says_of_a_file_it_writes_is_no_failed_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path, step: str
) -> None:
    out = packaging(monkeypatch, tmp_path, step, OF_ITS_OUTPUT)
    packager.package_item(ITEM, str(clip), "movie")
    assert (out / ".complete").exists()


def queued(monkeypatch: pytest.MonkeyPatch, path: Path,
           packaged: Callable[..., None], until: Callable[[], bool]) -> None:
    """Run main() with one title queued for packaging, until `until`."""
    for key in ("KATALOG_API_URL", "OIDC_TOKEN_URL", "OIDC_CLIENT_ID", "OIDC_CLIENT_SECRET"):
        monkeypatch.setenv(key, "http://catalog.test")
    for key in ("CHAPTER_BACKFILL", "CAPTIONS_BACKFILL", "PICTURE_AREA", "PICTURE_BACKFILL"):
        monkeypatch.setenv(key, "false")
    monkeypatch.setattr(media, "LOOK_EVERY_S", 0.01)
    monkeypatch.setattr(main, "run_event_consumer", lambda **_kwargs: None)
    monkeypatch.setattr(main, "_configure_logging", lambda: None)
    monkeypatch.setattr(main.signal, "signal", lambda *_args: None)
    monkeypatch.setattr(main, "package_item", packaged)
    monkeypatch.setattr(KatalogClient, "get_item", lambda *_a: worker.ClaimedItem(
        id=ITEM, type="movie", title="Clip", year=None, duration_ms=None, path=str(path)))

    def serve(app: Any, **_kwargs: object) -> None:
        routes = {r.path: r.endpoint for r in app.routes if "POST" in r.methods}
        routes["/api/package/{item_id}"](ITEM)
        deadline = time.monotonic() + 5
        while not until():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        time.sleep(0.2)  # nothing more follows

    monkeypatch.setattr(main.uvicorn, "run", serve)
    main.main()


@pytest.mark.parametrize("failures,runs", [(1, 2), (99, 1 + media.MOMENTS)])
def test_a_packaging_whose_read_the_disk_failed_is_made_again(
    monkeypatch: pytest.MonkeyPatch, disk: Disk, failures: int, runs: int
) -> None:
    made: list[str] = []

    def package_item(_id: str, src: str, **_kwargs: object) -> None:
        made.append(src)
        if len(made) <= failures:
            media.heard(src, READ_ERROR)

    queued(monkeypatch, disk.clip, package_item, lambda: len(made) >= runs)
    assert len(made) == runs


def test_a_packaging_whose_disk_goes_waits_for_it(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    made: list[str] = []
    looks: list[int] = []

    def package_item(_id: str, src: str, **_kwargs: object) -> None:
        made.append(src)
        if len(made) == 1:
            disk.empty()
            raise packager.PackageError("ffmpeg transmux exited 1")

    def until() -> bool:
        looks.append(1)
        if len(looks) == 20:
            assert len(made) == 1  # waiting, not tried against an empty root
            disk.back()
        return len(made) == 2

    queued(monkeypatch, disk.clip, package_item, until)
    assert len(made) == 2


def test_a_packaging_that_cannot_write_is_made_once(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    made: list[str] = []

    def package_item(_id: str, src: str, **_kwargs: object) -> None:
        made.append(src)
        raise packager.PackageError("shaka-packager exited 1: Input/output error")

    queued(monkeypatch, disk.clip, package_item, lambda: bool(made))
    assert len(made) == 1


def test_a_packaging_that_fails_of_its_own_is_made_once(
    monkeypatch: pytest.MonkeyPatch, clip: Path
) -> None:
    made: list[str] = []

    def package_item(_id: str, src: str, **_kwargs: object) -> None:
        made.append(src)
        media.heard(src, READ_ERROR)  # under no root: a failed read, not retried

    queued(monkeypatch, clip, package_item, lambda: bool(made))
    assert len(made) == 1


# --- the analyze pass ------------------------------------------------------------


def failing(monkeypatch: pytest.MonkeyPatch, module: Any, name: str) -> list[int]:
    runs: list[int] = []

    def run(path: str, *_args: object, **_kwargs: object) -> Any:
        runs.append(1)
        media.heard(path, READ_ERROR)

    monkeypatch.setattr(module, name, run)
    return runs


@pytest.mark.parametrize("rooted", [True, False])
def test_a_step_whose_read_failed_is_never_skipped(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, rooted: bool
) -> None:
    disk = Disk(monkeypatch, tmp_path / "media")
    if not rooted:
        monkeypatch.delenv("MEDIA_ROOTS")
    loop = Loop(monkeypatch, disk.clip)
    runs = failing(monkeypatch, blackframe, "detect")
    broker = loop.broker()
    loop.run(broker)
    assert len(runs) == (1 + media.MOMENTS if rooted else 1)
    assert loop.catalog.step_writes("blackframe")[-1] == ("blackframe", "failed")
    assert ("blackframe", "skipped") not in loop.catalog.step_writes()
    assert broker.committed() == [0]


def test_a_header_read_that_failed_under_no_root_ends_no_pass(
    monkeypatch: pytest.MonkeyPatch, clip: Path
) -> None:
    loop = Loop(monkeypatch, clip)
    error = f"the disk failed the read: {READ_ERROR}"
    monkeypatch.setattr(chapters, "detect", lambda *_a, **_k: chapters.ChapterResult(
        segments=[], chapters=[],
        read=chapters.ChapterRead(path=str(clip), ok=False, error=error, transient=True)))
    failing(monkeypatch, length, "of")
    broker = loop.broker()
    logs = loop.run(broker)
    assert lines(logs, "consumer.read_failed_by_disk") == []
    assert loop.catalog.step_writes("chapter")[-1] == ("chapter", "failed")
    assert loop.catalog.step_writes("silence")[-1][1] != "failed"
    assert broker.committed() == [0]


def test_a_title_whose_picture_read_the_disk_failed_gets_it_on_a_new_read(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    loop = Loop(monkeypatch, disk.clip)
    detail = loop.catalog.detail
    loop.catalog.detail = lambda i: {**detail(i), "hasOwnBackdrop": False}
    runs: list[int] = []

    def extract(path: str, *_args: object) -> bytes | None:
        runs.append(1)
        if len(runs) == 1:
            media.heard(path, READ_ERROR)
        return b"\xff\xd8picture"

    monkeypatch.setattr(keyframe, "extract", extract)
    broker = loop.broker()
    logs = loop.run(broker)
    assert len(runs) == 2
    assert len(lines(logs, "consumer.read_failed_by_disk")) == 1
    assert "failed" not in statuses(loop.catalog)
    assert broker.committed() == [0]
