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
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi import HTTPException
from test_chapter_backfill import Catalog, at, backfill, job
from test_delivery import Loop
from test_disk_away import Disk, lines, statuses
from test_redelivery import ITEM

from analyzer import main, media, packager, worker
from analyzer.katalog import KatalogClient
from analyzer.pipelines import (
    ToolDied,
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
    monkeypatch.setattr(media, "_stuck", {})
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


# --- a Matroska file cut in its header --------------------------------------------

# What ffmpeg 4.4 (and ffprobe) say of it, and what ffmpeg 7 and later say: it
# can't be opened, in the words of a failed read.
HEADER_CUT = {
    "4.4": "[matroska,webm @ 0x1] File ended prematurely\n{path}: Input/output error",
    "later": ("[in#0 @ 0x1] File ended prematurely\n"
              "[in#0 @ 0x2] Error opening input: Input/output error\n"
              "Error opening input file {path}.\n"
              "Error opening input files: Input/output error"),
}


def exiting(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, said: str, code: int) -> None:
    """ffmpeg and ffprobe that say said and end with code."""
    folder = tmp_path / "bin"
    folder.mkdir()
    monkeypatch.setenv("PATH", f"{folder}{os.pathsep}{os.environ['PATH']}")
    body = f"sys.stderr.write({said + chr(10)!r}); sys.exit({code})"
    stand_in(folder, "ffmpeg", body)
    stand_in(folder, "ffprobe",
             f"if a == ['-version']:\n    print('ffprobe version 4.4.2'); sys.exit()\n{body}")


@pytest.mark.parametrize("said", HEADER_CUT)
def test_a_file_cut_in_its_header_is_the_files_doing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path, said: str
) -> None:
    exiting(monkeypatch, tmp_path, HEADER_CUT[said].format(path=clip), 1)
    assert silence.detect(str(clip), 2_600_000) == []
    assert blackframe.detect(str(clip), 2_600_000) == []
    assert length.probe(str(clip)) is None
    assert subtitles.detect(str(clip), 2_600_000) == []
    assert keyframe.extract(str(clip), 60_000, []) is None
    read = chapters.read(str(clip))
    assert (read.ok, read.transient) == (False, False)
    assert "cut short" in read.error and media.failed_line(str(clip), read.error) is None


@pytest.mark.parametrize("said,code,unread", [
    (HEADER_CUT["4.4"], 0, False),
    ("[matroska,webm @ 0x1] Read error\n" + HEADER_CUT["4.4"], 1, False),
    ("{path}: Input/output error", 1, False),
    (HEADER_CUT["4.4"], 1, True),
    ("[matroska,webm @ 0x1] File ended prematurely\n{path}: Stale file handle", 1, False),
], ids=["it ended well", "a read error besides", "nothing ended early", "it does not read",
        "another word of the storage"])
def test_words_of_a_failed_read_that_are_not_a_cut_headers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path, said: str, code: int,
    unread: bool,
) -> None:
    exiting(monkeypatch, tmp_path, said.format(path=clip), code)
    if unread:
        failing_reads(monkeypatch, 0)
    with pytest.raises(media.ReadFailed):
        silence.detect(str(clip), 2_600_000)
    assert chapters.read(str(clip)).transient


@pytest.mark.skipif(not shutil.which("ffmpeg") or not shutil.which("ffprobe"),
                    reason="needs ffmpeg and ffprobe")
def test_a_real_file_cut_in_its_header(tmp_path: Path) -> None:
    font, full, cut = tmp_path / "font.ttf", tmp_path / "full.mkv", tmp_path / "cut.mkv"
    font.write_bytes(bytes(range(256)) * 80)
    subprocess.run(
        ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "sine=d=2", "-attach", str(font),
         "-metadata:s:t", "mimetype=font/ttf", "-c:a", "aac", str(full)],
        check=True, stdin=subprocess.DEVNULL)
    cut.write_bytes(full.read_bytes()[:5000])
    assert silence.detect(str(cut), 600_000) == []
    read = chapters.read(str(cut))
    assert (read.ok, read.transient) == (False, False) and "cut short" in read.error


# --- the episodes beside one ----------------------------------------------------


@pytest.fixture
def season(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Callable[..., dict[str, str]]:
    """Four episodes that share their sound, and stand-ins that say `said`
    when `tool` reads bad.mkv, and then end by `end`."""
    folder = tmp_path / "bin"
    folder.mkdir()
    monkeypatch.setenv("PATH", f"{folder}{os.pathsep}{os.environ['PATH']}")

    def make(said: str = "", tool: str = "ffmpeg", end: str = "pass",
             under: Path | None = None) -> dict[str, str]:
        paths = {}
        for name in ("episode", "one", "two", "bad"):
            path = (under or tmp_path) / f"{name}.mkv"
            path.write_bytes(b"\x1a\x45\xdf\xa3")
            paths[name] = str(path)
        wrong = f"    sys.stderr.write({said + chr(10)!r}); sys.stderr.flush(); {end}\n"
        stand_in(folder, "ffmpeg", (
            "if a[a.index('-i') + 1].endswith('bad.mkv'):\n"
            + (wrong if tool == "ffmpeg" else "    pass\n")
        ))
        stand_in(folder, "ffprobe", (
            "if a[-1].endswith('bad.mkv'):\n"
            + (wrong if tool == "ffprobe" else "    pass\n")
            + "print('{\"format\": {\"duration\": \"600\"}}')"
        ))
        stand_in(folder, "fpcalc", (
            "sys.stdin.buffer.read()\n"
            "print(json.dumps({'fingerprint': list(range(400))}))"
        ))
        return paths

    return make


def compared(p: dict[str, str], *names: str) -> list[str]:
    found = chromaprint.detect(p["episode"], 600_000, [p[n] for n in names])
    return [s["kind"] for s in found]


@pytest.mark.parametrize("tool", ["ffmpeg", "ffprobe"], ids=["its fingerprint", "its length"])
def test_an_episode_beside_it_whose_read_failed_is_left_out(
    season: Callable[..., dict[str, str]], tool: str
) -> None:
    p = season(READ_ERROR, tool)
    assert compared(p, "bad", "one", "two") == ["intro", "credits"]


@pytest.mark.parametrize("tool", ["ffmpeg", "ffprobe"], ids=["its fingerprint", "its length"])
def test_too_few_episodes_because_a_read_failed_is_not_nothing_to_compare_with(
    season: Callable[..., dict[str, str]], tool: str
) -> None:
    p = season(READ_ERROR, tool)
    with pytest.raises(media.ReadFailed):
        compared(p, "bad", "one")


@pytest.mark.parametrize("start", ["0.00", "300.00"], ids=["the intro", "the credits"])
def test_either_window_that_lacks_an_episode_for_a_failed_read_is_not_nothing(
    season: Callable[..., dict[str, str]], tmp_path: Path, start: str
) -> None:
    p = season()
    stand_in(tmp_path / "bin", "ffmpeg", (
        f"if a[a.index('-i') + 1].endswith('bad.mkv') and a[a.index('-ss') + 1] == {start!r}:\n"
        f"    sys.stderr.write({READ_ERROR!r})"
    ))
    with pytest.raises(media.ReadFailed):
        compared(p, "bad", "one")


def test_too_few_episodes_from_the_start_is_nothing_to_compare_with(
    season: Callable[..., dict[str, str]]
) -> None:
    assert compared(season(), "one") == []


def test_a_wait_for_the_disk_of_an_episode_beside_it_is_the_passs(
    season: Callable[..., dict[str, str]], disk: Disk
) -> None:
    p = season(READ_ERROR, under=disk.clip.parent)
    with pytest.raises(media.Interrupted):
        compared(p, "bad", "one", "two")


# --- a tool that died ------------------------------------------------------------

# A stand-in that ends by the signal n, as a tool that crashed or was killed.
DIES = ("import signal; signal.signal({n}, signal.SIG_DFL) if {n} != 9 else None; "
        "os.kill(os.getpid(), {n})")


def ending(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, end: str) -> None:
    folder = tmp_path / "bin"
    folder.mkdir()
    monkeypatch.setenv("PATH", f"{folder}{os.pathsep}{os.environ['PATH']}")
    stand_in(folder, "ffmpeg", f"sys.stdout.write('half'); sys.stdout.flush()\n{end}")
    stand_in(folder, "fpcalc", "sys.stdin.buffer.read()\nprint('{\"fingerprint\": [7]}')")


SCANS = {
    "silence": lambda p: silence.detect(p, 2_600_000),
    "blackframe": lambda p: blackframe.detect(p, 2_600_000),
    "chromaprint": lambda p: chromaprint._fingerprint(p, 0, 10),
}


@pytest.mark.parametrize("n", [signal.SIGSEGV, signal.SIGKILL, signal.SIGABRT])
@pytest.mark.parametrize("scan", SCANS)
def test_a_tool_that_died_found_no_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path, scan: str, n: int
) -> None:
    ending(monkeypatch, tmp_path, DIES.format(n=int(n)))
    with pytest.raises(ToolDied):
        SCANS[scan](str(clip))


@pytest.mark.parametrize("code", [1, 187, 234])
@pytest.mark.parametrize("scan", SCANS)
def test_a_file_without_sound_or_picture_is_no_tool_that_died(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path, scan: str, code: int
) -> None:
    ending(monkeypatch, tmp_path, f"sys.exit({code})")
    SCANS[scan](str(clip))


def test_ffmpeg_ended_by_a_closed_pipe_is_no_tool_that_died(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path
) -> None:
    ending(monkeypatch, tmp_path, DIES.format(n=int(signal.SIGPIPE)))
    assert chromaprint._fingerprint(str(clip), 0, 10) == [7]


@pytest.mark.parametrize("scan", ["silence", "blackframe"])
@pytest.mark.parametrize("said,raised", [("", ToolDied), (READ_ERROR, media.ReadFailed)],
                         ids=["slow", "its read failed"])
def test_a_scan_that_did_not_end_found_no_nothing(
    monkeypatch: pytest.MonkeyPatch, clip: Path, scan: str, said: str, raised: type
) -> None:
    def late(cmd: list[str], **kwargs: Any) -> Any:
        raise subprocess.TimeoutExpired(cmd, kwargs["timeout"], stderr=said.encode())

    monkeypatch.setattr(subprocess, "run", late)
    with pytest.raises(raised):
        SCANS[scan](str(clip))


def test_a_fingerprint_that_did_not_end_is_no_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path
) -> None:
    ending(monkeypatch, tmp_path, "pass")
    monkeypatch.setattr(chromaprint, "FPCALC_TIMEOUT_S", 0.3)
    stand_in(tmp_path / "bin", "fpcalc", "import time; time.sleep(30)")
    with pytest.raises(ToolDied):
        chromaprint._fingerprint(str(clip), 0, 10)


@pytest.mark.parametrize("kind", ["silence", "blackframe"])
def test_the_step_of_a_scan_that_died_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path, kind: str
) -> None:
    ending(monkeypatch, tmp_path, DIES.format(n=int(signal.SIGKILL)))
    module = {"silence": silence, "blackframe": blackframe}[kind]
    real = module.detect
    loop = Loop(monkeypatch, clip)
    monkeypatch.setattr(module, "detect", real)
    monkeypatch.setattr(length, "of", lambda *_a, **_k: 600_000)
    broker = loop.broker()
    loop.run(broker)
    assert loop.catalog.step_writes(kind)[-1] == (kind, "failed")
    assert broker.committed() == [0]


@pytest.mark.parametrize("names,found", [
    (("bad", "one", "two"), ["intro", "credits"]), (("bad", "one"), None),
], ids=["enough without it", "too few without it"])
def test_an_episode_beside_it_whose_ffmpeg_died_is_left_out(
    season: Callable[..., dict[str, str]], names: tuple[str, ...], found: list[str] | None
) -> None:
    p = season(end=DIES.format(n=int(signal.SIGKILL)))
    if found is None:
        with pytest.raises(ToolDied):
            compared(p, *names)
    else:
        assert compared(p, *names) == found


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


def test_every_named_place_is_looked_at(monkeypatch: pytest.MonkeyPatch, long: Path) -> None:
    said = ("stream 0, offset 0x100000: partial file\n"
            "File ended prematurely at pos. 5242880 (0x500000)")
    failing_reads(monkeypatch, 5 * MIB + 100)
    with pytest.raises(media.ReadFailed):
        media.heard(str(long), said)


@pytest.mark.parametrize("number", ["0xffffffffffffffff", "9223372036854775808"])
def test_a_place_no_file_has_does_not_hide_the_others(
    monkeypatch: pytest.MonkeyPatch, long: Path, number: str
) -> None:
    said = f"offset {number}: partial file\nat pos. 3145728"
    media.heard(str(long), said)
    failing_reads(monkeypatch, 3 * MIB + 100)
    with pytest.raises(media.ReadFailed):
        media.heard(str(long), said)


@pytest.mark.parametrize("name", ["errno.EIO", "errno.ESTALE", "errno.ENOTCONN", "errno.ENXIO"])
def test_each_of_the_storages_errors_on_the_look_is_a_failed_read(
    monkeypatch: pytest.MonkeyPatch, long: Path, name: str
) -> None:
    failing_reads(monkeypatch, 0, getattr(errno, name.removeprefix("errno.")))
    with pytest.raises(media.ReadFailed):
        media.heard(str(long), "")


def test_no_more_looks_are_started_where_they_hang(
    monkeypatch: pytest.MonkeyPatch, long: Path
) -> None:
    release = threading.Event()
    monkeypatch.setattr(media, "LOOK_TIMEOUT_S", 0.02)
    monkeypatch.setattr(media, "_read_at", lambda *_: release.wait(20))
    before = set(threading.enumerate())
    try:
        for _ in range(12):
            assert media.NO_ANSWER in (media.failed_read(str(long), "") or "")
        assert len(set(threading.enumerate()) - before) == media._HUNG_MAX
    finally:
        release.set()


@pytest.mark.parametrize("name", ["two\nlines Read error.mkv", "sep\u2028Read error.mkv"],
                         ids=["a line break", "U+2028"])
def test_a_files_own_name_is_no_word_of_a_failed_read(name: str) -> None:
    path = f"/media/{name}"
    said = (f"[matroska,webm @ 0x1] {path}: Invalid data found when processing input\n"
            f"Input #0, matroska,webm, from '{path}':\n"
            "    title           : a\u2028Read error")
    assert media.failed_line(path, said) is None
    assert media.failed_line(path, f"{path}: Input/output error") == f"{path}: Input/output error"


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
    # under no root too, it is the storage's: to be read again
    with pytest.raises(media.Interrupted, match=media.NO_ANSWER):
        media.heard(str(long), "")


def hanging_look(monkeypatch: pytest.MonkeyPatch, hangs: int) -> None:
    """The first `hangs` reads of media's own do not answer in time."""
    monkeypatch.setattr(media, "LOOK_TIMEOUT_S", 0.05)
    monkeypatch.setattr(media, "LOOK_EVERY_S", 0.01)
    real, looks = media._read_at, []

    def read_at(path: str, places: list[int]) -> None:
        looks.append(1)
        if len(looks) <= hangs:
            time.sleep(0.5)
        real(path, places)

    monkeypatch.setattr(media, "_read_at", read_at)


@pytest.mark.parametrize("rooted", [True, False])
@pytest.mark.parametrize("hangs,last", [(1, "skipped"), (99, "failed")])
def test_a_step_whose_file_gave_no_answer_is_run_again(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, rooted: bool, hangs: int, last: str
) -> None:
    disk = Disk(monkeypatch, tmp_path / "media")
    if not rooted:
        monkeypatch.delenv("MEDIA_ROOTS")
    loop = Loop(monkeypatch, disk.clip)
    monkeypatch.setattr(length, "of", lambda *_a, **_k: 600_000)  # it reads nothing
    runs: list[int] = []

    def detect(path: str, _duration_ms: int | None) -> list[dict]:
        runs.append(1)
        media.heard(path, "")
        return []

    monkeypatch.setattr(blackframe, "detect", detect)
    hanging_look(monkeypatch, hangs)
    broker = loop.broker()
    loop.run(broker)
    assert len(runs) == (2 if hangs == 1 else 1 + media.MOMENTS)
    assert loop.catalog.step_writes("blackframe")[-1] == ("blackframe", last)
    assert broker.committed() == [0]


def test_a_chapter_read_of_a_file_that_gives_no_answer_is_made_again(
    monkeypatch: pytest.MonkeyPatch, tools: Callable[[str], None], clip: Path
) -> None:
    tools("")
    hanging_look(monkeypatch, 1)
    read = chapters.read(str(clip))
    assert (read.ok, read.transient) == (False, True)
    assert media.said_lost(str(clip), read.error or "")  # under no root too


@pytest.mark.parametrize("hangs,runs", [(1, 2), (99, 1 + media.MOMENTS)])
def test_a_picture_whose_read_gave_no_answer_is_made_again(
    monkeypatch: pytest.MonkeyPatch, clip: Path, hangs: int, runs: int
) -> None:
    loop = Loop(monkeypatch, clip)
    monkeypatch.setattr(length, "of", lambda *_a, **_k: 600_000)  # it reads nothing
    detail = loop.catalog.detail
    loop.catalog.detail = lambda i: {**detail(i), "hasOwnBackdrop": False}
    made: list[int] = []

    def extract(path: str, *_args: object) -> bytes | None:
        made.append(1)
        media.heard(path, "")
        return b"\xff\xd8picture"

    monkeypatch.setattr(keyframe, "extract", extract)
    hanging_look(monkeypatch, hangs)
    broker = loop.broker()
    loop.run(broker)
    assert len(made) == runs and broker.committed() == [0]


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


# --- the chapter backfill -------------------------------------------------------


@pytest.mark.parametrize("file_reads", [True, False], ids=["the file reads", "it does not"])
def test_a_title_whose_read_is_refused_again_and_again_is_counted_at_last(
    monkeypatch: pytest.MonkeyPatch, clip: Path, file_reads: bool
) -> None:
    error = f"the disk failed the read: {READ_ERROR}"
    monkeypatch.setattr(chapters, "read", lambda *_a, **_k: chapters.ChapterRead(
        path=str(clip), ok=False, error=error, transient=True))
    if not file_reads:
        failing_reads(monkeypatch, 0)
    catalog = Catalog(*({"items": [job(str(clip))], "deadline": at(1800)} for _ in range(5)))
    worked = backfill(catalog)
    for _ in range(5):
        worked.claim_once()
    said = [read["transient"] for _, read, _ in catalog.failed]
    assert said == ([True, True, False, False, False] if file_reads else [True] * 5)


def test_a_title_read_well_in_between_is_not_counted(
    monkeypatch: pytest.MonkeyPatch, clip: Path
) -> None:
    refused = chapters.ChapterRead(path=str(clip), ok=False, transient=True,
                                   error=f"the disk failed the read: {READ_ERROR}")
    reads = [refused, refused, chapters.ChapterRead(path=str(clip), ok=True),
             chapters.ChapterRead(**{**vars(refused)}), chapters.ChapterRead(**{**vars(refused)})]
    monkeypatch.setattr(chapters, "read", lambda *_a, **_k: reads.pop(0))
    catalog = Catalog(*({"items": [job(str(clip))], "deadline": at(1800)} for _ in range(5)))
    worked = backfill(catalog)
    for _ in range(5):
        worked.claim_once()
    assert [read["transient"] for _, read, _ in catalog.failed] == [True] * 4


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


@pytest.mark.parametrize("leading", [0, None], ids=["nothing else wrong", "short otherwise too"])
def test_a_whole_captions_read_cut_short_by_a_failed_read_is_the_disks(
    leading: int | None
) -> None:
    w = captions._whole(look(READ_ERROR), 100.0, 101.9, leading, 1.0, 0.04)
    assert w.transient and w.captions is None and "Read error" in w.error


def test_captions_seen_before_a_read_failed_are_seen() -> None:
    seen = look(READ_ERROR)
    for frame in seen.frames:
        frame["side_data_list"] = [{"side_data_type": "ATSC A53 Part 4 Closed Captions"}]
    window = captions._window(0.5, 100.0, seen, 48, [], (True, ""))
    whole = captions._whole(seen, 100.0, 101.9, 0, 1.0, 0.04)
    assert [(w.captions, w.error) for w in (window, whole)] == [(True, None)] * 2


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


def packaged_before(out: Path, marker: str) -> dict[str, str]:
    """A package made before in out, finished by `marker`."""
    (out / "hls/v0").mkdir(parents=True)
    (out / "hls/v0/seg-00001.m4s").write_text("the only picture left")
    (out / marker).write_text("then")
    return contents(out)


def contents(folder: Path) -> dict[str, str]:
    return {p.relative_to(folder).as_posix(): p.read_text()
            for p in folder.rglob("*") if p.is_file()}


@pytest.mark.parametrize("marker", [".complete", "package.json"])
def test_a_finished_package_is_not_packaged_over(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path, marker: str
) -> None:
    out = packaging(monkeypatch, tmp_path, "none", "")
    before = packaged_before(out, marker)
    with pytest.raises(packager.PackageError, match="finished package"):
        packager.package_item(ITEM, str(clip), "movie")
    assert contents(out) == before


@pytest.mark.parametrize("said", [READ_ERROR, "Invalid data found when processing input"],
                         ids=["its read fails", "it is damaged"])
def test_nothing_is_wiped_before_the_original_has_been_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path, said: str
) -> None:
    out = packaging(monkeypatch, tmp_path, "none", "")
    before = packaged_before(out, ".failed")
    stand_in(tmp_path / "bin", "ffprobe", f"sys.stderr.write({said!r}); sys.exit(1)")
    with pytest.raises(Exception):  # noqa: B017
        packager.package_item(ITEM, str(clip), "movie")
    assert contents(out)["hls/v0/seg-00001.m4s"] == before["hls/v0/seg-00001.m4s"]
    assert contents(out)[".failed"] != "then"


def test_a_probe_that_fails_makes_no_package_whatever_it_answers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path
) -> None:
    out = packaging(monkeypatch, tmp_path, "none", "")
    answer = {"format": {"duration": "100"},
              "streams": [{"codec_type": "video", "codec_name": "h264"}]}
    stand_in(tmp_path / "bin", "ffprobe", f"print({json.dumps(answer)!r}); sys.exit(1)")
    with pytest.raises(subprocess.CalledProcessError):
        packager.package_item(ITEM, str(clip), "movie")
    assert not (out / ".complete").exists()


@pytest.mark.parametrize("marker", [".complete", "package.json"])
def test_packaging_on_request_refuses_a_finished_package(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path, marker: str
) -> None:
    out = packaging(monkeypatch, tmp_path, "none", "")
    packaged_before(out, marker)
    made: list[str] = []
    refused: list[HTTPException] = []

    def post(route: Callable[[str], Any]) -> None:
        try:
            route(ITEM)
        except HTTPException as e:
            refused.append(e)

    queued(monkeypatch, clip, lambda *_a, **_k: made.append("ran"), lambda: True, post)
    assert [e.status_code for e in refused] == [409] and not made


def queued(monkeypatch: pytest.MonkeyPatch, path: Path,
           packaged: Callable[..., None], until: Callable[[], bool],
           post: Callable[..., None] = lambda route: route(ITEM), pause: float = 0.01) -> None:
    """Run main() with one title queued for packaging, until `until`."""
    for key in ("KATALOG_API_URL", "OIDC_TOKEN_URL", "OIDC_CLIENT_ID", "OIDC_CLIENT_SECRET"):
        monkeypatch.setenv(key, "http://catalog.test")
    for key in ("CHAPTER_BACKFILL", "CAPTIONS_BACKFILL", "PICTURE_AREA", "PICTURE_BACKFILL"):
        monkeypatch.setenv(key, "false")
    monkeypatch.setattr(media, "LOOK_EVERY_S", pause)
    monkeypatch.setattr(main, "run_event_consumer", lambda **_kwargs: None)
    monkeypatch.setattr(main, "_configure_logging", lambda: None)
    monkeypatch.setattr(main.signal, "signal", lambda *_args: None)
    monkeypatch.setattr(main, "package_item", packaged)
    monkeypatch.setattr(KatalogClient, "get_item", lambda *_a: worker.ClaimedItem(
        id=ITEM, type="movie", title="Clip", year=None, duration_ms=None, path=str(path)))

    def serve(app: Any, **_kwargs: object) -> None:
        routes = {r.path: r.endpoint for r in app.routes if "POST" in r.methods}
        post(routes["/api/package/{item_id}"])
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


def test_a_packaging_is_not_made_again_at_once(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    made: list[float] = []

    def package_item(_id: str, src: str, **_kwargs: object) -> None:
        made.append(time.monotonic())
        if len(made) == 1:
            media.heard(src, READ_ERROR)

    queued(monkeypatch, disk.clip, package_item, lambda: len(made) >= 2, pause=0.3)
    assert made[1] - made[0] >= 0.25


def test_each_packaging_of_a_title_is_tried_as_often(
    monkeypatch: pytest.MonkeyPatch, disk: Disk
) -> None:
    """The count of a title's failed reads ends with its packaging."""
    made: list[int] = []
    routes: list[Callable[[str], Any]] = []

    def package_item(_id: str, src: str, **_kwargs: object) -> None:
        made.append(1)
        if len(made) != 3:  # the first packaging: two failed reads, then well
            media.heard(src, READ_ERROR)

    def post(route: Callable[[str], Any]) -> None:
        routes.append(route)
        route(ITEM)

    def until() -> bool:
        if len(made) == 3 and not routes[0](ITEM).get("alreadyEnqueued"):
            routes.append(routes[0])  # asked again, once the first is through
        return len(made) >= 3 + 1 + media.MOMENTS

    queued(monkeypatch, disk.clip, package_item, until, post)
    assert len(made) == 3 + 1 + media.MOMENTS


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
    assert broker.committed() == [0]


def test_a_length_that_could_not_be_measured_is_not_the_catalogs_for_the_marks(
    monkeypatch: pytest.MonkeyPatch, clip: Path
) -> None:
    loop = Loop(monkeypatch, clip)
    detail = loop.catalog.detail
    loop.catalog.detail = lambda i: {**detail(i), "durationMs": 1_800_000}
    scanned: list[int | None] = []

    def detect(_path: str, duration_ms: int | None) -> list[dict]:
        scanned.append(duration_ms)
        return []

    monkeypatch.setattr(blackframe, "detect", detect)
    failing(monkeypatch, length, "of")  # under no root: not waited for
    broker = loop.broker()
    loop.run(broker)
    assert scanned == []
    for step in ("tidb", "subtitle", "blackframe", "silence"):
        assert loop.catalog.step_writes(step)[-1] == (step, "failed")
    assert broker.committed() == [0]


@pytest.mark.parametrize("fails,runs", [(1, 2), (20, 1 + media.MOMENTS)],
                         ids=["once", "every time"])
def test_a_picture_is_read_again_also_where_no_step_is_open_and_not_for_ever(
    monkeypatch: pytest.MonkeyPatch, disk: Disk, fails: int, runs: int
) -> None:
    loop = Loop(monkeypatch, disk.clip)
    for name in loop.found.found:  # every step has its answer after one pass
        loop.found.found[name] = []
    detail = loop.catalog.detail
    loop.catalog.detail = lambda i: {**detail(i), "hasOwnBackdrop": False}
    made: list[int] = []

    def extract(path: str, *_args: object) -> bytes | None:
        made.append(1)
        if len(made) <= fails:
            media.heard(path, READ_ERROR)
        return b"\xff\xd8picture"

    monkeypatch.setattr(keyframe, "extract", extract)
    broker = loop.broker()
    loop.run(broker)
    assert len(made) == runs and broker.committed() == [0]


def test_no_chapter_found_and_a_file_that_does_not_read_is_the_disks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clip: Path
) -> None:
    folder = tmp_path / "bin"
    folder.mkdir()
    monkeypatch.setenv("PATH", f"{folder}{os.pathsep}{os.environ['PATH']}")
    stand_in(folder, "ffprobe", f"sys.stderr.write({CUT[1]!r}); print('{{}}')")
    failing_reads(monkeypatch, 0)
    read = chapters.read(str(clip))
    assert (read.ok, read.transient) == (False, True)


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
