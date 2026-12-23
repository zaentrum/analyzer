"""The packet scan's run, with a made-up ffmpeg and ffprobe: what makes a scan
no whole one, its bounds, a stop, a disk that fails, a file that changes under
it, and that it ends with everything it started. What it records of real files
is test_scan_reference's."""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from analyzer import libv2_records as rec
from analyzer.pipelines import scan, scan_child

FFMPEG_715 = "ffmpeg version n7.1.5-12-g1fdbca85aa-20260731 Copyright (c) 2000-2025"
A53 = b"\xb5\x00\x31GA94\x03" + b"x" * 64
# a Matroska file's head and its segment: a track, and four bytes no reader looks at
FILM = bytes.fromhex("1a45dfa380185380678d1654ae6b82ae80ec84") + b"film"
NO_TIME = "-9223372036854775808"
PROBE = {
    "format": {"format_name": "matroska,webm", "duration": "200.000000", "start_time": "0.5"},
    "streams": [{"index": 0, "codec_type": "video", "codec_name": "h264",
                 "avg_frame_rate": "25/1", "r_frame_rate": "25/1"}],
}  # fmt: skip
FRAME = {"color_primaries": "bt709", "side_data_list": [{"side_data_type": "a"}] * 2}


def listed(n: int = 5000, size: int = 1, codec: str = "h264") -> str:
    """The listing of n packets of size bytes at 25 a second, from 0.5 s."""
    head = f"#tb 0: 1/100\n#media_type 0: video\n#codec_id 0: {codec}\n"
    return head + "".join(f"0, {i * 4}, {50 + i * 4}, 4, {size}, 0x0000\n" for i in range(n))


class Tools:
    """A made-up ffprobe and ffmpeg 7.1, and the file they read."""

    def __init__(self, folder: Path) -> None:
        self.dir, self.file = folder, folder / "o.mkv"
        self.file.write_bytes(FILM)
        self.probe()
        self.ffmpeg()

    def _tool(self, name: str, body: str) -> None:
        tool = self.dir / name
        tool.write_text(
            f"#!{sys.executable}\nimport json, os, resource, sys, time\na = sys.argv\n"
            f"if a[1:] == ['-version']:\n    print({FFMPEG_715!r}); sys.exit()\n"
            f"open({str(self.dir / 'args')!r}, 'a').write(json.dumps([{name!r}, a[1:], os.nice(0),"
            " resource.getrlimit(resource.RLIMIT_CPU)[0], resource.getrlimit(resource.RLIMIT_AS)"
            f"[0], os.getpid()]) + '\\n')\n{body}\n"
        )
        tool.chmod(0o755)

    def probe(self, of: Any = PROBE, frames: Any = (FRAME,), body: str = "") -> Tools:
        self._tool("ffprobe", f"{body}\nprint(json.dumps({{'frames': {list(frames)!r}}} "
                              f"if '-show_frames' in a else {of!r}))")  # fmt: skip
        return self

    def ffmpeg(self, out: bytes = b"x" * 5000, listing: str | None = None, err: str = "",
               code: int = 0, body: str = "") -> Tools:  # fmt: skip
        listing = listed() if listing is None else listing
        self._tool("ffmpeg", f"os.write(int(a[-1].split(':')[1]), {listing!r}.encode())\n"
                             f"sys.stdout.buffer.write({out!r}); sys.stdout.flush()\n{body}\n"
                             f"sys.stderr.write({err!r}); sys.exit({code})")  # fmt: skip
        return self

    def runs(self, name: str) -> list[list]:
        lines = (self.dir / "args").read_text().splitlines()
        return [x[1:] for x in map(json.loads, lines) if x[0] == name]

    def scan(self, path: Path | None = None, **how: Any) -> scan.PacketScan:
        return scan.scan(str(path or self.file), ffprobe=str(self.dir / "ffprobe"),
                         ffmpeg=str(self.dir / "ffmpeg"), **how)  # fmt: skip


@pytest.fixture
def tools(tmp_path) -> Tools:
    return Tools(tmp_path)


def gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


def ended(pid: int) -> bool:
    """Whether the process is gone within 5 s."""
    until = time.monotonic() + 5
    while time.monotonic() < until and not gone(pid):
        time.sleep(0.05)
    return gone(pid)


CUT = {"form": 4, "codec": "h264", "complete": False, "captions": False}


def test_a_whole_scan_says_what_the_plan_asks_of_one(tools) -> None:
    s = tools.scan()
    with tools.file.open("rb") as f:
        qh1, sha = rec.qh1_of(f), rec.sha256_of(f)
    assert s.record == {
        "form": rec.CAPTION_SCAN["form"], "codec": "h264", "complete": True, "captions": False,
        "packets": 5000, "span": {"start": 0.5, "end": 200.5}, "hdr10plus": False,
        "sizeBytes": len(FILM), "qh1": qh1, "sha256": sha, "endsAt": len(FILM), "chapters": 0,
        "firstFrame": {"primaries": "bt709", "transfer": None, "matrix": None, "sideData": ["a"]},
    }  # fmt: skip
    assert rec.scan_of(s.record) is s.record  # one the deletion check can read
    assert s.of == {"container": "matroska,webm", "stream": 0, "streams": 1}
    assert s.error is None and s.identity[4] == qh1
    # one ffmpeg, one thread, niced, by the plan's bounds, of the open file
    [(args, nice, cpu, space, _pid)] = tools.runs("ffmpeg")
    bounds = rec.CAPTION_SCAN["bounds"]
    assert args[args.index("-threads") + 1] == "1" and nice >= scan_child.NICE
    assert cpu == bounds["cpuS"]
    if sys.platform == "linux":
        assert space == bounds["addressSpaceMiB"] << 20
    assert args[args.index("-i") + 1].startswith("/dev/fd/") and str(tools.file) not in args
    # and its ffprobes by a window's
    assert {x[2] for x in tools.runs("ffprobe")} == {rec.CAPTION_BOUNDS["cpuS"]}


@pytest.mark.parametrize(("how", "why"), [
    ({"err": "[h264 @ 0x0] error while decoding"}, "ffmpeg said: [h264 @ 0x0] error"),
    ({"code": 1}, "ffmpeg exited 1"),
    ({"out": b"x" * 4999}, "its packets are 5000 bytes as they are listed, 4999 were read"),
    ({"listing": listed() + "garbage\n"}, "the listing of its packets can't be read whole"),
    ({"listing": listed(codec="mpeg2video")}, "its packets are mpeg2video, its picture h264"),
    ({"listing": listed(0) + f"0, 0, {NO_TIME}, 4, 1, 0x0\n" * 5000},
     "none of its packets has a presentation time"),
], ids=["said", "exit", "bytes", "garbage", "codec", "times"])  # fmt: skip
def test_anything_wrong_with_the_run_is_no_whole_scan(tools, how, why) -> None:
    s = tools.ffmpeg(**how).scan()
    assert s.record == CUT and s.error.startswith(why)
    assert not s.storage and not s.changed


def test_a_packet_without_a_time_counts_and_tells_no_span(tools) -> None:
    s = tools.ffmpeg(listing=listed(4999) + f"0, 0, {NO_TIME}, 4, 1, 0x0\n").scan()
    assert (s.record["packets"], s.record["span"]) == (5000, {"start": 0.5, "end": 200.46})


def test_no_packet_no_picture_and_no_probe_are_no_scan(tools) -> None:
    s = tools.ffmpeg(b"", "").scan()
    assert (s.record, s.error) == (None, "ffmpeg handed on no packet of its picture")
    film = PROBE["streams"][0]
    for streams, why in (([], "no one video stream of it is the picture"),
                         ([film, {**film, "index": 1}], "no one video stream of it is the picture"),
                         ([{**film, "codec_name": "vc1"}],
                          "the plan knows no caption signature of vc1")):  # fmt: skip
        s = tools.probe({**PROBE, "streams": streams}).scan()
        assert (s.record, s.error) == (None, why)
    s = tools.probe(body="sys.stderr.write('Invalid data'); sys.exit(1)").scan()
    assert (s.record, s.error) == (None, "ffprobe can't read its file: Invalid data")
    s = tools.scan(tools.dir)
    assert (s.record, s.error) == (None, "no file to read: it is no regular file")


def test_a_signature_ends_the_scan_there(tools) -> None:
    t0 = time.monotonic()
    piece = f"sys.stdout.buffer.write(bytes({rec.SIGNATURE_CHUNK}))"
    body = f"{piece}; sys.stdout.flush(); time.sleep(60)"
    s = tools.ffmpeg(A53, err="and what it said then", body=body).scan()
    assert s.record == {**CUT, "captions": True} and s.error is None
    assert time.monotonic() - t0 < 10 and ended(tools.runs("ffmpeg")[-1][-1])


def test_a_signature_over_the_edge_of_two_pieces_is_found(tools) -> None:
    piece = rec.SIGNATURE_CHUNK
    for before in (piece - 1, piece - 5, piece - 8):
        body = f"sys.stdout.buffer.write(b'x' * {before} + {A53!r})"
        s = tools.ffmpeg(b"", "", body=body).scan()
        assert s.record == {**CUT, "captions": True} and s.error is None


def test_hdr10plus_is_said_and_is_no_caption(tools) -> None:
    plus = bytes.fromhex(rec.CAPTION_SCAN["hdr10plus"][0])
    s = tools.ffmpeg(b"x" * 90 + plus + b"x" * (4910 - len(plus))).scan()
    r = s.record
    assert (r["hdr10plus"], r["captions"], r["complete"]) == (True, False, True)


def test_the_first_frame_is_looked_for_further_and_may_be_none(tools) -> None:
    late = "if '-show_frames' in a and '%+#48' in a:\n    print('{}'); sys.exit()"
    assert tools.probe(body=late).scan().record["firstFrame"]["primaries"] == "bt709"
    s = tools.probe(frames=()).scan()
    assert s.record["complete"] and "firstFrame" not in s.record


# ------------------------------------------------- the disk, and the file


def test_an_error_of_the_disk_is_the_disk_s(tools, tmp_path) -> None:
    said = "[in#0 @ 0x0] Error during demuxing: Input/output error"
    s = tools.ffmpeg(err=said, code=1).scan()
    assert s.record == CUT and s.storage and "Input/output error" in s.error
    late = "if '-show_frames' in a:\n    sys.stderr.write('Stale file handle'); sys.exit(1)"
    s = tools.ffmpeg().probe(body=late).scan()
    assert not s.record["complete"] and s.storage and "Stale file handle" in s.error
    # what it says of the open file is said of the original, whose name is no error
    named = tools.file.rename(tmp_path / "Read error.mkv")
    wrong = "sys.stderr.write(a[a.index('-i') + 1] + ': Host is down'); sys.exit(1)"
    s = tools.probe().ffmpeg(body=wrong).scan(named)
    assert s.error == f"ffmpeg said: {named}: Host is down" and not s.storage
    s = tools.scan(tmp_path / "none.mkv")
    assert s.record is None and s.storage and s.error.startswith("no file to read: No such file")


@pytest.mark.parametrize("walk", ["sha256_of", "contents_end", "chapters_in"])
def test_an_error_of_a_read_of_our_own_is_the_disk_s(tools, monkeypatch, walk) -> None:
    """Every look at the file behind ffmpeg's: an error that the reference's
    code passes over ends the scan too."""
    beat = scan_child.Beat()
    monkeypatch.setattr(beat, "line", lambda body: None)
    file = scan_child.File(str(tools.file), beat)
    real, broken = file.f, []

    class Broken:
        def read(self, n: int = -1) -> bytes:
            if broken:
                raise OSError(5, "Input/output error")
            return real.read(n)

        def __getattr__(self, name: str) -> Any:
            return getattr(real, name)

    file.f = Broken()
    monkeypatch.setattr(rec, walk, failing(getattr(rec, walk), broken))
    out: dict[str, Any] = {}
    with pytest.raises(scan_child.Cut, match="Input/output error") as e:
        scan_child.scan(file, str(tools.dir / "ffprobe"), str(tools.dir / "ffmpeg"), out)
    assert e.value.storage and out["scan"] == CUT


def failing(walk: Any, broken: list) -> Any:
    def run(*args: Any, **kw: Any) -> Any:
        broken.append(True)
        try:
            return walk(*args, **kw)
        finally:
            broken.clear()

    return run


@pytest.mark.parametrize("how", [
    "open({0!r}, 'ab').write(b'more')",
    # the same size, and its time set back: the bytes at its end tell
    "st = os.stat({0!r}); f = open({0!r}, 'r+b'); f.seek(-1, 2); f.write(b'M'); f.close(); "
    "os.utime({0!r}, ns=(st.st_atime_ns, st.st_mtime_ns))",
], ids=["longer", "in place"])  # fmt: skip
def test_a_file_that_changes_under_the_scan_gives_no_whole_scan(tools, how) -> None:
    s = tools.ffmpeg(body=how.format(str(tools.file))).scan()
    assert s.record == CUT and s.changed and s.error.startswith("the file changed")


def test_a_file_put_at_the_path_meanwhile_is_never_the_one_read(tools) -> None:
    other = tools.dir / "other.mkv"
    other.write_bytes(b"another film")
    s = tools.ffmpeg(body=f"os.replace({str(other)!r}, {str(tools.file)!r})").scan()
    assert s.record["complete"] and s.record["sizeBytes"] == len(FILM)
    assert tools.file.read_bytes() == b"another film"


# ------------------------------------------- its bounds, and what ends it


def test_a_scan_that_stalls_or_runs_too_long_is_ended_with_what_it_started(
    tools, monkeypatch
) -> None:
    monkeypatch.setattr(scan, "STALL_S", 2.0)
    for body, how, why in (
        ("time.sleep(60)", {}, "the scan read nothing for 2 s"),
        # it gets on, a line a while, and is not done in time
        ("while True: os.write(int(a[-1].split(':')[1]), b'0, 0, 0, 4, 1, 0x0\\n'); time.sleep(.2)",
         {"timeout": 4.0}, "the scan was not done after 4 s"),
    ):
        t0 = time.monotonic()
        s = tools.ffmpeg(body=body).scan(**how)
        assert s.timed_out and s.record is None and s.error == why
        assert s.storage == (how == {})  # one that hangs may wait for its disk
        assert time.monotonic() - t0 < 12
        assert ended(tools.runs("ffmpeg")[-1][-1])  # nothing of it runs on


def test_a_scan_s_time_is_the_plan_s_at_most(tools, monkeypatch) -> None:
    bounds = rec.CAPTION_PLAN["scan"]["bounds"]
    assert (scan.STALL_S, scan.TIMEOUT_S) == (bounds["stallS"], bounds["timeoutS"])
    monkeypatch.setattr(scan, "TIMEOUT_S", 1.5)
    s = tools.ffmpeg(body="time.sleep(60)").scan(timeout=50)
    assert s.timed_out and s.error == "the scan was not done after 1.5 s"


def test_a_stop_ends_a_scan_at_once(tools) -> None:
    stop = threading.Event()
    threading.Timer(1.5, stop.set).start()
    t0 = time.monotonic()
    s = tools.ffmpeg(body="time.sleep(60)").scan(stop=stop.is_set)
    assert s.interrupted and s.record is None and time.monotonic() - t0 < 4
    assert ended(tools.runs("ffmpeg")[-1][-1])


def test_a_scan_whose_process_breaks_says_so(tools, monkeypatch) -> None:
    s = tools.ffmpeg(body="os.kill(os.getppid(), 9)").scan()
    assert s.record is None and s.error.startswith("the scan ended without an answer (exit -9)")
    monkeypatch.setattr(sys, "executable", "/nowhere/python")
    s = tools.scan()
    assert s.record is None and s.error.startswith("the scan could not start")


def test_only_the_pipeline_s_ffmpeg_scans(tools, tmp_path, monkeypatch) -> None:
    assert scan.refusal(str(tools.dir / "ffmpeg")) is None
    other = tmp_path / "other"
    for line, why in ((FFMPEG_715.replace("n7.1.5", "4.4.2"), "is ffmpeg 4.4.2"),
                      (FFMPEG_715.replace("ffmpeg", "ffprobe"), "it does not say it is ffmpeg")):
        other.write_text(f"#!/bin/sh\necho '{line}'\n")
        other.chmod(0o755)
        assert why in scan.refusal(str(other))
    assert "CAPTIONS_FFMPEG names" in scan.refusal("/nowhere/ffmpeg")
    monkeypatch.delenv("CAPTIONS_FFMPEG", raising=False)
    assert scan.ffmpeg_path() == "/opt/ffmpeg-7.1/bin/ffmpeg"
    monkeypatch.setenv("CAPTIONS_FFMPEG", "/x/ffmpeg")
    assert scan.ffmpeg_path() == "/x/ffmpeg"
