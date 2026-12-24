"""The packet scan's run, with a made-up ffmpeg and ffprobe: what makes a scan
no whole one, its bounds, a stop, a disk that fails, a file that changes under
it, and that it ends with everything it started. What it records of real files
is test_scan_reference's."""

from __future__ import annotations

import contextlib
import json
import os
import signal
import subprocess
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

    def probe(self, of: Any = PROBE, frames: Any = (FRAME,), body: str = "",
              packets: int = 5000) -> Tools:  # fmt: skip
        """An ffprobe that answers a probe (of), lists a picture's packets of a
        byte each (rows, "size,place"), and shows the first of them and frames.
        body runs before it answers: LOOK says it looks at the first frame,
        LIST that it lists every packet, FIRST that it reads an MP4's first
        ones, asked how many it is asked for. shown is a row as the listing
        that was asked for writes it: with the times and flags of a packet, or,
        of an MP4, without."""
        self._tool(
            "ffprobe",
            "LOOK, LIST = '-show_frames' in a, 'csv=p=0' in a\n"
            "FIRST = 'packet=pts_time,dts_time,flags:packet_side_data=skip_samples' in a\n"
            "OF_ALL = any(x.startswith('packet=stream_index') for x in a)\n"
            "shown = lambda x: x if 'packet=size,pos' in a or not x[:1].isdigit() else"
            " ('0,' if OF_ALL else '') + f'0.500000,0.500000,{x},K__'\n"
            "cut = LOOK or FIRST\n"
            "asked = int(a[a.index('-read_intervals') + 1].split('#')[1]) if cut else None\n"
            f"rows, frames = [f'1,{{n}}' for n in range({packets})], {list(frames)!r}\n{body}\n"
            "if LOOK:\n"
            "    got = [dict(zip(('size', 'pos'), x.split(','))) for x in rows[:asked]]\n"
            "    print(json.dumps({'packets_and_frames': [{'type': 'packet', **x} for x in got]"
            " + [{'type': 'frame', **x} for x in frames]}))\n"
            "elif FIRST:\n    print(json.dumps({'packets': [{'pts_time': '0.5',"
            " 'dts_time': '0.5', 'flags': 'K__'}]}))\n"
            f"else:\n    print('\\n'.join(map(shown, rows)) if LIST else json.dumps({of!r}))",
        )
        return self

    def ffmpeg(self, out: bytes = b"x" * 5000, listing: str | None = None, err: str = "",
               code: int = 0, body: str = "") -> Tools:  # fmt: skip
        listing = listed() if listing is None else listing
        self._tool("ffmpeg", f"os.write(int(a[-1].split(':')[1]), {listing!r}.encode())\n"
                             f"sys.stdout.buffer.write({out!r}); sys.stdout.flush()\n{body}\n"
                             f"sys.stderr.write({err!r}); sys.exit({code})")  # fmt: skip
        return self

    def said(self) -> str:
        args = self.dir / "args"
        return args.read_text() if args.exists() else ""

    def runs(self, name: str) -> list[list]:
        lines = self.said().splitlines()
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


CUT = {"form": 5, "codec": "h264", "complete": False, "captions": False}


def test_a_whole_scan_says_what_the_plan_asks_of_one(tools) -> None:
    s = tools.scan()
    with tools.file.open("rb") as f:
        qh1, sha = rec.qh1_of(f), rec.sha256_of(f)
    assert s.record == {
        "form": rec.CAPTION_SCAN["form"], "codec": "h264", "complete": True, "captions": False,
        "packets": 5000, "span": {"start": 0.5, "end": 200.5}, "hdr10plus": False,
        "sizeBytes": len(FILM), "qh1": qh1, "sha256": sha, "endsAt": len(FILM), "chapters": 0,
        "firstFrame": {"primaries": "bt709", "transfer": None, "matrix": None, "sideData": ["a"]},
        "subtitles": [], "starts": [{"index": 0, "at": 0.5, "priming": 0.0}],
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
    # read as the container the probe found, and every packet of it handed on,
    # those before the first keyframe and those of a time below nothing too
    assert args[args.index("-i") - 3 : args.index("-i")] == ["-f", "matroska", "-copyts"]
    assert args.count("-copyinkf") == 2
    assert [args[n + 1] for n, x in enumerate(args) if x == "-copypriorss"] == ["1", "1"]
    # and its ffprobes by a window's, but the one that lists every packet
    probed, looked, again = tools.runs("ffprobe")
    assert probed[2] == looked[2] == rec.CAPTION_BOUNDS["cpuS"] and again[2] == cpu
    assert again[0][:-1] == ["-v", "error", "-threads", "1", "-f", "matroska", "-select_streams",
                             "0", "-show_entries", "packet=pts_time,dts_time,size,pos,flags",
                             "-of", "csv=p=0"]  # fmt: skip
    assert again[0][-1].startswith("/dev/fd/") and again[1] >= scan_child.NICE


def test_no_reader_leaves_out_what_an_edit_list_hides(tools) -> None:
    film = {**PROBE, "format": {**PROBE["format"], "format_name": rec.CHAPTER_CONTAINER}}
    tools.probe(film).scan()
    again = tools.runs("ffprobe")[-1][0]
    for args in (tools.runs("ffmpeg")[0][0], again):
        assert args[args.index("-ignore_editlist") :][:4] == ["-ignore_editlist", "1", "-f", "mov"]
    assert "packet=size,pos" in again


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
    answered = f"print(json.dumps({PROBE!r})); sys.exit(1)"  # and failed all the same
    for body, why in (("sys.stderr.write('Invalid data'); sys.exit(1)", "Invalid data"),
                      (answered, "it gave no answer")):  # fmt: skip
        s = tools.probe(body=body).scan()
        assert (s.record, s.error) == (None, f"ffprobe can't read its file: {why}")
    pipe = tools.dir / "pipe.mkv"  # opened, it would wait for a writer for ever
    os.mkfifo(pipe)
    for path in (tools.dir, pipe):
        s = tools.scan(path, timeout=20)
        assert (s.record, s.error) == (None, "no file to read: it is no regular file")


def test_a_listing_that_does_not_end_is_none(tools, monkeypatch) -> None:
    """Every line of it that came can be read, and more may come."""
    monkeypatch.setattr(scan_child, "LISTED_S", 0.5)
    tools.ffmpeg(body="import subprocess\nsubprocess.Popen(['/bin/sleep', '8'], pass_fds=("
                      "int(a[-1].split(':')[1]),), stdout=subprocess.DEVNULL, "
                      "stderr=subprocess.DEVNULL)")  # fmt: skip
    with pytest.raises(scan_child.Cut, match="the listing of its packets can't be read whole"):
        here(tools, monkeypatch)


def here(tools: Tools, monkeypatch) -> dict[str, Any]:
    """The scan in this process, its answer."""
    beat, out = scan_child.Beat(), {}
    monkeypatch.setattr(beat, "line", lambda body: None)
    file = scan_child.File(str(tools.file), beat)
    scan_child.scan(file, str(tools.dir / "ffprobe"), str(tools.dir / "ffmpeg"), out)
    return out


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
    assert tools.probe(body="if asked == 48: frames = []").scan().record["firstFrame"] == {
        "primaries": "bt709", "transfer": None, "matrix": None, "sideData": ["a"]}  # fmt: skip
    s = tools.probe(frames=()).scan()
    assert s.record["complete"] and "firstFrame" not in s.record
    looks = [x[0] for x in tools.runs("ffprobe") if "-show_frames" in x[0]]
    assert [x[x.index("-read_intervals") + 1] for x in looks] == ["%+#48", "%+#480"] * 2


@pytest.mark.parametrize(("body", "why", "storage"), [
    # it fails, and says why, of the disk or not; it answers, and fails all
    # the same; it is killed
    ("sys.stderr.write('Input/output error'); sys.exit(1)", "Input/output error", True),
    ("sys.stderr.write('Invalid data found'); sys.exit(1)", "Invalid data found", False),
    ("import atexit; atexit.register(lambda: (sys.stdout.flush(), os._exit(1)))",
     "ffprobe gave no answer", False),
    ("os.kill(os.getpid(), 9)", "ffprobe gave no answer", False),
], ids=["disk", "said", "exit", "killed"])  # fmt: skip
def test_a_first_frame_that_can_t_be_read_is_no_whole_scan(tools, body, why, storage) -> None:
    s = tools.probe(body=f"if LOOK:\n    {body}").scan()
    assert s.record == CUT and s.storage is storage
    assert s.error == f"its first frame could not be read: {why}"


@pytest.mark.parametrize("answer", ["", "[]", "{", '{"packets_and_frames": 1}',
                                    '{"packets_and_frames": [{"type": "packet"}]}'])  # fmt: skip
def test_an_answer_of_the_first_frame_that_can_t_be_read_is_no_whole_scan(tools, answer) -> None:
    s = tools.probe(body=f"if LOOK:\n    print({answer!r}); sys.exit()").scan()
    assert s.record == CUT and s.error == "ffprobe's answer of its first frame can't be read"


ELSE = "the read of its first frame got packets the file does not list"
COPIED = "ffmpeg read 5000 packets of 5000 bytes, ffprobe"


@pytest.mark.parametrize(("body", "why"), [
    ("rows = rows[:47]", "the read of its first frame got 47 packets, not 48"),
    ("rows, frames = [], []", "the read of its first frame got 0 packets, not 48"),
    # the first of two looks, the second whole; the second of them, the first whole
    ("rows = rows[:47] if asked == 48 else rows; frames = frames if asked == 480 else []",
     "the read of its first frame got 47 packets, not 48"),
    ("rows, frames = rows[:479], []", "the read of its first frame got 479 packets, not 480"),
    ("rows[7] = '2,7'", ELSE),
    ("rows[7] = '1,9000'", ELSE),
    ("rows[7] = '1,N/A'", ELSE),
], ids=["short", "nothing", "first look", "second look", "size", "place", "no place"])  # fmt: skip
def test_a_look_at_the_first_frame_that_ended_early_is_no_whole_scan(tools, body, why) -> None:
    """ffprobe exits 0 of it, whatever it says or shows."""
    s = tools.probe(body=f"if LOOK:\n    {body}").scan()
    assert s.record == CUT and s.error == why and not s.storage
    said = f"if LOOK:\n    {body}; sys.stderr.write('x: Input/output error')"
    s = tools.probe(body=said).scan()
    assert s.record == CUT and s.error == f"{why}: x: Input/output error" and s.storage


def test_a_film_of_fewer_packets_than_are_asked_for_is_whole(tools) -> None:
    tools.ffmpeg(b"x" * 20, listed(20))
    for frames in ((FRAME,), ()):
        s = tools.probe(frames=frames, packets=20).scan()
        assert s.record["complete"] and s.record["packets"] == 20
    s = tools.probe(packets=20, body="if LOOK: rows.pop()").scan()
    assert s.record == CUT and s.error == "the read of its first frame got 19 packets, not 20"


@pytest.mark.parametrize(("body", "why", "storage"), [
    ("rows.pop()", f"{COPIED} 4999 of 4999", False),
    ("rows.append('1,5000')", f"{COPIED} 5001 of 5001", False),
    # as many of them; as many bytes
    ("rows[-1] = '2,4999'", f"{COPIED} 5000 of 5001", False),
    ("rows[-2:] = ['2,4998']", f"{COPIED} 4999 of 5000", False),
    ("rows.pop(); sys.stderr.write('x: Input/output error')",
     f"{COPIED} 4999 of 4999: x: Input/output error", True),
    ("rows.append('garbage')", "ffprobe can't list its packets: it exited 0", False),
    ("sys.stderr.write('Input/output error'); sys.exit(1)",
     "ffprobe can't list its packets: Input/output error", True),
    ("print('\\n'.join(rows), flush=True); os._exit(3)",
     "ffprobe can't list its packets: it exited 3", False),
], ids=["fewer", "more", "bytes", "count", "disk", "garbage", "said", "exit"])  # fmt: skip
def test_two_readers_have_to_see_the_same_packets(tools, body, why, storage) -> None:
    s = tools.probe(body=f"if LIST:\n    {body}").scan()
    assert s.record == CUT and (s.error, s.storage) == (why, storage)


def test_what_ffprobe_says_of_a_file_it_read_whole_counts_for_nothing(tools) -> None:
    """It has words for files that are well: a picture cut in an open group."""
    said = "if LOOK or LIST: sys.stderr.write('mmco: unref short failure')"
    s = tools.probe(body=said).scan()
    assert s.record["complete"] and s.error is None
    # nor is a place it doesn't know, or an empty line, one that can't be read
    s = tools.probe(body="rows[3] = '1,N/A'\nif LOOK: rows[3] = '1,None'\nelse: rows.append('')")
    assert s.scan().record["complete"]


def test_the_second_reader_is_bounded_as_the_scan_is(tools, monkeypatch) -> None:
    """It may take longer than a window's read, and gets on by each line."""
    monkeypatch.setattr(scan, "STALL_S", 2.0)
    slow = ("if LIST:\n    for x in rows[:8]: print(shown(x), flush=True); time.sleep(.5)\n"
            "    rows = rows[8:]")  # fmt: skip
    assert tools.probe(body=slow).scan().record["complete"]
    s = tools.probe(body="if LIST: time.sleep(60)").scan()
    assert (s.record, s.error) == (None, "the scan read nothing for 2 s") and s.storage
    assert ended(tools.runs("ffprobe")[-1][-1])


SOUND = {"index": 1, "codec_type": "audio", "codec_name": "aac", "sample_rate": "48000",
         "initial_padding": 1024, "time_base": "1/48000"}  # fmt: skip
LINES = {"index": 2, "codec_type": "subtitle", "codec_name": "subrip"}
PAGES = {"index": 3, "codec_type": "subtitle", "codec_name": "dvb_teletext"}
# what the second reader lists beside the picture: a sound's packets, lines of
# a subtitle and pages of teletext (stream, pts, dts, size, place, flags)
BESIDE = ("if LIST:\n    for x in ('1,0.400000,0.400000,9,1,K__', '1,0.421000,0.421000,9,2,K__',"
          " '2,1.000000,1.000000,7,3,K__', '2,2.000000,2.000000,7,4,K__', '3,N/A,N/A,7,5,K__'):"
          " print(x)")  # fmt: skip


def test_a_whole_scan_says_what_the_subtitles_hold_and_when_its_streams_start(tools) -> None:
    film = {**PROBE, "streams": [*PROBE["streams"], SOUND, LINES, PAGES]}
    s = tools.probe(film, body=BESIDE).scan()
    assert s.error is None and s.record["complete"] and s.record["packets"] == 5000
    assert s.record["starts"] == [{"index": 0, "at": 0.5, "priming": 0.0},
                                  {"index": 1, "at": 0.4, "priming": 0.021}]  # fmt: skip
    assert s.record["subtitles"] == [{"index": 2, "events": 2}, {"index": 3, "events": None}]
    again = tools.runs("ffprobe")[-1][0]
    assert "-select_streams" not in again  # every stream, in the one listing
    assert len(tools.runs("ffprobe")) == 3  # the probe, the first frame, the listing


def test_the_second_reader_is_the_one_named_never_the_path_s(tools, tmp_path, monkeypatch) -> None:
    """The reference asks for "ffprobe": the one on the PATH is not the
    pipeline's."""
    other = tmp_path / "path"
    other.mkdir()
    (other / "ffprobe").write_text(f"#!/bin/sh\ntouch {tmp_path}/ran\nexit 1\n")
    (other / "ffprobe").chmod(0o755)
    monkeypatch.setenv("PATH", f"{other}{os.pathsep}{os.environ['PATH']}")
    film = {**PROBE, "format": {**PROBE["format"], "format_name": rec.CHAPTER_CONTAINER}}
    for of in (PROBE, film):
        assert tools.probe(of).scan().record["complete"]
    assert not (tmp_path / "ran").exists()


def test_the_reference_has_its_own_tools_again_after_a_scan(tools, monkeypatch) -> None:
    assert here(tools, monkeypatch)["scan"]["complete"]
    assert rec.subprocess is subprocess
    tools.probe(body="if LIST: sys.exit(1)")
    with pytest.raises(scan_child.Cut):
        here(tools, monkeypatch)
    assert rec.subprocess is subprocess


MP4 = {**PROBE, "format": {**PROBE["format"], "format_name": rec.CHAPTER_CONTAINER},
       "streams": [*PROBE["streams"], SOUND]}  # fmt: skip
FIRSTS = "the first packets of its picture and its sounds could not be read"


@pytest.mark.parametrize(("body", "why", "storage"), [
    ("sys.stderr.write('Input/output error'); sys.exit(1)", f"{FIRSTS}: Input/output error", True),
    ("sys.stderr.write('Invalid data found'); sys.exit(1)", f"{FIRSTS}: Invalid data found", False),
    ("print('{'); sys.exit()", f"{FIRSTS}: ffprobe gave no answer", False),
], ids=["disk", "said", "no answer"])  # fmt: skip
@pytest.mark.parametrize("read", ["%+#1", "%+#48"], ids=["a sound", "the picture"])
def test_a_failed_read_of_an_mp4_s_first_packets_is_no_whole_scan(
    tools, read, body, why, storage
) -> None:
    s = tools.probe(MP4, body=f"if FIRST and {read!r} in a:\n    {body}").scan()
    assert s.record == CUT and (s.error, s.storage) == (why, storage)


@pytest.mark.parametrize("read", ["%+#1", "%+#48"], ids=["a sound", "the picture"])
def test_a_first_read_of_an_mp4_that_ends_well_and_says_a_read_failed_is_the_disk_s(
    tools, read
) -> None:
    said = "sys.stderr.write('[mov,mp4,m4a @ 0x1] Read error at pos. 9 (0x9)')"
    s = tools.probe(MP4, body=f"if FIRST and {read!r} in a:\n    {said}").scan()
    assert s.record == CUT and s.storage and "Read error" in s.error


def test_a_first_read_of_an_mp4_that_gives_no_answer_in_its_time_is_no_whole_scan(
    tools, monkeypatch
) -> None:
    monkeypatch.setattr(rec, "CAPTION_TIMEOUT", 2)
    said = "sys.stderr.write('x: Input/output error'); sys.stderr.flush(); time.sleep(30)"
    tools.probe(MP4, body=f"if FIRST:\n    {said}")
    with pytest.raises(scan_child.Cut, match=f"{FIRSTS}: x: Input/output error") as e:
        here(tools, monkeypatch)
    assert e.value.storage


def test_a_listing_the_reference_gives_up_on_is_the_disk_s(tools, monkeypatch) -> None:
    """The reference's own watch of the listing (its plan's stallS), in the
    scan's process as the parent's is."""
    monkeypatch.setitem(rec.CAPTION_SCAN["bounds"], "stallS", 1)
    tools.probe(body="if LIST: time.sleep(30)")
    with pytest.raises(scan_child.Cut, match="ffprobe was not done listing its packets") as e:
        here(tools, monkeypatch)
    assert e.value.storage


# ------------------------------------------------- the disk, and the file


def test_an_error_of_the_disk_is_the_disk_s(tools, tmp_path) -> None:
    said = "[in#0 @ 0x0] Error during demuxing: Input/output error"
    s = tools.ffmpeg(err=said, code=1).scan()
    assert s.record == CUT and s.storage and "Input/output error" in s.error
    late = "if LOOK:\n    sys.stderr.write('Stale file handle'); sys.exit(1)"
    s = tools.ffmpeg().probe(body=late).scan()
    assert not s.record["complete"] and s.storage and "Stale file handle" in s.error
    # what it says of the open file is said of the original, whose name is no error
    named = tools.file.rename(tmp_path / "Read error.mkv")
    wrong = "sys.stderr.write(a[a.index('-i') + 1] + ': something odd'); sys.exit(1)"
    s = tools.probe().ffmpeg(body=wrong).scan(named)
    assert s.error == f"ffmpeg said: {named}: something odd" and not s.storage
    s = tools.scan(tmp_path / "none.mkv")
    assert s.record is None and s.storage and s.error.startswith("no file to read: No such file")


@pytest.mark.parametrize("when", [
    "not LOOK and not LIST", "LOOK", "LIST",
], ids=["its probe", "its first frame", "its listing"])
def test_a_probe_that_ends_well_and_says_a_read_failed_is_the_disk_s(tools, when) -> None:
    said = "sys.stderr.write('[matroska,webm @ 0x1] Read error at pos. 9 (0x9)')"
    s = tools.probe(body=f"if {when}:\n    {said}").scan()
    assert not (s.record or {}).get("complete") and s.storage and "Read error" in s.error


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


def test_a_file_that_is_not_hashed_to_its_size_is_no_whole_scan(tools, monkeypatch) -> None:
    """A disk that says a file ends where it doesn't, without an error."""
    beat = scan_child.Beat()
    monkeypatch.setattr(beat, "line", lambda body: None)
    file = scan_child.File(str(tools.file), beat)
    short, real = open(tools.file, "rb", buffering=0), rec.sha256_of

    def ends_early(f: Any, *more: Any) -> str | None:
        whole, file.f = file.f, Ends()
        try:
            return real(f, *more)
        finally:
            whole.seek(file.f.tell())
            file.f = whole

    class Ends:
        def read(self, n: int = -1) -> bytes:
            return short.read(min(n, len(FILM) - 1 - short.tell()))

        def __getattr__(self, name: str) -> Any:
            return getattr(short, name)

    monkeypatch.setattr(rec, "sha256_of", ends_early)
    out: dict[str, Any] = {}
    with short, pytest.raises(scan_child.Cut) as e:
        scan_child.scan(file, str(tools.dir / "ffprobe"), str(tools.dir / "ffmpeg"), out)
    size = len(FILM)
    assert str(e.value) == f"{size - 1} of its {size} bytes could be read"
    assert e.value.storage and out["scan"] == CUT


def element(kind: str, body: bytes) -> bytes:
    """A Matroska element, its size in eight bytes."""
    return bytes.fromhex(kind) + (len(body) | 1 << 56).to_bytes(8, "big") + body


def film_with(more: bytes) -> bytes:
    """FILM with more behind what its segment holds."""
    return FILM[:9] + (len(FILM) - 10 + len(more) | 1 << 56).to_bytes(8, "big") + FILM[10:] + more


# what no packet and no probe shows: 200 KiB in a tag, chapters behind the clusters
TAG = element("1254c367", element("7373", element("63c0", b"") + element(
    "67c8", element("45a3", b"X") + element("4485", b"x" * (200 << 10)))))  # fmt: skip
MARKS = element("1043a770", element("45b9", b"".join(
    element("b6", element("73c4", bytes([n])) + element("91", (n * 10**9).to_bytes(8, "big")))
    for n in range(1, 5))))  # fmt: skip


@pytest.mark.parametrize(("walk", "more", "tells"), [
    ("contents_end", TAG, (False, 0)), ("chapters_in", MARKS, (True, 4)),
], ids=["a tag", "chapters"])  # fmt: skip
def test_a_walk_a_read_of_which_ends_early_is_no_whole_scan(
    tools, monkeypatch, walk, more, tells
) -> None:
    """A disk that says the file ends where it doesn't, in one read of the walk
    through it: what the file hides would be seen by nobody."""
    tools.file.write_bytes(film_with(more))
    size, real = tools.file.stat().st_size, getattr(rec, walk)
    count, short = [0], [0]  # which read of the walk it is, and which one gives nothing

    def walked(f: Any, *args: Any) -> Any:
        file = f.f if isinstance(f, rec.WholeReads) else f
        whole, file.f = file.f, Ends(file.f)
        try:
            return real(f, *args)
        finally:
            file.f = whole

    class Ends:
        def __init__(self, f: Any) -> None:
            self.whole = f
            count[0] = 0

        def read(self, n: int = -1) -> bytes:
            count[0] += 1
            return b"" if count[0] == short[0] else self.whole.read(n)

        def __getattr__(self, name: str) -> Any:
            return getattr(self.whole, name)

    monkeypatch.setattr(rec, walk, walked)
    r = here(tools, monkeypatch)["scan"]
    assert r["complete"] and (r.get("endsAt") == size, r["chapters"]) == tells
    reads = count[0]
    assert reads > 3
    for n in range(1, reads + 1):
        short[0] = n
        with pytest.raises(scan_child.Cut, match="its file could not be read: 0 bytes of") as e:
            here(tools, monkeypatch)
        assert e.value.storage


TS = "mpegts"


def unit(size: int, pid: int = 0x100) -> bytes:
    """The transport packets of a unit of size bytes: a head of 9, then them."""
    body, out = b"\0\0\1\xe0\0\0\x80\0\0" + b"x" * size, b""
    for n in range(0, len(body), 184):
        part = body[n : n + 184]
        room = 184 - len(part)
        fill = (bytes([max(room - 1, 0)]) + b"\0" + b"\xff" * room)[:room]
        out += bytes([0x47, (n == 0) << 6 | pid >> 8, pid & 255, 0x30 if room else 0x10])
        out += fill + part
    return out


@pytest.mark.parametrize(("rows", "last"), [
    (["5,0", "7,188"], (188, 7)),
    # those listed late, and those without a place, are behind it too
    (["5,0", "7,188", "3,N/A", "4,100"], (188, 14)),
    (["5,N/A", "4,N/A"], (None, 9)),
], ids=["in order", "late", "no place"])  # fmt: skip
def test_the_second_reader_says_where_the_last_packet_lies(tools, monkeypatch, rows, last) -> None:
    beat, listing = scan_child.Beat(), scan_child.Listing()
    monkeypatch.setattr(beat, "line", lambda body: None)
    listing.packets, listing.bytes = len(rows), sum(int(x.split(",")[0]) for x in rows)
    tools.probe(body=f"rows = {rows!r}")
    file, ffprobe = scan_child.File(str(tools.file), beat), str(tools.dir / "ffprobe")
    told = scan_child.packets_again(file, TS, PROBE, PROBE["streams"][0], ffprobe, listing, [])
    assert told == (last, [], [{"index": 0, "at": 0.5, "priming": 0.0}])


def test_a_transport_stream_is_told_to_its_last_packet(tools) -> None:
    """One bad place of the disk ends both readers there, and they agree: the
    bytes read for the hash say whether the picture goes on behind it."""
    streams = [{**PROBE["streams"][0], "id": "0x100"}]
    film = {"format": {**PROBE["format"], "format_name": TS}, "streams": streams}
    tools.file.write_bytes(unit(1000) * 20)
    each = len(unit(1000))

    def told(n: int, rows: list[str], of: Any = film) -> scan.PacketScan:
        """Of n packets of 1000 bytes that both readers see, listed as rows."""
        tools.ffmpeg(b"x" * 1000 * n, listed(n, 1000))
        looked = "if LOOK: rows = [x.replace('N/A', 'None') for x in rows]"  # its JSON has none
        return tools.probe(of, body=f"rows = {rows!r}\n{looked}").scan()

    def rows(n: int) -> list[str]:
        return [f"1000,{i * each}" for i in range(n)]

    s = told(20, rows(20))
    assert s.record["complete"] and s.record["packets"] == 20 and s.error is None
    # the last place in the file, wherever it is listed, and what is listed from there on
    late = [*rows(20)[:17], rows(20)[19], *rows(20)[17:19]]
    unplaced = [*rows(19), "1000,N/A"]
    ends = "the packets of its picture aren't told to the end of its transport stream"
    for n, listing, of in (
        (19, rows(19), film),  # both ended a picture early
        (20, late, film),  # the packets listed behind it are more than there are
        (20, ["1000,N/A"] * 20, film),
        (20, rows(20), {**film, "streams": PROBE["streams"]}),  # a picture without a number
    ):
        s = told(n, listing, of)
        assert (s.record, s.error, s.storage) == (CUT, ends, False)
    assert told(20, unplaced).record["complete"]  # one packet of two units, as two fields are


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
    # its ends too are as they were: only the time of its last change tells
    "st = os.stat({0!r}); f = open({0!r}, 'r+b'); f.seek(500_000); f.write(b'M'); f.close(); "
    "os.utime({0!r}, ns=(st.st_atime_ns, st.st_mtime_ns))",
    # another put at its path: the one read is no longer the original
    "open({0!r} + '.new', 'wb').write(b'another film'); os.replace({0!r} + '.new', {0!r})",
], ids=["longer", "in place", "in its middle", "replaced"])  # fmt: skip
def test_a_file_that_changes_under_the_scan_gives_no_whole_scan(tools, how) -> None:
    tools.file.write_bytes(FILM + bytes(1_000_000))
    s = tools.ffmpeg(body=how.format(str(tools.file))).scan()
    assert s.record == CUT and s.changed and s.error.startswith("the file changed")


OVER = ("st = os.stat({0!r}); f = open({0!r}, 'r+b'); f.seek(500_000); f.write(b'M'); f.close(); "
        "os.utime({0!r}, ns=(st.st_atime_ns, st.st_mtime_ns))")  # fmt: skip


@pytest.mark.parametrize("read", ["look", "list", "hash", "walk"])
def test_a_file_written_over_in_any_read_of_it_gives_no_whole_scan(
    tools, monkeypatch, read
) -> None:
    """Its size, its two ends and its time are as they were: only the time of
    its last change tells, behind each read of it and not the first alone."""
    tools.file.write_bytes(FILM + bytes(1_000_000))
    over = OVER.format(str(tools.file))
    if read in ("look", "list"):
        tools.probe(body=f"if {read.upper()}:\n    {over}")
    else:
        walk = {"hash": "sha256_of", "walk": "contents_end"}[read]
        real = getattr(rec, walk)

        def then_over(*args: Any) -> Any:
            told = real(*args)
            exec(over, {"os": os})
            return told

        monkeypatch.setattr(rec, walk, then_over)
    with pytest.raises(scan_child.Cut, match="the file changed while it was scanned") as e:
        here(tools, monkeypatch)
    assert e.value.changed


def test_a_file_that_changed_is_told_so_whatever_that_did_to_the_scan(tools) -> None:
    tools.file.write_bytes(FILM + bytes(1_000_000))
    for body in ("rows.pop()", "sys.stderr.write('Invalid data found'); sys.exit(1)"):
        tools.probe(body=f"if LIST:\n    {OVER.format(str(tools.file))}; {body}")
        s = tools.scan()
        assert s.record == CUT and s.changed and s.error.startswith("the file changed")


def test_a_file_put_at_the_path_meanwhile_is_never_the_one_read(tools) -> None:
    """The folder of the one read is another's by then, and it is as it was."""
    folder = tools.dir / "films"
    folder.mkdir()
    film = tools.file.rename(folder / tools.file.name)
    tools.ffmpeg(body=f"os.rename({str(folder)!r}, {str(tools.dir / 'aside')!r})\n"
                      f"os.mkdir({str(folder)!r})\n"
                      f"open({str(film)!r}, 'wb').write(b'another film')")  # fmt: skip
    s = tools.scan(film)
    assert s.record["complete"] and s.record["sizeBytes"] == len(FILM)
    assert film.read_bytes() == b"another film"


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
    s = tools.ffmpeg(body="os.kill(os.getppid(), 9); time.sleep(60)").scan()
    assert s.record is None and s.error.startswith("the scan ended without an answer (exit -9)")
    assert ended(tools.runs("ffmpeg")[-1][-1])  # and leaves nothing it had started
    # one that answered, and ended badly all the same
    python = tools.dir / "python"
    python.write_text(f'#!/bin/sh\n{sys.executable} "$@"\nexit 3\n')
    python.chmod(0o755)
    tools.ffmpeg()
    monkeypatch.setattr(sys, "executable", str(python))
    s = tools.scan()
    assert (s.record, s.of, s.identity) == (None, None, None)
    assert s.error == "the scan ended without an answer (exit 3): it said nothing"
    monkeypatch.setattr(sys, "executable", "/nowhere/python")
    s = tools.scan()
    assert s.record is None and s.error.startswith("the scan could not start")


def test_a_scan_ends_itself_where_its_worker_is_gone(tools) -> None:
    tools.ffmpeg(body="while True:\n    os.write(int(a[-1].split(':')[1]), "
                      "b'0, 0, 0, 4, 1, 0x0\\n'); time.sleep(.1)")  # fmt: skip
    p = subprocess.Popen(
        [sys.executable, "-m", "analyzer.pipelines.scan_child", str(tools.file),
         str(tools.dir / "ffprobe"), str(tools.dir / "ffmpeg")],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        env={**os.environ, "PYTHONPATH": scan._SRC}, start_new_session=True,
    )  # fmt: skip
    try:
        until = time.monotonic() + 20
        while time.monotonic() < until and '["ffmpeg"' not in tools.said():
            time.sleep(0.05)
        [run] = tools.runs("ffmpeg")
        p.stdout.close()  # nobody listens any more
        assert p.wait(timeout=10) == -signal.SIGKILL and ended(run[-1])
    finally:
        with contextlib.suppress(OSError):
            os.killpg(p.pid, signal.SIGKILL)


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
