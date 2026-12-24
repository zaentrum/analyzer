"""The packet scan held to the library schemas' reference: the reference's own
caption_scan and the analyzer's scan, over the same small files (scan_clips),
record the same. And the plan's end of it: a read the backfill reports of a
film without captions is one the reference's deletion check takes as "none",
and none of another file is.

They run with CAPTIONS_FFPROBE and CAPTIONS_FFMPEG naming the pipeline's 7.1
tools, and an ffmpeg with libx264, libx265 and libsvtav1 to make the files
(CAPTIONS_TEST_FFMPEG, else that ffmpeg); skipped otherwise. The reference
runs what the PATH names, so it names these there."""

from __future__ import annotations

import hashlib
import os
import subprocess
import sys
from pathlib import Path

import pytest
import scan_clips

from analyzer import libv2_records as rec
from analyzer.katalog import _captions_read
from analyzer.pipelines import captions, scan

FFPROBE = os.environ.get("CAPTIONS_FFPROBE") or ""
FFMPEG = os.environ.get("CAPTIONS_FFMPEG") or ""
MAKER = os.environ.get("CAPTIONS_TEST_FFMPEG") or FFMPEG
REFERENCE_SHA256 = "249ab1530fd80f3c71c7e517a1811618d4650dd6c9584adb2d7d1a35efa98199"
HERE = Path(__file__).parent


def _usable() -> str | None:
    if not FFPROBE or not FFMPEG:
        return "CAPTIONS_FFPROBE and CAPTIONS_FFMPEG name no ffprobe and ffmpeg 7.1"
    why = captions.probe(FFPROBE).refusal() or scan.refusal(FFMPEG)
    if why:
        return why
    made = subprocess.run([MAKER, "-hide_banner", "-encoders"], capture_output=True, text=True,
                          check=False).stdout  # fmt: skip
    lacks = [x for x in ("libx264", "libx265", "libsvtav1") if x not in made]
    return f"{MAKER} has no {', '.join(lacks)}" if lacks else None


real = pytest.mark.skipif(_usable() is not None, reason=str(_usable()))


def test_the_reference_is_the_schemas_file_byte_for_byte() -> None:
    assert hashlib.sha256(Path(rec.__file__).read_bytes()).hexdigest() == REFERENCE_SHA256
    plan = (HERE / "caption-windows.json").read_bytes()
    assert rec.CAPTION_PLAN_JSON.encode().strip() == plan.strip()  # and reads the vendored plan


@pytest.fixture(scope="module")
def clips(tmp_path_factory) -> dict[str, Path]:
    return scan_clips.make(tmp_path_factory.mktemp("scan"), MAKER)


@pytest.fixture
def on_path(tmp_path, monkeypatch) -> None:
    """The reference's ffprobe and ffmpeg: the pipeline's 7.1."""
    for name, path in (("ffprobe", FFPROBE), ("ffmpeg", FFMPEG)):
        (tmp_path / name).symlink_to(path)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")


def ours(path: Path, ffprobe: str = FFPROBE, ffmpeg: str = FFMPEG) -> scan.PacketScan:
    return scan.scan(str(path), ffprobe=ffprobe, ffmpeg=ffmpeg)


def theirs(path: Path) -> dict | None:
    return next(iter(rec.caption_scan(str(path), rec.ffprobe(str(path))).values()), None)


@real
def test_every_file_is_recorded_as_the_reference_records_it(clips, on_path) -> None:
    differ, said = {}, {}
    for name, path in clips.items():
        want = theirs(path)
        got = ours(path)
        if got.record != want:
            differ[name] = (got.record, want, got.error)
        # and it says why wherever it is no whole scan
        whole = got.record is not None and (got.record["complete"] or got.record["captions"])
        assert (got.error is None) == whole, (name, got)
        said[name] = "none" if whole and not got.record["captions"] else "captions" if whole else ""
    assert differ == {}
    # the files are what their names say: nothing above holds if all of them failed
    shown = {n for n, x in said.items() if x == "captions"}
    assert shown == {
        *(f"h264-{x}.mkv" for x in scan_clips.SEI),
        *(f"mpeg2-{x}.mpg" for x in scan_clips.USER_DATA),
        "mpeg1-dvd.mpg", "hevc-prefix.mkv", "hevc-suffix.mkv", "av1-a53.mkv",
        "h264-before-a-key.mkv", "h264-last.ts", "h264-last.m2ts",
    }  # fmt: skip
    whole = {n for n, x in said.items() if x == "none"}
    assert whole >= {
        "h264.mkv", "h264.mp4", "h264.mov", "h264.ts", "h264.m2ts", "h264.avi", "hevc.mkv",
        "hevc.mp4", "hevc.ts", "film.ts", "reordered.ts",
        "mpeg2.mkv", "mpeg2.ts", "mpeg2.mpg", "mpeg1.mpg", "mpeg1.mkv",
        "av1.mkv", "av1.mp4", "film.mkv", "film.mp4", "font.mkv", "edited.mp4", "pq.mkv",
        *(f"no-h264-{x}.mkv" for x in scan_clips.NO_SEI),
        *(f"no-mpeg2-{x}.mpg" for x in scan_clips.NO_USER_DATA),
    }  # fmt: skip
    # nothing vouches for these: an AVI gives an MPEG-2 picture no presentation times
    assert not whole & {"mpeg2.avi", "text.mkv", "empty.mkv", "zeros.mkv", "two.mkv",
                        "sound.mkv", "mpeg4.mkv"}  # fmt: skip


@real
def test_a_scan_says_when_the_streams_start_and_what_the_subtitles_hold(clips, on_path) -> None:
    """The same as the reference's in the test above; here, that they are what
    the files are."""

    def said(name: str) -> dict:
        record = ours(clips[name]).record
        assert record["complete"], name
        return record

    def sounds(name: str, key: str) -> list:
        return [x[key] for x in said(name)["starts"][1:]]

    assert [x["priming"] for x in said("aac48.mkv")["starts"]] == [0.0, 0.021]
    for name, priming in (("aac48.mp4", 0.021), ("aac24.mkv", 0.043), ("aac24.mp4", 0.043),
                          ("aac48.ts", 0.0), ("ac3.mkv", 0.005), ("flac.mkv", 0.0),
                          ("flac.mp4", 0.0)):  # fmt: skip
        assert sounds(name, "priming") == [priming], name
    assert sounds("two-sounds.mkv", "priming") == [0.005, 0.043]
    assert said("h264.mkv")["starts"] == [{"index": 0, "at": 0.0, "priming": 0.0}]
    # a sound that starts behind the picture, and one behind all a probe reads
    for name, at, after in (("late-sound.mkv", 0.4, 0.0), ("late-sound.mp4", 0.4, 0.0),
                            ("far-sound.mkv", 7.0, 0.0)):  # fmt: skip
        picture, sound = said(name)["starts"]
        assert sound["at"] + sound["priming"] - picture["at"] == pytest.approx(at + after,
                                                                              abs=0.03), name
    # an MP4 cut without an encode: what its edit list hides is passed over,
    # and where too many pictures lie hidden the start is not told
    for name, told in (("cut-long-25.mp4", True), ("cut-long-75.mp4", True),
                       ("cut-long-550.mp4", False), ("cut-long-b-75.mp4", True)):  # fmt: skip
        assert (said(name)["starts"][0]["at"] is not None) == told, name
    for name, events in (("text-subs.mkv", [3, 3]), ("text-subs.mp4", [3]),
                         ("picture-subs.mkv", [6]), ("picture-subs.ts", [None]),
                         ("h264.mkv", [])):  # fmt: skip
        assert [x["events"] for x in said(name)["subtitles"]] == events, name


@real
def test_what_is_no_file_is_recorded_as_nothing(tmp_path, on_path) -> None:
    for path in (tmp_path / "none.mkv", tmp_path):
        assert rec.caption_scan(str(path), None) == {}
        got = ours(path)
        assert got.record is None and got.error.startswith("no file to read")


COPY, LIST, LOOK = "framecrc", "csv=p=0", "-show_frames"
NOT_TO_THE_END = "the packets of its picture aren't told to the end of its transport stream"


def ends_early(tmp_path: Path, monkeypatch, runs: tuple[str, ...], short: Path) -> dict[str, str]:
    """The tools, for the reference by the PATH too, that find the end of the
    file at that of short, in those runs (each a word of its arguments): a
    disk that says so too early, and no error."""
    folder, real = tmp_path / "early", {"ffprobe": FFPROBE, "ffmpeg": FFMPEG}
    folder.mkdir()
    for name, path in real.items():
        run = folder / name
        run.write_text(
            f"#!{sys.executable}\nimport os, sys\na = sys.argv[1:]\n"
            f"if any(x in a for x in {runs!r}):\n"
            f"    a = [{str(short)!r} if x.startswith('/dev/fd/') else x for x in a]\n"
            f"os.execv({path!r}, [{path!r}, *a])\n"
        )
        run.chmod(0o755)
    monkeypatch.setenv("PATH", f"{folder}{os.pathsep}{os.environ['PATH']}")
    return {name: str(folder / name) for name in real}


@real
@pytest.mark.parametrize("kind", ["ts", "m2ts"])
@pytest.mark.parametrize(("clip", "runs", "picture", "more", "why"), [
    # captions in its last picture alone, which ffmpeg never sees
    ("h264-last", (COPY,), -1, 0, "ffmpeg read 49 packets of "),
    ("h264", (LIST,), -1, 0, "ffmpeg read 50 packets of "),
    ("h264", (LOOK,), 3, 0, "the read of its first frame got 3 packets, not 48"),
    # one bad place of the disk ends both readers, or all of them, there: they agree
    ("h264-last", (COPY, LIST), -1, 0, NOT_TO_THE_END),
    ("h264-last", (COPY, LIST, LOOK), -1, 0, NOT_TO_THE_END),
    # and behind the first transport packet of the last picture
    ("h264", (COPY, LIST), -1, 1, NOT_TO_THE_END),
], ids=["ffmpeg", "second reader", "first frame", "both", "all", "both in a picture"])  # fmt: skip
def test_a_reader_that_finds_the_end_too_early_leaves_no_whole_scan(
    clips, tmp_path, monkeypatch, kind, clip, runs, picture, more, why
) -> None:
    clip, step = f"{clip}.{kind}", {"ts": 188, "m2ts": 192}[kind]
    data, [film] = clips[clip].read_bytes(), rec.ffprobe(str(clips[clip]))["streams"]
    # where each picture starts: the transport packets of its stream that start a unit
    begins = (0x4000 | int(film["id"], 16)).to_bytes(2, "big")
    starts = [n for n in range(0, len(data), step)
              if data[n + step - 187 : n + step - 185] == begins]  # fmt: skip
    assert len(starts) == 50
    short = tmp_path / "short.ts"
    short.write_bytes(data[: starts[picture] + more * step])
    tools = ends_early(tmp_path, monkeypatch, runs, short)
    got = ours(clips[clip], **tools)
    assert got.record == theirs(clips[clip])
    assert got.record == {"form": 5, "codec": "h264", "complete": False, "captions": False}
    assert got.error.startswith(why)


@pytest.fixture(scope="module")
def films(tmp_path_factory) -> dict[str, Path]:
    """Two minutes each, long enough for the plan's six windows."""
    d = tmp_path_factory.mktemp("films")
    out = {}
    for name, codec in (
        ("h264.mkv", [*scan_clips.X264, "-x264-params", "keyint=50:scenecut=0"]),
        ("hevc.mkv", ["-c:v", "libx265", "-preset", "ultrafast", "-x265-params",
                      "log-level=error:keyint=50"]),
        # a transport stream's seek lands between two keyframes: the plan's "again"
        ("long-gop.ts", [*scan_clips.X264, "-x264-params", "keyint=200:min-keyint=200:scenecut=0"]),
        ("mpeg2.mpg", ["-c:v", "mpeg2video", "-q:v", "6", "-f", "vob"]),
        ("short.mp4", scan_clips.X264),
    ):  # fmt: skip
        seconds = 20 if name.startswith("short") else 120
        subprocess.run([MAKER, "-nostdin", "-loglevel", "fatal", "-y", "-f", "lavfi", "-i",
                        f"testsrc2=size=160x120:rate=25:duration={seconds}", *codec,
                        str(d / name)], check=True)  # fmt: skip
        out[name] = d / name
    return out


def reported(path: Path) -> dict:
    """What the backfill reports of a scan asked for: the read's windows, its
    scan, the file both were made of."""
    read = captions.read(str(path), ffprobe=FFPROBE)
    read.scan = ours(path)
    return _captions_read(read)


@real
def test_a_report_of_a_film_without_captions_is_one_the_deletion_check_takes(
    films, on_path
) -> None:
    told = {}
    for name, path in films.items():
        body, probe = reported(path), rec.ffprobe(str(path))
        plan = rec.plan_of(probe, rec.record_duration_ms(probe), {
            "sizeBytes": path.stat().st_size, "fixity": {"qh1": rec.qh1(str(path))}})  # fmt: skip
        read = {"windows": body["captionWindows"],
                **{k: body[k] for k in ("span", "gop", "sizeBytes", "qh1", "scan")}}  # fmt: skip
        told[name] = (rec.windows_tell(read, plan), rec.read_tells_none(read, plan))
        # nothing of it is enough alone, and nothing of another file is
        assert not rec.read_tells_none({**read, "scan": None}, plan)
        for key in ("qh1", "sizeBytes"):
            other = {"qh1": "sha256:" + "0" * 64, "sizeBytes": 1}[key]
            assert not rec.read_tells_none({**read, key: other}, plan)
            assert not rec.read_tells_none({**read, "scan": {**read["scan"], key: other}}, plan)
        assert body["scanOf"]["container"] == probe["format"]["format_name"]
        assert body["scanOf"]["streams"] == len(probe["streams"])
    # a programme stream tells no end (endsAt), so its original is kept: the reference's own answer
    assert told == {**dict.fromkeys(films, (True, True)), "mpeg2.mpg": (True, False)}
