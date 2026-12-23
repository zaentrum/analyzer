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
from pathlib import Path

import pytest
import scan_clips

from analyzer import libv2_records as rec
from analyzer.katalog import _captions_read
from analyzer.pipelines import captions, scan

FFPROBE = os.environ.get("CAPTIONS_FFPROBE") or ""
FFMPEG = os.environ.get("CAPTIONS_FFMPEG") or ""
MAKER = os.environ.get("CAPTIONS_TEST_FFMPEG") or FFMPEG
REFERENCE_SHA256 = "cf08215a3813a8a7dbd4522d94aaf1d43295ecd1aa048c39f1472700752e306f"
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


def ours(path: Path) -> scan.PacketScan:
    return scan.scan(str(path), ffprobe=FFPROBE, ffmpeg=FFMPEG)


@real
def test_every_file_is_recorded_as_the_reference_records_it(clips, on_path) -> None:
    differ, said, frame = {}, {}, set()
    for name, path in clips.items():
        want = next(iter(rec.caption_scan(str(path), rec.ffprobe(str(path))).values()), None)
        got = ours(path)
        if (got.error or "").startswith("its first frame could not be read: "):
            # stricter than the reference: it takes what a look at the first
            # frame shows, or shows not, whatever ffprobe says of it
            cut = {**{k: want[k] for k in ("form", "codec", "captions")}, "complete": False}
            assert want["complete"] and got.record == cut
            frame.add(name)
        elif got.record != want:
            differ[name] = (got.record, want, got.error)
        # and it says why wherever it is no whole scan
        whole = got.record is not None and (got.record["complete"] or got.record["captions"])
        assert (got.error is None) == whole, (name, got)
        said[name] = "none" if whole and not got.record["captions"] else "captions" if whole else ""
    assert differ == {}
    # and where it is stricter no "none" is lost: the windows of such a file,
    # which read the same packets, tell none neither
    assert frame and not any(captions.read(str(clips[x]), ffprobe=FFPROBE).ok for x in frame)
    # the files are what their names say: nothing above holds if all of them failed
    shown = {n for n, x in said.items() if x == "captions"}
    assert shown == {
        *(f"h264-{x}.mkv" for x in scan_clips.SEI),
        *(f"mpeg2-{x}.mpg" for x in scan_clips.USER_DATA),
        "mpeg1-dvd.mpg", "hevc-prefix.mkv", "hevc-suffix.mkv", "av1-a53.mkv",
        "h264-before-a-key.mkv", "h264-last.ts",
    }  # fmt: skip
    whole = {n for n, x in said.items() if x == "none"}
    assert whole | frame >= {
        "h264.mkv", "h264.mp4", "h264.mov", "h264.ts", "h264.avi", "hevc.mkv", "hevc.mp4",
        "hevc.ts", "mpeg2.mkv", "mpeg2.ts", "mpeg2.mpg", "mpeg1.mpg", "mpeg1.mkv",
        "av1.mkv", "av1.mp4", "film.mkv", "film.mp4", "font.mkv", "edited.mp4", "pq.mkv",
        *(f"no-h264-{x}.mkv" for x in scan_clips.NO_SEI),
        *(f"no-mpeg2-{x}.mpg" for x in scan_clips.NO_USER_DATA),
    }  # fmt: skip
    # nothing vouches for these: an AVI gives an MPEG-2 picture no presentation times
    assert not whole & {"mpeg2.avi", "text.mkv", "empty.mkv", "zeros.mkv", "two.mkv",
                        "sound.mkv", "mpeg4.mkv"}  # fmt: skip


@real
def test_what_is_no_file_is_recorded_as_nothing(tmp_path, on_path) -> None:
    for path in (tmp_path / "none.mkv", tmp_path):
        assert rec.caption_scan(str(path), None) == {}
        got = ours(path)
        assert got.record is None and got.error.startswith("no file to read")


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
