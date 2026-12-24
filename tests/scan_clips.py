"""The small files the packet scan is held to the schemas' reference on: every
container and codec the reference's own tests make (H.264, HEVC, MPEG-1,
MPEG-2 and AV1, in Matroska, MP4, QuickTime, a transport stream, a programme
stream and AVI), captions in each form the plan knows a signature of and what
lies in the same place and is none, and files that are broken, cut short,
joined, padded or of another kind. All of them made here, none a film."""

from __future__ import annotations

import re
import struct
import subprocess
from collections.abc import Callable
from pathlib import Path

RATE = 25
X264 = ["-c:v", "libx264", "-preset", "ultrafast"]
A53 = b"\xb5\x00\x31GA94\x03\x42\xff\xfc\x94\x2c\xfc\xc8\x49\xff"
PLUS = b"\xb5\x00\x3c\x00\x01\x04\x01\x40\x00"  # HDR10+

# the first bytes of a picture's user data (MPEG-1, MPEG-2), and SEI messages
# of an H.264 picture (type 4, a size, the T.35 message): those that are
# closed captions, by who wrote them so
USER_DATA = {
    "a53": b"GA94\x03\x42\xff", "dvd": b"CC\x01\xf8\x9e\xff", "scte20": b"\x03\x01\x0b",
    "scte20-marked": b"\x03\x81\x0b", "dish": b"\x05\x02\x02\x04",
    "recorder-4": b"\xbb\x02\x94\x2c\xcc\x02\x94\x2c", "recorder-5": b"\x99\x02\x94\x2c\xaa\x02",
    "608": b"GA94\x04\x41\xff", "pam": b"GA94\x05\x41\xff", "divicom": b"\x02\x09\x04\x94\x2c",
    "directv": b"\x06\x02\x07\x94\x2c", "gxf": b"\x73\x52\x21\x06\x94\x2c",
}  # fmt: skip
SEI = {
    "a53": b"\x04\x0b\xb5\x00\x31GA94\x03\x41\xff\xfc",
    "608": b"\x04\x0b\xb5\x00\x31GA94\x04\x41\xff\xfc",
    "pam": b"\x04\x0b\xb5\x00\x31GA94\x05\x41\xff\xfc",
    "directv": b"\x04\x09\xb5\x00\x2f\x03\x05\x41\xff\xfc\x94",
    "directv-long": b"\x04\xfe\xb5\x00\x2f\x03" + b"\x55" * 250,
}
# and those that are none
NO_USER_DATA = {
    "format": b"DTG1\x41\xf8", "bars": b"GA94\x06\x0f", "3d": b"JP3D\x03", "own": b"x264 - core",
}  # fmt: skip
NO_SEI = {
    "bars": b"\x04\x0a\xb5\x00\x31GA94\x06\x0f",
    "directv-other": b"\x04\x08\xb5\x00\x2f\x04\x05\x41\xff\xfc",
    "directv-elsewhere": b"\x05\x14" + b"\x55" * 16 + b"\xb5\x00\x2f\x03",
    "hdr10plus": b"\x04" + bytes([len(PLUS)]) + PLUS,
}


def box(kind: bytes, body: bytes = b"") -> bytes:
    return struct.pack(">I", 8 + len(body)) + kind + body


def spliced(raw: bytes, data: bytes, unit: Callable[[int], bool], first: int, end: int) -> bytes:
    """The stream raw with data before the first slice of each picture from
    the first-th to the end-th: one whose bytes are 00 00 01 and a unit's."""
    made, pos, picture = bytearray(), 0, 0
    for m in re.finditer(rb"\x00\x00\x01(.)", raw, re.DOTALL):
        if unit(m[1][0]):
            if first <= picture < end:
                made += raw[pos:m.start()] + data
                pos = m.start()
            picture += 1
    return bytes(made + raw[pos:])


def obus(raw: bytes, data: bytes, at: int) -> bytes:
    """The AV1 stream raw (low overhead format) with a metadata OBU of the
    T.35 message data behind its at-th temporal delimiter."""
    pos, units = 0, 0
    while pos < len(raw):
        kind, start = raw[pos] >> 3 & 15, pos
        pos += 2 if raw[pos] & 4 else 1
        size = shift = 0
        while True:
            size |= (raw[pos] & 0x7F) << shift
            shift, pos = shift + 7, pos + 1
            if not raw[pos - 1] & 0x80:
                break
        pos += size
        assert pos > start
        if kind == 2:
            units += 1
            if units == at:
                body = b"\x04" + data + b"\x80"
                return raw[:pos] + b"\x2a" + bytes([len(body)]) + body + raw[pos:]
    raise AssertionError("no such temporal unit")


H264 = lambda b: b & 0x1F in (1, 5)  # noqa: E731
HEVC = lambda b: (b >> 1 & 0x3F) < 32  # noqa: E731
MPEG = lambda b: b == 1  # noqa: E731


def make(folder: Path, ffmpeg: str) -> dict[str, Path]:
    """The files, by their names."""
    clips: dict[str, Path] = {}

    def ff(*args: str | Path) -> None:
        subprocess.run([ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "fatal", "-y",
                        *map(str, args)], check=True, capture_output=True)  # fmt: skip

    def at(name: str) -> Path:
        clips[name] = folder / name
        return clips[name]

    def wrote(name: str, data: bytes) -> Path:
        at(name).write_bytes(data)
        return clips[name]

    def picture(seconds: float = 2) -> list[str]:
        return ["-f", "lavfi", "-i", f"testsrc2=size=160x120:rate={RATE}:duration={seconds}"]

    raws = {name: folder / f"plain.{name}" for name in ("h264", "hevc", "m2v", "m1v", "obu")}
    ff(*picture(), *X264, "-x264-params", "slices=1:keyint=25:bframes=0", raws["h264"])
    ff(*picture(), "-c:v", "libx265", "-preset", "ultrafast", "-x265-params",
       "log-level=error:keyint=25:bframes=0", raws["hevc"])  # fmt: skip
    ff(*picture(), "-c:v", "mpeg2video", "-q:v", "4", raws["m2v"])
    ff(*picture(), "-c:v", "mpeg1video", "-q:v", "4", raws["m1v"])
    ff(*picture(1), "-c:v", "libsvtav1", "-preset", "12", raws["obu"])
    tone = ["-f", "lavfi", "-i", "sine=duration=2"]

    def held(name: str, raw: Path, *more: str | Path) -> None:
        ff("-fflags", "+genpts", "-framerate", str(RATE), "-i", raw, "-c", "copy", *more, at(name))

    # each codec in each container that holds it
    for name in ("mkv", "mp4", "mov", "ts", "avi"):
        held(f"h264.{name}", raws["h264"])
    for name in ("mkv", "mp4", "ts"):
        held(f"hevc.{name}", raws["hevc"])
    for name in ("mkv", "ts", "avi"):
        held(f"mpeg2.{name}", raws["m2v"])
    held("mpeg2.mpg", raws["m2v"], "-f", "vob")
    held("mpeg1.mpg", raws["m1v"], "-f", "mpeg")
    held("mpeg1.mkv", raws["m1v"])
    for name in ("mkv", "mp4"):
        ff("-i", raws["obu"], "-c", "copy", at(f"av1.{name}"))

    # pictures that are shown in another order than they lie in
    for name in ("mkv", "mp4", "ts"):
        ff(*picture(), "-c:v", "libx264", "-bf", "3", at(f"reordered.{name}"))
    ff(*picture(), "-c:v", "mpeg2video", "-bf", "2", "-f", "vob", at("reordered.mpg"))

    # the forms of captions, and what is none
    h264, m2v = raws["h264"].read_bytes(), raws["m2v"].read_bytes()
    for forms, sei, none in ((SEI, True, ""), (NO_SEI, True, "no-"),
                             (USER_DATA, False, ""), (NO_USER_DATA, False, "no-")):  # fmt: skip
        for form, data in forms.items():
            unit = b"\x00\x00\x01\x06" + data + b"\x80" if sei else b"\x00\x00\x01\xb2" + data
            raw = folder / ("form.h264" if sei else "form.m2v")
            raw.write_bytes(spliced(h264 if sei else m2v, unit, H264 if sei else MPEG, 30, 33))
            if sei:
                held(f"{none}h264-{form}.mkv", raw)
            else:
                held(f"{none}mpeg2-{form}.mpg", raw, "-f", "vob")
    raw = folder / "form.m1v"
    raw.write_bytes(spliced(raws["m1v"].read_bytes(), b"\x00\x00\x01\xb2" + USER_DATA["dvd"], MPEG,
                            30, 33))  # fmt: skip
    held("mpeg1-dvd.mpg", raw, "-f", "mpeg")
    hevc = raws["hevc"].read_bytes()
    message = b"\x04" + bytes([len(A53)]) + A53 + b"\x80"
    for name, kind in (("prefix", b"\x4e\x01"), ("suffix", b"\x50\x01")):
        raw = folder / "form.hevc"
        raw.write_bytes(spliced(hevc, b"\x00\x00\x01" + kind + message, HEVC, 30, 33))
        held(f"hevc-{name}.mkv", raw)
    raw = folder / "form.obu"
    raw.write_bytes(obus(raws["obu"].read_bytes(), A53, 10))
    ff("-i", raw, "-c", "copy", at("av1-a53.mkv"))
    # only where no window looks: before the first keyframe, in the last picture
    slices = [m.start() for m in re.finditer(rb"\x00\x00\x01[\x65\x25\x45\x41\x01\x21\x61]", h264)]
    raw = folder / "form.h264"
    sei = b"\x00\x00\x01\x06" + SEI["a53"] + b"\x80"
    raw.write_bytes(spliced(h264[:slices[0]] + h264[slices[1]:], sei, H264, 0, 3))
    held("h264-before-a-key.mkv", raw, "-copyinkf")
    raw.write_bytes(spliced(h264, sei, H264, len(slices) - 1, len(slices)))
    held("h264-last.ts", raw)
    held("h264-last.m2ts", raw)  # as a disc has it: four bytes before each packet
    held("h264.m2ts", raws["h264"])

    # films: with a sound, a cover, chapters, an attached font, tracks beside
    cover = folder / "cover.png"
    ff("-f", "lavfi", "-i", "color=c=red:s=64x64", "-frames:v", "1", cover)
    marks = folder / "marks.txt"
    marks.write_text(";FFMETADATA1\n" + "".join(
        f"[CHAPTER]\nTIMEBASE=1/1000\nSTART={n * 1000}\nEND={n * 1000 + 1000}\n" for n in (0, 1)
    ))  # fmt: skip
    font = folder / "a.ttf"
    font.write_bytes(b"\x00\x01\x00\x00" + bytes(range(256)) * 400)
    film = [*tone, "-framerate", str(RATE), "-i", raws["h264"]]
    ff(*film, "-i", marks, "-map", "0:a", "-map", "1:v", "-map_metadata", "2", "-c:a", "aac",
       "-c:v", "copy", "-attach", cover, "-metadata:s:t:0", "mimetype=image/png",
       "-metadata:s:t:0", "filename=cover.png", at("film.mkv"))  # fmt: skip
    ff(*film, "-map", "0:a", "-map", "1:v", "-c:a", "aac", "-c:v", "copy", "-attach", font,
       "-metadata:s:t:0", "mimetype=font/ttf", at("font.mkv"))  # fmt: skip
    ff(*film, "-i", marks, "-i", cover, "-map", "0:a", "-map", "1:v", "-map", "3:v",
       "-map_metadata", "2", "-c:a", "aac", "-c:v", "copy", "-disposition:v:1", "attached_pic",
       at("film.mp4"))  # fmt: skip
    ff(*film, "-c:a", "aac", "-c:v", "copy", "-movflags", "+faststart", at("faststart.mp4"))
    ff(*film, "-c:a", "aac", "-c:v", "copy", "-movflags", "+frag_keyframe+empty_moov",
       at("fragments.mp4"))  # fmt: skip
    ff(*film, "-c:a", "mp2", "-c:v", "copy", at("film.ts"))
    ff(*film, "-c:a", "mp2", "-c:v", "copy", at("film.avi"))
    held("timecode.mov", raws["h264"], "-timecode", "00:00:00:00")
    ff("-ss", "1.2", "-i", clips["h264.mp4"], "-c", "copy", at("edited.mp4"))  # an edit list
    ff(*picture(), "-vf", "setfield=tff", *X264, "-flags", "+ildct+ilme", at("fields.mkv"))
    ff("-i", clips["h264.mkv"], "-c", "copy", "-output_ts_offset", "10", at("late.mkv"))
    ff(*picture(), *X264, "-pix_fmt", "yuv420p10le", "-color_primaries", "bt2020", "-color_trc",
       "smpte2084", "-colorspace", "bt2020nc", at("pq.mkv"))  # fmt: skip
    ff("-i", clips["pq.mkv"], "-c", "copy", at("pq.mp4"))

    # what no scan is made of: a codec the plan doesn't know, a container the
    # lists don't, two pictures, a sound alone, a picture alone, no film
    ff(*picture(), "-c:v", "mpeg4", at("mpeg4.mkv"))
    ff("-i", clips["h264.mkv"], "-c", "copy", at("h264.flv"))
    ff("-i", clips["h264.mkv"], "-i", clips["hevc.mkv"], "-map", "0", "-map", "1", "-c", "copy",
       at("two.mkv"))  # fmt: skip
    ff(*tone, "-c:a", "aac", at("sound.mkv"))
    wrote("raw.h264", h264)
    wrote("text.mkv", b"no film at all\n" * 1000)
    wrote("empty.mkv", b"")
    wrote("zeros.mkv", bytes(300_000))

    # broken, cut short, joined, padded
    for name in ("film.mkv", "film.mp4", "faststart.mp4", "film.ts", "film.avi", "mpeg2.mpg",
                 "h264.avi", "fragments.mp4"):  # fmt: skip
        data, (stem, kind) = clips[name].read_bytes(), name.split(".")
        wrote(f"{stem}-half.{kind}", data[: len(data) // 2])
        wrote(f"{stem}-less.{kind}", data[:-100])
        wrote(f"{stem}-more.{kind}", data + b"\xa5" * 100_000)
        wrote(f"{stem}-zeros.{kind}", data + bytes(100_000))
        wrote(f"{stem}-twice.{kind}", data + data)
        middle = len(data) // 2
        wrote(f"{stem}-hole.{kind}", data[:middle] + bytes(5000) + data[middle + 5000 :])
        wrote(f"{stem}-torn.{kind}", data[:middle] + b"\xff" * 3000 + data[middle + 3000 :])
    plain = clips["film.mp4"].read_bytes()
    wrote("room.mp4", plain + box(b"free", bytes(50_000)))
    wrote("hidden.mp4", plain + box(b"free", b"\xa5" * 70_000))
    wrote("beside.mp4", plain + clips["h264.mkv"].read_bytes())
    wrote("hidden.mkv", clips["film.mkv"].read_bytes() + b"\xec\x43\x00" + b"\xa5" * 768)
    return clips | streams(folder, ffmpeg)


def pgs(lines: int) -> bytes:
    """A Blu-ray subtitle stream (.sup) of as many pictures as lines, each shown
    for 0.3 s and then cleared: a display set to show it and one to clear it."""

    def segment(at: float, kind: int, body: bytes) -> bytes:
        return struct.pack(">2sIIBH", b"PG", round(at * 90000), 0, kind, len(body)) + body

    out = b""
    for n in range(lines):
        row = b"\x00\x90\x01" + b"\x00\x00"  # sixteen pixels of colour 1, end of line
        picture = struct.pack(">HH", 16, 8) + row * 8
        window = struct.pack(">BBHHHH", 1, 0, 8, 8, 16, 8)
        for at, shown in ((0.1 + n * 0.5, True), (0.4 + n * 0.5, False)):
            state = struct.pack(">HHBHBBBB", 160, 120, 0x10, 2 * n + (not shown), 0x80, 0, 0, shown)
            what = struct.pack(">HBBHH", 0, 0, 0, 8, 8) if shown else b""
            out += segment(at, 0x16, state + what) + segment(at, 0x17, window)
            if shown:
                out += segment(at, 0x14, b"\x00\x00\x01\xeb\x80\x80\xff")
                size = len(picture).to_bytes(3, "big")
                out += segment(at, 0x15, b"\x00\x00\x00\xc0" + size + picture)
            out += segment(at, 0x80, b"")
    return out


def streams(folder: Path, ffmpeg: str) -> dict[str, Path]:
    """The files by which what a scan says of the streams is held: sounds of
    other codecs, rates and starts, MP4s cut without an encode, subtitles of
    text and of pictures. Made with libx264 and ffmpeg's own encoders alone."""
    clips: dict[str, Path] = {}

    def ff(*args: str | Path) -> None:
        subprocess.run([ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "fatal", "-y",
                        *map(str, args)], check=True, capture_output=True)  # fmt: skip

    def at(name: str) -> Path:
        clips[name] = folder / name
        return clips[name]

    def picture(seconds: float = 2) -> list[str]:
        return ["-f", "lavfi", "-i", f"testsrc2=size=160x120:rate={RATE}:duration={seconds}"]

    def tone(rate: int = 48000, seconds: float = 2) -> list[str]:
        return ["-f", "lavfi", "-i", f"sine=sample_rate={rate}:duration={seconds}"]

    video = [*X264, "-x264-params", "bframes=0"]
    for name, codec, rate, kinds in (
        ("aac48", "aac", 48000, ("mkv", "mp4", "ts")),
        ("aac24", "aac", 24000, ("mkv", "mp4")),
        ("ac3", "ac3", 48000, ("mkv", "mp4", "ts")),
        ("flac", "flac", 48000, ("mkv", "mp4")),
    ):
        for kind in kinds:
            ff(*picture(), *tone(rate), "-map", "0:v", "-map", "1:a", *video, "-c:a", codec,
               at(f"{name}.{kind}"))  # fmt: skip
    for kind in ("mkv", "mp4", "ts"):
        ff(*picture(), "-itsoffset", "0.4", *tone(), "-map", "0:v", "-map", "1:a", *video,
           "-c:a", "ac3", at(f"late-sound.{kind}"))  # fmt: skip
    ff(*picture(), *tone(), *tone(24000), "-map", "0:v", "-map", "1:a", "-map", "2:a", *video,
       "-c:a:0", "ac3", "-c:a:1", "aac", at("two-sounds.mkv"))  # fmt: skip
    # a sound that starts behind what a probe reads of the file
    noise = ["-f", "lavfi", "-i", f"testsrc2=size=320x240:rate={RATE}:duration=9,"
             "noise=alls=60:allf=t"]  # fmt: skip
    for kind in ("mkv", "ts"):  # some 2 MB a second: a probe reads 5 MB
        ff(*noise, "-itsoffset", "7", *tone(seconds=2), "-map", "0:v", "-map", "1:a",
           *video, "-qp", "12", "-c:a", "ac3", at(f"far-sound.{kind}"))  # fmt: skip

    # MP4s cut without an encode: their edit lists hide the pictures from the
    # one keyframe to where they were cut, and a part of the sound
    for name, more in (("long", ["-x264-params", "bframes=0:keyint=1000:scenecut=0"]),
                       ("long-b", ["-x264-params", "bframes=3:keyint=1000:scenecut=0"])):
        whole = folder / f"{name}.mp4"
        ff(*picture(30), *tone(seconds=30), "-map", "0:v", "-map", "1:a", *X264, *more,
           "-c:a", "aac", whole)  # fmt: skip
        # behind 25 hidden pictures 48 packets have 16 and more; behind 75
        # only 480 do; behind 550 neither does
        for hidden, ss in ((25, "1"), (75, "3"), (550, "22")):
            ff("-ss", ss, "-i", whole, "-c", "copy", at(f"cut-{name}-{hidden}.mp4"))

    # subtitles: lines of text, a styled script, an MP4's text, pictures
    lines = folder / "lines.srt"
    lines.write_text("".join(
        f"{n + 1}\n00:00:00,{n * 300 + 100:03d} --> 00:00:00,{n * 300 + 300:03d}\nline {n}\n\n"
        for n in range(3)
    ))  # fmt: skip
    sup = folder / "pictures.sup"
    sup.write_bytes(pgs(3))
    base = [*picture(), *tone(), "-i", lines, "-map", "0:v", "-map", "1:a"]
    ff(*base, "-map", "2:s", "-map", "2:s", *video, "-c:a", "aac", "-c:s:0", "srt",
       "-c:s:1", "ass", at("text-subs.mkv"))  # fmt: skip
    ff(*base, "-map", "2:s", *video, "-c:a", "aac", "-c:s", "mov_text", at("text-subs.mp4"))
    ff(*picture(), "-i", sup, "-map", "0:v", "-map", "1:s", *video, "-c:s", "copy",
       at("picture-subs.mkv"))  # fmt: skip
    ff(*picture(), "-i", sup, "-map", "0:v", "-map", "1:s", *video, "-c:s", "dvbsub",
       at("picture-subs.ts"))  # fmt: skip
    data = clips["text-subs.mkv"].read_bytes()
    middle = len(data) // 2
    at("text-subs-torn.mkv").write_bytes(data[:middle] + b"\xff" * 3000 + data[middle + 3000 :])
    return clips
