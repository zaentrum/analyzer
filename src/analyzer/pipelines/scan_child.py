"""The process that makes one scan of every packet (pipelines.scan starts it,
watches it and ends it).

    python -m analyzer.pipelines.scan_child PATH FFPROBE FFMPEG

It prints a line of JSON a second at most while it gets on ({"read": bytes}),
and its answer as the last one: {"scan", "of", "identity", "error", "storage",
"changed"}.

The file is opened once, and everything is that open file's: ffprobe and
ffmpeg are handed it (/dev/fd), never its path, and its size and its qh1 are
taken of it before the first packet and again after the last look at it.

What a scan is, and what it says, is the caption-window plan's (its scan) as
the library schemas' reference reads it: the signatures, the look for them,
the walk through a container (contents_end, chapters_in, TransportPackets),
the qh1, which stream is the picture, and the second reader's listing of the
packets with what it says of the subtitle streams and of where the picture and
the sounds start (packets_again) are the reference's own code, vendored byte
for byte (analyzer.libv2_records). The run of ffmpeg, the listing of its
packets and the bounds are this module's, and tests hold what it records to
what the reference records of the same files. Beyond the reference it says why
a scan is not complete, and an error of the disk ends the scan, never leaves
one that is complete without a part."""

from __future__ import annotations

import contextlib
import json
import os
import re
import resource
import signal
import stat
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from typing import Any, NamedTuple

from .. import libv2_records as rec
from .. import media
from .chapters import STORAGE_ERRORS

PLAN = rec.CAPTION_SCAN
NICE = 10
BEAT_S = 1.0  # how often a line at most says the scan gets on
SAID_LINES = 20  # what is kept of what ffmpeg says
LISTED_S = 60.0  # how long the end of its listing is waited for once it is gone
NO_PTS = -1 << 63  # how a listing writes a packet without a presentation time

_TIMEBASE = re.compile(rb"#tb 0: ([0-9]+)/([0-9]+)\s*$")
_CODEC = re.compile(rb"#codec_id 0: (\S+)\s*$")
_PACKET = re.compile(rb"\s*0,\s*(-?[0-9]+),\s*(-?[0-9]+),\s*([0-9]+),\s*([0-9]+),\s*0x")


class Cut(Exception):
    """Why a scan is not complete, and whether for the disk (storage), or for
    a file that is not the one it was (changed). What a tool said (said) is
    the disk's where it names an error of one."""

    def __init__(
        self, why: str, said: str = "", *, storage: bool = False, changed: bool = False
    ) -> None:
        super().__init__(f"{why}: {said}"[:400] if said else why)
        self.storage, self.changed = storage or bool(STORAGE_ERRORS.search(said)), changed


class Beat:
    """Says the scan gets on, to the process that watches it. Nobody there to
    say it to ends the scan."""

    def __init__(self) -> None:
        self.lock, self.last, self.read = threading.Lock(), 0.0, 0

    def __call__(self, read: int = 0) -> None:
        with self.lock:
            self.read += read
            now = time.monotonic()
            if now - self.last >= BEAT_S:
                self.last = now
                self.line({"read": self.read})

    def line(self, body: dict[str, Any]) -> None:
        try:
            sys.stdout.write(json.dumps(body, allow_nan=False) + "\n")
            sys.stdout.flush()
        except OSError:
            os.killpg(0, signal.SIGKILL)  # this process and what it started


class File:
    """The regular file at path, open once, unbuffered: what is read again is
    read from the file. Every read says the scan gets on, and the first error
    of the disk is kept (lost), whoever passes over it."""

    def __init__(self, path: str, beat: Beat) -> None:
        self.beat, self.lost = beat, None
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
        except (OSError, ValueError) as e:  # ValueError: a name no file can have
            why = getattr(e, "strerror", None) or e
            raise Cut(f"no file to read: {why}", storage=isinstance(e, OSError)) from e
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            os.close(fd)
            raise Cut("no file to read: it is no regular file")
        self.f = os.fdopen(fd, "rb", buffering=0)
        self.arg = f"/dev/fd/{fd}"

    def fileno(self) -> int:
        return self.f.fileno()

    def seek(self, at: int, whence: int = os.SEEK_SET) -> int:
        return self.f.seek(at, whence)

    def tell(self) -> int:
        return self.f.tell()

    def read(self, n: int = -1) -> bytes:
        try:
            out = self.f.read(n)
        except OSError as e:
            self.lost = self.lost or e
            raise
        self.beat()
        return out

    def check(self) -> None:
        """Cut where a read of the file failed."""
        if self.lost is not None:
            raise Cut(f"its file could not be read: {self.lost.strerror or self.lost}",
                      storage=True)  # fmt: skip

    def identity(self) -> tuple[int, int, int, int, str, int]:
        """Its device, inode, size, time and qh1 and the time of its last
        change of any kind (ctime), each of the open file."""
        told = rec.file_identity(self)
        self.check()
        if told is None:
            raise Cut("its file could not be read", storage=True)
        return told

    def handed(self) -> dict[str, Any]:
        """What hands the open file to a process, read from its start."""
        self.f.seek(0)  # /dev/fd may share the place the file is read at
        return {"pass_fds": (self.fileno(),), "stdin": subprocess.DEVNULL}


class Listing:
    """ffmpeg's listing of the packets it copies (framecrc), read line by
    line: how many, their bytes, their span, and the codec they are of."""

    def __init__(self) -> None:
        self.packets = self.bytes = 0
        self.base: float | None = None
        self.codec: str | None = None
        self.start: float | None = None
        self.end: float | None = None
        self.sound = True  # every line of it one that can be read

    def line(self, line: bytes) -> None:
        if line.startswith(b"#"):
            if (m := _TIMEBASE.match(line)) and int(m[2]):
                self.base = int(m[1]) / int(m[2])
            elif m := _CODEC.match(line):
                self.codec = m[1].decode("ascii", "replace")
            return
        m = _PACKET.match(line)
        if m is None or self.base is None:
            self.sound = False
            return
        pts, length = int(m[2]), int(m[3])
        self.packets += 1
        self.bytes += int(m[4])
        if pts != NO_PTS:
            at, to = pts * self.base, (pts + length) * self.base
            self.start = at if self.start is None else min(self.start, at)
            self.end = to if self.end is None else max(self.end, to)


def run(cmd: list[str], file: File) -> subprocess.CompletedProcess:
    """An ffprobe of the open file, under the bounds of a window's read: its
    returncode None where it gave no answer within them."""
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                         preexec_fn=lambda: limit(rec.CAPTION_BOUNDS), **file.handed())  # fmt: skip
    until = time.monotonic() + rec.CAPTION_TIMEOUT
    while True:
        try:
            out, err = p.communicate(timeout=BEAT_S)
            return subprocess.CompletedProcess(cmd, p.returncode, out, err)
        except subprocess.TimeoutExpired:
            file.beat()
            if time.monotonic() >= until:
                p.kill()
                p.communicate()
                return subprocess.CompletedProcess(cmd, None, b"", b"")


def words(said: bytes) -> str:
    return " ".join(said.decode("utf-8", "replace").split())


def lost(file: File, said: bytes) -> None:
    """Cut where a tool that read the file says a read of the storage failed:
    one that ends well may."""
    line = media.failed_line(file.arg, said.decode("utf-8", "replace"))
    if line is not None:
        raise Cut("the disk failed the read", line, storage=True)


def probed(file: File, ffprobe: str) -> dict[str, Any]:
    """The probe of the open file, as a source keeps one."""
    p = run([ffprobe, *rec.FFPROBE_ARGS, "-v", "error", "-threads", "1", file.arg], file)
    said = words(p.stderr)
    if p.returncode != 0:
        raise Cut("ffprobe can't read its file", said or "it gave no answer")
    lost(file, p.stderr)
    try:
        probe = json.loads(p.stdout)
    except ValueError:
        probe = None
    if not isinstance(probe, dict):
        raise Cut("ffprobe's answer of its file is no JSON object")
    return probe


class Look(NamedTuple):
    """A read of the picture's first packets: how many it asked for, those it
    got (each its size and its place in the file), and what ffprobe said."""

    asked: int
    got: list[tuple[int, str]]
    said: str


def first_frame(
    file: File, name: str, index: int, ffprobe: str
) -> tuple[dict[str, Any] | None, list[Look]]:
    """What the first decoded frame of the picture says of its light (the
    plan's firstFrame; None where no look decodes one), and what was read for
    it. A look that fails is Cut. One that ended early is not told here:
    ffprobe may take an error of the disk for the end of the file and exit 0,
    with no frame or a later one, so its packets are held to the file's
    (packets_again)."""
    looks = []
    for asked in PLAN["firstFrame"]:
        p = run([ffprobe, "-v", "error", "-threads", str(rec.CAPTION_BOUNDS["threads"]),
                 *form(name), "-select_streams", str(index), "-read_intervals", f"%+#{asked}",
                 "-show_packets", "-show_frames", "-show_entries",
                 f"packet=size,pos:{rec.LIGHT_ENTRIES}", "-of", "json", file.arg],
                file)  # fmt: skip
        said = words(p.stderr)
        if p.returncode != 0:
            raise Cut("its first frame could not be read", said or "ffprobe gave no answer")
        try:
            seen = [x for x in json.loads(p.stdout).get("packets_and_frames") or []
                    if isinstance(x, dict)]  # fmt: skip
            got = [(int(x["size"]), str(x.get("pos"))) for x in seen if x.get("type") == "packet"]
        except (ValueError, TypeError, KeyError, AttributeError) as e:
            raise Cut("ffprobe's answer of its first frame can't be read", said) from e
        looks.append(Look(asked, got, said))
        if f := next((x for x in seen if x.get("type") == "frame"), None):
            sides = [str(rec.gate_dict(x).get("side_data_type") or "")
                     for x in rec.gate_list(f.get("side_data_list"))]  # fmt: skip
            return {"primaries": f.get("color_primaries"), "transfer": f.get("color_transfer"),
                    "matrix": f.get("color_space"),
                    "sideData": list(dict.fromkeys(sides))}, looks  # fmt: skip
    return None, looks


class Lines:
    """The lines of a listing, each one saying the scan gets on."""

    def __init__(self, out: Any, beat: Beat) -> None:
        self.out, self.beat = out, beat

    def __enter__(self) -> Lines:
        return self

    def __exit__(self, *_: object) -> None:
        self.out.close()

    def __iter__(self) -> Iterator[bytes]:
        for line in self.out:
            self.beat()
            yield line


class Reading:
    """What stands for the reference's subprocess module while it makes the
    second read of the packets (rec.packets_again, and in it the reads of an
    MP4's first packets, rec.first_shown). The reference runs the PATH's
    "ffprobe" and drops what it says; a scan runs the pipeline's, by its path,
    keeps how each run ended and what it said, and says it gets on by each
    line. What is run and what is read from it is the reference's."""

    PIPE, DEVNULL = subprocess.PIPE, subprocess.DEVNULL
    SubprocessError, TimeoutExpired = subprocess.SubprocessError, subprocess.TimeoutExpired

    def __init__(self, ffprobe: str, beat: Beat) -> None:
        self.ffprobe, self.beat = ffprobe, beat
        self.firsts: list[bytes] = []  # what each read of first packets said
        self.listing: subprocess.Popen | None = None
        self.said: list[bytes] = []  # and what the listing did
        self.hears: threading.Thread | None = None

    def named(self, cmd: list[str]) -> list[str]:
        if cmd[0] != "ffprobe":
            raise RuntimeError(f"the reference runs {cmd[0]}, which the scan does not name")
        return [self.ffprobe, *cmd[1:]]

    def run(self, cmd: list[str], **how: Any) -> subprocess.CompletedProcess:
        try:
            p = subprocess.run(self.named(cmd), **how)
        except subprocess.TimeoutExpired as e:
            self.firsts.append(e.stderr or b"")
            raise
        self.beat()
        self.firsts.append(p.stderr)
        return p

    def Popen(self, cmd: list[str], **how: Any) -> subprocess.Popen:
        p = subprocess.Popen(self.named(cmd), **{**how, "stderr": subprocess.PIPE})
        self.listing = p
        self.said, self.hears = heard(p)
        p.stdout = Lines(p.stdout, self.beat)  # type: ignore[assignment]
        return p


@contextlib.contextmanager
def reading(by: Reading) -> Iterator[None]:
    """Have the reference run its tools by `by` for as long as this lasts."""
    theirs, rec.subprocess = rec.subprocess, by  # type: ignore[attr-defined]
    try:
        yield
    finally:
        rec.subprocess = theirs  # type: ignore[attr-defined]


def packets_again(
    file: File, name: str, probe: dict[str, Any], picture: dict[str, Any], ffprobe: str,
    listed: Listing, looks: list[Look]
) -> tuple[tuple[int | None, int], list, list]:  # fmt: skip
    """Hold ffmpeg's packets and those of the looks at the first frame to a
    second reader's, the reference's own (rec.packets_again): ffprobe lists
    every packet of the picture, none decoded, in a read of the file of its
    own. Cut where it lists another number of them, or of bytes, or where a
    look got fewer than it asked for and there are, or one that is none of
    these: a disk that says a file ends where it doesn't ends a reader without
    an error. It runs under the scan's bounds, as ffmpeg does. What it says is
    no reason of its own (it has words for files that are well), only told
    with one. The same listing has the packets of the subtitle streams and of
    the sounds: (the place of the picture's packet furthest in the file and the
    bytes of those from its line on, by which the end of a transport stream is
    told; how many lines each subtitle stream has, `subtitles`; when the
    picture and each sound start, `starts`)."""
    texts, sounds = ([x for x in probe["streams"] if x.get("codec_type") == kind]
                     for kind in ("subtitle", "audio"))  # fmt: skip
    opened = rec.Opened(file.arg, file, name)
    until = time.monotonic() + PLAN["bounds"]["timeoutS"]
    by = Reading(ffprobe, file.beat)
    try:
        with reading(by):
            again = rec.packets_again(
                opened, picture, [(x.asked, x.got) for x in looks], until, texts, sounds
            )
    except rec.CaptionsTimeout as e:
        raise Cut("ffprobe was not done listing its packets", storage=True) from e
    if by.hears is not None:
        by.hears.join(timeout=LISTED_S)
    why = words(b" ".join(by.said))
    if again is None:
        if by.listing is None:  # an MP4's starts, read before anything is listed
            said = words(by.firsts[-1]) if by.firsts else ""
            raise Cut("the first packets of its picture and its sounds could not be read",
                      said or "ffprobe gave no answer")  # fmt: skip
        raise Cut("ffprobe can't list its packets", why or f"it exited {by.listing.returncode}")
    (packets, total, whole), last, subtitles, starts = again
    if (packets, total) != (listed.packets, listed.bytes):
        raise Cut(f"ffmpeg read {listed.packets} packets of {listed.bytes} bytes, ffprobe "
                  f"{packets} of {total}", why)  # fmt: skip
    if not whole:
        for look in looks:
            if len(look.got) != min(look.asked, packets):
                raise Cut(f"the read of its first frame got {len(look.got)} packets, not "
                          f"{min(look.asked, packets)}", look.said)  # fmt: skip
        raise Cut("the read of its first frame got packets the file does not list",
                  looks[-1].said)  # fmt: skip
    # every packet got, and a read said to have failed all the same
    for said in (b"".join(by.said), *by.firsts, *(x.said.encode() for x in looks)):
        lost(file, said)
    return last, subtitles, starts


def every(name: str) -> list[str]:
    """What makes a reader hand on the packets an MP4's edit list hides too."""
    return ["-ignore_editlist", "1"] if name == rec.CHAPTER_CONTAINER else []


def heard(p: subprocess.Popen) -> tuple[list[bytes], threading.Thread]:
    """The first lines a process says on stderr, and the thread that reads
    them as they come."""
    said: list[bytes] = []

    def read() -> None:
        for line in p.stderr:  # type: ignore[union-attr]
            if len(said) < SAID_LINES:
                said.append(line)

    t = threading.Thread(target=read, daemon=True)
    t.start()
    return said, t


def form(name: str) -> list[str]:
    """ffmpeg's -f: the container the probe found, where the lists have it."""
    return ["-f", name.split(",")[0]] if name in rec.CONTAINERS else []


def copy(file: File, name: str, index: int, codec: str,
         ffmpeg: str) -> tuple[bool, bool, int, Listing, Cut | None]:  # fmt: skip
    """Every packet of the stream, copied twice in one read of the file: its
    bytes, searched for the signatures, and its listing. (whether one carries
    a caption signature, whether one carries HDR10+, how many bytes were
    handed on, the listing, why they are not every packet)"""
    listing, handed = os.pipe()
    each = ["-map", f"0:{index}", "-c", "copy", "-copyinkf", "-copypriorss", "1", "-f"]
    cmd = [
        ffmpeg, "-nostdin", "-v", "error", "-xerror", "-threads", str(PLAN["bounds"]["threads"]),
        *every(name), *form(name), "-copyts", "-i", file.arg,
        *each, "data", "pipe:1", *each, "framecrc", f"pipe:{handed}",
    ]  # fmt: skip
    how = file.handed()
    try:
        p = subprocess.Popen(
            cmd, stdin=how["stdin"], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            pass_fds=(handed, *how["pass_fds"]),
        )  # fmt: skip
    finally:
        os.close(handed)
    listed, (said, hears) = Listing(), heard(p)

    def packets() -> None:
        with os.fdopen(listing, "rb") as lines:
            for line in lines:
                file.beat()
                listed.line(line)

    readers = [hears, threading.Thread(target=packets, daemon=True)]
    readers[1].start()
    signatures = [rec.signature_of(x) for x in PLAN["signatures"][PLAN["codecs"][codec]]]
    plus = [rec.signature_of(x) for x in PLAN["hdr10plus"]]
    keep = max(length for length, _ in signatures + plus) - 1
    found, light, tail, total = False, False, b"", 0
    while chunk := p.stdout.read(rec.SIGNATURE_CHUNK):  # type: ignore[union-attr]
        file.beat(len(chunk))
        total += len(chunk)
        data = tail + chunk  # a signature may lie across the pieces, and the packets, of it
        if any(rec.signed(data, x) for x in signatures):
            found = True
            p.kill()
            break
        light = light or any(rec.signed(data, x) for x in plus)
        tail = data[-keep:]
    p.stdout.close()  # type: ignore[union-attr]
    code = p.wait()
    for r in readers:
        r.join(timeout=LISTED_S)
    why = None
    if found:
        pass
    elif said:
        why = Cut("ffmpeg said", words(b" ".join(said)))
    elif code != 0:
        why = Cut(f"ffmpeg exited {code}")
    elif not total:
        why = Cut("ffmpeg handed on no packet of its picture")
    elif any(r.is_alive() for r in readers) or not listed.sound:
        why = Cut("the listing of its packets can't be read whole")
    elif listed.bytes != total:
        why = Cut(f"its packets are {listed.bytes} bytes as they are listed, {total} were read")
    elif listed.start is None:
        why = Cut("none of its packets has a presentation time")
    elif listed.codec != codec:
        why = Cut(f"its packets are {listed.codec}, its picture {codec}")
    return found, light, total, listed, why


def scan(file: File, ffprobe: str, ffmpeg: str, out: dict[str, Any]) -> None:
    """The scan of the open file into out: its record as the plan's scan has
    it (scan), what it was made of (of), the file's identity. Cut where it is
    not complete: out has what is told so far. A file that changed under it is
    told so, whatever else that did to the scan."""
    before = file.identity()
    out["identity"] = list(before)
    try:
        whole = every_read(file, before, ffprobe, ffmpeg, out)
    except Cut as e:
        if file.identity() != before:
            raise Cut("the file changed while it was scanned", changed=True) from e
        raise
    if whole is None:
        return
    if file.identity() != before:
        raise Cut("the file changed while it was scanned", changed=True)
    out["scan"] |= {"complete": True, **whole}


def every_read(file: File, before: tuple, ffprobe: str, ffmpeg: str,
               out: dict[str, Any]) -> dict[str, Any] | None:  # fmt: skip
    """What a complete scan says beside what out has by then; None where it
    found captions and ended there."""
    probe = probed(file, ffprobe)
    name = str((probe.get("format") or {}).get("format_name") or "")
    picture = rec.picture_stream(probe)
    if picture is None:
        raise Cut("no one video stream of it is the picture")
    index, codec = picture["index"], str(picture.get("codec_name"))
    out["of"] = {"container": name, "stream": index, "streams": len(probe["streams"])}
    if codec not in PLAN["codecs"]:
        raise Cut(f"the plan knows no caption signature of {codec}")
    found, light, total, listed, why = copy(file, name, index, codec, ffmpeg)
    if total:
        out["scan"] = {"form": PLAN["form"], "codec": codec, "complete": False, "captions": found}
    if found:
        return None
    if why:
        raise why
    frame, looks = first_frame(file, name, index, ffprobe)
    last, subtitles, starts = packets_again(file, name, probe, picture, ffprobe, listed, looks)
    size = before[2]
    stream = rec.TransportPackets(probe, picture, last) if name == "mpegts" else None
    whole = rec.sha256_of(file, None, stream and stream.take)
    read = file.tell()
    file.check()
    if whole is None or read != size:
        raise Cut(f"{read} of its {size} bytes could be read", storage=True)
    if stream and not stream.to_the_last():
        # one bad place of a disk ends both readers there, and they agree
        raise Cut("the packets of its picture aren't told to the end of its transport stream")
    walked = rec.WholeReads(file, size)
    try:
        more = {
            "endsAt": stream.end(size) if stream else rec.contents_end(walked, name, size, probe),
            "chapters": rec.chapters_in(walked, size) if name == rec.CONTAINERS[0] else None,
            "firstFrame": frame,
        }
    except OSError as e:
        raise Cut(f"its file could not be read: {e.strerror or e}", storage=True) from e
    file.check()
    return {
        "packets": listed.packets,
        "span": {"start": round(listed.start, 3), "end": round(listed.end, 3)},
        "hdr10plus": light, "sizeBytes": size, "qh1": before[4], "sha256": whole,
        "subtitles": subtitles, "starts": starts,
        **{k: v for k, v in more.items() if v is not None},
    }  # fmt: skip


def limit(bounds: dict[str, Any]) -> None:
    """Bound this process, and each it starts, by the plan's bounds. A system
    that can't lower the address space (macOS) runs without that one."""
    resource.setrlimit(resource.RLIMIT_CPU, (bounds["cpuS"], bounds["cpuS"]))
    space = bounds["addressSpaceMiB"] << 20
    try:
        resource.setrlimit(resource.RLIMIT_AS, (space, space))
    except (ValueError, OSError):
        if sys.platform != "darwin":
            raise


def main(argv: list[str]) -> int:
    path, ffprobe, ffmpeg = argv
    os.nice(NICE)
    limit(PLAN["bounds"])
    beat = Beat()
    out: dict[str, Any] = {"scan": None, "of": None, "identity": None, "error": None,
                           "storage": False, "changed": False}  # fmt: skip
    file = None
    try:
        file = File(path, beat)
        scan(file, ffprobe, ffmpeg, out)
    except Cut as e:
        # what a tool says of the open file it was handed is of the original
        why = str(e).replace(file.arg, path) if file else str(e)
        out |= {"error": why[:400], "storage": e.storage, "changed": e.changed}
    beat.line(out)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
