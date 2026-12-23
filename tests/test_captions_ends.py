"""The captions read of a picture that ends before the length its record
states, against a made-up ffprobe: read only where its own end is told as the
plan's soundTail has it (a Matroska file, a picture that states no duration and
whose DURATION tag ends it at most 10 s before the record's end, a sound whose
tag runs to that end) and borne out by the file (its last video packet at the
tag, every byte its segment states, one clean listing to the file's end, sound
that runs that far), and failed, with why, everywhere else."""

from __future__ import annotations

from pathlib import Path

import pytest
from captions_fake import FakeProbe, Video

from analyzer.katalog import _captions_read
from analyzer.pipelines import captions, matroska

EBML = bytes([0x1A, 0x45, 0xDF, 0xA3])
SEGMENT = bytes([0x18, 0x53, 0x80, 0x67])
VOID = bytes([0xEC])
UNKNOWN = bytes([0x01]) + b"\xff" * 7
# as large as a ten-minute video at the made-up ffprobe's bitrate
SIZE = 600 * 25 * 20_000
# the picture's packets end at 600 s, the record says 606.2 s: 6.2 s apart
PICTURE, RECORD = 600.0, 606.2


def apart(record: float = RECORD, last: float = PICTURE) -> str:
    return (f"its picture ends at {record:.3f} s as its records state it (its record's "
            f"durationMs), its last video packet read there ends at {last:.3f} s: more than a "
            "frame step (0.040 s) and 0.5 s apart")  # fmt: skip


def tag(seconds: float) -> str:
    """A time as Matroska's DURATION tag writes it."""
    return f"00:{int(seconds // 60):02d}:{seconds % 60:012.9f}"


def picture(end: float | None = PICTURE, **kw) -> dict:
    """A Matroska picture stream: no duration of its own, its end in a tag."""
    tags = {} if end is None else {"DURATION": tag(end)}
    return {"index": 0, "codec_type": "video", "codec_name": "h264", "height": 1080,
            "duration": None, "tags": tags, **kw}  # fmt: skip


def sound(end: float | None = RECORD, index: int = 1, kind: str = "audio") -> dict:
    tags = {} if end is None else {"DURATION": tag(end)}
    codec = "aac" if kind == "audio" else "subrip"
    return {"index": index, "codec_type": kind, "codec_name": codec, "tags": tags}


def number(n: int, width: int = 8) -> bytes:
    """An EBML size of n in width bytes."""
    return ((1 << (7 * width)) | n).to_bytes(width, "big")


def matroska_file(path: Path, size: int = SIZE, *, says: int | None = None,
                  states: bytes | None = None, pad: int = 0) -> Path:
    """A Matroska file of size bytes, sparse: its header, pad bytes of
    padding, and a segment that says it ends where the file does, or at byte
    says (states: the segment's size as written)."""
    head = EBML + number(4, 1) + b"\0" * 4
    if pad:
        head += VOID + number(pad, 2) + b"\0" * pad
    start = len(head) + len(SEGMENT) + 8
    stated = number((size if says is None else says) - start) if states is None else states
    with path.open("wb") as f:
        f.write(head + SEGMENT + stated)
        f.truncate(size)
    return path


@pytest.fixture
def original(tmp_path: Path) -> Path:
    return matroska_file(tmp_path / "Film.mkv")


def video(**kw) -> Video:
    """A Matroska file whose picture ends at 600 s and whose sound runs to
    606.2 s, the length its file gives, both as their tags say."""
    kw.setdefault("streams", [picture(), sound()])
    kw.setdefault("runs_on", {"audio": RECORD})
    return Video(length=kw.pop("length", PICTURE), says=kw.pop("says", RECORD), **kw)


def read(ff: FakeProbe, path: Path, record: float = RECORD) -> captions.CaptionsRead:
    return captions.read(str(path), ffprobe=str(ff.path), duration_ms=int(round(record * 1000)))


def entries(run: list[str]) -> str:
    return run[run.index("-show_entries") + 1]


def refused(r: captions.CaptionsRead, why: str, record: float = RECORD,
            last: float = PICTURE) -> None:  # fmt: skip
    assert (r.ok, r.captions, r.unreadable, r.windows, r.transient) == (
        False, None, True, [], False)
    assert r.error == (f"{apart(record, last)}; not proven the picture's own end: {why}")[:500]


# ------------------------------------------------------------- proven, read


def test_a_picture_that_ends_before_the_sound_is_read_to_its_own_end(
    fake_ffprobe, original
) -> None:
    ff = fake_ffprobe(video=video())
    r = read(ff, original)
    assert (r.ok, r.captions, r.error) == (True, False, None)
    # the span says where the picture itself ends, and the windows are placed
    # over that span
    assert r.span == {"start": 0.0, "end": PICTURE} and r.duration == RECORD
    assert [round(w.aim, 2) for w in r.windows] == [0.0, 60.0, 180.0, 300.0, 420.0, 540.0]
    assert r.note.startswith(
        "its picture ends at 600.000 s, before the 606.200 s its records state (its record's "
        "durationMs), as its own tag says (600.000 s); its sound runs to "
    ) and "; windows: start: 48 frames" in r.note
    # one listing of every stream, from the records' end to the file's
    tail = ff.runs[3]
    assert tail[tail.index("-read_intervals") + 1] == "606.200%"
    assert "-select_streams" not in tail
    # the message is the one the catalog reads, nothing new in it
    assert set(_captions_read(r)) == {"captionWindows", "duration", "span", "ffprobe",
                                      "sizeBytes", "qh1", "captionStreams", "offList", "gop"}


@pytest.mark.parametrize(("streams", "packets", "record"), [
    # the sound's tag, and its packets, within a frame step and 0.5 s of the end
    ([picture(), sound(RECORD - 0.5)], RECORD, RECORD),
    ([picture(), sound()], RECORD - 0.5, RECORD),
    # one sound of two runs to the end
    ([picture(), sound(PICTURE), sound(RECORD, 2)], RECORD, RECORD),
    # 10 s before the end is the most the plan takes
    ([picture(), sound(610.0)], 610.0, 610.0),
    # its tag within a frame step and 0.5 s of its last packet
    ([picture(PICTURE + 0.5), sound()], RECORD, RECORD),
    # tags are read without case
    ([picture(None, tags={"duration": tag(PICTURE)}),
      sound(None) | {"tags": {"Duration-eng": tag(RECORD)}}], RECORD, RECORD),
])  # fmt: skip
def test_the_edges_that_are_read(fake_ffprobe, original, streams, packets, record) -> None:
    ff = fake_ffprobe(video=video(streams=streams, says=record, runs_on={"audio": packets}))
    r = read(ff, original, record)
    assert (r.ok, r.captions, r.error) == (True, False, None)
    assert r.span == {"start": 0.0, "end": PICTURE}


def test_captions_of_such_a_picture_are_found(fake_ffprobe, original) -> None:
    r = read(fake_ffprobe(video=video(captions=[[100, 600]])), original)
    assert (r.ok, r.captions) == (True, True)


@pytest.mark.parametrize(("length", "record"), [(40.0, 41.5), (100.0, 101.5), (112.0, 118.0)])
def test_a_short_picture_is_read_whole_to_its_own_end(
    fake_ffprobe, tmp_path, length, record
) -> None:
    # 40 s: its keyframes' listing reaches the picture's end, not the records'.
    # 112 s: short over its own span, not over the records'
    ff = fake_ffprobe(video=video(length=length, says=record, runs_on={"audio": record},
                                  streams=[picture(length), sound(record)]))  # fmt: skip
    r = read(ff, matroska_file(tmp_path / "short.mkv"), record)
    assert (r.ok, r.captions, r.error) == (True, False, None)
    assert [w.whole for w in r.windows] == [True]
    assert r.span == {"start": 0.0, "end": length}


def test_padding_before_the_segment_is_passed_over(fake_ffprobe, tmp_path) -> None:
    padded = matroska_file(tmp_path / "padded.mkv", pad=100)
    assert read(fake_ffprobe(video=video()), padded).ok


def test_a_picture_that_runs_to_the_records_end_is_read_as_before(fake_ffprobe, original) -> None:
    # a tag that says less changes nothing where the last packet is at the end
    ff = fake_ffprobe(video=video(length=RECORD, streams=[picture(PICTURE), sound()]))
    r = read(ff, original)
    assert (r.ok, r.captions, r.error) == (True, False, None)
    assert r.span == {"start": 0.0, "end": RECORD}
    assert not [run for run in ff.runs if entries(run).startswith("packet=codec_type")]
    assert r.note.startswith("windows: ")


# ------------------------------------------- not told as the plan has it


def test_a_picture_that_states_the_length_as_its_own_is_not(fake_ffprobe, original) -> None:
    streams = [picture(duration=f"{RECORD:.6f}"), sound()]
    r = read(fake_ffprobe(video=video(streams=streams)), original)
    assert (r.ok, r.captions, r.windows) == (False, None, [])
    assert r.error == (
        apart().replace("its record's durationMs", "its picture's start_time and duration")
        + "; not proven the picture's own end: its picture states a duration of its own"
    )[:500]


def test_a_picture_that_states_a_duration_of_0_is_not(fake_ffprobe, original) -> None:
    # the records take the file's length for it; a duration of 0 is still stated
    streams = [picture(duration="0.000000"), sound()]
    refused(read(fake_ffprobe(video=video(streams=streams)), original),
            "its picture states a duration of its own")


def test_only_a_matroska_file_is_read_so(fake_ffprobe, original) -> None:
    r = read(fake_ffprobe(video=video(format_name="mov,mp4,m4a,3gp,3g2,mj2")), original)
    refused(r, "only a Matroska file can show it")


@pytest.mark.parametrize("tags", [
    {},
    {"DURATION": "600.0"},
    {"DURATION": "00:10:00.000000000", "DURATION-eng": "ten minutes"},
    {"DURATION": 600},
    # 60 and 61 are no seconds of a minute
    {"DURATION": "00:09:60.000000000"},
    {"DURATION": "00:09:61.000000000"},
])  # fmt: skip
def test_a_picture_with_no_tag_that_tells_its_end_is_not(fake_ffprobe, original, tags) -> None:
    streams = [picture(None, tags=tags), sound()]
    refused(read(fake_ffprobe(video=video(streams=streams)), original),
            "its picture has no DURATION tag that tells where it ends")


def test_a_tag_of_0_tells_no_end(fake_ffprobe, original) -> None:
    # 10 frames of picture, its tag 0, and 5 s of sound: the last packet lies
    # within the tolerance of the tag
    ff = fake_ffprobe(video=video(length=0.4, says=5.0, streams=[picture(0.0), sound(5.0)],
                                  runs_on={"audio": 5.0}))  # fmt: skip
    refused(read(ff, original, 5.0), "its picture has no DURATION tag that tells where it ends",
            5.0, 0.4)  # fmt: skip


def outside(told: float) -> str:
    return (f"its picture's DURATION tag says it runs to {told:.3f} s, which isn't between "
            "0.540 s and 10 s before the end its records state")


@pytest.mark.parametrize(("tags", "record", "told"), [
    # within the tolerance of the records' end
    ({"DURATION": tag(600.4)}, 600.8, 600.4),
    # more than 10 s before it
    ({"DURATION": tag(PICTURE)}, 610.5, PICTURE),
    # of two tags the longer counts
    ({"DURATION": tag(PICTURE), "DURATION-eng": tag(RECORD)}, RECORD, RECORD),
    # in small letters too
    ({"DURATION": tag(PICTURE), "duration-eng": tag(RECORD)}, RECORD, RECORD),
])  # fmt: skip
def test_a_tag_outside_the_plan_s_tail_is_not(fake_ffprobe, original, tags, record, told) -> None:
    streams = [picture(None, tags=tags), sound(record)]
    ff = fake_ffprobe(video=video(streams=streams, says=record, runs_on={"audio": record}))
    refused(read(ff, original, record), outside(told), record)


@pytest.mark.parametrize("told", [PICTURE - 1.0, PICTURE + 1.0])
def test_a_picture_whose_last_packet_is_not_at_its_tag_is_not(
    fake_ffprobe, original, told
) -> None:
    # it runs past its tag, or the file holds less than the tag says
    streams = [picture(told), sound()]
    refused(read(fake_ffprobe(video=video(streams=streams)), original),
            f"its picture's DURATION tag says it runs to {told:.3f} s, not to that packet")


@pytest.mark.parametrize("others", [
    [],
    [sound(None)],
    [sound(PICTURE)],
    [sound(RECORD - 0.6)],
    [sound(RECORD + 0.6)],
    [sound(kind="subtitle")],
])  # fmt: skip
def test_a_length_no_sound_s_tag_runs_to_is_not(fake_ffprobe, original, others) -> None:
    refused(read(fake_ffprobe(video=video(streams=[picture(), *others])), original),
            "no sound's DURATION tag says it runs to the end its records state")


# ------------------------------------------------ not borne out by the file


def test_a_cut_file_is_not(fake_ffprobe, tmp_path) -> None:
    cut = matroska_file(tmp_path / "cut.mkv", says=SIZE + 1)
    refused(read(fake_ffprobe(video=video()), cut),
            f"its segment ends at byte {SIZE + 1} by its own count, the file at {SIZE}: it is "
            "cut short")


@pytest.mark.parametrize(("made", "why"), [
    ({"states": UNKNOWN}, "its segment states no size in bytes"),
    (None, "it holds no segment where a Matroska file has one"),  # zeros
])  # fmt: skip
def test_a_file_that_states_no_size_is_not(fake_ffprobe, tmp_path, made, why) -> None:
    path = tmp_path / "other.mkv"
    if made is None:
        with path.open("wb") as f:
            f.truncate(SIZE)
    else:
        matroska_file(path, **made)
    refused(read(fake_ffprobe(video=video()), path), why)


@pytest.mark.parametrize("before", [b"", VOID + number(0, 2)], ids=["segment", "padding"])
def test_a_file_that_does_not_start_with_the_ebml_head_is_not(
    fake_ffprobe, tmp_path, before
) -> None:
    path = tmp_path / "headless.mkv"
    with path.open("wb") as f:
        f.write(before + SEGMENT + number(SIZE - len(before) - 12))
        f.truncate(SIZE)
    refused(read(fake_ffprobe(video=video()), path),
            "it holds no segment where a Matroska file has one")  # fmt: skip


def test_bytes_behind_the_segment_do_not_fail_the_read(fake_ffprobe, tmp_path) -> None:
    longer = matroska_file(tmp_path / "longer.mkv", says=SIZE - 1000)
    r = read(fake_ffprobe(video=video()), longer)
    assert (r.ok, r.captions, r.error) == (True, False, None)


@pytest.mark.parametrize(("runs_on", "why"), [
    ({}, "none is listed there"),
    ({"subtitle": RECORD}, "none is listed there"),
    ({"data": RECORD}, "none is listed there"),
    ({"audio": RECORD - 0.6}, "it ends at 605.600 s"),
])  # fmt: skip
def test_sound_whose_packets_do_not_run_to_the_end_is_not(
    fake_ffprobe, original, runs_on, why
) -> None:
    refused(read(fake_ffprobe(video=video(runs_on=runs_on)), original),
            f"its sound doesn't run to the end its records state: {why}")


def lines(*packets: tuple[str, int, float]) -> str:
    return "".join(f"{k},{i},{t:.6f},{t:.6f},1.000000\n" for k, i, t in packets)


@pytest.mark.parametrize(("listed", "why"), [
    (lines(("audio", 1, 605.2)), "a listing of every stream ends its picture nowhere"),
    (lines(("video", 0, 600.0), ("audio", 1, 605.2)),
     "a listing of every stream ends its picture at 601.000 s"),
    # within the tolerance is not the same packet
    (lines(("video", 0, 598.6), ("audio", 1, 605.2)),
     "a listing of every stream ends its picture at 599.600 s"),
    (lines(("video", 0, 599.4), ("audio", 1, 605.2)),
     "a listing of every stream ends its picture at 600.400 s"),
    # a video stream that is not the film (a cover) is no picture and no sound
    (lines(("video", 0, 599.0), ("video", 2, 605.2)),
     "its sound doesn't run to the end its records state: none is listed there"),
])  # fmt: skip
def test_the_listing_of_every_stream_ends_the_picture_where_the_first_did(
    fake_ffprobe, original, listed, why
) -> None:
    ff = fake_ffprobe(video=video()).answers(listed, call=4)
    refused(read(ff, original), why)


def test_a_packet_with_no_presentation_time_is_timed_by_its_decoding_time(
    fake_ffprobe, original
) -> None:
    listed = "video,0,N/A,599.000000,1.000000\naudio,1,N/A,605.200000,1.000000\n"
    r = read(fake_ffprobe(video=video()).answers(listed, call=4), original)
    assert (r.ok, r.captions, r.error) == (True, False, None)


def test_the_latest_packet_listed_ends_a_stream_not_the_one_listed_last(
    fake_ffprobe, original
) -> None:
    # B pictures: listed as decoded, after a picture that is shown after them
    times = (599.80, 599.96, 599.88, 599.84, 599.92)
    end = "".join(f"{t:.6f},{t:.6f},0.040000\n" for t in times)
    listed = "".join(f"video,0,{t:.6f},{t:.6f},0.040000\n" for t in times)
    listed += lines(("audio", 1, 605.2), ("audio", 1, 604.2))
    ff = fake_ffprobe(video=video()).answers(end, call=3).answers(listed, call=4)
    r = read(ff, original)
    assert (r.ok, r.captions, r.error) == (True, False, None)
    assert r.span == {"start": 0.0, "end": PICTURE}


@pytest.mark.parametrize(("said", "transient"), [
    ("[matroska,webm @ 0x1] 0x00 at pos 9 (0x9) invalid as first byte of an EBML number\n", False),
    ("/x.mkv: Input/output error\n", True),
])  # fmt: skip
def test_anything_said_while_listing_to_the_end_fails_the_read(
    fake_ffprobe, original, said, transient
) -> None:
    r = read(fake_ffprobe(video=video(said={"tail": said})), original)
    assert (r.ok, r.captions, r.unreadable, r.transient) == (False, None, True, transient)
    assert r.error.startswith("the listing of its streams' end said: "), r.error


def test_a_listing_to_the_end_that_is_no_listing_fails_the_read(fake_ffprobe, original) -> None:
    ff = fake_ffprobe(video=video()).answers("video,0,599.0\n", call=4)
    r = read(ff, original)
    assert (r.ok, r.unreadable) == (False, True)
    assert r.error == ("the listing of its streams' end is no listing of packets "
                       "('video,0,599.0')")  # fmt: skip
    assert entries(ff.runs[-1]).startswith("packet=codec_type")  # nothing read after it


def test_a_file_that_cannot_be_read_for_its_size_is_transient(
    fake_ffprobe, original, monkeypatch
) -> None:
    def gone(_path: str) -> str | None:
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(matroska, "missing", gone)
    r = read(fake_ffprobe(video=video()), original)
    assert (r.ok, r.transient) == (False, True)
    assert r.error == "its file could not be read: Input/output error"


def test_a_picture_that_runs_past_its_record_fails_as_before(fake_ffprobe, original) -> None:
    ff = fake_ffprobe(video=video(length=700.0))
    r = read(ff, original)
    assert (r.ok, r.captions) == (False, None)
    assert r.error.startswith("its picture ends at 606.200 s as its records state it")
    assert "not proven" not in r.error  # no word of an end of its own
    assert len(ff.runs) == 3  # nothing listed to the file's end
