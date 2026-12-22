"""What the silences of a title do to its markers: a silence alone gives
none, and may support or move, by a few seconds, a boundary another pipeline
found. The quiet titles go through the silence and the black-frame detectors
(ffmpeg replaced by its messages) and the worker's fusing, the rest through
the fuser alone."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from analyzer import worker
from analyzer.katalog import ClaimedItem
from analyzer.pipelines import blackframe, silence
from analyzer.pipelines.fuser import AGREEMENT_BONUS, merge

Window = tuple[float, float]

FILM_S = 8_400  # 2:20:00: its tail window starts at 1:59:00, its head window ends at 10:00


def _ffmpeg(monkeypatch, silences: list[Window], blacks: list[Window]) -> None:
    """ffmpeg answers each scan with the windows (seconds of the title) that
    start in what it scans, as its filters print them: from the scan's start."""

    def run(cmd: list[str], **_kw) -> SimpleNamespace:
        at = float(cmd[cmd.index("-ss") + 1])
        to = float(cmd[cmd.index("-to") + 1]) if "-to" in cmd else float("inf")
        lines = []
        if any("silencedetect" in arg for arg in cmd):
            for start, end in silences:
                if at <= start < to:
                    lines += [f"[silencedetect @ 0x1] silence_start: {start - at:.3f}",
                              f"[silencedetect @ 0x1] silence_end: {end - at:.3f}"
                              f" | silence_duration: {end - start:.3f}"]
        else:
            lines = [f"[blackdetect @ 0x1] black_start:{start - at:.3f}"
                     f" black_end:{end - at:.3f} black_duration:{end - start:.3f}"
                     for start, end in blacks if at <= start < to]
        return SimpleNamespace(stderr="\n".join(lines), stdout="", returncode=0)

    monkeypatch.setattr(subprocess, "run", run)


def _markers(monkeypatch, type_: str, silences: list[Window], blacks: list[Window],
             others: list[dict] | None = None) -> list[tuple[str, int, int, str]]:
    _ffmpeg(monkeypatch, silences, blacks)
    ms = FILM_S * 1000
    item = ClaimedItem(id="i", type=type_, title="Clip", year=None, duration_ms=ms,
                       path="clip.mkv")
    signals = [("subtitle", others or []),
               ("blackframe", blackframe.detect(item.path, ms)),
               ("silence", silence.detect(item.path, ms))]
    assert len(signals[1][1]) == len(blacks) and len(signals[2][1]) == len(silences)
    return [(s["kind"], s["startMs"], s["endMs"], s["source"])
            for s in worker._fuse(item, signals, [], ms)]


# A quiet title: 24 silences in its first ten minutes, one of them as long as
# an intro, and 30 in its last 15 %.
HEAD = [(5.0 + 24 * i, 8.0 + 24 * i + (12 if i == 9 else 0)) for i in range(24)]
TAIL = [(7_145.0 + 26 * i, 7_149.0 + 26 * i) for i in range(30)]


@pytest.mark.parametrize("type_", ["movie", "episode"])
def test_a_title_of_many_silences_gets_no_marker_of_them(monkeypatch, type_: str) -> None:
    assert _markers(monkeypatch, type_, HEAD + TAIL, []) == []


def test_a_quiet_title_gets_one_intro_and_one_credits_of_the_other_pipelines(
    monkeypatch,
) -> None:
    quiet_start = {"kind": "intro", "startMs": 0, "endMs": 42_000, "source": "subtitle",
                   "confidence": 0.55, "label": "no dialogue until 42s"}
    fade = (8_040.0, 8_043.5)
    assert _markers(monkeypatch, "episode", [*HEAD, *TAIL, (8_039.0, 8_042.0)], [fade],
                    [quiet_start]) == [
        ("intro", 0, 42_000, "subtitle"),
        ("credits", 8_039_000, 8_043_500, "blackframe"),
    ]


# Two dark scenes without a sound, 20 and 15 minutes before the end: one black
# for a few seconds of its silence, one nearly all through.
DARK_SCENES_SILENT = [(7_195.0, 7_260.0), (7_500.0, 7_663.0)]
DARK_SCENES_BLACK = [(7_210.0, 7_214.0), (7_505.0, 7_660.0)]


def test_a_dark_silent_scene_well_before_the_end_is_not_the_credits(monkeypatch) -> None:
    fade = (8_040.0, 8_043.5)  # 6 minutes before the end
    assert _markers(monkeypatch, "movie", DARK_SCENES_SILENT,
                    [*DARK_SCENES_BLACK, fade]) == [
        ("credits", 8_040_000, 8_043_500, "blackframe")]


def test_dark_silent_scenes_alone_give_no_credits(monkeypatch) -> None:
    assert _markers(monkeypatch, "movie", DARK_SCENES_SILENT, DARK_SCENES_BLACK) == []


def test_credits_without_a_sound_to_the_end_run_from_their_black_to_it(monkeypatch) -> None:
    # The silence runs to the end of the film: no scene follows it.
    assert _markers(monkeypatch, "movie", [(8_100.0, 8_399.0)], [(8_100.0, 8_103.0)]) == [
        ("credits", 8_100_000, 8_399_000, "blackframe")]


@pytest.mark.parametrize(("quiet", "roll"), [
    ((7_960.0, 8_005.0), (8_000.0, 8_300.0)),
    ((7_460.0, 7_505.0), (7_500.0, 7_800.0)),  # the sound is back before 93 % of the runtime
])
def test_a_roll_on_black_after_a_quiet_last_scene_is_the_credits(
    monkeypatch, quiet: Window, roll: Window,
) -> None:
    # The last scene is silent for 45 s, the picture goes, and the music
    # starts over the black: the black goes on well after the silence.
    assert _markers(monkeypatch, "movie", [quiet], [roll]) == [
        ("credits", int(roll[0] * 1000), int(roll[1] * 1000), "blackframe")]


# A made film of ten minutes, grey with a tone: four pauses in its first
# minute, a dark scene without a sound from 8:35 to 9:10 (the sound is back
# before 93 %), and, where it has them, credits on black from 9:30 to the end
# with a pause at their start. ffmpeg and both detectors run on the file.
MADE_S = 600
PAUSES = [(5, 8), (15, 18), (25, 28), (40, 43)]
DARK = (515, 550)
ROLL = (570, 600)


def _between(windows: list[tuple[int, int]]) -> str:
    return "+".join(f"between(t,{a},{b})" for a, b in windows)


def _made(path: Path, black: list[tuple[int, int]], quiet: list[tuple[int, int]]) -> None:
    subprocess.run(
        ["ffmpeg", "-nostdin", "-v", "error", "-y",
         "-f", "lavfi", "-i", f"color=c=gray:size=64x36:rate=5:duration={MADE_S}",
         "-f", "lavfi", "-i", f"sine=frequency=440:sample_rate=8000:duration={MADE_S}",
         "-vf", f"drawbox=color=black:t=fill:enable='{_between(black)}'",
         "-af", f"volume=0:enable='{_between(quiet)}'",
         "-c:v", "libx264", "-preset", "ultrafast", "-g", "25", "-c:a", "aac", "-b:a", "24k",
         str(path)],
        check=True,
    )


def _has_x264() -> bool:
    if not shutil.which("ffmpeg"):
        return False
    got = subprocess.run(["ffmpeg", "-hide_banner", "-encoders"], capture_output=True,
                         text=True, check=False)
    return "libx264" in got.stdout


@pytest.mark.skipif(not _has_x264(), reason="no ffmpeg with libx264 to make the film")
@pytest.mark.parametrize(("roll", "markers"), [
    (True, [("credits", "blackframe", 570, 600)]),
    (False, []),
], ids=["with credits after it", "alone"])
def test_the_dark_silent_scene_of_a_made_film_is_not_its_credits(
    tmp_path: Path, roll: bool, markers: list,
) -> None:
    film = tmp_path / "clip.mkv"
    _made(film, [DARK, ROLL] if roll else [DARK], [*PAUSES, DARK, *([(570, 573)] if roll else [])])
    ms = MADE_S * 1000
    item = ClaimedItem(id="i", type="movie", title="Clip", year=None, duration_ms=ms,
                       path=str(film))
    black = blackframe.detect(item.path, ms)
    quiet = silence.detect(item.path, ms)
    # what the detectors found: the dark scene black and silent, the pauses
    assert len(black) == (2 if roll else 1) and len(quiet) == (6 if roll else 5)
    fused = worker._fuse(item, [("blackframe", black), ("silence", quiet)], [], ms)
    assert [(s["kind"], s["source"]) for s in fused] == [(k, src) for k, src, _a, _b in markers]
    for seg, (_kind, _source, start, end) in zip(fused, markers, strict=True):
        assert seg["startMs"] == pytest.approx(start * 1000, abs=1000)
        assert seg["endMs"] == pytest.approx(end * 1000, abs=1000)


def _seg(kind: str, start: int, end: int, source: str, confidence: float) -> dict:
    return {"kind": kind, "startMs": start, "endMs": end, "source": source,
            "confidence": confidence, "label": None}


def _credits(blacks: list[Window], silences: list[Window],
             runtime_s: int | None = FILM_S) -> list[tuple[float, float]]:
    """The credits of black and silent windows, in seconds, through the fuser."""
    found = [_seg("credits", int(s * 1000), int(e * 1000), source, confidence)
             for windows, source, confidence in ((blacks, "blackframe", 0.70),
                                                 (silences, "silence", 0.40))
             for s, e in windows]
    ms = None if runtime_s is None else runtime_s * 1000
    return [(s["startMs"] / 1000, s["endMs"] / 1000)
            for s in merge([found], duration_ms=ms) if s["kind"] == "credits"]


@pytest.mark.parametrize(("roll", "quiet"), [
    ((8_040, 8_340), (8_300, 8_335)),
    ((7_000, 7_300), (7_260, 7_295)),  # the sound is back before 93 % of the runtime
])
def test_a_roll_on_black_whose_music_ends_in_silence_is_the_credits(
    roll: Window, quiet: Window,
) -> None:
    assert _credits([roll], [quiet]) == [roll]


@pytest.mark.parametrize(("black_start", "found"), [
    (7_250.0, []),                    # 10 s before the silence: a dark scene in it
    (7_249.0, [(7_249.0, 7_300.0)]),  # more than 10 s before: no dark scene of that silence
])
def test_black_that_starts_well_before_a_silence_is_no_dark_scene_in_it(
    black_start: float, found: list,
) -> None:
    assert _credits([(black_start, 7_300.0)], [(7_260.0, 7_295.0)]) == found


@pytest.mark.parametrize(("runtime_s", "black", "quiet"), [
    (8_400, (8_040.0, 8_044.0), (8_042.0, 8_100.0)),  # the music starts 56 s late
    (1_320, (1_260.0, 1_262.5), (1_261.0, 1_295.0)),  # an episode's quiet credits, then a jingle
])
def test_a_fade_followed_by_quiet_credits_is_the_credits(
    runtime_s: int, black: Window, quiet: Window,
) -> None:
    assert _credits([black], [quiet], runtime_s) == [black]


def test_an_earlier_window_does_not_beat_a_fade_followed_by_quiet_credits() -> None:
    fade = (8_040.0, 8_043.5)
    assert _credits([(7_300.0, 7_303.0), fade], [(8_040.0, 8_085.0)]) == [fade]


@pytest.mark.parametrize(("quiet_end", "found"), [
    (7_811.0, []),                    # the sound is back before 93 % of 8400 s: a dark scene
    (7_812.0, [(7_760.0, 7_764.0)]),  # at 93 %: no dark scene
])
def test_a_quiet_scene_has_its_sound_back_before_93_percent_of_the_runtime(
    quiet_end: float, found: list,
) -> None:
    assert _credits([(7_760.0, 7_764.0)], [(7_750.0, quiet_end)]) == found


def test_without_a_runtime_no_black_window_is_a_dark_scene() -> None:
    black = (7_210.0, 7_214.0)
    assert _credits([black], [(7_195.0, 7_260.0)], runtime_s=None) == [black]


@pytest.mark.parametrize(("runtime_s", "fade", "quiet", "later"), [
    (8_400, (8_040.0, 8_043.5), (8_040.0, 8_065.0), (8_390.0, 8_400.0)),
    (2_700, (2_580.0, 2_583.0), (2_581.0, 2_601.0), (2_690.0, 2_696.0)),
])
def test_a_short_black_later_on_does_not_beat_the_fade_with_its_pause(
    runtime_s: int, fade: Window, quiet: Window, later: Window,
) -> None:
    # Ranked with its pause; the marker's boundaries stay the fade's.
    assert _credits([fade, later], [quiet], runtime_s) == [fade]


@pytest.mark.parametrize("other", [
    (8_390.0, 8_400.0),  # a longer black later on
    (7_300.0, 7_310.0),  # a longer black well before
])
def test_a_long_silence_to_93_percent_or_later_counts_for_the_ranking(other: Window) -> None:
    fade = (8_040.0, 8_043.5)
    assert _credits([fade, other], [(8_040.0, 8_085.0)]) == [fade]


def test_joined_black_windows_keep_the_best_confidence_among_them() -> None:
    # Only the second window has a pause at it.
    fades = [_seg("credits", s, e, "blackframe", 0.70)
             for s, e in ((8_040_000, 8_043_000), (8_090_000, 8_130_000))]
    quiet = [_seg("credits", s, e, "silence", 0.40)
             for s, e in ((8_041_000, 8_100_000), (8_128_000, 8_134_000))]
    [credits] = merge([fades, quiet], duration_ms=FILM_S * 1000)
    assert (credits["startMs"], credits["endMs"]) == (8_040_000, 8_134_000)
    assert credits["confidence"] == pytest.approx(0.70 + AGREEMENT_BONUS)


def test_a_long_silence_in_the_middle_of_the_film_does_not_count_for_the_ranking() -> None:
    # The black starts 12 s before the silence: no dark scene, so a candidate.
    fade = (8_040.0, 8_060.0)
    assert _credits([(7_000.0, 7_015.0), fade], [(7_012.0, 7_100.0)]) == [fade]


def test_without_a_runtime_a_long_silence_does_not_count_for_the_ranking() -> None:
    longer = (8_390.0, 8_400.0)
    assert _credits([(8_040.0, 8_043.5), longer], [(8_040.0, 8_085.0)],
                    runtime_s=None) == [longer]


@pytest.mark.parametrize(("pause", "found"), [
    ((55_000, 61_000), (55_000, 90_000)),   # moves the start
    ((88_000, 97_000), (60_000, 97_000)),   # moves the end
    ((49_000, 61_000), (60_000, 90_000)),   # began more than 10 s before: the start stays
    ((88_000, 101_000), (60_000, 90_000)),  # ends more than 10 s after: the end stays
    ((52_000, 58_000), (60_000, 90_000)),   # near, but doesn't reach the intro
])
def test_a_silence_moves_a_boundary_by_a_few_seconds_at_most(pause: Window,
                                                            found: Window) -> None:
    theme = _seg("intro", 60_000, 90_000, "chromaprint", 0.80)
    [intro] = merge([[theme], [_seg("intro", *pause, "silence", 0.40)]], duration_ms=1_360_000)
    assert (intro["startMs"], intro["endMs"], intro["source"]) == (*found, "chromaprint")


def test_a_silence_inside_a_segment_says_nothing_of_its_boundaries() -> None:
    roll = _seg("credits", 1_200_000, 1_360_000, "chromaprint", 0.80)
    lull = _seg("credits", 1_260_000, 1_263_000, "silence", 0.40)
    assert merge([[roll], [lull]], duration_ms=1_360_000) == [roll]


def test_many_silences_support_a_boundary_once() -> None:
    fade = _seg("credits", 1_200_000, 1_208_000, "blackframe", 0.70)
    pauses = [_seg("credits", s, s + 1_600, "silence", 0.40)
              for s in (1_200_500, 1_203_000, 1_206_000)]
    [credits] = merge([[fade], pauses], duration_ms=1_360_000)
    assert credits["confidence"] == pytest.approx(0.70 + AGREEMENT_BONUS)


def test_no_silence_moves_an_intro_past_its_longest() -> None:
    theme = _seg("intro", 0, 178_000, "chromaprint", 0.80)
    [intro] = merge([[theme], [_seg("intro", 177_000, 184_000, "silence", 0.40)]],
                    duration_ms=1_360_000)
    assert (intro["startMs"], intro["endMs"]) == (0, 178_000)


@pytest.mark.parametrize("source", ["tidb", "manual", "subtitle"])
def test_a_time_a_person_or_the_dialogue_gives_is_not_moved(source: str) -> None:
    intro = _seg("intro", 60_000, 90_000, source, 0.98)
    assert merge([[intro], [_seg("intro", 88_000, 95_000, "silence", 0.40)]],
                 duration_ms=1_360_000) == [intro]


@pytest.mark.parametrize("kind", ["intro", "credits"])
def test_the_order_of_trust(kind: str) -> None:
    # Six candidates that don't overlap: with the most trusted gone, the next
    # one is the marker, down to the silence, which is none.
    order = ["tidb", "manual", "chapter", "chromaprint", "subtitle", "blackframe", "silence"]
    found = [[_seg(kind, 1_000_000 + 40_000 * i, 1_020_000 + 40_000 * i, source, 0.70)]
             for i, source in enumerate(order)]
    winners = [[s["source"] for s in merge(found[i:], duration_ms=1_360_000)]
               for i in range(len(order))]
    assert winners == [[source] for source in order[:-1]] + [[]]
