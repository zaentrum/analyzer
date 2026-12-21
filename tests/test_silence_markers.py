"""What the silences of a title do to its markers: a silence alone gives
none, and may support or move, by a few seconds, a boundary another pipeline
found. The quiet titles go through the silence and the black-frame detectors
(ffmpeg replaced by its messages) and the worker's fusing, the rest through
the fuser alone."""

from __future__ import annotations

import subprocess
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
            for s in worker._fuse(item, signals, [])]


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


def test_credits_without_a_sound_to_the_end_keep_their_black_start(monkeypatch) -> None:
    # The silence runs to the end of the film: no scene follows it.
    assert _markers(monkeypatch, "movie", [(8_100.0, 8_399.0)], [(8_100.0, 8_103.0)]) == [
        ("credits", 8_100_000, 8_103_000, "blackframe")]


def test_a_roll_on_black_after_a_quiet_last_scene_is_the_credits(monkeypatch) -> None:
    # The last scene is silent for 45 s, the picture goes, and the music
    # starts over the black: the black goes on well after the silence.
    assert _markers(monkeypatch, "movie", [(7_960.0, 8_005.0)], [(8_000.0, 8_300.0)]) == [
        ("credits", 8_000_000, 8_300_000, "blackframe")]


def _seg(kind: str, start: int, end: int, source: str, confidence: float) -> dict:
    return {"kind": kind, "startMs": start, "endMs": end, "source": source,
            "confidence": confidence, "label": None}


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
