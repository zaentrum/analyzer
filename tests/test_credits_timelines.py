"""Where the credits start and end, over timelines of the shapes films and
episodes have, through the fuser: what the detectors would give (black and
silent windows in the last 15 %, a chromaprint match), the runtime, and the
marker it gives, in seconds.

`truth` is where the credits start. A marker that starts more than 10 s from
it, or a missing one, stays wrong on these signals: its note says so, and
why."""

from __future__ import annotations

from typing import NamedTuple

import pytest

from analyzer.pipelines.fuser import merge

Window = tuple[float, float]

SHORT, EP22, EP45, TWO, DOC, CONCERT, FILM = 480, 1_320, 2_700, 2_640, 5_400, 6_000, 7_200

WRONG = "wrong: "


class Timeline(NamedTuple):
    name: str
    runtime_s: int
    black: list[Window]
    silent: list[Window]
    truth: float
    marker: Window | None
    note: str
    match_from: float | None = None  # a chromaprint match from here to the end


TIMELINES = [
    Timeline("fade, loud sparse roll on black, scene after", FILM,
             [(6780, 6783), (6786, 7050), (7194, 7200)], [], 6780, (6786, 7050),
             "the roll is the longest black"),
    Timeline("dense roll, fades only, scene after", FILM,
             [(6780, 6783), (7090, 7093), (7194, 7200)], [(6779.5, 6782)], 6780, (7194, 7200),
             WRONG + "three short blacks and no roll on black: the last is the longest"),
    Timeline("quiet credits, long black roll, silence to the end", FILM,
             [(6780, 6783), (6786, 7195)], [(6781, 7200)], 6780, (6780, 7200),
             "one silence joins the fade and the roll, and carries the end"),
    Timeline("quiet credits over pictures, fade, silence to the end", FILM,
             [(6780, 6783)], [(6781, 7200)], 6780, (6780, 7200),
             "the silence carries the end"),
    Timeline("quiet credits over pictures, black end card", FILM,
             [(6780, 6783), (7194, 7200)], [(6781, 7200)], 6780, (6780, 7200),
             "one silence joins the fade and the card"),
    Timeline("quiet credits, the score swells mid-roll on a black card", FILM,
             [(6780, 6783), (6938, 6945)], [(6781, 6940)], 6780, (6780, 6945),
             "one silence joins the fade and the card"),
    Timeline("quiet black roll in fragments, the song gets loud", FILM,
             [(6780, 6783), (6800, 6850), (6895, 7000)], [(6781, 6900)], 6780, (6780, 7000),
             "one silence joins the fragments"),
    Timeline("quiet credits, no fade at their start, black at the end", FILM,
             [(7194, 7200)], [(6780, 7200)], 6780, (7194, 7200),
             WRONG + "no black where the credits start, and a silence gives no start"),
    Timeline("credits over pictures, loud song", FILM,
             [(7194, 7200)], [], 6780, (7194, 7200),
             WRONG + "nothing marks where they start"),
    Timeline("fade at 91 %, quiet song intro, pictures, black at the end", FILM,
             [(6552, 6555), (7194, 7200)], [(6551, 6590)], 6552, (7194, 7200),
             WRONG + "the silence ends before 93 %: the fade is a dark scene"),
    Timeline("fade at 91 %, quiet song intro, pictures", FILM,
             [(6552, 6555)], [(6551, 6590)], 6552, None,
             WRONG + "the silence ends before 93 %: the fade is a dark scene"),
    Timeline("long dark silent scene well before the end", FILM,
             [(6420, 6425), (6900, 6903)], [(6400, 6470), (6899, 6902)], 6900, (6899, 6903),
             "the silent scene is a dark scene"),
    Timeline("silent last scene past 93 %, loud dense credits", FILM,
             [(6680, 6684), (6800, 6803)], [(6600, 6750)], 6800, (6680, 6684),
             WRONG + "a silence that ends past 93 % reads as that of quiet credits"),
    Timeline("black pause, epilogue, loud black roll", FILM,
             [(6600, 6606), (6780, 7100)], [(6598, 6608)], 6780, (6780, 7100),
             "the roll is the longest black"),
    Timeline("black pause, epilogue, dense roll", FILM,
             [(6700, 6706), (6900, 6903)], [(6698, 6712)], 6900, (6698, 6712),
             WRONG + "the black pause is longer than the fade at the credits"),
    Timeline("credits, a loud scene, credits", FILM,
             [(6700, 6800), (6880, 7180)], [], 6700, (6880, 7180),
             WRONG + "the loud scene parts them: the longer part"),
    Timeline("credits, a quiet mid-credits scene, credits", FILM,
             [(6700, 6795), (6880, 7180)], [(6795, 6890)], 6700, (6880, 7180),
             WRONG + "the silence starts where the first part's black ends: the longer part"),
    Timeline("quiet epilogue with a fade, roll in fragments over pauses", FILM,
             [(6720, 6723), (6900, 6940), (6950, 7000), (7010, 7080)],
             [(6700, 6800), (6938, 6952), (6998, 7012)], 6900, (6900, 7080),
             "the pauses join the fragments into one roll, longer than the epilogue"),
    Timeline("animated short: fade, loud roll", SHORT,
             [(440, 442.5)], [(470, 480)], 440, (440, 442.5),
             "the only black"),
    Timeline("animated short: silent gag, then credits", SHORT,
             [(420, 423), (455, 459)], [(409, 445)], 455, (455, 459),
             "the gag is a dark scene"),
    Timeline("animated short: quiet credits", SHORT,
             [(440, 442.5)], [(441, 480)], 440, (440, 480),
             "the silence carries the end"),
    Timeline("22 min: credits squeezed over the preview", EP22,
             [(1258, 1260.5), (1316, 1320)], [(1257, 1261)], 1258, (1257, 1261),
             "the fade with its pause is the longest"),
    Timeline("22 min: the same, with a fingerprint match", EP22,
             [], [(1257, 1261)], 1258, (1257, 1320),
             "the match, its start moved by the pause", match_from=1258),
    Timeline("22 min: fade, quiet theme ending before 93 %", EP22,
             [(1190, 1192.5), (1316, 1320)], [(1191, 1226)], 1190, (1316, 1320),
             WRONG + "the silence ends before 93 %: the fade is a dark scene"),
    Timeline("45 min: black card, preview", EP45,
             [(2580, 2583), (2695, 2700)], [(2579, 2582)], 2580, (2695, 2700),
             WRONG + "the black after the preview is longer than the card"),
    Timeline("45 min: silent ending past 93 %, loud dense credits", EP45,
             [(2470, 2473), (2600, 2603)], [(2440, 2560)], 2600, (2470, 2473),
             WRONG + "a silence that ends past 93 % reads as that of quiet credits"),
    Timeline("two episodes in one file, a dark silent scene in the second", TWO,
             [(2320, 2324), (2600, 2603)], [(2300, 2350)], 2600, (2600, 2603),
             "the silent scene is a dark scene"),
    Timeline("concert: blackouts with applause, roll", CONCERT,
             [(5500, 5506), (5700, 5704), (5850, 5990)], [], 5850, (5850, 5990),
             "the roll is the longest black"),
    Timeline("documentary: silent text boards past 93 %, dense roll", DOC,
             [(5100, 5160), (5200, 5203)], [(5100, 5160)], 5200, (5100, 5160),
             WRONG + "boards in a silence past 93 % read as quiet credits"),
    Timeline("documentary: silent text boards before 93 %", DOC,
             [(4900, 4960), (5200, 5203)], [(4900, 4960)], 5200, (5200, 5203),
             "the boards are a dark scene"),
    Timeline("silent last scene, fade, quiet credits", FILM,
             [(6780, 6783)], [(6740, 7200)], 6780, (6780, 7200),
             "starts at the fade, not with the silence; the silence carries the end"),
    Timeline("quiet credits, one loud passage, a late black", FILM,
             [(6780, 6783), (7150, 7154)], [(6779, 6840), (6900, 7200)], 6780, (7150, 7200),
             WRONG + "the loud passage parts them: the later silence is the longer"),
    Timeline("quiet epilogue with a fade, roll in two parts over one pause", FILM,
             [(6720, 6723), (6900, 6960), (6970, 7040)], [(6700, 6800), (6955, 6975)],
             6900, (6900, 7040),
             "the pause joins the two parts into one roll, longer than the epilogue"),
    Timeline("22 min: fade, quiet credits to the end", EP22,
             [(1260, 1262.5)], [(1261, 1320)], 1260, (1260, 1320),
             "the silence carries the end"),
    Timeline("45 min: fade, quiet credits to the end", EP45,
             [(2580, 2582.2)], [(2581, 2700)], 2580, (2580, 2700),
             "the silence carries the end"),
]


def _signals(windows: list[Window], source: str, confidence: float) -> list[dict]:
    return [{"kind": "credits", "startMs": int(start * 1000), "endMs": int(end * 1000),
             "source": source, "confidence": confidence, "label": None}
            for start, end in windows]


@pytest.mark.parametrize("line", TIMELINES, ids=[line.name for line in TIMELINES])
def test_the_credits_of_a_timeline(line: Timeline) -> None:
    match = [] if line.match_from is None else [(line.match_from, line.runtime_s)]
    found = [_signals(line.black, "blackframe", 0.70), _signals(line.silent, "silence", 0.40),
             _signals(match, "chromaprint", 0.80)]
    marker = None if line.marker is None else tuple(int(t * 1000) for t in line.marker)
    assert [(s["startMs"], s["endMs"])
            for s in merge(found, duration_ms=line.runtime_s * 1000)
            if s["kind"] == "credits"] == ([] if marker is None else [marker])


@pytest.mark.parametrize("line", TIMELINES, ids=[line.name for line in TIMELINES])
def test_a_marker_far_from_the_truth_is_noted_as_wrong(line: Timeline) -> None:
    off = line.marker is None or abs(line.marker[0] - line.truth) > 10
    assert line.note.startswith(WRONG) == off
