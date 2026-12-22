"""Combine signals from individual detectors into the final segment list
that gets uploaded to katalog. Operates on the TIDB-aligned skippable
kinds (intro / recap / credits / preview); file-internal chapter atoms
go straight to ItemChapters and skip this stage entirely — see
migration 018 for the split rationale.

Responsibility:
  Merge overlapping segments of the same kind; we keep one segment whose
  confidence is the *max* of the inputs (boosted slightly when two
  independent sources agree).

  Give a title at most one segment of a kind: the one of the source that
  is trusted most (SOURCE_PRIORITY), the longest of that source's, a black
  window counted with its pauses and the silence of quiet credits
  (_ranked_length). Black windows such a silence connects are one candidate,
  which ends with the silence where that reaches the title's end (_joined).

  Take a silence for what it is, a pause: alone it is no segment, however
  long. One at a boundary another pipeline found supports it, and moves it
  by a few seconds at most (_with_pauses). A long one with the sound back
  well before the end is a quiet scene, and a black window in it a dark
  scene, not where the credits start (_dark_scene).

  Keep intros and recaps a plausible length (SPAN_MS, MAX_RUNTIME_SHARE).
  A candidate too long to be one is dropped before it can stretch the
  candidates it overlaps, no merge makes one longer than that, and the
  segment a kind ends up with is one of a plausible length: the next
  candidate when the best one isn't. Nothing is trimmed to fit. A
  chapter's candidate is where its kind starts: too long, it takes its end
  from another pipeline's candidate near that start, or is dropped too
  (see _bounded).
"""

from __future__ import annotations

import structlog

log = structlog.get_logger(__name__)

AGREEMENT_BONUS = 0.10
# The order of trust. `silence` has no place in it: it gives no segment.
SOURCE_PRIORITY = {
    # `tidb` is community-curated, verified-by-humans data straight
    # from theintrodb.org. Always outranks our local detectors and
    # outranks `manual` too — if a contributor has already labelled
    # the boundary, take it. (Operators can still override by deleting
    # the tidb row and adding a manual one.)
    "tidb": 10,
    "manual": 6,
    # `chapter` here is the ffprobe chapter detector emitting a labelled
    # intro/credits/recap derived from a chapter atom title — the atoms
    # themselves no longer flow through this fuser. The labelled cases
    # are high-signal (the encoder explicitly named the boundary) and
    # rank just under manual. The title is; the range, which runs to the
    # next chapter mark, isn't always (see _bounded).
    "chapter": 5,
    "chromaprint": 4,
    "whisper": 3,
    "subtitle": 3,
    "blackframe": 2,
    "transnet": 2,
}

# The shortest and the longest an intro and a recap can be, in ms. The
# longest title sequences run about two minutes, and the pipelines already
# draw the line at 3: the subtitle pipeline takes a longer stretch without
# dialogue for a cold open, not an intro, and chromaprint a match that
# starts later for a recurring scene, not the title. A recap varies more
# (a season opener's runs a few minutes), so it gets up to 5. Under 10 s a
# skip button is gone before it can be pressed, and what a detector finds
# that short is a pause or a sting, not a segment.
SPAN_MS = {
    "intro": (10_000, 180_000),
    "recap": (10_000, 300_000),
}
# Nor is either more than a quarter of the runtime, which is the tighter
# bound in a short episode (under 12 min for an intro, under 20 min for a
# recap). Without a runtime, SPAN_MS alone bounds them.
MAX_RUNTIME_SHARE = 0.25
# Silence and black-frame windows mark a boundary, where a segment may
# start or end, rather than a segment of their own.
BOUNDARY_SOURCES = ("silence", "blackframe")
# A segment that starts within this of a chapter's start agrees with the
# chapter on where its kind starts: a detector's start can be off by a few
# seconds (a logo card, a fade-in).
NEAR_START_MS = 10_000
# The most a silence moves a boundary: what a detector's start can be off by.
# Under SPAN_MS's 10 s a stretch is a pause, not a segment, so a silence that
# reaches further from the boundary is about something else than it.
PAUSE_REACH_MS = NEAR_START_MS
# The sources whose boundaries a silence moves. The others' are a time a
# person gave (tidb, manual) or where the dialogue says it is (subtitle).
MOVED_BY_PAUSES = ("chapter", "chromaprint", "blackframe")
# A silence longer than this is a quiet scene, no pause: the length from
# which the subtitle pipeline takes a stretch without dialogue for more than
# a pause (INTRO_MIN_GAP_MS).
QUIET_SCENE_MS = 30_000
# A quiet scene has its sound back well before the end: a long silence that
# runs to this share of the runtime or past it may well be that of quiet
# credits, with their music, a jingle or a last scene after it. The 7 % that
# are left are ten minutes of a film of 2:20 and a minute and a half of an
# episode of 22 minutes.
SOUND_BACK_SHARE = 0.93


def merge(signals: list[list[dict]], duration_ms: int | None = None) -> list[dict]:
    """The pipelines' signals fused into the segments to upload: at most one
    per skippable kind, none of them a silence's. `duration_ms`, the item's
    runtime when it is known, bounds intros and recaps further
    (MAX_RUNTIME_SHARE)."""
    found = [s for group in signals for s in group]
    silences = [s for s in found if s["source"] == "silence"]
    # (a coarse chapter's end may be a pause, so the silences are bounded too)
    flat = [s for s in _bounded(found, duration_ms)
            if s["source"] != "silence" and not _dark_scene(s, silences, duration_ms)]
    flat.sort(key=lambda s: (s["kind"], s["startMs"]))
    merged: list[dict] = []
    for seg in flat:
        prev = merged[-1] if merged else None
        same_kind = prev is not None and prev["kind"] == seg["kind"]
        overlap   = prev is not None and seg["startMs"] < prev["endMs"]
        # A merge that would make an intro or a recap too long to be one
        # isn't made: the two stay apart, and the pick below takes one.
        if same_kind and overlap and _fits(prev, seg, duration_ms):
            prev["endMs"] = max(prev["endMs"], seg["endMs"])
            # Two different sources agreeing on the same kind range is stronger
            # evidence than either alone. Pick the higher-priority source as
            # the canonical one and bump confidence.
            if seg["source"] != prev["source"]:
                if SOURCE_PRIORITY.get(seg["source"], 0) > SOURCE_PRIORITY.get(prev["source"], 0):
                    prev["source"] = seg["source"]
                boosted = max(prev["confidence"], seg["confidence"]) + AGREEMENT_BONUS
                prev["confidence"] = min(0.99, boosted)
            else:
                prev["confidence"] = max(prev["confidence"], seg["confidence"])
            if seg.get("label") and not prev.get("label"):
                prev["label"] = seg["label"]
            continue
        merged.append(dict(seg))

    merged = [_with_pauses(s, silences, duration_ms) for s in merged]
    merged = _joined(merged, silences, duration_ms)

    # Collapse intro / credits / recap / preview to a single canonical
    # segment per kind. Multiple non-overlapping blackframe windows in the
    # tail were each emitting their own "credits" tick on the scrub bar —
    # visually distracting and not what the user wants. Keep the segment
    # from the highest-priority source per kind (so a chromaprint credit
    # roll beats a black window), using the longest segment from that
    # source if multiple exist (_ranked_length). An intro or a recap must
    # be a plausible length (SPAN_MS) to be kept.
    canonical_kinds = ("intro", "recap", "credits", "preview")
    canonical = [s for s in merged if s["kind"] not in canonical_kinds]
    for kind in canonical_kinds:
        candidates = [s for s in merged if s["kind"] == kind and _plausible(s, duration_ms)]
        if not candidates:
            continue
        candidates.sort(
            key=lambda s: (
                -SOURCE_PRIORITY.get(s["source"], 0),
                -_ranked_length(s, silences, duration_ms),
            )
        )
        canonical.append(candidates[0])
    merged = canonical

    return sorted(merged, key=lambda s: s["startMs"])


def _span(kind: str, duration_ms: int | None) -> tuple[int, int] | None:
    """The shortest and the longest a segment of `kind` can be, in ms, or
    None for a kind without bounds (credits, preview)."""
    span = SPAN_MS.get(kind)
    if span is None:
        return None
    shortest, longest = span
    if duration_ms is not None and duration_ms > 0:
        longest = min(longest, int(duration_ms * MAX_RUNTIME_SHARE))
    return shortest, longest


def _too_long(seg: dict, duration_ms: int | None) -> bool:
    span = _span(seg["kind"], duration_ms)
    return span is not None and seg["endMs"] - seg["startMs"] > span[1]


def _plausible(seg: dict, duration_ms: int | None) -> bool:
    span = _span(seg["kind"], duration_ms)
    return span is None or span[0] <= seg["endMs"] - seg["startMs"] <= span[1]


def _fits(prev: dict, seg: dict, duration_ms: int | None) -> bool:
    """Whether `prev` merged with `seg` (which starts no earlier) is still
    short enough for its kind."""
    span = _span(prev["kind"], duration_ms)
    return span is None or max(prev["endMs"], seg["endMs"]) - prev["startMs"] <= span[1]


def _overlap(a: dict, b: dict) -> bool:
    return a["kind"] == b["kind"] and a["startMs"] < b["endMs"] and b["startMs"] < a["endMs"]


def _back_by(duration_ms: int) -> int:
    """Before when the sound has to be back for a long silence to be a quiet
    scene's (SOUND_BACK_SHARE), in ms."""
    return int(duration_ms * SOUND_BACK_SHARE)


def _dark_scene(seg: dict, silences: list[dict], duration_ms: int | None) -> bool:
    """Whether `seg` is a black window in a quiet scene (QUIET_SCENE_MS): a
    dark scene, or the dark of one, after which the film goes on. Black that
    starts well before the silence, or stays well after it, is more than
    that scene's: a roll on black, with its music. A silence that doesn't
    end before SOUND_BACK_SHARE of the runtime is no scene's (quiet
    credits), and without a runtime none can be told to be one."""
    if seg["source"] != "blackframe" or duration_ms is None:
        return False
    back_by = _back_by(duration_ms)
    for quiet in silences:
        if (quiet["endMs"] - quiet["startMs"] > QUIET_SCENE_MS and quiet["endMs"] < back_by
                and _overlap(seg, quiet)
                and seg["startMs"] >= quiet["startMs"] - PAUSE_REACH_MS
                and seg["endMs"] <= quiet["endMs"] + PAUSE_REACH_MS):
            log.info("fuser.dark_scene", start_ms=seg["startMs"], end_ms=seg["endMs"],
                     silence_ms=quiet["endMs"] - quiet["startMs"])
            return True
    return False


def _pauses(seg: dict, silences: list[dict]) -> list[dict]:
    """The silences over `seg` that are short enough to be pauses."""
    return [p for p in silences
            if p["endMs"] - p["startMs"] <= QUIET_SCENE_MS and _overlap(seg, p)]


def _counted(seg: dict, silences: list[dict], duration_ms: int | None) -> list[dict]:
    """The silences over the black window `seg` that are part of what it
    marks: its pauses, and those that don't end before SOUND_BACK_SHARE of a
    known runtime (quiet credits). A quiet scene's is not."""
    counted = _pauses(seg, silences)
    if duration_ms is not None:
        back_by = _back_by(duration_ms)
        counted += [s for s in silences if s["endMs"] >= back_by and _overlap(seg, s)]
    return counted


def _joined(segs: list[dict], silences: list[dict], duration_ms: int | None) -> list[dict]:
    """`segs`, by kind and start, with the black windows of the credits that a
    counted silence connects made one candidate, from the first one's start
    to the last one's end: a quiet roll is black, fades and pictures in turn,
    and no single window of it is the credits. A counted silence that reaches
    the title's end (to within NEAR_START_MS) takes the candidate's end with
    it: the credits run that far, not only as long as the fade."""
    out: list[dict] = []
    roll, reach = None, 0  # the candidate being joined, and how far it and its silences go
    for seg in segs:
        if seg["source"] != "blackframe" or seg["kind"] != "credits":
            out.append(seg)
            continue
        covering = [seg, *_counted(seg, silences, duration_ms)]
        start = min(s["startMs"] for s in covering)
        end = max(s["endMs"] for s in covering)
        if duration_ms is not None and end >= duration_ms - NEAR_START_MS:
            seg = {**seg, "endMs": end}
        if roll is not None and start < reach:
            roll["endMs"] = max(roll["endMs"], seg["endMs"])
            roll["confidence"] = max(roll["confidence"], seg["confidence"])
            reach = max(reach, end)
        else:
            roll, reach = dict(seg), end
            out.append(roll)
    return out


def _ranked_length(seg: dict, silences: list[dict], duration_ms: int | None) -> int:
    """The length `seg` is ranked by among those of its source. A black
    window counts from the first to the last moment it or a silence that is
    part of it (_counted) covers: at a fade the picture can be back long
    before the sound, and another black window isn't to win for that."""
    covering = [seg]
    if seg["source"] == "blackframe":
        covering += _counted(seg, silences, duration_ms)
    return max(s["endMs"] for s in covering) - min(s["startMs"] for s in covering)


def _with_pauses(seg: dict, silences: list[dict], duration_ms: int | None) -> dict:
    """`seg` with what the pauses at its boundaries say of them. A pause
    that overlaps it within PAUSE_REACH_MS of its start or its end agrees
    with it (AGREEMENT_BONUS, once), and one that runs over a boundary by no
    more than that moves the boundary to its own. A move that would make an
    intro or a recap too long to be one isn't made."""
    if seg["source"] not in MOVED_BY_PAUSES:
        return seg
    start, end = seg["startMs"], seg["endMs"]
    pauses = [p for p in _pauses(seg, silences)
              if p["startMs"] <= start + PAUSE_REACH_MS or p["endMs"] >= end - PAUSE_REACH_MS]
    if not pauses:
        return seg
    moved = {
        **seg,
        "startMs": min([start, *(p["startMs"] for p in pauses
                                 if p["startMs"] >= start - PAUSE_REACH_MS)]),
        "endMs": max([end, *(p["endMs"] for p in pauses if p["endMs"] <= end + PAUSE_REACH_MS)]),
        "confidence": max(seg["confidence"], min(0.99, seg["confidence"] + AGREEMENT_BONUS)),
    }
    if _too_long(moved, duration_ms):
        moved["startMs"], moved["endMs"] = start, end
    return moved


def _bounded(flat: list[dict], duration_ms: int | None) -> list[dict]:
    """`flat` without the intros and recaps too long to be one, which would
    otherwise stretch every candidate they overlap.

    A chapter titled as an intro or a recap says where that segment
    starts, but its range runs to the next chapter mark: in a file with
    coarse chapters, the end credits. Too long, it is kept as that start,
    with the end of another pipeline's candidate near it (_chapter_end),
    and dropped when there is none."""
    fitting = [s for s in flat if not _too_long(s, duration_ms)]
    out: list[dict] = []
    for seg in flat:
        if not _too_long(seg, duration_ms):
            out.append(seg)
            continue
        end = _chapter_end(seg, fitting, duration_ms) if seg["source"] == "chapter" else None
        if end is None:
            log.info("fuser.too_long", kind=seg["kind"], source=seg["source"],
                     start_ms=seg["startMs"], end_ms=seg["endMs"])
            continue
        log.info("fuser.chapter_end", kind=seg["kind"], label=seg.get("label"),
                 start_ms=seg["startMs"], end_ms=end["endMs"], end_source=end["source"])
        out.append({**seg, "endMs": end["endMs"], "confidence": end["confidence"]})
    return out


def _chapter_end(chapter: dict, candidates: list[dict], duration_ms: int | None) -> dict | None:
    """The candidate whose end ends the intro or recap `chapter` starts, or
    None. Of the other pipelines' candidates of its kind within reach of
    the chapter's start (where it could still run, SPAN_MS):

      * a segment that starts near the chapter (NEAR_START_MS) and ends a
        plausible length after it, from the highest-priority source, and
        the earliest end of those. When segments are within reach but
        none is such, they put the segment where the chapter doesn't,
        and the chapter gives way to them;
      * when there is no segment within reach, the first boundary window
        (BOUNDARY_SOURCES) to end a plausible length after the start: the
        pause after an intro, where the episode starts."""
    kind, start = chapter["kind"], chapter["startMs"]
    span = _span(kind, duration_ms)
    if span is None:
        return None
    earliest, latest = start + span[0], start + span[1]
    reach = [c for c in candidates
             if c["kind"] == kind and c["source"] != "chapter"
             and c["startMs"] < latest and c["endMs"] > start]
    segments = [c for c in reach if c["source"] not in BOUNDARY_SOURCES]
    if segments:
        ends = [c for c in segments
                if abs(c["startMs"] - start) <= NEAR_START_MS
                and earliest <= c["endMs"] <= latest]
        return min(ends, key=lambda c: (-SOURCE_PRIORITY.get(c["source"], 0), c["endMs"]),
                   default=None)
    pauses = [c for c in reach if earliest <= c["endMs"] <= latest]
    return min(pauses, key=lambda c: c["endMs"], default=None)
