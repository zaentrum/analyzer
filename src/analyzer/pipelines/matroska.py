"""Whether a Matroska file holds the whole of what it says it is.

A Matroska file is an EBML header and a segment, and the segment states its
own size in bytes, so a file that was cut short is shorter than it says.
Nothing of the segment is read."""

from __future__ import annotations

import os
from typing import BinaryIO

EBML, SEGMENT, VOID = 0x1A45DFA3, 0x18538067, 0xEC
# How many elements are read for the segment: the header, padding, the segment.
ELEMENTS = 8
UNKNOWN = -1  # an element that states no size (a file written to a stream)


def missing(path: str) -> str | None:
    """Why the file at path isn't shown to hold its whole segment; None where
    it does. OSError where it can't be read."""
    size = os.path.getsize(path)
    with open(path, "rb") as f:
        at = 0
        for n in range(ELEMENTS):
            f.seek(at)
            ident = _number(f, 4, marked=True)
            length = None if ident is None else _number(f, 8, marked=False)
            if length is None or (n == 0) != (ident == EBML):
                break
            if ident == SEGMENT:
                if length == UNKNOWN:
                    return "its segment states no size in bytes"
                ends = f.tell() + length
                if ends > size:
                    return (
                        f"its segment ends at byte {ends} by its own count, the file at "
                        f"{size}: it is cut short"
                    )
                return None
            if ident not in (EBML, VOID) or length == UNKNOWN:
                break
            at = f.tell() + length
    return "it holds no segment where a Matroska file has one"


def _number(f: BinaryIO, longest: int, *, marked: bool) -> int | None:
    """An EBML number at f's place: an element's ID (marked: its length marker
    kept) or its size (UNKNOWN: every bit of it set). None where there is none."""
    first = f.read(1)
    if not first or not first[0]:
        return None
    width = 9 - first[0].bit_length()
    if width > longest:
        return None
    rest = f.read(width - 1)
    if len(rest) != width - 1:
        return None
    value = int.from_bytes(first + rest, "big")
    if marked:
        return value
    every = (1 << (7 * width)) - 1
    return UNKNOWN if value & every == every else value & every
