"""The scan of every packet of an original's picture for closed captions.

The windows of a captions read are samples, and HEVC's decoder doesn't export
every caption a packet may carry: "none" is told only where the windows show
none and a scan of every packet shows none too (the caption-window plan's
rule). The scan reads every byte of the original, three times: its packets,
copied by the pipeline's ffmpeg 7.1 and none decoded, searched for the
signatures of its codec; the same packets as its ffprobe lists them, which has
to see as many, of as many bytes; then the whole file's sha256, where the film
ends in it, its chapters and what its first frame says of its light. So it is
made only for an original the catalog asks it of, never with an ordinary read.

`scan` runs it in a process of its own (scan_child), so the worker's threads
do no work for it, and one that hangs on a disk hangs there alone. It is
bounded as the plan bounds it: one thread, 1,280 MiB of address space and
7,200 s of CPU a process, ended where nothing gets on for 120 s, and after
21,600 s as a whole. Whatever ends it early, a scan that is not complete says
so, and why: it never says "none"."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import structlog

from ..libv2_records import CAPTION_SCAN
from . import captions

log = structlog.get_logger(__name__)

# The ffmpeg a scan runs where CAPTIONS_FFMPEG names none: the image's copy of
# the pipeline's 7.1 build, beside its ffprobe. Never the PATH's.
DEFAULT_FFMPEG = "/opt/ffmpeg-7.1/bin/ffmpeg"
# The codecs whose signature the plan knows, and its bounds of a scan.
CODECS = tuple(CAPTION_SCAN["codecs"])
STALL_S = float(CAPTION_SCAN["bounds"]["stallS"])
TIMEOUT_S = float(CAPTION_SCAN["bounds"]["timeoutS"])
# How often the scan's process is looked at: how soon a stop ends it.
POLL_S = 0.2
_SRC = str(Path(__file__).resolve().parents[2])


@dataclass
class PacketScan:
    """What a scan found: its record, as the plan has it (record: {form, codec,
    complete, captions, ...}; None where not a packet was read, or it was
    ended), what it was made of by the probe of the very file it read (of:
    {container, stream, streams}), that file's identity (identity: device,
    inode, size, time, qh1, ctime), and why it is not complete (error), where
    it isn't: ended for its time (timed_out), stopped (interrupted), for the
    disk (storage), or as the file was another after it (changed)."""

    record: dict[str, Any] | None = None
    of: dict[str, Any] | None = None
    identity: tuple | None = None
    error: str | None = None
    timed_out: bool = False
    interrupted: bool = False
    storage: bool = False
    changed: bool = False
    seconds: float = 0.0


def ffmpeg_path() -> str:
    """The ffmpeg a scan runs: CAPTIONS_FFMPEG, else DEFAULT_FFMPEG."""
    return os.environ.get("CAPTIONS_FFMPEG") or DEFAULT_FFMPEG


def refusal(ffmpeg: str) -> str | None:
    """Why no scan is made with the ffmpeg at this path: it is not the 7.1
    release. None where it is."""
    return captions.probe(ffmpeg, "ffmpeg").refusal()


def scan(
    path: str,
    *,
    ffprobe: str,
    ffmpeg: str,
    timeout: float | None = None,
    stop: Callable[[], bool] | None = None,
) -> PacketScan:
    """Scan every packet of the original at path with the ffprobe and the
    ffmpeg at these paths, no longer than timeout (at most the plan's
    TIMEOUT_S), ended at once where stop() says so."""
    limit = TIMEOUT_S if timeout is None else min(timeout, TIMEOUT_S)
    t0 = time.monotonic()
    env = dict(os.environ)
    env["PYTHONPATH"] = _SRC + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    done = PacketScan()
    try:
        p = subprocess.Popen(
            [sys.executable, "-m", "analyzer.pipelines.scan_child", path, ffprobe, ffmpeg],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env,
            start_new_session=True,  # ended with whatever it started
        )  # fmt: skip
    except OSError as e:
        done.error = f"the scan could not start: {e}"
        return done
    moved, last, said = [t0], [None], [b""]

    def answers() -> None:
        for line in p.stdout:  # type: ignore[union-attr]
            moved[0], last[0] = time.monotonic(), line

    def errors() -> None:
        for line in p.stderr:  # type: ignore[union-attr]
            said[0] = (said[0] + line)[-2000:]

    readers = [threading.Thread(target=f, daemon=True) for f in (answers, errors)]
    for r in readers:
        r.start()
    while True:
        try:
            if p.wait(timeout=POLL_S) != 0:
                _end(p)  # it broke: what it had started goes with it
            break
        except subprocess.TimeoutExpired:
            now = time.monotonic()
        if stop is not None and stop():
            done.interrupted, done.error = True, "the scan was stopped"
        elif now - t0 >= limit:
            done.timed_out, done.error = True, f"the scan was not done after {limit:g} s"
        elif now - moved[0] >= STALL_S:
            done.timed_out = done.storage = True  # what a disk that hangs looks like
            done.error = f"the scan read nothing for {STALL_S:g} s"
        else:
            continue
        _end(p)
        break
    for r in readers:
        r.join(timeout=5)
    done.seconds = time.monotonic() - t0
    if done.error is None:
        _answer(done, last[0], p.returncode, said[0])
    log.info("captions.scan", path=path, scan=done.record, of=done.of, error=done.error,
             seconds=round(done.seconds, 1))  # fmt: skip
    return done


def _end(p: subprocess.Popen) -> None:
    """End a scan's process and what it started. One the kernel can't end (it
    waits on a disk) is left behind, never waited for."""
    try:
        os.killpg(p.pid, signal.SIGKILL)
    except OSError:  # nothing of it is left, or it can't be reached so
        p.kill()
    try:
        p.wait(timeout=5)
    except subprocess.TimeoutExpired:
        log.warning("captions.scan_unkilled", pid=p.pid)


def _answer(done: PacketScan, line: bytes | None, code: int | None, said: bytes) -> None:
    """The answer of a scan's process into done: its last line, whole."""
    try:
        body = json.loads(line or b"")
    except ValueError:
        body = None
    if code != 0 or not isinstance(body, dict) or "scan" not in body:
        tail = " ".join(said.decode("utf-8", "replace").split())[-200:] or "it said nothing"
        done.error = f"the scan ended without an answer (exit {code}): {tail}"
        return
    done.record, done.of = body["scan"], body["of"]
    done.identity = tuple(body["identity"]) if body["identity"] else None
    done.error, done.storage, done.changed = body["error"], body["storage"], body["changed"]
