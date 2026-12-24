"""The scan of every packet as the catalog asks for it: only where the item says
so, held while it runs, one at a time, given back or reported as the README's
contract has it; and nothing of it on the wire of a catalog that knows none."""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
from captions_fake import FakeProbe, Video

from analyzer import captions_backfill, media
from analyzer.katalog import KatalogClient
from analyzer.pipelines import captions, scan

RECORD = {"form": 4, "codec": "h264", "complete": True, "captions": False, "packets": 15000}
OF = {"container": "matroska,webm", "stream": 0, "streams": 1}
FFMPEG_715 = "ffmpeg version n7.1.5-12-g1fdbca85aa-20260731 Copyright (c) 2000-2025"


class Catalog:
    """The catalog on the wire: the items it hands out, in turn; every request
    it was sent; what it answers a PUT, by its kind."""

    def __init__(self, *items: dict[str, Any], deadline: str | None = None) -> None:
        self.items, self.deadline = list(items), deadline
        self.claims: list[dict] = []
        self.puts: list[tuple[str, dict]] = []
        self.answers: dict[str, list[int | Exception]] = {}

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/token":
            return httpx.Response(200, json={"access_token": "t", "expires_in": 300})
        body = json.loads(request.content)
        if request.url.path == "/api/captions/claim":
            self.claims.append(body)
            items = [self.items.pop(0)] if self.items else []
            return httpx.Response(200, json={"items": items, "deadline": self.deadline})
        kind = next(k for k in ("original", "released", "scanning") if k in body)
        self.puts.append((kind, body))
        queue = self.answers.get(kind) or [200]
        answer = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(answer, Exception):
            raise answer
        return httpx.Response(answer, json={})

    def kinds(self) -> list[str]:
        return [k for k, _ in self.puts]

    @property
    def given_back(self) -> list[tuple[str, int | None]]:
        """Why each original given back was, and the seconds it ran."""
        given = [b for k, b in self.puts if k == "released"]
        assert all(set(b) <= {"token", "released", "reason", "seconds"} for b in given)
        return [(b["reason"], b.get("seconds")) for b in given]

    @property
    def reported(self) -> dict[str, Any]:
        [body] = [b["original"] for k, b in self.puts if k == "original"]
        return body


class Scanner:
    """scan.scan in its place: what it answers, in turn, and how it was asked.
    during runs while it scans, with the stop it was given."""

    def __init__(self, monkeypatch) -> None:
        self.asked: list[dict] = []
        self.answers: list[scan.PacketScan] = []
        self.during: Any = None
        monkeypatch.setattr(scan, "scan", self)

    def __call__(self, path: str, **how: Any) -> scan.PacketScan:
        self.asked.append({"path": path, **how})
        if self.during is not None:
            self.during(how["stop"])
        if how["stop"]():
            return scan.PacketScan(interrupted=True, error="the scan was stopped")
        if self.answers:
            return self.answers.pop(0)
        return scan.PacketScan(record=dict(RECORD), of=dict(OF), identity=captions.identity(path))


@pytest.fixture
def original(tmp_path: Path) -> Path:
    p = tmp_path / "Film (2024).mkv"
    with p.open("wb") as f:
        f.truncate(600 * 25 * 20_000)
    return p


@pytest.fixture
def scanner(monkeypatch) -> Scanner:
    return Scanner(monkeypatch)


@pytest.fixture
def ffmpeg(tmp_path: Path) -> str:
    path = tmp_path / "ffmpeg"
    path.write_text(f"#!/bin/sh\necho '{FFMPEG_715}'\n")
    path.chmod(0o755)
    return str(path)


def worker(
    catalog: Catalog, ff: FakeProbe, ffmpeg: str, stop: threading.Event | None = None
) -> captions_backfill.CaptionsBackfill:
    client = KatalogClient("http://catalog.test", "http://catalog.test/token", "w", "not-a-secret")
    client._http = httpx.Client(transport=httpx.MockTransport(catalog))
    return captions_backfill.CaptionsBackfill(
        client, stop or threading.Event(), "analyzer-0", ffprobe=str(ff.path), ffmpeg=ffmpeg
    )


def item(path: Path, token: str = "t1", **more: Any) -> dict[str, Any]:
    return {"sourceId": "s1", "itemId": "m1", "path": str(path), "packets": 48, "token": token,
            "durationMs": 600_000, **more}  # fmt: skip


SCAN = {"scan": True}


# ------------------------------------------------- only where it is asked


def test_a_catalog_that_knows_no_scan_is_never_sent_any_of_it(
    fake_ffprobe, original, scanner, ffmpeg
) -> None:
    # nothing but true asks for one
    asks = ({}, {"scan": False}, {"scan": "true"}, {"scan": 1})
    items = [item(original, f"t{n}", **more) for n, more in enumerate(asks)]
    catalog = Catalog(*items)
    w = worker(catalog, fake_ffprobe(), ffmpeg)
    for _ in items:
        w.claim_once()
    assert scanner.asked == []
    assert catalog.kinds() == ["original"] * 4  # no word that it goes on
    assert not any("scan" in key for _, body in catalog.puts for key in body["original"])
    # the claim says what it can do, in a key such a catalog doesn't read
    assert catalog.claims[0] == {"worker": "analyzer-0", "limit": 1, "scan": True}


def test_a_scan_asked_for_is_reported_beside_the_windows(
    fake_ffprobe, original, scanner, ffmpeg
) -> None:
    catalog = Catalog(item(original, **SCAN))
    worker(catalog, fake_ffprobe(), ffmpeg).claim_once()
    [how] = scanner.asked
    assert how["path"] == str(original) and how["ffmpeg"] == ffmpeg
    assert how["timeout"] == scan.TIMEOUT_S  # no deadline: the plan's own time
    assert catalog.kinds() == ["scanning", "original"]
    assert catalog.puts[0][1] == {"token": "t1", "scanning": True}
    r = catalog.reported
    assert (r["scan"], r["scanOf"]) == (RECORD, OF) and "scanError" not in r
    assert len(r["captionWindows"]) == 6 and "captionsKnown" not in r
    assert (r["sizeBytes"], r["qh1"]) == (original.stat().st_size, captions.identity(original)[4])


def test_hevc_s_windows_leave_it_to_the_scan(fake_ffprobe, original, scanner, ffmpeg) -> None:
    hevc = [{"index": 0, "codec_type": "video", "codec_name": "hevc", "height": 1080}]
    catalog = Catalog(item(original, **SCAN))
    worker(catalog, fake_ffprobe(video=Video(streams=hevc)), ffmpeg).claim_once()
    r = catalog.reported
    assert r["scan"] == RECORD and r["captionsKnown"] is False  # the windows' word, as ever


@pytest.mark.parametrize("video", [
    Video(captions=[[0, 600]]),
    Video(streams=[{"index": 0, "codec_type": "video", "codec_name": "vc1", "height": 1080}]),
    Video(said={"decode": "[h264 @ 0x0] error while decoding\n"}),
    Video(streams=[{"index": 0, "codec_type": "video", "codec_name": "h264", "height": 1080},
                   {"index": 1, "codec_type": "subtitle", "codec_name": "eia_608"}]),
], ids=["captions", "off the lists", "a failed window", "a caption track"])  # fmt: skip
def test_what_the_windows_tell_already_is_not_scanned(
    fake_ffprobe, original, scanner, ffmpeg, video
) -> None:
    catalog = Catalog(item(original, **SCAN))
    worker(catalog, fake_ffprobe(video=video), ffmpeg).claim_once()
    assert scanner.asked == [] and "scan" not in catalog.reported


def test_a_worker_without_the_pipeline_s_ffmpeg_asks_for_no_scan(
    fake_ffprobe, original, scanner
) -> None:
    catalog = Catalog(item(original), item(original, "t2", **SCAN))
    w = worker(catalog, fake_ffprobe(), "/nowhere/ffmpeg")
    w.claim_once()
    assert catalog.claims == [{"worker": "analyzer-0", "limit": 1}]
    assert catalog.kinds() == ["original"]  # its ordinary reads go on
    w.claim_once()  # and one handed to it all the same is given back, unread
    assert catalog.kinds() == ["original", "released"] and scanner.asked == []
    assert catalog.given_back == [("stopping", None)]


def test_a_read_that_names_no_file_is_not_scanned(
    fake_ffprobe, original, scanner, ffmpeg, monkeypatch
) -> None:
    """What the scan read could not be held to it."""
    real = captions.read

    def read(*args: Any, **how: Any) -> captions.CaptionsRead:
        r = real(*args, **how)
        r.identity = None
        return r

    monkeypatch.setattr(captions, "read", read)
    catalog = Catalog(item(original, **SCAN))
    worker(catalog, fake_ffprobe(), ffmpeg).claim_once()
    assert scanner.asked == [] and "scan" not in catalog.reported


# ------------------------------------------------------ held while it runs


def test_a_scan_is_held_while_it_runs_and_no_longer(
    fake_ffprobe, original, scanner, ffmpeg, monkeypatch
) -> None:
    monkeypatch.setattr(captions_backfill, "HOLD_S", 0.1)
    scanner.during = lambda stop: time.sleep(0.75)
    catalog = Catalog(item(original, **SCAN))
    # a catalog that is away, slow or refuses otherwise ends nothing
    catalog.answers["scanning"] = [200, httpx.ConnectError("away"), 503, 400, 200]
    worker(catalog, fake_ffprobe(), ffmpeg).claim_once()
    kinds = catalog.kinds()
    assert kinds[-1] == "original" and kinds.count("scanning") >= 5
    time.sleep(0.4)
    assert catalog.kinds() == kinds


@pytest.mark.parametrize("status", [404, 409, 410])
def test_a_claim_that_is_lost_ends_the_scan_and_reports_nothing(
    fake_ffprobe, original, scanner, ffmpeg, monkeypatch, status
) -> None:
    monkeypatch.setattr(captions_backfill, "HOLD_S", 0.2)
    ended = []

    def during(stop: Any) -> None:
        t0 = time.monotonic()
        while not stop() and time.monotonic() - t0 < 10:
            time.sleep(0.02)
        ended.append(time.monotonic() - t0)

    scanner.during = during
    catalog = Catalog(item(original, **SCAN))
    catalog.answers["scanning"] = [*[200] * 8, status]
    worker(catalog, fake_ffprobe(), ffmpeg).claim_once()
    assert ended[0] < 5 and set(catalog.kinds()) == {"scanning"}
    # lost from the start: the file is not even opened
    ff, catalog = fake_ffprobe(), Catalog(item(original, **SCAN))
    catalog.answers["scanning"] = [status]
    worker(catalog, ff, ffmpeg).claim_once()
    assert catalog.kinds() == ["scanning"] and ff.runs == [] and len(scanner.asked) == 1


def test_a_claim_lost_as_its_scan_ends_is_not_reported(
    fake_ffprobe, original, ffmpeg, monkeypatch
) -> None:
    def ends(path: str, **_how: Any) -> scan.PacketScan:
        w.hold.lost.set()  # too late to end it
        return scan.PacketScan(record=dict(RECORD), of=OF, identity=captions.identity(path))

    monkeypatch.setattr(scan, "scan", ends)
    catalog = Catalog(item(original, **SCAN))
    w = worker(catalog, fake_ffprobe(), ffmpeg)
    w.claim_once()
    assert catalog.kinds() == ["scanning"]


def test_one_scan_at_a_time_and_nothing_asked_meanwhile(
    fake_ffprobe, original, scanner, ffmpeg
) -> None:
    catalog = Catalog(item(original, **SCAN), item(original, "t2", **SCAN))
    scanner.during = lambda stop: during.append(len(catalog.claims))
    during: list[int] = []
    w = worker(catalog, fake_ffprobe(), ffmpeg)
    w.claim_once()
    w.claim_once()
    assert during == [1, 2] and all(c["limit"] == 1 for c in catalog.claims)


# ---------------------------------------- given back: no failure of the title


def test_the_worker_s_stop_gives_the_original_back(
    fake_ffprobe, original, scanner, ffmpeg
) -> None:
    stop, catalog = threading.Event(), Catalog(item(original, **SCAN))
    scanner.during = lambda _stop: stop.set()
    worker(catalog, fake_ffprobe(), ffmpeg, stop).claim_once()
    assert catalog.kinds() == ["scanning", "released"]
    assert catalog.given_back == [("stopping", None)]


def at(seconds: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + seconds))


def test_a_deadline_cuts_the_scan_and_gives_the_original_back(
    fake_ffprobe, original, scanner, ffmpeg
) -> None:
    catalog = Catalog(item(original, **SCAN), item(original, "t2", **SCAN), deadline=at(900))
    ran = scan.PacketScan(timed_out=True, error="the scan was not done after 890 s", seconds=950)
    stalled = scan.PacketScan(timed_out=True, error="the scan read nothing for 120 s", seconds=130)
    scanner.answers = [ran, stalled]
    w = worker(catalog, fake_ffprobe(), ffmpeg)
    w.claim_once()
    assert 700 < scanner.asked[0]["timeout"] < 900
    assert catalog.kinds() == ["scanning", "released"]
    [(reason, seconds)] = catalog.given_back
    assert reason == "deadline" and 950 < seconds < 1100  # its windows' too, whole seconds
    w.claim_once()  # one that stalled within it is a scan that failed
    assert catalog.kinds()[2:] == ["scanning", "original"]
    r = catalog.reported
    assert r["scanError"] == "the scan read nothing for 120 s" and "scan" not in r


def test_no_scan_is_started_that_its_window_is_too_short_for(
    fake_ffprobe, original, scanner, ffmpeg
) -> None:
    """Ten minutes, or what three reads of it take at 50 MB/s: at once, and
    not a run of anything."""
    big = original.with_name("big.mkv")
    with big.open("wb") as f:
        f.truncate(60_000_000_000)  # 3,600 s; it holds nothing
    assert captions_backfill.scan_least(str(big)) == 3_600
    for path, left in ((original, 590), (big, 3_590)):
        ff, catalog = fake_ffprobe(), Catalog(item(path, **SCAN), deadline=at(left))
        worker(catalog, ff, ffmpeg).claim_once()
        assert catalog.given_back == [("deadline", 0)] and catalog.kinds()[-1] == "released"
        assert ff.runs == [] and scanner.asked == []
    # an ordinary read has time enough
    catalog = Catalog(item(original), deadline=at(300))
    worker(catalog, fake_ffprobe(), ffmpeg).claim_once()
    assert catalog.kinds() == ["original"]


def test_a_window_too_short_once_its_windows_are_read_starts_no_scan(
    fake_ffprobe, original, scanner, ffmpeg, monkeypatch
) -> None:
    least = iter([600, 1000])
    monkeypatch.setattr(captions_backfill, "scan_least", lambda _path: next(least))
    catalog = Catalog(item(original, **SCAN), deadline=at(900))
    worker(catalog, fake_ffprobe(), ffmpeg).claim_once()
    assert catalog.given_back == [("deadline", 0)] and scanner.asked == []


@pytest.fixture
def disk(monkeypatch, original) -> Path:
    """The original on a root of the media, and nothing known of the root."""
    root = original.parent / "media"
    root.mkdir()
    monkeypatch.setenv("MEDIA_ROOTS", str(root))
    for name in ("_looks", "_hung", "_waiting"):
        monkeypatch.setattr(media, name, {})
    monkeypatch.setattr(media, "_waits", dict.fromkeys(media.REASONS, 0))
    return original.rename(root / original.name)


UNREAD = "its file could not be read: Input/output error"
CUT = {**RECORD, "complete": False}


@pytest.mark.parametrize("told", [
    scan.PacketScan(record=CUT, of=OF, storage=True, error=UNREAD),
    scan.PacketScan(timed_out=True, storage=True, error="the scan read nothing for 120 s"),
    scan.PacketScan(error="no file to read: No such file or directory", storage=True),
    scan.PacketScan(record=CUT, changed=True, error="the file changed while it was scanned"),
    scan.PacketScan(record=dict(RECORD), of=OF),
], ids=["error", "stall", "gone", "changed", "whole"])  # fmt: skip
def test_a_disk_that_goes_away_gives_the_original_back(
    fake_ffprobe, disk, scanner, ffmpeg, told
) -> None:
    root, elsewhere = disk.parent, disk.parent.with_name("elsewhere")
    catalog = Catalog(item(disk, **SCAN), item(disk, "t2", **SCAN))
    scanner.answers = [told]
    scanner.during = lambda _stop: root.rename(elsewhere)
    w = worker(catalog, fake_ffprobe(), ffmpeg)
    w.claim_once()
    assert catalog.kinds() == ["scanning", "released"]
    assert catalog.given_back == [("away", None)]
    # nothing more is claimed until it is back
    assert w.claim_once() == media.LOOK_EVERY_S and len(catalog.claims) == 1
    elsewhere.rename(root)
    scanner.during = None
    w.claim_once()
    assert catalog.kinds()[2:] == ["scanning", "original"]
    assert catalog.reported["scan"] == RECORD


def test_a_disk_that_no_longer_answers_gives_the_original_back(
    fake_ffprobe, disk, scanner, ffmpeg, monkeypatch
) -> None:
    monkeypatch.setattr(media, "LOOK_TIMEOUT_S", 0.2)
    back, scandir = threading.Event(), os.scandir

    def hangs(_stop: Any) -> None:
        monkeypatch.setattr(media.os, "scandir", lambda p: back.wait(30) and scandir(p))

    scanner.during = hangs
    scanner.answers = [scan.PacketScan(timed_out=True, storage=True, seconds=130,
                                       error="the scan read nothing for 120 s")]  # fmt: skip
    catalog = Catalog(item(disk, **SCAN))
    t0 = time.monotonic()
    worker(catalog, fake_ffprobe(), ffmpeg).claim_once()
    took = time.monotonic() - t0
    back.set()
    assert catalog.kinds() == ["scanning", "released"] and took < 15


@pytest.mark.parametrize("codec", ["h264", "hevc"])
@pytest.mark.parametrize("why", [UNREAD, "the scan read nothing for 120 s"])
def test_a_disk_that_fails_the_scan_and_is_there_is_the_file_s_doing_after_a_while(
    fake_ffprobe, disk, scanner, ffmpeg, why, codec
) -> None:
    film = [{"index": 0, "codec_type": "video", "codec_name": codec, "height": 1080}]
    times = media.MOMENTS + 1
    catalog = Catalog(*(item(disk, f"t{n}", **SCAN) for n in range(times)))
    scanner.answers = [
        scan.PacketScan(record=dict(CUT), of=OF, storage=True, error=why) for _ in range(times)
    ]
    w = worker(catalog, fake_ffprobe(video=Video(streams=film)), ffmpeg)
    for _ in range(times):
        w.claim_once()
    assert catalog.kinds() == ["scanning", "released"] * media.MOMENTS + ["scanning", "original"]
    assert catalog.given_back == [("away", None)] * media.MOMENTS
    r = catalog.reported
    assert (r["scan"], r["scanError"]) == (CUT, why)


def test_captions_found_before_the_disk_failed_are_reported(
    fake_ffprobe, disk, scanner, ffmpeg
) -> None:
    found = {**CUT, "captions": True}
    scanner.answers = [scan.PacketScan(record=found, of=OF, storage=True, error=UNREAD)]
    catalog = Catalog(item(disk, **SCAN))
    worker(catalog, fake_ffprobe(), ffmpeg).claim_once()
    assert catalog.kinds() == ["scanning", "original"] and catalog.reported["scan"] == found


def test_a_window_s_read_the_disk_failed_is_given_back(
    fake_ffprobe, disk, scanner, ffmpeg
) -> None:
    """ffprobe is handed the open file (/dev/fd), and what it says of it is
    said of the original: an error of the disk is known by it."""
    said = Video(said={"header": "@FILE@: Input/output error\n"})
    catalog = Catalog(item(disk))
    worker(catalog, fake_ffprobe(video=said), ffmpeg).claim_once()
    assert catalog.kinds() == ["released"]


def test_a_claim_is_not_held_for_ever(
    fake_ffprobe, original, scanner, ffmpeg, monkeypatch
) -> None:
    """Work that hangs for good lets its lease end, and another worker has the
    original."""
    monkeypatch.setattr(captions_backfill, "HOLD_S", 0.1)
    monkeypatch.setattr(captions_backfill, "HOLD_LONGEST_S", 0.5)
    said: list[int] = []

    def during(_stop: Any) -> None:
        for _ in range(2):
            time.sleep(1)
            said.append(len(catalog.puts))

    scanner.during = during
    catalog = Catalog(item(original, **SCAN))
    worker(catalog, fake_ffprobe(), ffmpeg).claim_once()
    assert said[0] == said[1] and catalog.kinds()[-1] == "original"


# ----------------------------------------------------- a scan that is none


def test_a_scan_cut_short_is_reported_with_why(fake_ffprobe, original, scanner, ffmpeg) -> None:
    cut = {"form": 4, "codec": "h264", "complete": False, "captions": False}
    scanner.answers = [scan.PacketScan(record=cut, of=OF, error="ffmpeg said: damaged",
                                       identity=captions.identity(original))]  # fmt: skip
    catalog = Catalog(item(original, **SCAN))
    worker(catalog, fake_ffprobe(), ffmpeg).claim_once()
    r = catalog.reported
    assert (r["scan"], r["scanError"]) == (cut, "ffmpeg said: damaged")


def test_a_file_that_is_another_after_its_windows_gives_no_result(
    fake_ffprobe, original, scanner, ffmpeg
) -> None:
    ident = captions.identity(original)
    of_another = [(*ident[:4], "sha256:" + "0" * 64, ident[5]), (*ident[:5], ident[5] + 1), None]
    told = [scan.PacketScan(record=dict(RECORD), of=OF, identity=x) for x in of_another]
    told.append(scan.PacketScan(record={**RECORD, "complete": False}, changed=True,
                                error="the file changed while it was scanned"))  # fmt: skip
    for s in told:
        scanner.answers = [s]
        catalog = Catalog(item(original, **SCAN))
        worker(catalog, fake_ffprobe(), ffmpeg).claim_once()
        r = catalog.reported
        assert r["error"].startswith("the file changed while it was read")
        assert not {"scan", "scanOf", "scanLogic", "captionWindows", "qh1"} & set(r)


def test_a_file_written_over_between_its_windows_and_its_scan_gives_no_result(
    fake_ffprobe, original, scanner, ffmpeg
) -> None:
    scanner.during = lambda _stop: written_over(original)
    catalog = Catalog(item(original, **SCAN))
    worker(catalog, fake_ffprobe(), ffmpeg).claim_once()
    assert catalog.reported["error"].startswith("the file changed while it was read")


def written_over(path: Path) -> None:
    """In place, in its middle: its size, its ends and its time as they were."""
    st = path.stat()
    with path.open("r+b") as f:
        f.seek(st.st_size // 2)
        f.write(b"another")
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))


@pytest.mark.parametrize("unkept", [
    500, 503, httpx.ConnectError("away"), httpx.ReadTimeout("slow"), 401, 403, 408, 429,
], ids=str)  # fmt: skip
def test_a_report_the_catalog_did_not_keep_is_sent_again_and_nothing_read_again(
    fake_ffprobe, original, scanner, ffmpeg, unkept
) -> None:
    catalog = Catalog(item(original, **SCAN), item(original, "t2", **SCAN))
    # a 401 is asked again at once, with a new sign-in
    catalog.answers["original"] = [unkept] * (2 if unkept == 401 else 1) + [200]
    ff = fake_ffprobe()
    w = worker(catalog, ff, ffmpeg)
    w.claim_once()
    runs = len(ff.runs)
    w.claim_once()
    assert len(scanner.asked) == 1 and len(ff.runs) == runs
    first, *_, again = (b for k, b in catalog.puts if k == "original")
    assert first["original"]["scan"] == RECORD
    assert again == {**first, "token": "t2"} and w.refused == {}


@pytest.mark.parametrize("status", [404, 409, 410, 413])
def test_a_report_the_catalog_will_not_take_is_let_go(
    fake_ffprobe, original, scanner, ffmpeg, status
) -> None:
    catalog = Catalog(*(item(original, f"t{n}", **SCAN) for n in range(3)))
    # refused where it was kept before, too
    catalog.answers["original"] = [500, status, 200]
    w = worker(catalog, fake_ffprobe(), ffmpeg)
    w.claim_once()
    w.claim_once()
    assert len(scanner.asked) == 1 and w.refused == {}
    w.claim_once()
    assert len(scanner.asked) == 2


def test_a_report_with_a_scan_the_catalog_can_t_take_is_a_failed_read(
    fake_ffprobe, original, scanner, ffmpeg
) -> None:
    catalog = Catalog(item(original, **SCAN))
    catalog.answers["original"] = [400, 200]
    w = worker(catalog, fake_ffprobe(), ffmpeg)
    w.claim_once()
    first, instead = (b["original"] for k, b in catalog.puts if k == "original")
    assert first["scan"] == RECORD and w.refused == {}
    assert set(instead) == {"error", "ffprobe", "sizeBytes"}
    assert instead["error"].startswith("the catalog refused its report (400)")


def test_a_kept_report_answers_only_for_the_file_it_read_and_the_scan_it_has(
    fake_ffprobe, original, scanner, ffmpeg
) -> None:
    catalog = Catalog(item(original), item(original, "t2", **SCAN), item(original, "t3", **SCAN))
    catalog.answers["original"] = [500, 500, 200]
    w = worker(catalog, fake_ffprobe(), ffmpeg)
    w.claim_once()
    w.claim_once()  # a read kept without a scan is none of the scan asked for
    assert len(scanner.asked) == 1
    written_over(original)
    w.claim_once()
    assert len(scanner.asked) == 2


# ------------------------------------- the rest of the worker, meanwhile


def test_a_real_scan_leaves_the_worker_s_own_process_alone(tmp_path, original) -> None:
    """The consumer and the health endpoint are this process's: a scan does its
    work in another, and this one only waits."""
    from test_scan import Tools

    tools = Tools(tmp_path)
    tools.ffmpeg(b"", "", body="b = bytes(1 << 23)\nfor _ in range(60): sys.stdout.buffer.write(b)")
    lags, done = [0.0], threading.Event()

    def beats() -> None:
        while not done.is_set():
            t = time.monotonic()
            time.sleep(0.01)
            lags.append(time.monotonic() - t)

    beat = threading.Thread(target=beats)
    beat.start()
    cpu = time.process_time()
    s = tools.scan()
    cpu = time.process_time() - cpu
    done.set()
    beat.join()
    assert s.record["complete"] is False and s.seconds > 0.3
    assert cpu < 0.5 and max(lags) < 1.0
