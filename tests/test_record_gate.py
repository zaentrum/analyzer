"""What the library schemas' deletion check, vendored as libv2_records, asks of
facts this worker may not have: one that isn't told keeps the original. The
rules are the schemas' and tested there; here, that a fact left out is never a
yes, of the analyzer's own package too."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from analyzer import libv2_records as rec
from analyzer import packager


def _probe(**picture: str) -> dict:
    film = {"index": 0, "codec_type": "video", "codec_name": "h264", "pix_fmt": "yuv420p",
            "avg_frame_rate": "25/1", "r_frame_rate": "25/1", **picture}  # fmt: skip
    return {"streams": [{k: v for k, v in film.items() if v}], "format": {}}


PACKAGE = {"renditions": {"video": [{"frameRate": "25/1"}]}}


@pytest.mark.parametrize(("picture", "named"), [
    ({}, set()),
    ({"r_frame_rate": ""}, {"frameRate"}),  # not said: not known to be one rate
    ({"pix_fmt": ""}, {"chroma"}),  # not said: not known to be 4:2:0
], ids=["all told", "no r_frame_rate", "no pix_fmt"])  # fmt: skip
def test_a_rate_or_sampling_the_probe_does_not_say_is_lost(picture, named) -> None:
    lost = rec.picture_lost(_probe(**picture), PACKAGE)
    assert {"frameRate", "chroma"} & set(lost) == named


def test_the_analyzers_own_package_says_no_length_so_its_original_stays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def shaka(cmd: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        for d in ("hls/v0", "hls/a0"):
            (tmp_path / d).mkdir(parents=True)
            (tmp_path / d / "playlist.m3u8").write_text(
                '#EXTM3U\n#EXT-X-MAP:URI="init.mp4"\n#EXTINF:6.000,\nseg-00001.m4s\n'
                "#EXT-X-ENDLIST\n"
            )
            for name in ("init.mp4", "seg-00001.m4s"):
                (tmp_path / d / name).write_bytes(b"made")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(packager.subprocess, "run", shaka)
    film = packager._Probe(container="matroska", duration_ms=6000, video=_probe()["streams"][0],
                           audio=[], subtitles=[])  # fmt: skip
    video, [audio] = packager._run_shaka_packager(
        tmp_path / "film.mp4", film, [{"language": "en", "title": "", "default": True,
                                       "channels": 2}], tmp_path)  # fmt: skip
    listed = {f.relative_to(tmp_path).as_posix(): "made" for f in tmp_path.rglob("*.*")}
    for r in (rec.video_rendition(video), rec.audio_rendition(audio, 0)):
        why = rec.playlist_lacks(str(tmp_path), r["dir"], listed, r["segments"],
                                 r.get("durationMs"))  # fmt: skip
        assert why == "lasts 6.000 s by its playlist, and its record says None ms"
    # and its picture is a copy, which no person's word lets an original go by
    assert rec.copied_picture({"renditions": {"video": [rec.video_rendition(video)]}})
    assert "copiedPicture" in rec.NEVER_ACCEPTED
