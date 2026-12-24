# analyzer

The analyzer is the first worker of the platform's media pipeline, a Python service. It
consumes `stube.catalog.item.enriched` from Kafka (consumer group `analyzer-workers`), runs
its detectors on the title's original (`chapter`, `tidb`, `subtitle`, `blackframe`,
`silence`, and `chromaprint` across a series' episodes), writes the segments, chapters and
step statuses to the catalog API (katalog-manager), and sends `stube.catalog.item.analyzed`
on to the transcoder. Beside that it measures each title's picture area, reads the
chapters of titles that miss theirs, and reads whether each original's video carries
closed captions, as the catalog's backfills hand them out. The [README](README.md) has the
rules of each.

How a change is proposed and what a pull request has to pass is in the
[guide to contributing](https://github.com/zaentrum/.github/blob/main/CONTRIBUTING.md);
what may be built is in [building from the specification](https://github.com/zaentrum/zaentrum/blob/main/AGENTS.md).

## Build

```sh
python3.11 -m venv .venv && . .venv/bin/activate
pip install -e .
python -m compileall src
```

Python 3.11 or later (`requires-python` in `pyproject.toml`; `build.yml` builds with 3.11).
At run time the detectors call `ffmpeg` and `ffprobe` from the PATH, `chromaprint` also
`fpcalc`; the captions backfill alone runs the pipeline's ffprobe 7.1 (`CAPTIONS_FFPROBE`,
`/opt/ffmpeg-7.1/bin/ffprobe` in the image), never the PATH's, and refuses any other; for a
scan of every packet, which the catalog asks for, the `ffmpeg` beside it (`CAPTIONS_FFMPEG`).
The image:

```sh
docker build -t zaentrum/analyzer .
```

It is based on `nvidia/cuda` (12.3 runtime, Ubuntu 22.04) and adds Ubuntu's ffmpeg,
`libchromaprint-tools`, shaka-packager v3.4.2 and the static ffprobe and ffmpeg 7.1.5 the
captions backfill runs (`/opt/ffmpeg-7.1`, its archive's sha256 checked);
`--build-arg BASE=<mirror>/` takes the base image from a mirror. `image.yml` builds and
pushes it on `main`, on a tag `vX.Y.Z` and when started by hand.

## Test

`build.yml` installs `ffmpeg` and `mkvtoolnix` from apt, and the pipeline's ffmpeg and
ffprobe 7.1.5 for the captions tests (the archive the image pins, its sha256 checked, off
the PATH, named by `CAPTIONS_FFPROBE` and `CAPTIONS_FFMPEG`), then runs:

```sh
pip install -e ".[dev]"
pytest -q
```

- `tests/test_picture_cases.py` measures small videos that ffmpeg makes here. It skips
  without an ffmpeg that encodes H.264 (libx264), its HEVC cases without libx265.
- `tests/test_chapters.py` reads files with chapter marks through the `ffprobe` on the PATH:
  those cases skip without ffmpeg and ffprobe, the mkvmerge cases (there and in the picture
  cases) without `mkvmerge`.
- `tests/test_captions_real.py` reads clips the pipeline's ffmpeg 7.1 makes with its ffprobe
  7.1: skipped without `CAPTIONS_FFPROBE`. The captions read bounds each ffprobe's address
  space (RLIMIT_AS), which macOS can't lower: there its test checks the CPU bound alone.
- `tests/test_captions_plan.py` holds the captions read to the caption-window plan vendored
  as `tests/caption-windows.json` (pinned by its sha256), and `tests/test_captions_wire.py`
  holds what the captions backfill sends to `tests/captions-reports.json`, a fixture a test
  of the catalog's can take; `CAPTIONS_REPORTS_WRITE=1` writes it again.
- `tests/test_scan_reference.py` runs the library schemas' own scan and the analyzer's over
  files it makes (`tests/scan_clips.py`) and wants the same records: skipped without
  `CAPTIONS_FFPROBE` and `CAPTIONS_FFMPEG`, both 7.1. Its reference is
  `src/analyzer/libv2_records.py`, the schemas' `tools/libv2_records.py` byte for byte: never
  edit it, take the schemas' newer one with the plan and move both pins. The scan's second
  listing is the reference's own (`packets_again`, run by `scan_child.Reading` with the
  pipeline's ffprobe for the `ffprobe` it names). `tests/test_scan.py`
  and `tests/test_captions_scan_backfill.py` hold the scan's bounds and its contract with the
  catalog, with made-up tools.
- The rest needs nothing installed. The catalog is a fake behind an httpx mock transport and
  the broker a fake (`tests/test_redelivery.py`, `tests/test_pictures.py`,
  `tests/test_chapter_backfill.py`, `tests/test_delivery.py` with a broker that refuses and
  a catalog that is away; `tests/test_shutdown.py` runs `main` with its server and its
  consumer replaced; `tests/test_disk_away.py` and `tests/test_disk_away_between.py` a disk
  of the originals that is away, its errors made up and a hang one that waits for the test).
- The image's ffprobe is Ubuntu 22.04's 4.4, whose header reads differ from newer ones'; run
  the chapter tests with it too.

## Run it

The analyzer runs inside the platform: the operator's chart starts it when the `Zaentrum`
resource sets `features.pipeline` ([self-hosting](https://github.com/zaentrum/zaentrum/blob/main/docs/self-hosting.md)),
as on the reference demo ([how it is deployed](https://github.com/zaentrum/zaentrum/blob/main/docs/reference-demo.md)).
It needs the catalog API, an OIDC client's id and secret (`OIDC_CLIENT_ID`,
`OIDC_CLIENT_SECRET`, for the client-credentials grant; the platform's chart gives analyzer,
packager and transcoder one shared client), a Kafka broker and
the library share at `/var/lib/katalog`. Started by hand against those:

```sh
export KATALOG_API_URL=http://localhost:8081 OIDC_TOKEN_URL=https://idp.example.org/token \
  OIDC_CLIENT_ID=analyzer OIDC_CLIENT_SECRET=... KAFKA_BROKERS=localhost:9092
python -m analyzer.main
```

`KATALOG_API_URL` and the three `OIDC_` variables are required; `config.py` has the defaults
of the others: `KAFKA_GROUP_ID`, `CONSUME_TOPIC`, `PRODUCE_TOPIC`, `KAFKA_SECURITY_PROTOCOL`
(`PLAINTEXT`; a mounted `KAFKA_CERT_DIR` switches to mTLS). `PICTURE_AREA`,
`PICTURE_BACKFILL`, `CHAPTER_BACKFILL`, `CAPTIONS_BACKFILL` and `TIDB_ENABLED` set to
`false` turn each off; `CAPTIONS_FFPROBE` names the captions ffprobe, `CAPTIONS_FFMPEG` the
ffmpeg of its packet scan, and `CAPTIONS_READ_TIMEOUT_S` bounds a captions read as a whole
(1800 s; each ffprobe run of it 180 s, fixed). `MEDIA_ROOTS` names the originals' roots, to
wait for a disk that is away ([README](README.md#the-originals-disk); empty: off). Port 8080
serves `/healthz`, `/readyz` (whether the consumer thread is alive), `/metrics` and
`/api/package/{item_id}`. Without a broker or a catalog it starts all the same, answers both
probes and logs each failed connection. No mock server or recorded answers ship; the tests'
fake catalog and broker stand in for them.

## What the tests leave unchecked

- The pass tests replace the detectors that decode a whole file with recorders.
  Of `chromaprint` (`fpcalc`) only what a failed read or a died tool does is held
  (`tests/test_read_failed.py`, with stand-ins); `blackframe` and `silence` run on one
  made film in `tests/test_silence_markers.py` (skipped without an ffmpeg with libx264),
  which otherwise holds how ffmpeg's messages are read; `tests/test_subtitles.py` and
  `tests/test_keyframe.py` hold only the parsing and the pure logic, not the ffmpeg runs.
- `tidb` calls an external API; its tests answer through a mock transport, never the network.
- Of the per-item CMAF packager (`packager.py`, shaka-packager) only what a failed read does
  and what it leaves of a package made before is held (`tests/test_read_failed.py`, with
  stand-ins for every tool), and of the HTTP
  server in `main.py` only the disk's part (health, metrics, a packaging that waits or is made
  again).
- No test talks to a real broker or catalog, or fetches an OIDC token.
- No test runs on a GPU or in the image, which only `image.yml` builds, on `main`, on tags
  and when started by hand.
  `ENABLE_WHISPER` and the `WHISPER_*` settings are read, but no pipeline uses them.
