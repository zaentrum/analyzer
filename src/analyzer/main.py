"""Entry point. One process runs:
  - the Kafka event-consumer loop (thread)
  - the picture worker (thread): the picture areas of the titles the
    consumer hands over, and of those the catalog's backfill hands out at
    its pace
  - the chapter backfill (thread): the chapters of the titles that miss
    theirs, which the catalog hands out at its pace
  - the captions backfill (thread): whether the originals the catalog
    hands out at its pace carry closed captions, read with the pipeline's
    ffprobe 7.1 (CAPTIONS_FFPROBE), never the image's own
  - a per-item packaging consumer (thread, fed by the FastAPI endpoint)
  - a tiny FastAPI server for /healthz and /readyz, so k8s probes work, and
    /metrics.
The event consumer is the actual job; the HTTP server is just kubelet
plumbing plus the on-demand packaging trigger.
With MEDIA_ROOTS set, whoever needs a disk that is not there waits for it
(media): the health answer says what for, and a thread looks again."""

from __future__ import annotations

import logging
import os
import queue
import signal
import socket
import sys
import threading

import structlog
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import PlainTextResponse

from . import captions_backfill, chapter_backfill, media, mounts, names, pictures
from .config import Config
from .katalog import KatalogClient, Waits, unusable
from .packager import finished_package, package_item, package_status
from .worker import run_event_consumer


def _configure_logging() -> None:
    logging.basicConfig(format="%(message)s", stream=sys.stdout, level=logging.INFO)
    structlog.configure(
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            mounts.log_names,   # a name where the record had a name
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    )


def main() -> int:
    _configure_logging()
    log = structlog.get_logger("analyzer.main")
    try:
        mounts.table()      # MEDIA_VOLUMES, refused as a whole or not at all
    except ValueError as e:
        log.error("analyzer.mount_table_refused", error=str(e))
        return 1
    cfg = Config.from_env()
    log.info(
        "analyzer.start",
        katalog=cfg.katalog_api_url,
        whisper=cfg.enable_whisper,
        brokers=cfg.kafka_brokers,
        group_id=cfg.kafka_group_id,
        consume_topic=cfg.consume_topic,
        produce_topic=cfg.produce_topic,
        media_roots=media.roots(),
    )

    client = KatalogClient(
        base_url=cfg.katalog_api_url,
        token_url=cfg.oidc_token_url,
        client_id=cfg.oidc_client_id,
        client_secret=cfg.oidc_client_secret,
    )

    stop = threading.Event()

    def _handle_sigterm(signum: int, _frame: object) -> None:
        log.info("analyzer.signal", signum=signum)
        stop.set()

    signal.signal(signal.SIGTERM, _handle_sigterm)
    signal.signal(signal.SIGINT, _handle_sigterm)

    media.warn_ignored()  # an entry of MEDIA_ROOTS that is not looked at
    # A wait for a disk ends, and is said to, though nobody asks any more.
    threading.Thread(
        target=media.watch, args=(stop,), daemon=True, name="analyzer-media"
    ).start()

    # The picture worker: the picture areas, each measured in its own
    # process off the consumer's thread. The consumer hands it the titles
    # it analyzed (PICTURE_AREA=false: none), and the catalog's backfill
    # the titles it has no picture area of, at its pace and outside its
    # quiet hours (its settings picture.backfill*; PICTURE_BACKFILL=false:
    # none here). Its own client: the threads never share a request.
    picture_worker: pictures.PictureWorker | None = None
    picture_thread: threading.Thread | None = None
    passes = os.environ.get("PICTURE_AREA", "true").lower() != "false"
    claims = os.environ.get("PICTURE_BACKFILL", "true").lower() != "false"
    if passes or claims:
        picture_client = KatalogClient(
            base_url=cfg.katalog_api_url,
            token_url=cfg.oidc_token_url,
            client_id=cfg.oidc_client_id,
            client_secret=cfg.oidc_client_secret,
        )
        picture_worker = pictures.PictureWorker(
            picture_client, stop, socket.gethostname(), passes=passes, backfill=claims
        )
        picture_thread = threading.Thread(
            target=picture_worker.run, daemon=True, name="analyzer-pictures"
        )
        picture_thread.start()

    # The chapter backfill: the chapters of the titles that miss theirs, read
    # from each original's header (nothing decoded), which the catalog hands
    # out at its pace and outside its quiet hours (its settings
    # chapters.backfill*: off by default; CHAPTER_BACKFILL=false: none
    # asked here). Its own client, as the picture worker's.
    chapter_thread: threading.Thread | None = None
    if chapter_backfill.enabled():
        chapter_client = KatalogClient(
            base_url=cfg.katalog_api_url,
            token_url=cfg.oidc_token_url,
            client_id=cfg.oidc_client_id,
            client_secret=cfg.oidc_client_secret,
        )
        chapter_thread = threading.Thread(
            target=chapter_backfill.ChapterBackfill(chapter_client, stop, socket.gethostname()).run,
            daemon=True,
            name="analyzer-chapters",
        )
        chapter_thread.start()

    # The captions backfill: whether each original the catalog hands out
    # carries closed captions, 48 video packets decoded in each of its
    # windows (the start, 10 to 90 %) with the pipeline's ffprobe 7.1
    # (CAPTIONS_FFPROBE; it refuses to start with any other, the image's
    # 4.4.2 on the PATH included), at the catalog's pace
    # (CAPTIONS_BACKFILL=false: none asked here). Its own client, as the
    # others'.
    captions_thread: threading.Thread | None = None
    if captions_backfill.enabled():
        captions_client = KatalogClient(
            base_url=cfg.katalog_api_url,
            token_url=cfg.oidc_token_url,
            client_id=cfg.oidc_client_id,
            client_secret=cfg.oidc_client_secret,
        )
        captions_thread = threading.Thread(
            target=captions_backfill.CaptionsBackfill(
                captions_client, stop, socket.gethostname()
            ).run,
            daemon=True,
            name="analyzer-captions",
        )
        captions_thread.start()

    # Single event-consumer thread. It CONSUMEs the enriched-item topic,
    # runs the per-file pipeline, and PRODUCEs the analyzed-item topic.
    # Replaces the old per_file + tidb_first claim-poll threads — tidb
    # runs first inside analyze_one, so one event-driven pass covers it.
    worker_thread = threading.Thread(
        target=run_event_consumer,
        kwargs={
            "client": client,
            "brokers": cfg.kafka_brokers,
            "group_id": cfg.kafka_group_id,
            "consume_topic": cfg.consume_topic,
            "produce_topic": cfg.produce_topic,
            "security_protocol": cfg.kafka_security_protocol,
            "produce_step": cfg.produce_step,
            "error_sleep": cfg.error_sleep_seconds,
            "stop": stop,
            "pictures": picture_worker.submit if picture_worker is not None else None,
        },
        daemon=True,
        name="analyzer-consumer",
    )
    worker_thread.start()

    # Per-item packaging queue. A single consumer thread runs one
    # shaka-packager invocation at a time — packaging is CPU-bound and
    # we don't want N parallel jobs starving the analyzer's other
    # pipelines. The FastAPI POST endpoint just enqueues; the worker
    # picks up and runs to completion. Items already on the queue are
    # deduplicated by item_id.
    # (item id, its file, its type, whether its record named the file, the names to ask
    # the disk about)
    pkg_queue: queue.Queue[tuple[str, str, str | None, bool, tuple[str, ...]]] = queue.Queue()
    pkg_enqueued: set[str] = set()
    pkg_lock = threading.Lock()

    def _packaging_consumer() -> None:
        plog = structlog.get_logger("analyzer.packager.consumer")
        failed_reads = media.Moments()
        while not stop.is_set():
            try:
                item_id, src, item_type, named, opened = pkg_queue.get(timeout=1.0)
            except queue.Empty:
                continue
            mounts.speaking(named)
            try:
                # stopping ends the wait: nothing is written of it then
                while media.wait_for(src, stop):
                    if (fault := mounts.check(opened)) is not None:
                        plog.warning("packager.name_refused", item_id=item_id,
                                     reason=fault.answer)
                        break
                    plog.info("packager.dequeue", item_id=item_id, source=src, type=item_type)
                    try:
                        package_item(item_id, src, item_type=item_type)
                    except Exception as e:
                        # package_item already wrote .failed. A disk that went,
                        # or failed a read and is there, is packaged again
                        lost = str(e) if isinstance(e, media.Interrupted) else None
                        if failed_reads.lost(item_id, src, lost):
                            plog.warning("packager.run.again", item_id=item_id, error=str(e))
                            stop.wait(media.LOOK_EVERY_S)  # not on the heels of it
                            continue
                        plog.exception("packager.run.failed", item_id=item_id, error=str(e))
                    failed_reads.over(item_id)
                    break
            finally:
                with pkg_lock:
                    pkg_enqueued.discard(item_id)
                pkg_queue.task_done()

    pkg_thread = threading.Thread(
        target=_packaging_consumer,
        daemon=True,
        name="analyzer-packager",
    )
    pkg_thread.start()

    app = FastAPI()

    @app.get("/healthz")
    def healthz() -> dict:
        # A wait for a disk is no ill health: a restart would not bring it.
        waiting = media.waiting()
        return {"ok": True, **({"waiting": waiting} if waiting else {})}

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics() -> str:
        return media.metrics("analyzer")

    @app.get("/readyz")
    def readyz() -> dict:
        # The event-consumer thread must be alive; if it died (fatal
        # Kafka error) k8s should stop routing to this pod and restart it.
        return {"ok": worker_thread.is_alive()}

    @app.post("/api/package/{item_id}")
    def enqueue_package(item_id: str) -> dict:
        """Enqueue a packaging job. The source path is resolved here
        (analyzer is the only service that knows on-disk file paths;
        chino-api never has to learn them). Idempotent: re-posting
        while already queued or running is a no-op."""
        try:
            item = client.get_item(item_id)
        except Waits as e:
            raise HTTPException(status_code=503, detail=f"it waits for its storage: {e.reason}") \
                from None
        if item is None:
            raise HTTPException(status_code=404, detail="item not found or has no primary asset")
        if item.fault is not None:
            answer = item.fault[0]
            if answer in (names.NOT_MOUNTED, names.STORAGE_AWAY):
                raise HTTPException(
                    status_code=503, detail="its file is not on a volume this analyzer can read"
                )
            raise HTTPException(status_code=409, detail=unusable(answer))
        if item.storage is not None:
            # This packaging writes into the package store whatever storage the
            # title is on, and nothing watches it: the pipeline packages such a
            # title, on its own storage.
            raise HTTPException(
                status_code=409,
                detail="titles kept on several storages are packaged by the pipeline",
            )
        held = finished_package(item_id, item.type)
        if held is not None:
            raise HTTPException(
                status_code=409,
                detail=mounts.as_names(
                    f"a finished package is there, not packaged over: {held}"
                ),
            )
        with pkg_lock:
            if item_id in pkg_enqueued:
                return {"state": "queued", "item_id": item_id, "alreadyEnqueued": True}
            pkg_enqueued.add(item_id)
        pkg_queue.put((item_id, item.path, item.type, item.named, item.opened))
        return {
            "state": "queued",
            "item_id": item_id,
            "source": mounts.as_names(item.path),
            "type": item.type,
            "queueDepth": pkg_queue.qsize(),
        }

    @app.get("/api/package/{item_id}")
    def get_package_status(item_id: str) -> dict:
        st = package_status(item_id)
        with pkg_lock:
            st["queued"] = item_id in pkg_enqueued
        return st

    uvicorn.run(app, host="0.0.0.0", port=8080, log_config=None)
    stop.set()
    worker_thread.join(timeout=15)
    pkg_thread.join(timeout=10)
    if picture_thread is not None:
        # A measurement's process is stopped, and a claim's title given back.
        picture_thread.join(timeout=15)
    if chapter_thread is not None:
        # A read in hand is stopped, and its title given back.
        chapter_thread.join(timeout=15)
    if captions_thread is not None:
        # A read in hand is stopped, and its original given back.
        captions_thread.join(timeout=15)
    # Closed last, and only once the consumer has ended: a title still in
    # hand writes its segments through it before its message is committed.
    if not worker_thread.is_alive():
        client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
