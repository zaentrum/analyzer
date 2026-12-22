"""Kafka plumbing for the event-driven analyzer.

The analyzer is a pure event consumer: it reads item ids off
`stube.catalog.item.enriched`, runs the per-file pipeline, then emits
`stube.catalog.item.analyzed` for the transcoder. This module owns the
confluent-kafka Consumer/Producer wiring and the shared event-envelope
schema so all three workers (analyzer / transcoder / packager) + the Go
hub stay byte-compatible.

Contract (must match across every worker + the hub):

* BROKER: comma-separated `KAFKA_BROKERS` (e.g. "kafka:9092"). The
  bundled demo broker is PLAINTEXT — no TLS, no certs. `security.protocol`
  defaults to PLAINTEXT, env-overridable via `KAFKA_SECURITY_PROTOCOL`.
* CONSUMER: group.id per-worker, enable.auto.commit=false,
  auto.offset.reset=earliest. The offset is committed by the CALLER only
  after the item is fully processed AND the broker has taken the next
  event, so a crash mid-work reprocesses (idempotent on the katalog side).
  The work runs on the poll thread, so max.poll.interval.ms outlasts the
  longest run (MAX_POLL_INTERVAL_MS).
* PRODUCER: acks=all, key = itemId (utf-8) for per-item ordering. Each
  send's delivery report is read, and a failed send is made again for
  SEND_SECONDS (produce_event). After that the consumed message is left
  uncommitted and read again (rewind), as it is when the catalog cannot
  answer or has not recorded a failure (katalog.Unavailable; a plain 500 of
  a title's own only for so long).

EVENT ENVELOPE (JSON value):
  {"eventId": <uuid4 hex>, "itemId": <str>, "type": <str>, "step": <str>,
   "status": <str>, "occurredAt": <RFC3339>, "source": <str>}
Consumers only REQUIRE `itemId`; every other field is tolerated/ignored.
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from datetime import UTC, datetime
from typing import Any

import structlog
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition

log = structlog.get_logger("analyzer.kafka")

# How long the worker may go between two polls before the broker takes
# its partitions away and gives them — and the item in hand, whose offset
# is not committed yet — to another replica, which would run the same
# passes beside the live ones. The work runs on the poll thread, one item
# at a time. A pass is bounded by its detectors' timeouts, but they add
# up past an hour (chromaprint over five siblings alone takes up to ~45
# minutes), and the heartbeat keeps a long pass alive for the catalog's
# reaper. So the worker holds its partition for as long as librdkafka
# allows (24 h), as the transcoder and packager do; the reaper, not
# Kafka, decides when a silent run is dead. The price: a rebalance (a
# replica joining or leaving) waits until every busy replica has finished
# its item.
MAX_POLL_INTERVAL_MS = 24 * 60 * 60 * 1000

# Handing work on. One try ends with the broker's delivery report, which
# librdkafka gives within SEND_TIMEOUT_MS (message.timeout.ms). A failed
# try is made again after a pause that doubles from SEND_PAUSE_SECONDS up
# to SEND_PAUSE_MAX_SECONDS, for SEND_SECONDS in all: a round. Then the
# loop says so, leaves the message uncommitted and polls again, so a broker
# that refuses for hours never costs the worker its place in the group.
SEND_SECONDS = 300.0
SEND_TIMEOUT_MS = 30_000
SEND_PAUSE_SECONDS = 1.0
SEND_PAUSE_MAX_SECONDS = 30.0

# How often a wait for a delivery report looks at the stop signal, and how
# long a stop leaves the try in flight to get its report.
SEND_SLICE_SECONDS = 0.5
SEND_STOP_SECONDS = 3.0


def _security_conf(security_protocol: str) -> dict[str, str]:
    """Kafka security settings. When KAFKA_CERT_DIR points at a mounted
    mTLS secret (user.crt/user.key + the CLUSTER CA's ca.crt — the shared
    Strimzi profile), it wins over `security_protocol`: a mounted cert dir
    IS the operator's way of saying "this broker speaks mTLS"."""
    cert_dir = os.environ.get("KAFKA_CERT_DIR", "").strip()
    if cert_dir and os.path.isdir(cert_dir):
        return {
            "security.protocol": "SSL",
            "ssl.ca.location": os.path.join(cert_dir, "ca.crt"),
            "ssl.certificate.location": os.path.join(cert_dir, "user.crt"),
            "ssl.key.location": os.path.join(cert_dir, "user.key"),
        }
    return {"security.protocol": security_protocol}


def now_rfc3339() -> str:
    """Current UTC time as an RFC3339 / ISO-8601 string with offset."""
    return datetime.now(UTC).isoformat()


def parse_item_id(raw: bytes | str | None) -> str | None:
    """Parse a message value into its `itemId`. Returns None when the
    payload is missing, non-JSON, not an object, or has no non-empty
    `itemId` — the caller logs a warning and commits/skips those so a
    single poison message doesn't wedge the partition."""
    if raw is None:
        return None
    if isinstance(raw, bytes):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None
    try:
        obj = json.loads(raw)
    except (ValueError, TypeError):
        return None
    if not isinstance(obj, dict):
        return None
    item_id = obj.get("itemId")
    if item_id is None:
        return None
    item_id = str(item_id).strip()
    return item_id or None


def parse_envelope(raw: bytes | str | None) -> dict[str, Any]:
    """The decoded envelope, or {} when it isn't a JSON object (a message
    without an itemId has been skipped already)."""
    try:
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        obj = json.loads(raw) if raw is not None else None
    except (ValueError, TypeError, UnicodeDecodeError):
        return {}
    return obj if isinstance(obj, dict) else {}


def is_retry(envelope: dict[str, Any]) -> bool:
    """True for an event the catalog sent again to retry failed or silent
    steps (status "retry", source "retry"). They may have finished since
    it was sent — a run the catalog's reaper took for dead that reported
    done after all — and then there is nothing to do."""
    return envelope.get("status") == "retry" or envelope.get("source") == "retry"


def build_event(
    item_id: str,
    *,
    step: str,
    status: str = "done",
    type_: str | None = None,
    source: str = "analyzer",
) -> dict[str, Any]:
    """Build the next-stage event envelope. `eventId` is a fresh uuid4
    hex and `occurredAt` is the current UTC RFC3339 time."""
    event: dict[str, Any] = {
        "eventId": uuid.uuid4().hex,
        "itemId": item_id,
        "step": step,
        "status": status,
        "occurredAt": now_rfc3339(),
        "source": source,
    }
    if type_ is not None:
        event["type"] = type_
    return event


def build_consumer(brokers: str, group_id: str, security_protocol: str) -> Consumer:
    """Construct the manual-commit, earliest-reset consumer used by the
    event loop. Offsets are committed explicitly by the caller."""
    return Consumer(
        {
            "bootstrap.servers": brokers,
            "group.id": group_id,
            **_security_conf(security_protocol),
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            # Keep the broker from evicting us mid-analysis: a per-file
            # pass (ffmpeg + optional whisper) can run for an hour and more.
            "max.poll.interval.ms": MAX_POLL_INTERVAL_MS,
        }
    )


def build_producer(brokers: str, security_protocol: str) -> Producer:
    """Construct the acks=all producer used to emit the next-stage
    event. Keyed by itemId at produce-time for per-item ordering. Each
    message's delivery report comes within SEND_TIMEOUT_MS."""
    return Producer(
        {
            "bootstrap.servers": brokers,
            **_security_conf(security_protocol),
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": SEND_TIMEOUT_MS,
        }
    )


class Undelivered(Exception):
    """The broker did not take an event, through every try of a round
    (`tries`) or until a stop. The message the work came from must not be
    committed."""

    def __init__(self, reason: str, tries: int) -> None:
        super().__init__(f"{reason} after {tries} tries")
        # librdkafka's name of the last error, "BufferError" (its queue is
        # full) or "stopped" (no report before the stop): never an address.
        self.reason = reason
        self.tries = tries


def produce_event(
    producer: Producer, topic: str, event: dict[str, Any], stop: threading.Event,
) -> None:
    """Produce one envelope keyed by itemId (utf-8), so all events for an
    item land on the same partition (per-item ordering), and return once
    the broker has taken it: only then may the caller commit the consumed
    offset. A failed send is made again for SEND_SECONDS; raises Undelivered
    after that, or when `stop` is set. A try that failed may still have
    reached the broker, so an event can arrive twice (the same eventId both
    times)."""
    key = event["itemId"].encode("utf-8")
    value = json.dumps(event).encode("utf-8")
    deadline = time.monotonic() + SEND_SECONDS
    pause = SEND_PAUSE_SECONDS
    tries = 0
    while True:
        tries += 1
        reason = _send_once(producer, topic, key, value, stop)
        if reason is None:
            return
        left = deadline - time.monotonic()
        if left <= 0 or stop.wait(min(pause, left)):
            raise Undelivered(reason, tries)
        pause = min(pause * 2, SEND_PAUSE_MAX_SECONDS)


def _send_once(
    producer: Producer, topic: str, key: bytes, value: bytes, stop: threading.Event,
) -> str | None:
    """One try: None when the delivery report says the broker took the
    event, else why it did not."""
    reports: list[KafkaError | None] = []
    try:
        producer.produce(topic, key=key, value=value,
                         on_delivery=lambda error, _message: reports.append(error))
    except BufferError:
        return "BufferError"
    except KafkaException as e:
        return e.args[0].name()
    give_up = None
    while not reports:
        # Serves the report's callback; returns as soon as it has.
        producer.flush(SEND_SLICE_SECONDS)
        if not reports and stop.is_set():
            if give_up is None:
                give_up = time.monotonic() + SEND_STOP_SECONDS
            elif time.monotonic() >= give_up:
                return "stopped"
    return None if reports[0] is None else reports[0].name()


def rewind(consumer: Consumer, message: Any) -> None:
    """Have the next poll hand `message` out again. Leaving it uncommitted
    is not enough: the consumer's position is past it, and the next
    message's commit would take it along."""
    try:
        consumer.seek(TopicPartition(message.topic(), message.partition(), message.offset()))
    except KafkaException as e:
        # The partition is no longer this consumer's: whoever has it now
        # starts at the committed offset, before this message.
        log.warning("consumer.rewind_failed", partition=message.partition(),
                    offset=message.offset(), reason=e.args[0].name())


def is_partition_eof(err: KafkaError | None) -> bool:
    """True when a poll error is the benign end-of-partition signal
    rather than a real error."""
    return err is not None and err.code() == KafkaError._PARTITION_EOF
