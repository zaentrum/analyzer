"""A message is committed only once its work is in: the `analyzed` event
taken by the broker, and what the catalog has to hear heard. Against a fake
broker that refuses, and a fake catalog that is away.

The loop, the client and the detectors' fakes are test_redelivery's. Time is
a fake clock: a wait advances it and returns at once.
"""

from __future__ import annotations

import json
import socket
import threading
from pathlib import Path

import httpx
import pytest
from confluent_kafka import KafkaError, KafkaException, TopicPartition
from structlog.testing import capture_logs
from test_redelivery import BASE, DONE, ITEM, Catalog, Detectors, event, retry

from analyzer import kafka, worker
from analyzer.katalog import KatalogClient

OTHER = "7a1c0de0-0000-4000-8000-000000000009"
CONSUMED = "stube.catalog.item.enriched"
PRODUCED = "stube.catalog.item.analyzed"
REFUSED = KafkaError._MSG_TIMED_OUT
# The tries of one round: at once, after 1, 2, 4, 8, 16 s, then every 30 s,
# and at the round's end, 300 s.
ROUND = 15
PASS = ["tidb", "subtitle", "blackframe", "silence"]


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now


class Stop(threading.Event):
    """The stop signal: a wait on it takes no time but the clock's."""

    def __init__(self, clock: Clock) -> None:
        super().__init__()
        self.clock = clock
        self.waited: list[float] = []
        self.on_wait = lambda _waits: None

    def wait(self, timeout: float | None = None) -> bool:
        if self.is_set():
            return True
        self.waited.append(timeout or 0.0)
        self.clock.now += timeout or 0.0
        self.on_wait(len(self.waited))
        if len(self.waited) > 200:
            self.set()  # a loop that waits for ever ends here
        return self.is_set()


class Message:
    def __init__(self, value: dict, offset: int) -> None:
        self._value = json.dumps(value).encode()
        self._offset = offset

    def value(self) -> bytes:
        return self._value

    def error(self) -> None:
        return None

    def topic(self) -> str:
        return CONSUMED

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return self._offset


class Broker:
    """One partition with a position that `seek` moves, and the topic the
    producer writes. `answers` answers the sends in turn: None (and every
    send past them) is taken, an error code is the delivery report's, an
    exception is raised by produce(), "silent" never reports."""

    def __init__(self, stop: Stop, events: list[dict], answers: tuple = ()) -> None:
        self.stop = stop
        self.log = [Message(e, i) for i, e in enumerate(events)]
        self.position = 0
        self.answers = list(answers)
        self.reports: list[tuple] = []
        self.sends: list[dict] = []
        self.actions: list[tuple] = []
        self.on_send = lambda: None
        self.on_seek = lambda: None
        self.polls = 0
        self.silent = False  # a send is waiting for a report that won't come

    def did(self, *kinds: str) -> list[tuple]:
        return [a for a in self.actions if a[0] in kinds]

    def committed(self) -> list[int]:
        return [offset for _kind, offset in self.did("commit")]

    def taken(self) -> list[str]:
        return [item for _kind, item in self.did("taken")]

    def subscribe(self, _topics: list[str]) -> None:
        pass

    def poll(self, _timeout: float) -> Message | None:
        self.polls += 1
        if self.position >= len(self.log) or self.polls > 100:
            self.stop.set()
            return None
        self.actions.append(("poll", self.position))
        self.position += 1
        return self.log[self.position - 1]

    def seek(self, to: TopicPartition) -> None:
        assert (to.topic, to.partition) == (CONSUMED, 0)
        self.actions.append(("seek", to.offset))
        self.position = to.offset
        self.on_seek()

    def commit(self, message: Message) -> None:
        self.actions.append(("commit", message.offset()))

    def close(self) -> None:
        pass

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery=None) -> None:
        assert topic == PRODUCED
        answer = self.answers.pop(0) if self.answers else None
        if isinstance(answer, Exception):
            raise answer
        sent = json.loads(value)
        assert key == sent["itemId"].encode()
        self.sends.append(sent)
        self.silent = answer == "silent"
        if not self.silent:
            self.reports.append((on_delivery, answer, sent))
        self.on_send()

    def flush(self, timeout: float = 0.0) -> int:
        reports, self.reports = self.reports, []
        if self.silent:
            self.silent = timeout < 1  # the slices of the wait, not the last flush
            self.stop.clock.now += timeout if self.silent else 0
        for report, code, sent in reports:
            if code is None:
                self.actions.append(("taken", sent["itemId"]))
            if report is not None:
                report(None if code is None else KafkaError(code), None)
        return 0


class AwayCatalog(Catalog):
    """test_redelivery's catalog, a part of which can be away: `away[part]`
    is what it answers then (a status, a body, or a transport error raised),
    after `first[part]` calls it still answers. It serves OTHER too."""

    def __init__(self, path: Path, steps: dict[str, str] | None = None) -> None:
        super().__init__(path, steps or {})
        self.away: dict[str, int | str | Exception] = {}
        self.first: dict[str, int] = {}

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        part = ("token" if path == "/token" else
                "siblings" if path.endswith("/siblings") else
                "steps" if path.endswith("/steps") and request.method == "GET" else
                "fail" if path.endswith("/fail") else
                "segments" if path.startswith("/api/segments/") else
                "item" if path.startswith("/api/analyze/items/") and request.method == "GET"
                and path.count("/") == 4 else "other")
        answer = self.away.get(part, self.away.get("all"))
        if answer is not None:
            if self.first.get(part, 0) > 0:
                self.first[part] -= 1
            elif isinstance(answer, Exception):
                raise answer
            elif isinstance(answer, str):
                return httpx.Response(200, text=answer)
            else:
                return httpx.Response(answer, text="not now")
        if OTHER in path and request.method == "GET":
            if part == "item":
                return httpx.Response(200, json=self.detail(OTHER))
            return httpx.Response(200, json={"steps": {}, "items": []})
        return super().__call__(request)

    def failures(self) -> list[str]:
        return [body["reason"] for _m, path, body in self.writes if path.endswith("/fail")]


class Loop:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, path: Path) -> None:
        self.monkeypatch = monkeypatch
        self.clock = Clock()
        monkeypatch.setattr(kafka, "time", self.clock, raising=False)
        self.found = Detectors(monkeypatch)
        self.catalog = AwayCatalog(path)
        self.handed: list[tuple[str, list[int]]] = []

    def broker(self, *answers: object, events: list[dict] | None = None) -> Broker:
        events = [event()] if events is None else events
        return Broker(Stop(self.clock), events, answers)

    def run(self, broker: Broker, producers: list[Broker] | None = None) -> list[dict]:
        """One life of the worker, until the stop. Its log lines."""
        producers = [broker] if producers is None else producers
        self.monkeypatch.setattr(kafka, "build_consumer", lambda *a, **k: broker)
        self.monkeypatch.setattr(kafka, "build_producer",
                                 lambda *a, **k: producers.pop(0) if len(producers) > 1
                                 else producers[0])
        client = KatalogClient(BASE, f"{BASE}/token", "worker", "not-a-secret")
        client._http = httpx.Client(transport=httpx.MockTransport(self.catalog))
        with capture_logs() as logs:
            worker.run_event_consumer(
                client, "broker.test:9092", "analyzer-workers", CONSUMED, PRODUCED, "PLAINTEXT",
                "transcode", 0.0, broker.stop,
                lambda item: self.handed.append((item.id, broker.committed())))
        assert not [e for e in logs if e["event"] == "consumer.fatal"]
        return logs


@pytest.fixture
def loop(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Loop:
    path = tmp_path / "clip.mkv"
    path.write_bytes(b"\x1a\x45\xdf\xa3")
    return Loop(monkeypatch, path)


def lines(logs: list[dict], name: str) -> list[dict]:
    return [e for e in logs if e["event"] == name]


def undelivered(reason: str = "_MSG_TIMED_OUT", tries: int = ROUND) -> dict:
    return {"event": "consumer.handover_undelivered", "log_level": "error", "item_id": ITEM,
            "step": "transcode", "reason": reason, "tries": tries}


def away(reason: str) -> dict:
    return {"event": "consumer.catalog_unavailable", "log_level": "error", "item_id": ITEM,
            "reason": reason}


def back_after(stop: Stop, catalog: AwayCatalog, waits: int = 2) -> None:
    def answer_again(n: int) -> None:
        if n == waits:
            catalog.away = {}

    stop.on_wait = answer_again


# ------------------------------------------------------------------ the broker
def test_a_broker_that_refuses_leaves_the_message_uncommitted(loop: Loop) -> None:
    broker = loop.broker(*[REFUSED] * 100)

    def stop_after_two_rounds() -> None:
        if len(broker.did("seek")) == 2:
            broker.stop.set()

    broker.on_seek = stop_after_two_rounds
    logs = loop.run(broker)
    assert broker.committed() == [] and loop.handed == []
    # the message is read again, and the analysis is not run again
    assert broker.did("poll", "seek") == [("poll", 0), ("seek", 0), ("poll", 0), ("seek", 0)]
    assert loop.found.calls == PASS
    assert len(loop.catalog.segment_writes()) == 1
    # one line a round, each of them 300 s of tries
    assert lines(logs, "consumer.handover_undelivered") == [undelivered()] * 2
    assert len(broker.sends) == 2 * ROUND and loop.clock.now == 600
    assert lines(logs, "consumer.item_complete") == []


@pytest.mark.parametrize("refusal", [
    REFUSED, BufferError("queue full"), KafkaException(KafkaError(KafkaError._QUEUE_FULL)),
], ids=["report", "queue-full", "raised"])
@pytest.mark.parametrize("times", [2, ROUND + 3], ids=["within-a-round", "a-round-later"])
def test_a_broker_that_comes_back_gets_the_event_and_the_message_is_committed(
    loop: Loop, refusal: object, times: int,
) -> None:
    broker = loop.broker(*[refusal] * times)
    logs = loop.run(broker)
    assert broker.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]
    # the same event every time
    assert len({e["eventId"] for e in broker.sends}) == 1
    assert loop.found.calls == PASS
    assert len(loop.catalog.segment_writes()) == 1
    assert loop.handed == [(ITEM, [0])]
    assert len(lines(logs, "consumer.handover_undelivered")) == times // ROUND
    assert len(lines(logs, "consumer.item_complete")) == 1


def test_another_message_at_an_owed_offset_is_analyzed_for_itself(loop: Loop) -> None:
    # The broker refuses, and comes back without its log: another title's
    # message sits at the same partition and offset.
    broker = loop.broker(*[REFUSED] * ROUND)

    def a_new_log() -> None:
        broker.log = [Message({**event(), "itemId": OTHER}, 0)]

    broker.on_seek = a_new_log
    loop.run(broker)
    assert loop.found.calls.count("blackframe") == 2
    assert broker.did("taken", "commit") == [("taken", OTHER), ("commit", 0)]
    assert broker.sends[-1]["itemId"] == OTHER


def test_a_rebalance_during_the_wait_loses_nothing(loop: Loop) -> None:
    # The partition is taken away while the round runs: it can't be rewound.
    # Nothing is committed, and when it comes back the message is only sent.
    broker = loop.broker(*[REFUSED] * ROUND)
    seek = broker.seek
    revoked: list[int] = []

    def revoked_seek(to: TopicPartition) -> None:
        if not revoked:
            revoked.append(to.offset)
            raise KafkaException(KafkaError(KafkaError._STATE))
        seek(to)

    broker.seek = revoked_seek
    poll = broker.poll

    def assigned_again(timeout: float):
        if broker.position == 1 and not broker.committed() and len(revoked) == 1:
            broker.position = 0  # assigned again: from the committed offset
            revoked.append(0)
        return poll(timeout)

    broker.poll = assigned_again
    logs = loop.run(broker)
    assert [e["reason"] for e in lines(logs, "consumer.rewind_failed")] == ["_STATE"]
    assert broker.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]
    assert loop.found.calls == PASS


def test_a_stop_during_the_wait_ends_it_and_the_next_run_only_sends(loop: Loop) -> None:
    first = loop.broker(REFUSED)
    first.stop.on_wait = lambda _n: first.stop.set()
    loop.run(first)
    assert first.committed() == [] and first.stop.waited == [1]
    assert len(first.sends) == 1
    # a new process: the steps say the title is analyzed
    second = loop.broker()
    loop.run(second)
    assert second.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]
    assert loop.found.calls == PASS


@pytest.mark.parametrize("report", ["silent", None], ids=["none", "in-time"])
def test_a_stop_gives_the_send_in_flight_three_seconds(loop: Loop, report: str | None) -> None:
    broker = loop.broker(report)
    broker.on_send = broker.stop.set
    logs = loop.run(broker)
    if report is None:
        assert broker.committed() == [0]
    else:
        assert broker.committed() == []
        assert 3 <= loop.clock.now <= 4
        assert lines(logs, "consumer.handover_undelivered") == [undelivered("stopped", 1)]


def test_after_a_restart_a_retry_that_did_its_work_still_passes_the_chain_on(loop: Loop) -> None:
    # A retry ran the failed pass, the broker refused, the worker stopped.
    # Its steps are finished when the retry comes again: the event is still
    # owed, as the transcoder has not started.
    loop.catalog.steps = {**DONE, "blackframe": "pending"}
    first = loop.broker(REFUSED, events=[retry()])
    first.stop.on_wait = lambda _n: first.stop.set()
    loop.run(first)
    assert first.committed() == []
    second = loop.broker(events=[retry()])
    loop.run(second)
    assert second.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]
    assert loop.found.calls.count("blackframe") == 1


@pytest.mark.parametrize(("transcode", "sent"), [
    (None, True), ("pending", True), ("in_progress", False), ("done", False),
    ("failed", False), ("not_applicable", False),
])
def test_a_finished_retry_passes_on_only_while_the_transcoder_has_not_started(
    loop: Loop, transcode: str | None, sent: bool,
) -> None:
    loop.catalog.steps = {**DONE, **({"transcode": transcode} if transcode else {})}
    broker = loop.broker(events=[retry()])
    loop.run(broker)
    assert broker.taken() == ([ITEM] if sent else [])
    assert broker.committed() == [0]
    assert loop.found.calls == [] and loop.handed == []


def test_a_round_that_failed_is_followed_by_a_new_producer(loop: Loop) -> None:
    # A producer that met a fatal error refuses everything from then on.
    fatal = KafkaException(KafkaError(KafkaError._FATAL))
    broker = loop.broker(*[fatal] * 100)
    second = loop.broker()
    second.actions = broker.actions  # its sends are recorded with the rest
    logs = loop.run(broker, producers=[broker, second])
    assert lines(logs, "consumer.handover_undelivered") == [undelivered("_FATAL")]
    assert broker.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]
    assert len(second.sends) == 1 and loop.found.calls == PASS


def test_the_producer_reports_on_every_message_within_a_try(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict = {}
    monkeypatch.setattr(kafka, "Producer", seen.update)
    kafka.build_producer("broker.test:9092", "PLAINTEXT")
    assert seen["message.timeout.ms"] == 30_000
    assert seen["acks"] == "all"
    # the longest the loop goes without a poll over the hand-over is a round
    assert (kafka.SEND_SECONDS + 30) * 1000 < kafka.MAX_POLL_INTERVAL_MS


def test_the_clients_own_callback_reports_a_broker_that_is_not_there(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The real librdkafka producer, on a port nothing listens on.
    monkeypatch.setattr(kafka, "SEND_TIMEOUT_MS", 300)
    monkeypatch.setattr(kafka, "SEND_SECONDS", 0.0)
    with socket.socket() as held:
        held.bind(("127.0.0.1", 0))
        producer = kafka.build_producer(f"127.0.0.1:{held.getsockname()[1]}", "PLAINTEXT")
        with pytest.raises(kafka.Undelivered) as raised:
            kafka.produce_event(producer, PRODUCED, kafka.build_event(ITEM, step="transcode"),
                                threading.Event())
    assert (raised.value.reason, raised.value.tries) == ("_MSG_TIMED_OUT", 1)


# ----------------------------------------------------------------- the catalog
FAILURES = [
    (503, "http 503"),
    (500, "http 500"),
    (httpx.ConnectError("refused"), "ConnectError"),
    (httpx.ReadTimeout("slow"), "ReadTimeout"),
]


@pytest.mark.parametrize(("failure", "reason"), FAILURES,
                         ids=["503", "500", "refused", "timeout"])
@pytest.mark.parametrize("part", ["token", "item", "steps", "siblings", "all"])
def test_a_catalog_that_is_away_is_waited_for_before_the_analysis(
    loop: Loop, part: str, failure: int | Exception, reason: str,
) -> None:
    loop.catalog.away = {part: failure}
    broker = loop.broker()
    back_after(broker.stop, loop.catalog)
    logs = loop.run(broker)
    assert broker.did("seek", "taken", "commit") == [
        ("seek", 0), ("seek", 0), ("taken", ITEM), ("commit", 0)]
    assert broker.stop.waited == [30, 30]
    assert lines(logs, "consumer.catalog_unavailable") == [away(reason)] * 2
    assert loop.found.calls == PASS
    assert loop.catalog.failures() == []


def test_a_step_list_that_cannot_be_read_does_not_analyze_again(loop: Loop) -> None:
    loop.catalog.steps = dict(DONE)
    loop.catalog.away = {"steps": "<html>starting</html>"}
    broker = loop.broker()
    back_after(broker.stop, loop.catalog, 1)
    loop.run(broker)
    assert loop.found.calls == []
    assert broker.did("seek", "taken", "commit") == [("seek", 0), ("taken", ITEM), ("commit", 0)]


def test_the_step_list_the_analysis_reads_is_waited_for_too(loop: Loop) -> None:
    # The loop's own read is answered, the one before the passes is not.
    loop.catalog.away = {"steps": 503}
    loop.catalog.first = {"steps": 1}
    broker = loop.broker()
    back_after(broker.stop, loop.catalog, 1)
    loop.run(broker)
    assert loop.found.calls == PASS
    assert broker.did("seek", "commit") == [("seek", 0), ("commit", 0)]


@pytest.mark.parametrize(("failure", "reason"), FAILURES,
                         ids=["503", "500", "refused", "timeout"])
def test_segments_the_catalog_did_not_take_are_written_later_without_a_second_analysis(
    loop: Loop, failure: int | Exception, reason: str,
) -> None:
    loop.catalog.away = {"segments": failure}
    broker = loop.broker()
    back_after(broker.stop, loop.catalog)
    logs = loop.run(broker)
    assert broker.did("seek", "taken", "commit") == [
        ("seek", 0), ("seek", 0), ("taken", ITEM), ("commit", 0)]
    assert lines(logs, "consumer.catalog_unavailable") == [away(reason)] * 2
    assert loop.found.calls == PASS
    assert len(loop.catalog.segment_writes()) == 1
    assert loop.catalog.failures() == []


def test_segments_are_written_once_however_long_the_broker_refuses(loop: Loop) -> None:
    # The segments are in: a later round sends the event alone.
    broker = loop.broker(*[REFUSED] * ROUND)
    loop.run(broker)
    assert len(loop.catalog.segment_writes()) == 1
    assert broker.committed() == [0]


def test_a_title_the_catalog_cannot_be_told_failed_waits(loop: Loop) -> None:
    loop.catalog.path = loop.catalog.path.with_name("gone.mkv")
    loop.catalog.away = {"fail": 503}
    broker = loop.broker()
    back_after(broker.stop, loop.catalog)
    loop.run(broker)
    assert broker.did("seek", "taken", "commit") == [("seek", 0), ("seek", 0), ("commit", 0)]
    [reason] = loop.catalog.failures()
    assert reason.startswith("file missing: ")


@pytest.mark.parametrize("part", ["item", "segments"])
def test_an_answer_that_refuses_is_not_waited_for(loop: Loop, part: str) -> None:
    # A 4xx is no outage: the title is marked failed and the message done
    # with, as before.
    loop.catalog.away = {part: 403}
    broker = loop.broker()
    loop.run(broker)
    assert broker.committed() == [0] and broker.stop.waited == []
    assert broker.sends == []
    assert len(loop.catalog.failures()) == 1


def test_a_stop_while_the_catalog_is_away_leaves_the_message(loop: Loop) -> None:
    loop.catalog.away = {"all": 503}
    broker = loop.broker()
    broker.stop.on_wait = lambda _n: broker.stop.set()
    loop.run(broker)
    assert broker.committed() == [] and broker.stop.waited == [30]
    assert loop.found.calls == []
