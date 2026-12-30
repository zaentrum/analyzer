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
from analyzer.pipelines import chapters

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

    def subscribe(self, _topics: list[str], **_callbacks: object) -> None:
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
    is what it answers then (a status, a body, a response made by a call, or
    a transport error raised), after `first[part]` calls it still answers;
    for the paths of `broken` alone when that names a title. It serves OTHER
    too."""

    def __init__(self, path: Path, steps: dict[str, str] | None = None) -> None:
        super().__init__(path, steps or {})
        self.away: dict[str, object] = {}
        self.first: dict[str, int] = {}
        self.broken: str | None = None

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        part = ("token" if path == "/token" else
                "step" if "/steps/" in path and request.method == "PUT" else
                "siblings" if path.endswith("/siblings") else
                "steps" if path.endswith("/steps") and request.method == "GET" else
                "fail" if path.endswith("/fail") else
                "segments" if path.startswith("/api/segments/") else
                "item" if path.startswith("/api/analyze/items/") and request.method == "GET"
                and path.count("/") == 4 else "other")
        answer = self.away.get(part, self.away.get("all"))
        if answer is not None and (self.broken or "") in path:
            if self.first.get(part, 0) > 0:
                self.first[part] -= 1
            elif isinstance(answer, Exception):
                raise answer
            elif isinstance(answer, str):
                return httpx.Response(200, text=answer)
            elif callable(answer):
                return answer()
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


@pytest.mark.parametrize("status", [400, 422])
@pytest.mark.parametrize("part", ["item", "segments"])
def test_an_answer_that_refuses_is_not_waited_for(loop: Loop, part: str, status: int) -> None:
    # A 4xx of the title's own is no outage: the title is marked failed and,
    # the catalog having that, the message done with.
    loop.catalog.away = {part: status}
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


# ------------------------------------------------------ a 500 that does not end
# The waits of 30 s that make up the 300 s a message is waited with over it.
PATIENCE = 10


def two_titles() -> list[dict]:
    return [event(), {**event(), "itemId": OTHER}]


def left(catalog: AwayCatalog, item: str = ITEM) -> dict[str, str]:
    """The status each of the item's steps was last reported in."""
    return {path.rsplit("/", 1)[1]: body["status"] for method, path, body in catalog.writes
            if method == "PUT" and f"/items/{item}/steps/" in path}


def step_errors(catalog: AwayCatalog) -> set[str]:
    return {body["error"] for _m, path, body in catalog.writes
            if f"/items/{ITEM}/steps/" in path and body["status"] == "failed"}


def failed_titles(catalog: AwayCatalog) -> list[str]:
    return [path.split("/")[4] for _m, path, _b in catalog.writes if path.endswith("/fail")]


@pytest.mark.parametrize("status", [500, 501])
@pytest.mark.parametrize("part", ["item", "steps"])
def test_a_title_whose_read_keeps_answering_500_fails_and_the_next_one_goes_on(
    loop: Loop, part: str, status: int,
) -> None:
    loop.catalog.away = {part: status}
    loop.catalog.broken = ITEM
    broker = loop.broker(events=two_titles())
    logs = loop.run(broker)
    assert broker.stop.waited == [30] * PATIENCE
    assert lines(logs, "consumer.catalog_unavailable") == [away(f"http {status}")] * PATIENCE
    assert failed_titles(loop.catalog) == [ITEM]
    assert broker.did("taken", "commit") == [("commit", 0), ("taken", OTHER), ("commit", 1)]


def committed_at_each_wait(broker: Broker, change) -> list[int]:
    """What is committed while the loop waits; `change(waits)` is called then."""
    committed: list[int] = []

    def on_wait(waits: int) -> None:
        committed.extend(broker.committed())
        change(waits)

    broker.stop.on_wait = on_wait
    return committed


def test_a_catalog_that_answers_500_to_everything_of_a_title_holds_it_until_the_failure_is_recorded(
    loop: Loop,
) -> None:
    loop.catalog.away = {"all": 500}
    loop.catalog.broken = ITEM
    broker = loop.broker(events=two_titles())

    def change(waits: int) -> None:
        if waits == 3 * PATIENCE:
            loop.catalog.away = {"item": 500}  # reports are taken again

    committed = committed_at_each_wait(broker, change)
    logs = loop.run(broker)
    assert broker.stop.waited == [30] * (3 * PATIENCE) and committed == []
    assert failed_titles(loop.catalog) == [ITEM]
    assert lines(logs, "fail.report_failed")
    assert broker.did("taken", "commit") == [("commit", 0), ("taken", OTHER), ("commit", 1)]


# ------------------------------------------------------ a failure not recorded
# Also the 4xx that are of no title (401, 403, 408, 429).
REFUSALS = [401, 403, 408, 429]
NOT_TAKEN = [500, 501, 400, 409, 422, *REFUSALS]


@pytest.mark.parametrize("status", NOT_TAKEN)
def test_a_failed_title_is_not_committed_before_the_catalog_has_recorded_it(
    loop: Loop, status: int,
) -> None:
    # The segments are refused after the analysis, then the failure report.
    loop.catalog.away = {"segments": 400, "fail": status}
    broker = loop.broker()

    def change(waits: int) -> None:
        if waits == 3 * PATIENCE:
            loop.catalog.away = {}

    committed = committed_at_each_wait(broker, change)
    loop.run(broker)
    assert broker.stop.waited == [30] * (3 * PATIENCE) and committed == []
    assert failed_titles(loop.catalog) == [ITEM] and broker.committed() == [0]
    # only the report is made again: no second analysis, the segments not sent
    assert loop.found.calls == PASS and loop.catalog.segment_writes() == []
    assert broker.sends == []


@pytest.mark.parametrize("status", [503, *NOT_TAKEN])
def test_a_missing_file_is_not_committed_before_the_catalog_has_recorded_it(
    loop: Loop, status: int,
) -> None:
    loop.catalog.path = loop.catalog.path.with_name("gone.mkv")
    loop.catalog.away = {"fail": status}
    broker = loop.broker()
    back_after(broker.stop, loop.catalog, 3 * PATIENCE)
    loop.run(broker)
    assert broker.stop.waited == [30] * (3 * PATIENCE)
    assert len(failed_titles(loop.catalog)) == 1 and broker.committed() == [0]


def test_a_failure_of_a_title_the_catalog_does_not_know_is_not_waited_for(loop: Loop) -> None:
    loop.catalog.path = loop.catalog.path.with_name("gone.mkv")
    loop.catalog.away = {"fail": 404}
    broker = loop.broker()
    logs = loop.run(broker)
    assert broker.stop.waited == [] and broker.committed() == [0]
    assert [e["item_id"] for e in lines(logs, "fail.item_unknown")] == [ITEM]


@pytest.mark.parametrize(("status", "waits"), [(500, PATIENCE), (400, 0)])
def test_a_title_gone_meanwhile_is_committed_though_its_failure_is_not_taken(
    loop: Loop, status: int, waits: int,
) -> None:
    # Its item is read once; then the catalog knows it no more.
    loop.catalog.path = loop.catalog.path.with_name("gone.mkv")
    loop.catalog.away = {"item": 404, "fail": status}
    loop.catalog.first = {"item": 1}
    broker = loop.broker()
    logs = loop.run(broker)
    assert broker.stop.waited == [30] * waits and broker.committed() == [0]
    assert [e["item_id"] for e in lines(logs, "fail.item_unknown")] == [ITEM]


def test_a_reason_the_catalog_could_never_take_is_sent_so_that_it_can(loop: Loop) -> None:
    # No NUL (its database has none) and no lone surrogate (no UTF-8): sent as
    # they are, the report would be waited for without end.
    client = KatalogClient(BASE, f"{BASE}/token", "worker", "not-a-secret")
    client._http = httpx.Client(transport=httpx.MockTransport(loop.catalog))
    client.fail(ITEM, "file missing: a\x00b\udcff", reason_code="file-missing")
    assert loop.catalog.failures() == ["file missing: ab?"]


@pytest.mark.parametrize("status", [500, 400, *REFUSALS])
def test_segments_and_step_report_refused_leave_the_message_uncommitted(
    loop: Loop, status: int,
) -> None:
    # The passes' own step reports are taken; then the segments are refused,
    # and the report that the steps which found them failed.
    loop.catalog.away = {"segments": 500}
    broker = loop.broker()

    def change(waits: int) -> None:
        if waits == PATIENCE:
            loop.catalog.away = {"segments": 500, "step": status}
        if waits == 3 * PATIENCE:
            loop.catalog.away = {"segments": 500}

    committed = committed_at_each_wait(broker, change)
    logs = loop.run(broker)
    assert broker.stop.waited == [30] * (3 * PATIENCE) and committed == []
    assert {e["item_id"] for e in lines(logs, "segments.step_not_marked")} == {ITEM}
    assert left(loop.catalog) == NOT_STORED
    assert failed_titles(loop.catalog) == [ITEM] and broker.committed() == [0]
    assert loop.found.calls == PASS


def test_segments_the_catalog_takes_after_all_leave_their_steps_done(loop: Loop) -> None:
    # Refused with the step report, then taken: the title is not failed. The
    # first seven step writes are the passes' own.
    loop.catalog.away = {"segments": 400, "step": 400}
    loop.catalog.first = {"step": PASS_REPORTS}
    broker = loop.broker()
    back_after(broker.stop, loop.catalog, 3)
    loop.run(broker)
    assert broker.stop.waited == [30] * 3
    assert set(left(loop.catalog).values()) == {"done", "skipped"}
    assert len(loop.catalog.segment_writes()) == 1 and loop.catalog.failures() == []
    assert broker.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]


# --------------------------------------------------- refused, and of no title
@pytest.mark.parametrize("status", REFUSALS)
@pytest.mark.parametrize("part", ["item", "steps", "siblings", "segments"])
def test_a_refusal_that_is_of_no_title_is_waited_for_without_end(
    loop: Loop, part: str, status: int,
) -> None:
    loop.catalog.away = {part: status}
    broker = loop.broker()
    back_after(broker.stop, loop.catalog, 3 * PATIENCE)
    logs = loop.run(broker)
    assert broker.stop.waited == [30] * (3 * PATIENCE)
    assert lines(logs, "consumer.catalog_unavailable") == [away(f"http {status}")] * (3 * PATIENCE)
    assert loop.catalog.failures() == [] and loop.found.calls == PASS
    assert len(loop.catalog.segment_writes()) == 1
    assert broker.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]


@pytest.mark.parametrize("status", REFUSALS)
def test_a_refused_step_list_is_not_read_as_empty(loop: Loop, status: int) -> None:
    loop.catalog.steps = dict(DONE)
    loop.catalog.away = {"steps": status}
    broker = loop.broker()
    back_after(broker.stop, loop.catalog)
    loop.run(broker)
    assert loop.found.calls == []
    assert broker.did("seek", "taken", "commit") == [
        ("seek", 0), ("seek", 0), ("taken", ITEM), ("commit", 0)]


def test_the_wait_over_500_is_one_for_the_message_and_counts_no_outage(loop: Loop) -> None:
    # Six waits over the item read's 500, twenty over a 503 between them, and
    # four more over the segment write's 500: ten over 500 in all.
    loop.catalog.away = {"item": 500}
    broker = loop.broker()
    later = {4: {"item": 503}, 24: {"item": 500}, 26: {"segments": 500}}

    def change(waits: int) -> None:
        loop.catalog.away = later.get(waits, loop.catalog.away)

    broker.stop.on_wait = change
    loop.run(broker)
    assert broker.stop.waited == [30] * (PATIENCE + 20)
    assert failed_titles(loop.catalog) == [ITEM]
    assert broker.committed() == [0] and broker.sends == []
    assert loop.found.calls == PASS


def test_each_message_is_waited_with_for_itself(loop: Loop) -> None:
    loop.catalog.away = {"item": 500}
    broker = loop.broker(events=two_titles())
    loop.run(broker)
    assert broker.stop.waited == [30] * (2 * PATIENCE)
    assert failed_titles(loop.catalog) == [ITEM, OTHER]
    assert broker.committed() == [0, 1]


@pytest.mark.parametrize("failure", [502, 503, 504, httpx.ConnectError("refused")],
                         ids=["502", "503", "504", "refused"])
def test_a_catalog_that_is_away_is_waited_for_past_five_minutes(
    loop: Loop, failure: int | Exception,
) -> None:
    loop.catalog.away = {"item": failure}
    broker = loop.broker()
    back_after(broker.stop, loop.catalog, 3 * PATIENCE)
    loop.run(broker)
    assert broker.stop.waited == [30] * (3 * PATIENCE)
    assert loop.catalog.failures() == []
    assert broker.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]


def test_a_siblings_list_that_keeps_answering_500_is_gone_without(loop: Loop) -> None:
    # As a refused one: the title is analyzed without the comparison.
    loop.catalog.away = {"siblings": 500}
    broker = loop.broker()
    logs = loop.run(broker)
    assert broker.stop.waited == [30] * PATIENCE
    assert len(lines(logs, "chromaprint.siblings_failed")) == 1
    assert loop.catalog.failures() == [] and loop.found.calls == PASS
    assert broker.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]


# What a pass of the fakes leaves of its steps when its segments are not stored:
# failed where it found some, as it was where it found none.
NOT_STORED = {"tidb": "failed", "subtitle": "failed", "blackframe": "failed",
              "silence": "skipped", "chapter": "done"}


@pytest.mark.parametrize(("status", "waits"), [(500, PATIENCE), (409, 0), (400, 0)])
def test_segments_that_are_not_stored_leave_no_step_finished_that_found_them(
    loop: Loop, status: int, waits: int,
) -> None:
    loop.catalog.away = {"segments": status}
    loop.catalog.broken = ITEM
    broker = loop.broker(events=two_titles())
    loop.run(broker)
    assert broker.stop.waited == [30] * waits
    assert left(loop.catalog) == NOT_STORED
    assert step_errors(loop.catalog) == {f"segments not stored: http {status}"}
    assert failed_titles(loop.catalog) == [ITEM]
    assert broker.did("taken", "commit") == [("commit", 0), ("taken", OTHER), ("commit", 1)]


def test_the_chapter_step_is_failed_too_when_its_segments_are_not_stored(
    loop: Loop, monkeypatch: pytest.MonkeyPatch,
) -> None:
    opening = {"kind": "intro", "startMs": 0, "endMs": 30_000, "source": "chapter",
               "confidence": 0.9, "label": "Intro"}
    monkeypatch.setattr(chapters, "detect", lambda *_a, **_k: chapters.ChapterResult(
        segments=[dict(opening)], chapters=[{"title": "Intro", "startMs": 0, "endMs": 30_000}]))
    loop.catalog.away = {"segments": 500}
    loop.run(loop.broker())
    assert left(loop.catalog) == {**NOT_STORED, "chapter": "failed"}


def test_the_retry_of_a_title_whose_segments_were_not_stored_writes_them(loop: Loop) -> None:
    loop.catalog.away = {"segments": 500}
    loop.run(loop.broker())
    assert loop.catalog.segment_writes() == []
    loop.catalog.away = {}
    again = loop.broker(events=[retry()])
    loop.run(again)
    [written] = loop.catalog.segment_writes()
    assert {s["source"] for s in written} == {"tidb", "subtitle", "blackframe"}
    assert set(left(loop.catalog).values()) == {"done", "skipped"}
    assert again.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]


# ----------------------------------------------- done once the segments are in
# A pass of the fakes: tidb, subtitle and blackframe find segments, the chapter
# step finds none (it has chapters), silence finds nothing.
FINDERS = ["tidb", "subtitle", "blackframe"]
STORED = {"tidb": "done", "subtitle": "done", "blackframe": "done",
          "silence": "skipped", "chapter": "done"}
NOT_YET = {**STORED, **{step: "in_progress" for step in FINDERS}}
# The step reports of that pass before its segments are written.
PASS_REPORTS = 7


def reports(catalog: AwayCatalog) -> list[object]:
    """The step reports and the segment writes, in the order the catalog took
    them."""
    return ["segments" if path.startswith("/api/segments/")
            else (path.rsplit("/", 1)[1], body["status"])
            for method, path, body in catalog.writes
            if method == "PUT" and ("/steps/" in path or path.startswith("/api/segments/"))]


def stop_at_the_first_wait(broker: Broker) -> None:
    broker.stop.on_wait = lambda _n: broker.stop.set()


def restarted(loop: Loop) -> Broker:
    """Another life of the worker against a catalog that takes everything: the
    message comes again, and nothing of what was left to do is remembered."""
    loop.catalog.away = {}
    again = loop.broker()
    loop.run(again)
    return again


def assert_run_again_and_stored(loop: Loop, again: Broker) -> None:
    [written] = loop.catalog.segment_writes()
    assert {s["source"] for s in written} == set(FINDERS)
    assert loop.catalog.steps == STORED
    assert [loop.found.calls.count(step) for step in FINDERS] == [2, 2, 2]
    assert again.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]


def test_a_step_that_found_segments_is_done_only_once_they_are_stored(loop: Loop) -> None:
    loop.run(loop.broker())
    assert reports(loop.catalog) == [
        ("tidb", "in_progress"),
        ("chapter", "in_progress"), ("chapter", "done"),  # no segments: at once
        ("subtitle", "in_progress"),
        ("blackframe", "in_progress"),
        ("silence", "in_progress"), ("silence", "skipped"),  # nothing: at once
        "segments",
        ("tidb", "done"), ("subtitle", "done"), ("blackframe", "done"),
    ]


def test_the_chapter_step_is_done_after_its_segments_with_what_it_read(
    loop: Loop, monkeypatch: pytest.MonkeyPatch,
) -> None:
    opening = {"kind": "intro", "startMs": 0, "endMs": 30_000, "source": "chapter",
               "confidence": 0.9, "label": "Intro"}
    monkeypatch.setattr(chapters, "detect", lambda *_a, **_k: chapters.ChapterResult(
        segments=[dict(opening)], chapters=[{"title": "Intro", "startMs": 0, "endMs": 30_000}]))
    loop.run(loop.broker())
    order = reports(loop.catalog)
    assert order.index(("chapter", "done")) > order.index("segments")
    [details] = [body.get("details") for _m, path, body in loop.catalog.writes
                 if path.endswith("/steps/chapter") and body["status"] == "done"]
    assert details == "chapters=1 found=1"


@pytest.mark.parametrize("failure", [503, 403, httpx.ConnectError("refused")],
                         ids=["503", "403", "refused"])
def test_a_restart_before_the_segments_are_stored_runs_the_steps_again(
    loop: Loop, failure: int | Exception,
) -> None:
    loop.catalog.away = {"segments": failure}
    first = loop.broker()
    stop_at_the_first_wait(first)
    loop.run(first)
    assert first.committed() == []
    left_then = dict(loop.catalog.steps)
    assert_run_again_and_stored(loop, restarted(loop))
    assert left_then == NOT_YET


def test_a_restart_before_a_refused_write_is_reported_runs_the_steps_again(loop: Loop) -> None:
    # The segments are refused, and then the report that the steps which found
    # them failed.
    def refused() -> httpx.Response:
        loop.catalog.away["step"] = 400
        return httpx.Response(400, text="not this")

    loop.catalog.away = {"segments": refused}
    first = loop.broker()
    stop_at_the_first_wait(first)
    loop.run(first)
    assert first.committed() == []
    left_then = dict(loop.catalog.steps)
    assert_run_again_and_stored(loop, restarted(loop))
    assert left_then == NOT_YET


@pytest.mark.parametrize("failure", [503, 401, 500], ids=["503", "401", "500"])
def test_a_done_report_the_catalog_did_not_take_holds_the_message(
    loop: Loop, failure: int,
) -> None:
    loop.catalog.away = {"step": failure}
    loop.catalog.first = {"step": PASS_REPORTS}
    broker = loop.broker()
    held: list[tuple[list[int], dict]] = []

    def change(waits: int) -> None:
        held.append((broker.committed(), dict(loop.catalog.steps)))
        if waits == 2:
            loop.catalog.away = {}

    broker.stop.on_wait = change
    loop.run(broker)
    assert held == [([], NOT_YET)] * 2
    # only the reports are made again: no second analysis, no second write
    assert loop.catalog.steps == STORED and loop.found.calls == PASS
    assert len(loop.catalog.segment_writes()) == 1
    assert broker.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]


def test_a_restart_before_the_done_reports_runs_the_steps_again(loop: Loop) -> None:
    loop.catalog.away = {"step": 503}
    loop.catalog.first = {"step": PASS_REPORTS}
    first = loop.broker()
    stop_at_the_first_wait(first)
    loop.run(first)
    assert first.committed() == [] and first.sends == []
    assert loop.catalog.steps == NOT_YET
    again = restarted(loop)
    assert loop.catalog.steps == STORED
    assert len(loop.catalog.segment_writes()) == 2  # the same set, written again
    assert loop.catalog.segment_writes()[0] == loop.catalog.segment_writes()[1]
    assert again.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]


@pytest.mark.parametrize(("status", "waits"), [(400, 0), (409, 0), (500, PATIENCE)])
def test_a_done_report_the_catalog_refuses_does_not_fail_the_title(
    loop: Loop, status: int, waits: int,
) -> None:
    # The segments are in. The step stays in progress: the catalog's reaper
    # takes it for a dead run and retries it.
    loop.catalog.away = {"step": status}
    loop.catalog.first = {"step": PASS_REPORTS}
    broker = loop.broker()
    logs = loop.run(broker)
    assert broker.stop.waited == [30] * waits
    assert loop.catalog.steps == NOT_YET and loop.catalog.failures() == []
    assert [e["step"] for e in lines(logs, "step.upsert_failed")] == FINDERS
    assert broker.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]


def test_a_step_keeps_saying_it_is_in_progress_while_its_segments_are_not_taken(
    loop: Loop, monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 45 waits of 30 s: a beat every 10 minutes of them, so the catalog's
    # reaper takes no step for dead.
    monkeypatch.setattr(worker, "time", loop.clock)
    loop.catalog.away = {"segments": 503}
    broker = loop.broker()
    back_after(broker.stop, loop.catalog, 45)
    loop.run(broker)
    order = reports(loop.catalog)
    assert [r for r in order[PASS_REPORTS:] if r != "segments"] == [
        *[(step, "in_progress") for step in FINDERS] * 2,
        *[(step, "done") for step in FINDERS]]
    assert loop.catalog.steps == STORED


def test_no_step_is_said_to_be_in_progress_once_it_is_reported_failed(
    loop: Loop, monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The write is refused and tidb reported failed; the next report is not
    # taken, and then the catalog is away for longer than a beat.
    monkeypatch.setattr(worker, "time", loop.clock)
    loop.catalog.away = {"segments": 400, "step": 503}
    loop.catalog.first = {"step": PASS_REPORTS + 1}
    broker = loop.broker()

    def change(waits: int) -> None:
        if waits == 1:
            loop.catalog.away = {"segments": 503}
        if waits == 45:
            loop.catalog.away = {}

    broker.stop.on_wait = change
    loop.run(broker)
    assert [status for step, status in (r for r in reports(loop.catalog) if r != "segments")
            if step == "tidb"] == ["in_progress", "failed", "done"]


ALL_WAITING = dict.fromkeys(STORED, "pending")


def test_steps_set_waiting_while_the_write_waits_are_left_so(loop: Loop) -> None:
    # The catalog takes no segments; meanwhile the title is given another
    # file, say: the marks of the old one are not written after it.
    loop.catalog.away = {"segments": 503}
    broker = loop.broker()

    def change(waits: int) -> None:
        if waits == 2:
            loop.catalog.steps.update(ALL_WAITING)
            loop.catalog.away = {}

    broker.stop.on_wait = change
    loop.run(broker)
    assert loop.catalog.segment_writes() == []
    assert loop.catalog.steps == ALL_WAITING
    assert broker.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]


def test_steps_set_waiting_as_the_segments_are_written_are_not_said_done(
    loop: Loop, monkeypatch: pytest.MonkeyPatch,
) -> None:
    write = KatalogClient.upload_segments

    def write_then_reset(
        client: KatalogClient, item_id: str, segments: list[dict], **of: object,
    ) -> None:
        write(client, item_id, segments, **of)
        loop.catalog.steps.update(ALL_WAITING)

    monkeypatch.setattr(KatalogClient, "upload_segments", write_then_reset)
    broker = loop.broker()
    loop.run(broker)
    assert len(loop.catalog.segment_writes()) == 1
    assert loop.catalog.steps == ALL_WAITING
    assert broker.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]


def test_a_step_whose_start_the_catalog_missed_is_not_taken_for_reset(loop: Loop) -> None:
    # tidb's in_progress is refused: it reads pending, as it was.
    loop.catalog.steps = {"tidb": "pending"}

    def once() -> httpx.Response:
        del loop.catalog.away["step"]
        return httpx.Response(500, text="not now")

    loop.catalog.away = {"step": once}
    loop.run(loop.broker())
    assert len(loop.catalog.segment_writes()) == 1
    assert loop.catalog.steps == STORED


def test_a_failed_report_its_retry_claimed_does_not_end_the_failure(loop: Loop) -> None:
    # The write is refused and tidb reported failed; the next report is not
    # taken, and meanwhile the catalog claims tidb's retry. No reset: the
    # title fails all the same.
    loop.catalog.away = {"segments": 400, "step": 503}
    loop.catalog.first = {"step": PASS_REPORTS + 1}
    broker = loop.broker()

    def change(waits: int) -> None:
        if waits == 1:
            loop.catalog.steps["tidb"] = "pending"
            loop.catalog.away = {"segments": 400}

    broker.stop.on_wait = change
    loop.run(broker)
    assert {loop.catalog.steps[step] for step in FINDERS} == {"failed"}
    assert failed_titles(loop.catalog) == [ITEM]


def test_a_refused_write_of_an_empty_set_fails_the_steps_that_found_segments(
    loop: Loop,
) -> None:
    # A movie keeps no recap: what the subtitles found is not among the set.
    # The step is failed all the same, not left for the title's failure to skip.
    detail = loop.catalog.detail
    loop.catalog.detail = lambda item_id: {**detail(item_id), "type": "movie"}
    loop.found.found.update(tidb=[], blackframe=[])
    loop.catalog.away = {"segments": 400}
    loop.run(loop.broker())
    assert loop.catalog.steps["subtitle"] == "failed"
    assert failed_titles(loop.catalog) == [ITEM]


def test_a_step_that_cannot_be_reported_failed_is_waited_for(loop: Loop) -> None:
    loop.catalog.away = {"segments": 500}
    broker = loop.broker()

    def change(waits: int) -> None:
        if waits == PATIENCE:
            loop.catalog.away = {"segments": 500, "step": 503}
        if waits == PATIENCE + 1:
            loop.catalog.away = {"segments": 500}

    broker.stop.on_wait = change
    loop.run(broker)
    assert broker.stop.waited == [30] * (PATIENCE + 1)
    assert left(loop.catalog) == NOT_STORED
    assert failed_titles(loop.catalog) == [ITEM] and broker.committed() == [0]


# ------------------------------------------------------------------- the token
def refusal(status: int):
    """A token endpoint's refusal, which repeats what it was sent."""
    return lambda: httpx.Response(status, json={
        "error": "invalid_client", "error_description": "wrong secret: not-a-secret"})


@pytest.mark.parametrize("status", [400, 401, 403, 404, 500])
def test_a_token_that_is_refused_is_waited_for_and_drains_nothing(
    loop: Loop, status: int,
) -> None:
    loop.catalog.away = {"token": refusal(status)}
    broker = loop.broker(events=two_titles())
    back_after(broker.stop, loop.catalog, 2 * PATIENCE)
    logs = loop.run(broker)
    assert broker.stop.waited == [30] * (2 * PATIENCE)
    assert loop.catalog.failures() == []
    assert broker.did("taken", "commit") == [
        ("taken", ITEM), ("commit", 0), ("taken", OTHER), ("commit", 1)]
    assert lines(logs, "oidc.token_refused") == [{
        "event": "oidc.token_refused", "log_level": "error", "reason": f"http {status}",
        "error": "invalid_client"}] * (2 * PATIENCE)
    assert "not-a-secret" not in json.dumps(logs, default=str)


def test_a_secret_changed_during_a_title_keeps_its_segments_for_later(loop: Loop) -> None:
    # The first token holds until the catalog refuses it: then there is none.
    loop.catalog.away = {"token": 401, "segments": 401}
    loop.catalog.first = {"token": 1}
    broker = loop.broker()
    back_after(broker.stop, loop.catalog, 3)
    loop.run(broker)
    assert broker.stop.waited == [30] * 3
    assert loop.catalog.failures() == [] and loop.found.calls == PASS
    assert len(loop.catalog.segment_writes()) == 1
    assert broker.did("taken", "commit") == [("taken", ITEM), ("commit", 0)]


# --------------------------- the steps not stored, with the title's failure
class TakingCatalog(AwayCatalog):
    """A catalog that takes the steps not stored with the title's failure: its
    step list says so, and a failure's answer lists them. With `echoes` False
    an older one answers the failure, the list unread."""

    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.echoes = True

    def __call__(self, request: httpx.Request) -> httpx.Response:
        answer = super().__call__(request)
        path = request.url.path
        if answer.status_code != 200 or path == "/token" or OTHER in path:
            return answer
        if request.method == "GET" and path.endswith("/steps"):
            return httpx.Response(200, json={**answer.json(), "takesUnstoredSteps": True})
        if path.endswith("/fail") and self.echoes:
            named = json.loads(request.content).get("unstoredSteps", [])
            self.steps.update(dict.fromkeys(named, "failed"))
            return httpx.Response(200, json={"unstoredSteps": named})
        return answer


@pytest.fixture
def taking(loop: Loop) -> Loop:
    loop.catalog = TakingCatalog(loop.catalog.path)
    return loop


def fail_reports(catalog: AwayCatalog) -> list[dict]:
    return [body for _m, path, body in catalog.writes if path.endswith("/fail")]


def reported_failed(catalog: AwayCatalog) -> list[str]:
    return [path.rsplit("/", 1)[1] for _m, path, body in catalog.writes
            if "/steps/" in path and body["status"] == "failed"]


def test_a_catalog_that_takes_them_hears_of_the_steps_in_one_report(taking: Loop) -> None:
    taking.catalog.away = {"segments": 400}
    broker = taking.broker()
    taking.run(broker)
    [report] = fail_reports(taking.catalog)
    assert report["unstoredSteps"] == FINDERS
    assert report["reason"].startswith("Client error '400 Bad Request'")
    assert reported_failed(taking.catalog) == []
    assert taking.catalog.steps == {**STORED, **dict.fromkeys(FINDERS, "failed")}
    assert broker.committed() == [0]


def test_a_restart_before_the_one_report_is_taken_runs_the_steps_again(taking: Loop) -> None:
    taking.catalog.away = {"segments": 400, "fail": 400}
    first = taking.broker()
    stop_at_the_first_wait(first)
    taking.run(first)
    assert first.committed() == []
    left_then = dict(taking.catalog.steps)
    assert_run_again_and_stored(taking, restarted(taking))
    assert left_then == NOT_YET


def test_the_one_report_is_made_again_until_it_is_taken(taking: Loop) -> None:
    taking.catalog.away = {"segments": 400, "fail": 503}
    broker = taking.broker()
    back_after(broker.stop, taking.catalog, 2)
    taking.run(broker)
    assert [report["unstoredSteps"] for report in fail_reports(taking.catalog)] == [FINDERS]
    assert taking.found.calls == PASS
    assert broker.committed() == [0]


def test_steps_an_older_catalog_skipped_are_reported_failed_after_all(taking: Loop) -> None:
    # The list said the catalog takes them; the failure is answered without:
    # an older one, during a rollout.
    taking.catalog.echoes = False
    taking.catalog.away = {"segments": 400}
    broker = taking.broker()
    taking.run(broker)
    assert [path.rsplit("/", 1)[1] for _m, path, body in taking.catalog.writes
            if path.endswith("/fail") or body.get("status") == "failed"] == ["fail", *FINDERS]
    assert broker.committed() == [0]


def test_the_reports_after_an_older_catalogs_answer_are_waited_for(taking: Loop) -> None:
    taking.catalog.echoes = False
    taking.catalog.away = {"segments": 400, "step": 503}
    taking.catalog.first = {"step": PASS_REPORTS}
    broker = taking.broker()
    held: list[list[int]] = []

    def change(waits: int) -> None:
        held.append(broker.committed())
        if waits == 2:
            taking.catalog.away = {}

    broker.stop.on_wait = change
    taking.run(broker)
    assert held == [[], []]
    assert reported_failed(taking.catalog) == FINDERS
    assert broker.committed() == [0]


def test_a_step_whose_start_the_catalog_missed_is_reported_by_itself(taking: Loop) -> None:
    # tidb's in_progress is refused: to the catalog the step waits, as one set
    # waiting again does, and the report would leave it so.
    def once() -> httpx.Response:
        del taking.catalog.away["step"]
        return httpx.Response(400, text="not this")

    taking.catalog.away = {"step": once, "segments": 400}
    taking.run(taking.broker())
    assert reported_failed(taking.catalog) == ["tidb"]
    [report] = fail_reports(taking.catalog)
    assert report["unstoredSteps"] == ["subtitle", "blackframe"]


def test_the_steps_stay_for_the_one_report_while_another_waits_for_its_own(
    taking: Loop,
) -> None:
    # tidb, whose start was missed, is reported by itself, and that report is
    # not taken at once: the others are still for the report of the failure.
    away = taking.catalog.away
    writes: list[int] = []

    def missed() -> httpx.Response:
        del away["step"]
        return httpx.Response(400, text="not this")

    def not_now() -> httpx.Response:
        del away["step"]
        return httpx.Response(503)

    def refused() -> httpx.Response:
        if not writes:
            away["step"] = not_now
        writes.append(1)
        return httpx.Response(400, text="not this")

    away.update(step=missed, segments=refused)
    broker = taking.broker()
    taking.run(broker)
    assert broker.stop.waited == [30] and len(writes) == 2
    assert reported_failed(taking.catalog) == ["tidb"]
    [report] = fail_reports(taking.catalog)
    assert report["unstoredSteps"] == ["subtitle", "blackframe"]
    assert broker.committed() == [0]


def test_a_step_list_that_keeps_answering_500_has_the_steps_reported_one_by_one(
    taking: Loop,
) -> None:
    # The segments are refused, and from then on the list that says what the
    # catalog takes answers 500: past its wait that says nothing.
    def refused() -> httpx.Response:
        taking.catalog.away["steps"] = 500
        return httpx.Response(400, text="not this")

    taking.catalog.away = {"segments": refused}
    broker = taking.broker()
    taking.run(broker)
    assert broker.stop.waited == [30] * PATIENCE
    assert reported_failed(taking.catalog) == FINDERS
    [report] = fail_reports(taking.catalog)
    assert "unstoredSteps" not in report
    assert broker.committed() == [0]


def test_an_older_catalog_is_told_of_the_steps_one_by_one(loop: Loop) -> None:
    loop.catalog.away = {"segments": 400}
    loop.run(loop.broker())
    assert reported_failed(loop.catalog) == FINDERS
    [report] = fail_reports(loop.catalog)
    assert "unstoredSteps" not in report
