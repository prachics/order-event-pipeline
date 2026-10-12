"""Dead-letter handling that does not need a broker: reading a parked message,
choosing what to replay, and how far the replayer may move."""

import json

import pytest

from orderflow.dlq import DeadLetter, chosen, dead_letter, replay_headers, replayed_through

E1, E2, E3, E5 = ("00000000-0000-4000-8000-00000000000" + n for n in "1235")


class Msg:
    def __init__(self, offset, headers, value=b'{"order_id": "o-1"}', partition=0):
        self._offset, self._headers, self._value, self._partition = (offset, headers, value,
                                                                      partition)

    def topic(self):
        return "order.events.dlq"

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def key(self):
        return b"o-1"

    def value(self):
        return self._value

    def headers(self):
        return self._headers


OWN = [("eventId", E1.encode()), ("eventType", b"OrderPlaced")]
PARKED = [("consumer", b"inventory"), ("reason", b"Invalid: OrderPlaced: items"),
          ("source", b"order.events/0/41")]
HEADERS = [("eventId", E1.encode()), ("eventType", b"OrderPlaced"), ("consumer", b"inventory"),
           ("reason", b"Invalid: OrderPlaced: items"), ("source", b"order.events/0/41")]


def letter(offset, event_id=E1, partition=0):
    return DeadLetter("order.events", partition, offset, "o-1", {}, event_id, "OrderPlaced",
                      "r", "inventory", "s")


def test_a_parked_message_is_read_back_with_its_reason_and_origin():
    d = dead_letter(Msg(7, HEADERS))
    assert (d.topic, d.offset, d.key, d.payload) == ("order.events", 7, "o-1", {"order_id": "o-1"})
    assert (d.event_id, d.event_type, d.reason, d.consumer, d.source) == (
        E1, "OrderPlaced", "Invalid: OrderPlaced: items", "inventory", "order.events/0/41")


def test_a_replay_sends_the_message_as_it_came_without_the_parking_headers():
    bad = b"\xff{"
    d = dead_letter(Msg(7, [*OWN, ("trace", bad), *PARKED], value=bad))
    assert (d.raw_key, d.raw_value) == (b"o-1", bad)
    assert replay_headers(d) == [("eventId", E1.encode()), ("eventType", b"OrderPlaced"),
                                 ("trace", bad), ("replayedFrom", b"order.events.dlq/0/7")]
    assert d.payload == "\ufffd{"                   # readable, with a replacement character


def test_an_unreadable_payload_is_kept_as_text():
    assert dead_letter(Msg(1, HEADERS, value=b"not json")).payload == "not json"


def test_a_letter_replayed_and_parked_again_carries_one_replayed_from():
    again = dead_letter(Msg(9, [*OWN, ("replayedFrom", b"order.events.dlq/0/7"), *PARKED]))
    assert [k for k, _ in replay_headers(again)] == ["eventId", "eventType", "replayedFrom"]


def test_the_events_own_headers_named_like_the_parking_ones_are_kept():
    own = [*OWN, ("reason", b"customer asked"), ("source", b"web")]
    letter = dead_letter(Msg(3, [*own, *PARKED]))
    assert replay_headers(letter)[:-1] == own
    assert (letter.reason, letter.source) == ("Invalid: OrderPlaced: items", "order.events/0/41")


@pytest.mark.parametrize("depth", [900, 990, 994, 1000, 2000])
def test_a_letter_too_deep_to_print_is_listed_with_its_text(monkeypatch, capsys, depth):
    import sys

    from orderflow import dlq
    deep = b"[" * depth + b"0" + b"]" * depth
    broker = Broker([Msg(0, HEADERS, value=deep), Msg(1, HEADERS)])
    for m in broker.messages:
        m.error = lambda: None
    monkeypatch.setattr(dlq, "_consumer", broker)
    monkeypatch.setattr(sys, "argv", ["orderflow.dlq", "list", "order.events"])
    dlq.main()
    shown = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [s["offset"] for s in shown] == [0, 1]
    assert shown[0]["payload"] in (deep.decode(), json.loads(deep))
    assert shown[1]["payload"] == {"order_id": "o-1"}


def test_replay_chooses_by_event_id_and_never_sends_a_letter_without_a_uuid_one():
    letters = [letter(1, E1), letter(2, E2), letter(3, ""), letter(4, "not-a-uuid")]
    assert [d.offset for d in chosen(letters, None)] == [1, 2]
    assert [d.offset for d in chosen(letters, {E2})] == [2]


def test_the_replayer_moves_only_past_replayed_letters_at_the_front():
    pending = [letter(1, E1), letter(2, E2), letter(3, E3), letter(5, E5, 1)]
    assert replayed_through(pending, pending) == {0: 4, 1: 6}
    # e-2 was not chosen: the replayer stops before it, so it stays pending.
    assert replayed_through(pending, [pending[0], pending[2]]) == {0: 2}
    assert replayed_through(pending, [pending[1]]) == {}
    assert json.dumps(replayed_through([], [])) == "{}"


def test_a_payload_nested_past_reading_is_kept_as_text():
    deep = b'{"a": ' * 100_000 + b"1" + b"}" * 100_000
    assert dead_letter(Msg(1, HEADERS, value=deep)).payload.startswith('{"a": {"a"')


def test_an_event_id_with_a_trailing_newline_is_never_replayed():
    assert chosen([letter(1, E1 + "\n"), letter(2, E2)], None) == [letter(2, E2)]


# replay() and pending() against stand-ins for the broker.

class Listing:
    def __init__(self, partitions=(0,), error=None):
        self.partitions, self.error = {p: None for p in partitions}, error


class Broker:
    """The dead-letter topic as a consumer sees it, and the commits made to it."""

    def __init__(self, messages=(), polls=None, listing=None):
        self.messages, self.commits = list(messages), []
        self.polls = list(polls) if polls is not None else None   # what poll() returns, in turn
        self.listing = listing if listing is not None else Listing()

    def __call__(self, bootstrap):
        return self

    def list_topics(self, topic, timeout):
        return type("Meta", (), {"topics": {topic: self.listing} if self.listing else {}})()

    def committed(self, parts, timeout):
        return [type("TP", (), {"partition": tp.partition, "offset": -1})() for tp in parts]

    def get_watermark_offsets(self, tp, timeout):
        return 0, len(self.messages)

    def assign(self, parts):
        self.queue = list(self.polls if self.polls is not None else self.messages)

    def poll(self, timeout):
        return self.queue.pop(0) if self.queue else None

    def commit(self, offsets, asynchronous):
        self.commits.append({tp.partition: tp.offset for tp in offsets})

    def close(self):
        pass


class Erroring(Msg):
    def error(self):
        return "broker transport failure"


class Producer:
    """Confirms, times out, refuses some, or confirms without calling back."""

    def __init__(self, behaviour="confirms", refuse=()):
        self.behaviour, self.refuse, self.sent, self.waiting = behaviour, set(refuse), [], []

    def __call__(self, bootstrap):
        return self

    def produce(self, topic, key, value, headers, on_delivery):
        self.sent.append(value)
        self.waiting.append(on_delivery)

    def flush(self, timeout):
        if self.behaviour == "times out":
            return len(self.waiting)
        for i, confirm in enumerate(self.waiting):
            if self.behaviour != "never calls back":
                confirm("refused" if len(self.sent) - len(self.waiting) + i in self.refuse
                        else None, None)
        self.waiting = []
        return 0


def msg(offset, event_id):
    m = Msg(offset, [("eventId", event_id.encode()), ("eventType", b"OrderPlaced"),
                     ("reason", b"r")], value=f'{{"n": {offset}}}'.encode())
    m.error = lambda: None
    return m


def test_a_poll_that_times_out_is_retried_and_the_scan_finishes(monkeypatch):
    from orderflow import dlq
    broker = Broker([msg(0, E1)], polls=[None, None, msg(0, E1)])
    monkeypatch.setattr(dlq, "_consumer", broker)
    assert [d.event_id for d in dlq.pending("order.events", "b")[0]] == [E1]


@pytest.mark.parametrize("broker", [
    Broker([msg(0, E1)], polls=[]),                       # never answers
    Broker([msg(0, E1)], polls=[Erroring(0, HEADERS)]),   # answers with an error
    Broker(listing=Listing(error=type("Error", (), {"code": lambda self: 5,     # leader
                                                     "__str__": lambda self: "no leader"})())),
])
def test_a_scan_that_cannot_reach_the_end_says_so(monkeypatch, broker):
    from orderflow import dlq
    monkeypatch.setattr(dlq, "_consumer", broker)
    with pytest.raises(dlq.IncompleteScan):
        dlq.pending("order.events", "b", deadline_seconds=0.2)


def test_a_dead_letter_topic_not_made_yet_has_no_letters(monkeypatch):
    from orderflow import dlq
    monkeypatch.setattr(dlq, "_consumer", Broker(listing=False))
    assert dlq.pending("order.events", "b") == ([], [])


@pytest.mark.parametrize("producer", [
    Producer("times out"), Producer(refuse={1}), Producer("never calls back"),
    Producer(refuse={0, 1, 2}),
])
def test_a_replay_not_confirmed_in_full_moves_the_replayer_nowhere(monkeypatch, producer):
    from orderflow import dlq
    broker = Broker([msg(0, E1), msg(1, E2), msg(2, E3)])
    monkeypatch.setattr(dlq, "_consumer", broker)
    monkeypatch.setattr(dlq, "_producer", producer)
    with pytest.raises(RuntimeError):
        dlq.replay("order.events", "b")
    assert broker.commits == []


def test_a_confirmed_replay_moves_the_replayer_past_the_replayed_front_only(monkeypatch):
    from orderflow import dlq
    broker = Broker([msg(0, E1), msg(1, E2), msg(2, E3)])
    monkeypatch.setattr(dlq, "_consumer", broker)
    producer = Producer()
    monkeypatch.setattr(dlq, "_producer", producer)
    assert [d.event_id for d in dlq.replay("order.events", "b", {E1, E3})] == [E1, E3]
    assert producer.sent == [b'{"n": 0}', b'{"n": 2}'] and broker.commits == [{0: 1}]


def test_a_failed_batch_keeps_the_batches_confirmed_before_it(monkeypatch):
    from orderflow import dlq
    broker = Broker([msg(0, E1), msg(1, E2), msg(2, E3)])
    monkeypatch.setattr(dlq, "_consumer", broker)
    monkeypatch.setattr(dlq, "_producer", Producer(refuse={2}))
    monkeypatch.setattr(dlq, "BATCH", 2)
    with pytest.raises(RuntimeError, match="2 replays confirmed"):
        dlq.replay("order.events", "b")
    assert broker.commits == [{0: 2}]
