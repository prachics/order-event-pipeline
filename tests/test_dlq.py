"""Dead-letter handling that does not need a broker: reading a parked message,
choosing what to replay, and how far the replayer may move."""

import json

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
    d = dead_letter(Msg(7, [*HEADERS, ("trace", bad)], value=bad))
    assert (d.raw_key, d.raw_value) == (b"o-1", bad)
    assert replay_headers(d) == [("eventId", E1.encode()), ("eventType", b"OrderPlaced"),
                                 ("trace", bad), ("replayedFrom", b"order.events.dlq/0/7")]
    assert d.payload == "\ufffd{"                   # readable, with a replacement character


def test_an_unreadable_payload_is_kept_as_text():
    assert dead_letter(Msg(1, HEADERS, value=b"not json")).payload == "not json"


def test_a_letter_replayed_and_parked_again_carries_one_replayed_from():
    again = dead_letter(Msg(9, [*HEADERS, ("replayedFrom", b"order.events.dlq/0/7")]))
    assert [k for k, _ in replay_headers(again)] == ["eventId", "eventType", "replayedFrom"]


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
