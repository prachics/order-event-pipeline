"""Dead-letter handling that does not need a broker: reading a parked message,
choosing what to replay, and how far the replayer may move."""

import json

from orderflow.dlq import DeadLetter, chosen, dead_letter, replay_headers, replayed_through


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


HEADERS = [("eventId", b"e-1"), ("eventType", b"OrderPlaced"), ("consumer", b"inventory"),
           ("reason", b"KeyError: 'items'"), ("source", b"order.events/0/41")]


def letter(offset, event_id="e-1", partition=0):
    return DeadLetter("order.events", partition, offset, "o-1", {}, event_id, "OrderPlaced",
                      "r", "inventory", "s")


def test_a_parked_message_is_read_back_with_its_reason_and_origin():
    d = dead_letter(Msg(7, HEADERS))
    assert (d.topic, d.offset, d.key, d.payload) == ("order.events", 7, "o-1", {"order_id": "o-1"})
    assert (d.event_id, d.event_type, d.reason, d.consumer, d.source) == (
        "e-1", "OrderPlaced", "KeyError: 'items'", "inventory", "order.events/0/41")


def test_an_unreadable_payload_is_kept_as_text():
    assert dead_letter(Msg(1, HEADERS, value=b"not json")).payload == "not json"


def test_a_replay_carries_the_original_event_id_and_type():
    assert replay_headers(letter(7)) == {"eventId": "e-1", "eventType": "OrderPlaced",
                                         "replayedFrom": "order.events.dlq/0/7"}


def test_replay_chooses_by_event_id_and_never_sends_a_letter_without_one():
    letters = [letter(1, "e-1"), letter(2, "e-2"), letter(3, "")]
    assert [d.offset for d in chosen(letters, None)] == [1, 2]
    assert [d.offset for d in chosen(letters, {"e-2"})] == [2]


def test_the_replayer_moves_only_past_replayed_letters_at_the_front():
    pending = [letter(1, "e-1"), letter(2, "e-2"), letter(3, "e-3"), letter(5, "e-5", 1)]
    assert replayed_through(pending, pending) == {0: 4, 1: 6}
    # e-2 was not chosen: the replayer stops before it, so it stays pending.
    assert replayed_through(pending, [pending[0], pending[2]]) == {0: 2}
    assert replayed_through(pending, [pending[1]]) == {}
    assert json.dumps(replayed_through([], [])) == "{}"
