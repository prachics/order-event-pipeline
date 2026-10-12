"""Dead letters: inspect them, and send them back once their cause is fixed.

    python -m orderflow.dlq list order.events
    python -m orderflow.dlq replay order.events [--event-id ID ...]

A consumer parks a message it cannot apply in `<topic>.dlq` as it came, adding who
parked it, why and where it was read. A parked event was never marked processed, so
replaying it (the original key, value and headers, byte for byte, back on its
topic) applies it once if the cause is gone, and parks it again if not. A replay is
at least once: the replayer's consumer group moves past letters only once the broker
has confirmed their resend, and only past the unbroken run of replayed letters at
the front of each partition, so `list` shows what is still waiting; a letter sent
again after an interruption is harmless, since an event id is applied once.
"""

from __future__ import annotations

import argparse
import json
import time
from dataclasses import dataclass, field
from typing import Any, Protocol

from orderflow.consumer import EVENT_ID

GROUP = "dlq-replayer"
RAW = ("raw_key", "raw_value", "raw_headers")
SCAN_SECONDS = 30.0     # how long reading a partition up to its end may take
BATCH = 500             # letters resent, and confirmed, at a time


class IncompleteScan(Exception):
    """The dead-letter topic could not be read to its end: what was read is not all."""


@dataclass(frozen=True)
class DeadLetter:
    topic: str              # the original topic, where a replay sends it back
    partition: int
    offset: int             # in the dead-letter topic
    key: str
    payload: Any
    event_id: str
    event_type: str
    reason: str
    consumer: str
    source: str             # topic/partition/offset it was first read from
    # The message as it came, for the replay.
    raw_key: bytes | None = field(default=None, repr=False)
    raw_value: bytes | None = field(default=None, repr=False)
    raw_headers: tuple[tuple[str, bytes], ...] = field(default=(), repr=False)


class Message(Protocol):
    def topic(self) -> str: ...
    def partition(self) -> int: ...
    def offset(self) -> int: ...
    def key(self) -> bytes | None: ...
    def value(self) -> bytes | None: ...
    def headers(self) -> list[tuple[str, bytes]] | None: ...


def dead_letter(message: Message) -> DeadLetter:
    """A parked message, readable whatever its bytes (text that is not UTF-8 is shown
    with replacement characters; the raw bytes are what a replay sends)."""
    raw = list(message.headers() or [])
    headers = {k: v.decode(errors="replace") for k, v in raw if v is not None}
    text = (message.value() or b"").decode(errors="replace")
    try:
        payload = json.loads(text)
    except (ValueError, RecursionError):       # not JSON, or nested past reading
        payload = text
    return DeadLetter(message.topic().removesuffix(".dlq"), message.partition(), message.offset(),
                      (message.key() or b"").decode(errors="replace"), payload,
                      headers.get("eventId", ""), headers.get("eventType", ""),
                      headers.get("reason", ""), headers.get("consumer", ""),
                      headers.get("source", ""), message.key(), message.value(),
                      tuple(_original(raw)))


def _original(headers: list) -> list:
    """The message's own headers: without the three the consumer appended when it
    parked it, nor the replayedFrom a replay appended before that. A header of the
    event's own that has one of those names is kept."""
    if [k for k, _ in headers[-3:]] == ["consumer", "reason", "source"]:
        headers = headers[:-3]
    if headers and headers[-1][0] == "replayedFrom":
        headers = headers[:-1]
    return headers


def listing(letter: DeadLetter) -> str:
    """A letter as `list` prints it, one JSON object on a line, without the raw bytes;
    a payload too deeply nested to write out is shown as its text."""
    shown = {name: getattr(letter, name) for name in DeadLetter.__dataclass_fields__
             if name not in RAW}
    try:
        return json.dumps(shown)
    except (RecursionError, ValueError, TypeError):
        shown["payload"] = (letter.raw_value or b"").decode(errors="replace")
        return json.dumps(shown)


def replay_headers(letter: DeadLetter) -> list[tuple[str, bytes]]:
    """The original event's headers, so consumers deduplicate and route it as before,
    plus where the replay came from."""
    return [*letter.raw_headers,
            ("replayedFrom", f"{letter.topic}.dlq/{letter.partition}/{letter.offset}".encode())]


def chosen(letters: list[DeadLetter], event_ids: set[str] | None) -> list[DeadLetter]:
    """Replayable letters, filtered to `event_ids` if given. A letter without a UUID
    event id (an unreadable message) cannot be applied once, so it is never replayed."""
    return [d for d in letters if EVENT_ID.fullmatch(d.event_id)
            and (event_ids is None or d.event_id in event_ids)]


def pending(topic: str, bootstrap: str,
            deadline_seconds: float = SCAN_SECONDS) -> tuple[list[DeadLetter], list]:
    """Every dead letter the replayer has not passed yet, and the messages behind them.
    Each partition is read up to the end it had when the scan began; a poll that
    times out is retried until the deadline, after which, or on a broker error, the
    scan raises IncompleteScan rather than report a partial backlog as all of it. A
    dead-letter topic that does not exist yet has no letters."""
    from confluent_kafka import KafkaError, TopicPartition

    consumer = _consumer(bootstrap)
    try:
        listing = consumer.list_topics(f"{topic}.dlq", timeout=10).topics.get(f"{topic}.dlq")
        if listing is None or (listing.error is not None
                               and listing.error.code() == KafkaError.UNKNOWN_TOPIC_OR_PART):
            return [], []
        if listing.error is not None:
            raise IncompleteScan(f"{topic}.dlq: {listing.error}")
        parts = [TopicPartition(f"{topic}.dlq", p) for p in listing.partitions]
        committed = {tp.partition: tp.offset for tp in consumer.committed(parts, timeout=10)}
        messages = []
        for tp in parts:
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            start = committed.get(tp.partition, -1)
            start = low if start < 0 else start
            if start >= high:
                continue
            consumer.assign([TopicPartition(tp.topic, tp.partition, start)])
            deadline = time.monotonic() + deadline_seconds
            while start < high:
                if time.monotonic() > deadline:
                    raise IncompleteScan(f"{tp.topic}/{tp.partition}: read to {start} of "
                                         f"{high} in {deadline_seconds} s")
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    raise IncompleteScan(f"{tp.topic}/{tp.partition}: {msg.error()}")
                messages.append(msg)
                start = msg.offset() + 1
        return [dead_letter(m) for m in messages], messages
    finally:
        consumer.close()


def replay(topic: str, bootstrap: str, event_ids: set[str] | None = None) -> list[DeadLetter]:
    """Send the chosen dead letters back to their topic, a batch at a time; after each
    batch the broker confirmed in full, move the replayer past the run of replayed
    letters at the front of each partition. A batch not confirmed in full (a flush
    that times out, a delivery error, a confirmation missing) raises before the
    replayer moves, so those letters stay pending. Returns what was replayed."""
    letters, _ = pending(topic, bootstrap)
    picked = chosen(letters, event_ids)
    if not picked:
        return []
    producer = _producer(bootstrap)
    done: list[DeadLetter] = []
    for i in range(0, len(picked), BATCH):
        batch = picked[i:i + BATCH]
        errors: list = []
        for letter in batch:
            _produce(producer, letter, errors)
        if producer.flush(30) != 0 or len(errors) != len(batch) or any(errors):
            raise RuntimeError(f"{len(done)} replays confirmed; the next batch was not, so "
                               "its letters stay pending")
        done += batch
        _commit(bootstrap, topic, replayed_through(letters, done))
    return done


def _produce(producer, letter: DeadLetter, errors: list) -> None:
    while True:
        try:
            producer.produce(letter.topic, key=letter.raw_key, value=letter.raw_value,
                             headers=replay_headers(letter),
                             on_delivery=lambda error, _message: errors.append(error))
            return
        except BufferError:                     # the producer's queue is full: let it drain
            producer.poll(0.5)


def _commit(bootstrap: str, topic: str, advance: dict[int, int]) -> None:
    from confluent_kafka import TopicPartition

    if not advance:
        return
    consumer = _consumer(bootstrap)
    try:
        consumer.commit(offsets=[TopicPartition(f"{topic}.dlq", p, o) for p, o in advance.items()],
                        asynchronous=False)
    finally:
        consumer.close()


def _consumer(bootstrap: str):
    from confluent_kafka import Consumer

    return Consumer({"bootstrap.servers": bootstrap, "group.id": GROUP,
                     "enable.auto.commit": False, "auto.offset.reset": "earliest"})


def _producer(bootstrap: str):
    from confluent_kafka import Producer

    # murmur2_random is the Java client's partitioner, which Debezium uses: a replayed
    # event lands on the partition its key's other events are on.
    return Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True,
                     "partitioner": "murmur2_random"})


def replayed_through(pending_letters: list[DeadLetter],
                     replayed: list[DeadLetter]) -> dict[int, int]:
    """Per partition, the offset to move the replayer to: just past the run of
    replayed letters at the front. A letter skipped by the filter stops the run, so
    it stays pending; a letter replayed after it may be offered again, which is
    harmless because consumers apply an event id once."""
    done = {(d.partition, d.offset) for d in replayed}
    advance: dict[int, int] = {}
    for letter in sorted(pending_letters, key=lambda d: (d.partition, d.offset)):
        if letter.partition in advance and advance[letter.partition] != letter.offset:
            continue                        # the run on this partition already ended
        if (letter.partition, letter.offset) in done:
            advance[letter.partition] = letter.offset + 1
        elif letter.partition not in advance:
            advance[letter.partition] = -1  # the first pending letter was skipped
    return {p: o for p, o in advance.items() if o >= 0}


def main() -> None:
    from orderflow.config import get_settings

    parser = argparse.ArgumentParser(prog="python -m orderflow.dlq")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("list", "replay"):
        p = sub.add_parser(name)
        p.add_argument("topic", help="the original topic, e.g. order.events")
        if name == "replay":
            p.add_argument("--event-id", action="append", dest="event_ids",
                           help="replay only these (repeatable); default: all pending")
    args = parser.parse_args()
    bootstrap = get_settings().kafka_bootstrap
    if args.command == "list":
        letters, _ = pending(args.topic, bootstrap)
        for letter in letters:                 # one per line: a bad one cannot spoil the rest
            print(listing(letter))
    else:
        done = replay(args.topic, bootstrap, set(args.event_ids) if args.event_ids else None)
        print(f"replayed {len(done)}: {', '.join(d.event_id for d in done)}")


if __name__ == "__main__":
    main()
