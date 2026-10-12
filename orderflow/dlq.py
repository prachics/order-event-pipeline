"""Dead letters: inspect them, and send them back once their cause is fixed.

    python -m orderflow.dlq list order.events
    python -m orderflow.dlq replay order.events [--event-id ID ...]

A consumer parks an event it cannot apply in `<topic>.dlq`, with the reason. A
parked event was never marked processed, so replaying it (the same key, payload
and event id, back on its original topic) applies it once if the cause is gone,
and parks it again if not. The replayer's consumer group remembers how far it has
replayed, so `list` shows only what is still waiting and nothing is sent twice.
"""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict, dataclass
from typing import Any, Protocol

GROUP = "dlq-replayer"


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


class Message(Protocol):
    def topic(self) -> str: ...
    def partition(self) -> int: ...
    def offset(self) -> int: ...
    def key(self) -> bytes | None: ...
    def value(self) -> bytes | None: ...
    def headers(self) -> list[tuple[str, bytes]] | None: ...


def dead_letter(message: Message) -> DeadLetter:
    headers = {k: v.decode() for k, v in message.headers() or [] if v is not None}
    raw = (message.value() or b"").decode(errors="replace")
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = raw
    return DeadLetter(message.topic().removesuffix(".dlq"), message.partition(), message.offset(),
                      (message.key() or b"").decode(), payload, headers.get("eventId", ""),
                      headers.get("eventType", ""), headers.get("reason", ""),
                      headers.get("consumer", ""), headers.get("source", ""))


def replay_headers(letter: DeadLetter) -> dict[str, str]:
    """The original event's headers, so consumers deduplicate and route it as before,
    plus where the replay came from."""
    return {"eventId": letter.event_id, "eventType": letter.event_type,
            "replayedFrom": f"{letter.topic}.dlq/{letter.partition}/{letter.offset}"}


def chosen(letters: list[DeadLetter], event_ids: set[str] | None) -> list[DeadLetter]:
    """Replayable letters, filtered to `event_ids` if given. A letter without an
    event id (an unreadable message) cannot be applied once, so it is never replayed."""
    return [d for d in letters if d.event_id and (event_ids is None or d.event_id in event_ids)]


def pending(topic: str, bootstrap: str) -> tuple[list[DeadLetter], list]:
    """Every dead letter the replayer has not passed yet, and the messages behind them."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": GROUP,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    try:
        meta = consumer.list_topics(f"{topic}.dlq", timeout=10).topics.get(f"{topic}.dlq")
        if meta is None or meta.error is not None:
            return [], []
        parts = [TopicPartition(f"{topic}.dlq", p) for p in meta.partitions]
        committed = {tp.partition: tp.offset for tp in consumer.committed(parts, timeout=10)}
        messages = []
        for tp in parts:
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            start = committed.get(tp.partition, -1)
            start = low if start < 0 else start
            if start >= high:
                continue
            consumer.assign([TopicPartition(tp.topic, tp.partition, start)])
            while start < high:
                msg = consumer.poll(5.0)
                if msg is None:
                    break
                if msg.error():
                    continue
                messages.append(msg)
                start = msg.offset() + 1
        return [dead_letter(m) for m in messages], messages
    finally:
        consumer.close()


def replay(topic: str, bootstrap: str, event_ids: set[str] | None = None) -> list[DeadLetter]:
    """Send the chosen dead letters back to their topic, then move the replayer past
    every pending letter on each partition (chosen or not, in order up to the last
    one replayed). Returns what was replayed."""
    from confluent_kafka import Consumer, Producer, TopicPartition

    letters, messages = pending(topic, bootstrap)
    picked = chosen(letters, event_ids)
    if not picked:
        return []
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all",
                         "enable.idempotence": True})
    for letter in picked:
        producer.produce(letter.topic, key=letter.key, value=json.dumps(letter.payload),
                         headers=replay_headers(letter))
    if producer.flush(30) != 0:
        raise RuntimeError("some replays were not acknowledged; nothing was marked replayed")
    advance = replayed_through(letters, picked)
    if advance:
        consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": GROUP,
                             "enable.auto.commit": False})
        try:
            consumer.commit(offsets=[TopicPartition(f"{topic}.dlq", p, o)
                                     for p, o in advance.items()], asynchronous=False)
        finally:
            consumer.close()
    return picked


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
        print(json.dumps([asdict(d) for d in letters], indent=2))
    else:
        done = replay(args.topic, bootstrap, set(args.event_ids) if args.event_ids else None)
        print(f"replayed {len(done)}: {', '.join(d.event_id for d in done)}")


if __name__ == "__main__":
    main()
