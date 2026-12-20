"""Replay a recording into Kafka with real pacing scaled by --speed.

    uv run python -m ingest.replayer data/recordings/slice.jsonl.zst --speed 1 --shift-to-now

--shift-to-now rewrites every `time_us` by a constant offset so the recording's first event
lands at the replay start time. Event IDs are unchanged (they do not depend on time_us).
Each message gets a fresh `ingest_ts_us` header, as the live producer does.
Per D-001, replays are used for correctness/chaos ground truth only, never throughput claims.
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Iterable, Iterator

import orjson
from confluent_kafka import KafkaError, Message, Producer

from ingest.event import event_id
from ingest.logutil import get_logger, log_event
from ingest.recording import Frame, read_frames

log = get_logger("replayer")


def shift_time(raw: bytes, offset_us: int) -> bytes:
    """Return the event with time_us shifted by offset_us."""
    evt = orjson.loads(raw)
    evt["time_us"] = int(evt["time_us"]) + offset_us
    return orjson.dumps(evt)


def paced(frames: Iterable[Frame], speed: float) -> Iterator[Frame]:
    """Yield frames at their recorded inter-arrival times divided by `speed` (0 = no pacing)."""
    start_wall = time.monotonic()
    first_us: int | None = None
    for f in frames:
        if first_us is None:
            first_us = f.ingest_us
        if speed > 0:
            due = start_wall + (f.ingest_us - first_us) / 1e6 / speed
            delay = due - time.monotonic()
            if delay > 0:
                time.sleep(delay)
        yield f


def replay(
    frames: Iterable[Frame], producer: Producer, topic: str, speed: float, shift_to_now: bool
) -> int:
    """Produce recorded frames straight to Kafka at `speed`; raises if any delivery fails."""
    offset_us: int | None = None
    sent = 0
    failed: list[str] = []

    def on_delivery(err: KafkaError | None, _msg: Message) -> None:
        """Collect delivery failures so the replay can fail loudly."""
        if err is not None:
            failed.append(str(err))

    for f in paced(frames, speed):
        evt = orjson.loads(f.raw)
        if shift_to_now and offset_us is None:
            offset_us = time.time_ns() // 1000 - int(evt["time_us"])
        value = shift_time(f.raw, offset_us) if offset_us else f.raw
        producer.produce(
            topic,
            key=event_id(evt).encode(),
            value=value,
            headers=[("ingest_ts_us", str(time.time_ns() // 1000).encode())],
            on_delivery=on_delivery,
        )
        sent += 1
        producer.poll(0)
        if sent % 50_000 == 0:
            log_event(log, "replaying", sent=sent)
    unflushed = producer.flush(60)
    if failed or unflushed:
        raise RuntimeError(
            f"replay incomplete: {len(failed)} failed ({failed[:3]}), {unflushed} unflushed"
        )
    return sent


def make_producer(bootstrap: str) -> Producer:
    """Kafka producer for replays (idempotent, acks=all)."""
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
            "compression.type": "lz4",
            "message.timeout.ms": 30_000,
        }
    )


def main() -> None:
    """CLI: replay a recording into Kafka."""
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("recording")
    ap.add_argument("--bootstrap", default="localhost:9094")
    ap.add_argument("--topic", default="jetstream.events")
    ap.add_argument("--speed", type=float, default=1.0, help="0 = as fast as possible")
    ap.add_argument("--shift-to-now", action="store_true")
    args = ap.parse_args()
    t0 = time.monotonic()
    sent = replay(
        read_frames(args.recording),
        make_producer(args.bootstrap),
        args.topic,
        args.speed,
        args.shift_to_now,
    )
    log_event(log, "replayed", sent=sent, seconds=round(time.monotonic() - t0, 1))


if __name__ == "__main__":
    main()
