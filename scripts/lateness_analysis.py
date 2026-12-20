"""Measure event-time lateness to choose the watermark delay (docs/DECISIONS.md D-012).

lateness(e) = max(event_time of everything that arrived before e) - event_time(e), if > 0.
Spark drops an event when event_time < watermark = max_event_time - delay (from previous
micro-batches), so the delay must exceed the lateness of every *first copy* of an event
(later copies are duplicates; dropping those is harmless).

Sources:
  --recording : Jetstream delivery order (pure source out-of-orderness)
  --kafka     : Kafka arrival order (LogAppendTime, then partition/offset), which includes
                producer rewinds, crashes and instance failover from the fault tests.
"""

from __future__ import annotations

import argparse
import json
import time
from collections.abc import Iterable

import orjson
from confluent_kafka import Consumer, TopicPartition

from ingest.event import PROBE_DID_PREFIX, event_id
from ingest.recording import read_frames

THRESHOLDS_S = (0.5, 1, 2, 5, 10, 20, 30, 60)


def from_recording(path: str) -> Iterable[tuple[str, int]]:
    """(event_id, time_us) pairs in recording order."""
    for f in read_frames(path):
        evt = orjson.loads(f.raw)
        yield event_id(evt), int(evt["time_us"])


def from_kafka(bootstrap: str, topic: str) -> list[tuple[str, int]]:
    """(event_id, time_us) pairs in Kafka arrival order across all partitions."""
    c = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"lateness-{time.time_ns()}",
            "enable.auto.commit": False,
        }
    )
    meta = c.list_topics(topic, timeout=10).topics[topic]
    ends = {
        p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in meta.partitions
    }
    lows = {
        p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[0] for p in meta.partitions
    }
    c.assign([TopicPartition(topic, p, lows[p]) for p in ends])
    done = {p for p in ends if ends[p] <= lows[p]}
    rows: list[tuple[int, int, int, str, int]] = []
    while len(done) < len(ends):
        for m in c.consume(5000, timeout=5):
            if m.error():
                continue
            evt = orjson.loads(m.value())
            if not str(evt.get("did", "")).startswith(PROBE_DID_PREFIX):
                rows.append(
                    (
                        m.timestamp()[1],
                        m.partition(),
                        m.offset(),
                        m.key().decode(),
                        int(evt["time_us"]),
                    )
                )
            if m.offset() + 1 >= ends[m.partition()]:
                done.add(m.partition())
    c.close()
    rows.sort()
    return [(eid, t) for _, _, _, eid, t in rows]


def analyze(events: Iterable[tuple[str, int]]) -> dict[str, object]:
    """Measure how far behind the running max event time each event arrives."""
    seen: set[str] = set()
    max_t = 0
    late_first: list[float] = []
    late_dup: list[float] = []
    n_first = n_dup = 0
    for eid, t in events:
        lateness = max(0, max_t - t) / 1e6
        if eid in seen:
            n_dup += 1
            if lateness > 0:
                late_dup.append(lateness)
        else:
            seen.add(eid)
            n_first += 1
            if lateness > 0:
                late_first.append(lateness)
        max_t = max(max_t, t)

    def summary(xs: list[float], n: int) -> dict[str, object]:
        """Percentiles of lateness for one group of events."""
        xs = sorted(xs)
        q = (lambda p: round(xs[min(len(xs) - 1, int(p * len(xs)))], 3)) if xs else (lambda p: 0)
        return {
            "events": n,
            "late_events": len(xs),
            "p50_s": q(0.5),
            "p99_s": q(0.99),
            "p999_s": q(0.999),
            "max_s": round(xs[-1], 3) if xs else 0,
            "over_threshold": {f">{th}s": sum(1 for x in xs if x > th) for th in THRESHOLDS_S},
        }

    return {"first_copies": summary(late_first, n_first), "duplicates": summary(late_dup, n_dup)}


def main() -> None:
    """CLI: write the lateness distribution used to pick the watermark."""
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--recording")
    ap.add_argument("--kafka", action="store_true")
    ap.add_argument("--bootstrap", default="localhost:9094")
    ap.add_argument("--topic", default="jetstream.events")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    report: dict[str, object] = {}
    if args.recording:
        report["recording_jetstream_order"] = analyze(from_recording(args.recording))
    if args.kafka:
        report["kafka_arrival_order"] = analyze(from_kafka(args.bootstrap, args.topic))
    with open(args.out, "w") as fh:
        json.dump(report, fh, indent=2)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
