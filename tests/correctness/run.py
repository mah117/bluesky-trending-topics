"""End-to-end correctness test: isolated stack + injected faults vs. the batch oracle.

    uv run python -m tests.correctness.run --recording data/recordings/phase2.jsonl.zst

Brings up compose project `bsky-test` (own ports and volumes), replays phase 1 paced, waits
until both Spark queries have consumed it, sends phase 2, waits again, then compares every
Postgres row with the oracle. Exit code 0 only if every table matches exactly.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
from collections import Counter
from typing import Any

import orjson
import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition

from ingest.logutil import get_logger, log_event
from tests.correctness.dataset import build
from tests.correctness.oracle import Key, Message, compute

log = get_logger("correctness")
PROJECT = ["docker", "compose", "-p", "bsky-test", "--env-file", "tests/correctness/test.env"]
BOOTSTRAP = "localhost:19094"
PG_DSN = "postgresql://trends:trends@localhost:15432/trends"
TOPIC = "jetstream.events"
DELAY_US = 120_000_000
TABLES = ("hashtag_counts_1m", "hashtag_counts_5m", "domain_counts_5m", "lang_counts_5m")
QUERIES = ("hashtags_1m", "sliding_5m")


def compose(*args: str) -> None:
    """Run a docker compose command against the isolated test stack."""
    subprocess.run([*PROJECT, *args], check=True)


def produce(messages: list[Message], speed: float) -> None:
    """Produce the test messages to Kafka at `speed`, failing on any delivery error."""
    p = Producer(
        {"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all", "linger.ms": 5}
    )
    failed: list[str] = []
    t0 = time.monotonic()
    first = messages[0].arrival_us
    for m in messages:
        if speed > 0:
            due = t0 + (m.arrival_us - first) / 1e6 / speed
            if (d := due - time.monotonic()) > 0:
                time.sleep(d)
        p.produce(
            TOPIC,
            key=m.event_id.encode(),
            value=orjson.dumps(m.evt),
            headers=[("ingest_ts_us", str(time.time_ns() // 1000).encode())],
            on_delivery=lambda err, _m: failed.append(str(err)) if err else None,
        )
        p.poll(0)
    if p.flush(60) or failed:
        raise RuntimeError(f"produce failed: {failed[:3]}")


def kafka_end_offsets() -> dict[str, int]:
    """Current end offset of every partition of the events topic."""
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "correctness-offsets"})
    parts = c.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
    ends = {str(p): c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)[1] for p in parts}
    c.close()
    return ends


def wait_caught_up(timeout_s: float = 600) -> None:
    """Both queries have a committed batch whose end offsets equal the topic end offsets."""
    target = kafka_end_offsets()
    deadline = time.monotonic() + timeout_s
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        while time.monotonic() < deadline:
            done = 0
            for q in QUERIES:
                row = conn.execute(
                    "select end_offsets from stream_progress where query_name = %s "
                    "order by batch_ts desc, batch_id desc limit 1",
                    (q,),
                ).fetchone()
                if row and row[0] and row[0].get(TOPIC) == target:
                    done += 1
            if done == len(QUERIES):
                time.sleep(3)  # let the last foreachBatch transaction land
                return
            time.sleep(1)
    raise TimeoutError(f"Spark did not catch up to {target}")


def read_tables() -> dict[str, Counter[Key]]:
    """Read all aggregate tables from Postgres as Counters."""
    out: dict[str, Counter[Key]] = {}
    with psycopg.connect(PG_DSN) as conn:
        for t in TABLES:
            rows = conn.execute(f"select window_start, window_end, key, count from {t}")
            out[t] = Counter({(ws, we, k): c for ws, we, k, c in rows})
    return out


def compare(expected: dict[str, Counter[Key]], actual: dict[str, Counter[Key]]) -> dict[str, Any]:
    """Compare oracle vs Postgres per table: double-counted, under-counted, missing, extra rows."""
    report: dict[str, Any] = {}
    for t in TABLES:
        e, a = expected[t], actual[t]
        keys = set(e) | set(a)
        report[t] = {
            "oracle_rows": len(e),
            "postgres_rows": len(a),
            "oracle_total_count": sum(e.values()),
            "postgres_total_count": sum(a.values()),
            "double_counted_rows": sum(1 for k in keys if k in a and k in e and a[k] > e[k]),
            "undercounted_rows": sum(1 for k in keys if k in a and k in e and a[k] < e[k]),
            "missing_rows": sum(1 for k in keys if k not in a),
            "extra_rows": sum(1 for k in keys if k not in e),
            "examples": [
                {"key": [str(x) for x in k], "oracle": e.get(k, 0), "postgres": a.get(k, 0)}
                for k in sorted(k for k in keys if e.get(k, 0) != a.get(k, 0))[:10]
            ],
        }
    return report


def spark_late_drops() -> dict[str, int]:
    """Late rows Spark dropped per query (from stream_progress)."""
    with psycopg.connect(PG_DSN) as conn:
        return dict(
            conn.execute(
                "select query_name, coalesce(sum(late_rows_dropped), 0)::int from stream_progress "
                "group by 1"
            ).fetchall()
        )


def main() -> None:
    """CLI: run the oracle test end to end and write the report."""
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--recording", default="data/recordings/phase2.jsonl.zst")
    ap.add_argument("--minutes", type=float, default=6)
    ap.add_argument("--speed", type=float, default=20)
    ap.add_argument("--report", default="docs/results/phase5_correctness.json")
    ap.add_argument("--keep", action="store_true", help="leave the test stack running")
    ap.add_argument(
        "--negative-control",
        action="store_true",
        help="run the job WITHOUT dedup; the test must then detect double counts",
    )
    args = ap.parse_args()
    if args.negative_control:
        os.environ["DEDUP"] = "false"

    phase1, phase2 = build(args.recording, args.minutes)
    oracle = compute(phase1 + phase2, DELAY_US)
    assert oracle.max_first_copy_lateness_s < 100, oracle.max_first_copy_lateness_s
    labels = Counter(m.label for m in phase1 + phase2)
    log_event(
        log,
        "dataset",
        phase1=len(phase1),
        phase2=len(phase2),
        labels=dict(labels),
        max_first_copy_lateness_s=oracle.max_first_copy_lateness_s,
    )

    compose("down", "-v", "--remove-orphans")
    compose("up", "-d", "--build", "--wait", "kafka", "kafka-init", "postgres", "migrate", "spark")
    try:
        t0 = time.monotonic()
        produce(phase1, args.speed)
        log_event(log, "phase1_produced", seconds=round(time.monotonic() - t0, 1))
        wait_caught_up()
        produce(phase2, 0)
        wait_caught_up()
        actual = read_tables()
        drops = spark_late_drops()
    finally:
        if not args.keep:
            compose("down", "-v", "--remove-orphans")

    report = {
        "dataset": {
            "recording_minutes": args.minutes,
            "messages_phase1": len(phase1),
            "messages_phase2": len(phase2),
            "injections": dict(labels),
            "phase1_max_first_copy_lateness_s": oracle.max_first_copy_lateness_s,
            "replay_speed": args.speed,
        },
        "oracle": {
            "counted_post_events": oracle.counted_events,
            "duplicates_dropped": oracle.dropped_dup,
            "late_dropped": len(oracle.dropped_late),
            "late_dropped_by_label": dict(Counter(m.label for m in oracle.dropped_late)),
        },
        "spark_late_rows_dropped_per_query": drops,
        "tables": compare(oracle.tables, actual),
    }
    bad = sum(
        v[k]
        for v in report["tables"].values()
        for k in ("double_counted_rows", "undercounted_rows", "missing_rows", "extra_rows")
    )
    report["total_mismatched_rows"] = bad
    report["double_counted_rows_total"] = sum(
        v["double_counted_rows"] for v in report["tables"].values()
    )
    with open(args.report, "w") as fh:
        json.dump(report, fh, indent=2, default=str)
    print(json.dumps({k: v for k, v in report.items() if k != "tables"}, indent=2, default=str))
    for t, v in report["tables"].items():
        print(t, {k: v[k] for k in v if k != "examples"})
    if args.negative_control:
        detected = report["double_counted_rows_total"] > 0
        print(
            f"negative control: dedup off -> double_counted_rows="
            f"{report['double_counted_rows_total']} ({'DETECTED' if detected else 'NOT DETECTED'})"
        )
        raise SystemExit(0 if detected else 1)
    raise SystemExit(1 if bad else 0)


if __name__ == "__main__":
    main()
