"""Phase 2 exit test: the producer survives disconnects/crashes without losing its place.

While an independent recorder (started by this script) captures the same Jetstream traffic,
this script injects
producer faults (kill -9, network partition, graceful restart), then reads the Kafka topic and
checks that every event the recorder saw inside the fault window is present in Kafka.

    uv run python scripts/ingest_fault_test.py --report docs/results/phase2_ingest_faults.json
"""

from __future__ import annotations

import argparse
import collections
import json
import subprocess
import time
from typing import Any

import orjson
from confluent_kafka import Consumer, TopicPartition

from ingest.event import PROBE_DID_PREFIX, event_id
from ingest.recording import read_frames


def sh(*cmd: str) -> str:
    """Run a command and return its stdout."""
    return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout.strip()


def wait_healthy(service: str, timeout: float = 120) -> float:
    """Wait until a compose service reports healthy; returns seconds waited."""
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        cid = sh("docker", "compose", "ps", "-q", service)
        if cid and sh("docker", "inspect", "-f", "{{.State.Health.Status}}", cid) == "healthy":
            return time.monotonic() - t0
        time.sleep(0.5)
    raise TimeoutError(f"{service} not healthy after {timeout}s")


def fault_kill9() -> None:
    """Fault: kill -9 the producer process."""
    # Crash the Python process (not a docker stop): tini exits, the restart policy restarts it.
    subprocess.run(
        ["docker", "compose", "exec", "-d", "producer", "pkill", "-9", "-f", "ingest.producer"],
        check=False,
    )


def fault_partition(seconds: float) -> None:
    """Fault: disconnect the producer from the network for `seconds`."""
    cid = sh("docker", "compose", "ps", "-q", "producer")
    net = "bsky-trends_default"
    sh("docker", "network", "disconnect", net, cid)
    time.sleep(seconds)
    sh("docker", "network", "connect", net, cid)


def fault_graceful_restart() -> None:
    """Fault: graceful producer restart (SIGTERM)."""
    sh("docker", "compose", "restart", "producer")


def kafka_event_ids(bootstrap: str, topic: str) -> collections.Counter[str]:
    """Count every event_id currently in the Kafka topic."""
    c = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"fault-test-{time.time_ns()}",
            "enable.auto.commit": False,
        }
    )
    meta = c.list_topics(topic, timeout=10).topics[topic]
    tps = [TopicPartition(topic, p, 0) for p in meta.partitions]
    ends = {tp.partition: c.get_watermark_offsets(tp, timeout=10)[1] for tp in tps}
    c.assign([TopicPartition(topic, p, 0) for p in ends])
    done: set[int] = {p for p, e in ends.items() if e == 0}
    ids: collections.Counter[str] = collections.Counter()
    while len(done) < len(ends):
        for m in c.consume(5000, timeout=5):
            if m.error():
                continue
            ids[m.key().decode()] += 1
            if m.offset() + 1 >= ends[m.partition()]:
                done.add(m.partition())
    c.close()
    return ids


def main() -> None:
    """CLI: inject producer faults while a recorder runs, then check nothing is missing."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--recording", default="data/recordings/fault_window.jsonl.zst")
    ap.add_argument("--bootstrap", default="localhost:9094")
    ap.add_argument("--topic", default="jetstream.events")
    ap.add_argument("--partition-seconds", type=float, default=20)
    ap.add_argument("--settle-seconds", type=float, default=30)
    ap.add_argument("--report", required=True)
    args = ap.parse_args()

    wait_healthy("producer")
    record_s = 4 * args.settle_seconds + args.partition_seconds + 60
    recorder = subprocess.Popen(
        ["python", "-m", "ingest.recorder", "--seconds", str(record_s), "--out", args.recording]
    )
    time.sleep(5)  # let the recorder connect before the window opens
    t_start_us = time.time_ns() // 1000
    timeline: list[dict[str, Any]] = []
    faults = [
        ("kill9", fault_kill9),
        ("network_partition", lambda: fault_partition(args.partition_seconds)),
        ("graceful_restart", fault_graceful_restart),
    ]
    for name, fn in faults:
        time.sleep(args.settle_seconds)
        t0 = time.monotonic()
        fn()
        healthy_after = wait_healthy("producer")
        timeline.append(
            {
                "fault": name,
                "fault_s": round(time.monotonic() - t0 - healthy_after, 2),
                "healthy_after_s": round(healthy_after, 2),
            }
        )
        print(json.dumps(timeline[-1]))
    time.sleep(args.settle_seconds)
    t_end_us = time.time_ns() // 1000 - 15_000_000  # leave time for in-flight delivery
    recorder.wait()

    kafka_ids = kafka_event_ids(args.bootstrap, args.topic)
    expected: dict[str, str] = {}  # event_id -> kind
    for f in read_frames(args.recording):
        if t_start_us <= f.ingest_us <= t_end_us:
            evt = orjson.loads(f.raw)
            if not str(evt.get("did", "")).startswith(PROBE_DID_PREFIX):
                expected[event_id(evt)] = str(evt.get("kind"))
    missing = sorted(e for e in expected if e not in kafka_ids)
    missing_by_kind = collections.Counter(expected[e] for e in missing)
    dup_copies = sum(n - 1 for n in kafka_ids.values() if n > 1)
    report = {
        "window_seconds": round((t_end_us - t_start_us) / 1e6, 1),
        "faults": timeline,
        "recorder_events_in_window": len(expected),
        "missing_from_kafka": len(missing),
        "missing_by_kind": dict(missing_by_kind),
        "missing_sample": missing[:20],
        "kafka_messages_total": sum(kafka_ids.values()),
        "kafka_duplicate_copies": dup_copies,
    }
    with open(args.report, "w") as fh:
        json.dump(report, fh, indent=2)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
