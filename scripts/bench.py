"""Phase 7 benchmark on the LIVE stack (live Jetstream; no replay, per D-001).

Over a measurement window (default 10 min, after a 60 s warm-up) it samples every 10 s:
  - Kafka end offsets of the events topic   -> live throughput (events/s, probes excluded)
  - each Spark query's committed offsets      -> consumer lag (messages)
  - Spark container CPU                       -> cost of the configuration
and afterwards reads from Postgres:
  - probe latency (SPEC C4): first_written_at - producer ingest, per probe; p50/p95/p99/max
  - probes expected (5/s) vs. probes present (a missing probe counts as a failure)
  - micro-batch durations and late/parse drops from stream_progress

    uv run python scripts/bench.py --label baseline --minutes 10
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import platform
import statistics
import subprocess
import time
from datetime import UTC, datetime
from typing import Any

import orjson
import psycopg
from confluent_kafka import Consumer, TopicPartition

PG_DSN = "postgresql://trends:trends@localhost:5432/trends"
BOOTSTRAP = "localhost:9094"
TOPIC = "jetstream.events"
PROBE_INTERVAL_S = 0.2


def pct(xs: list[float], p: float) -> float:
    """Percentile p (0..1) of a list, nearest-rank, rounded to 0.1."""
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, round(p * (len(xs) - 1)))], 1)


def end_offsets(c: Consumer) -> dict[str, int]:
    """Current end offset of every partition of the events topic."""
    parts = c.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
    return {str(p): c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)[1] for p in parts}


def spark_offsets(conn: psycopg.Connection[Any]) -> dict[str, dict[str, int]]:
    """Latest Kafka offsets each Spark query has processed (from stream_progress)."""
    rows = conn.execute(
        "SELECT DISTINCT ON (query_name) query_name, end_offsets FROM stream_progress "
        "ORDER BY query_name, batch_ts DESC, batch_id DESC"
    ).fetchall()
    return {q: {p: int(o) for p, o in (off or {}).get(TOPIC, {}).items()} for q, off in rows}


def probes_in_kafka(t_start: float, t_end: float) -> set[str]:
    """Probe tags actually produced in [t_start, t_end) by ingest time (exact denominator)."""
    c = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"bench-probes-{time.time_ns()}",
            "enable.auto.commit": False,
        }
    )
    parts = c.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
    start = c.offsets_for_times(
        [TopicPartition(TOPIC, p, int((t_start - 5) * 1000)) for p in parts]
    )
    ends = {p: c.get_watermark_offsets(TopicPartition(TOPIC, p))[1] for p in parts}
    c.assign(start)
    done = {tp.partition for tp in start if tp.offset < 0 or tp.offset >= ends[tp.partition]}
    tags: set[str] = set()
    while len(done) < len(parts):
        for m in c.consume(5000, timeout=5):
            if m.error():
                continue
            if m.value().startswith(b'{"did":"did:probe:'):
                ingest = int(dict(m.headers() or [])["ingest_ts_us"]) / 1e6
                if t_start <= ingest < t_end:
                    tags.add(orjson.loads(m.value())["commit"]["record"]["tags"][0])
            if m.offset() + 1 >= ends[m.partition()]:
                done.add(m.partition())
    c.close()
    return tags


def spark_cpu() -> float | None:
    """Spark container CPU percent from docker stats."""
    out = (
        subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{.CPUPerc}}", "bsky-trends-spark-1"],
            capture_output=True,
            text=True,
            check=False,
        )
        .stdout.strip()
        .rstrip("%")
    )
    try:
        return float(out)
    except ValueError:
        return None


def spark_config() -> dict[str, str]:
    """The Spark tuning settings in effect, read from the running container."""
    keys = (
        "TRIGGER_INTERVAL",
        "SHUFFLE_PARTITIONS",
        "MAX_OFFSETS_PER_TRIGGER",
        "WATERMARK_DELAY",
        "SPARK_DRIVER_MEMORY",
    )
    env = subprocess.run(
        [
            "docker",
            "inspect",
            "-f",
            "{{range .Config.Env}}{{println .}}{{end}}",
            "bsky-trends-spark-1",
        ],
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    return {k: v for k, _, v in (ln.partition("=") for ln in env.splitlines()) if k in keys}


def main() -> None:
    """CLI: sample a live run for N minutes and save throughput/latency/lag/CPU JSON."""
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--label", required=True)
    ap.add_argument("--minutes", type=float, default=10)
    ap.add_argument("--warmup", type=float, default=60)
    ap.add_argument("--out-dir", default="docs/results/bench")
    args = ap.parse_args()

    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "bench-offsets"})
    time.sleep(args.warmup)
    samples: list[dict[str, Any]] = []
    t_start = time.time()
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        while time.time() - t_start < args.minutes * 60:
            ends = end_offsets(c)
            committed = spark_offsets(conn)
            lag = {
                q: sum(max(0, e - off.get(p, 0)) for p, e in ends.items())
                for q, off in committed.items()
            }
            samples.append(
                {
                    "t": time.time(),
                    "end_total": sum(ends.values()),
                    "lag": lag,
                    "spark_cpu_pct": spark_cpu(),
                }
            )
            time.sleep(max(0.0, 10 - (time.time() - samples[-1]["t"])))
        t_end = time.time()
        time.sleep(15)  # let probes from the last seconds land before reading latency
        rows = conn.execute(
            "SELECT probe, latency_ms FROM probe_latency WHERE ingest_ts >= to_timestamp(%s) "
            "AND ingest_ts < to_timestamp(%s)",
            (t_start, t_end),
        ).fetchall()
        lat = [float(r[1]) for r in rows]
        measured = {r[0] for r in rows}
        batches = conn.execute(
            "SELECT query_name, batch_duration_ms, num_input_rows, late_rows_dropped, "
            "parse_failures FROM stream_progress WHERE batch_ts >= to_timestamp(%s) "
            "AND batch_ts < to_timestamp(%s)",
            (t_start, t_end),
        ).fetchall()
    c.close()

    window_s = t_end - t_start
    produced = probes_in_kafka(t_start, t_end)
    rates = []
    for a, b in itertools.pairwise(samples):
        dt = b["t"] - a["t"]
        rates.append(((b["end_total"] - a["end_total"]) / dt) - 1 / PROBE_INTERVAL_S)
    total_events = samples[-1]["end_total"] - samples[0]["end_total"]
    span = samples[-1]["t"] - samples[0]["t"]
    real_avg = (total_events - len(produced) * span / window_s) / span
    cpu = [s["spark_cpu_pct"] for s in samples if s["spark_cpu_pct"] is not None]
    by_q: dict[str, list[tuple[Any, ...]]] = {}
    for row in batches:
        by_q.setdefault(row[0], []).append(row)
    result = {
        "label": args.label,
        "date_utc": datetime.fromtimestamp(t_start, UTC).isoformat(timespec="seconds"),
        "window_minutes": round(window_s / 60, 2),
        "source": "LIVE Jetstream (all collections)",
        "host": {
            "machine": platform.machine(),
            "os": platform.platform(terse=True),
            "docker_vm": "OrbStack 10 CPU / 10 GiB",
        },
        "spark_config": spark_config(),
        "throughput_eps": {
            "avg": round(real_avg, 1),
            "median_10s": round(statistics.median(rates), 1),
            "min_10s": round(min(rates), 1),
            "max_10s": round(max(rates), 1),
            "note": "Kafka end-offset deltas minus the probes produced in the window",
        },
        "latency_ms": {
            "probes_produced": len(produced),
            "probes_missing": len(produced - measured),
            "probes_measured": len(lat),
            "p50": pct(lat, 0.50),
            "p95": pct(lat, 0.95),
            "p99": pct(lat, 0.99),
            "max": round(max(lat), 1),
            "mean": round(statistics.fmean(lat), 1),
        },
        "consumer_lag_msgs": {
            q: {
                "max": max(s["lag"].get(q, 0) for s in samples),
                "median": statistics.median(s["lag"].get(q, 0) for s in samples),
            }
            for q in samples[-1]["lag"]
        },
        "batches": {
            q: {
                "count": len(rows),
                "duration_ms_p50": pct([r[1] for r in rows], 0.5),
                "duration_ms_p95": pct([r[1] for r in rows], 0.95),
                "late_rows_dropped": sum(r[3] or 0 for r in rows),
                "parse_failures": sum(r[4] or 0 for r in rows),
            }
            for q, rows in by_q.items()
        },
        "spark_cpu_pct": {
            "mean": round(statistics.fmean(cpu), 1) if cpu else None,
            "max": max(cpu) if cpu else None,
        },
        "raw": {
            "latencies_ms": [round(x, 1) for x in lat],
            "throughput_10s": [round(r, 1) for r in rates],
        },
    }
    path = f"{args.out_dir}/{args.label}.json"
    os.makedirs(args.out_dir, exist_ok=True)
    with open(path, "w") as fh:
        json.dump(result, fh, indent=1)
    print(json.dumps({k: v for k, v in result.items() if k != "raw"}, indent=2))
    print("saved", path)


if __name__ == "__main__":
    main()
