"""Phase 6 chaos test: faults while data flows; recovery time and oracle match per trial.

Isolated compose project `bsky-chaos`: the real producer reads a recording served in real time
by ingest.replay_server (a Jetstream clone), so the exact event set is known. Faults rotate:
  spark_kill9       kill -9 the Spark driver process (container restarts it)
  kafka_restart     docker compose restart kafka
  postgres_restart  docker compose restart postgres
  producer_kill9    kill -9 the producer mid-batch (in-flight messages are lost locally;
                    cursor rewind + dedup must make that invisible)
Recovery time (SPEC C3) = first_written_at of the first probe row created after the fault
minus the fault time. After each trial, every window the watermark has closed must equal the
oracle; at the end, after the job has consumed everything, every row must.

    uv run python scripts/chaos.py --trials 5 --spacing 45
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import time
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import orjson
import psycopg
from confluent_kafka import Consumer, TopicPartition

from ingest.logutil import get_logger, log_event
from ingest.replay_server import Timeline
from tests.correctness.oracle import Key, Message, compute
from tests.correctness.run import TABLES, compare

log = get_logger("chaos")
PROJECT = [
    "docker",
    "compose",
    "-p",
    "bsky-chaos",
    "--env-file",
    "tests/chaos/chaos.env",
    "--profile",
    "replay",
]
PG_DSN = "postgresql://trends:trends@localhost:25432/trends"
BOOTSTRAP = "localhost:29094"
TOPIC = "jetstream.events"
DELAY_US = 120_000_000
PROBE_FILTER = "starts_with(key, '__probe_')"


def compose(*args: str, check: bool = True) -> None:
    """Run a docker compose command against the isolated chaos stack."""
    subprocess.run([*PROJECT, *args], check=check, capture_output=True)


def now_us() -> int:
    """Current wall-clock time in microseconds."""
    return time.time_ns() // 1000


FAULTS: dict[str, Callable[[], None]] = {
    "spark_kill9": lambda: compose("exec", "-d", "spark", "pkill", "-9", "-f", "streaming.job"),
    "kafka_restart": lambda: compose("restart", "kafka"),
    "postgres_restart": lambda: compose("restart", "postgres"),
    "producer_kill9": lambda: compose(
        "exec", "-d", "producer", "pkill", "-9", "-f", "ingest.producer"
    ),
}


def pg_query(sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]] | None:
    """None while Postgres is unreachable (it is one of the things we restart)."""
    try:
        with psycopg.connect(PG_DSN, connect_timeout=2, autocommit=True) as conn:
            return conn.execute(sql, params).fetchall()
    except psycopg.OperationalError:
        return None


def wait_recovery(t_fault_us: int, after_us: int, timeout_s: float = 180) -> float | None:
    """Seconds from fault start to the Postgres write of the first probe created after the
    fault command completed (a probe created while a component was still shutting down could
    slip through and fake an instant recovery)."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        rows = pg_query(
            f"SELECT extract(epoch FROM min(first_written_at)) FROM hashtag_counts_1m "
            f"WHERE {PROBE_FILTER} AND max_ingest_us > %s",
            (after_us,),
        )
        if rows and rows[0][0] is not None:
            return float(rows[0][0]) - t_fault_us / 1e6
        time.sleep(0.25)
    return None


def closed_watermark() -> datetime | None:
    """Watermark of the slower query: windows ending before it are final."""
    rows = pg_query(
        "SELECT min(wm) FROM (SELECT DISTINCT ON (query_name) watermark AS wm FROM "
        "stream_progress ORDER BY query_name, batch_ts DESC, batch_id DESC) t"
    )
    return rows[0][0] if rows else None


def read_tables(until: datetime | None) -> dict[str, Counter[Key]]:
    """Read aggregate tables from Postgres, optionally only windows ending by `until`."""
    out: dict[str, Counter[Key]] = {}
    for t in TABLES:
        rows = (
            pg_query(
                f"SELECT window_start, window_end, key, count FROM {t} WHERE NOT ({PROBE_FILTER})"
            )
            or []
        )
        out[t] = Counter({(ws, we, k): c for ws, we, k, c in rows if until is None or we <= until})
    return out


def restrict(tables: dict[str, Counter[Key]], until: datetime) -> dict[str, Counter[Key]]:
    """Keep only windows ending at or before `until`."""
    return {t: Counter({k: v for k, v in c.items() if k[1] <= until}) for t, c in tables.items()}


def mismatches(report: dict[str, Any]) -> int:
    """Total mismatched rows in a comparison report."""
    return sum(
        v[k]
        for v in report.values()
        for k in ("double_counted_rows", "undercounted_rows", "missing_rows", "extra_rows")
    )


def wait_consumed(timeout_s: float = 300) -> None:
    """Both queries have committed offsets >= the topic end offsets at call time."""
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "chaos-offsets"})
    parts = c.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
    target = {
        str(p): c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)[1] for p in parts
    }
    c.close()
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        rows = (
            pg_query(
                "SELECT DISTINCT ON (query_name) end_offsets FROM stream_progress "
                "ORDER BY query_name, batch_ts DESC, batch_id DESC"
            )
            or []
        )
        if len(rows) == 2 and all(
            r[0] and all(int(r[0][TOPIC].get(p, -1)) >= o for p, o in target.items()) for r in rows
        ):
            time.sleep(3)
            return
        time.sleep(1)
    raise TimeoutError("job did not consume the topic")


def main() -> None:
    """CLI: run the fault trials, check the oracle after each, write the report."""
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--recording", default="data/recordings/phase2.jsonl.zst")
    ap.add_argument("--trials", type=int, default=5)
    ap.add_argument("--spacing", type=float, default=45, help="seconds between faults")
    ap.add_argument("--report", default="docs/results/phase6_chaos.json")
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()

    order = list(FAULTS) * args.trials
    minutes = (len(order) * args.spacing + 150) / 60
    start_us = now_us() + 45_000_000  # leaves time for the stack to come up
    os.environ.update(REPLAY_START_US=str(start_us), REPLAY_MINUTES=f"{minutes:.2f}")
    tl = Timeline(args.recording, minutes, start_us, 1.0)
    msgs = [
        Message(orjson.loads(tl.frame(i)), tl.times[i], 1, "base") for i in range(len(tl.times))
    ]
    oracle = compute(msgs, DELAY_US)
    log_event(
        log,
        "plan",
        faults=len(order),
        replay_minutes=round(minutes, 2),
        events=len(msgs),
        oracle_posts=oracle.counted_events,
    )

    compose("down", "-v", "--remove-orphans")
    compose(
        "up",
        "-d",
        "--build",
        "--wait",
        "kafka",
        "kafka-init",
        "postgres",
        "migrate",
        "spark",
        "jetstream-replay",
        "producer",
    )
    trials: list[dict[str, Any]] = []
    try:
        while wait_recovery(start_us, start_us, timeout_s=300) is None:
            pass
        time.sleep(args.spacing / 2)
        for i, name in enumerate(order):
            t_fault = now_us()
            FAULTS[name]()
            t_done = now_us()
            rec = wait_recovery(t_fault, t_done)
            time.sleep(max(0.0, args.spacing - (now_us() - t_fault) / 1e6))
            wm = None
            for _ in range(20):  # Postgres may still be warming up after its own restart
                if (wm := closed_watermark()) is not None:
                    break
                time.sleep(1)
            check = None
            if wm is not None:
                check = mismatches(compare(restrict(oracle.tables, wm), read_tables(wm)))
            trial = {
                "trial": i,
                "fault": name,
                "fault_cmd_s": round((t_done - t_fault) / 1e6, 2),
                "recovery_s": None if rec is None else round(rec, 2),
                "closed_windows_until": str(wm),
                "closed_window_mismatches": check,
            }
            trials.append(trial)
            log_event(log, "trial", **trial)

        # Let the replay finish and the job consume everything, then compare all rows.
        remaining = (tl.times[-1] - now_us()) / 1e6
        if remaining > 0:
            time.sleep(remaining + 10)
        wait_consumed()
        final = compare(oracle.tables, read_tables(None))
        drops = (
            pg_query(
                "SELECT query_name, sum(late_rows_dropped)::int FROM stream_progress GROUP BY 1"
            )
            or []
        )
    finally:
        if not args.keep:
            compose("down", "-v", "--remove-orphans", check=False)

    by_fault: dict[str, Any] = {}
    for name in FAULTS:
        rs = [t["recovery_s"] for t in trials if t["fault"] == name]
        ok = [r for r in rs if r is not None]
        by_fault[name] = {
            "trials": len(rs),
            "recovered": len(ok),
            "median_s": round(statistics.median(ok), 2) if ok else None,
            "worst_s": max(ok) if ok else None,
            "all_s": rs,
        }
    report = {
        "date_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "replay": {"minutes": round(minutes, 2), "events": len(msgs), "speed": 1.0},
        "recovery_by_fault": by_fault,
        "trials": trials,
        "final_comparison": {t: {k: v[k] for k in v if k != "examples"} for t, v in final.items()},
        "final_mismatched_rows": mismatches(final),
        "final_double_counted_rows": sum(v["double_counted_rows"] for v in final.values()),
        "spark_late_rows_dropped": dict(drops),
    }
    with open(args.report, "w") as fh:
        json.dump(report, fh, indent=2, default=str)
    print(
        json.dumps(
            {
                k: report[k]
                for k in (
                    "recovery_by_fault",
                    "final_mismatched_rows",
                    "final_double_counted_rows",
                    "spark_late_rows_dropped",
                )
            },
            indent=2,
        )
    )
    bad = report["final_mismatched_rows"] or any(t["closed_window_mismatches"] for t in trials)
    slow = any(t["recovery_s"] is None or t["recovery_s"] >= 30 for t in trials)
    raise SystemExit(1 if bad or slow else 0)


if __name__ == "__main__":
    main()
