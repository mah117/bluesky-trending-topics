"""Idempotent Postgres sink used from foreachBatch.

Each micro-batch is written in ONE transaction of upserts of the form
    INSERT ... ON CONFLICT (window_start, window_end, key) DO UPDATE SET count = EXCLUDED.count
In update output mode every emitted row carries the *full* running count of its window, so
writing the same batch twice (replay after a crash) produces identical rows: nothing is added.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Iterable, Sequence
from datetime import datetime
from typing import Any

import psycopg
from psycopg.pq import TransactionStatus

from ingest.logutil import get_logger, log_event

log = get_logger("sink")

AGG_TABLES = frozenset(
    {"hashtag_counts_1m", "hashtag_counts_5m", "domain_counts_5m", "lang_counts_5m"}
)

Row = tuple[datetime, datetime, str, int, int]  # window_start, window_end, key, count, max_ingest


def upsert_sql(table: str) -> str:
    """Build the idempotent upsert for an aggregate table (overwrites count, never adds)."""
    if table not in AGG_TABLES:
        raise ValueError(f"unknown table {table}")
    return (
        f"INSERT INTO {table} (window_start, window_end, key, count, max_ingest_us) "
        "VALUES (%s, %s, %s, %s, %s) "
        "ON CONFLICT (window_start, window_end, key) DO UPDATE SET "
        "count = EXCLUDED.count, max_ingest_us = EXCLUDED.max_ingest_us, "
        "updated_at = clock_timestamp()"
    )


class PostgresSink:
    """One long-lived connection, reopened on failure; retries a batch until a deadline.

    Use ONE instance per streaming query. Spark runs the foreachBatch functions of different
    queries concurrently in separate threads; on a shared connection psycopg turns the second
    `transaction()` into a SAVEPOINT nested in the first, so a batch can "commit" (and Spark
    commit its offsets) while its rows are later rolled back with the outer transaction: lost
    updates. Found by the chaos test (docs/DECISIONS.md D-019). The lock and the idle check
    make any such misuse fail loudly instead.
    """

    def __init__(self, dsn: str, retry_seconds: float) -> None:
        """Configure the sink; the connection is opened on first use."""
        self.dsn = dsn
        self.retry_seconds = retry_seconds
        self._conn: psycopg.Connection[Any] | None = None
        self._lock = threading.Lock()

    def _connection(self) -> psycopg.Connection[Any]:
        """Return an idle connection, reconnecting if closed; refuse to nest transactions."""
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self.dsn, connect_timeout=5)
        if self._conn.info.transaction_status != TransactionStatus.IDLE:
            raise RuntimeError(
                f"sink connection not idle ({self._conn.info.transaction_status.name}); "
                "refusing to nest a batch inside another transaction"
            )
        return self._conn

    def write(self, batch: Sequence[tuple[str, Iterable[Row]]], batch_id: int, query: str) -> None:
        """Write all (table, rows) of one micro-batch atomically; retry transient errors."""
        with self._lock:
            self._write(batch, batch_id, query)

    def _write(self, batch: Sequence[tuple[str, Iterable[Row]]], batch_id: int, query: str) -> None:
        """Upsert one batch in one transaction, retrying transient errors until the deadline."""
        materialized = [(t, list(rows)) for t, rows in batch]
        n = sum(len(r) for _, r in materialized)
        deadline = time.monotonic() + self.retry_seconds
        backoff = 0.25
        attempt = 0
        while True:
            attempt += 1
            t0 = time.monotonic()
            try:
                conn = self._connection()
                with conn.transaction(), conn.cursor() as cur:
                    for table, rows in materialized:
                        if rows:
                            cur.executemany(upsert_sql(table), rows)
                log_event(
                    log,
                    "batch_written",
                    query=query,
                    batch_id=batch_id,
                    rows=n,
                    attempt=attempt,
                    write_ms=round((time.monotonic() - t0) * 1000, 1),
                )
                return
            except psycopg.OperationalError as exc:
                if self._conn is not None:
                    self._conn.close()
                self._conn = None
                if time.monotonic() + backoff > deadline:
                    raise
                log_event(
                    log,
                    "sink_retry",
                    query=query,
                    batch_id=batch_id,
                    error=str(exc),
                    attempt=attempt,
                    retry_in_s=backoff,
                )
                time.sleep(backoff)
                backoff = min(backoff * 2, 5.0)
