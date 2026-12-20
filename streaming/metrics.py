"""Records every micro-batch's progress to Postgres (stream_progress) and to the JSON log.

This is what makes benchmarks explainable: input rate, processing rate, batch duration,
watermark, state size, rows dropped as too late, and parse failures per batch.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import psycopg
from pyspark.sql.streaming.listener import StreamingQueryListener

from ingest.logutil import get_logger, log_event

log = get_logger("progress")

INSERT = """
INSERT INTO stream_progress (query_name, batch_id, run_id, batch_ts, num_input_rows,
    input_rows_per_s, process_rows_per_s, batch_duration_ms, trigger_exec_ms, watermark,
    state_rows, state_rows_dropped_by_watermark, late_rows_dropped, parse_failures, end_offsets)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT DO NOTHING
"""


def _ts(value: str | None) -> datetime | None:
    """Parse Spark's ISO timestamp string (or None)."""
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


class ProgressRecorder(StreamingQueryListener):
    def __init__(self, dsn: str) -> None:
        """Remember the Postgres DSN; connect lazily on the first progress event."""
        self.dsn = dsn
        self._conn: psycopg.Connection[Any] | None = None

    def onQueryStarted(self, event: Any) -> None:
        """Log when a streaming query starts."""
        log_event(log, "query_started", query=event.name, run_id=str(event.runId))

    def onQueryIdle(self, event: Any) -> None:
        """Ignore idle events (no new data)."""
        pass

    def onQueryTerminated(self, event: Any) -> None:
        """Log when a streaming query stops, with its error if any."""
        log_event(log, "query_terminated", run_id=str(event.runId), error=event.exception)

    def onQueryProgress(self, event: Any) -> None:
        """Write one micro-batch's metrics to stream_progress and the log."""
        p = event.progress
        ops = p.stateOperators or []
        observed = p.observedMetrics.get("parse") if p.observedMetrics else None
        parse_failures = observed["parse_failures"] if observed is not None else None
        row = {
            "query": p.name,
            "batch_id": p.batchId,
            "input_rows": p.numInputRows,
            "input_rps": round(p.inputRowsPerSecond or 0, 1),
            "process_rps": round(p.processedRowsPerSecond or 0, 1),
            "batch_ms": p.batchDuration,
            "trigger_ms": (p.durationMs or {}).get("triggerExecution"),
            "watermark": (p.eventTime or {}).get("watermark"),
            "state_rows": sum(o.numRowsTotal for o in ops),
            "late_dropped": sum(o.numRowsDroppedByWatermark for o in ops),
            "parse_failures": parse_failures,
        }
        log_event(log, "progress", **row)
        end_offsets = p.sources[0].endOffset if p.sources else None
        try:
            if self._conn is None or self._conn.closed:
                self._conn = psycopg.connect(self.dsn, autocommit=True, connect_timeout=3)
            self._conn.execute(
                INSERT,
                (
                    p.name,
                    p.batchId,
                    str(p.runId),
                    _ts(p.timestamp),
                    p.numInputRows,
                    p.inputRowsPerSecond,
                    p.processedRowsPerSecond,
                    p.batchDuration,
                    row["trigger_ms"],
                    _ts(row["watermark"]),
                    row["state_rows"],
                    sum(o.numRowsRemoved for o in ops),
                    row["late_dropped"],
                    parse_failures,
                    json.dumps(json.loads(end_offsets)) if end_offsets else None,
                ),
            )
        except psycopg.Error as exc:  # metrics are best-effort; never fail the query
            self._conn = None
            log_event(log, "progress_write_failed", error=str(exc))
