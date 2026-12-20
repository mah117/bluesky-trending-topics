-- One row per Spark micro-batch per query (written by the StreamingQueryListener).
CREATE TABLE IF NOT EXISTS stream_progress (
    query_name         text        NOT NULL,
    batch_id           bigint      NOT NULL,
    run_id             text        NOT NULL,
    batch_ts           timestamptz NOT NULL,
    num_input_rows     bigint      NOT NULL,
    input_rows_per_s   double precision,
    process_rows_per_s double precision,
    batch_duration_ms  bigint,
    trigger_exec_ms    bigint,
    watermark          timestamptz,
    state_rows         bigint,
    state_rows_dropped_by_watermark bigint,
    late_rows_dropped  bigint,
    parse_failures     bigint,
    end_offsets        jsonb,
    PRIMARY KEY (query_name, run_id, batch_id)
);
CREATE INDEX IF NOT EXISTS stream_progress_ts ON stream_progress (batch_ts DESC);
