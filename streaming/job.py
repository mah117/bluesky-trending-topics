"""Spark Structured Streaming job: Jetstream events in Kafka -> windowed aggregates in Postgres.

Two streaming queries share one SparkSession (one JVM, one restart):
  hashtags_1m : tumbling 1-minute hashtag counts (also carries the latency probes)
  sliding_5m  : 5-minute windows sliding every minute for hashtags, link domains, languages
Each query: Kafka (replayable) -> parse -> watermark on event time -> dedup by event_id within
the watermark -> extract -> windowed count -> foreachBatch idempotent upsert (update mode).
Effectively-once argument: docs/DECISIONS.md D-011.
"""

from __future__ import annotations

import logging
import sys
from typing import Any

import orjson
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ingest.event import PROBE_DID_PREFIX
from ingest.logutil import get_logger, log_event
from streaming.config import JobConfig
from streaming.metrics import ProgressRecorder
from streaming.parsing import extract
from streaming.sink import PostgresSink

log = get_logger("job")

POST_COLLECTION = "app.bsky.feed.post"

# Explicit schema of the Jetstream envelope. `record` is kept as raw JSON text (StringType on
# an object yields its JSON) and parsed by the extraction UDF, which owns the record rules.
ENVELOPE = T.StructType(
    [
        T.StructField("did", T.StringType()),
        T.StructField("time_us", T.LongType()),
        T.StructField("kind", T.StringType()),
        T.StructField(
            "commit",
            T.StructType(
                [
                    T.StructField("collection", T.StringType()),
                    T.StructField("operation", T.StringType()),
                    T.StructField("rkey", T.StringType()),
                    T.StructField("rev", T.StringType()),
                    T.StructField("record", T.StringType()),
                ]
            ),
        ),
    ]
)

EXTRACTED = T.StructType(
    [
        T.StructField("tags", T.ArrayType(T.StringType())),
        T.StructField("domains", T.ArrayType(T.StringType())),
        T.StructField("langs", T.ArrayType(T.StringType())),
    ]
)


@F.udf(returnType=EXTRACTED, useArrow=True)
def extract_udf(record_json: str | None) -> dict[str, list[str]]:
    """Spark UDF (Arrow): post record JSON -> its hashtags, link domains and languages."""
    if not record_json:
        return {"tags": [], "domains": [], "langs": []}
    try:
        rec = orjson.loads(record_json)
    except orjson.JSONDecodeError:
        return {"tags": [], "domains": [], "langs": []}
    if not isinstance(rec, dict):
        return {"tags": [], "domains": [], "langs": []}
    out = extract(rec)
    return {"tags": out.tags, "domains": out.domains, "langs": out.langs}


def build_session(cfg: JobConfig) -> SparkSession:
    """Create the local Spark session (UTC, RocksDB state store, small shuffle)."""
    return (
        SparkSession.builder.appName("bsky-trends")
        .master("local[*]")
        .config("spark.driver.memory", cfg.driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .config("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true")
        .config("spark.sql.streaming.noDataMicroBatches.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def read_events(spark: SparkSession, cfg: JobConfig) -> DataFrame:
    """Kafka -> parsed events with an event-time watermark, deduplicated by event_id."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.bootstrap)
        .option("subscribe", cfg.topic)
        .option("startingOffsets", cfg.starting_offsets)
        .option("maxOffsetsPerTrigger", str(cfg.max_offsets_per_trigger))
        .option("includeHeaders", "true")
        .option("failOnDataLoss", "true")
        .load()
    )
    ingest_header = F.expr("element_at(filter(headers, h -> h.key = 'ingest_ts_us'), 1).value")
    parsed = raw.select(
        F.col("key").cast("string").alias("event_id"),
        F.from_json(F.col("value").cast("string"), ENVELOPE).alias("e"),
        ingest_header.cast("string").cast("long").alias("ingest_us"),
    )
    bad = F.col("e.time_us").isNull() | F.col("e.did").isNull() | F.col("event_id").isNull()
    # Malformed rows are counted (observed metric -> stream_progress.parse_failures), never
    # silently dropped; the producer already routes undecodable frames to the DLQ topic.
    parsed = parsed.observe("parse", F.sum(F.when(bad, 1).otherwise(0)).alias("parse_failures"))
    events = (
        parsed.where(~bad)
        .select(
            "event_id",
            "ingest_us",
            F.timestamp_micros(F.col("e.time_us")).alias("event_time"),
            F.col("e.did").alias("did"),
            F.col("e.kind").alias("kind"),
            F.col("e.commit.collection").alias("collection"),
            F.col("e.commit.operation").alias("operation"),
            F.col("e.commit.record").alias("record"),
        )
        .withWatermark("event_time", cfg.watermark_delay)
    )
    return events.dropDuplicatesWithinWatermark(["event_id"]) if cfg.dedup else events


def posts(events: DataFrame) -> DataFrame:
    """Keep only newly created posts and extract their tags, domains and languages."""
    created_posts = (
        (F.col("kind") == "commit")
        & (F.col("collection") == POST_COLLECTION)
        & (F.col("operation") == "create")
    )
    return events.where(created_posts).select(
        "event_time", "ingest_us", "did", extract_udf(F.col("record")).alias("x")
    )


def _count(df: DataFrame, window: Column, *keys: str) -> DataFrame:
    """Count rows per (window, keys), keeping the newest ingest time for latency tracking."""
    return df.groupBy(window.alias("w"), *keys).agg(
        F.count(F.lit(1)).alias("count"), F.max("ingest_us").alias("max_ingest_us")
    )


def _rows(df: DataFrame) -> list[tuple[Any, ...]]:
    """Collect an aggregate micro-batch into (start, end, key, count, max_ingest_us) tuples."""
    return [
        (r["ws"], r["we"], r["key"], int(r["count"]), int(r["max_ingest_us"]))
        for r in df.select(
            F.col("w.start").alias("ws"),
            F.col("w.end").alias("we"),
            "key",
            "count",
            "max_ingest_us",
        ).collect()
    ]


def start(spark: SparkSession, cfg: JobConfig) -> None:
    """Define and start both streaming queries (1 min tumbling, 5 min sliding)."""
    # One sink (= one Postgres connection) per query: their foreachBatch calls run
    # concurrently, see PostgresSink.
    sink_1m = PostgresSink(cfg.pg_dsn, cfg.sink_retry_seconds)
    sink_5m = PostgresSink(cfg.pg_dsn, cfg.sink_retry_seconds)
    p = posts(read_events(spark, cfg))

    tags_1m = _count(
        p.select("event_time", "ingest_us", F.explode("x.tags").alias("key")),
        F.window("event_time", "1 minute"),
        "key",
    )

    def write_1m(df: DataFrame, batch_id: int) -> None:
        """foreachBatch writer for the 1-minute hashtag counts."""
        sink_1m.write([("hashtag_counts_1m", _rows(df))], batch_id, "hashtags_1m")

    real = p.where(~F.col("did").startswith(PROBE_DID_PREFIX))
    dims = real.select(
        "event_time",
        "ingest_us",
        F.explode(
            F.concat(
                F.transform(
                    "x.tags", lambda k: F.struct(F.lit("hashtag").alias("dim"), k.alias("key"))
                ),
                F.transform(
                    "x.domains", lambda k: F.struct(F.lit("domain").alias("dim"), k.alias("key"))
                ),
                F.transform(
                    "x.langs", lambda k: F.struct(F.lit("lang").alias("dim"), k.alias("key"))
                ),
            )
        ).alias("d"),
    ).select("event_time", "ingest_us", "d.dim", "d.key")
    sliding = _count(dims, F.window("event_time", "5 minutes", "1 minute"), "dim", "key")

    def write_5m(df: DataFrame, batch_id: int) -> None:
        """foreachBatch writer: 5-minute hashtag, domain and language counts in one transaction."""
        df = df.persist()
        try:
            sink_5m.write(
                [
                    ("hashtag_counts_5m", _rows(df.where(F.col("dim") == "hashtag"))),
                    ("domain_counts_5m", _rows(df.where(F.col("dim") == "domain"))),
                    ("lang_counts_5m", _rows(df.where(F.col("dim") == "lang"))),
                ],
                batch_id,
                "sliding_5m",
            )
        finally:
            df.unpersist()

    for name, frame, writer in (
        ("hashtags_1m", tags_1m, write_1m),
        ("sliding_5m", sliding, write_5m),
    ):
        (
            frame.writeStream.queryName(name)
            .outputMode("update")
            .foreachBatch(writer)
            .option("checkpointLocation", f"{cfg.checkpoint_dir}/{name}")
            .trigger(processingTime=cfg.trigger_interval)
            .start()
        )


def main() -> None:
    """Entry point: start the job; exit non-zero if a query stops so Docker restarts it."""
    cfg = JobConfig()
    logging.getLogger("py4j").setLevel(logging.WARNING)
    spark = build_session(cfg)
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressRecorder(cfg.pg_dsn))
    start(spark, cfg)
    log_event(
        log,
        "started",
        dedup=cfg.dedup,
        topic=cfg.topic,
        watermark=cfg.watermark_delay,
        trigger=cfg.trigger_interval,
        shuffle_partitions=cfg.shuffle_partitions,
    )
    try:
        spark.streams.awaitAnyTermination()
        log_event(log, "query_stopped")
    except Exception as exc:  # StreamingQueryException: log the root cause, then restart
        log_event(log, "query_failed", error=str(exc)[:4000])
    # A query ended (it never should): exit non-zero so the container restart policy restarts
    # the job, which resumes from its checkpoint.
    sys.exit(1)


if __name__ == "__main__":
    main()
