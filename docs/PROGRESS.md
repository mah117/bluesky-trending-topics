# Progress

## Status: all phases complete (2026-12-20)

## Done
- **Phase 0 (2026-12-20):** Recon on macOS 27 arm64, 10 cores, 16 GB RAM; installed OrbStack (Docker 29.8.2, Compose v5.5.0, VM 10 CPU / 8 GB), OpenJDK 21 and uv-managed Python 3.12. Jetstream is live on all 4 public hosts: ~402 eps unfiltered, ~35 posts/s filtered, wall−time_us p99 ≈ 385 ms. Versions pinned (D-003) and smoke-tested end to end: Kafka 4.3.2 → Spark 4.3.0 → Postgres 17.12. SPEC.md written.
- **Phase 1 (2026-12-20):** docker-compose with KRaft Kafka, topic init, Postgres + idempotent migrations, a Spark local-mode driver image (jars baked in), the producer, and Grafana provisioning. Healthchecks on every service. `make clean && make up` → all healthy in 19.4 s, with rows in Postgres within 40 s.
- **Phase 2 (2026-12-20):** Recorder (`make record`) and replayer (paced N×, `--shift-to-now`, fatal on any delivery failure; smoke test 75,466 sent = 75,466 in topic). Fault test (`make fault-ingest`), with an independent recorder as ground truth: kill -9, a 20 s network partition (forcing failover to another Jetstream instance) and a graceful restart → **0 of 52,821** recorder events missing from Kafka (`docs/results/phase2_ingest_faults.json`). It found and fixed a real bug: identity/account IDs used the relay-specific `seq` (D-004). Live ingest median 384.6 eps over 37 × 10 s samples; DLQ 0; delivery retries 0. Graceful shutdown went from 10.4 s to 2.5 s.
- **Phase 3 (2026-12-20):** Spark job: explicit schema, event time = `time_us`, 2-minute watermark chosen from measured lateness (D-012: Jetstream order 0 late / 75,466; Kafka arrival order max 31.5 s, caused by partition skew during outage catch-up), `dropDuplicatesWithinWatermark(event_id)`, tumbling 1 min hashtags, update mode + idempotent upserts (D-011), `trending_hashtags` view with velocity. Spark-recorded late drops: 0 over 631K rows.
- **Phase 4 (2026-12-20):** Sliding 5 min / 1 min windows for hashtags, domains and languages, one upsert table each (D-013, D-014). `make spot-check` recount from raw Kafka (independent string logic): **32/32 top-N keys match, 0 mismatches** across all four tables (`docs/results/phase4_spot_check.txt`).

- **Phase 5 (2026-12-20):** `make test-correctness`. An isolated stack and a pure-Python oracle replay a real 6-min slice (137,053 events) plus 2,300 injected duplicates, 400 late-within and 400 late-beyond events. **26,505 rows compared across 4 tables: 0 mismatched, 0 double-counted**; Spark late drops = 400 = oracle late drops. Negative control (dedup off): **12,675 double-counted rows detected**. Found and fixed: oversize frames crash-looped the producer (D-015); the Docker VM hung with two full stacks (VM raised to 10 GB, test stack slimmed; D-016). 79 unit tests.

- **Phase 6 (2026-12-20):** `make chaos`. The unmodified producer reads a real recording served at 1× by a Jetstream-compatible replay server (D-018). 20 faults (5 each of kill -9 Spark, restart Kafka, restart Postgres, kill -9 producer), all recovered. Recovery median/worst: Spark 13.25/13.68 s, Kafka 5.44/6.44 s, Postgres 1.88/2.04 s, producer 1.91/2.56 s. 20/20 per-trial closed-window checks matched; final **66,824 rows, 0 mismatched, 0 double-counted**, 0 late drops (`docs/results/phase6_chaos.json`). Found and fixed a lost-update bug from a sink connection shared by concurrent queries (D-019), and a recovery-measurement artifact (D-018). Diagnosed Docker VM freezes as macOS idle sleep and fixed them with caffeinate (D-017). Phase 5 rerun after the fix: 0 mismatched; negative control 12,675 detected.

- **Phase 7 (2026-12-20):** live tuning runs (D-020). Shuffle partitions 4 → 2 (same p95, CPU 254.6% → 175.1%); a 1 s trigger is documented as the low-CPU option. Final 30 min live run: 346.2 events/s, p50 336.8 / p95 671.4 / p99 978.5 ms, 8,944 probes, 0 missing.
- **Phase 8 (2026-12-20):** README (architecture, design choices, guarantees and limits, sample queries with real output), RESULTS.md (claim vs. measured), resume bullets checked against RESULTS.md by `make test`, CI green. `make up` from empty volumes: 17.1–18.7 s.

## Claim outcomes
- C1 throughput: **not met as stated (1K+).** Restated as the measured live rate, 346.2 events/s (30 min).
- C2 dedup/late: met (0 double-counted; negative control detects 12,675).
- C3 exactly-once + recovery: met (worst 13.68 s; 20/20 trials oracle-exact).
- C4 domains/langs, one command, p95 < 3 s: met (p95 671.4 ms).

## Known limits
See README "Guarantees and limits": single broker, local Spark, late data beyond the 2 min watermark is dropped and counted.
