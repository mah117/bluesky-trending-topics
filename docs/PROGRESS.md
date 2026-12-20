# Progress

## Current phase: 5 (correctness oracle: injected duplicates and late events)

## Done
- **Phase 0 (2026-12-20):** Recon on macOS 27 arm64, 10 cores, 16 GB RAM; installed OrbStack (Docker 29.8.2, Compose v5.5.0, VM 10 CPU / 8 GB), OpenJDK 21 and uv-managed Python 3.12. Jetstream is live on all 4 public hosts: ~402 eps unfiltered, ~35 posts/s filtered, wall−time_us p99 ≈ 385 ms. Versions pinned (D-003) and smoke-tested end to end: Kafka 4.3.2 → Spark 4.3.0 → Postgres 17.12. SPEC.md written.
- **Phase 1 (2026-12-20):** docker-compose with KRaft Kafka, topic init, Postgres + idempotent migrations, a Spark local-mode driver image (jars baked in), the producer, and Grafana provisioning. Healthchecks on every service. `make clean && make up` → all healthy in 19.4 s, with rows in Postgres within 40 s.
- **Phase 2 (2026-12-20):** Recorder (`make record`) and replayer (paced N×, `--shift-to-now`, fatal on any delivery failure; smoke test 75,466 sent = 75,466 in topic). Fault test (`make fault-ingest`), with an independent recorder as ground truth: kill -9, a 20 s network partition (forcing failover to another Jetstream instance) and a graceful restart → **0 of 52,821** recorder events missing from Kafka (`docs/results/phase2_ingest_faults.json`). It found and fixed a real bug: identity/account IDs used the relay-specific `seq` (D-004). Live ingest median 384.6 eps over 37 × 10 s samples; DLQ 0; delivery retries 0. Graceful shutdown went from 10.4 s to 2.5 s.
- **Phase 3 (2026-12-20):** Spark job: explicit schema, event time = `time_us`, 2-minute watermark chosen from measured lateness (D-012: Jetstream order 0 late / 75,466; Kafka arrival order max 31.5 s, caused by partition skew during outage catch-up), `dropDuplicatesWithinWatermark(event_id)`, tumbling 1 min hashtags, update mode + idempotent upserts (D-011), `trending_hashtags` view with velocity. Spark-recorded late drops: 0 over 631K rows.
- **Phase 4 (2026-12-20):** Sliding 5 min / 1 min windows for hashtags, domains and languages, one upsert table each (D-013, D-014). `make spot-check` recount from raw Kafka (independent string logic): **32/32 top-N keys match, 0 mismatches** across all four tables (`docs/results/phase4_spot_check.txt`).

## Next
1. Phase 5: batch oracle over a recorded slice + injected duplicates and late events (inside and beyond the watermark), compared with Postgres in an isolated stack; double-count = measured 0.
2. Phase 6: chaos (kill -9 Spark, restart Kafka/Postgres, kill producer), ≥ 5 trials each, recovery time distribution + oracle match after each.

## Known issues / open items
- The Grafana dashboard is not built yet (only the datasource is provisioned).
- Live rate (~385 eps) is below 1K; per D-001 the claim will state the measured live rate.
