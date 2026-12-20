# Progress

## Current phase: 3 (streaming core: lateness analysis, watermark, hand-checked top-N)

## Done
- **Phase 0 (2026-12-20):** Recon on macOS 27 arm64, 10 cores, 16 GB RAM; installed OrbStack (Docker 29.8.2, Compose v5.5.0, VM 10 CPU / 8 GB), OpenJDK 21 and uv-managed Python 3.12. Jetstream is live on all 4 public hosts: ~402 eps unfiltered, ~35 posts/s filtered, wall−time_us p99 ≈ 385 ms. Versions pinned (D-003) and smoke-tested end to end: Kafka 4.3.2 → Spark 4.3.0 → Postgres 17.12. SPEC.md written.
- **Phase 1 (2026-12-20):** docker-compose with KRaft Kafka, topic init, Postgres + idempotent migrations, a Spark local-mode driver image (jars baked in), the producer, and Grafana provisioning. Healthchecks on every service. `make clean && make up` → all healthy in 19.4 s, with rows in Postgres within 40 s.
- **Phase 2 (2026-12-20):** Recorder (`make record`) and replayer (paced N×, `--shift-to-now`, fatal on any delivery failure; smoke test 75,466 sent = 75,466 in topic). Fault test (`make fault-ingest`), with an independent recorder as ground truth: kill -9, a 20 s network partition (forcing failover to another Jetstream instance) and a graceful restart → **0 of 52,821** recorder events missing from Kafka (`docs/results/phase2_ingest_faults.json`). It found and fixed a real bug: identity/account IDs used the relay-specific `seq` (D-004). Live ingest median 384.6 eps over 37 × 10 s samples; DLQ 0; delivery retries 0. Graceful shutdown went from 10.4 s to 2.5 s.
- The core producer and Spark job (planned for Phases 2–4) already run live; first observed numbers: ~365 eps, ~300 ms micro-batches, probe latency p50 375 / p95 549 ms over a 40 s window (not yet a benchmark).

## Next
1. Phase 2: forced-disconnect test (cursor resume), recorder + replayer, sustained-ingest log.
2. Phase 3: lateness analysis → watermark choice; hand-checked top-N sample.

## Known issues / open items
- The Grafana dashboard is not built yet (only the datasource is provisioned).
- The watermark is a 30 s placeholder until the Phase 3 lateness analysis.
