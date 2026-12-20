# Results

Every number below was measured on this repository; nothing is estimated or rounded up. Each row names the command that reproduces it and the raw output file under `docs/results/`.

**Hardware and date:** Apple Silicon (arm64, 10 cores, 16 GB), macOS 27, OrbStack Docker VM with 10 CPU / 10 GiB. Measured 2026-12-20 (UTC).

**Software:** Kafka 4.3.2 (KRaft), Spark/PySpark 4.3.0 (`local[*]`), Postgres 17.12, Python 3.12.

## Claims vs. measurements

| # | Target claim | Measured | Verdict |
|---|---|---|---|
| 1 | Kafka + Spark pipeline ingesting the Jetstream at **1K+ events/s** and computing trending hashtags | **Live Jetstream (all collections): 346.2 events/s average over 30 min** (10 s samples: median 345.4, min 199.5, max 481.0). Other live windows: 380.2 events/s over 10 min; 389.5 events/s over a 25 min recording. | **Not met: 1K+ was not reached.** The live firehose delivered about 350–390 events/s at the times measured. By project decision (D-001), replayed or amplified traffic is not reported as throughput. The claim is restated as the measured live rate. |
| 2 | Late and duplicate events handled with watermarks + event-ID dedup; **zero double-counted rows** vs. ground truth | Injected test (137,053 real events plus 2,000 exact duplicates, 300 shifted duplicates, 200 stale duplicates, 400 late-within, 200 late-beyond and 100 late-but-allowed events): **26,505 rows across 4 tables, 0 mismatched, 0 double-counted**. Spark dropped exactly the 400 rows the oracle predicted as late. Negative control (dedup off) on the same data: **12,675 double-counted rows detected**. | **Met.** |
| 3 | Checkpointing + idempotent upserts give effectively-exactly-once results; **recovery after crashes < 30 s** | 20 faults (5 × each type) under 1× replayed load. Worst recovery **13.68 s** (Spark `kill -9`). Oracle match after **20/20** trials. Final state: **66,824 rows, 0 mismatched, 0 double-counted**, 0 late drops. | **Met.** |
| 4a | Link-domain and language sliding-window aggregates | `domain_counts_5m`, `lang_counts_5m`, `hashtag_counts_5m` (5 min window, 1 min slide). Included in the oracle comparisons of claims 2 and 3. Independent spot check from raw Kafka: **32/32 rows match**. | **Met.** |
| 4b | Whole stack Dockerized, one `docker compose up` | `make up` (compose `up -d --build --wait`) from empty volumes: every service healthy in **17.1–18.7 s** over 3 runs (images cached). | **Met.** |
| 4c | **p95 end-to-end latency < 3 s** | 30 min live run, 8,944 latency probes (0 missing). End-to-end (producer ingest → row visible in Postgres): **p50 336.8 ms, p95 671.4 ms, p99 978.5 ms, max 1,334.9 ms**. | **Met.** |

## 1. Throughput (live)

`make bench MINUTES=30 LABEL=...` → `docs/results/bench/04_final_30min_trigger0_shuffle2.json`

- **Method:** the change in Kafka end offsets on `jetstream.events`, sampled every 10 s, minus the latency probes actually found in the topic for the window.
- **Source:** the live public Jetstream with no collection filter (posts, likes, reposts, follows and the rest, plus identity and account events). The pipeline ran with no backlog: consumer lag median 115 messages, max 454.
- **Producer counters at the end of the run:** 675,631 events in, 0 DLQ, 0 oversize, 0 delivery retries, 0 reconnects.
- **Headroom:** this is the rate the source produced, not a pipeline limit. At this rate, Spark micro-batches took p50 207 ms / p95 409 ms (hashtags_1m) and p50 261 ms / p95 471 ms (sliding_5m). Whether the pipeline can sustain 1K+ events/s live is untested, because the live source never delivered that rate.

## 2. Late and duplicate events (correctness oracle)

`make test-correctness` → `docs/results/phase5_correctness.json` and `phase5_negative_control.json`

- **Setup:** an isolated stack is fed a 6-minute slice of a real live recording through Kafka at 20× speed. The slice is extended with seeded injections:

  | Injection | Count | What it is |
  |---|---|---|
  | `dup_exact` | 2,000 | Byte-identical copies |
  | `dup_shifted` | 300 | Same event_id, `time_us` +50–120 ms (cross-instance duplicates) |
  | `stale_dup` | 200 | Copy arriving after the original's window closed |
  | `late_within` | 400 | Late but inside the watermark |
  | `late_beyond` | 200 | Later than the 2 min watermark |
  | `late_ok` | 100 | Late but in a window the watermark has not yet closed |

- **Oracle:** a pure-Python batch reimplementation of the watermark and dedup semantics, run over the exact message sequence written to Kafka.
- **Comparison:** every (window, key, count) row in all four tables must equal the oracle's.
- **Late events:** among the injected late events, the ones Spark had to drop are exactly the 400 rows the oracle predicted, per query.
- **Negative control:** the same run with `DEDUP=false` must fail, and does, with 12,675 double-counted rows. This proves the checker can detect double counting.
- **Observed lateness, which sets the watermark** (`make lateness` → `phase3_lateness.json`):
  - in Jetstream order, 0 of 75,466 events were late;
  - in Kafka arrival order after a producer outage, p99 18.1 s, p99.9 24.9 s, max 31.5 s.

  A 30 s watermark would have been unsafe, so it is 2 min (D-012).

## 3. Effectively-exactly-once and recovery

`make chaos` → `docs/results/phase6_chaos.json`

The unmodified producer reads a real recording that a Jetstream-compatible server replays at 1× real time, so ground truth is exact. Faults are injected round-robin, 45 s apart, while data flows.

**Recovery time** runs from the fault start to the Postgres write of the first latency probe created *after* the fault command returned (definition in D-018).

| Fault | Trials | Median | Worst | All (s) |
|---|---|---|---|---|
| `kill -9` Spark driver | 5 | 13.25 s | 13.68 s | 11.59, 13.51, 13.68, 13.04, 13.25 |
| `docker compose restart kafka` | 5 | 5.44 s | 6.44 s | 5.24, 6.44, 5.44, 5.13, 5.48 |
| `docker compose restart postgres` | 5 | 1.88 s | 2.04 s | 1.95, 2.04, 1.45, 1.88, 1.78 |
| `kill -9` producer (mid-batch) | 5 | 1.91 s | 2.56 s | 2.01, 1.62, 1.79, 2.56, 1.91 |

After every trial, all windows closed by the watermark matched the oracle: 0 mismatches in 20/20 trials. At the end, every row matched:

| Table | Rows | Total count | Mismatched | Double-counted |
|---|---|---|---|---|
| hashtag_counts_1m | 10,231 | 12,829 | 0 | 0 |
| hashtag_counts_5m | 42,168 | 64,145 | 0 | 0 |
| domain_counts_5m | 13,709 | 39,135 | 0 | 0 |
| lang_counts_5m | 716 | 189,680 | 0 | 0 |

**Producer under faults**, `make fault-ingest` → `phase2_ingest_faults.json`, live:
- an independent recorder compared against Kafka across a `kill -9`, a 20 s network partition and a graceful restart: **0 of 52,821 events missing**;
- 37,019 duplicate copies were written; downstream dedup removes them.

**A bug the chaos test found:** both queries shared one Postgres connection, which let a Postgres restart roll back a batch whose Kafka offsets were already committed (up to 3,804 undercounted rows). It was fixed in D-019, and the table above is from the rerun after the fix. The correctness test was also rerun after the fix: 0 mismatched.

## 4. Latency and tuning

**Method:** every 200 ms the producer injects a post with a unique hashtag. Its event time is pinned to the latest real `time_us`, so it flows through the same watermark, dedup and windows as real posts. Latency = `first_written_at` of that tag's row in Postgres − the producer's ingest timestamp. Both clocks are on the same host. Probes are excluded from all user-facing views.

10 min live runs per configuration (`docs/results/bench/0[1-3]*.json`) and the final 30 min run:

| Run | Trigger | Shuffle partitions | Events/s (live) | p50 | p95 | p99 | Spark CPU mean | Lag median / max (msgs) |
|---|---|---|---|---|---|---|---|---|
| 01 baseline, 10 min | 0 s | 4 | 380.2 | 491.0 ms | 861.2 ms | 1039.5 ms | 254.6% | 188.5 / 914 |
| 02, 10 min | 0 s | 2 | 365.2 | 462.5 ms | 863.7 ms | 1092.5 ms | 175.1% | 157.5 / 421 |
| 03, 10 min | 1 s | 2 | 352.4 | 805.3 ms | 1312.7 ms | 1499.7 ms | 65.5% | 329.5 / 1042 |
| **04 final, 30 min** | 0 s | 2 | 346.2 | **336.8 ms** | **671.4 ms** | **978.5 ms** | 227.9% | 115 / 454 |

- Reducing shuffle partitions from 4 to 2 left latency unchanged and cut CPU in the 10 min comparison (254.6% → 175.1%). It is the default.
- A 1 s trigger trades +449 ms of p95 for a further 63% less CPU. It is documented as the low-CPU setting; the default stays 0 s (D-020).
- Spark CPU in the 30 min run (227.9%) was higher than in the 10 min run with the same settings (175.1%). CPU is reported as measured, run by run, not averaged.
- Spark reported 0 late rows dropped and 0 parse failures in every benchmark run.

## Reproducing

```bash
make up                  # one command; then make psql / open http://localhost:3000
make test                # lint, mypy strict, 79 unit tests
make record SECONDS=1500 OUT=data/recordings/phase2.jsonl.zst   # input for the next two
make test-correctness    # claim 2
make chaos               # claim 3 (~25 min)
make bench MINUTES=30 LABEL=final   # claims 1 and 4c (live)
make spot-check          # claim 4a, independent recount
```

Live numbers depend on Bluesky's traffic at the time you run them.
