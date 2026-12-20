# SPEC: Acceptance criteria and how each is measured

All numbers in RESULTS.md must come from the procedures below and be reproducible with the
listed `make` target. All timestamps are taken on one host (Docker VM on the same Mac),
so producer, Spark and Postgres share a clock; no cross-machine skew is involved.

## Definitions

| Term | Definition |
|---|---|
| **event** | One JSON message received from the Jetstream websocket (`kind` ∈ commit/identity/account), all collections, no `wantedCollections` filter. |
| **event_id** | `sha256(did\|commit\|collection\|rkey\|rev\|operation)[:32]` for commits; `did\|kind\|seq` for identity/account (D-004). Kafka message key. |
| **event time** | Jetstream `time_us` (server-assigned µs). Never `createdAt` (client-supplied, untrusted). |
| **ingest_ts** | `time.time_ns()//1000` taken by the producer when the websocket frame is received (probes: when created, immediately before `produce`). Carried as Kafka header `ingest_ts_us`. |
| **row write time** | `updated_at = clock_timestamp()` set by the Postgres upsert inside the foreachBatch transaction. |
| **probe** | Synthetic post produced by the producer every 200 ms with a unique hashtag `__probe_<seq>` (D-010). It travels Kafka → Spark → Postgres like any post. |

## C1: Throughput (claim relaxed per user decision 2026-12-20)
*Original:* 1K+ events/sec. *Decision:* claim only the **live** rate; no amplified replay numbers.
- **Measure:** the producer logs `events_in` every 10 s; `make bench` also samples the Kafka topic end offsets every 10 s. Throughput = Δ(end offsets) / Δt over the run, reported as median and max of 10 s buckets, plus the whole-run average.
- **Pipeline keeps up:** Spark's `numInputRows/s` ≈ producer rate, and consumer lag (end offset − committed Spark offset) is bounded (no monotonic growth) over the run.
- **Pass:** the stated number is exactly what was measured live. 1K+ is claimed only if a live run measures it.

## C2: Duplicates and late events
- **Ground truth:** a 6-minute slice of a real recording (137,053 events) replayed into an isolated stack (`make test-correctness`), with known injections.
  - **Phase 1** (paced replay while Spark runs): 2,000 exact duplicates, 300 duplicates with `time_us` shifted ±500 ms (cross-instance failover), and 400 real posts moved 30–90 s later in arrival order (late, but inside the 2-min watermark).
  - **Phase 2** (sent after Spark has consumed phase 1, so the watermark is known exactly): 200 new posts 5–10 min behind the max event time (**beyond** the watermark), 100 new posts 10–60 s behind (within), and 200 stale duplicates older than the watermark.
- **Oracle:** pure Python, independent of Spark (`tests/correctness/oracle.py`). It keeps the first copy per event_id in arrival order, drops an event if `event_time < max_event_time(previous phases) − 2 min`, and counts posts per window. Within phase 1, batch boundaries are non-deterministic, so by construction no first copy is late by more than 91 s (asserted) and phase 1 can never legitimately drop.
- **Measure:** per table, `double_counted_rows` (pg.count > oracle.count), `undercounted_rows`, `missing_rows`, `extra_rows`, plus Spark's own `late_rows_dropped`.
- **Pass:** all four diffs are 0 for every table, and Spark's late-drop count equals the oracle's.
- **Negative control:** the same test with dedup disabled (`--negative-control`) must report double-counted rows > 0, which proves the check can fail.

## C3: Effectively-exactly-once and recovery < 30 s
- **Setup (`make chaos`):** isolated stack; the unmodified producer reads a real recording served at 1× real time by a Jetstream-compatible replay server (D-018), so the exact event set is known.
- **Faults:** 5 trials each, round-robin, 45 s apart: `pkill -9` of the Spark driver, `docker compose restart kafka`, `docker compose restart postgres`, `pkill -9` of the producer (mid-batch).
- **Recovery time:** `t_recover − t_fault`. `t_fault` is when the fault command is issued; `t_recover` is the Postgres `first_written_at` of the first probe **created after the fault command returned**. A probe created while a component was still shutting down could otherwise fake an instant recovery (D-018). Reported per fault type: median and worst.
- **Correctness:** after every trial, all windows closed by the watermark must equal the oracle exactly. At the end, once the job has consumed the whole topic, every row in all 4 tables must.
- **Pass:** worst-case recovery < 30 s for every fault type, 0 mismatched rows after every trial and at the end.

## C4: Sliding aggregates, one-command stack, p95 latency < 3 s
- **Aggregates:** hashtags (tumbling 1 min and sliding 5 min/1 min), link domains (sliding 5 min/1 min), languages (sliding 5 min/1 min), each in its own upsert table; spot-checked against raw records.
- **One command:** from a clean clone, `docker compose up -d` (or `make up`) brings every service healthy and data flowing without manual steps.
- **Latency:** for each probe, `latency = row write time − ingest_ts` of the probe's own row (the first write of that row). Over a ≥ 10 min live run (`make bench`): report p50/p95/p99/max and the count of probes. Probes that never appear count as failures, not as missing data.
- **Pass:** p95 < 3000 ms.
