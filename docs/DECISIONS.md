# Design decisions

Each entry lists the decision, the alternatives considered, and the reason. **[USER]** marks a decision the user made.

## D-001 [USER] Live-only throughput claim
Recon (2026-12-20, ~01:00 UTC) measured ~402 eps unfiltered and ~35 posts/s. The user chose to report the real live rate instead of amplifying recorded traffic. The recorder/replayer is used only for correctness ground truth and chaos tests (at 1×).

## D-002 [USER] PySpark, local mode, local-only deployment; Grafana UI
- **Spark `local[*]` in one container**, not a standalone master/worker. At hundreds of eps the work fits easily in one JVM. Cluster mode would add two more JVMs, RPC and executor scheduling, and slow restarts (a recovery target < 30 s favors one process). The code is cluster-agnostic: changing `--master` is the only difference.
- Grafana runs over Postgres for the demo dashboard.

## D-003 Version pins (verified by running them together, Phase 0)
| Component | Pin | Why |
|---|---|---|
| Kafka | `apache/kafka:4.3.2` | Latest stable patch; KRaft-only (no ZooKeeper). 4.4.0 was days old. |
| Spark / PySpark | `4.3.0` (Scala 2.13), pip wheel | Latest release; supports `dropDuplicatesWithinWatermark` and the RocksDB state store. |
| Kafka connector | `spark-sql-kafka-0-10_2.13:4.3.0` + `kafka-clients:3.9.2`, `commons-pool2:2.13.1` | Exactly the versions in the connector's POM; jars are baked into the image (no runtime `--packages` resolution, which would slow restarts and need network). |
| JRE | Temurin 21 | Supported by Spark 4.x. |
| Python | 3.12 in every image | The official `apache/spark` image ships 3.10; one interpreter everywhere avoids driver/UDF version mismatches, so we build our own Spark image from `python:3.12-slim` + pip `pyspark`. |
| Postgres | `17.12` | Mature; avoids the PG18 data-directory layout change for volumes. |
| Grafana | `13.3.3` | Latest stable. |
| psycopg | 3.3.10 | Fast `executemany` pipeline mode for upserts. |

## D-004 Event identity
Commits: `sha256(did|commit|collection|rkey|rev|operation)[:32]`. Alternatives:
- `time_us`: rejected because each Jetstream instance stamps its own, so failover would create false uniques.
- commit `cid`: rejected because it is absent on deletes.
- `rev` (a repo revision TID, unique per commit within a repo), together with `did`, `rkey` and `operation`, identifies a record operation; 128 bits makes collisions practically impossible.

**Identity/account events: found a bug, measured, and fixed (Phase 2).** The first version used the firehose `seq`. The fault test lost 1,157 identity/account events, and all of them arrived while the producer had failed over to jetstream2.us-west. A side-by-side capture of us-east and us-west showed `seq` matched in **0/701** shared events (each instance reads a different relay), while `time`, `handle`, `active` and `status` matched (699–701/701). The ID is now `did|kind|canonical-json(payload minus seq)`. After the fix the fault test, with a real failover, measured 0 missing.

The ID is the Kafka key, which gives a stable partition, so all copies of an event land in the same partition.

## D-005 Producer resilience
- **Delivery-safe cursor:** each event gets a sequence number. Kafka acks (out of order across partitions) advance a contiguous low-water mark, and only the `time_us` of an event whose predecessors are *all* acked is persisted (atomic tmp+fsync+rename, every 1 s and on shutdown). An alternative is persisting the last-received `time_us`, rejected because a crash could skip events still in the librdkafka queue.
- **Rewind 5 s on resume:** covers clock differences between Jetstream instances (time_us is per-instance) and any in-flight edge. The cost is duplicates, which are expected and removed by event-ID dedup (D-011). Measured: 31–37K duplicate copies across a ~440K-message topic after repeated fault tests.
- **Reconnect:** exponential backoff (1 s → 30 s, ×[0.5,1] jitter, reset after 30 s stable), rotating across the 4 public instances. Ping 10 s / timeout 10 s detects a dead TCP path in ≤ 20 s. `close_timeout=2` (the default 10 s made graceful shutdown take 10.4 s; it now takes 2.5 s).
- **Kafka:** idempotent producer, `acks=all`, lz4, `linger.ms=20`, 256 KB batches. Delivery failures after librdkafka's own retries are re-enqueued, never dropped. A full local queue applies backpressure (poll and retry) instead of raising.
- **Dead letters:** frames that are not JSON or lack `did`/`kind`/`time_us` go to `jetstream.dlq` with an `error` header; counted in the `dlq` stat.
- **Probes:** every 200 ms, with event time pinned to the newest *real* event's `time_us`, so probes never advance the watermark while real data is pending (e.g. during an outage backfill).

## D-006 Kafka topic layout
`jetstream.events`: 6 partitions, keyed by event_id. At ~400 eps one partition would suffice. 6 lets the `local[*]` driver read in parallel (10 cores) without many tiny tasks. Retention is 24 h or 1 GiB/partition (whichever first), so the job can replay a long outage; that is ≈ 6 GiB disk worst case (about 0.23 MB/s raw before lz4). `message.timestamp.type=LogAppendTime` gives a broker-side timestamp for latency decomposition. `jetstream.dlq`: 1 partition, 7 days. Single broker, RF=1: local-only deployment (D-002); this is not HA and is documented as a limit.

*(More entries are added per phase.)*
