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
`sha256(did|commit|collection|rkey|rev|operation)[:32]`. Alternatives:
- `time_us`: rejected because it differs between Jetstream instances for the same commit, and failover would create false uniques.
- commit `cid`: rejected because it is absent on deletes.
- `rev`: a repo revision TID, unique per commit within a repo; with `did`, `rkey` and `operation` it identifies a record operation. 128 bits makes a collision practically impossible.
- identity/account events use their firehose `seq`.

The ID is the Kafka key, which gives a stable partition, so duplicates of an event land in the same partition.

*(More entries are added per phase.)*
