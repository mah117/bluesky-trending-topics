#!/usr/bin/env bash
# Idempotent topic creation (run by the kafka-init one-shot service).
# events: 6 partitions = parallelism for the local[*] Spark driver with headroom; keyed by
#         event_id so all copies of an event share a partition. Retained 24 h or 1 GiB per
#         partition (whichever comes first) so the job can replay a long outage.
# dlq:    malformed frames, kept 7 days for inspection.
set -euo pipefail
KT=/opt/kafka/bin/kafka-topics.sh
create() {
  "$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic "$1" \
        --partitions "$2" --replication-factor 1 "${@:3}"
}
create "${EVENTS_TOPIC:-jetstream.events}" "$PARTITIONS" \
  --config retention.ms=86400000 --config retention.bytes=1073741824 \
  --config compression.type=producer --config message.timestamp.type=LogAppendTime
create "${DLQ_TOPIC:-jetstream.dlq}" 1 --config retention.ms=604800000
"$KT" --bootstrap-server "$BOOTSTRAP" --describe --topic "${EVENTS_TOPIC:-jetstream.events}"
