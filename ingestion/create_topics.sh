#!/bin/bash
set -e
topic() { /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:19092 --create --if-not-exists --topic "$@"; }
topic adsb-events --partitions 6 --replication-factor 3 --config min.insync.replicas=2 --config retention.ms=172800000
topic adsb-dlq --partitions 1 --replication-factor 3
for t in runway_status flight_schedules runway_slots gate_assignments; do
  topic ops.public.$t --partitions 1 --replication-factor 3
done
for t in configs:1 offsets:3 status:3; do
  topic _connect_${t%:*} --partitions ${t#*:} --replication-factor 3 --config cleanup.policy=compact
done
topic __debezium-heartbeat.ops --partitions 1 --replication-factor 3
