#!/bin/sh
set -eu

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"
TOPIC_RAW="${TOPIC_RAW:-traffic.raw}"
TOPIC_METRICS="${TOPIC_METRICS:-traffic.metrics}"
TOPIC_COMMANDS="${TOPIC_COMMANDS:-traffic.commands}"
TOPIC_EVENTS="${TOPIC_EVENTS:-traffic.events}"

echo "Waiting for Kafka broker at ${BOOTSTRAP}..."
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list >/dev/null

create_topic() {
  name="$1"
  partitions="$2"
  echo "Ensuring topic '${name}' (partitions=${partitions})..."
  /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${BOOTSTRAP}" \
    --create \
    --if-not-exists \
    --topic "${name}" \
    --partitions "${partitions}" \
    --replication-factor 1
}

create_topic "${TOPIC_RAW}" 3
create_topic "${TOPIC_METRICS}" 3
create_topic "${TOPIC_COMMANDS}" 1
create_topic "${TOPIC_EVENTS}" 1

echo "Active Kafka topics:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list
