#!/usr/bin/env bash
# Crée le topic partitionné et affiche sa description (preuve pour le rapport).
set -euo pipefail
TOPIC="${1:-orders.events}"
PARTITIONS="${2:-3}"

docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic "$TOPIC" --partitions "$PARTITIONS" --replication-factor 1

docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic "$TOPIC"
