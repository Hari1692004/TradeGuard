#!/usr/bin/env bash
# Creates the project topics. Safe to run again: existing topics are left alone.
set -euo pipefail

day_ms=86400000

create() {
  local topic=$1 partitions=$2 days=$3
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists \
    --topic "$topic" --partitions "$partitions" --replication-factor 1 \
    --config "retention.ms=$((days * day_ms))"
}

create trades.raw 6 7
create trades.dlq 1 14
create trades.bench 6 1
