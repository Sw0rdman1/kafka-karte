#!/usr/bin/env sh
# Kreira Kafka topic-e. Pokretanje iz korena projekta: sh scripts/create_topics.sh
set -e

create_topic() {
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1
}

create_topic ticket-events 3
create_topic ticket-notifications 3
create_topic ticket-events-dlq 1

docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe