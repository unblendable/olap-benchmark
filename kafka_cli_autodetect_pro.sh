#!/bin/bash
set -e

TOPIC=${1:-tx_stream}
BROKER=${2:-kafka:9092}
ROWS=${3:-100000}

echo "🔥 Kafka CLI Auto‑Detect Mode"
echo "📌 Topic: $TOPIC"
echo "📌 Broker: $BROKER"
echo "📌 Rows:   $ROWS"

echo ""
echo "🔍 Detecting docker network..."
NETWORK=$(docker network ls --format '{{.Name}}' | grep -E 'olap|default' | head -n 1)

if [ -z "$NETWORK" ]; then
  echo "❌ No docker network available — aborting"
  exit 1
fi
echo "✔ Using network: $NETWORK"

echo ""
echo "🔍 Detecting usable Kafka console producer..."

# Try inside Kafka container first
TRY_INSIDE=$(docker exec kafka sh -c "command -v kafka-console-producer.sh 2>/dev/null || command -v kafka-console-producer 2>/dev/null" || true)

if [[ -n "$TRY_INSIDE" ]]; then
    echo "✔ Kafka CLI found inside kafka container → $TRY_INSIDE"
    echo "📌 Streaming synthetic messages..."
    docker exec -i kafka bash -c "
    seq 1 $ROWS | awk '{printf(\"{\\\"id\\\":%s,\\\"event_time\\\":\\\"2025-01-01T10:00:00\\\",\\\"user_id\\\":100,\\\"product_id\\\":\\\"PX\\\",\\\"amount\\\":10.0,\\\"category\\\":\\\"bench\\\",\\\"note\\\":\\\"test\\\"}\\n\", \$1)}' | \
    $TRY_INSIDE --broker-list $BROKER --topic $TOPIC"
    echo "✔ Published using internal Kafka CLI"
    exit 0
fi

echo "⚠ Kafka CLI missing inside Kafka container — scanning external images..."

# Try Bitnami CLI container
if docker run --rm bitnami/kafka:3 kafka-console-producer.sh --help >/dev/null 2>&1; then
    USE_IMAGE="bitnami/kafka:3"
    USE_BIN="kafka-console-producer.sh"
    echo "✔ Using external Kafka CLI: $USE_IMAGE"
else
    echo "⚠ Bitnami CLI not found or no producer binary"
fi

# Try Confluent CLI container
if [ -z "$USE_IMAGE" ] && docker run --rm confluentinc/cp-kafka:latest kafka-console-producer --help >/dev/null 2>&1; then
    USE_IMAGE="confluentinc/cp-kafka:latest"
    USE_BIN="kafka-console-producer"
    echo "✔ Using external Kafka CLI: $USE_IMAGE"
fi

# Fail if no CLI detected
if [ -z "$USE_IMAGE" ]; then
    echo "❌ No Kafka CLI provider detected — aborting"
    exit 1
fi

echo ""
echo "🚀 Streaming messages using external CLI container: $USE_IMAGE"
docker run -i --network=$NETWORK $USE_IMAGE bash -c "
seq 1 $ROWS | \
awk '{printf(\"{\\\"id\\\":%s,\\\"event_time\\\":\\\"2025-01-01T10:00:00\\\",\\\"user_id\\\":100,\\\"product_id\\\":\\\"PX\\\",\\\"amount\\\":10.0,\\\"category\\\":\\\"bench\\\",\\\"note\\\":\\\"test\\\"}\\n\", \$1)}' | \
$USE_BIN --broker-list $BROKER --topic $TOPIC
"

echo "✔ Kafka Streaming Completed 🎉"

