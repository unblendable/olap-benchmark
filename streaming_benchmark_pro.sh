#!/bin/bash

############################################################
# Streaming Benchmark PRO (Version B - product_id as String)
############################################################

KAFKA_CONTAINER="kafka"
CLICKHOUSE_CONTAINER="clickhouse"
TOPIC="tx_stream"
TOTAL_EVENTS=100000

echo "📌 Streaming Benchmark PRO - Version B"
echo "➡ Sending events: $TOTAL_EVENTS"
START_TIME=$(date +%s)

# Produce events
seq 1 $TOTAL_EVENTS | while read n; do
  EVENT_TIME=$(date +"%Y-%m-%d %H:%M:%S")
  PAYLOAD="{\"id\":$n,\"event_time\":\"$EVENT_TIME\",\"user_id\":9,\"product_id\":$n,\"amount\":$n,\"category\":\"stream\",\"note\":\"benchmark\"}"
  echo $PAYLOAD
done | docker exec -i $KAFKA_CONTAINER \
  kafka-console-producer --bootstrap-server kafka:9092 --topic $TOPIC

echo "🔥 Completed event publishing"

# Wait for consumer to process
echo "⏳ Waiting consumption..."
sleep 5

# Monitor consumption
echo "📦 Checking consumed events..."
CONSUMED=$(docker exec -it $CLICKHOUSE_CONTAINER \
  clickhouse-client --user=admin --password=admin \
  --query="SELECT count() FROM transactions_stream;" | tr -d '\r')

END_TIME=$(date +%s)
ELAPSED=$((END_TIME - START_TIME))

echo "===================================="
echo "Benchmark Result"
echo "Produced:  $TOTAL_EVENTS"
echo "Consumed:  $CONSUMED"
echo "Duration:  ${ELAPSED}s"
echo "Rate:      $((TOTAL_EVENTS / ELAPSED)) msg/sec"
echo "===================================="

echo "🏁 Streaming Benchmark Complete!"

