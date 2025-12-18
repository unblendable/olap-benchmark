#!/bin/bash
TOPIC="tx_stream"

timestamp=$(date +"%Y-%m-%dT%H:%M:%S%z")
echo "[INFO] Generating 100 JSON rows with timestamp: $timestamp"

# build all messages in one heredoc
MESSAGES=""
for i in $(seq 1 100); do
  MESSAGES+="{\"id\":\"$i\",\"user_id\":\"u$i\",\"product_id\":\"p$i\",\"category\":\"fast\",\"amount\":$i,\"event_time\":\"$timestamp\"}"$'\n'
done

echo "[INFO] Sending to Kafka in ONE docker exec call..."
echo "$MESSAGES" | docker exec -i kafka kafka-console-producer \
  --broker-list kafka:9092 \
  --topic $TOPIC

echo "[INFO] Completed sending 100 messages."

