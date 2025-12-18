#!/bin/bash

TOPIC="tx_stream"
DRUID_SQL="http://localhost:8888/druid/v2/sql"

echo "------------------------------------------------------------"
echo "🚀 ULTRA FAST BENCHMARK — 100,000 ROWS"
echo "------------------------------------------------------------"
START_TIME=$(date +%s)
echo "[INFO] Started at $(date)"

#############################################
# STEP 1: Query baseline
#############################################
echo "------------------------------------------------------------"
echo "[INFO] Step 1: Query baseline from Druid..."
baseline=$(curl -s -X POST $DRUID_SQL \
  -H 'Content-Type: application/json' \
  -d '{"query":"SELECT COUNT(*) AS c FROM tx_stream"}' | jq '.[0].c')

echo "[INFO] Baseline rows = $baseline"

#############################################
# STEP 2: Generate 100k rows (FAST)
#############################################
echo "------------------------------------------------------------"
echo "[INFO] Step 2: Generate 100k JSON rows..."

GEN_START=$(date +%s)

seq 1 100000 | jq -R '
  ($i := (. | tonumber)) |
{
  id: $i,
  user_id: ("u" + ($i|tostring)),
  product_id: ("p" + ($i|tostring)),
  category: "fast",
  amount: 1,
  event_time: "2025-12-12T19:00:00Z"
}
' > bulk.json

GEN_END=$(date +%s)
GEN_TIME=$((GEN_END - GEN_START))

echo "[INFO] bulk.json generated ($(wc -l < bulk.json) rows)"
echo "[INFO] JSON generation time: ${GEN_TIME}s"

#############################################
# STEP 3: Produce 100k messages to Kafka
#############################################
echo "------------------------------------------------------------"
echo "[INFO] Step 3: Producing 100k messages to Kafka topic '$TOPIC'..."

PROD_START=$(date +%s)

docker exec -i kafka kafka-console-producer \
  --broker-list kafka:9092 \
  --topic $TOPIC < bulk.json

PROD_END=$(date +%s)
PROD_TIME=$((PROD_END - PROD_START))

echo "[INFO] Kafka produce time: ${PROD_TIME}s"

#############################################
# STEP 4: Poll ingestion
#############################################
echo "------------------------------------------------------------"
echo "[INFO] Step 4: Polling ingestion from Druid..."

TARGET=$((baseline + 100000))
echo "[INFO] Expected rows = $TARGET"

POLL_START=$(date +%s)
MAX_ATTEMPTS=60
SLEEP_SEC=1

for i in $(seq 1 $MAX_ATTEMPTS); do
  curr=$(curl -s -X POST $DRUID_SQL \
    -H 'Content-Type: application/json' \
    -d '{"query":"SELECT COUNT(*) AS c FROM tx_stream"}' | jq '.[0].c')

  delta=$((curr - baseline))

  echo "[POLL $i] current=$curr  delta=$delta"

  if [[ $curr -ge $TARGET ]]; then
    END_TIME=$(date +%s)
    break
  fi

  sleep $SLEEP_SEC
done

TOTAL_TIME=$((END_TIME - START_TIME))
INGEST_TIME=$((END_TIME - PROD_END))

#############################################
# STEP 5: Summary
#############################################
echo "------------------------------------------------------------"
echo "🏁 BENCHMARK COMPLETE"
echo "------------------------------------------------------------"
echo "Baseline rows        : $baseline"
echo "Final rows           : $curr"
echo "Expected rows        : $TARGET"
echo "Kafka produce time   : ${PROD_TIME}s"
echo "Ingestion latency    : ${INGEST_TIME}s"
echo "TOTAL benchmark time : ${TOTAL_TIME}s"

THROUGHPUT=$(echo "scale=2; 100000 / $INGEST_TIME" | bc -l)
echo "Throughput           : $THROUGHPUT rows/sec"
echo "------------------------------------------------------------"
echo "Done at $(date)"

