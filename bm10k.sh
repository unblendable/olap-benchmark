#!/bin/bash
set -e

TOPIC="tx_stream"
ROWS=10000
BULK="bulk10k.json"

log() {
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] $1"
}

echo "------------------------------------------------------------"
echo "🚀 ULTRA FAST BENCHMARK — 10,000 ROWS (Latency Analysis)"
echo "------------------------------------------------------------"

# -----------------------------
# Step 1 — Baseline
# -----------------------------
log "Step 1: Query baseline row count from Druid..."
baseline=$(curl -s -X POST http://localhost:8888/druid/v2/sql \
  -H 'Content-Type: application/json' \
  -d '{"query":"SELECT COUNT(*) AS c FROM tx_stream"}' | jq '.[0].c')

log "Baseline count = $baseline"
start_ts=$(date +%s)

# -----------------------------
# Step 2 — Generate bulk 10k JSON
# -----------------------------
log "Step 2: Generating $ROWS rows into $BULK ..."

rm -f $BULK
for i in $(seq 1 $ROWS); do
  echo "{\"id\":\"$i\",\"user_id\":\"u$i\",\"product_id\":\"p$i\",\"category\":\"bench10k\",\"amount\":10,\"event_time\":\"$(date -Iseconds)\"}" >> $BULK
done

size=$(wc -l < $BULK)
log "Generated $size lines"

# -----------------------------
# Step 3 — Check Kafka offsets BEFORE
# -----------------------------
log "Step 3: Checking Kafka offset before producing..."
before_offset=$(docker exec -it kafka \
  kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list kafka:9092 --topic $TOPIC | awk -F ':' '{print $3}' | tr -d '\r')

log "Kafka offset before = $before_offset"

# -----------------------------
# Step 4 — Produce 10k messages
# -----------------------------
log "Step 4: Producing $ROWS messages to Kafka..."
produce_start=$(date +%s)

docker exec -i kafka kafka-console-producer \
  --broker-list kafka:9092 --topic "$TOPIC" < $BULK

produce_end=$(date +%s)
produce_latency=$((produce_end - produce_start))
log "Kafka produce complete in ${produce_latency}s"

# -----------------------------
# Step 5 — Check Kafka offsets AFTER
# -----------------------------
after_offset=$(docker exec -it kafka \
  kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list kafka:9092 --topic $TOPIC | awk -F ':' '{print $3}' | tr -d '\r')

log "Kafka offset after = $after_offset"

delta=$((after_offset - before_offset))
log "Kafka delta = $delta messages"

# -----------------------------
# Step 6 — Poll Druid ingestion (Latency)
# -----------------------------
log "Step 6: Polling Druid ingestion..."

for i in {1..60}; do
  curr=$(curl -s -X POST http://localhost:8888/druid/v2/sql \
    -H 'Content-Type: application/json' \
    -d '{"query":"SELECT COUNT(*) AS c FROM tx_stream"}' | jq '.[0].c')

  ingest_delta=$((curr - baseline))

  log "Poll #$i: curr = $curr (ingested = $ingest_delta)"
  
  if [ $ingest_delta -ge $ROWS ]; then
    log "🎉 Ingestion complete!"
    break
  fi

  sleep 1
done

end_ts=$(date +%s)
total_latency=$((end_ts - start_ts))

echo "------------------------------------------------------------"
echo "🏁 BENCHMARK RESULT SUMMARY"
echo "------------------------------------------------------------"
echo "Baseline rows        : $baseline"
echo "Produced rows        : $ROWS"
echo "Kafka delta rows     : $delta"
echo "Total ingestion rows : $ingest_delta"
echo "Kafka produce time   : ${produce_latency}s"
echo "Total latency        : ${total_latency}s"
echo "------------------------------------------------------------"

