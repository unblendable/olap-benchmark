#!/bin/bash
set -e

CLICKHOUSE="docker exec -i clickhouse clickhouse-client -u admin --password admin"
KAFKA="docker exec -i kafka"

echo "🔥 Auto Fix ClickHouse Schema (Kafka Ingestion Repair Tool)"
echo "------------------------------------------------------------"

DS="tx_stream_store"
TOPIC="tx_stream"
GROUP="clickhouse_stream_group"

echo "📌 Detecting rejected parsing errors..."
$CLICKHOUSE --query "
    SELECT message
    FROM system.kafka_queue
    WHERE message NOT LIKE '%expected 0x000000%'
    LIMIT 10
" > rejected.txt

if [[ ! -s rejected.txt ]]; then
  echo "✔ No parsing errors detected — schema looks OK"
  exit 0
fi

echo "⚠ Schema mismatch detected — extracting failing payload sample..."
cat rejected.txt
SAMPLE=$(head -n 1 rejected.txt)

echo "📌 Inferring schema..."

FIELDS=$(echo "$SAMPLE" | jq -r 'to_entries[] | "\(.key) \(.value|type)"')

ALTERS=""
echo "$FIELDS" | while read -r key type; do
  case $type in
    number)
      SQL_TYPE="Float64"
      ;;
    string)
      SQL_TYPE="String"
      ;;
    boolean)
      SQL_TYPE="UInt8"
      ;;
    *)
      SQL_TYPE="String"
      ;;
  esac

  echo "→ field: $key → type: $SQL_TYPE"
  ALTER="MODIFY COLUMN $key $SQL_TYPE"
  if [[ -z "$ALTERS" ]]; then
    ALTERS="$ALTER"
  else
    ALTERS="$ALTERS, $ALTER"
  fi
done

echo "📌 Applying schema patch to $DS ..."
$CLICKHOUSE --query "ALTER TABLE $DS $ALTERS"

echo "🔄 Resetting Kafka consumer offsets..."
$KAFKA kafka-consumer-groups \
  --bootstrap-server kafka:9092 \
  --group $GROUP \
  --topic $TOPIC \
  --reset-offsets --to-earliest --execute

echo "🔥 Waking consumer..."
$CLICKHOUSE --query \
  "SELECT count() FROM kafka_tx_stream SETTINGS stream_like_engine_allow_direct_select=1" \
  >/dev/null 2>&1

echo "⏳ Waiting for ingestion..."
sleep 5

INGESTED=$($CLICKHOUSE --query "SELECT count() FROM $DS")

echo "📊 ClickHouse ingested: $INGESTED rows"
echo "🏁 Auto schema fix complete."

