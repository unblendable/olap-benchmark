#!/bin/bash

ROWS=${1:-100000}
TOPIC="tx_stream"
BROKER="kafka:9092"
CH_USER="admin"
CH_PASS="admin"

echo "🔥 ClickHouse Streaming Benchmark"
echo "📌 Sending $ROWS rows"

echo "🔍 Ensuring Kafka topic exists..."
docker exec -it kafka kafka-topics --bootstrap-server $BROKER \
  --create --if-not-exists \
  --topic $TOPIC --replication-factor 1 --partitions 1 >/dev/null 2>&1

echo "✔ Topic ready"

echo "🔍 Preparing ClickHouse streaming tables..."

docker exec -i clickhouse clickhouse-client -u $CH_USER --password $CH_PASS <<EOF
DROP TABLE IF EXISTS kafka_tx_stream;

CREATE TABLE IF NOT EXISTS kafka_tx_stream (
    id UInt64,
    user_id UInt64,
    product_id UInt64,
    amount Float64,
    category String,
    note String,
    event_time DateTime
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '$BROKER',
    kafka_topic_list = '$TOPIC',
    kafka_group_name = 'clickhouse_stream_group',
    kafka_format = 'JSONEachRow';

CREATE TABLE IF NOT EXISTS tx_stream_store (
    id UInt64,
    user_id UInt64,
    product_id UInt64,
    amount Float64,
    category String,
    note String,
    event_time DateTime
)
ENGINE = MergeTree()
ORDER BY id;

CREATE MATERIALIZED VIEW IF NOT EXISTS tx_stream_mv
TO tx_stream_store
AS SELECT * FROM kafka_tx_stream;
EOF

echo "✔ ClickHouse stream pipeline ready"

echo "🚀 Sending synthetic events into Kafka..."

for i in $(seq 1 $ROWS); do
  echo "{\"id\":$i,\"user_id\":1,\"product_id\":10,\"amount\":9.99,\"category\":\"bench\",\"note\":\"auto\",\"event_time\":\"2024-01-01 00:00:00\"}"
done | docker exec -i kafka kafka-console-producer --broker-list $BROKER --topic $TOPIC >/dev/null 2>&1

echo "📌 Waiting ingestion..."
sleep 4

echo "🔍 Querying ClickHouse ingestion count..."
COUNT=$(docker exec -i clickhouse clickhouse-client -u $CH_USER --password $CH_PASS --query "SELECT count() FROM tx_stream_store")

echo "📊 ClickHouse ingested: $COUNT rows"
PERCENT=$((COUNT * 100 / ROWS))

echo "✔ Success rate: $PERCENT%"
echo "🏁 Done"
