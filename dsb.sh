bash -c '
SUPERVISOR="tx_stream"
TOPIC="tx_stream"
GROUP="tx_stream_group"
COUNT=1000
SPEC_FILE="druid_kafka_stream_spec.json"

echo "------------------------------------------------------------"
echo "1️⃣ Suspend & Terminate current supervisor"
echo "------------------------------------------------------------"
curl -s -X POST -H "Content-Type: application/json" \
  -d "{\"action\":\"suspend\"}" \
  http://localhost:8888/druid/indexer/v1/supervisor/$SUPERVISOR

curl -s -X POST -H "Content-Type: application/json" \
  -d "{\"action\":\"terminate\"}" \
  http://localhost:8888/druid/indexer/v1/supervisor/$SUPERVISOR

echo "✔ Supervisor suspended + terminated"
sleep 2

echo "------------------------------------------------------------"
echo "2️⃣ Submit new Kafka streaming spec"
echo "------------------------------------------------------------"
curl -s -X POST -H "Content-Type: application/json" \
  -d @"$SPEC_FILE" \
  http://localhost:8888/druid/indexer/v1/supervisor > /dev/null

echo "✔ Spec submitted"
sleep 3

echo "------------------------------------------------------------"
echo "3️⃣ Reset Kafka consumer offsets for group: $GROUP"
echo "------------------------------------------------------------"
docker exec -i kafka kafka-consumer-groups \
  --bootstrap-server kafka:9092 \
  --group $GROUP \
  --reset-offsets --to-earliest --execute --topic $TOPIC >/dev/null 2>&1

echo "✔ Offset reset completed"

echo "------------------------------------------------------------"
echo "4️⃣ Publish 1K test messages"
echo "------------------------------------------------------------"
MSG=""
TS=$(date -Iseconds)

for i in $(seq 1 $COUNT); do
  MSG+="{\"id\":$i,\"amount\":10,\"event_time\":\"$TS\"}"$"\n"
done

echo "⏳ Sending to Kafka ..."
docker exec -i kafka sh -c "/usr/bin/kafka-console-producer \
  --bootstrap-server kafka:9092 --topic $TOPIC" <<EOF
$MSG
EOF

echo "✔ Published $COUNT messages"

echo "------------------------------------------------------------"
echo "5️⃣ Capturing baseline"
echo "------------------------------------------------------------"

QUERY="{\"query\":\"SELECT COUNT(*) AS c FROM $SUPERVISOR\"}"

BASE=$(docker run --rm --network=olap-benchmark_default \
  curlimages/curl -s -X POST -H \"Content-Type: application/json\" \
  -d \"$QUERY\" http://druid_router:8888/druid/v2/sql/ | jq '.[0].c')

echo "Baseline rows: $BASE"

START=$(date +%s)

echo "------------------------------------------------------------"
echo "6️⃣ Polling ingestion ..."
echo "------------------------------------------------------------"

RES=$BASE
for i in {1..10}; do
  sleep 3
  RES=$(docker run --rm --network=olap-benchmark_default \
    curlimages/curl -s -X POST -H \"Content-Type: application/json\" \
    -d \"$QUERY\" http://druid_router:8888/druid/v2/sql/ | jq '.[0].c')
  DELTA=$((RES - BASE))
  echo "Attempt $i: total = $RES (delta = $DELTA)"
done

END=$(date +%s)
LAT=$((END - START))
[ $LAT -le 0 ] && LAT=1

DELTA=$((RES - BASE))
SUCCESS=$(echo "scale=2; 100 * $DELTA / $COUNT" | bc)
TPS=$(echo "scale=2; $DELTA / $LAT" | bc)

echo "------------------------------------------------------------"
echo "📊 FINAL RESULT — 1K Benchmark"
echo "------------------------------------------------------------"
echo "📌 Published        : $COUNT"
echo "📌 Ingested         : $DELTA"
echo "⚡ Success rate      : $SUCCESS%"
echo "⏳ Latency           : $LAT sec"
echo "🚀 Throughput        : $TPS rows/sec"
echo "⏱ Start             : $(date -d @$START)"
echo "⏱ End               : $(date -d @$END)"
echo "------------------------------------------------------------"
'

