#!/bin/bash

CLICKHOUSE_CONTAINER="clickhouse"
TABLE="transactions"
FILE="transactions_clean.csv"
USER="admin"
PASSWORD="admin"

PROMETHEUS_URL="http://localhost:9090/api/v1/query"
METRIC="clickhouse_metric_InsertRows"

# get file size for throughput calculation
FILE_SIZE_BYTES=$(stat -c%s "$FILE")
FILE_SIZE_MB=$((FILE_SIZE_BYTES / 1024 / 1024))

echo "===== RESET TABLE ====="
docker exec -it $CLICKHOUSE_CONTAINER \
clickhouse-client --user=$USER --password=$PASSWORD \
--query="TRUNCATE TABLE $TABLE"

echo "===== START INGEST ====="
START_TS=$(date +"%Y-%m-%d %H:%M:%S")
START_TIME=$(date +%s)

echo "Start Time: $START_TS"

cat $FILE | docker exec -i $CLICKHOUSE_CONTAINER \
clickhouse-client --user=$USER --password=$PASSWORD \
--query="INSERT INTO $TABLE FORMAT CSVWithNames"

END_TS=$(date +"%Y-%m-%d %H:%M:%S")
END_TIME=$(date +%s)
RUNTIME=$((END_TIME - START_TIME))

echo "===== INGEST COMPLETE ====="
echo "End Time:   $END_TS"
echo "Duration:   $RUNTIME seconds"

# throughput calc
THROUGHPUT_MB_PER_SEC=$((FILE_SIZE_MB / RUNTIME))

echo "File Size:  $FILE_SIZE_MB MB"
echo "Speed:      $THROUGHPUT_MB_PER_SEC MB/sec"

echo "===== VERIFY ROW COUNT ====="
docker exec -it $CLICKHOUSE_CONTAINER \
clickhouse-client --user=$USER --password=$PASSWORD \
--query="SELECT count() FROM $TABLE"

echo "===== DONE ====="

