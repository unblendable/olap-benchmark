#!/bin/bash

EXPORTER="clickhouse_exporter"
PORT="9116"

echo "Checking ClickHouse metrics..."
docker exec -it $EXPORTER wget -qO- http://localhost:$PORT/metrics | head -20

