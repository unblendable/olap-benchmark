from kafka import KafkaProducer
import time
import csv

TOPIC = "transactions"
RATE = 10000   # rows per second
SLEEP = 1.0 / RATE  # seconds per row

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    linger_ms=1,
)

with open("transactions_clean.csv") as f:
    reader = csv.reader(f)
    next(reader)   # skip header

    for row in reader:
        producer.send(TOPIC, ",".join(row).encode("utf-8"))
        time.sleep(SLEEP)

print("Streaming completed.")

