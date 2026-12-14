"""
consumer.py - Kafka Consumer for the e-commerce order pipeline.

What it does:
  1. Reads order events from the Kafka topic "orders".
  2. Writes each event as one line into data/orders.jsonl
     (JSONL = "JSON Lines": one JSON object per line).

The consumer stops by itself after 10 seconds with no new messages,
so you do not have to press Ctrl+C.

Run it:
    python kafka/consumer.py
"""

import json
from pathlib import Path

from kafka import KafkaConsumer

# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "orders"

# Project root = the folder that contains "kafka/", "dags/", "data/"
# __file__ is kafka/consumer.py, so .parent.parent is the project root.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_FILE = PROJECT_ROOT / "data" / "orders.jsonl"


def main():
    # Make sure the data/ folder exists
    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        # No consumer group + no offset saving => every run reads the WHOLE topic
        # from the beginning. This makes the script safe to re-run (beginner friendly).
        group_id=None,
        enable_auto_commit=False,
        auto_offset_reset="earliest",   # start from the first message in the topic
        # Turn JSON bytes back into a Python dict
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        # Stop iterating if no message arrives for 10 seconds
        consumer_timeout_ms=10000,
    )

    print(f"Listening to topic '{TOPIC_NAME}' ... (stops after 10s of silence)")

    count = 0
    # "w" = start with a fresh file each run, so re-running does not create duplicates
    with open(OUTPUT_FILE, "w", encoding="utf-8") as file:
        for message in consumer:
            order = message.value
            file.write(json.dumps(order) + "\n")
            file.flush()  # write to disk immediately
            count += 1
            print(f"Received: {order.get('order_id')} "
                  f"(partition={message.partition}, offset={message.offset})")

    consumer.close()
    print(f"\nDone. {count} orders saved to {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
