"""
producer.py - Kafka Producer for the e-commerce order pipeline.

What it does:
  1. Creates a small set of sample e-commerce orders (some are intentionally
     BAD so the Airflow DAG has something to clean).
  2. Sends every order, as JSON, to the Kafka topic called "orders".

Run it (after Kafka is running and the topic exists):
    python kafka/producer.py
"""

import json
import random
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

# ---------------------------------------------------------------------------
# Settings (change here if your Kafka runs somewhere else)
# ---------------------------------------------------------------------------
BOOTSTRAP_SERVERS = "localhost:9092"  # where the Kafka broker is listening
TOPIC_NAME = "orders"                 # the topic we send events to
NUMBER_OF_ORDERS = 20                 # how many orders to generate

# Fixed seed => you get the same sample data every run (easy to compare results)
random.seed(42)

# Small product catalogue: name -> price
PRODUCTS = {
    "Laptop": 55000.00,
    "Smartphone": 20000.00,
    "Headphones": 1500.00,
    "Keyboard": 800.00,
    "Mouse": 500.00,
    "Monitor": 12000.00,
    "Backpack": 1200.00,
}
CUSTOMERS = ["C001", "C002", "C003", "C004", "C005", "C006"]
PAYMENT_METHODS = ["UPI", "Credit Card", "Debit Card", "Cash on Delivery"]


def create_order(order_number, base_time):
    """Build ONE valid order as a Python dictionary."""
    product = random.choice(list(PRODUCTS))
    order_time = base_time + timedelta(minutes=order_number)
    return {
        "order_id": f"ORD{order_number:04d}",
        "customer_id": random.choice(CUSTOMERS),
        "product": product,
        "quantity": random.randint(1, 3),
        "price": PRODUCTS[product],
        "payment_method": random.choice(PAYMENT_METHODS),
        "order_time": order_time.isoformat(),
    }


def make_some_orders_bad(orders):
    """
    Break a few orders on purpose, so the Airflow cleaning step has work to do.
    (Positions are fixed, so the result is the same every run.)
    """
    orders[3]["quantity"] = -2            # invalid: negative quantity
    orders[7]["customer_id"] = ""         # invalid: missing customer
    orders[11]["price"] = 0               # invalid: price must be > 0
    orders[15]["product"] = None          # invalid: missing product
    orders[18]["order_id"] = orders[2]["order_id"]   # invalid: duplicate order_id
    return orders


def main():
    # 1) Create the sample data
    base_time = datetime.now(timezone.utc).replace(microsecond=0)
    orders = [create_order(n, base_time) for n in range(1, NUMBER_OF_ORDERS + 1)]
    orders = make_some_orders_bad(orders)

    # 2) Connect to Kafka. value_serializer turns a dict into JSON bytes.
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )

    # 3) Send every order to the "orders" topic
    for order in orders:
        producer.send(TOPIC_NAME, value=order)
        print(f"Sent: {order['order_id']} | {order['customer_id'] or '(no customer)'} | "
              f"{order['product']} | qty={order['quantity']} | price={order['price']}")
        time.sleep(0.2)  # small pause so it looks like a "live" stream

    # 4) flush() waits until all messages are really delivered
    producer.flush()
    producer.close()
    print(f"\nDone. {len(orders)} orders sent to topic '{TOPIC_NAME}'.")


if __name__ == "__main__":
    main()
