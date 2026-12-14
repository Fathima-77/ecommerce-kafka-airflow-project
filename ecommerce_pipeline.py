"""
ecommerce_pipeline.py - Airflow 3.x DAG for the e-commerce order pipeline.

The Kafka consumer has already saved raw orders to data/orders.jsonl.
This DAG processes that file in 3 simple steps:

    read_orders  ->  validate_and_clean  ->  generate_summary

  1. read_orders         : check the raw file exists and count the orders.
  2. validate_and_clean  : remove invalid + duplicate orders, tidy the rest,
                           write data/cleaned_orders.jsonl (and rejected_orders.jsonl).
  3. generate_summary    : calculate sales numbers, write data/sales_summary.json.

Tasks pass data to each other through FILES (not XCom), to keep things simple.
The DAG has no schedule: you trigger it manually after the consumer has finished.
"""

import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

# ---------------------------------------------------------------------------
# File paths
# This file lives in <project>/dags/, so the project root is one level up.
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

RAW_FILE = DATA_DIR / "orders.jsonl"               # written by the Kafka consumer
CLEANED_FILE = DATA_DIR / "cleaned_orders.jsonl"   # valid + cleaned orders
REJECTED_FILE = DATA_DIR / "rejected_orders.jsonl" # invalid orders (kept for review)
SUMMARY_FILE = DATA_DIR / "sales_summary.json"     # final sales summary

REQUIRED_FIELDS = [
    "order_id", "customer_id", "product", "quantity",
    "price", "payment_method", "order_time",
]


# ---------------------------------------------------------------------------
# Helper functions (plain Python, easy to read and test)
# ---------------------------------------------------------------------------
def read_jsonl(path):
    """Read a .jsonl file and return a list of dicts. Bad JSON lines become None."""
    records = []
    with open(path, "r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()
            if not line:
                continue  # skip blank lines
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                records.append(None)  # unreadable line -> will be rejected
    return records


def write_jsonl(path, records):
    """Write a list of dicts to a .jsonl file (one JSON object per line)."""
    with open(path, "w", encoding="utf-8") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")


def get_error(order, seen_ids):
    """Return a short reason string if the order is invalid, otherwise None."""
    if not isinstance(order, dict):
        return "not a valid JSON object"

    # 1) every required field must exist and not be empty
    for field in REQUIRED_FIELDS:
        value = order.get(field)
        if value is None or (isinstance(value, str) and value.strip() == ""):
            return f"missing {field}"

    # 2) quantity must be a whole number greater than 0
    quantity = order["quantity"]
    if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
        return "quantity must be a whole number greater than 0"

    # 3) price must be a number greater than 0
    price = order["price"]
    if isinstance(price, bool) or not isinstance(price, (int, float)) or price <= 0:
        return "price must be a number greater than 0"

    # 4) order_id must be unique (the first one we see wins)
    if order["order_id"] in seen_ids:
        return "duplicate order_id"

    return None  # no problems found


def clean_order(order):
    """Tidy a valid order: trim spaces, fix capitalisation, add total_amount."""
    return {
        "order_id": order["order_id"].strip().upper(),
        "customer_id": order["customer_id"].strip().upper(),
        "product": order["product"].strip().title(),
        "quantity": order["quantity"],
        "price": round(float(order["price"]), 2),
        "total_amount": round(order["quantity"] * float(order["price"]), 2),
        "payment_method": order["payment_method"].strip(),
        "order_time": order["order_time"],
    }


# ---------------------------------------------------------------------------
# Task functions
# ---------------------------------------------------------------------------
def read_orders():
    """Task 1: make sure the raw file exists and is not empty."""
    if not RAW_FILE.exists():
        raise FileNotFoundError(
            f"{RAW_FILE} not found. Run kafka/consumer.py first."
        )
    orders = read_jsonl(RAW_FILE)
    if len(orders) == 0:
        raise ValueError(f"{RAW_FILE} is empty. Run the producer and consumer first.")
    print(f"Read {len(orders)} raw orders from {RAW_FILE}")


def validate_and_clean():
    """Task 2: remove invalid/duplicate orders, clean the rest, save both lists."""
    raw_orders = read_jsonl(RAW_FILE)

    cleaned_orders = []
    rejected_orders = []
    seen_ids = set()

    for order in raw_orders:
        error = get_error(order, seen_ids)
        if error:
            rejected_orders.append({"reason": error, "order": order})
            print(f"REJECTED ({error}): {order}")
        else:
            seen_ids.add(order["order_id"])
            cleaned_orders.append(clean_order(order))

    write_jsonl(CLEANED_FILE, cleaned_orders)
    write_jsonl(REJECTED_FILE, rejected_orders)
    print(f"Raw: {len(raw_orders)} | Valid: {len(cleaned_orders)} | "
          f"Rejected: {len(rejected_orders)}")


def generate_summary():
    """Task 3: calculate sales numbers from the cleaned orders."""
    cleaned_orders = read_jsonl(CLEANED_FILE)
    raw_count = len(read_jsonl(RAW_FILE))

    total_revenue = 0.0
    total_items = 0
    revenue_by_product = defaultdict(float)
    orders_by_payment = defaultdict(int)

    for order in cleaned_orders:
        total_revenue += order["total_amount"]
        total_items += order["quantity"]
        revenue_by_product[order["product"]] += order["total_amount"]
        orders_by_payment[order["payment_method"]] += 1

    valid_count = len(cleaned_orders)
    summary = {
        "generated_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        "total_orders_received": raw_count,
        "valid_orders": valid_count,
        "invalid_orders_removed": raw_count - valid_count,
        "total_items_sold": total_items,
        "total_revenue": round(total_revenue, 2),
        "average_order_value": round(total_revenue / valid_count, 2) if valid_count else 0,
        # sorted so the best-selling product is listed first
        "revenue_by_product": {
            product: round(amount, 2)
            for product, amount in sorted(revenue_by_product.items(),
                                          key=lambda item: item[1], reverse=True)
        },
        "orders_by_payment_method": dict(sorted(orders_by_payment.items())),
    }

    with open(SUMMARY_FILE, "w", encoding="utf-8") as file:
        json.dump(summary, file, indent=2)
    print(f"Sales summary saved to {SUMMARY_FILE}")
    print(json.dumps(summary, indent=2))


# ---------------------------------------------------------------------------
# The DAG itself
# ---------------------------------------------------------------------------
with DAG(
    dag_id="ecommerce_pipeline",
    description="Validate, clean and summarise e-commerce orders received from Kafka",
    start_date=datetime(2025, 1, 1),
    schedule=None,      # no automatic schedule: trigger it manually
    catchup=False,
    tags=["ecommerce", "kafka", "beginner"],
) as dag:

    task_read_orders = PythonOperator(
        task_id="read_orders",
        python_callable=read_orders,
    )

    task_validate_and_clean = PythonOperator(
        task_id="validate_and_clean",
        python_callable=validate_and_clean,
    )

    task_generate_summary = PythonOperator(
        task_id="generate_summary",
        python_callable=generate_summary,
    )

    # Task order: read_orders runs first, then validate_and_clean, then generate_summary
    task_read_orders >> task_validate_and_clean >> task_generate_summary
