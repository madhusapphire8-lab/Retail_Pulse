# Databricks notebook source
dbutils.widgets.text("batches", "12", "Number of files to write")
dbutils.widgets.text("events_per_batch", "25", "Orders per file")
dbutils.widgets.text("sleep_seconds", "10", "Seconds between files")

BATCHES = int(dbutils.widgets.get("batches"))
EVENTS_PER_BATCH = int(dbutils.widgets.get("events_per_batch"))
SLEEP_SECONDS = int(dbutils.widgets.get("sleep_seconds"))

CATALOG, SCHEMA = "workspace", "retail_pulse"
TARGET = f"/Volumes/{CATALOG}/{SCHEMA}/landing/orders"


import json, random, time, uuid
from datetime import datetime, timezone

products = [(r.product_id, r.base_price)
            for r in spark.table(f"{CATALOG}.{SCHEMA}.dim_products").collect()]

CITIES = ["Gurgaon", "Delhi", "Mumbai", "Bengaluru", "Hyderabad", "Pune", "Chennai", "Kolkata"]
PAYMENTS = ["UPI", "Credit Card", "Debit Card", "Cash on Delivery", "Net Banking"]
STATUSES = ["PLACED", "PAID", "SHIPPED", "CANCELLED"]
STATUS_WEIGHTS = [40, 35, 20, 5]


def make_order():
    product_id, base_price = random.choice(products)
    return {
        "order_id": str(uuid.uuid4()),
        "customer_id": f"C{random.randint(1, 200):04d}",
        "product_id": product_id,
        "quantity": random.randint(1, 4),
        "unit_price": round(base_price * random.uniform(0.9, 1.1), 2),
        "payment_method": random.choice(PAYMENTS),
        "city": random.choice(CITIES),
        "order_status": random.choices(STATUSES, STATUS_WEIGHTS)[0],
        "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
    }

def make_dirty(order):
    """Break about 8 percent of orders on purpose, so validation has real work to do."""
    roll = random.random()
    if roll < 0.03:
        order["quantity"] = -1          # impossible quantity
    elif roll < 0.05:
        order["customer_id"] = None     # missing customer
    elif roll < 0.08:
        order["unit_price"] = 0.0       # zero price
    return order

previous = []
for i in range(1, BATCHES + 1):
    events = [make_dirty(make_order()) for _ in range(EVENTS_PER_BATCH)]
    # Kafka-style at-least-once delivery: re-send two events from the previous batch
    events += random.sample(previous, k=min(2, len(previous)))

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    path = f"{TARGET}/orders_{stamp}_{i:03d}.json"
    dbutils.fs.put(path, "\n".join(json.dumps(e) for e in events), True)

    previous = events
    print(f"batch {i}/{BATCHES}: wrote {len(events)} events to {path.split('/')[-1]}")
    if i < BATCHES:
        time.sleep(SLEEP_SECONDS)

display(dbutils.fs.ls(TARGET))
display(spark.read.json(TARGET).limit(10))