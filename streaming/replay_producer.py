import argparse
import csv
import json
import os
import time
from confluent_kafka import Producer

def delivery_report(err, msg):
    if err is not None:
        print(f"[DELIVERY FAILED] key={msg.key()} error={err}")
    else:
        print(f"[DELIVERED] topic={msg.topic()} partition={msg.partition()} offset={msg.offset()} key={msg.key().decode('utf-8')}")

def load_live_events(csv_dir, cutoff_date, offset, limit):
    orders_map = {}
    with open(os.path.join(csv_dir, "olist_orders_dataset.csv"), "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            ts = row.get("order_purchase_timestamp", "")
            if ts and ts[:10] > cutoff_date:
                orders_map[row["order_id"]] = {
                    "customer_id": row["customer_id"],
                    "order_ts": ts,
                    "order_status": row["order_status"],
                }

    events = []
    with open(os.path.join(csv_dir, "olist_order_items_dataset.csv"), "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            oid = row["order_id"]
            if oid in orders_map:
                o = orders_map[oid]
                events.append({
                    "order_id": oid,
                    "customer_id": o["customer_id"],
                    "product_id": row["product_id"],
                    "order_ts": o["order_ts"],
                    "order_status": o["order_status"],
                    "line_amount": float(row["price"]) if row.get("price") else 0.0,
                })

    events.sort(key=lambda x: x["order_ts"])
    return events[offset : offset + limit]

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092")
    parser.add_argument("--topic", default="ecom.orders")
    parser.add_argument("--csv-dir", default="/opt/ecom-platform/local_data/olist_csv")
    parser.add_argument("--cutoff-date", default="2018-08-01")
    parser.add_argument("--rate", type=float, default=2.0, help="Messages per second")
    parser.add_argument("--offset", type=int, default=0, help="Start index in live events")
    parser.add_argument("--limit", type=int, default=30, help="Number of messages to send")
    args = parser.parse_args()

    events = load_live_events(args.csv_dir, args.cutoff_date, args.offset, args.limit)
    print(f"Loaded {len(events)} live order events (offset={args.offset}) after {args.cutoff_date}.")

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "acks": "all",
        "enable.idempotence": True,
    })

    delay = 1.0 / max(args.rate, 0.1)
    for idx, ev in enumerate(events, start=1):
        producer.produce(
            topic=args.topic,
            key=str(ev["customer_id"]).encode("utf-8"),
            value=json.dumps(ev).encode("utf-8"),
            callback=delivery_report,
        )
        producer.poll(0)
        if idx % 10 == 0:
            print(f"Sent {idx}/{len(events)} messages...")
        time.sleep(delay)

    remaining = producer.flush(timeout=15)
    print(f"Producer finished cleanly. Unflushed messages: {remaining}")

if __name__ == "__main__":
    main()
