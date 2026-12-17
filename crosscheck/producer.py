"""Path B, step 1: replay historical M5 daily observations into Kafka.

Python does the equivalent of BigQuery's UNPIVOT + calendar JOIN, then sends one
JSON message per (item, store, day). The message key is item|store, so every day of
one series lands in the same partition, in order.
"""
import argparse
import csv
import json
import time

from confluent_kafka import Producer

from crosscheck import config


def load_calendar(path):
    with open(path, newline="") as f:
        return {row["d"]: row["date"] for row in csv.DictReader(f)}


def iter_events(sales_csv=config.SALES_CSV, calendar_csv=config.CALENDAR_CSV,
                first=config.FIRST_DAY, last=config.LAST_DAY):
    cal = load_calendar(calendar_csv)
    with open(sales_csv, newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        idx = {name: i for i, name in enumerate(header)}
        i_item, i_store = idx["item_id"], idx["store_id"]
        days = [(cal[f"d_{d}"], idx[f"d_{d}"]) for d in range(first, last + 1)]
        for row in reader:
            item, store = row[i_item], row[i_store]
            for sales_date, col in days:
                yield {"item_id": item, "store_id": store, "sales_date": sales_date,
                       "units_sold": int(row[col])}


def publish(events, topic=config.TOPIC, rate: float = 0.0, extra_raw: list | None = None) -> dict:
    """Send events. rate=0 means as fast as the broker accepts; rate=1000 throttles to ~1,000 msg/s."""
    p = Producer({"bootstrap.servers": config.BOOTSTRAP, "acks": "all",
                  "enable.idempotence": True, "linger.ms": 20, "compression.type": "lz4"})
    stats = {"sent": 0, "delivered": 0, "failed": 0}

    def on_delivery(err, msg):
        stats["failed" if err else "delivered"] += 1

    def send(key: bytes, value: bytes):
        while True:
            try:
                p.produce(topic, key=key, value=value, on_delivery=on_delivery)
                break
            except BufferError:          # local queue full: let it drain
                p.poll(0.2)
        stats["sent"] += 1
        p.poll(0)

    t0 = time.time()
    for ev in events:
        send(f"{ev['item_id']}|{ev['store_id']}".encode(), json.dumps(ev, separators=(",", ":")).encode())
        if rate and stats["sent"] % 100 == 0:
            ahead = stats["sent"] / rate - (time.time() - t0)
            if ahead > 0:
                time.sleep(ahead)
    for raw in extra_raw or []:          # deliberately malformed messages, for quarantine tests
        send(b"bad", raw if isinstance(raw, bytes) else raw.encode())
    p.flush(120)
    stats["seconds"] = round(time.time() - t0, 2)
    if stats["failed"] or stats["delivered"] != stats["sent"]:
        raise RuntimeError(f"producer delivery failures: {stats}")
    return stats


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", default=config.TOPIC)
    ap.add_argument("--rate", type=float, default=0.0)
    a = ap.parse_args(argv)
    print(json.dumps(publish(iter_events(), a.topic, a.rate)))


if __name__ == "__main__":
    main()
