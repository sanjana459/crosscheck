"""Path B, step 2: read Kafka, validate, batch, write Parquet B to GCS, THEN commit offsets.

Order per batch:  poll -> validate -> batch -> write Parquet -> commit offsets.
That is at-least-once: a crash between the write and the commit replays the batch,
so Parquet B can hold exact duplicates. prepare.py removes those before reconciling.

Note: with more than one partition, commit(message=last_message) only commits the
last message's partition. We commit the highest offset+1 of EVERY partition
seen in the batch.
"""
import argparse
import datetime as dt
import io
import json
import os
import signal
import sys
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaException, TopicPartition

from crosscheck import config

SCHEMA = pa.schema([("item_id", pa.string()), ("store_id", pa.string()),
                    ("sales_date", pa.date32()), ("units_sold", pa.int64())])
REQUIRED = ("item_id", "store_id", "sales_date", "units_sold")


class Invalid(ValueError):
    pass


def window(calendar_csv=config.CALENDAR_CSV):
    import csv
    with open(calendar_csv, newline="") as f:
        cal = {r["d"]: r["date"] for r in csv.DictReader(f)}
    return (dt.date.fromisoformat(cal[f"d_{config.FIRST_DAY}"]),
            dt.date.fromisoformat(cal[f"d_{config.LAST_DAY}"]))


def validate(raw: bytes, lo: dt.date, hi: dt.date) -> dict:
    """Return a typed row or raise Invalid(reason)."""
    try:
        ev = json.loads(raw)
    except (ValueError, TypeError):
        raise Invalid("bad_json")
    if not isinstance(ev, dict):
        raise Invalid("not_an_object")
    for f in REQUIRED:
        if f not in ev:
            raise Invalid(f"missing_{f}")
        if ev[f] is None:
            raise Invalid(f"null_{f}")
    if not isinstance(ev["item_id"], str) or not isinstance(ev["store_id"], str) or not ev["item_id"] or not ev["store_id"]:
        raise Invalid("bad_id")
    try:
        d = dt.date.fromisoformat(ev["sales_date"])
    except (ValueError, TypeError):
        raise Invalid("bad_date")
    u = ev["units_sold"]
    if isinstance(u, bool) or not isinstance(u, int):
        raise Invalid("units_not_integer")
    if u < 0:
        raise Invalid("negative_units")
    if not (lo <= d <= hi):
        raise Invalid("outside_window")
    return {"item_id": ev["item_id"], "store_id": ev["store_id"], "sales_date": d, "units_sold": u}


def write_object(dest_dir, rows: list):
    """Publish one batch as a new Parquet object: all-or-nothing, never overwrite.
    dest_dir is a GCS prefix like "path_b/run_001" in cloud mode, else a local folder."""
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), buf)
    if isinstance(dest_dir, str):
        from crosscheck import gcp
        return gcp.upload_bytes_once(dest_dir, f"part-{uuid.uuid4().hex}.parquet", buf.getvalue())
    dest_dir.mkdir(parents=True, exist_ok=True)
    final = dest_dir / f"part-{uuid.uuid4().hex}.parquet"
    tmp = dest_dir / f".tmp-{final.name}"
    tmp.write_bytes(buf.getvalue())
    if final.exists():
        raise FileExistsError(final)
    os.replace(tmp, final)          # atomic publish, the local version of a GCS object finalize
    return final


def run(run_id: str, topic=config.TOPIC, group=None, batch_size=10_000, idle_flush_s=1.0,
        crash_after_batches: int | None = None, max_idle_s: float | None = None) -> dict:
    group = group or f"crosscheck-{run_id}"
    out = f"path_b/{run_id}" if config.CLOUD else config.path_b_raw(run_id)
    qdir = f"{out}/_quarantine" if config.CLOUD else out / "_quarantine"
    lo, hi = window()
    stats = {"consumed": 0, "written": 0, "quarantined": 0, "batches": 0, "commits": 0}
    batch, offsets, bad = [], {}, []
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.__setitem__("flag", True))

    def on_revoke(c, parts):
        # Partitions are leaving us: drop the uncommitted batch. Its messages are
        # re-delivered to whoever gets the partitions (at-least-once, nothing lost).
        batch.clear(); offsets.clear()

    c = Consumer({"bootstrap.servers": config.BOOTSTRAP, "group.id": group,
                  "auto.offset.reset": "earliest", "enable.auto.commit": False,
                  "enable.partition.eof": False})
    c.subscribe([topic], on_revoke=on_revoke)

    def flush():
        if bad:
            body = "".join(json.dumps(b) + "\n" for b in bad)
            name = f"quarantine-{uuid.uuid4().hex}.jsonl"
            if config.CLOUD:
                from crosscheck import gcp
                gcp.upload_bytes_once(qdir, name, body.encode())
            else:
                qdir.mkdir(parents=True, exist_ok=True)
                (qdir / name).write_text(body)
        if batch:
            write_object(out, batch)
            stats["written"] += len(batch); stats["batches"] += 1
        if crash_after_batches is not None and stats["batches"] >= crash_after_batches:
            # Simulated crash: data is in the lake, offsets are NOT committed.
            print(json.dumps({"crashed_after_upload": stats}), flush=True)
            os._exit(17)
        if offsets:
            c.commit(offsets=[TopicPartition(topic, p, o + 1) for p, o in offsets.items()], asynchronous=False)
            stats["commits"] += 1
        batch.clear(); offsets.clear(); bad.clear()

    idle = 0.0
    try:
        while not stop["flag"]:
            msg = c.poll(0.5)
            if msg is None:
                idle += 0.5
                if idle >= idle_flush_s and (batch or bad):
                    flush()
                if max_idle_s and idle >= max_idle_s:
                    break
                continue
            if msg.error():
                raise KafkaException(msg.error())
            idle = 0.0
            stats["consumed"] += 1
            try:
                batch.append(validate(msg.value(), lo, hi))
            except Invalid as e:
                stats["quarantined"] += 1
                bad.append({"reason": str(e), "partition": msg.partition(), "offset": msg.offset(),
                            "value": msg.value().decode("utf-8", "replace")})
            offsets[msg.partition()] = msg.offset()
            if len(batch) + len(bad) >= batch_size:
                flush()
        flush()
    finally:
        c.close()
    return stats


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    ap.add_argument("--topic", default=config.TOPIC)
    ap.add_argument("--group")
    ap.add_argument("--batch-size", type=int, default=10_000)
    ap.add_argument("--crash-after-batches", type=int)
    ap.add_argument("--max-idle", type=float)
    a = ap.parse_args(argv)
    s = run(a.run, a.topic, a.group, a.batch_size, crash_after_batches=a.crash_after_batches, max_idle_s=a.max_idle)
    print(json.dumps(s), flush=True)


if __name__ == "__main__":
    sys.exit(main())
