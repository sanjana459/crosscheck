"""Local single-broker Kafka (KRaft mode, no ZooKeeper) plus topic and lag helpers.

Docker Compose works too, but this runs the official Apache Kafka binary directly so the
project has no Docker dependency. Same broker, same port, same CLI tools.
"""
import argparse
import os
import socket
import subprocess
import time
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from crosscheck import config

KAFKA_HOME = Path(os.environ.get("KAFKA_HOME", config.ROOT / ".tools" / "kafka"))
JAVA_HOME = os.environ.get("JAVA_HOME", str(config.ROOT / ".tools" / "jdk" / "Contents" / "Home"))
STATE = config.ROOT / ".tools" / "kafka-state"


def _env():
    return {**os.environ, "JAVA_HOME": JAVA_HOME, "KAFKA_HEAP_OPTS": "-Xmx1G -Xms512M",
            "LOG_DIR": str(STATE / "logs")}


def port_open(host="127.0.0.1", port=9092) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex((host, port)) == 0


def start_broker(timeout=90):
    if port_open():
        return "already running"
    STATE.mkdir(parents=True, exist_ok=True)
    props = STATE / "server.properties"
    props.write_text(
        "process.roles=broker,controller\nnode.id=1\n"
        "controller.quorum.voters=1@127.0.0.1:9093\n"
        "listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093\n"
        "advertised.listeners=PLAINTEXT://127.0.0.1:9092\n"
        "controller.listener.names=CONTROLLER\ninter.broker.listener.name=PLAINTEXT\n"
        "listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT\n"
        f"log.dirs={STATE / 'data'}\n"
        "num.partitions=1\noffsets.topic.replication.factor=1\n"
        "transaction.state.log.replication.factor=1\ntransaction.state.log.min.isr=1\n"
        "group.initial.rebalance.delay.ms=0\nlog.retention.hours=168\n"
    )
    if not (STATE / "data" / "meta.properties").exists():
        cid = subprocess.check_output([KAFKA_HOME / "bin/kafka-storage.sh", "random-uuid"], env=_env(), text=True).strip()
        subprocess.check_call([KAFKA_HOME / "bin/kafka-storage.sh", "format", "-t", cid, "-c", props],
                              env=_env(), stdout=subprocess.DEVNULL)
    (STATE / "logs").mkdir(exist_ok=True)
    subprocess.Popen([KAFKA_HOME / "bin/kafka-server-start.sh", "-daemon", props], env=_env())
    t0 = time.time()
    while time.time() - t0 < timeout:
        if port_open():
            # wait until the broker answers metadata requests, not just accepts TCP
            try:
                AdminClient({"bootstrap.servers": config.BOOTSTRAP}).list_topics(timeout=5)
                return "started"
            except Exception:
                pass
        time.sleep(1)
    raise RuntimeError("Kafka broker did not start; see " + str(STATE / "logs"))


def stop_broker():
    subprocess.call([KAFKA_HOME / "bin/kafka-server-stop.sh"], env=_env())
    for _ in range(60):
        if not port_open():
            return
        time.sleep(1)


def recreate_topic(topic: str, partitions: int = 3):
    """Fresh topic per run, so a rerun never mixes in an older replay."""
    admin = AdminClient({"bootstrap.servers": config.BOOTSTRAP})
    if topic in admin.list_topics(timeout=10).topics:
        for f in admin.delete_topics([topic]).values():
            f.result()
        for _ in range(60):
            if topic not in admin.list_topics(timeout=10).topics:
                break
            time.sleep(0.5)
    for _ in range(30):
        try:
            for f in admin.create_topics([NewTopic(topic, partitions, 1)]).values():
                f.result()
            break
        except Exception as e:  # topic deletion may still be finishing
            if "TOPIC_ALREADY_EXISTS" not in str(e) and "marked for deletion" not in str(e):
                raise
            time.sleep(1)
    for _ in range(30):
        md = admin.list_topics(topic, timeout=10).topics.get(topic)
        if md and len(md.partitions) == partitions and all(p.leader >= 0 for p in md.partitions.values()):
            return
        time.sleep(0.5)


def lag(topic: str, group: str, retries: int = 30) -> dict:
    for i in range(retries):
        try:
            return _lag(topic, group)
        except Exception as e:   # NOT_COORDINATOR / COORDINATOR_LOAD_IN_PROGRESS while __consumer_offsets warms up
            if i == retries - 1:
                raise
            time.sleep(1)


def _lag(topic: str, group: str) -> dict:
    """Per-partition committed offset, log-end offset and lag (what kafka-consumer-groups.sh --describe shows)."""
    c = Consumer({"bootstrap.servers": config.BOOTSTRAP, "group.id": group, "enable.auto.commit": False})
    try:
        md = c.list_topics(topic, timeout=10).topics[topic]
        tps = [TopicPartition(topic, p) for p in sorted(md.partitions)]
        committed = c.committed(tps, timeout=10)
        out = {}
        for tp in committed:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, tp.partition), timeout=10)
            pos = tp.offset if tp.offset >= 0 else lo
            out[tp.partition] = {"committed": pos, "end": hi, "lag": hi - pos}
        return out
    finally:
        c.close()


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["start", "stop", "topic", "lag"])
    ap.add_argument("--topic", default=config.TOPIC)
    ap.add_argument("--partitions", type=int, default=3)
    ap.add_argument("--group", default="crosscheck")
    a = ap.parse_args(argv)
    if a.cmd == "start":
        print(start_broker())
    elif a.cmd == "stop":
        stop_broker()
    elif a.cmd == "topic":
        recreate_topic(a.topic, a.partitions)
    else:
        print(lag(a.topic, a.group))


if __name__ == "__main__":
    main()
