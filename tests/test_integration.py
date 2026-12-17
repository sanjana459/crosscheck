"""End-to-end on a small M5-shaped dataset: real Kafka broker, real Spark."""
import json

import pytest

from crosscheck import config, kafka_admin, pipeline, producer
from crosscheck.reconcile import load

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def broker():
    kafka_admin.start_broker()
    yield
    # leave the broker running for the next suite; `python -m crosscheck.kafka_admin stop` stops it


def test_kafka_crash_replay_dedup_and_reconcile(small_raw, broker):
    run = "it_crash"
    a = pipeline.stage_path_a(run)
    # tiny batches + crash after the 3rd upload, before its offset commit
    ing = pipeline.stage_path_b(run, partitions=3, crash_after_batches=3, batch_size=500, timeout=300)
    assert ing["consumer_crash"]["exit_code"] == 17
    assert all(p["lag"] == 0 for p in ing["final_lag"].values())

    prep = pipeline.stage_prepare_b(run)
    expected = a["fact_rows"]
    assert prep["unique_keys"] == expected and prep["count_ok"]
    assert prep["exact_duplicate_rows_removed"] > 0          # the replayed batch landed twice
    assert prep["conflicting_keys"] == []                     # replays are identical, never conflicting
    assert prep["zero_sales_rows"] > 0

    clean = pipeline.stage_clean_reconcile(run)
    assert clean["roots_equal"] and clean["discrepancies"] == 0 and clean["detailed_keys"] == 0


def test_bad_messages_quarantined_not_lost(small_raw, broker):
    run = "it_quarantine"
    topic = f"{config.TOPIC}-{run}"
    kafka_admin.recreate_topic(topic, 1)
    good = list(producer.iter_events())[:250]
    bad = [b"{oops", json.dumps({"item_id": "X", "store_id": "CA_1", "sales_date": "2016-02-14",
                                 "units_sold": -5}), json.dumps({"item_id": "X"})]
    producer.publish(iter(good), topic, extra_raw=bad)
    from crosscheck import consumer
    stats = consumer.run(run, topic, f"g-{run}", batch_size=100, max_idle_s=4)
    assert stats["written"] == 250 and stats["quarantined"] == 3 and stats["consumed"] == 253
    lines = [json.loads(l) for f in (config.path_b_raw(run) / "_quarantine").glob("*.jsonl") for l in f.open()]
    assert sorted(l["reason"] for l in lines) == ["bad_json", "missing_store_id", "negative_units"]
    assert all(p["lag"] == 0 for p in kafka_admin.lag(topic, f"g-{run}").values())


def test_trial_matches_spark_oracle(small_raw, broker):
    run = "it_crash"   # reuses the snapshot from the first test
    t = pipeline.stage_trial(run, seed=1, n=40, oracle=True)
    assert t["vs_oracle"]["identical"], t["vs_oracle"]
    assert t["score"]["detected_end_to_end"] == 40 and t["score"]["false_positive_rows"] == 0
    assert t["oracle"]["keys_compared"] == t["crosscheck"]["full_diff_keys"]
