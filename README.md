# CROSSCHECK

A reconciliation engine that checks whether two data pipelines built from the same sales data actually agree, and if they don't, finds the exact records that differ without diffing every row.

I built it around the M5 (Walmart) sales dataset. One path loads the data into a warehouse star schema with SQL. The other path replays the same data through Kafka, one message per item, store and day. Both paths land as Parquet snapshots, and CROSSCHECK compares them using hierarchical SHA-256 checksums. A PySpark full outer join serves as the reference answer, and Airflow runs everything end to end.

## Why this exists

Two datasets can have the same row count and the same totals and still disagree. If the warehouse says 6 units of milk sold on Feb 14 and the stream says 9, but some other day is off by 3 in the other direction, a `COUNT(*)` and a `SUM(units_sold)` both look perfect. You have to compare the actual records, and doing that with a full join on millions of rows is expensive when almost everything matches. So the idea here is to fingerprint groups of records, compare the fingerprints first, and only look closely at the groups that disagree.

## How it fits together

```
M5 CSVs
  |
  |-- Path A (warehouse)
  |     raw_sales --UNPIVOT--> sales_long --JOIN calendar--> fact_sales_daily --> Parquet A
  |     plus dim_product, dim_store, dim_date
  |
  |-- Path B (streaming)
        producer.py --> Kafka topic (3 partitions, key = item|store) --> consumer.py --> Parquet B
        reshape + date mapping                                     validate, batch, write, then commit

Parquet B --> prepare.py      remove replay duplicates, flag conflicting ones, check counts
A + B     --> reconcile.py    hierarchical checksums, drill down into mismatching groups
A + B     --> full_diff_spark.py   PySpark full outer join, used as the reference answer
inject.py seeds known defects into a copy of B, evaluate.py scores the results
dags/crosscheck_dag.py runs all of it in Airflow
```

### Path A: the warehouse

The raw sales file is wide: one row per item and store, with a column for every day (`d_1` to `d_1941`). I take the last 100 days, `UNPIVOT` them into one row per item, store and day, then join the calendar to turn `d_1842` into `2016-02-13`. That gives `fact_sales_daily` with 30,490 x 100 = 3,049,000 rows. Product, store and date attributes go into their own dimension tables, so the fact table stays narrow and the grain stays clear. Before exporting, it checks the row count, duplicate keys, null dates, negative quantities and orphaned keys, and refuses to export if anything is off.

### Path B: the stream

The producer reads the same CSVs, does the same reshape in Python and sends one JSON message per daily observation. The message key is `item_id|store_id`, so all days for one series land on the same partition in order.

The consumer validates every message (valid JSON, required fields, types, real calendar dates, non-negative units, inside the 100 day window). Bad messages go to a quarantine folder with a reason instead of being dropped silently. Good ones are batched 10,000 at a time, written as a Parquet file, and only after that write succeeds are the Kafka offsets committed. That makes it at-least-once: if the consumer dies between writing and committing, Kafka sends the batch again and you get duplicates, but you never lose data. It commits the highest offset for every partition in the batch, not just the partition of the last message.

### Preparing B

`prepare.py` handles what at-least-once leaves behind. Exact duplicates (same key, same units) are safe to drop. Duplicates with different quantities are kept and reported, because picking one would hide exactly the kind of problem this project is supposed to find. It also checks that the number of unique keys matches the warehouse, so a consumer that simply hasn't finished yet doesn't get mistaken for data loss.

### The reconciler

Each side gets its own tree:

```
root
  store            CA_1 ... WI_3
    department     CA_1/FOODS_1 ...
      leaf         CA_1/FOODS_1/FOODS_1_001   (100 daily rows by default)
        rows
```

Every row is hashed as `item|store|date|units` with SHA-256. A leaf's checksum is the hash of its row hashes in sorted order, so file order never matters. Each parent hashes its children's checksums and also carries a row count. Comparison starts at the root. If the roots match, you're done. If not, it walks down only the branches that differ, and at a mismatching leaf it lines up the rows by key and labels each problem as `VALUE_MISMATCH`, `MISSING_IN_B`, `EXTRA_IN_B`, or `DUPLICATE_KEY_A/B`.

It still reads and hashes every row once. What it saves is the record level comparison. The `--items-per-leaf` option packs several items into one leaf, which trades a smaller tree for more rows to check when a leaf is dirty.

### The oracle

`full_diff_spark.py` does the straightforward version: collapse each side to one row per key, full outer join on `(item_id, store_id, sales_date)`, classify. It uses the same labels as the reconciler so the two outputs can be compared directly. The pipeline runs it on Spark `local[*]`, and the same file also runs unchanged on Dataproc Serverless (see below).

### Fault injection

`inject.py` copies the clean Parquet B and breaks it on purpose, writing a ledger of exactly what it changed. There are nine kinds of defect:

| defect | what it does |
|---|---|
| value corruption | changes a quantity, like 6 to 9 |
| missing record | deletes a row |
| extra record | adds a row for an item that doesn't exist |
| exact duplicate | adds an identical copy, like a Kafka replay |
| conflicting duplicate | adds a second row for a key with a different quantity |
| store corruption | moves a row to a different store |
| date corruption | moves a row's date out of the window |
| sum preserving pair | takes units from one day and adds them to another, so totals don't change |
| null quantity | blanks out `units_sold` |

## Results

Full run on 3,049,000 rows per side, orchestrated by Airflow, on a 2017 Intel i5 MacBook with 16 GB of RAM. The data is synthetic but has the same shape as M5 (more on that below).

**Streaming under failure.** The producer sent all 3,049,000 messages in about 35 seconds. I forced the consumer to crash right after uploading its fifth batch and before committing it. On restart Kafka replayed those 10,000 messages, so raw Parquet B had 3,059,000 rows across 306 files. The prepare step removed exactly 10,000 duplicates, found no conflicts, and ended with 3,049,000 unique keys and zero lag on every partition. The clean comparison of A against B matched at the root with nothing to drill into.

**Seeded defects.** Five trials, 100 defects each, 500 total:

| | result |
|---|---|
| caught by CROSSCHECK overall | 500 of 500 |
| caught by the checksum tree itself | 450 of 500 |
| false positives | 0 |
| matched the Spark full outer join exactly | 5 of 5 trials |
| sum preserving pairs caught | 50 of 50 |

The 50 the tree didn't catch are the exact duplicates. Those get removed in the prepare step before reconciliation, which is the intended behavior, and the prepare report lists every one of them.

**How many rows needed a close look.** Same broken snapshot, different leaf sizes, against 3,049,015 keys for a full diff:

| items per leaf | rows per leaf | dirty leaves | rows compared | fewer than full diff |
|---|---|---|---|---|
| 1 | ~100 | 96 | 8,615 | 354x |
| 5 | ~500 | 95 | 52,615 | 58x |
| 10 | ~1,000 | 92 | 95,515 | 32x |
| 25 | ~2,500 | 92 | 229,115 | 13x |
| 50 | ~5,000 | 89 | 424,415 | 7x |

One honest caveat: fewer rows compared did not mean faster here. The reconciler is single threaded Python and spent 2 to 4.5 minutes per trial hashing 6.1 million rows, while the Spark full diff took 1 to 2 minutes. The win is in how much detailed comparison you avoid, and that gets bigger the more of your data already matches. Making the hashing itself fast (vectorized, or distributed in Spark) is the obvious next step.

**On Dataproc.** I also ran the oracle for all five trials on GCP with Dataproc Serverless (runtime 2.2, Spark 3.5, us-central1, a 4 core driver and two 4 core executors), reading the A and B snapshots from a GCS bucket. Each batch compared all 3,049,015 keys and its Spark work took 44 to 47 seconds, against 79 to 115 seconds on the laptop. Every batch took about two and a half minutes end to end once you count startup. For all five trials the Dataproc output was identical row for row to the local Spark run and to CROSSCHECK's own discrepancy list. All five runs together used well under a dollar of trial credit.

**Fully on GCP (run_002).** I then ran the whole pipeline a second time through Airflow with the cloud pieces switched on. Path A loaded the raw CSVs into BigQuery, built the star schema there, passed every validation (3,049,000 fact rows, no duplicate keys, nulls or orphans) and exported Parquet A to GCS as 5 shards. Before trusting it I compared that export with the DuckDB output: the same 3,049,000 rows with the same types, and 0 rows different in either direction. The Kafka consumer wrote 306 Parquet B files straight into the bucket with never-overwrite uploads. It was still crashed on purpose after batch 5, and prepare removed exactly the 10,000 replayed duplicates. All five trials then ran their oracle on Dataproc. The results came out the same as run_001: 500 of 500 faults found end to end, 450 by the tree alone, 0 false positives, and identical to the Dataproc oracle in every trial. The faults landed in slightly different places, so the dirty leaf counts were 93 to 96 and the reduction was 354x to 367x. The leaf sweep gave the same curve (354x, 58x, 32x, 13x, 7x).

The raw numbers for every trial are in `results/run_001/` and `results/run_002/`, and the standalone Dataproc runs are in `results/run_001/dataproc_oracle.json`.

## Running it

By default everything runs locally. You need Python 3.12, Java 17 and Apache Kafka 3.9. The scripts expect a JDK in `.tools/jdk` and Kafka in `.tools/kafka`, and `scripts/env.sh` puts them on your path.

```bash
uv venv -p 3.12 .venv && uv pip install -p .venv -r requirements.txt
source scripts/env.sh
python -m crosscheck.gen_m5          # or put the real M5 CSVs in data/raw/
pytest -q                            # 28 tests, including Kafka and Spark integration
python -m crosscheck.pipeline all --run run_001 --crash-after-batches 5
python -m crosscheck.kafka_admin stop
```

With Airflow (in its own venv, installed with the Airflow 2.10.5 constraints file):

```bash
export AIRFLOW_HOME=$PWD/.tools/airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__CORE__LOAD_EXAMPLES=False PYTHONPATH=$PWD
airflow dags test crosscheck -c '{"run":"run_001","crash_after_batches":5}'
```

Reports go to `data/lake/reports/<run>/`.

To run the oracle on Dataproc Serverless instead, put the snapshots and the script in a bucket and submit one batch per trial:

```bash
gcloud storage cp -r data/lake/path_a/latest gs://BUCKET/path_a/
gcloud storage cp -r data/lake/faulty_b/run_001/seed_0_prepared gs://BUCKET/faulty_b/
gcloud storage cp crosscheck/full_diff_spark.py gs://BUCKET/code/
PROJECT=my-project BUCKET=gs://BUCKET scripts/dataproc_oracle.sh 0
```

The default subnet in the region needs Private Google Access turned on, and the Compute Engine default service account needs the Dataproc Worker role. Results land in `gs://BUCKET/reports/trial_N/`.

To run the whole pipeline on GCP, log in once with `gcloud auth application-default login`, create a bucket in us-central1, and set a few variables before the same CLI or Airflow command:

```bash
export CC_GCS_BUCKET=my-bucket CC_GCP_PROJECT=my-project
export CC_DATAPROC=1                 # optional: oracle on Dataproc instead of local Spark
airflow dags test crosscheck -c '{"run":"run_002","crash_after_batches":5}'
```

With `CC_GCS_BUCKET` set, Path A runs in BigQuery (dataset `crosscheck`, override with `CC_BQ_DATASET`) and exports to `gs://BUCKET/path_a/`, and the consumer writes Parquet B to `gs://BUCKET/path_b/<run>/`. The reconciler still runs on the machine running the pipeline, against local copies it pulls down. You need pyarrow 22 or newer, since older versions cannot read the Parquet files BigQuery exports.

## Local versus cloud

I wanted this to run on a laptop with no cloud bill, so a few pieces have local stand-ins. The logic is the same either way, and run_002 used the GCP column for all of them.

| piece | locally | on GCP |
|---|---|---|
| warehouse | DuckDB, same SQL | BigQuery, run and checked (`sql/bigquery/`) |
| object storage | `data/lake/`, with atomic never-overwrite writes | a GCS bucket, same never-overwrite rule |
| Spark | `local[*]` | Dataproc Serverless, run and checked (`scripts/dataproc_oracle.sh`) |
| Kafka | Apache Kafka binary in KRaft mode | same |
| data | `gen_m5.py` | the real M5 files |

The real M5 files sit behind a Kaggle login, so `gen_m5.py` builds a stand-in with the same structure: the same 3,049 items split across the same seven departments, the same 10 stores, the same column layout, and a calendar where `d_1842` falls on 2016-02-13. The sales numbers are random but intermittent with lots of zero days, like the real ones. Drop the real CSVs into `data/raw/` and nothing else changes.

## Tests

28 tests. The most useful one throws 150 random datasets with random combinations of defects at the reconciler, at two different leaf sizes, and checks that its answer is identical to a brute force diff every time. Others cover consumer validation, dedup versus conflict handling, the warehouse transformations, Python and SQL producing identical rows, a real Kafka crash and replay, quarantine of bad messages, and agreement with the Spark oracle.

## Layout

```
crosscheck/
  gen_m5.py            M5 shaped input data
  path_a_warehouse.py  star schema, validation, Parquet A export
  kafka_admin.py       local broker, topics, consumer lag
  producer.py          replay into Kafka
  consumer.py          validate, batch, write, commit
  prepare.py           dedup and pre-reconciliation checks
  reconcile.py         hierarchical checksum reconciler
  full_diff_spark.py   PySpark reference diff
  inject.py            fault injection with a ledger
  evaluate.py          scoring
  pipeline.py          stages shared by the CLI and Airflow
  gcp.py               GCS and BigQuery helpers for cloud mode
dags/crosscheck_dag.py
sql/bigquery/          the cloud version of Path A
scripts/dataproc_oracle.sh  submit the oracle to Dataproc Serverless
tests/
results/run_001/       numbers from the local run
results/run_002/       numbers from the run on BigQuery, GCS and Dataproc
```
