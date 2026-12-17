"""Central configuration.

With CC_GCS_BUCKET set, the pipeline runs on GCP:
    gs://<bucket>/raw/                 M5 CSVs, loaded into BigQuery
    BigQuery dataset `crosscheck`      star schema (Path A)
    gs://<bucket>/path_a/latest/       Parquet A, exported by BigQuery
    gs://<bucket>/path_b/<run>/        Parquet B, written by the Kafka consumer
    gs://<bucket>/path_b_prepared/<run>/  deduplicated B
With CC_DATAPROC=1 as well, the Spark oracle runs on Dataproc Serverless.

Without it, local stand-ins are used: data/raw/, DuckDB (data/warehouse.duckdb)
and data/lake/. data/lake/ also serves as the local working copy in cloud mode.
"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("CC_DATA", ROOT / "data"))
RAW = DATA / "raw"
LAKE = DATA / "lake"
WAREHOUSE_DB = DATA / "warehouse.duckdb"

SALES_CSV = RAW / "sales_train_evaluation.csv"
CALENDAR_CSV = RAW / "calendar.csv"

FIRST_DAY = 1842          # 1941 - 100 + 1
LAST_DAY = 1941
N_DAYS = LAST_DAY - FIRST_DAY + 1

BOOTSTRAP = os.environ.get("CC_BOOTSTRAP", "127.0.0.1:9092")
TOPIC = "m5-daily-sales"

BUCKET = os.environ.get("CC_GCS_BUCKET", "").removeprefix("gs://").strip("/")
CLOUD = bool(BUCKET)
GCP_PROJECT = os.environ.get("CC_GCP_PROJECT") or None
GCP_REGION = os.environ.get("CC_GCP_REGION", "us-central1")
BQ_DATASET = os.environ.get("CC_BQ_DATASET", "crosscheck")
DATAPROC = CLOUD and os.environ.get("CC_DATAPROC") == "1"
GCLOUD = os.environ.get("CC_GCLOUD", "gcloud")

KEY = ("item_id", "store_id", "sales_date")
COLUMNS = KEY + ("units_sold",)


def path_a(run: str = "latest") -> Path:
    return LAKE / "path_a" / run


def path_b_raw(run: str) -> Path:
    return LAKE / "path_b" / run


def path_b_prepared(run: str) -> Path:
    return LAKE / "path_b_prepared" / run


def reports(run: str) -> Path:
    p = LAKE / "reports" / run
    p.mkdir(parents=True, exist_ok=True)
    return p
