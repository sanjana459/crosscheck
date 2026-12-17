"""Central configuration. Local paths stand in for the GCP resources:

    data/raw/          ~ gs://<bucket>/raw/          (M5 CSVs)
    data/warehouse.duckdb ~ BigQuery dataset `crosscheck`
    data/lake/         ~ gs://<bucket>/              (Parquet A, Parquet B, reports)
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
