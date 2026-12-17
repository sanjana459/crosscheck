import os
import tempfile

# Point every stage at a throwaway data dir BEFORE crosscheck.config is imported.
os.environ.setdefault("CC_DATA", tempfile.mkdtemp(prefix="crosscheck-test-"))

import datetime as dt
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from crosscheck import config, gen_m5


@pytest.fixture(scope="session")
def small_raw():
    """Real M5 layout, scaled down: ~2% of items in every dept x 3 stores = 63 series."""
    gen_m5.main(["--out", str(config.RAW), "--scale", "0.02", "--stores", "3", "--seed", "11"])
    return config.RAW


def make_rows(n_items=5, stores=("CA_1", "TX_1"), days=10, seed=0):
    rng = random.Random(seed)
    start = dt.date(2016, 2, 13)
    return [(f"FOODS_1_{i:03d}", s, (start + dt.timedelta(days=d)).isoformat(), rng.randint(0, 6))
            for s in stores for i in range(1, n_items + 1) for d in range(days)]


def to_table(rows, date_as_string=True):
    return pa.table({"item_id": [r[0] for r in rows], "store_id": [r[1] for r in rows],
                     "sales_date": [r[2] if date_as_string else dt.date.fromisoformat(r[2]) for r in rows],
                     "units_sold": pa.array([r[3] for r in rows], pa.int64())})


def write_snapshot(path, rows, date_as_string=False):
    path.mkdir(parents=True, exist_ok=True)
    pq.write_table(to_table(rows, date_as_string), path / "part-0.parquet")
    return path
