"""Generate M5-shaped input files.

The real M5 files (sales_train_evaluation.csv, calendar.csv) sit behind a Kaggle
login. If you have them, drop them into data/raw/ and skip this step: every other
stage reads them unchanged.

This generator reproduces the real file *shape* exactly:
  * 3,049 items in the real dept split (FOODS_1 216, FOODS_2 398, FOODS_3 823,
    HOBBIES_1 416, HOBBIES_2 149, HOUSEHOLD_1 532, HOUSEHOLD_2 515)
  * 10 stores (CA_1-4, TX_1-3, WI_1-3) -> 30,490 item-store series
  * columns id,item_id,dept_id,cat_id,store_id,state_id,d_1..d_1941
  * calendar d_1..d_1969 starting 2011-01-29 (so d_1842 = 2016-02-13)
  * intermittent demand with lots of zeros, like the real data
"""
import argparse
import datetime as dt
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.csv as pacsv

from crosscheck import config

DEPTS = {"FOODS_1": 216, "FOODS_2": 398, "FOODS_3": 823, "HOBBIES_1": 416,
         "HOBBIES_2": 149, "HOUSEHOLD_1": 532, "HOUSEHOLD_2": 515}
STORES = ["CA_1", "CA_2", "CA_3", "CA_4", "TX_1", "TX_2", "TX_3", "WI_1", "WI_2", "WI_3"]
N_SALES_DAYS = 1941
N_CAL_DAYS = 1969
START = dt.date(2011, 1, 29)


def items(scale: float = 1.0):
    out = []
    for dept, n in DEPTS.items():
        for i in range(1, max(1, round(n * scale)) + 1):
            out.append((f"{dept}_{i:03d}", dept, dept.rsplit("_", 1)[0]))
    return out


def write_calendar(path: Path):
    days = [START + dt.timedelta(days=i) for i in range(N_CAL_DAYS)]
    tbl = pa.table({
        "date": [d.isoformat() for d in days],
        "wm_yr_wk": [int(f"1{d.isocalendar()[0] % 100:02d}{d.isocalendar()[1]:02d}") for d in days],
        "weekday": [d.strftime("%A") for d in days],
        "wday": [((d.weekday() + 2) % 7) + 1 for d in days],   # M5: Saturday = 1
        "month": [d.month for d in days],
        "year": [d.year for d in days],
        "d": [f"d_{i + 1}" for i in range(N_CAL_DAYS)],
    })
    pacsv.write_csv(tbl, path)


def write_sales(path: Path, scale: float, stores, seed: int):
    rng = np.random.default_rng(seed)
    its = items(scale)
    rows = [(it, dept, cat, st) for st in stores for (it, dept, cat) in its]
    n = len(rows)
    # per-series base rate (heavy tailed) and share of zero days
    base = rng.lognormal(mean=0.0, sigma=1.1, size=(n, 1))
    weekly = 1 + 0.25 * np.sin(np.arange(N_SALES_DAYS) * 2 * np.pi / 7)
    lam = base * weekly
    sales = rng.poisson(lam).astype(np.int32)
    sales[rng.random((n, N_SALES_DAYS)) < rng.uniform(0.2, 0.7, size=(n, 1))] = 0
    cols = {
        "id": [f"{it}_{st}_evaluation" for it, _, _, st in rows],
        "item_id": [r[0] for r in rows],
        "dept_id": [r[1] for r in rows],
        "cat_id": [r[2] for r in rows],
        "store_id": [r[3] for r in rows],
        "state_id": [r[3].split("_")[0] for r in rows],
    }
    for d in range(N_SALES_DAYS):
        cols[f"d_{d + 1}"] = pa.array(sales[:, d])
    pacsv.write_csv(pa.table(cols), path)
    return n


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(config.RAW))
    ap.add_argument("--scale", type=float, default=1.0, help="fraction of items per dept (tests use small)")
    ap.add_argument("--stores", type=int, default=10)
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args(argv)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    write_calendar(out / "calendar.csv")
    n = write_sales(out / "sales_train_evaluation.csv", a.scale, STORES[: a.stores], a.seed)
    print(f"wrote {n} item-store series x {N_SALES_DAYS} days to {out}")


if __name__ == "__main__":
    main()
