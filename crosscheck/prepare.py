"""Pre-reconciliation checks on a snapshot (normally Parquet B).

* exact duplicates (same key, same units)  -> removed, keys reported
* conflicting duplicates (same key, different units) -> KEPT and reported; the
  reconciler then flags them. We never pick a winner silently.
* record count vs expected, nulls, negative units, zero-sales rows, schema
"""
import json
import shutil
from pathlib import Path

import duckdb

from crosscheck import config


def _src(path: Path) -> str:
    return f"read_parquet('{Path(path)}/*.parquet', union_by_name=true)"


def prepare(src: Path, dst: Path, expected_rows: int | None = None) -> dict:
    con = duckdb.connect()
    con.execute(f"""CREATE TABLE b AS SELECT CAST(item_id AS VARCHAR) item_id, CAST(store_id AS VARCHAR) store_id,
                    TRY_CAST(sales_date AS DATE) sales_date, TRY_CAST(units_sold AS BIGINT) units_sold
                    FROM {_src(src)}""")
    schema = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM {_src(src)}").fetchall()}
    q = lambda s: con.execute(s).fetchall()
    exact = q("""SELECT item_id, store_id, CAST(sales_date AS VARCHAR), units_sold, COUNT(*) n FROM b
                 GROUP BY ALL HAVING COUNT(*) > 1 ORDER BY 1,2,3""")
    conflicts = q("""SELECT item_id, store_id, CAST(sales_date AS VARCHAR), LIST(DISTINCT units_sold ORDER BY units_sold)
                     FROM b GROUP BY 1,2,3
                     HAVING COUNT(DISTINCT COALESCE(CAST(units_sold AS VARCHAR), 'NULL')) > 1 ORDER BY 1,2,3""")
    raw_rows = q("SELECT COUNT(*) FROM b")[0][0]
    if dst.exists():
        shutil.rmtree(dst)
    dst.mkdir(parents=True)
    con.execute(f"COPY (SELECT DISTINCT * FROM b) TO '{dst}/part-0.parquet' (FORMAT PARQUET)")
    con.execute(f"CREATE VIEW p AS SELECT * FROM read_parquet('{dst}/part-0.parquet')")
    rows = q("SELECT COUNT(*) FROM p")[0][0]
    unique_keys = q("SELECT COUNT(*) FROM (SELECT DISTINCT item_id, store_id, sales_date FROM p)")[0][0]
    rep = {
        "source": str(src), "prepared": str(dst), "source_schema": schema,
        "raw_rows": raw_rows, "rows_after_dedup": rows, "unique_keys": unique_keys,
        "exact_duplicate_rows_removed": raw_rows - rows,
        "exact_duplicate_keys": [list(map(str, r[:3])) for r in exact],
        "conflicting_keys": [{"key": list(r[:3]), "units": r[3]} for r in conflicts],
        "null_values": q("""SELECT COUNT(*) FROM p WHERE item_id IS NULL OR store_id IS NULL
                            OR sales_date IS NULL OR units_sold IS NULL""")[0][0],
        "negative_units": q("SELECT COUNT(*) FROM p WHERE units_sold < 0")[0][0],
        "zero_sales_rows": q("SELECT COUNT(*) FROM p WHERE units_sold = 0")[0][0],
        "expected_unique_keys": expected_rows,
    }
    rep["count_ok"] = expected_rows is None or unique_keys == expected_rows
    con.close()
    return rep


def main(argv=None):
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    ap.add_argument("--expected", type=int)
    a = ap.parse_args(argv)
    rep = prepare(config.path_b_raw(a.run), config.path_b_prepared(a.run), a.expected)
    (config.reports(a.run) / "prepare_b.json").write_text(json.dumps(rep, indent=2, default=str))
    print(json.dumps({k: v for k, v in rep.items() if not isinstance(v, list)}, indent=2, default=str))


if __name__ == "__main__":
    main()
