"""Path A: warehouse star schema -> Parquet A.

Runs the same SQL as sql/bigquery/*.sql, on DuckDB so it works offline.
Steps: load raw CSVs -> UNPIVOT last 100 days -> JOIN calendar -> fact_sales_daily
-> dim_product / dim_store / dim_date -> validate -> EXPORT Parquet A.
"""
import argparse
import json
import shutil
from pathlib import Path

import duckdb

from crosscheck import config


class ValidationError(RuntimeError):
    pass


def day_columns(first=config.FIRST_DAY, last=config.LAST_DAY):
    # same as BigQuery: STRING_AGG(FORMAT('d_%d', n)) over GENERATE_ARRAY(1842, 1941)
    return ", ".join(f"d_{n}" for n in range(first, last + 1))


def build(con, sales_csv: Path, calendar_csv: Path):
    con.execute(f"CREATE OR REPLACE TABLE raw_sales AS SELECT * FROM read_csv('{sales_csv}', header=true)")
    con.execute(f"CREATE OR REPLACE TABLE raw_calendar AS SELECT * FROM read_csv('{calendar_csv}', header=true)")

    # Transformation 1: wide -> long. UNPIVOT keeps zeros, drops SQL NULLs (same as BigQuery).
    con.execute(f"""
        CREATE OR REPLACE TABLE sales_long AS
        SELECT item_id, store_id, day_id, CAST(units_sold AS BIGINT) AS units_sold
        FROM raw_sales
        UNPIVOT (units_sold FOR day_id IN ({day_columns()}))
    """)
    # Transformation 2: day_id -> real date
    con.execute("""
        CREATE OR REPLACE TABLE fact_sales_daily AS
        SELECT s.item_id, s.store_id, CAST(c.date AS DATE) AS sales_date, s.units_sold
        FROM sales_long s
        JOIN raw_calendar c ON s.day_id = c.d
    """)
    # Star-schema dimensions
    con.execute("CREATE OR REPLACE TABLE dim_product AS SELECT DISTINCT item_id, dept_id, cat_id FROM raw_sales")
    con.execute("CREATE OR REPLACE TABLE dim_store AS SELECT DISTINCT store_id, state_id FROM raw_sales")
    con.execute("""
        CREATE OR REPLACE TABLE dim_date AS
        SELECT DISTINCT CAST(c.date AS DATE) AS date, c.weekday
        FROM raw_calendar c JOIN (SELECT DISTINCT day_id FROM sales_long) s ON c.d = s.day_id
    """)


def validate(con) -> dict:
    q = lambda sql: con.execute(sql).fetchone()[0]
    series = q("SELECT COUNT(*) FROM raw_sales")
    expected = series * config.N_DAYS
    rep = {
        "raw_series": series,
        "sales_long_rows": q("SELECT COUNT(*) FROM sales_long"),
        "fact_rows": q("SELECT COUNT(*) FROM fact_sales_daily"),
        "expected_rows": expected,
        "duplicate_keys": q("""SELECT COUNT(*) FROM (SELECT item_id, store_id, sales_date FROM fact_sales_daily
                                GROUP BY ALL HAVING COUNT(*) > 1)"""),
        "null_dates": q("SELECT COUNT(*) FROM fact_sales_daily WHERE sales_date IS NULL"),
        "negative_units": q("SELECT COUNT(*) FROM fact_sales_daily WHERE units_sold < 0"),
        "zero_sales_rows": q("SELECT COUNT(*) FROM fact_sales_daily WHERE units_sold = 0"),
        "distinct_dates": q("SELECT COUNT(DISTINCT sales_date) FROM fact_sales_daily"),
        "min_date": str(q("SELECT MIN(sales_date) FROM fact_sales_daily")),
        "max_date": str(q("SELECT MAX(sales_date) FROM fact_sales_daily")),
        "dim_product": q("SELECT COUNT(*) FROM dim_product"),
        "dim_store": q("SELECT COUNT(*) FROM dim_store"),
        "dim_date": q("SELECT COUNT(*) FROM dim_date"),
        "orphan_products": q("SELECT COUNT(*) FROM fact_sales_daily f ANTI JOIN dim_product p USING (item_id)"),
        "orphan_stores": q("SELECT COUNT(*) FROM fact_sales_daily f ANTI JOIN dim_store s USING (store_id)"),
    }
    problems = []
    if rep["fact_rows"] != expected or rep["sales_long_rows"] != expected:
        problems.append("row count != series x 100 (calendar JOIN or UNPIVOT lost rows)")
    for k in ("duplicate_keys", "null_dates", "negative_units", "orphan_products", "orphan_stores"):
        if rep[k]:
            problems.append(f"{k}={rep[k]}")
    if rep["distinct_dates"] != config.N_DAYS:
        problems.append("date window is not 100 days")
    rep["ok"] = not problems
    rep["problems"] = problems
    if problems:
        raise ValidationError("; ".join(problems))
    return rep


def export(con, out: Path):
    # Fresh snapshot directory: overwrite=true in BigQuery does not delete stale shards.
    if out.exists():
        shutil.rmtree(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"""
        COPY (SELECT item_id, store_id, sales_date, units_sold FROM fact_sales_daily)
        TO '{out}' (FORMAT PARQUET, PER_THREAD_OUTPUT true, FILENAME_PATTERN 'part-{{i}}')
    """)
    return sorted(p.name for p in out.glob("*.parquet"))


def run(sales_csv=config.SALES_CSV, calendar_csv=config.CALENDAR_CSV, db=config.WAREHOUSE_DB,
        out=None, run_id="latest") -> dict:
    out = Path(out) if out else config.path_a(run_id)
    Path(db).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db))
    try:
        build(con, sales_csv, calendar_csv)
        rep = validate(con)
        rep["parquet_a"] = str(out)
        rep["shards"] = export(con, out)
    finally:
        con.close()
    return rep


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", default="latest")
    a = ap.parse_args(argv)
    rep = run(run_id=a.run)
    (config.reports(a.run) / "path_a_validation.json").write_text(json.dumps(rep, indent=2))
    print(json.dumps(rep, indent=2))


if __name__ == "__main__":
    main()
