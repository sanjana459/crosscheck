"""Path A: warehouse star schema -> Parquet A.

With CC_GCS_BUCKET set it runs on BigQuery (sql/bigquery/02_transform.sql) and
exports Parquet A to GCS. Otherwise the same logic runs on DuckDB, offline.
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
    _check(rep, expected)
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


BQ_SQL = config.ROOT / "sql" / "bigquery"


def _bq_sql(name: str) -> str:
    return (BQ_SQL / name).read_text().replace("crosscheck.", f"{config.BQ_DATASET}.")


def run_bigquery(sales_csv=config.SALES_CSV, calendar_csv=config.CALENDAR_CSV, run_id="latest") -> dict:
    """Path A on GCP: CSVs -> GCS -> BigQuery star schema -> validate -> EXPORT DATA to GCS.
    The export is also pulled into data/lake/path_a/<run> as the reconciler's working copy."""
    from google.cloud import bigquery
    from crosscheck import gcp
    bq, ds = gcp.bq_client(), config.BQ_DATASET
    dataset = bigquery.Dataset(f"{bq.project}.{ds}")
    dataset.location = config.GCP_REGION          # same region as the bucket, so EXPORT DATA can write to it
    bq.create_dataset(dataset, exists_ok=True)
    for csv, table in ((sales_csv, "raw_sales"), (calendar_csv, "raw_calendar")):
        src = gcp.upload_file(Path(csv), "raw")
        job = bq.load_table_from_uri(src, f"{ds}.{table}", job_config=bigquery.LoadJobConfig(
            source_format="CSV", autodetect=True, skip_leading_rows=1, write_disposition="WRITE_TRUNCATE"))
        job.result()
    bq.query(_bq_sql("02_transform.sql")).result()

    q = lambda sql: list(bq.query(sql.replace("crosscheck.", f"{ds}.")).result())[0][0]
    f = "crosscheck.fact_sales_daily"
    series = q("SELECT COUNT(*) FROM crosscheck.raw_sales")
    expected = series * config.N_DAYS
    rep = {
        "warehouse": f"BigQuery {bq.project}.{ds}",
        "raw_series": series,
        "sales_long_rows": q("SELECT COUNT(*) FROM crosscheck.sales_long"),
        "fact_rows": q(f"SELECT COUNT(*) FROM {f}"),
        "expected_rows": expected,
        "duplicate_keys": q(f"""SELECT COUNT(*) FROM (SELECT item_id, store_id, sales_date FROM {f}
                                GROUP BY 1, 2, 3 HAVING COUNT(*) > 1)"""),
        "null_dates": q(f"SELECT COUNTIF(sales_date IS NULL) FROM {f}"),
        "negative_units": q(f"SELECT COUNTIF(units_sold < 0) FROM {f}"),
        "zero_sales_rows": q(f"SELECT COUNTIF(units_sold = 0) FROM {f}"),
        "distinct_dates": q(f"SELECT COUNT(DISTINCT sales_date) FROM {f}"),
        "min_date": str(q(f"SELECT MIN(sales_date) FROM {f}")),
        "max_date": str(q(f"SELECT MAX(sales_date) FROM {f}")),
        "dim_product": q("SELECT COUNT(*) FROM crosscheck.dim_product"),
        "dim_store": q("SELECT COUNT(*) FROM crosscheck.dim_store"),
        "dim_date": q("SELECT COUNT(*) FROM crosscheck.dim_date"),
        "orphan_products": q(f"""SELECT COUNT(*) FROM {f} x
                                 WHERE NOT EXISTS (SELECT 1 FROM crosscheck.dim_product p WHERE p.item_id = x.item_id)"""),
        "orphan_stores": q(f"""SELECT COUNT(*) FROM {f} x
                               WHERE NOT EXISTS (SELECT 1 FROM crosscheck.dim_store s WHERE s.store_id = x.store_id)"""),
    }
    _check(rep, expected)

    # Fresh snapshot prefix: overwrite=true in EXPORT DATA does not delete stale shards.
    prefix = f"path_a/{run_id}"
    gcp.delete_prefix(prefix)
    bq.query(f"""EXPORT DATA OPTIONS (uri = '{gcp.uri(prefix)}/part-*.parquet', format = 'PARQUET', overwrite = true)
                 AS SELECT item_id, store_id, sales_date, units_sold FROM {ds}.fact_sales_daily""").result()
    rep["parquet_a"] = gcp.uri(prefix)
    rep["shards"] = sorted(n.rsplit("/", 1)[1] for n in gcp.list_names(prefix))
    gcp.download_prefix(prefix, config.path_a(run_id))
    rep["local_copy"] = str(config.path_a(run_id))
    return rep


def _check(rep, expected):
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


def run(sales_csv=config.SALES_CSV, calendar_csv=config.CALENDAR_CSV, db=config.WAREHOUSE_DB,
        out=None, run_id="latest") -> dict:
    if config.CLOUD and out is None:
        return run_bigquery(sales_csv, calendar_csv, run_id)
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
