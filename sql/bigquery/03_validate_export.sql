-- Spot checks and the export, by hand. run_bigquery() runs the full validation set and the same EXPORT DATA.
SELECT COUNT(*) AS total_rows FROM crosscheck.fact_sales_daily;                 -- expect 3,049,000
SELECT item_id, store_id, sales_date, COUNT(*) n FROM crosscheck.fact_sales_daily
GROUP BY 1,2,3 HAVING COUNT(*) > 1;                                              -- expect 0 rows

EXPORT DATA OPTIONS (uri = 'gs://YOUR-BUCKET/path_a/latest/part-*.parquet', format = 'PARQUET', overwrite = true)
AS SELECT item_id, store_id, sales_date, units_sold FROM crosscheck.fact_sales_daily;
