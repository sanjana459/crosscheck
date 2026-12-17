-- Path A star schema on BigQuery. path_a_warehouse.run_bigquery() runs this file as is;
-- the DuckDB version in path_a_warehouse.build() is the same logic for offline runs.
DECLARE day_columns STRING;
SET day_columns = (SELECT STRING_AGG(FORMAT('d_%d', n), ', ' ORDER BY n) FROM UNNEST(GENERATE_ARRAY(1842, 1941)) AS n);

EXECUTE IMMEDIATE FORMAT("""
  CREATE OR REPLACE TABLE crosscheck.sales_long AS
  SELECT item_id, store_id, day_id, CAST(units_sold AS INT64) AS units_sold
  FROM crosscheck.raw_sales
  UNPIVOT (units_sold FOR day_id IN (%s))""", day_columns);

CREATE OR REPLACE TABLE crosscheck.fact_sales_daily AS
SELECT s.item_id, s.store_id, CAST(c.date AS DATE) AS sales_date, s.units_sold
FROM crosscheck.sales_long s JOIN crosscheck.raw_calendar c ON s.day_id = c.d;

CREATE OR REPLACE TABLE crosscheck.dim_product AS SELECT DISTINCT item_id, dept_id, cat_id FROM crosscheck.raw_sales;
CREATE OR REPLACE TABLE crosscheck.dim_store   AS SELECT DISTINCT store_id, state_id FROM crosscheck.raw_sales;
CREATE OR REPLACE TABLE crosscheck.dim_date AS
SELECT DISTINCT CAST(c.date AS DATE) AS date, c.weekday
FROM crosscheck.raw_calendar c JOIN (SELECT DISTINCT day_id FROM crosscheck.sales_long) s ON c.d = s.day_id;
