from crosscheck import config, path_a_warehouse, producer
from crosscheck.reconcile import load


def test_path_a_star_schema(small_raw, tmp_path):
    rep = path_a_warehouse.run(config.SALES_CSV, config.CALENDAR_CSV, tmp_path / "wh.duckdb", tmp_path / "pa")
    assert rep["ok"] and rep["fact_rows"] == rep["raw_series"] * 100 == rep["expected_rows"]
    assert rep["min_date"] == "2016-02-13" and rep["max_date"] == "2016-05-22"   # d_1842..d_1941
    assert rep["dim_store"] == 3 and rep["dim_date"] == 100 and rep["zero_sales_rows"] > 0


def test_producer_reshape_equals_warehouse(small_raw, tmp_path):
    """Python UNPIVOT+calendar lookup must produce exactly the warehouse's rows."""
    path_a_warehouse.run(config.SALES_CSV, config.CALENDAR_CSV, tmp_path / "wh.duckdb", tmp_path / "pa")
    t = load(tmp_path / "pa")
    wh = set(zip(*(t[c].to_pylist() for c in config.COLUMNS)))
    ev = {(e["item_id"], e["store_id"], e["sales_date"], str(e["units_sold"])) for e in producer.iter_events()}
    assert ev == wh and len(ev) == t.num_rows
