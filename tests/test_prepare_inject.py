import pyarrow.parquet as pq

from conftest import make_rows, write_snapshot
from crosscheck.evaluate import score_ledger
from crosscheck.inject import inject
from crosscheck.prepare import prepare
from crosscheck.reconcile import load, reconcile


def test_prepare_dedups_exact_and_keeps_conflicts(tmp_path):
    a = make_rows()
    b = a + [a[0], a[0], (a[1][0], a[1][1], a[1][2], a[1][3] + 2)]
    rep = prepare(write_snapshot(tmp_path / "raw", b), tmp_path / "prep", expected_rows=len(a))
    assert rep["raw_rows"] == len(a) + 3
    assert rep["exact_duplicate_rows_removed"] == 2
    assert rep["exact_duplicate_keys"] == [list(a[0][:3])]
    assert [c["key"] for c in rep["conflicting_keys"]] == [list(a[1][:3])]
    assert rep["rows_after_dedup"] == len(a) + 1 and rep["unique_keys"] == len(a) and rep["count_ok"]


def test_inject_then_detect_all(tmp_path):
    a_rows = make_rows(n_items=60, stores=("CA_1", "CA_2", "TX_1", "WI_1"), days=30, seed=3)
    a = write_snapshot(tmp_path / "a", a_rows)
    ledger = inject(a, tmp_path / "faulty", n=100, seed=5)
    assert len(ledger) == 100
    prep = prepare(tmp_path / "faulty", tmp_path / "faulty_prep")
    r = reconcile(load(a), load(tmp_path / "faulty_prep"))
    s = score_ledger(ledger, r["discrepancies"], prep)
    assert s["detected_end_to_end"] == 100, s["missed"]
    assert s["false_positive_rows"] == 0
    # exact replay duplicates are removed before reconciliation: prepare catches them, not the tree
    assert s["per_type"]["exact_duplicate"]["detected_by_reconciliation"] == 0
    assert s["detected_by_reconciliation"] == 100 - s["per_type"]["exact_duplicate"]["seeded"]
