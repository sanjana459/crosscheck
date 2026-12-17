"""Score CROSSCHECK against (1) the seeded-defect ledger and (2) the Spark full-diff oracle."""
import json
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow.parquet as pq


def _keyset(rows):
    return {(r["item_id"], r["store_id"], str(r["sales_date"]), r["type"]) for r in rows}


def read_discrepancies(path) -> list:
    p = Path(path)
    files = [p] if p.suffix == ".parquet" else sorted(p.glob("*.parquet"))
    out = []
    for f in files:
        out += pq.read_table(f).to_pylist()
    return out


def score_ledger(ledger: list, recon_rows: list, prepare_report: dict) -> dict:
    found = _keyset(recon_rows)
    exact = {tuple(k) for k in prepare_report.get("exact_duplicate_keys", [])}
    per_type = defaultdict(Counter)
    explained = set()
    missed = []
    for d in ledger:
        ok_recon, ok_any = True, True
        for e in d["expect"]:
            k = tuple(e["key"])
            explained.add(k)
            if e["type"] == "EXACT_DUPLICATE":
                hit_recon = False
                hit_any = k in exact
            else:
                hit_recon = hit_any = (*k, e["type"]) in found
            ok_recon &= hit_recon
            ok_any &= hit_any
        for k in d.get("allow", []):
            explained.add(tuple(k))
        per_type[d["type"]]["seeded"] += 1
        per_type[d["type"]]["detected_by_reconciliation"] += ok_recon
        per_type[d["type"]]["detected_end_to_end"] += ok_any
        if not ok_any:
            missed.append(d)
    unexplained = [r for r in recon_rows if (r["item_id"], r["store_id"], str(r["sales_date"])) not in explained]
    n = len(ledger)
    tp_recon = sum(c["detected_by_reconciliation"] for c in per_type.values())
    tp_e2e = sum(c["detected_end_to_end"] for c in per_type.values())
    return {
        "seeded": n,
        "detected_by_reconciliation": tp_recon,
        "detected_end_to_end": tp_e2e,
        "recall_reconciliation": round(tp_recon / n, 4) if n else None,
        "recall_end_to_end": round(tp_e2e / n, 4) if n else None,
        "false_positive_rows": len(unexplained),
        "per_type": {k: dict(v) for k, v in sorted(per_type.items())},
        "missed": missed,
    }


def compare_to_oracle(recon_rows: list, oracle_rows: list) -> dict:
    a, b = _keyset(recon_rows), _keyset(oracle_rows)
    both = a & b
    return {"crosscheck": len(a), "oracle": len(b), "agree": len(both),
            "only_crosscheck": sorted(a - b)[:20], "only_oracle": sorted(b - a)[:20],
            "precision_vs_oracle": round(len(both) / len(a), 4) if a else 1.0,
            "recall_vs_oracle": round(len(both) / len(b), 4) if b else 1.0,
            "identical": a == b}


def summarize(path: Path, **kw):
    path.write_text(json.dumps(kw, indent=2, default=str))
