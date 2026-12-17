"""CROSSCHECK reconciler: hierarchical (Merkle-style) checksums, then drill down.

Tree, built independently for A and for B:

    root
     └── store            (CA_1 ... WI_3)
          └── dept        (CA_1/FOODS_1 ...)
               └── leaf   (CA_1/FOODS_1/FOODS_1_001 by default: 100 daily rows)
                    └── rows

row hash  = SHA-256("item|store|date|units")          (canonical text, unit separator)
leaf hash = SHA-256(row hashes sorted by item, date)   (row order in the files is irrelevant)
parent    = SHA-256("child=hash:count" for children sorted by label)

Each node also carries a row count. Compare root; descend only where (hash, count)
differ; at a mismatching leaf, compare its rows by key. Every row is still read and
hashed once: what we save is the record-level comparison (the full outer join),
not the scan.

--items-per-leaf N packs N items of one dept into one leaf (by a stable hash of
item_id), so a leaf holds about N*100 rows. Bigger leaves = smaller tree but more
rows to compare when a leaf is dirty. The benchmark sweeps this.
"""
import argparse
import hashlib
import json
import math
import time
from collections import defaultdict
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from crosscheck import config

SEP = "\x1f"
NULL = "∅"
TYPES = ("EXTRA_IN_B", "MISSING_IN_B", "DUPLICATE_KEY_A", "DUPLICATE_KEY_B", "VALUE_MISMATCH")


def load(path) -> pa.Table:
    """Read a Parquet snapshot and normalise it to strings (schema drift tolerant)."""
    t = ds.dataset(str(path), format="parquet", exclude_invalid_files=True).to_table(columns=list(config.COLUMNS))
    d = t["sales_date"]
    if not pa.types.is_string(d.type):
        d = pc.cast(pc.cast(d, pa.date32()), pa.string())
    u = pc.cast(t["units_sold"], pa.int64())
    return pa.table({"item_id": pc.cast(t["item_id"], pa.string()), "store_id": pc.cast(t["store_id"], pa.string()),
                     "sales_date": d, "units_sold": pc.fill_null(pc.cast(u, pa.string()), NULL)})


def dept_of(item: str) -> str:
    return item.rsplit("_", 1)[0]


def leaf_assigner(items_per_leaf: int, *tables):
    """item_id -> (dept, leaf label). Bucket counts come from the union of both
    sides' items so A and B use the identical layout."""
    if items_per_leaf <= 1:
        return lambda item: (dept_of(item), item)
    per_dept = defaultdict(set)
    for t in tables:
        for it in pc.unique(t["item_id"]).to_pylist():
            per_dept[dept_of(it)].add(it)
    nb = {d: max(1, math.ceil(len(s) / items_per_leaf)) for d, s in per_dept.items()}
    cache = {}

    def assign(item):
        r = cache.get(item)
        if r is None:
            d = dept_of(item)
            b = int.from_bytes(hashlib.sha256(item.encode()).digest()[:8], "big") % nb.get(d, 1)
            r = cache[item] = (d, f"bucket{b:05d}")
        return r
    return assign


class Tree:
    def __init__(self, table: pa.Table, assign):
        t0 = time.perf_counter()
        items = table["item_id"].to_pylist()
        stores = table["store_id"].to_pylist()
        labels = []
        for it, st in zip(items, stores):
            d, b = assign(it)
            labels.append(f"{st}/{d}/{b}")
        t = table.append_column("leaf", pa.array(labels, pa.string()))
        order = pc.sort_indices(t, sort_keys=[("leaf", "ascending"), ("item_id", "ascending"),
                                              ("sales_date", "ascending"), ("units_sold", "ascending")])
        t = t.take(order)
        self.items = t["item_id"].to_pylist()
        self.stores = t["store_id"].to_pylist()
        self.dates = t["sales_date"].to_pylist()
        self.units = t["units_sold"].to_pylist()
        leafcol = t["leaf"].to_pylist()
        self.rows = len(self.items)

        self.leaves = {}          # label -> (hexdigest, count, start, end)
        sha = hashlib.sha256
        cur, h, start = None, None, 0
        for i in range(self.rows):
            lf = leafcol[i]
            if lf != cur:
                if cur is not None:
                    self.leaves[cur] = (h.hexdigest(), i - start, start, i)
                cur, h, start = lf, sha(), i
            h.update(sha(f"{self.items[i]}{SEP}{self.stores[i]}{SEP}{self.dates[i]}{SEP}{self.units[i]}".encode()).digest())
        if cur is not None:
            self.leaves[cur] = (h.hexdigest(), self.rows - start, start, self.rows)

        # roll leaves up: dept -> store -> root
        self.depts = self._rollup(self.leaves, lambda lbl: lbl.rsplit("/", 1)[0])
        self.store_nodes = self._rollup(self.depts, lambda lbl: lbl.split("/", 1)[0])
        self.root = self._rollup(self.store_nodes, lambda lbl: "")[""] if self.store_nodes else (sha().hexdigest(), 0)
        self.build_seconds = round(time.perf_counter() - t0, 2)

    @staticmethod
    def _rollup(children: dict, parent_of):
        groups = defaultdict(list)
        for lbl in sorted(children):
            groups[parent_of(lbl)].append(lbl)
        out = {}
        for p, kids in groups.items():
            h, n = hashlib.sha256(), 0
            for k in kids:
                dg, cnt = children[k][0], children[k][1]
                h.update(f"{k}={dg}:{cnt}\n".encode())
                n += cnt
            out[p] = (h.hexdigest(), n)
        return out

    def leaf_rows(self, label):
        if label not in self.leaves:
            return []
        _, _, s, e = self.leaves[label]
        return [((self.items[i], self.stores[i], self.dates[i]), self.units[i]) for i in range(s, e)]


def _same(a, b):
    return a is not None and b is not None and a[0] == b[0] and a[1] == b[1]


def classify(ua: list, ub: list):
    if not ua:
        return "EXTRA_IN_B"
    if not ub:
        return "MISSING_IN_B"
    if len(ua) > 1:
        return "DUPLICATE_KEY_A"
    if len(ub) > 1:
        return "DUPLICATE_KEY_B"
    if ua[0] != ub[0]:
        return "VALUE_MISMATCH"
    return None


def reconcile(a: pa.Table, b: pa.Table, items_per_leaf: int = 1) -> dict:
    t0 = time.perf_counter()
    assign = leaf_assigner(items_per_leaf, a, b)
    ta, tb = Tree(a, assign), Tree(b, assign)
    m = {"rows_a": ta.rows, "rows_b": tb.rows, "rows_hashed": ta.rows + tb.rows,
         "items_per_leaf": items_per_leaf, "leaves_a": len(ta.leaves), "leaves_b": len(tb.leaves),
         "nodes_compared": {"root": 1, "store": 0, "dept": 0, "leaf": 0}, "build_seconds": ta.build_seconds + tb.build_seconds}
    suspicious = []
    leaves_by_dept = defaultdict(set)
    for l in set(ta.leaves) | set(tb.leaves):
        leaves_by_dept[l.rsplit("/", 1)[0]].add(l)
    if not _same(ta.root, tb.root):
        for st in sorted(set(ta.store_nodes) | set(tb.store_nodes)):
            m["nodes_compared"]["store"] += 1
            if _same(ta.store_nodes.get(st), tb.store_nodes.get(st)):
                continue
            depts = {d for d in set(ta.depts) | set(tb.depts) if d.split("/", 1)[0] == st}
            for dp in sorted(depts):
                m["nodes_compared"]["dept"] += 1
                if _same(ta.depts.get(dp), tb.depts.get(dp)):
                    continue
                for lf in sorted(leaves_by_dept[dp]):
                    m["nodes_compared"]["leaf"] += 1
                    if not _same(ta.leaves.get(lf), tb.leaves.get(lf)):
                        suspicious.append(lf)

    discrepancies, detailed_keys, detailed_rows, dirty_leaf_keys = [], 0, 0, 0
    for lf in suspicious:
        ra, rb = ta.leaf_rows(lf), tb.leaf_rows(lf)
        detailed_rows += len(ra) + len(rb)
        ka, kb = defaultdict(list), defaultdict(list)
        for k, u in ra:
            ka[k].append(u)
        for k, u in rb:
            kb[k].append(u)
        keys = set(ka) | set(kb)
        detailed_keys += len(keys)
        for k in sorted(keys):
            typ = classify(ka.get(k, []), kb.get(k, []))
            if typ:
                discrepancies.append({"item_id": k[0], "store_id": k[1], "sales_date": k[2], "type": typ,
                                      "units_a": ",".join(ka.get(k, [])) or None,
                                      "units_b": ",".join(kb.get(k, [])) or None, "leaf": lf})
    # Baseline = keys a full outer join must line up: union of keys. Clean leaves hold the
    # same keys on both sides, so their count is exact; dirty leaves were counted above.
    dirty = set(suspicious)
    clean = sum(v[1] for l, v in ta.leaves.items() if l not in dirty)
    baseline = clean + detailed_keys
    m.update({"suspicious_leaves": len(suspicious), "detailed_keys": detailed_keys, "detailed_rows": detailed_rows,
              "full_diff_keys": baseline, "discrepancies": len(discrepancies),
              "reduction_x": round(baseline / detailed_keys, 1) if detailed_keys else None,
              "roots_equal": _same(ta.root, tb.root), "seconds": round(time.perf_counter() - t0, 2)})
    by_type = defaultdict(int)
    for d in discrepancies:
        by_type[d["type"]] += 1
    m["by_type"] = dict(by_type)
    return {"metrics": m, "discrepancies": discrepancies}


def write(result: dict, out_dir: Path, name="crosscheck"):
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / f"{name}_metrics.json").write_text(json.dumps(result["metrics"], indent=2))
    cols = ["item_id", "store_id", "sales_date", "type", "units_a", "units_b", "leaf"]
    tbl = pa.table({c: pa.array([d[c] for d in result["discrepancies"]], pa.string()) for c in cols})
    pq.write_table(tbl, out_dir / f"{name}_discrepancies.parquet")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--a", required=True)
    ap.add_argument("--b", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--items-per-leaf", type=int, default=1)
    x = ap.parse_args(argv)
    r = reconcile(load(x.a), load(x.b), x.items_per_leaf)
    write(r, Path(x.out))
    print(json.dumps(r["metrics"], indent=2))


if __name__ == "__main__":
    main()
