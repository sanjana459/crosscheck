"""Fault injection (error seeding) into a COPY of prepared Parquet B.

Writes faulty_b/ plus ledger.json: the answer key of what was broken and what
CROSSCHECK should report. Parquet A and the clean B are never touched.
"""
import argparse
import datetime as dt
import json
import random
import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from crosscheck import config
from crosscheck.consumer import SCHEMA
from crosscheck.reconcile import load

# defect type -> how many of 100. channel: which CROSSCHECK stage should surface it.
MIX = {
    "value_corruption": 25,       # 6 -> 9
    "missing_record": 15,         # row deleted
    "extra_record": 10,           # row for a key A never had
    "exact_duplicate": 10,        # replay duplicate: identical copy
    "conflicting_duplicate": 10,  # same key, different units
    "key_corruption_store": 10,   # store_id rewritten to another store
    "key_corruption_date": 5,     # sales_date shifted out of the window
    "sum_preserving_pair": 10,    # +d on one day, -d on another: totals unchanged
    "null_quantity": 5,           # units_sold became NULL
}


def scaled_mix(n: int):
    total = sum(MIX.values())
    mix = {k: (v * n) // total for k, v in MIX.items()}
    keys = list(MIX)
    i = 0
    while sum(mix.values()) < n:
        mix[keys[i % len(keys)]] += 1
        i += 1
    return mix


def inject(clean_b: Path, out: Path, n: int = 100, seed: int = 0) -> list:
    rng = random.Random(seed)
    t = load(clean_b)
    rows = [list(r) for r in zip(*(t[c].to_pylist() for c in config.COLUMNS))]
    for r in rows:
        r[3] = None if r[3] == "∅" else int(r[3])
    by_series = {}
    for i, (it, st, d, u) in enumerate(rows):
        by_series.setdefault((it, st), []).append(i)
    series = sorted(by_series)
    stores = sorted({s for _, s in series})
    items = sorted({it for it, _ in series})
    used = set()            # series touched by any defect, so defects never overlap
    delete, append, ledger = set(), [], []

    def pick_series():
        while True:
            s = series[rng.randrange(len(series))]
            if s not in used:
                used.add(s)
                return s

    def key(r):
        return [r[0], r[1], r[2]]

    plan = [k for k, v in scaled_mix(n).items() for _ in range(v)]
    rng.shuffle(plan)
    for did, typ in enumerate(plan):
        s = pick_series()
        idx = rng.choice(by_series[s])
        r = rows[idx]
        exp, allow, channel = [], [], "reconcile"
        if typ == "value_corruption":
            old = r[3]
            r[3] = old + rng.choice([1, 2, 3, 5, 10])
            exp = [{"key": key(r), "type": "VALUE_MISMATCH"}]
            note = f"{old}->{r[3]}"
        elif typ == "missing_record":
            delete.add(idx)
            exp = [{"key": key(r), "type": "MISSING_IN_B"}]
            note = "deleted"
        elif typ == "extra_record":
            fake = f"{s[0].rsplit('_', 1)[0]}_9{did:02d}"
            while fake in items:
                fake += "x"
            new = [fake, r[1], r[2], rng.randint(0, 9)]
            append.append(new)
            exp = [{"key": key(new), "type": "EXTRA_IN_B"}]
            note = f"phantom item {fake}"
        elif typ == "exact_duplicate":
            append.append(list(r))
            exp = [{"key": key(r), "type": "EXACT_DUPLICATE"}]
            channel = "prepare"
            note = "identical copy"
        elif typ == "conflicting_duplicate":
            append.append([r[0], r[1], r[2], (r[3] or 0) + rng.choice([1, 2, 4])])
            exp = [{"key": key(r), "type": "DUPLICATE_KEY_B"}]
            note = "same key, other units"
        elif typ == "key_corruption_store":
            for _ in range(50):
                st2 = rng.choice([x for x in stores if x != r[1]])
                if (r[0], st2) not in used:
                    break
            used.add((r[0], st2))
            old = key(r)
            r[1] = st2
            exp = [{"key": old, "type": "MISSING_IN_B"}]
            allow = [key(r)]            # collides with an existing row there
            note = f"store {old[1]}->{st2}"
        elif typ == "key_corruption_date":
            old = key(r)
            r[2] = (dt.date.fromisoformat(r[2]) + dt.timedelta(days=365)).isoformat()
            exp = [{"key": old, "type": "MISSING_IN_B"}, {"key": key(r), "type": "EXTRA_IN_B"}]
            note = f"date {old[2]}->{r[2]}"
        elif typ == "sum_preserving_pair":
            cands = [i for i in by_series[s] if rows[i][3] and rows[i][3] >= 1]
            if len(cands) < 2:              # series with almost no sales: give it some
                i1, i2 = rng.sample(by_series[s], 2)
                rows[i1][3] = (rows[i1][3] or 0)
                rows[i2][3] = (rows[i2][3] or 0)
                d = 0
            else:
                i1 = rng.choice(cands)
                i2 = rng.choice([i for i in by_series[s] if i != i1])
                d = rng.randint(1, rows[i1][3])
            if d == 0:                      # cannot move units without going negative
                rows[i1][3] += 1; rows[i2][3] += 1
                note = "fallback +1/+1 (series had no sales)"
            else:
                rows[i1][3] -= d; rows[i2][3] += d
                note = f"-{d} on {rows[i1][2]}, +{d} on {rows[i2][2]}; series total unchanged"
            exp = [{"key": key(rows[i1]), "type": "VALUE_MISMATCH"}, {"key": key(rows[i2]), "type": "VALUE_MISMATCH"}]
        elif typ == "null_quantity":
            r[3] = None
            exp = [{"key": key(r), "type": "VALUE_MISMATCH"}]
            note = "units_sold=NULL"
        ledger.append({"id": did, "type": typ, "channel": channel, "expect": exp, "allow": allow, "note": note})

    final = [r for i, r in enumerate(rows) if i not in delete] + append
    rng.shuffle(final)          # row order must not matter
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    tbl = pa.table({"item_id": [r[0] for r in final], "store_id": [r[1] for r in final],
                    "sales_date": [dt.date.fromisoformat(r[2]) for r in final],
                    "units_sold": [r[3] for r in final]}, schema=SCHEMA)
    pq.write_table(tbl, out / "part-0.parquet")
    (out.parent / f"{out.name}_ledger.json").write_text(json.dumps(ledger, indent=1))
    return ledger


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--clean", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("-n", type=int, default=100)
    ap.add_argument("--seed", type=int, default=0)
    a = ap.parse_args(argv)
    led = inject(Path(a.clean), Path(a.out), a.n, a.seed)
    print(f"seeded {len(led)} defects -> {a.out}")


if __name__ == "__main__":
    main()
