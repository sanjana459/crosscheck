import random
from collections import defaultdict

import pytest

from conftest import make_rows, write_snapshot
from crosscheck.reconcile import load, reconcile


def rec(tmp_path, a_rows, b_rows, ipl=1, b_date_str=False):
    a = load(write_snapshot(tmp_path / "a", a_rows))
    b = load(write_snapshot(tmp_path / "b", b_rows, date_as_string=b_date_str))
    return reconcile(a, b, ipl)


def found(r):
    return {(d["item_id"], d["store_id"], d["sales_date"], d["type"]) for d in r["discrepancies"]}


def test_identical_but_shuffled_skips_everything(tmp_path):
    a = make_rows()
    b = a[:]; random.Random(1).shuffle(b)
    r = rec(tmp_path, a, b)
    assert r["metrics"]["roots_equal"] and r["discrepancies"] == []
    assert r["metrics"]["detailed_keys"] == 0
    assert r["metrics"]["nodes_compared"]["store"] == 0   # stopped at the root


def test_schema_drift_string_dates_still_match(tmp_path):
    a = make_rows()
    assert rec(tmp_path, a, a, b_date_str=True)["metrics"]["roots_equal"]


def test_value_mismatch_drills_to_one_leaf(tmp_path):
    a = make_rows(days=100)
    b = [list(x) for x in a]; b[7][3] += 3
    r = rec(tmp_path, a, [tuple(x) for x in b])
    k = tuple(a[7][:3])
    assert found(r) == {(*k, "VALUE_MISMATCH")}
    m = r["metrics"]
    assert m["suspicious_leaves"] == 1 and m["detailed_keys"] == 100   # one item-store x 100 days
    assert m["full_diff_keys"] == len(a) and m["reduction_x"] == len(a) / 100
    assert m["nodes_compared"]["store"] == 2                            # both stores looked at, one descended


def test_sum_preserving_swap_is_caught(tmp_path):
    a = [("FOODS_1_001", "CA_1", "2016-02-13", 4), ("FOODS_1_001", "CA_1", "2016-02-14", 6)]
    b = [("FOODS_1_001", "CA_1", "2016-02-13", 5), ("FOODS_1_001", "CA_1", "2016-02-14", 5)]
    assert sum(x[3] for x in a) == sum(x[3] for x in b)
    r = rec(tmp_path, a, b)
    assert {t for *_, t in found(r)} == {"VALUE_MISMATCH"} and len(r["discrepancies"]) == 2


def test_missing_extra_duplicates(tmp_path):
    a = make_rows()
    b = a[1:] + [("FOODS_9_999", "CA_1", "2016-02-13", 1), a[5], (a[6][0], a[6][1], a[6][2], a[6][3] + 1)]
    r = rec(tmp_path, a, b)
    f = found(r)
    assert (*a[0][:3], "MISSING_IN_B") in f
    assert ("FOODS_9_999", "CA_1", "2016-02-13", "EXTRA_IN_B") in f
    assert (*a[5][:3], "DUPLICATE_KEY_B") in f
    assert (*a[6][:3], "DUPLICATE_KEY_B") in f
    assert len(f) == 4


def test_whole_store_missing(tmp_path):
    a = make_rows()
    b = [x for x in a if x[1] != "TX_1"]
    r = rec(tmp_path, a, b)
    assert len(r["discrepancies"]) == sum(1 for x in a if x[1] == "TX_1")
    assert all(d["type"] == "MISSING_IN_B" for d in r["discrepancies"])


def test_empty_b(tmp_path):
    a = make_rows(n_items=2, days=3)
    r = rec(tmp_path, a, a[:0] + [a[0]])
    assert len(r["discrepancies"]) == len(a) - 1


def brute_force(a, b):
    ka, kb = defaultdict(list), defaultdict(list)
    for *k, u in a: ka[tuple(k)].append(str(u))
    for *k, u in b: kb[tuple(k)].append(str(u))
    out = set()
    for k in set(ka) | set(kb):
        ua, ub = sorted(ka.get(k, [])), sorted(kb.get(k, []))
        t = ("EXTRA_IN_B" if not ua else "MISSING_IN_B" if not ub else "DUPLICATE_KEY_A" if len(ua) > 1
             else "DUPLICATE_KEY_B" if len(ub) > 1 else "VALUE_MISMATCH" if ua != ub else None)
        if t: out.add((*k, t))
    return out


@pytest.mark.parametrize("ipl", [1, 3])
def test_matches_brute_force_on_random_mutations(tmp_path, ipl):
    """Property test: 150 random datasets x random defects; CROSSCHECK == naive full diff."""
    for trial in range(150):
        rng = random.Random(trial)
        a = make_rows(n_items=rng.randint(1, 8), stores=("CA_1", "TX_1", "WI_1")[: rng.randint(1, 3)],
                      days=rng.randint(1, 12), seed=trial)
        b = [list(x) for x in a]
        for _ in range(rng.randint(0, 6)):
            op = rng.choice(["val", "del", "add", "dup", "store", "date"])
            if not b: break
            i = rng.randrange(len(b))
            if op == "val": b[i][3] += rng.randint(1, 3)
            elif op == "del": b.pop(i)
            elif op == "add": b.append([f"HOBBIES_1_{rng.randint(900, 999)}", "CA_1", "2016-03-01", rng.randint(0, 5)])
            elif op == "dup": b.append(list(b[i]))
            elif op == "store": b[i][1] = rng.choice(["CA_1", "TX_1", "WI_1", "CA_2"])
            elif op == "date": b[i][2] = "2017-01-01"
        rng.shuffle(b)
        b = [tuple(x) for x in b]
        d = tmp_path / str(trial)
        r = rec(d, a, b, ipl)
        assert found(r) == brute_force(a, b), trial
        if not r["discrepancies"]:
            assert r["metrics"]["detailed_keys"] == 0 or sorted(a) != sorted(b)


def test_bigger_leaves_same_answer_more_rows(tmp_path):
    a = make_rows(n_items=40, days=20)
    b = [list(x) for x in a]; b[3][3] += 1
    b = [tuple(x) for x in b]
    r1, r8 = rec(tmp_path / "1", a, b, 1), rec(tmp_path / "8", a, b, 8)
    assert found(r1) == found(r8)
    assert r8["metrics"]["detailed_keys"] > r1["metrics"]["detailed_keys"]
