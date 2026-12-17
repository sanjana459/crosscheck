"""Pipeline stages as plain functions. Airflow (dags/crosscheck_dag.py) and the CLI
(python -m crosscheck.pipeline all) call the same functions, in the same order.

  path_a ─┐
          ├─> prepare_b ─> inject ─> reconcile ─> oracle ─> evaluate
  path_b ─┘
"""
import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

from crosscheck import config, evaluate, inject, kafka_admin, path_a_warehouse, prepare, producer, reconcile


def _rep(run, name, obj):
    p = config.reports(run) / name
    p.write_text(json.dumps(obj, indent=2, default=str))
    return obj


def stage_path_a(run):
    return _rep(run, "path_a_validation.json", path_a_warehouse.run(run_id="latest"))


def stage_path_b(run, partitions=3, crash_after_batches=None, batch_size=10_000, timeout=3600):
    """Start broker, fresh topic, consumer (optionally crashing once), producer, wait for lag 0."""
    kafka_admin.start_broker()
    topic, group = f"{config.TOPIC}-{run}", f"crosscheck-{run}"
    kafka_admin.recreate_topic(topic, partitions)
    out = config.path_b_raw(run)
    if config.CLOUD:
        from crosscheck import gcp
        gcp.delete_prefix(f"path_b/{run}")
    elif out.exists():
        import shutil
        shutil.rmtree(out)
    cmd = [sys.executable, "-m", "crosscheck.consumer", "--run", run, "--topic", topic, "--group", group,
           "--batch-size", str(batch_size)]
    log = {"crash": None}
    cons = subprocess.Popen(cmd + (["--crash-after-batches", str(crash_after_batches)] if crash_after_batches else []),
                            stdout=subprocess.PIPE, text=True)
    t0 = time.time()
    prod = producer.publish(producer.iter_events(), topic)
    deadline = time.time() + timeout
    while True:
        if cons.poll() is not None:                 # consumer exited (crash) -> restart, like a supervisor would
            log["crash"] = {"exit_code": cons.returncode, "stdout": cons.stdout.read().strip()}
            cons = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
        lag = kafka_admin.lag(topic, group)
        if all(p["lag"] == 0 for p in lag.values()) and sum(p["end"] for p in lag.values()) == prod["sent"]:
            break
        if time.time() > deadline:
            cons.kill()
            raise TimeoutError(f"consumer never caught up: {lag}")
        time.sleep(2)
    cons.terminate()                                # SIGTERM -> consumer flushes and exits cleanly
    cons_out = cons.communicate(timeout=60)[0].strip()
    if config.CLOUD:
        files = [n for n in gcp.list_names(f"path_b/{run}") if n.rsplit("/", 1)[1].startswith("part-")]
    else:
        files = list(out.glob("part-*.parquet"))
    return _rep(run, "path_b_ingest.json", {"parquet_b": gcp.uri(f"path_b/{run}") if config.CLOUD else str(out),"producer": prod, "final_lag": lag, "consumer_crash": log["crash"],
                                            "consumer_final": cons_out, "parquet_files": len(files),
                                            "seconds": round(time.time() - t0, 1)})


def stage_prepare_b(run):
    expected = json.loads((config.reports(run) / "path_a_validation.json").read_text())["fact_rows"]
    if config.CLOUD:
        from crosscheck import gcp           # pull raw B down from GCS, push prepared B back up
        gcp.download_prefix(f"path_b/{run}", config.path_b_raw(run))
    rep = prepare.prepare(config.path_b_raw(run), config.path_b_prepared(run), expected)
    if config.CLOUD:
        gcp.upload_dir(config.path_b_prepared(run), f"path_b_prepared/{run}")
        rep["source"], rep["prepared"] = gcp.uri(f"path_b/{run}"), gcp.uri(f"path_b_prepared/{run}")
    _rep(run, "prepare_b.json", rep)
    if not rep["count_ok"]:
        raise RuntimeError(f"Parquet B incomplete: {rep['unique_keys']} keys, expected {expected}")
    return rep


def stage_clean_reconcile(run, items_per_leaf=1):
    """Before seeding anything: A vs prepared B must agree exactly."""
    r = reconcile.reconcile(reconcile.load(config.path_a()), reconcile.load(config.path_b_prepared(run)), items_per_leaf)
    reconcile.write(r, config.reports(run), "clean")
    return r["metrics"]


def stage_trial(run, seed, n=100, items_per_leaf=1, oracle=True):
    """One seeded-defect trial: inject -> prepare -> reconcile -> (oracle) -> score."""
    rep_dir = config.reports(run) / f"trial_{seed}"
    rep_dir.mkdir(parents=True, exist_ok=True)
    faulty = config.LAKE / "faulty_b" / run / f"seed_{seed}"
    ledger = inject.inject(config.path_b_prepared(run), faulty, n, seed)
    prep = prepare.prepare(faulty, Path(str(faulty) + "_prepared"))
    r = reconcile.reconcile(reconcile.load(config.path_a()), reconcile.load(Path(str(faulty) + "_prepared")), items_per_leaf)
    reconcile.write(r, rep_dir)
    score = evaluate.score_ledger(ledger, r["discrepancies"], prep)
    out = {"seed": seed, "crosscheck": r["metrics"], "score": score}
    if oracle:
        om = run_oracle(config.path_a(), Path(str(faulty) + "_prepared"), rep_dir)
        orows = evaluate.read_discrepancies(rep_dir / "full_diff_discrepancies")
        out["oracle"] = om
        out["vs_oracle"] = evaluate.compare_to_oracle(r["discrepancies"], orows)
    _rep(run, f"trial_{seed}/summary.json", out)
    return out


def stage_leaf_sweep(run, seed=0, sizes=(1, 5, 10, 25, 50)):
    """Same faulty snapshot, different leaf sizes: how the detailed-comparison count moves."""
    faulty = Path(str(config.LAKE / "faulty_b" / run / f"seed_{seed}") + "_prepared")
    a, b = reconcile.load(config.path_a()), reconcile.load(faulty)
    rows = []
    for ipl in sizes:
        m = reconcile.reconcile(a, b, ipl)["metrics"]
        rows.append({k: m[k] for k in ("items_per_leaf", "leaves_a", "suspicious_leaves", "detailed_keys",
                                       "full_diff_keys", "reduction_x", "discrepancies", "seconds")})
    return _rep(run, "leaf_sweep.json", rows)


def stage_report(run, seeds):
    trials = [json.loads((config.reports(run) / f"trial_{s}" / "summary.json").read_text()) for s in seeds]
    seeded = sum(t["score"]["seeded"] for t in trials)
    agg = {
        "trials": len(trials), "seeded_total": seeded,
        "detected_by_reconciliation": sum(t["score"]["detected_by_reconciliation"] for t in trials),
        "detected_end_to_end": sum(t["score"]["detected_end_to_end"] for t in trials),
        "false_positive_rows": sum(t["score"]["false_positive_rows"] for t in trials),
        "identical_to_spark_oracle": all(t.get("vs_oracle", {}).get("identical", False) for t in trials),
        "per_trial": [{"seed": t["seed"], "recon": t["score"]["detected_by_reconciliation"],
                       "e2e": t["score"]["detected_end_to_end"], "fp": t["score"]["false_positive_rows"],
                       "suspicious_leaves": t["crosscheck"]["suspicious_leaves"],
                       "detailed_keys": t["crosscheck"]["detailed_keys"], "full_diff_keys": t["crosscheck"]["full_diff_keys"],
                       "reduction_x": t["crosscheck"]["reduction_x"], "crosscheck_s": t["crosscheck"]["seconds"],
                       "spark_s": t.get("oracle", {}).get("seconds"), "oracle_agree": t.get("vs_oracle", {}).get("identical")}
                      for t in trials],
        "per_type": {},
    }
    for t in trials:
        for typ, c in t["score"]["per_type"].items():
            d = agg["per_type"].setdefault(typ, {"seeded": 0, "detected_by_reconciliation": 0, "detected_end_to_end": 0})
            for k in d:
                d[k] += c[k]
    return _rep(run, "benchmark.json", agg)


def run_oracle(a, b, out_dir):
    """Run the Spark full diff: on Dataproc Serverless when CC_DATAPROC=1, else on local Spark."""
    if config.DATAPROC:
        return run_oracle_dataproc(b, out_dir)
    subprocess.check_call([sys.executable, "-m", "crosscheck.full_diff_spark", "--a", str(a), "--b", str(b),
                           "--out", str(out_dir)], stdout=subprocess.DEVNULL)
    return json.loads((Path(out_dir) / "full_diff_metrics.json").read_text())


def run_oracle_dataproc(b, out_dir):
    """Upload faulty B, submit full_diff_spark.py as a Dataproc Serverless batch that reads
    Parquet A straight from BigQuery's export in GCS, then pull the results back."""
    from crosscheck import gcp
    run, name = Path(b).parent.name, Path(out_dir).name
    b_prefix, out_prefix = f"faulty_b/{run}/{Path(b).name}", f"reports/{run}/{name}"
    gcp.upload_dir(Path(b), b_prefix)
    gcp.delete_prefix(out_prefix)
    code = gcp.upload_file(Path(__file__).with_name("full_diff_spark.py"), "code")
    batch = f"cc-{run}-{name}-{int(time.time())}".replace("_", "-").lower()
    subprocess.check_call([config.GCLOUD, "dataproc", "batches", "submit", "pyspark", code,
                           f"--region={config.GCP_REGION}", f"--batch={batch}", "--version=2.2",
                           f"--deps-bucket=gs://{config.BUCKET}",
                           "--properties=spark.driver.cores=4,spark.executor.cores=4,spark.executor.instances=2,"
                           "spark.dynamicAllocation.maxExecutors=2",
                           *([f"--project={config.GCP_PROJECT}"] if config.GCP_PROJECT else []),
                           "--", "--a", gcp.uri("path_a/latest"), "--b", gcp.uri(b_prefix),
                           "--out", gcp.uri(out_prefix), "--master", "cluster"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    gcp.download_prefix(f"{out_prefix}/full_diff_discrepancies", Path(out_dir) / "full_diff_discrepancies")
    tmp = Path(out_dir) / "_metrics"
    gcp.download_prefix(f"{out_prefix}/full_diff_metrics", tmp)
    m = json.loads(next(tmp.glob("part-*")).read_text())
    m["dataproc_batch"] = batch
    (Path(out_dir) / "full_diff_metrics.json").write_text(json.dumps(m, indent=2))
    import shutil
    shutil.rmtree(tmp)
    return m


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("stage", choices=["path_a", "path_b", "prepare_b", "clean", "trial", "all"])
    ap.add_argument("--run", default="run_001")
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--crash-after-batches", type=int)
    ap.add_argument("--items-per-leaf", type=int, default=1)
    a = ap.parse_args(argv)
    if a.stage in ("path_a", "all"):
        print(json.dumps(stage_path_a(a.run))[:400])
    if a.stage in ("path_b", "all"):
        print(json.dumps(stage_path_b(a.run, crash_after_batches=a.crash_after_batches))[:800])
    if a.stage in ("prepare_b", "all"):
        r = stage_prepare_b(a.run)
        print({k: v for k, v in r.items() if not isinstance(v, (list, dict))})
    if a.stage in ("clean", "all"):
        print(json.dumps(stage_clean_reconcile(a.run, a.items_per_leaf)))
    if a.stage in ("trial", "all"):
        t = stage_trial(a.run, a.seed, items_per_leaf=a.items_per_leaf)
        print(json.dumps({k: v for k, v in t.items() if k != "score"} | {"score": {k: v for k, v in t["score"].items() if k != "missed"}}, indent=1))


if __name__ == "__main__":
    main()
