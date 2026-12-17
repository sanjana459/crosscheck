"""Airflow orchestration for CROSSCHECK (TaskFlow API, Airflow 2.10).

path_a ─┐
        ├─> prepare_b ─> clean_reconcile ─> trial[seed] x N ─> leaf_sweep ─> report
path_b ─┘
"""
import pendulum
from airflow.decorators import dag, task

SEEDS = [0, 1, 2, 3, 4]


@dag(dag_id="crosscheck", schedule=None, start_date=pendulum.datetime(2026, 1, 1), catchup=False,
     params={"run": "run_001", "crash_after_batches": 5}, tags=["crosscheck"],
     default_args={"retries": 0})
def crosscheck():
    @task
    def path_a(params=None):
        from crosscheck import pipeline
        r = pipeline.stage_path_a(params["run"])
        return {"fact_rows": r["fact_rows"], "ok": r["ok"]}

    @task(execution_timeout=pendulum.duration(hours=2))
    def path_b(params=None):
        from crosscheck import pipeline
        r = pipeline.stage_path_b(params["run"], crash_after_batches=params["crash_after_batches"])
        return {"sent": r["producer"]["sent"], "crash": bool(r["consumer_crash"]), "files": r["parquet_files"]}

    @task
    def prepare_b(a, b, params=None):
        from crosscheck import pipeline
        r = pipeline.stage_prepare_b(params["run"])      # raises if Parquet B is incomplete
        return {"unique_keys": r["unique_keys"], "exact_dups_removed": r["exact_duplicate_rows_removed"],
                "conflicts": len(r["conflicting_keys"])}

    @task
    def clean_reconcile(_, params=None):
        from crosscheck import pipeline
        m = pipeline.stage_clean_reconcile(params["run"])
        if not m["roots_equal"]:
            raise ValueError(f"clean snapshots disagree: {m}")
        return m

    @task(max_active_tis_per_dag=1)
    def trial(seed, _, params=None):
        from crosscheck import pipeline
        t = pipeline.stage_trial(params["run"], seed)
        return {"seed": seed, "detected": t["score"]["detected_end_to_end"], "oracle_identical": t["vs_oracle"]["identical"]}

    @task
    def leaf_sweep(_, params=None):
        from crosscheck import pipeline
        return pipeline.stage_leaf_sweep(params["run"])

    @task
    def report(_, params=None):
        from crosscheck import pipeline
        return pipeline.stage_report(params["run"], SEEDS)

    clean = clean_reconcile(prepare_b(path_a(), path_b()))
    trials = trial.partial(_=clean).expand(seed=SEEDS)
    report(leaf_sweep(trials))


crosscheck()
