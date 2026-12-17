"""PySpark full-diff oracle (the reference CROSSCHECK is graded against).

Locally this runs on Spark local[*]. On GCP the same file is submitted with
    gcloud dataproc jobs submit pyspark crosscheck/full_diff_spark.py --cluster=... -- \
        --a gs://BUCKET/path_a/latest --b gs://BUCKET/path_b_prepared/RUN --out gs://BUCKET/reports/RUN
Classification rules match reconcile.classify exactly, so outputs are comparable.
"""
import argparse
import json
import time


def full_diff(spark, a_path: str, b_path: str):
    from pyspark.sql import functions as F

    def side(path, tag):
        df = spark.read.parquet(path).select(
            F.col("item_id").cast("string").alias("item_id"),
            F.col("store_id").cast("string").alias("store_id"),
            F.date_format(F.to_date(F.col("sales_date")), "yyyy-MM-dd").alias("sales_date"),
            F.coalesce(F.col("units_sold").cast("bigint").cast("string"), F.lit("∅")).alias("u"))
        # collapse to one row per key so duplicate keys cannot multiply the join
        return df.groupBy("item_id", "store_id", "sales_date").agg(
            F.count(F.lit(1)).alias(f"n_{tag}"),
            F.concat_ws(",", F.sort_array(F.collect_list("u"))).alias(f"units_{tag}"))

    a, b = side(a_path, "a"), side(b_path, "b")
    j = a.join(b, ["item_id", "store_id", "sales_date"], "full_outer")
    typ = (F.when(F.col("n_a").isNull(), "EXTRA_IN_B")
            .when(F.col("n_b").isNull(), "MISSING_IN_B")
            .when(F.col("n_a") > 1, "DUPLICATE_KEY_A")
            .when(F.col("n_b") > 1, "DUPLICATE_KEY_B")
            .when(F.col("units_a") != F.col("units_b"), "VALUE_MISMATCH"))
    j = j.withColumn("type", typ)
    return j


def run(a_path, b_path, out, master="local[*]") -> dict:
    """master="cluster" means: leave the master to whatever submitted the job (Dataproc)."""
    from pyspark.sql import SparkSession
    b = SparkSession.builder.appName("crosscheck-full-diff").config("spark.sql.shuffle.partitions", "16")
    if master != "cluster":
        b = b.master(master).config("spark.ui.enabled", "false").config("spark.driver.memory", "3g")
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    t0 = time.perf_counter()
    try:
        j = full_diff(spark, a_path, b_path).cache()
        keys_compared = j.count()
        disc = j.where("type IS NOT NULL").select("item_id", "store_id", "sales_date", "type", "units_a", "units_b")
        disc.coalesce(1).write.mode("overwrite").parquet(f"{out}/full_diff_discrepancies")
        by_type = {r["type"]: r["count"] for r in disc.groupBy("type").count().collect()}
        m = {"keys_compared": keys_compared, "discrepancies": sum(by_type.values()), "by_type": by_type,
             "seconds": round(time.perf_counter() - t0, 2), "master": master}
        if out.startswith("gs://"):
            # plain open() cannot write to GCS, so let Spark write the metrics next to the results
            spark.createDataFrame([(json.dumps(m),)], ["value"]).coalesce(1) \
                .write.mode("overwrite").text(f"{out}/full_diff_metrics")
    finally:
        spark.stop()
    if not out.startswith("gs://"):
        with open(f"{out}/full_diff_metrics.json", "w") as f:
            json.dump(m, f, indent=2)
    return m


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--a", required=True)
    ap.add_argument("--b", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--master", default="local[*]")
    x = ap.parse_args(argv)
    print(json.dumps(run(x.a, x.b, x.out, x.master), indent=2))


if __name__ == "__main__":
    main()
