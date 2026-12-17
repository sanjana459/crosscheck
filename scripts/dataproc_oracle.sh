#!/usr/bin/env bash
# Run the Spark full-diff oracle on Dataproc Serverless, one batch per seeded trial.
#
#   PROJECT=my-project BUCKET=gs://my-bucket scripts/dataproc_oracle.sh 0 1 2 3 4
#
# Expects the bucket to hold path_a/latest/, faulty_b/seed_N_prepared/ and
# code/full_diff_spark.py (see the README). Results land in reports/trial_N/.
set -euo pipefail

: "${PROJECT:?set PROJECT}"
: "${BUCKET:?set BUCKET}"
REGION="${REGION:-us-central1}"
GCLOUD="${GCLOUD:-gcloud}"
seeds=("${@:-0}")

for s in "${seeds[@]}"; do
  id="crosscheck-oracle-seed${s}-$(date +%H%M%S)"
  echo "submitting $id"
  "$GCLOUD" dataproc batches submit pyspark "$BUCKET/code/full_diff_spark.py" \
    --project="$PROJECT" --region="$REGION" --batch="$id" --version=2.2 \
    --deps-bucket="$BUCKET" \
    --properties=spark.driver.cores=4,spark.executor.cores=4,spark.executor.instances=2,spark.dynamicAllocation.maxExecutors=2 \
    -- --a "$BUCKET/path_a/latest" --b "$BUCKET/faulty_b/seed_${s}_prepared" \
       --out "$BUCKET/reports/trial_${s}" --master cluster
done
