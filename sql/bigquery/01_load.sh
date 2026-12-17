# Cloud version of Path A, step 1-2 (not executed here: needs a GCP project + billing).
BUCKET=gs://YOUR-BUCKET
gcloud storage cp data/raw/sales_train_evaluation.csv data/raw/calendar.csv $BUCKET/raw/
bq mk --dataset crosscheck
bq load --source_format=CSV --autodetect --skip_leading_rows=1 crosscheck.raw_sales    $BUCKET/raw/sales_train_evaluation.csv
bq load --source_format=CSV --autodetect --skip_leading_rows=1 crosscheck.raw_calendar $BUCKET/raw/calendar.csv
