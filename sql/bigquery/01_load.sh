# Path A load step by hand. path_a_warehouse.run_bigquery() does the same thing through the Python client
# when CC_GCS_BUCKET is set. Create the dataset in the bucket's region so EXPORT DATA can write there.
BUCKET=gs://YOUR-BUCKET
gcloud storage cp data/raw/sales_train_evaluation.csv data/raw/calendar.csv $BUCKET/raw/
bq mk --location=us-central1 --dataset crosscheck
bq load --source_format=CSV --autodetect --skip_leading_rows=1 crosscheck.raw_sales    $BUCKET/raw/sales_train_evaluation.csv
bq load --source_format=CSV --autodetect --skip_leading_rows=1 crosscheck.raw_calendar $BUCKET/raw/calendar.csv
