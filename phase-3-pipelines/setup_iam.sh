#!/usr/bin/env bash
# Extra roles the pipeline service account needs for Phase 3, plus networking
# for workers with no public IPs. Run once after Phase 1's terraform apply.
set -euo pipefail

PROJECT="$(gcloud config get-value project 2>/dev/null)"
REGION="${REGION:-us-central1}"
SA="pipeline-dev@${PROJECT}.iam.gserviceaccount.com"
BUCKET="${PROJECT}-dev-raw"

grant() {
  gcloud projects add-iam-policy-binding "${PROJECT}" \
    --member="serviceAccount:${SA}" --role="$1" --condition=None --quiet >/dev/null
  echo "  granted $1"
}

echo ">> Project roles for ${SA}"
grant roles/dataflow.worker          # run as a Dataflow worker
grant roles/dataproc.worker          # run serverless Spark batches
grant roles/bigquery.readSessionUser # Storage Read API (Spark connector, Beam reads)

echo ">> The pipeline writes temp/staging files to the bucket"
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
  --member="serviceAccount:${SA}" --role=roles/storage.objectAdmin >/dev/null
echo "  granted storage.objectAdmin on gs://${BUCKET}"

echo ">> Raw dataset: Dataflow writes clean rows and dead letters there"
bq add-iam-policy-binding --member="serviceAccount:${SA}" \
  --role=roles/bigquery.dataEditor "${PROJECT}:dev_raw" >/dev/null 2>&1 || \
  echo "  (bq dataset binding not supported by your bq version: grant BigQuery Data Editor on dev_raw in the console)"

echo ">> Private Google Access on the default subnet (workers without external IPs)"
gcloud compute networks subnets update default --region="${REGION}" --enable-private-ip-google-access

echo "Done."
