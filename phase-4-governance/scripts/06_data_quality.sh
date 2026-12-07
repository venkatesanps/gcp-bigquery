#!/usr/bin/env bash
# Lab 4.6 — Run the Terraform-defined data quality scan and a data profile scan,
# then break the data and watch the score drop.
set -euo pipefail

PROJECT="$(gcloud config get-value project 2>/dev/null)"
REGION="${REGION:-us-central1}"
SCAN="card-txn-dq-dev"
TABLE="//bigquery.googleapis.com/projects/${PROJECT}/datasets/dev_curated/tables/card_txn"

echo ">> Run the data quality scan"
gcloud dataplex datascans run "${SCAN}" --location="${REGION}"
echo "   Results: console > BigQuery > card_txn > Data quality tab (or Knowledge Catalog > Data profiling & quality)"
echo "   CLI: gcloud dataplex datascans jobs list --datascan=${SCAN} --location=${REGION}"

echo ">> Create and run a one-off data profile scan (column stats, null %, top values)"
gcloud dataplex datascans create data-profile card-txn-profile-dev \
  --location="${REGION}" \
  --data-source-resource="${TABLE}" \
  --row-filter="DATE(txn_ts) BETWEEN '2026-03-01' AND '2026-03-31'" \
  --sampling-percent=10 \
  --on-demand 2>/dev/null || echo "   (profile scan already exists)"
gcloud dataplex datascans run card-txn-profile-dev --location="${REGION}"

cat <<'EOF'

>> Now break the data, then rerun the quality scan:

bq query --use_legacy_sql=false "
UPDATE dev_curated.card_txn
SET status = 'UNKNOWN', state = 'Texas'
WHERE DATE(txn_ts) = '2026-03-10' AND MOD(ABS(FARM_FINGERPRINT(txn_id)), 50) = 0"

gcloud dataplex datascans run card-txn-dq-dev --location=us-central1

Which rules fail, and by how much? Then put the data back with time travel
(lab 2.6 Part B) or rerun lab 2.1.
EOF
