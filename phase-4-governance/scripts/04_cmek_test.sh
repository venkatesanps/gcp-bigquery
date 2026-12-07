#!/usr/bin/env bash
# Lab 4.4 — CMEK: create a table in the CMEK dataset, disable the key version,
# watch queries fail, re-enable it.
# Never DESTROY a key version in this lab: destroyed data cannot be recovered.
set -uo pipefail

PROJECT="$(gcloud config get-value project 2>/dev/null)"
KEYRING="lab-dev"; KEY="bq-dev"; LOC="us"

echo ">> Create a table in dev_secure (inherits the dataset's default key)"
bq query --use_legacy_sql=false "
CREATE OR REPLACE TABLE dev_secure.card_txn_march AS
SELECT * FROM dev_curated.card_txn
WHERE DATE(txn_ts) BETWEEN '2026-03-01' AND '2026-03-31'"

echo ">> Show the table's encryption configuration"
bq show --format=prettyjson "${PROJECT}:dev_secure.card_txn_march" | grep -A2 encryptionConfiguration

VERSION="$(gcloud kms keys describe "${KEY}" --keyring="${KEYRING}" --location="${LOC}" \
  --format='value(primary.name)' | awk -F/ '{print $NF}')"
echo ">> Primary key version is ${VERSION}. Disabling it."
gcloud kms keys versions disable "${VERSION}" --key="${KEY}" --keyring="${KEYRING}" --location="${LOC}"

echo ">> Query now (may take a few minutes to take effect; rerun if it still succeeds)"
sleep 60
bq query --use_legacy_sql=false "SELECT COUNT(*) FROM dev_secure.card_txn_march" || \
  echo "   -> failed as expected: BigQuery cannot decrypt the data"

echo ">> Re-enabling key version ${VERSION}"
gcloud kms keys versions enable "${VERSION}" --key="${KEY}" --keyring="${KEYRING}" --location="${LOC}"
echo "Wait a few minutes, then the query works again."
