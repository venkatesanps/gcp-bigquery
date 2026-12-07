#!/usr/bin/env bash
# Prove the pipeline SA can do exactly what it should, and nothing more.
# Run after `terraform apply` with my_email set.
set -uo pipefail

PROJECT_ID="$(gcloud config get-value project 2>/dev/null)"
ENV="${ENV:-dev}"
SA="pipeline-${ENV}@${PROJECT_ID}.iam.gserviceaccount.com"
# The CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT variable makes gcloud AND the SDK's bq run as the SA.
IMP="CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT=${SA}"

pass() { echo "  PASS: $*"; }
fail() { echo "  FAIL: $*"; }

echo ">> 1. SA can create a table in ${ENV}_curated (expected: allowed)"
if env "${IMP}" bq query --use_legacy_sql=false \
  "CREATE OR REPLACE TABLE \`${PROJECT_ID}.${ENV}_curated.sa_probe\` AS SELECT 1 AS ok" >/dev/null 2>&1; then
  pass "write to curated allowed"
else
  fail "write to curated was denied"
fi

echo ">> 2. SA cannot create a table in ${ENV}_raw (expected: denied)"
if env "${IMP}" bq query --use_legacy_sql=false \
  "CREATE OR REPLACE TABLE \`${PROJECT_ID}.${ENV}_raw.sa_probe\` AS SELECT 1 AS ok" >/dev/null 2>&1; then
  fail "write to raw was allowed (too much privilege)"
else
  pass "write to raw denied"
fi

echo ">> 3. SA cannot write to the raw bucket (expected: denied)"
echo probe > /tmp/probe.txt
if gcloud storage cp /tmp/probe.txt "gs://${PROJECT_ID}-${ENV}-raw/probe.txt" \
  --impersonate-service-account="${SA}" >/dev/null 2>&1; then
  fail "upload to raw bucket was allowed"
else
  pass "upload to raw bucket denied"
fi

echo ">> Cleaning up probe table"
bq rm -f -t "${PROJECT_ID}:${ENV}_curated.sa_probe" >/dev/null 2>&1 || true
