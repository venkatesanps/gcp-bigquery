#!/usr/bin/env bash
# Lab 4.3 — Run the same queries as you and as the analyst, and compare.
# Impersonation: CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT makes gcloud and bq act as the SA.
set -uo pipefail

PROJECT="$(gcloud config get-value project 2>/dev/null)"
ANALYST="analyst-dev@${PROJECT}.iam.gserviceaccount.com"

run_as_me()      { bq query --use_legacy_sql=false --format=pretty "$1"; }
run_as_analyst() { CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT="${ANALYST}" bq query --use_legacy_sql=false --format=pretty "$1"; }

Q_PII="SELECT customer_id, state, ssn, email, phone FROM dev_curated.customer_pii ORDER BY customer_id LIMIT 3"
Q_ROWS="SELECT state, COUNT(*) AS customers FROM dev_curated.customer_pii GROUP BY state ORDER BY state"
Q_BASE="SELECT COUNT(*) AS n FROM dev_curated.card_txn WHERE DATE(txn_ts) = '2026-03-15'"
Q_VIEW="SELECT state, SUM(total_usd) AS total_usd FROM dev_shared.v_daily_state_spend WHERE txn_date = '2026-03-15' GROUP BY state ORDER BY state"

echo "=== 1. Column security: clear text for you, masked/hashed for the analyst ==="
echo "--- you";      run_as_me "${Q_PII}"
echo "--- analyst";  run_as_analyst "${Q_PII}"

echo "=== 2. Row security: you see every state, the analyst only TX ==="
echo "--- you";      run_as_me "${Q_ROWS}"
echo "--- analyst";  run_as_analyst "${Q_ROWS}"

echo "=== 3. Authorized view: analyst cannot read card_txn, but can read the view built on it ==="
echo "--- analyst on base table (expect Access Denied)"; run_as_analyst "${Q_BASE}" || true
echo "--- analyst on view";                             run_as_analyst "${Q_VIEW}"
