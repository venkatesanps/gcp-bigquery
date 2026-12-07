#!/usr/bin/env bash
# Lab 4.2 — Row-level security: the analyst sees only Texas customers.
# Row access policies are SQL DDL; the grantee list is the only place that names people.
set -euo pipefail

PROJECT="$(gcloud config get-value project 2>/dev/null)"
ANALYST="analyst-dev@${PROJECT}.iam.gserviceaccount.com"
ME="$(gcloud config get-value account 2>/dev/null)"

bq query --use_legacy_sql=false "
CREATE OR REPLACE ROW ACCESS POLICY analyst_tx_only
ON dev_curated.customer_pii
GRANT TO ('serviceAccount:${ANALYST}')
FILTER USING (state = 'TX');

-- Once any row access policy exists, principals not named in a policy see NO rows.
-- So the data owner needs a policy too, here one that shows everything.
CREATE OR REPLACE ROW ACCESS POLICY owner_all_rows
ON dev_curated.customer_pii
GRANT TO ('user:${ME}')
FILTER USING (TRUE);
"

echo ">> Policies on the table:"
bq ls --row_access_policies "${PROJECT}:dev_curated.customer_pii" 2>/dev/null || \
  bq query --use_legacy_sql=false \
    "SELECT * FROM dev_curated.INFORMATION_SCHEMA.ROW_ACCESS_POLICIES WHERE table_name = 'customer_pii'"
