#!/usr/bin/env bash
# Lab 4.5 — VPC Service Controls in DRY-RUN mode.
# REQUIRES an organization (Cloud Identity or Workspace domain) and the
# Access Context Manager Admin role at the org level. A Gmail-only account cannot
# run this; read the script and the NOTES section instead.
#
# Dry run logs what WOULD be blocked without blocking anything: the safe way to
# roll out a perimeter in a bank.
#
# Usage: ./05_vpc_sc_dry_run.sh <ORG_ID> <OUTSIDE_PROJECT_ID>
#   OUTSIDE_PROJECT_ID: a second project of yours, NOT in the perimeter
set -euo pipefail

ORG_ID="${1:?usage: 05_vpc_sc_dry_run.sh <ORG_ID> <OUTSIDE_PROJECT_ID>}"
OUTSIDE="${2:?usage: 05_vpc_sc_dry_run.sh <ORG_ID> <OUTSIDE_PROJECT_ID>}"
PROJECT="$(gcloud config get-value project 2>/dev/null)"
PROJECT_NUMBER="$(gcloud projects describe "${PROJECT}" --format='value(projectNumber)')"

echo ">> Find or create the org's access policy"
POLICY="$(gcloud access-context-manager policies list --organization="${ORG_ID}" --format='value(name)' | head -1)"
if [[ -z "${POLICY}" ]]; then
  gcloud access-context-manager policies create --organization="${ORG_ID}" --title="org-policy"
  POLICY="$(gcloud access-context-manager policies list --organization="${ORG_ID}" --format='value(name)' | head -1)"
fi
echo "   policy: ${POLICY}"

echo ">> Create a DRY-RUN perimeter around the lab project for BigQuery and Cloud Storage"
gcloud access-context-manager perimeters dry-run create lab_data_perimeter \
  --policy="${POLICY}" \
  --perimeter-title="lab data perimeter" \
  --perimeter-type=regular \
  --perimeter-resources="projects/${PROJECT_NUMBER}" \
  --perimeter-restricted-services="bigquery.googleapis.com,storage.googleapis.com"

echo ">> Trigger a would-be violation: copy a table to a project OUTSIDE the perimeter"
bq mk --dataset --location=US "${OUTSIDE}:exfil_test" 2>/dev/null || true
bq cp -f "${PROJECT}:dev_curated.customer_pii" "${OUTSIDE}:exfil_test.customer_pii_copy" || true
echo "   (dry run: the copy still succeeds, but a violation is logged)"

echo ">> Wait a minute, then read the dry-run violation logs:"
cat <<EOF
gcloud logging read \\
  'protoPayload.metadata.@type="type.googleapis.com/google.cloud.audit.VpcServiceControlAuditMetadata" AND protoPayload.metadata.dryRun=true' \\
  --project=${PROJECT} --freshness=1h --limit=5 --format=json
EOF

echo ">> Clean up when done:"
echo "   bq rm -r -f -d ${OUTSIDE}:exfil_test"
echo "   gcloud access-context-manager perimeters dry-run delete lab_data_perimeter --policy=${POLICY}"
