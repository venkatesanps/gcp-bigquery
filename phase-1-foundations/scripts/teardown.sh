#!/usr/bin/env bash
# Remove lab resources. Two levels:
#   ./teardown.sh             -> terraform destroy (keeps the project)
#   ./teardown.sh --project   -> also shuts down the whole project (30-day recovery window)
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
cd "${HERE}/../terraform"
terraform destroy

if [[ "${1:-}" == "--project" ]]; then
  PROJECT_ID="$(gcloud config get-value project)"
  read -r -p "Shut down project ${PROJECT_ID}? Type the project ID to confirm: " CONFIRM
  if [[ "${CONFIRM}" == "${PROJECT_ID}" ]]; then
    gcloud projects delete "${PROJECT_ID}"
  else
    echo "Not deleted."
  fi
fi
