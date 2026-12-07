#!/usr/bin/env bash
# Create a lab project, link billing, and point gcloud at it.
# Usage: ./setup_project.sh <new-project-id> <billing-account-id>
# Find your billing account ID with: gcloud billing accounts list
set -euo pipefail

PROJECT_ID="${1:?usage: setup_project.sh <project-id> <billing-account-id>}"
BILLING_ACCOUNT="${2:?usage: setup_project.sh <project-id> <billing-account-id>}"

echo ">> Creating project ${PROJECT_ID}"
gcloud projects create "${PROJECT_ID}" --name="gcp-learning-path" --labels=purpose=gcp-learning-path

echo ">> Linking billing account"
gcloud billing projects link "${PROJECT_ID}" --billing-account="${BILLING_ACCOUNT}"

echo ">> Setting gcloud defaults"
gcloud config set project "${PROJECT_ID}"
gcloud config set compute/region us-central1

echo ">> Enabling the APIs Terraform needs to bootstrap"
gcloud services enable cloudresourcemanager.googleapis.com serviceusage.googleapis.com iam.googleapis.com

echo ">> Application Default Credentials for Terraform and Python SDKs"
echo "   Run this once if you are not in Cloud Shell:  gcloud auth application-default login"

echo "Done. Next: cd ../terraform && cp terraform.tfvars.example terraform.tfvars"
