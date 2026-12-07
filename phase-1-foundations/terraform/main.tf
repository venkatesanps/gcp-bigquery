terraform {
  required_version = ">= 1.6"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 6.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

data "google_project" "this" {
  project_id = var.project_id
}

locals {
  apis = [
    "bigquery.googleapis.com",
    "bigquerystorage.googleapis.com",
    "storage.googleapis.com",
    "iam.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "compute.googleapis.com", # Dataflow workers and Spark batches run on Compute Engine
    "pubsub.googleapis.com",
    "dataflow.googleapis.com",
    "dataproc.googleapis.com",
    "cloudkms.googleapis.com",
    "dataplex.googleapis.com",
    "datalineage.googleapis.com", # automatic lineage for BigQuery, Spark and Airflow jobs
    "dlp.googleapis.com",         # Sensitive Data Protection
    "logging.googleapis.com",
    "datacatalog.googleapis.com",
    "bigquerydatapolicy.googleapis.com",
    "cloudbuild.googleapis.com",
    "artifactregistry.googleapis.com",
    "billingbudgets.googleapis.com",
  ]
  labels = {
    env     = var.env
    purpose = "gcp-learning-path"
  }
}

# ---------------------------------------------------------------------------
# APIs used across all five phases. Enabling an API costs nothing.
# ---------------------------------------------------------------------------
resource "google_project_service" "apis" {
  for_each           = toset(local.apis)
  service            = each.key
  disable_on_destroy = false
}

# ---------------------------------------------------------------------------
# Landing bucket: uniform access, no public access, lifecycle to cheaper class
# ---------------------------------------------------------------------------
resource "google_storage_bucket" "raw" {
  name                        = "${var.project_id}-${var.env}-raw"
  location                    = var.location
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true # lab only: lets terraform destroy delete objects
  labels                      = local.labels

  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  lifecycle_rule {
    condition {
      age = 365
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.apis]
}

# ---------------------------------------------------------------------------
# BigQuery datasets: raw (landing) and curated (modeled)
# ---------------------------------------------------------------------------
resource "google_bigquery_dataset" "raw" {
  dataset_id                 = "${var.env}_raw"
  location                   = var.location
  description                = "Landing zone: data as received"
  delete_contents_on_destroy = true
  labels                     = local.labels
  depends_on                 = [google_project_service.apis]
}

resource "google_bigquery_dataset" "curated" {
  dataset_id                 = "${var.env}_curated"
  location                   = var.location
  description                = "Modeled, reconciled data for consumers"
  delete_contents_on_destroy = true
  labels                     = local.labels
  depends_on                 = [google_project_service.apis]
}

# ---------------------------------------------------------------------------
# Pipeline service account with least privilege:
#   - read objects in the raw bucket
#   - read the raw dataset, write the curated dataset
#   - run BigQuery jobs in this project
# ---------------------------------------------------------------------------
resource "google_service_account" "pipeline" {
  account_id   = "pipeline-${var.env}"
  display_name = "Pipeline runner (${var.env})"
}

resource "google_storage_bucket_iam_member" "pipeline_raw_reader" {
  bucket = google_storage_bucket.raw.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_bigquery_dataset_iam_member" "pipeline_raw_viewer" {
  dataset_id = google_bigquery_dataset.raw.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_bigquery_dataset_iam_member" "pipeline_curated_editor" {
  dataset_id = google_bigquery_dataset.curated.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_project_iam_member" "pipeline_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.pipeline.email}"
}

# Lets YOU impersonate the pipeline SA for testing (no key files).
resource "google_service_account_iam_member" "me_can_impersonate" {
  count              = var.my_email == "" ? 0 : 1
  service_account_id = google_service_account.pipeline.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "user:${var.my_email}"
}

# ---------------------------------------------------------------------------
# Optional budget alert (needs Billing Account Administrator or Costs Manager)
# ---------------------------------------------------------------------------
resource "google_billing_budget" "lab" {
  count           = var.billing_account == "" ? 0 : 1
  billing_account = var.billing_account
  display_name    = "gcp-learning-path-${var.env}"

  budget_filter {
    projects = ["projects/${data.google_project.this.number}"]
  }

  amount {
    specified_amount {
      currency_code = "USD"
      units         = tostring(var.budget_usd)
    }
  }

  threshold_rules {
    threshold_percent = 0.5
  }
  threshold_rules {
    threshold_percent = 0.9
  }
  threshold_rules {
    threshold_percent = 1.0
  }

  depends_on = [google_project_service.apis]
}
