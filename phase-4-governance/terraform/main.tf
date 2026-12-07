# Phase 4 — governance and security controls, as a bank would codify them.
# Builds on Phase 1 (project, dev_curated dataset, pipeline SA).
#
#   1. Policy tag taxonomy (column-level security) + masking policies
#   2. A synthetic PII table whose columns carry the tags
#   3. An "analyst" service account to test access as someone else
#   4. CMEK: a KMS key and a dataset encrypted with it
#   5. Authorized view in a shared dataset
#   6. Audit log sink to BigQuery
#   7. Data quality scan on card_txn (Knowledge Catalog / Dataplex)

terraform {
  required_version = ">= 1.6"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 6.0"
    }
    google-beta = {
      source  = "hashicorp/google-beta"
      version = ">= 6.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

provider "google-beta" {
  project = var.project_id
  region  = var.region
}

data "google_project" "this" {
  project_id = var.project_id
}

locals {
  bq_location   = "US" # datasets
  kms_location  = "us" # KMS keys, policy tag taxonomies and data policies for US multi-region data
  curated       = "${var.env}_curated"
  analyst_email = google_service_account.analyst.email
}

# ---------------------------------------------------------------------------
# 1. Taxonomy and policy tags
#    pii_high   -> ssn            (only the fine-grained readers see it; others get masked)
#    pii_medium -> email, phone   (analysts get a SHA-256 hash: joinable, not readable)
# ---------------------------------------------------------------------------
resource "google_data_catalog_taxonomy" "pii" {
  region                 = local.kms_location
  display_name           = "pii-${var.env}"
  description            = "Classification for personal data"
  activated_policy_types = ["FINE_GRAINED_ACCESS_CONTROL"]
}

resource "google_data_catalog_policy_tag" "pii_high" {
  taxonomy     = google_data_catalog_taxonomy.pii.id
  display_name = "pii_high"
  description  = "Government identifiers. Masked for everyone except approved readers."
}

resource "google_data_catalog_policy_tag" "pii_medium" {
  taxonomy     = google_data_catalog_taxonomy.pii.id
  display_name = "pii_medium"
  description  = "Contact details. Hashed for analysts."
}

# Who may read the clear values: you (for the lab) and nobody else.
resource "google_data_catalog_policy_tag_iam_member" "high_reader_me" {
  count      = var.my_email == "" ? 0 : 1
  policy_tag = google_data_catalog_policy_tag.pii_high.name
  role       = "roles/datacatalog.categoryFineGrainedReader"
  member     = "user:${var.my_email}"
}

resource "google_data_catalog_policy_tag_iam_member" "medium_reader_me" {
  count      = var.my_email == "" ? 0 : 1
  policy_tag = google_data_catalog_policy_tag.pii_medium.name
  role       = "roles/datacatalog.categoryFineGrainedReader"
  member     = "user:${var.my_email}"
}

# Masking: what everyone else sees instead of an access-denied error.
resource "google_bigquery_datapolicy_data_policy" "mask_ssn" {
  location         = local.kms_location
  data_policy_id   = "mask_ssn_${var.env}"
  policy_tag       = google_data_catalog_policy_tag.pii_high.name
  data_policy_type = "DATA_MASKING_POLICY"
  data_masking_policy {
    predefined_expression = "LAST_FOUR_CHARACTERS"
  }
}

resource "google_bigquery_datapolicy_data_policy" "hash_contact" {
  location         = local.kms_location
  data_policy_id   = "hash_contact_${var.env}"
  policy_tag       = google_data_catalog_policy_tag.pii_medium.name
  data_policy_type = "DATA_MASKING_POLICY"
  data_masking_policy {
    predefined_expression = "SHA256"
  }
}

resource "google_bigquery_datapolicy_data_policy_iam_member" "analyst_masked_ssn" {
  location       = local.kms_location
  data_policy_id = google_bigquery_datapolicy_data_policy.mask_ssn.data_policy_id
  role           = "roles/bigquerydatapolicy.maskedReader"
  member         = "serviceAccount:${local.analyst_email}"
}

resource "google_bigquery_datapolicy_data_policy_iam_member" "analyst_hashed_contact" {
  location       = local.kms_location
  data_policy_id = google_bigquery_datapolicy_data_policy.hash_contact.data_policy_id
  role           = "roles/bigquerydatapolicy.maskedReader"
  member         = "serviceAccount:${local.analyst_email}"
}

# ---------------------------------------------------------------------------
# 2. Synthetic PII table with policy tags on its columns
# ---------------------------------------------------------------------------
resource "google_bigquery_table" "customer_pii" {
  dataset_id          = local.curated
  table_id            = "customer_pii"
  deletion_protection = false
  clustering          = ["state"]

  schema = jsonencode([
    { name = "customer_id", type = "STRING", mode = "REQUIRED" },
    { name = "card_id", type = "STRING", mode = "NULLABLE" },
    { name = "full_name", type = "STRING", mode = "NULLABLE" },
    { name = "state", type = "STRING", mode = "NULLABLE" },
    { name = "credit_limit", type = "NUMERIC", mode = "NULLABLE" },
    {
      name = "ssn", type = "STRING", mode = "NULLABLE",
      policyTags = { names = [google_data_catalog_policy_tag.pii_high.name] }
    },
    {
      name = "email", type = "STRING", mode = "NULLABLE",
      policyTags = { names = [google_data_catalog_policy_tag.pii_medium.name] }
    },
    {
      name = "phone", type = "STRING", mode = "NULLABLE",
      policyTags = { names = [google_data_catalog_policy_tag.pii_medium.name] }
    },
  ])
}

# ---------------------------------------------------------------------------
# 3. Analyst identity (impersonated in tests)
# ---------------------------------------------------------------------------
resource "google_service_account" "analyst" {
  account_id   = "analyst-${var.env}"
  display_name = "Test analyst (${var.env})"
}

resource "google_project_iam_member" "analyst_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${local.analyst_email}"
}

resource "google_bigquery_table_iam_member" "analyst_reads_pii_table" {
  dataset_id = local.curated
  table_id   = google_bigquery_table.customer_pii.table_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${local.analyst_email}"
}

resource "google_service_account_iam_member" "me_impersonates_analyst" {
  count              = var.my_email == "" ? 0 : 1
  service_account_id = google_service_account.analyst.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "user:${var.my_email}"
}

# ---------------------------------------------------------------------------
# 4. CMEK
# ---------------------------------------------------------------------------
resource "google_kms_key_ring" "lab" {
  name     = "lab-${var.env}"
  location = local.kms_location
}

resource "google_kms_crypto_key" "bq" {
  name            = "bq-${var.env}"
  key_ring        = google_kms_key_ring.lab.id
  rotation_period = "7776000s" # 90 days

  lifecycle {
    prevent_destroy = false # lab only. In production: true.
  }
}

data "google_bigquery_default_service_account" "bq" {}

resource "google_kms_crypto_key_iam_member" "bq_uses_key" {
  crypto_key_id = google_kms_crypto_key.bq.id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = "serviceAccount:${data.google_bigquery_default_service_account.bq.email}"
}

resource "google_bigquery_dataset" "secure" {
  dataset_id                 = "${var.env}_secure"
  location                   = local.bq_location
  description                = "Every table here is encrypted with a customer-managed key"
  delete_contents_on_destroy = true

  default_encryption_configuration {
    kms_key_name = google_kms_crypto_key.bq.id
  }

  depends_on = [google_kms_crypto_key_iam_member.bq_uses_key]
}

# ---------------------------------------------------------------------------
# 5. Authorized view: analysts get aggregates without access to the base table
# ---------------------------------------------------------------------------
resource "google_bigquery_dataset" "shared" {
  dataset_id                 = "${var.env}_shared"
  location                   = local.bq_location
  description                = "Views shared with consumers"
  delete_contents_on_destroy = true
}

resource "google_bigquery_table" "v_daily_state_spend" {
  dataset_id          = google_bigquery_dataset.shared.dataset_id
  table_id            = "v_daily_state_spend"
  deletion_protection = false

  view {
    use_legacy_sql = false
    query          = <<-SQL
      SELECT DATE(txn_ts) AS txn_date, state, merchant_category,
             COUNT(*) AS txns, ROUND(SUM(amount_usd), 2) AS total_usd
      FROM `${var.project_id}.${local.curated}.card_txn`
      WHERE DATE(txn_ts) >= DATE_SUB(CURRENT_DATE(), INTERVAL 400 DAY)
      GROUP BY txn_date, state, merchant_category
    SQL
  }
}

# Authorize the view on the source dataset.
resource "google_bigquery_dataset_access" "authorize_view" {
  dataset_id = local.curated
  view {
    project_id = var.project_id
    dataset_id = google_bigquery_dataset.shared.dataset_id
    table_id   = google_bigquery_table.v_daily_state_spend.table_id
  }
}

resource "google_bigquery_dataset_iam_member" "analyst_reads_shared" {
  dataset_id = google_bigquery_dataset.shared.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${local.analyst_email}"
}

# ---------------------------------------------------------------------------
# 6. Audit logs for BigQuery -> BigQuery (who ran what, who read which columns)
# ---------------------------------------------------------------------------
resource "google_bigquery_dataset" "audit" {
  dataset_id                 = "${var.env}_audit"
  location                   = local.bq_location
  description                = "Cloud Audit Logs for BigQuery, exported by a log sink"
  delete_contents_on_destroy = true
}

resource "google_logging_project_sink" "bq_audit" {
  name                   = "bq-audit-${var.env}"
  destination            = "bigquery.googleapis.com/projects/${var.project_id}/datasets/${google_bigquery_dataset.audit.dataset_id}"
  filter                 = "protoPayload.serviceName=\"bigquery.googleapis.com\""
  unique_writer_identity = true

  bigquery_options {
    use_partitioned_tables = true
  }
}

resource "google_bigquery_dataset_iam_member" "sink_writer" {
  dataset_id = google_bigquery_dataset.audit.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = google_logging_project_sink.bq_audit.writer_identity
}

# ---------------------------------------------------------------------------
# 7. Data quality scan on card_txn (Knowledge Catalog, API name: dataplex)
# ---------------------------------------------------------------------------
resource "google_project_service_identity" "dataplex" {
  provider = google-beta
  project  = var.project_id
  service  = "dataplex.googleapis.com"
}

resource "google_bigquery_dataset_iam_member" "dataplex_reads_curated" {
  dataset_id = local.curated
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_project_service_identity.dataplex.email}"
}

resource "google_dataplex_datascan" "card_txn_dq" {
  location     = var.region # multi-region datasets: the scan lives in a region you choose
  data_scan_id = "card-txn-dq-${var.env}"
  display_name = "card_txn data quality"

  data {
    resource = "//bigquery.googleapis.com/projects/${var.project_id}/datasets/${local.curated}/tables/card_txn"
  }

  execution_spec {
    trigger {
      on_demand {}
    }
  }

  data_quality_spec {
    sampling_percent = 100
    row_filter       = "DATE(txn_ts) >= '2026-03-01' AND DATE(txn_ts) < '2026-04-01'"

    rules {
      column      = "txn_id"
      dimension   = "UNIQUENESS"
      description = "Transaction IDs are unique"
      uniqueness_expectation {}
    }

    rules {
      column      = "card_id"
      dimension   = "COMPLETENESS"
      threshold   = 1.0
      description = "Every transaction has a card"
      non_null_expectation {}
    }

    rules {
      column      = "amount_usd"
      dimension   = "VALIDITY"
      threshold   = 0.999
      description = "Amounts between 0.01 and 10,000 USD"
      range_expectation {
        min_value = "0.01"
        max_value = "10000"
      }
    }

    rules {
      column      = "status"
      dimension   = "VALIDITY"
      description = "Known status values only"
      set_expectation {
        values = ["APPROVED", "DECLINED", "REVERSED"]
      }
    }

    rules {
      column      = "state"
      dimension   = "VALIDITY"
      description = "Two-letter US state code"
      regex_expectation {
        regex = "^[A-Z]{2}$"
      }
    }

    rules {
      dimension   = "VALIDITY"
      description = "Fraud flag only on approved or reversed transactions"
      row_condition_expectation {
        sql_expression = "NOT (is_fraud AND status = 'DECLINED')"
      }
      threshold = 0.99
    }

    rules {
      dimension   = "COMPLETENESS"
      description = "Every day in the filter window has data"
      table_condition_expectation {
        sql_expression = "COUNT(DISTINCT DATE(txn_ts)) = 31"
      }
    }
  }

  depends_on = [google_bigquery_dataset_iam_member.dataplex_reads_curated]
}
