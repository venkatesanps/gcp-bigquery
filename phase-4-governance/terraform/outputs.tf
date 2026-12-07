output "analyst_service_account" {
  value = google_service_account.analyst.email
}

output "kms_key" {
  value = google_kms_crypto_key.bq.id
}

output "pii_high_policy_tag" {
  value = google_data_catalog_policy_tag.pii_high.name
}

output "data_quality_scan" {
  value = google_dataplex_datascan.card_txn_dq.data_scan_id
}

output "audit_dataset" {
  value = google_bigquery_dataset.audit.dataset_id
}
