output "raw_bucket" {
  value = google_storage_bucket.raw.name
}

output "raw_dataset" {
  value = google_bigquery_dataset.raw.dataset_id
}

output "curated_dataset" {
  value = google_bigquery_dataset.curated.dataset_id
}

output "pipeline_service_account" {
  value = google_service_account.pipeline.email
}
