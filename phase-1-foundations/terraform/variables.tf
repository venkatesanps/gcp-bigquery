variable "project_id" {
  description = "Existing GCP project ID to build the lab in"
  type        = string
}

variable "env" {
  description = "Environment name used in resource names (dev or prod)"
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "prod"], var.env)
    error_message = "env must be dev or prod."
  }
}

variable "region" {
  description = "Default region for regional resources (Dataflow, Spark, Pub/Sub)"
  type        = string
  default     = "us-central1"
}

variable "location" {
  description = "Location for the bucket and BigQuery datasets. Keep them the same."
  type        = string
  default     = "US"
}

variable "my_email" {
  description = "Your Google account email, granted permission to impersonate the pipeline SA. Leave empty to skip."
  type        = string
  default     = ""
}

variable "billing_account" {
  description = "Billing account ID (XXXXXX-XXXXXX-XXXXXX) for the budget alert. Leave empty to skip."
  type        = string
  default     = ""
}

variable "budget_usd" {
  description = "Monthly budget alert amount in USD"
  type        = number
  default     = 25
}
