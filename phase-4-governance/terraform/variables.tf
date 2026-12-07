variable "project_id" {
  description = "Same project as Phase 1"
  type        = string
}

variable "env" {
  description = "Environment name used in Phase 1 (dev)"
  type        = string
  default     = "dev"
}

variable "region" {
  description = "Region for the data quality scan"
  type        = string
  default     = "us-central1"
}

variable "my_email" {
  description = "Your Google account: gets clear-text access to tagged columns and can impersonate the analyst SA"
  type        = string
  default     = ""
}
