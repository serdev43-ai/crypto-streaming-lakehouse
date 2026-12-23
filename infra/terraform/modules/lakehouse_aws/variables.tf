variable "project" {
  description = "Prefix of every resource name."
  type        = string
  default     = "csl"
}

variable "environment" {
  description = "dev, staging or prod; part of every name and tag."
  type        = string
  default     = "dev"
}

variable "account_id" {
  description = "AWS account id. A variable, not a data source, so that a plan needs no credentials."
  type        = string
  validation {
    condition     = can(regex("^[0-9]{12}$", var.account_id))
    error_message = "account_id must have 12 digits."
  }
}

variable "region" {
  description = "Region used in ARNs and endpoint names."
  type        = string
  default     = "us-east-1"
}

variable "vpc_cidr" {
  description = "Private network of MSK and EMR Serverless; two /24 subnets are cut from it."
  type        = string
  default     = "10.20.0.0/16"
}

variable "bronze_ia_after_days" {
  description = "Age at which bronze files move to Standard-IA. Bronze is read again only for a replay."
  type        = number
  default     = 30
  validation {
    condition     = var.bronze_ia_after_days >= 30
    error_message = "S3 moves objects to Standard-IA after 30 days at the earliest."
  }
}

variable "emr_release_label" {
  description = "EMR 8.2 has Spark 4.1.3 and Iceberg 1.11; the local stack has 4.1.4 and 1.12 (ADR 0014)."
  type        = string
  default     = "emr-spark-8.2.0"
}

variable "emr_max_vcpu" {
  description = "Hard limit for all workers together. It is also the cost limit."
  type        = number
  default     = 8
}

variable "analyst_principal_arns" {
  description = "Who may assume the read-only role. Empty = principals of this account that IAM allows to."
  type        = list(string)
  default     = []
}

variable "athena_scan_limit_bytes" {
  description = "A single query is cancelled after this much data (Athena bills 5 USD per TB scanned)."
  type        = number
  default     = 10737418240 # 10 GiB = 5 cents
}

variable "availability_zones" {
  description = "Two zones. Empty = ask AWS, which needs credentials."
  type        = list(string)
  default     = []
  validation {
    condition     = contains([0, 2], length(var.availability_zones))
    error_message = "Give exactly two zones or none."
  }
}

variable "force_destroy" {
  description = "Let `terraform destroy` delete buckets that still hold data. Glue writes the first metadata file of every Iceberg table, so they are never empty."
  type        = bool
  default     = false
}
