# The local stack, translated to managed AWS services:
#   Garage -> S3, Lakekeeper -> Glue Data Catalog, Redpanda -> MSK Serverless,
#   Spark container -> EMR Serverless. Mapping and code changes: docs/aws_mapping.md.
locals {
  name   = "${var.project}-${var.environment}"
  layers = toset(["bronze", "silver", "gold"])

  # Same definitions as the local tables: generated from sql/iceberg_ddl by `make glue-tables`.
  tables = jsondecode(file("${path.module}/tables.json"))

  tags = {
    project     = var.project
    environment = var.environment
    managed_by  = "terraform"
  }
}
