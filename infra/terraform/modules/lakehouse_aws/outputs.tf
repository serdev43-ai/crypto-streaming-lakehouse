output "bucket_names" {
  description = "Bucket per layer, plus checkpoints."
  value       = { for name, bucket in aws_s3_bucket.this : name => bucket.id }
}

output "glue_databases" {
  description = "Glue database per layer."
  value       = { for layer, db in aws_glue_catalog_database.this : layer => db.name }
}

output "msk_cluster_arn" {
  description = "Clients look up the bootstrap address with `aws kafka get-bootstrap-brokers`."
  value       = aws_msk_serverless_cluster.this.arn
}

output "emr_application_id" {
  description = "Target of `aws emr-serverless start-job-run`."
  value       = aws_emrserverless_application.spark.id
}

output "role_arns" {
  description = "Roles of the producer, Spark and the analysts."
  value       = { for name, role in aws_iam_role.this : name => role.arn }
}

output "athena_workgroup" {
  description = "Workgroup with the scan limit."
  value       = aws_athena_workgroup.this.name
}
