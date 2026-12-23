# Runs without AWS: the provider is mocked, so these tests check what the module asks for.
#   make tf-test
mock_provider "aws" {
  mock_resource "aws_s3_bucket" {
    defaults = {
      arn = "arn:aws:s3:::mock-bucket"
    }
  }
  mock_resource "aws_msk_serverless_cluster" {
    defaults = {
      arn = "arn:aws:kafka:us-east-1:123456789012:cluster/csl-test/11111111-2222-3333-4444-555555555555-s1"
    }
  }
  mock_resource "aws_cloudwatch_log_group" {
    defaults = {
      arn = "arn:aws:logs:us-east-1:123456789012:log-group:/emr-serverless/csl-test"
    }
  }
  mock_resource "aws_athena_workgroup" {
    defaults = {
      arn = "arn:aws:athena:us-east-1:123456789012:workgroup/csl-test"
    }
  }
}

variables {
  environment        = "test"
  account_id         = "123456789012"
  availability_zones = ["us-east-1a", "us-east-1b"]
}

run "storage_is_private_and_encrypted" {
  assert {
    condition     = alltrue([for b in aws_s3_bucket.this : !b.force_destroy])
    error_message = "by default a destroy must not delete buckets with data"
  }

  assert {
    condition     = toset(keys(aws_s3_bucket.this)) == toset(["bronze", "silver", "gold", "checkpoints"])
    error_message = "Expected one bucket per layer plus checkpoints."
  }
  assert {
    condition = alltrue([
      for b in aws_s3_bucket_public_access_block.this :
      b.block_public_acls && b.block_public_policy && b.ignore_public_acls && b.restrict_public_buckets
    ]) && length(aws_s3_bucket_public_access_block.this) == length(aws_s3_bucket.this)
    error_message = "Every bucket needs all four public access blocks."
  }
  assert {
    condition = alltrue([
      for e in aws_s3_bucket_server_side_encryption_configuration.this :
      one(one(e.rule).apply_server_side_encryption_by_default).sse_algorithm == "AES256"
    ]) && length(aws_s3_bucket_server_side_encryption_configuration.this) == length(aws_s3_bucket.this)
    error_message = "Every bucket must be encrypted."
  }
  assert {
    condition     = alltrue([for v in aws_s3_bucket_versioning.this : one(v.versioning_configuration).status == "Enabled"])
    error_message = "Every bucket must keep versions."
  }
}

run "lifecycle_never_expires_live_table_files" {
  assert {
    condition = alltrue(flatten([
      for l in aws_s3_bucket_lifecycle_configuration.this : [for r in l.rule : length(r.expiration) == 0]
    ]))
    error_message = "An expiration rule would delete files that Iceberg still references."
  }
  assert {
    condition     = [for name, l in aws_s3_bucket_lifecycle_configuration.this : name if length(l.rule) == 2] == ["bronze"]
    error_message = "Only bronze moves to infrequent access."
  }
}

run "tables_are_iceberg_and_match_the_sql" {
  assert {
    condition     = length(aws_glue_catalog_table.this) == 14
    error_message = "sql/iceberg_ddl defines 14 tables."
  }
  assert {
    condition = alltrue([
      for t in aws_glue_catalog_table.this :
      one(one(t.open_table_format_input).iceberg_input).metadata_operation == "CREATE" &&
      one(one(t.open_table_format_input).iceberg_input).version == "2"
    ])
    error_message = "Every table must be created as Iceberg format version 2."
  }
  assert {
    condition = one([
      for f in one(one(one(one(aws_glue_catalog_table.this["silver.trades"].open_table_format_input).iceberg_input).iceberg_table_input).schema).fields :
      f.type if f.name == "price"
    ]) == jsonencode("decimal(28,8)")
    error_message = "Prices are decimals, never floating point."
  }
  assert {
    condition     = one(one(one(one(one(aws_glue_catalog_table.this["silver.trades"].open_table_format_input).iceberg_input).iceberg_table_input).partition_spec).fields).transform == "day"
    error_message = "silver.trades is partitioned by day."
  }
}

run "permissions_are_narrow" {
  assert {
    condition = alltrue(flatten([
      for p in aws_iam_role_policy.this : [
        for s in jsondecode(p.policy).Statement : [
          for a in flatten([s.Action]) : !strcontains(a, "*")
        ]
      ]
    ]))
    error_message = "No wildcard in an action."
  }
  assert {
    condition = alltrue(flatten([
      for p in aws_iam_role_policy.this : [
        for s in jsondecode(p.policy).Statement : [
          for r in flatten([s.Resource]) : startswith(r, "arn:aws:")
        ]
      ]
    ]))
    error_message = "Every permission names its resources."
  }
  assert {
    condition = alltrue([
      for s in jsondecode(aws_iam_role_policy.this["producer"].policy).Statement :
      alltrue([for a in s.Action : startswith(a, "kafka-cluster:") && a != "kafka-cluster:ReadData"])
    ])
    error_message = "The producer only writes to Kafka."
  }
  assert {
    condition = alltrue(flatten([
      for s in jsondecode(aws_iam_role_policy.this["analyst"].policy).Statement :
      [for a in s.Action : !can(regex("Put|Delete|Create|Update|Write", a))]
    ]))
    error_message = "Analysts only read."
  }
  assert {
    condition = alltrue([
      for r in aws_iam_role.this : !contains(try(flatten([jsondecode(r.assume_role_policy).Statement[0].Principal.AWS]), []), "*")
    ])
    error_message = "No role may be assumed by everyone."
  }
}

run "kafka_and_spark" {
  assert {
    condition     = one(one(one(aws_msk_serverless_cluster.this.client_authentication).sasl).iam).enabled
    error_message = "MSK clients must authenticate with IAM."
  }
  assert {
    condition     = one(aws_emrserverless_application.spark.maximum_capacity).cpu == "8 vCPU"
    error_message = "Without a capacity limit a runaway job has no cost limit."
  }
  assert {
    condition     = length(aws_vpc_security_group_ingress_rule.services) == 2 && alltrue([for r in aws_vpc_security_group_ingress_rule.services : r.cidr_ipv4 == null])
    error_message = "Brokers accept only the client security group, never an address range."
  }
}

run "everything_is_tagged" {
  assert {
    condition = alltrue(concat(
      [for b in aws_s3_bucket.this : b.tags["project"] == "csl" && b.tags["environment"] == "test"],
      [for r in aws_iam_role.this : r.tags["project"] == "csl"],
      [aws_msk_serverless_cluster.this.tags["managed_by"] == "terraform"],
      [aws_emrserverless_application.spark.tags["managed_by"] == "terraform"],
      [aws_vpc.this.tags["project"] == "csl"],
    ))
    error_message = "Cost reports are grouped by these tags."
  }
}

run "a_wrong_account_id_is_rejected" {
  command = plan
  variables {
    account_id = "12345"
  }
  expect_failures = [var.account_id]
}
