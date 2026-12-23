# IAM is the only way to authenticate against MSK Serverless; clients use port 9098.
# Topics are not a Terraform resource: compose/redpanda/init-topics.sh shows the settings.
resource "aws_msk_serverless_cluster" "this" {
  cluster_name = local.name
  vpc_config {
    subnet_ids         = aws_subnet.private[*].id
    security_group_ids = [aws_security_group.services.id]
  }
  client_authentication {
    sasl {
      iam {
        enabled = true
      }
    }
  }
  tags = local.tags
}

resource "aws_cloudwatch_log_group" "spark" {
  name              = "/emr-serverless/${local.name}"
  retention_in_days = 14
  tags              = local.tags
}

resource "aws_emrserverless_application" "spark" {
  name          = local.name
  type          = "SPARK"
  release_label = var.emr_release_label
  architecture  = "ARM64" # 20 % cheaper per vCPU; the local images are arm64 too

  maximum_capacity {
    cpu    = "${var.emr_max_vcpu} vCPU"
    memory = "${var.emr_max_vcpu * 4} GB"
  }

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 15
  }

  network_configuration {
    subnet_ids         = aws_subnet.private[*].id
    security_group_ids = [aws_security_group.clients.id]
  }

  monitoring_configuration {
    cloudwatch_logging_configuration {
      enabled        = true
      log_group_name = aws_cloudwatch_log_group.spark.name
    }
  }

  # The catalog keeps its local name `lake`, so the SQL does not change.
  runtime_configuration {
    classification = "spark-defaults"
    properties = {
      "spark.sql.extensions"                 = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
      "spark.sql.defaultCatalog"             = "lake"
      "spark.sql.catalog.lake"               = "org.apache.iceberg.spark.SparkCatalog"
      "spark.sql.catalog.lake.type"          = "glue"
      "spark.sql.catalog.lake.io-impl"       = "org.apache.iceberg.aws.s3.S3FileIO"
      "spark.sql.catalog.lake.cache-enabled" = "false" # ADR 0008
      "spark.sql.session.timeZone"           = "UTC"
    }
  }

  tags = local.tags
}
