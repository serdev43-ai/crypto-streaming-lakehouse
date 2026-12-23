# One role per job, each with only what its code calls. Policies are plain jsonencode() and not
# aws_iam_policy_document, so that `terraform test` can read them with a mocked provider.
locals {
  # arn:aws:kafka:<region>:<account>:cluster/<name>/<uuid> -> the same with topic/ or group/
  msk_arn    = aws_msk_serverless_cluster.this.arn
  topic_arn  = replace(local.msk_arn, ":cluster/", ":topic/")
  group_arn  = replace(local.msk_arn, ":cluster/", ":group/")
  glue_arn   = "arn:aws:glue:${var.region}:${var.account_id}"
  bucket_arn = { for name, bucket in aws_s3_bucket.this : name => bucket.arn }

  glue_scope = {
    for layer in local.layers : layer => [
      "${local.glue_arn}:catalog",
      "${local.glue_arn}:database/${aws_glue_catalog_database.this[layer].name}",
      "${local.glue_arn}:table/${aws_glue_catalog_database.this[layer].name}/*",
    ]
  }

  producer_policy = [
    {
      Sid      = "Connect"
      Effect   = "Allow"
      Action   = ["kafka-cluster:Connect", "kafka-cluster:WriteDataIdempotently"]
      Resource = [local.msk_arn]
    },
    {
      Sid      = "WriteMarketData"
      Effect   = "Allow"
      Action   = ["kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"]
      Resource = ["${local.topic_arn}/md.*"]
    },
  ]

  spark_policy = [
    {
      Sid      = "Connect"
      Effect   = "Allow"
      Action   = ["kafka-cluster:Connect", "kafka-cluster:WriteDataIdempotently"]
      Resource = [local.msk_arn]
    },
    {
      Sid      = "ReadMarketData"
      Effect   = "Allow"
      Action   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
      Resource = ["${local.topic_arn}/md.*"]
    },
    {
      Sid      = "SparkConsumerGroups"
      Effect   = "Allow"
      Action   = ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
      Resource = ["${local.group_arn}/spark-kafka-*"]
    },
    {
      Sid      = "WriteDeadLetters"
      Effect   = "Allow"
      Action   = ["kafka-cluster:WriteData"]
      Resource = ["${local.topic_arn}/md.dlq.v1"]
    },
    {
      Sid      = "ListBuckets"
      Effect   = "Allow"
      Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
      Resource = values(local.bucket_arn)
    },
    {
      Sid      = "ReadWriteObjects"
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
      Resource = [for arn in values(local.bucket_arn) : "${arn}/*"]
    },
    {
      Sid    = "IcebergCatalog"
      Effect = "Allow"
      Action = [
        "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
        "glue:CreateTable", "glue:UpdateTable",
      ]
      Resource = distinct(flatten(values(local.glue_scope)))
    },
    {
      Sid      = "FindLogGroup"
      Effect   = "Allow"
      Action   = ["logs:DescribeLogGroups"]
      Resource = ["arn:aws:logs:${var.region}:${var.account_id}:log-group:*"]
    },
    {
      Sid      = "WriteLogs"
      Effect   = "Allow"
      Action   = ["logs:CreateLogStream", "logs:DescribeLogStreams", "logs:PutLogEvents"]
      Resource = ["${aws_cloudwatch_log_group.spark.arn}:*"]
    },
  ]

  # Silver and gold only. Bronze holds undecoded payloads and is for engineers.
  analyst_policy = [
    {
      Sid    = "RunQueries"
      Effect = "Allow"
      Action = [
        "athena:StartQueryExecution", "athena:StopQueryExecution", "athena:GetQueryExecution",
        "athena:GetQueryResults", "athena:GetQueryResultsStream", "athena:GetWorkGroup",
        "athena:ListNamedQueries", "athena:GetNamedQuery",
      ]
      Resource = [aws_athena_workgroup.this.arn]
    },
    {
      Sid      = "ReadCatalog"
      Effect   = "Allow"
      Action   = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables"]
      Resource = distinct(concat(local.glue_scope["silver"], local.glue_scope["gold"]))
    },
    {
      Sid      = "ListData"
      Effect   = "Allow"
      Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
      Resource = [local.bucket_arn["silver"], local.bucket_arn["gold"]]
    },
    {
      Sid      = "ReadData"
      Effect   = "Allow"
      Action   = ["s3:GetObject"]
      Resource = ["${local.bucket_arn["silver"]}/*", "${local.bucket_arn["gold"]}/*"]
    },
  ]

  # A service may use its role only on behalf of this account ("confused deputy").
  same_account = { StringEquals = { "aws:SourceAccount" = var.account_id } }

  roles = {
    producer = {
      trust  = { Principal = { Service = "ecs-tasks.amazonaws.com" }, Condition = local.same_account }
      policy = local.producer_policy
    }
    spark = {
      trust  = { Principal = { Service = "emr-serverless.amazonaws.com" }, Condition = local.same_account }
      policy = local.spark_policy
    }
    analyst = {
      trust = {
        Principal = {
          AWS = length(var.analyst_principal_arns) > 0 ? var.analyst_principal_arns : ["arn:aws:iam::${var.account_id}:root"]
        }
        Condition = { Bool = { "aws:MultiFactorAuthPresent" = "true" } }
      }
      policy = local.analyst_policy
    }
  }
}

resource "aws_iam_role" "this" {
  for_each = local.roles
  name     = "${local.name}-${each.key}"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [merge({ Effect = "Allow", Action = "sts:AssumeRole" }, each.value.trust)]
  })
  tags = local.tags
}

resource "aws_iam_role_policy" "this" {
  for_each = local.roles
  name     = each.key
  role     = aws_iam_role.this[each.key].id
  policy   = jsonencode({ Version = "2012-10-17", Statement = each.value.policy })
}
