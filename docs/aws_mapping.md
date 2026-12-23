# From the laptop to AWS

The Terraform module is `infra/terraform/modules/lakehouse_aws`. **It was never applied to real AWS**: that needs an account with a payment card. Checked by a plan, tests with a mocked provider and a local emulator (ADR 0014).

| Local | AWS | In Terraform | What changes in the code |
|---|---|---|---|
| Producer container | ECS Fargate task | IAM role only | Kafka settings: `SASL_SSL`, mechanism `OAUTHBEARER` with a token from `aws-msk-iam-sasl-signer-python`. The task needs a way to the internet for Binance |
| Redpanda | MSK Serverless | yes | Topics are created by a client; `init-topics.sh` has the settings. No broker settings: replication is always on |
| Redpanda Schema Registry | A Confluent-compatible registry on ECS | no | Nothing. Glue Schema Registry uses another wire format: messages, Spark decoding and ClickHouse would all change |
| Garage | S3, a bucket per layer | yes | Nothing, Iceberg uses the paths from the catalog |
| Lakekeeper | Glue Data Catalog | yes, 14 tables | `session.py`: catalog type `glue` instead of `rest`, IAM role instead of remote signing. Database names get a prefix (`csl_dev_silver`) |
| Spark container | EMR Serverless, streaming job | application and role | Checkpoints on S3 (`SPARK_CHECKPOINT_DIR`). The repair of torn files (ADR 0011) is not needed: an S3 object is written whole or not at all |
| supercronic | EventBridge Scheduler starting EMR jobs | no | Nothing |
| ClickHouse | ClickHouse Cloud, or EC2 | no | Host and password. Athena does not replace it: a query takes seconds and bills at least 10 MB |
| Grafana, Prometheus | Amazon Managed Grafana and Prometheus | no | Scraping of the driver metrics |
| `make sql` | Athena workgroup with saved queries | yes | Spark SQL and Athena SQL differ in functions |
| `.env` | IAM roles, Secrets Manager | roles | No keys for S3, Glue and Kafka at all |

## Network
MSK and EMR live in two private subnets without an internet gateway. S3 is reached through a gateway endpoint (free); Glue, CloudWatch Logs and STS through interface endpoints, which are billed per hour and zone.

## Permissions
| Role | May |
|---|---|
| producer | write to `md.*` topics |
| spark | read `md.*`, write `md.dlq.v1`, read and write the four buckets, the Glue tables |
| analyst | query silver and gold through Athena; no bronze; needs MFA |

No action contains a wildcard; `terraform test` checks it.

## Starting the stream
```text
aws emr-serverless start-job-run --mode STREAMING \
  --application-id <emr_application_id> \
  --execution-role-arn <role_arns.spark> \
  --job-driver '{"sparkSubmit": {"entryPoint": "s3://<checkpoints bucket>/artifacts/app.py", ...}}'
```

The job needs the Python packages (a packed virtual environment), `spark-sql-kafka`, `spark-avro` and `aws-msk-iam-auth`. This was not run.
