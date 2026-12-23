# 0014 — AWS mirror: MSK Serverless, EMR Serverless, checked with an emulator

- Status: accepted
- Date: 2026-12-23

## Context and problem statement
The project should show how it would run in AWS, without an account and without cost. The brief proposes Terraform with a plan-only environment and LocalStack where it is free.

Prices below are from the public AWS price lists for us-east-1 (December 2026), for a month of 730 hours and the measured load: about 1 400 messages/s, 190 GB/month into Kafka.

## Decision outcome

### Kafka: MSK Serverless
| Option | Per month | Notes |
|---|---|---|
| **MSK Serverless** | ≈ $600 | $548 for the cluster, $21 for 19 partitions, $28 for traffic |
| MSK provisioned, 3 × `kafka.t3.small` | ≈ $100 + storage | Brokers to size, patch and rebalance |
| MSK provisioned, 3 × `kafka.m7g.large` | ≈ $447 + storage | The usual production size |

Serverless is in the module because it needs the fewest decisions and allows only IAM authentication. **For this load it is not the cheap choice**: the cluster fee alone is five times three small brokers. With a real bill, provisioned `t3.small` would be the answer. The clients would not change, only the cluster resource.

### Spark: EMR Serverless, not Glue
| Option | 8 vCPU and 32 GB, always on | Spark |
|---|---|---|
| **EMR Serverless, ARM** | ≈ $354 | 4.1.3 (`emr-spark-8.2.0`) |
| Glue 6.x, 2 DPU | ≈ $404 (Graviton) to $450 | 4.1.3 (Glue 6.1) |
| Glue before 6.0, 2 DPU | ≈ $642 | 3.x |

The same PySpark application runs on both. EMR Serverless is cheaper for a job that never stops, takes a normal `spark-submit`, and has a hard capacity limit per application, which is also the cost limit. Glue would win for short scheduled jobs in a team that already uses it.

Versions differ slightly from the local stack (Spark 4.1.4, Iceberg 1.12.0). The code uses nothing newer than 4.1.

### Tables: Glue Data Catalog, generated from the same SQL
`make glue-tables` translates `sql/iceberg_ddl` into `tables.json`; Terraform creates native Iceberg tables from it (`open_table_format_input`). A unit test fails when the two differ. After creation Spark owns the schema, Terraform ignores changes to it.

### Checks without an account
| Check | What it proves |
|---|---|
| `make tf-check` | Format, types, and the tests against a mocked provider: encryption, public access block, no wildcard actions, tags |
| `make tf-plan` | The provider accepts the configuration (fake keys, `skip_*` flags) |
| `make tf-emulator` | The API calls work in the right order against AWS Emulator: 73 resources created, a second plan is empty, 73 destroyed ([log](../evidence/terraform_emulator_2026-12-23.txt)) |

**AWS Emulator instead of LocalStack.** The free LocalStack needs an account and has no Glue, Athena or MSK. AWS published its own emulator in November 2026: open source, no account, all services used here. The provider endpoints in `envs/emulator` are fixed to this machine, `AWS_ENDPOINT_URL` covers any service that is not listed, and the script fails when the provider's request log shows another host.

That check exists because the first version was not closed: `s3control` was missing from the endpoint list, and the provider reads bucket tags through it once it knows the account id. Nothing kept those calls on this machine: the run hung on the buckets, and the only other address for them is real AWS, with the emulator's made-up keys. The provider also puts the account id in front of that host (`000000000000.localhost`), which the emulator's certificate does not cover, so certificate checks are off in this one environment.

`terraform plan` alone was not enough: it accepted column types that the provider rejects during `apply`, because the table location is unknown at plan time. The mocked tests found it. The emulator found what neither could: Glue writes the first metadata file of each Iceberg table into the bucket, so `terraform destroy` fails on "empty" buckets. `force_destroy` is a variable, off by default.

## Consequences
- A real `apply` was never run. It needs an AWS account with a payment card. Quotas, IAM propagation and the service-linked roles are untested.
- The emulator does not run Spark or Kafka traffic; it only shows that the resources can be created.
- tflint's AWS rules run in CI only. On the development network the host that verifies the plugin's signature is blocked, and switching the verification off is not worth it.
- ClickHouse has no managed equivalent in the module, see `docs/aws_mapping.md`.
