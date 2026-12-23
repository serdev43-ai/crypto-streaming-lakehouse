# Cost

**Locally: $0.** Everything runs in Docker on one laptop, with public data and no accounts.

## The same design in AWS: an estimate, about $1 050 a month

**This is a calculation, not a bill.** Nothing was ever deployed ([ADR 0014](adr/0014-aws-mirror.md)). Region us-east-1, 730 hours, list prices without free tiers (except Glue) or discounts. Prices are from the public AWS price lists (`pricing.us-east-1.amazonaws.com/offers`), read on 2026-12-23.

| Item | Calculation | Per month |
|---|---|---|
| MSK Serverless | cluster $548, 19 partitions $21, traffic $28 (ADR 0014) | $600 |
| EMR Serverless | 8 vCPU and 32 GB on ARM, always on (ADR 0014) | $354 |
| Interface endpoints | 3 services × 2 zones × 730 h × $0.01 | $44 |
| S3 writes | 170 000 objects/day × 30 = 5.1 M × $0.005 per 1 000 | $26 |
| S3 reads | 5 per written object (**assumed**) = 25.5 M × $0.0004 per 1 000 | $10 |
| Producer on Fargate | 0.25 vCPU × $0.03238 + 0.5 GB × $0.00356, × 730 h | $7 |
| Glue catalog | 1.4 M commits × 3 calls (**assumed**) − 1 M free, × $1 per million | $3 |
| Athena | 0.5 TB scanned (**assumed**) × $5 | $3 |
| S3 storage | 1.9 GB/day × 30 days = 57 GB × $0.023 | $1 |
| **Total** | | **≈ $1 050** |

Not included: ClickHouse, Grafana, Prometheus, logs, a public address or NAT for the producer.

Where the inputs come from:
- 1.9 GB and 170 000 objects per day were measured on 2026-12-19, a quiet Saturday, before compaction ([changelog](../CHANGELOG.md), Phase 3). A busy weekday is more.
- Commits: four queries every 10 s and four gold tables every 30 s are 1.38 million a month.

## What the numbers say
- **Two always-on services are 90 % of the bill.** Storage is a rounding error.
- **MSK Serverless is the wrong choice for this load.** Three small provisioned brokers cost about $100 plus storage, and the total falls to about $550. It is in the module because it needs the fewest decisions.
- **Small commits cost more than the data.** Writing 57 GB in small objects costs $26, keeping it $1. A 60 s trigger instead of 10 s would cut the commits of bronze and silver by six and add about a minute of delay in Iceberg. The dashboards would not notice, because ClickHouse reads Kafka itself.
- If nobody needs Iceberg fresher than an hour, an hourly batch job replaces the always-on Spark application, the second largest item.
