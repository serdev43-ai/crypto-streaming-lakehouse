# Evidence

Output of real runs. Shortened or annotated where a file says so. All times are UTC.

## Correctness
| Date | File | What was checked | Result |
|---|---|---|---|
| 2026-12-22 | [reconciliation_2026-12-21_before](reconciliation_2026-12-21_before.md) | Live stream alone against Binance's candles, on a day the laptop mostly slept | 7 346 of 21 600 minutes equal, every difference explained by missing ids |
| 2026-12-22 | [reconciliation_2026-12-21](reconciliation_2026-12-21.md) | The same day after the backfill | 21 600 of 21 600 |
| 2026-12-24 | [reconciliation_2026-12-23](reconciliation_2026-12-23.md) | A day with three long outages, after the backfill | 21 600 of 21 600 |
| 2026-12-24 | [verify_serving](verify_serving_2026-12-24.txt) | ClickHouse against Iceberg, four gold tables, 24 hours | 7 of 7 |
| 2026-12-23 | [reconciliation_2026-12-22](reconciliation_2026-12-22.md) | The next day, after the backfill | 21 600 of 21 600 |
| 2026-12-24 | [fresh_clone](fresh_clone_2026-12-24.txt) | The Quickstart from a fresh clone with empty volumes and no build cache | Healthy after 93 s; two small faults found and fixed |
| 2026-12-22 | [replay_2026-12-22](replay_2026-12-22.txt) | The same ten minutes read from Kafka again, twice | Checksums of silver and gold unchanged |
| 2026-12-22 | [backfill_2026-12-21](backfill_2026-12-21.txt) | Daily files loaded, then loaded again | Second run skipped by the manifest |

## Failure drills
| Date | File | Result |
|---|---|---|
| 2026-12-18 | [drill_network_disconnect](drill_network_disconnect_2026-12-18.txt) | Producer without network for 45 s: reconnected, gaps logged |
| 2026-12-23 | [drill_kill_spark](drill_kill_spark_2026-12-23.md) | 45 444 trades checked, 0 lost, 0 doubled |
| 2026-12-23 | [drill_broker_restart](drill_broker_restart_2026-12-23.md) | 23 539 trades, 0 / 0 |
| 2026-12-23 | [drill_store_down](drill_store_down_2026-12-23.md) | 33 411 trades, 0 / 0 |
| 2026-12-23 | [drill_ws_chaos](drill_ws_chaos_2026-12-23.md) | 25 685 trades, 0 / 0 of what arrived; 1 059 never arrived |
| 2026-12-23 | [drill_poison_pill](drill_poison_pill_2026-12-23.md) | 28 537 trades, 0 / 0; bad messages in the dead-letter topic |
| 2026-12-23 | [drill_schema_break](drill_schema_break_2026-12-23.md) | Three breaking changes rejected with 409 |

## Incidents, not planned
| Date | File | What happened |
|---|---|---|
| 2026-12-19 | [incident_disk_full](incident_disk_full_2026-12-19.txt) | The laptop's disk filled up; damaged storage metadata and a checkpoint |
| 2026-12-22 | [incident_docker_disk](incident_docker_disk_2026-12-22.txt) | Three times in one day; the driver repairs torn checkpoints since then |
| 2026-12-23 | [incident_vm_memory](incident_vm_memory_2026-12-23.md) | Spark killed again and again; found the wrong order of the two gold writes |

## Performance and operation
| Date | File | What |
|---|---|---|
| 2026-12-24 | [latency](latency_2026-12-24.txt) | p50, p95, p99 per path, after the last change to the gold writer |
| 2026-12-22 | [latency](latency_2026-12-22.txt) | p50, p95, p99 per path |
| 2026-12-22 | [maintenance](maintenance_2026-12-22.txt) | Files per table before and after the first compaction |
| 2026-12-22 | [phase5_hourly](phase5_hourly_2026-12-22.txt) | Two scheduled maintenance cycles, one with a commit conflict |
| 2026-12-22 | [phase5_batch](phase5_batch_2026-12-22.txt) | A scheduled run of the checks, memory while it ran |
| 2026-12-22 | [phase6_observability](phase6_observability_2026-12-22.txt) | `make demo`, an alert firing and clearing, memory per service |
| 2026-12-22 | [phase4_live](phase4_live_2026-12-22.txt) | Serving layer: memory, latency, equality checks |
| 2026-12-19 | [spark_live](spark_live_2026-12-19.txt) | First run of bronze and silver, catching up a day of backlog |
| 2026-12-24 | [docker_stats_v1](docker_stats_v1_2026-12-24.txt) | Memory per service, the numbers in the README |
| 2026-12-20 | [docker_stats_phase3](docker_stats_phase3_2026-12-20.txt) | Memory per service |
| 2026-12-18 | [docker_stats_phase2](docker_stats_phase2_2026-12-18.txt) | Memory per service, bytes per record on disk |

## Demos, sources, AWS
| Date | File | What |
|---|---|---|
| 2026-12-22 | [demo_time_travel](demo_time_travel.txt) | A bad update found, compared and rolled back |
| 2026-12-22 | [demo_partition_evolution](demo_partition_evolution.txt) | A partition added without rewriting files |
| 2026-12-18 | [producer_live_smoke](producer_live_smoke_2026-12-18.txt) | Connection rotation without a gap or a duplicate |
| 2026-12-18 | [ws_sample_recording](ws_sample_recording_2026-12-18.txt), [exchange_info](exchange_info_2026-12-18.txt) | Where the test sample and the list of pairs come from |
| 2026-12-23 | [terraform_plan](terraform_plan.txt) | 73 resources, no account |
| 2026-12-23 | [terraform_emulator](terraform_emulator_2026-12-23.txt) | Created and destroyed on AWS Emulator |
