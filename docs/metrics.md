# Metrics catalog

Every metric that Prometheus keeps, what it means and where it is used. `tests/unit/test_observability.py` fails when a panel or an alert uses a metric that is not listed here.

- Scrape config: `compose/prometheus/prometheus.yml`, every 15 s, kept 3 days (at most 512 MB).
- Alerts: `compose/prometheus/rules/alerts.yml`, tested with `make test-alerts`, shown at http://localhost:9090/alerts and on Pipeline Health. Nothing is sent anywhere.
- Dashboards: `compose/grafana/dashboards/`, checked with `make verify-dashboards`.
- Third-party targets have a keep-list. A new panel on another of their metrics needs an entry there.

## How consumer lag is measured

Lag is the broker's end offset minus the position of the consumer, summed over partitions, as one series per consumer: `csl:kafka_lag_messages{consumer, topic}` (`compose/prometheus/rules/lag.yml`).

- **ClickHouse** commits consumer-group offsets. Redpanda exports them as `redpanda_kafka_consumer_group_committed_offset`.
- **Spark** commits nothing to Kafka. Its position is in the checkpoint, so no consumer-group tool (kminion, `rpk group describe`) can see it. The driver's `StreamingQueryListener` exports the end offset of each finished batch as `spark_query_kafka_next_offset`, and Prometheus subtracts it from `redpanda_kafka_max_offset`.

The driver exports a position and not a lag on purpose. A lag computed in the driver is only updated when a batch finishes, so it would stay at its last good value when a query hangs. The subtraction in Prometheus keeps growing.

Only bronze reads Kafka. Silver and gold read Iceberg; `gold_watermark_timestamp_seconds` shows how far the whole chain is behind.

Spark's own watermark and `numRowsDroppedByWatermark` are not exported: the queries keep no state, so Spark has neither (ADR 0008). Late trades are not dropped, they correct their window, and `gold_final_window_revisions_total` counts that.

## Producer (`:8000`)

| Metric | Type | Labels | Meaning | Used by |
|---|---|---|---|---|
| `producer_ws_connected` | gauge | | open WebSocket sessions that received at least one frame | panel Binance connection; ProducerDisconnected, NoTradesForSymbol |
| `producer_last_message_age_seconds` | gauge | symbol | seconds since the last trade or quote | panel by symbol; NoTradesForSymbol |
| `producer_messages_received_total` | counter | stream, symbol | frames parsed, before dedup | |
| `producer_messages_sent_total` | counter | topic | records acknowledged by Kafka | panels Trades / Quotes per second; `make demo` |
| `producer_send_errors_total` | counter | topic | records Kafka refused after all retries | |
| `producer_dlq_total` | counter | error_type | frames sent to the dead-letter topic by the producer | |
| `producer_duplicates_dropped_total` | counter | kind, symbol | already delivered or stale messages, dropped | |
| `producer_reconnects_total` | counter | reason | sessions that ended and were replaced | panel Reconnects |
| `producer_trade_id_gaps_total` | counter | symbol | holes in the trade ids that stayed open after the grace period | |
| `producer_missing_trades_total` | counter | symbol | trade ids inside those holes | panel Trades missing |
| `producer_gap_fills_total` | counter | symbol | late trades that filled a known hole | |
| `producer_exchange_to_ingest_latency_seconds` | histogram | | arrival minus the exchange's event time, trades | panel Exchange → producer |
| `producer_queue_depth` | gauge | | frames between the WebSocket reader and the Kafka writer | |
| `producer_queue_full_wait_seconds_total` | counter | | time the reader was blocked by a full queue | |
| `producer_kafka_buffer_full_total` | counter | | times librdkafka's local queue was full | |

The Spark driver exposes the same names at zero, because it reuses the producer's Kafka sink for the DLQ. They are dropped at scrape time.

## Spark streaming driver (`:8001`)

`query` is one of `bronze_trades`, `bronze_quotes`, `silver_trades`, `silver_quotes`, `gold_trades`, `gold_quotes`.

| Metric | Type | Labels | Meaning | Used by |
|---|---|---|---|---|
| `spark_query_active` | gauge | query | 1 while the query runs | StreamingQueryDown |
| `spark_query_last_progress_timestamp_seconds` | gauge | query | end of the last batch, or the last time the query found nothing to read | StreamingQueryDown |
| `spark_query_batches_total` | counter | query | finished micro-batches | |
| `spark_query_batch_duration_seconds` | histogram | query | wall time of a micro-batch | panel Micro-batch duration |
| `spark_query_input_rows_total` | counter | query | rows read | panels per second; `make demo` |
| `spark_query_input_rows_per_second` | gauge | query | input rate of the last batch | |
| `spark_query_processed_rows_per_second` | gauge | query | processing rate of the last batch | |
| `spark_query_kafka_next_offset` | gauge | query, topic, partition | next Kafka offset the query will read | `csl:kafka_lag_messages` |
| `spark_query_terminated_total` | counter | query, error | terminated queries | |
| `silver_rows_total` | counter | table, outcome | bronze rows by outcome: valid, rejected, dlq | panels per second; `make demo` |
| `gold_watermark_timestamp_seconds` | gauge | query | event time up to which gold windows are final (newest event minus 30 s) | panel Gold watermark; EventTimeDelayHigh |
| `gold_windows_written_total` | counter | query, kind | windows upserted | `make demo` |
| `gold_final_window_revisions_total` | counter | query | final windows whose values changed later | panel Late data |
| `gold_anomalies_total` | counter | query | candles flagged as anomalous | |

## Batch jobs (through the Pushgateway, `:9091`)

A batch job has ended before Prometheus would scrape it, so it pushes. The gateway keeps the last values until the next run, hence the "stale" alert. Empty after a plain `make up`; `make up-batch` starts the scheduler.

| Metric | Type | Labels | Meaning | Used by |
|---|---|---|---|---|
| `dq_check_ok` | gauge | check | 1 passed, 0 failed | panels Failed quality checks, Data-quality checks; DQCheckFailed |
| `dq_check_observed` | gauge | check | measured value | panel Data-quality checks |
| `dq_check_threshold` | gauge | check | largest passing value | panel Data-quality checks |
| `dq_last_run_timestamp_seconds` | gauge | | when the checks last ran | DQCheckStale |
| `batch_step_exit_code` | gauge | schedule, step | exit code of the last run | panel Scheduled steps; BatchJobFailed |
| `batch_step_duration_seconds` | gauge | schedule, step | wall time of the last run | panel Scheduled steps |
| `batch_step_finished_timestamp_seconds` | gauge | schedule, step | when the last run ended | panel Scheduled steps |
| `iceberg_table_data_files` | gauge | table | data files after maintenance | panel Iceberg tables |
| `iceberg_table_bytes` | gauge | table | size of the data files | panel Iceberg tables |
| `iceberg_table_snapshots` | gauge | table | snapshots kept | panel Iceberg tables |
| `push_time_seconds` | gauge | job | last successful push (from the gateway) | |

## Host (`host-metrics:8002`)

| Metric | Type | Labels | Meaning | Used by |
|---|---|---|---|---|
| `host_disk_free_bytes` | gauge | | free space on the laptop's disk, read through a bind mount | panels Host disk free; HostDiskLow, HostDiskCritical |
| `host_disk_size_bytes` | gauge | | size of that disk | |
| `docker_vm_memory_available_bytes` | gauge | | MemAvailable of the Docker VM | panels Docker VM memory free, Memory; VmMemoryLow |
| `docker_vm_memory_total_bytes` | gauge | | MemTotal of the Docker VM | |

## Other services

| Metric | Type | Labels | Meaning | Used by |
|---|---|---|---|---|
| `redpanda_kafka_max_offset` | gauge | topic, partition | end offset of a partition | `csl:kafka_lag_messages`; panel Dead-letter topic; DLQRateHigh |
| `redpanda_kafka_consumer_group_committed_offset` | gauge | group, topic, partition | committed offset | `csl:kafka_lag_messages` |
| `redpanda_kafka_consumer_group_consumers` | gauge | group | members of the group | |
| `redpanda_kafka_request_bytes_total` | counter | topic, request | bytes produced and consumed | |
| `redpanda_memory_allocated_memory` | gauge | | memory in use by Redpanda | panel Memory |
| `redpanda_memory_available_memory` | gauge | | memory Redpanda could still use | |
| `ClickHouseProfileEvents_KafkaMessagesRead` | counter | | messages read by all Kafka tables | panel ClickHouse messages per second |
| `ClickHouseProfileEvents_KafkaMessagesFailed` | counter | | messages that could not be parsed | |
| `ClickHouseProfileEvents_InsertedRows` | counter | | rows inserted into all tables | |
| `ClickHouseProfileEvents_SelectQuery` | counter | | SELECT queries | |
| `ClickHouseProfileEvents_FailedQuery` | counter | | failed queries | |
| `ClickHouseMetrics_MemoryTracking` | gauge | | memory ClickHouse accounts for | panel Memory |
| `ClickHouseMetrics_PartsActive` | gauge | | active data parts | |
| `ClickHouseMetrics_Query` | gauge | | running queries | |
| `cluster_healthy` | gauge | | Garage: 1 = healthy | |
| `garage_local_disk_avail` | gauge | volume | free space Garage sees (the disk of the VM, not of the laptop) | StorageDiskHigh |
| `garage_local_disk_total` | gauge | volume | size of that disk | StorageDiskHigh |
| `block_resync_queue_length` | gauge | | Garage blocks waiting for a check | |
| `block_resync_errored_blocks` | gauge | | Garage blocks that failed it | |
| `axum_http_requests_total` | counter | endpoint, method, status | requests to the Iceberg catalog | |
| `lakekeeper_jemalloc_resident_bytes` | gauge | | memory of the catalog | |
| `lakekeeper_catalog_pg_pool_connections` | gauge | | database connections of the catalog | |
| `up` | gauge | job | 1 = the target answered the scrape | ProducerDisconnected, StreamingQueryDown, TargetDown |
| `prometheus_tsdb_head_series` | gauge | | series in memory | |

## Alerts

| Alert | Fires when | Severity |
|---|---|---|
| ProducerDisconnected | no WebSocket session, or the producer does not answer, for 60 s | critical |
| NoTradesForSymbol | connected, but one symbol silent for 2 min | warning |
| DLQRateHigh | any record in the dead-letter topic within 10 min | warning |
| StreamingQueryDown | a query makes no progress for 2 min, or the driver does not answer | critical |
| ConsumerLagHigh | more than 50 000 messages behind for 5 min | warning |
| EventTimeDelayHigh | the gold watermark is more than 150 s old for 2 min | warning |
| DQCheckFailed | a data-quality check failed in the last run | warning |
| DQCheckStale | the checks have not run for 30 min | warning |
| BatchJobFailed | the last run of a scheduled step failed | warning |
| HostDiskLow / HostDiskCritical | less than 8 / 4 GiB free on the laptop | warning / critical |
| StorageDiskHigh | less than 15 % free where Garage stores its data | warning |
| VmMemoryLow | less than 400 MiB available in the Docker VM for 2 min | warning |
| TargetDown | another scrape target does not answer for 2 min | warning |

## Market Live

This dashboard reads ClickHouse, not Prometheus: `md.trades` (last price, movers), `md.ohlcv_1m` (candles, VWAP, volume), `md.spread_1m`, `md.anomalies_1m`, `md.quotes_latest`.
