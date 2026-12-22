# 0013 — Prometheus and Grafana without extra exporters; alerts live in Prometheus

- Status: accepted
- Date: 2026-12-22

## Context and problem statement
The brief asks for Prometheus, Grafana, kminion, cAdvisor and alerts. The Docker VM has 7.65 GiB, shared with other projects; about 2 GiB are free, and a batch job needs 1.3 GiB of that. On 2026-12-22 the laptop's disk filled up three times and an hourly job failed, and nothing reported either.

## Decision outcome

**Consumer lag without kminion.** Redpanda exports end offsets and committed group offsets itself. Spark commits no offsets to Kafka, so kminion could not see it anyway: the driver exports its position, and Prometheus subtracts it from the end offset. The lag therefore grows while a query hangs.

**No cAdvisor.** It would need privileged access to the host for numbers `docker stats` already gives.

**Own `host_metrics` instead of node_exporter.** The disk that fills up is the laptop's, and Garage and node_exporter's default mounts only see the VM's. A bind mount shows the laptop's disk. node_exporter reported 4.8 TB free instead of 18 GB through it: Docker Desktop returns `f_bsize` = 1 MiB and `f_frsize` = 4 KiB, and node_exporter multiplies blocks by `f_bsize`. POSIX says `f_frsize`, which Python's `shutil.disk_usage` uses. The replacement exports four gauges and matches `df`.

**Prometheus 3.13.7 LTS**, supported until 2027-07-31. The newest release was 3.17.0, not an LTS. Three days of retention, at most 512 MB.

**Alert rules in Prometheus, Grafana's alerting off.** Rules are files in the repo with unit tests (`promtool test rules`). There is no Alertmanager: nothing is sent, alerts are shown in Prometheus and on the dashboard. Sending them needs an account or a token.

**`EventTimeDelayHigh` instead of `WatermarkDelayHigh`.** The queries keep no state, so Spark has no watermark (ADR 0008). Gold exports the event time up to which its windows are final.

**Grafana 13.4.1 slim** (284 MB instead of 475 MB compressed). The slim image has no data source plugins, so both are pinned and installed at the first start, which needs the internet once. Limit 384 MiB; the documentation recommends 512. Port 3001, because another project uses 3000. Anonymous read-only access, bound to 127.0.0.1.

**Grafana reads ClickHouse as its own user**, limited to `SELECT` on `md` and to small, short queries, so that a panel cannot slow down ingestion.

**The stream goes last under memory pressure.** `make test-spark` next to the running stack leaves less than 200 MiB in the VM, and the streaming JVM disappeared during such a run, most likely killed by the kernel. The test container now has `oom_score_adj` 1000 and the batch container 500. In the next two runs the kernel killed the test JVM and the stream kept running. With a 768m heap instead of 1g the tests fit, but only just.

## Consequences
- About 450 MiB more memory (see the README table). While a batch job runs, 550 MiB are left in the VM.
- Every new metric used in a panel or a rule must be described in `docs/metrics.md`; a unit test checks it.
- If the laptop sleeps, Prometheus sleeps too. Alerts cover a running stack, not a missing one.
