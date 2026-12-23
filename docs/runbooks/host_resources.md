# Disk or memory of the machine is running out

The most frequent real failure of this setup: a full disk on 2026-12-19 and 2026-12-22, no memory on 2026-12-23 (`docs/evidence/incident_*`).

## Symptoms
- `HostDiskLow` (< 8 GiB), `HostDiskCritical` (< 4 GiB), `StorageDiskHigh`, `VmMemoryLow` (< 400 MiB), several `TargetDown` at once.
- `docker` commands hang, files in the VM become read-only (`I/O error, dev vda`).
- Pipeline Health: "Host disk free", "Memory".

## Disk
```bash
df -h /System/Volumes/Data
```
```bash
docker system df
```

1. **Below 4 GiB: stop the stack first**, then clean up. A full disk damages checkpoints, a clean stop does not:
```bash
make down
```
2. Check the swap first: `sysctl vm.swapusage`. When the laptop runs out of memory, macOS writes swap files to the same disk. On 2026-12-23 they took 10 GB while a game editor and a local language model ran next to the stack; stopping the stack gave 10 GB of disk back within a minute.
   Then look for what else grew. It is often outside this project (build output, simulators). Do not delete what you do not know.
3. Our part: `make lakehouse-trim` for old days. Build cache and images are shared with other projects, so no `docker system prune`.
4. `make up-batch`. The driver repairs checkpoint files that ended with 0 bytes (`torn_batch_*` in the log).

If the daemon hangs after the disk was full, restart Docker Desktop.

## Memory
```bash
docker stats --no-stream --format '{{.MemUsage}}\t{{.Name}}' | sort -hr | head
```

The Docker VM has 7.65 GiB for all projects. When it is empty the kernel kills the largest process of the VM, whoever it belongs to, and that is often our Spark driver. Containers without a limit in other projects are the usual reason.

1. Free our own optional part: `docker stop csl-grafana-1 csl-batch-1`. Alerts and the stream keep running.
   If that is not enough, stop the driver cleanly, before the kernel does it: `docker stop -t 60 csl-spark-streaming-1`. Kafka keeps about 4 hours. After ten minutes of standstill it caught up within two (2026-12-23).
2. Ask the owner of the other containers to stop them or to set a limit.
3. The driver restarts by itself. Start `batch` again only with 1.6 GiB free, because each job is a second JVM.

## Verification
```bash
make drill-proof FROM=2026-12-23T07:59 TO=2026-12-23T08:09
```
```bash
make verify-serving
```
