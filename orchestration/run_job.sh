#!/bin/bash
# One scheduled job. The lock keeps a second Spark JVM from starting next to a running one:
# the container has memory for one. Steps continue after a failure (a failed reconciliation is
# no reason to skip the trim); the exit code reports whether any step failed.
set -uo pipefail

job="${1:?usage: run_job.sh dq|hourly|daily}"
exec 9>/tmp/csl-batch.lock
flock 9

failed=0
step() {
  local started=$SECONDS code=0
  echo "job=$job step=\"$*\" status=started at=$(date -u +%FT%TZ)"
  "$@" || code=$?
  [ "$code" -eq 0 ] || failed=1
  local seconds=$((SECONDS - started)) name="${3##*.}"   # python -m csl.batch.NAME
  echo "job=$job step=\"$*\" exit=$code seconds=$seconds"
  python -m csl.batch.job_metrics --job "$job" --step "$name" --exit-code "$code" --seconds "$seconds"
}

ago() { date -u -d "$1 ago" +%FT%H:%M; }

case "$job" in
  dq)
    step python -m csl.quality.dq
    ;;
  hourly)
    step python -m csl.batch.maintenance
    # Up to 15 minutes ago: newer windows are still being written by the stream.
    step python -m csl.batch.reaggregate_late --from "$(ago '135 minutes')" --to "$(ago '15 minutes')"
    ;;
  daily)
    yesterday="$(date -u -d yesterday +%F)"
    step python -m csl.batch.backfill_dumps --gaps "$yesterday"
    step python -m csl.batch.reconcile --date "$yesterday"
    step python -m csl.batch.lakehouse_trim
    ;;
  *)
    echo "unknown job: $job" >&2
    exit 2
    ;;
esac
exit "$failed"
