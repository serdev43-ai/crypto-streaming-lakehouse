#!/usr/bin/env bash
# Create the market-data topics idempotently and (re)apply their configs.
# Runs inside the redpanda image (rpk); RPK_BROKERS points at the broker.
set -euo pipefail

PARTS="${TOPIC_PARTITIONS:-6}"
RET_MS="${TOPIC_RETENTION_MS:-604800000}"        # 7 days
RET_BYTES="${TOPIC_RETENTION_BYTES:-268435456}"  # per partition; caps disk use on a laptop
SEG_BYTES="${TOPIC_SEGMENT_BYTES:-33554432}"     # small segments so retention can trim early

ensure_topic() {
  local name="$1" partitions="$2"
  if rpk topic describe "$name" >/dev/null 2>&1; then
    echo "exists:  $name"
  else
    rpk topic create "$name" --partitions "$partitions" --replicas 1
  fi
  # alter-config is idempotent, so config changes in .env apply on the next `make up`.
  # write.caching: dev-container mode turns it on, so acks=all returned before fsync, and a
  # power loss on 2026-12-21 dropped the log tail and reused its offsets. false = fsync first.
  rpk topic alter-config "$name" \
    --set "write.caching=false" \
    --set "retention.ms=$RET_MS" \
    --set "retention.bytes=$RET_BYTES" \
    --set "segment.bytes=$SEG_BYTES" \
    --set "cleanup.policy=delete" >/dev/null
}

ensure_topic md.trades.v1 "$PARTS"
ensure_topic md.quotes.v1 "$PARTS"
ensure_topic md.trades.backfill.v1 "$PARTS"
ensure_topic md.dlq.v1 1

rpk topic list
for t in md.trades.v1 md.dlq.v1; do
  rpk topic describe "$t" --print-configs | grep -E '^(retention\.(ms|bytes)|segment\.bytes|write\.caching|cleanup\.policy) '
done
