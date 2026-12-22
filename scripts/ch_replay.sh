#!/usr/bin/env bash
# Make ClickHouse read md.trades.v1 again from a point in time.
#
# For rows that ClickHouse lost although their Kafka offsets were committed (power loss
# before fsync, a dropped part). Safe to repeat: md.trades is a ReplacingMergeTree keyed by
# (symbol, trade_id). Trades only: md.quotes does not deduplicate.
#
# usage: scripts/ch_replay.sh 2026-12-21T15:50   (UTC)
set -euo pipefail

SINCE="${1:?usage: ch_replay.sh <UTC time, e.g. 2026-12-21T15:50>}"
GROUP=ch-serving-trades
CH=csl-clickhouse-1
BROKER=csl-redpanda-1

to_epoch='import sys, datetime as d; print(int(d.datetime.fromisoformat(sys.argv[1]).replace(tzinfo=d.timezone.utc).timestamp()))'
EPOCH="$(python3 -c "$to_epoch" "$SINCE")"

ch() {
  docker exec -i "$CH" sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"' <<<"$1"
}

# Offsets can only be moved while the group has no members, so the consumer is detached
# first. It is always attached again, also when the seek fails.
ch "DETACH TABLE md.trades_queue"
trap 'ch "ATTACH TABLE md.trades_queue"; echo "consumer attached"' EXIT

for _ in $(seq 1 20); do
  if docker exec "$BROKER" rpk group describe "$GROUP" | grep -qE '^STATE +Empty'; then
    docker exec "$BROKER" rpk group seek "$GROUP" --topics md.trades.v1 --to "$EPOCH"
    exit 0
  fi
  sleep 3
done
echo "group $GROUP still has members after 60 s, offsets not changed" >&2
exit 1
