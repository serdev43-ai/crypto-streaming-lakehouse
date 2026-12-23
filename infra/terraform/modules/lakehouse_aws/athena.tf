resource "aws_athena_workgroup" "this" {
  name          = local.name
  description   = "Ad-hoc SQL on silver and gold"
  force_destroy = true # saved queries go with the workgroup

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.athena_scan_limit_bytes
    # Athena keeps the results itself (24 h, encrypted): no results bucket to secure and empty.
    managed_query_results_configuration {
      enabled = true
    }
  }
  tags = local.tags
}

locals {
  gold   = aws_glue_catalog_database.this["gold"].name
  silver = aws_glue_catalog_database.this["silver"].name

  queries = {
    latest_candles = {
      database = local.gold
      about    = "Newest final 1-minute candle per symbol"
      sql      = <<-SQL
        SELECT symbol, max_by(close, window_start) AS close, max(window_start) AS window_start
        FROM ohlcv_1m
        WHERE is_final AND window_start > current_timestamp - INTERVAL '1' HOUR
        GROUP BY symbol
        ORDER BY symbol
      SQL
    }
    duplicate_trades = {
      database = local.silver
      about    = "Proof of the exactly-once result: must return no rows"
      sql      = <<-SQL
        SELECT symbol, trade_id, count(*) AS copies
        FROM trades
        WHERE trade_time > current_timestamp - INTERVAL '1' DAY
        GROUP BY symbol, trade_id
        HAVING count(*) > 1
      SQL
    }
    candles_one_hour_ago = {
      database = local.gold
      about    = "Time travel: the table as it was an hour ago"
      sql      = <<-SQL
        SELECT count(*) AS candles, max(window_start) AS newest
        FROM ohlcv_1m FOR TIMESTAMP AS OF (current_timestamp - INTERVAL '1' HOUR)
      SQL
    }
  }
}

resource "aws_athena_named_query" "this" {
  for_each    = local.queries
  name        = each.key
  description = each.value.about
  workgroup   = aws_athena_workgroup.this.id
  database    = each.value.database
  query       = each.value.sql
}
