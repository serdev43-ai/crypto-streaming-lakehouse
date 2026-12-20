-- Medallion namespaces in the Lakekeeper warehouse. Idempotent: run by `make iceberg-init`
-- and by the streaming app at start-up.
CREATE NAMESPACE IF NOT EXISTS bronze;
CREATE NAMESPACE IF NOT EXISTS silver;
CREATE NAMESPACE IF NOT EXISTS gold;
