# 0006 — Garage for object storage, Lakekeeper as the Iceberg REST catalog

- Status: accepted
- Date: 2026-12-18

## Context and problem statement
Iceberg tables need an S3-compatible object store and a catalog that keeps its state across restarts. The brief suggested a pinned MinIO tag, SeaweedFS or Garage for storage, and Lakekeeper, Nessie or the Iceberg REST fixture on JDBC for the catalog. The laptop limits (ADR 0002): 7.65 GiB Docker VM shared with other projects, and little free disk.

What was checked on 2026-12-18:
- `minio/minio` on Docker Hub returns 404 (repository gone), and `github.com/minio/minio` is archived (last push 2026-04-24). A pinned old tag would be an unmaintained server.
- `dxflrs/garage:v2.6.0`: 28 MB, multi-arch (amd64, arm64, arm, 386). Since v2.3 `garage server --single-node --default-bucket` creates the layout, an access key and a bucket from `GARAGE_DEFAULT_*` env vars, so no init container is needed (tried on a throwaway container first).
- `chrislusf/seaweedfs:4.58`: ~300 MB; master + volume + filer + S3 gateway are more moving parts.
- `quay.io/lakekeeper/catalog:v0.15.3`: 69 MB Rust binary, arm64 image, state in Postgres.
- `apache/iceberg-rest-fixture`: newest tag 1.10.1 (Iceberg 1.12.0 is current); it is a test fixture, not a supported server.
- `projectnessie/nessie` on Docker Hub stops at 0.76.6 (2024); current releases (0.110.x) are on ghcr.io and the server is a JVM (Quarkus).

## Decision outcome
**Garage v2.6.0** (single node, sqlite metadata, `mem_limit` 128 MB) and **Lakekeeper v0.15.3** on **Postgres 17.7-alpine** (256 MB each).

- Bootstrapping and the warehouse are created by `python -m csl.common.catalog init` (compose service `catalog-init`), which is idempotent: it checks `/management/v1/info` and the warehouse list before creating anything. Lakekeeper validates the storage profile by writing and deleting a test object, so a wrong key or endpoint fails at init, not in a Spark job.
- **Remote signing instead of vended credentials.** Garage has no STS, so the warehouse sets `sts-enabled: false`, `remote-signing-enabled: true`. Spark sends `X-Iceberg-Access-Delegation: remote-signing` and gets the endpoint, region and signer URL per table; it never holds the Garage key. Lakekeeper's storage docs name Garage among the stores that verify every signed header, which is what makes remote signing safe (they warn that MinIO and SeaweedFS do not).
- `delete-profile: hard`: expired snapshots and orphan files must really free space on a laptop disk.
- The catalog API lives under `/catalog`, the management API under `/management`, both on host port 8181. Postgres has no host port (5432 is commonly taken).

### Consequences
- Garage implements the S3 calls Iceberg's S3FileIO uses (put, get, ranged get, list, delete, multipart). Object tagging and bucket policies are not implemented, and Lakekeeper's soft deletion is not used.
- Clients outside the compose network (host scripts) get `http://garage:3900` as the table endpoint and cannot resolve it; lakehouse queries run inside the Spark image (`make sql`).
- Fallback, not needed: Iceberg REST fixture + JDBC on sqlite.

### Amendment 2026-12-20: durability settings and memory
- On 2026-12-19 the host disk filled up and the Docker VM lost writes. Garage's sqlite metadata was left "malformed", with blocks missing. Its defaults (`metadata_fsync = false`, `data_fsync = false`) run sqlite with `PRAGMA synchronous = OFF`. Both are now `true`, and `metadata_auto_snapshot_interval = "6h"` keeps two copies of the metadata DB. Spark writes a few MB per batch, so the slower writes do not matter here. The lakehouse was rebuilt from Kafka. Details: `docs/evidence/incident_disk_full_2026-12-19.txt`.
- Lakekeeper parses a table's whole metadata JSON per request. With ~2 800 snapshots per table (18 h of 10 s commits from four queries), 256 MiB was not enough and it was OOM-killed. The limit is now 512 MiB, and `make lakehouse-trim` expires snapshots older than one hour.
