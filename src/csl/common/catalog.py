"""Lakekeeper (Iceberg REST catalog) bootstrap: one idempotent ops step.

A fresh Lakekeeper must be *bootstrapped* once (accepting its terms, choosing the first admin)
and then needs a *warehouse*: a name that maps to a storage location plus the credentials the
catalog uses for it. Both are management-API calls, kept out of the Spark jobs so that a job
never creates infrastructure as a side effect.

Storage access: Garage has no STS, so the warehouse disables credential vending and uses
remote signing: Spark asks Lakekeeper to sign each S3 request, and only Lakekeeper holds the
Garage key. Lakekeeper's docs list Garage among stores that verify every signed header,
which is what makes remote signing safe there (ADR 0006).

CLI:
    python -m csl.common.catalog init
"""

from __future__ import annotations

import argparse
import sys
import time
from typing import Any

import httpx

from csl.common.config import Settings, get_settings
from csl.common.logging import configure_logging, get_logger

log = get_logger(__name__)


def warehouse_request(settings: Settings) -> dict[str, Any]:
    """Body of POST /management/v1/warehouse for the Garage bucket."""
    return {
        "warehouse-name": settings.iceberg_warehouse,
        "storage-profile": {
            "type": "s3",
            "bucket": settings.s3_bucket,
            "key-prefix": settings.iceberg_warehouse,
            "endpoint": settings.catalog_s3_endpoint or settings.s3_endpoint,
            "region": settings.s3_region,
            "path-style-access": True,
            "flavor": "s3-compat",
            "sts-enabled": False,
            "remote-signing-enabled": True,
        },
        "storage-credential": {
            "type": "s3",
            "credential-type": "access-key",
            "aws-access-key-id": settings.s3_access_key,
            "aws-secret-access-key": settings.s3_secret_key,
        },
        # Hard delete: expire_snapshots / remove_orphan_files must really free space on a
        # laptop disk; soft deletion would keep dropped files around.
        "delete-profile": {"type": "hard"},
    }


def ensure_bootstrapped(client: httpx.Client) -> bool:
    """Bootstrap once. Returns True if this call did it, False if it was already done."""
    info = client.get("/v1/info")
    info.raise_for_status()
    if info.json().get("bootstrapped"):
        return False
    resp = client.post("/v1/bootstrap", json={"accept-terms-of-use": True})
    if resp.status_code == 400 and "AlreadyBootstrapped" in resp.text:
        return False  # lost a race with another init run
    resp.raise_for_status()
    return True


def ensure_warehouse(client: httpx.Client, settings: Settings) -> bool:
    """Create the warehouse if no warehouse of that name exists. True if created."""
    resp = client.get("/v1/warehouse")
    resp.raise_for_status()
    names = {w["name"] for w in resp.json().get("warehouses", [])}
    if settings.iceberg_warehouse in names:
        return False
    created = client.post("/v1/warehouse", json=warehouse_request(settings))
    if created.status_code >= 400:
        # Lakekeeper validates the storage (writes and deletes a test object) before saving,
        # so a wrong key or endpoint fails here with a readable message.
        raise RuntimeError(f"warehouse create failed: {created.status_code} {created.text}")
    return True


def wait_ready(client: httpx.Client, attempts: int = 30, delay_s: float = 1.0) -> None:
    """Compose waits for the healthcheck, but a host run may start before the server is up."""
    for attempt in range(1, attempts + 1):
        try:
            if client.get("/v1/info").status_code == 200:
                return
        except httpx.TransportError:
            pass
        if attempt < attempts:
            time.sleep(delay_s)
    raise TimeoutError("Lakekeeper management API did not become ready")


def init(settings: Settings, client: httpx.Client | None = None) -> dict[str, bool]:
    own = client is None
    client = client or httpx.Client(base_url=settings.iceberg_management_uri, timeout=30)
    try:
        wait_ready(client)
        result = {
            "bootstrapped": ensure_bootstrapped(client),
            "warehouse_created": ensure_warehouse(client, settings),
        }
    finally:
        if own:
            client.close()
    log.info("catalog_ready", warehouse=settings.iceberg_warehouse, **result)
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["init"])
    parser.parse_args(argv)
    settings = get_settings()
    configure_logging(settings.log_level, json=settings.log_json)
    init(settings)
    return 0


if __name__ == "__main__":
    sys.exit(main())
