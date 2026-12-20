"""Lakekeeper bootstrap: idempotent, against a fake management API (httpx MockTransport)."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from csl.common import catalog
from csl.common.config import Settings


def make_settings() -> Settings:
    return Settings(
        _env_file=None,  # type: ignore[call-arg]
        s3_access_key="GKtest",
        s3_secret_key="secret",
        catalog_s3_endpoint="http://garage:3900",
    )


class FakeLakekeeper:
    def __init__(self, bootstrapped: bool = False, warehouses: list[str] | None = None) -> None:
        self.bootstrapped = bootstrapped
        self.warehouses = list(warehouses or [])
        self.created: list[dict[str, Any]] = []
        self.fail_create = False

    def handler(self, request: httpx.Request) -> httpx.Response:
        path, method = request.url.path, request.method
        if path == "/management/v1/info":
            return httpx.Response(200, json={"bootstrapped": self.bootstrapped})
        if path == "/management/v1/bootstrap" and method == "POST":
            if self.bootstrapped:
                return httpx.Response(400, json={"error": {"type": "CatalogAlreadyBootstrapped"}})
            self.bootstrapped = True
            return httpx.Response(204)
        if path == "/management/v1/warehouse" and method == "GET":
            return httpx.Response(200, json={"warehouses": [{"name": n} for n in self.warehouses]})
        if path == "/management/v1/warehouse" and method == "POST":
            if self.fail_create:
                return httpx.Response(400, json={"error": {"message": "storage validation"}})
            body = json.loads(request.content)
            self.created.append(body)
            self.warehouses.append(body["warehouse-name"])
            return httpx.Response(201, json={"warehouse-id": "w1"})
        return httpx.Response(404)

    def client(self) -> httpx.Client:
        return httpx.Client(
            base_url="http://lk/management", transport=httpx.MockTransport(self.handler)
        )


def test_init_bootstraps_and_creates_warehouse_once() -> None:
    fake = FakeLakekeeper()
    settings = make_settings()

    first = catalog.init(settings, fake.client())
    second = catalog.init(settings, fake.client())

    assert first == {"bootstrapped": True, "warehouse_created": True}
    assert second == {"bootstrapped": False, "warehouse_created": False}
    assert len(fake.created) == 1


def test_warehouse_uses_remote_signing_on_garage() -> None:
    body = catalog.warehouse_request(make_settings())
    profile = body["storage-profile"]
    assert profile["endpoint"] == "http://garage:3900"
    assert profile["sts-enabled"] is False and profile["remote-signing-enabled"] is True
    assert profile["path-style-access"] is True and profile["flavor"] == "s3-compat"
    assert body["storage-credential"]["aws-access-key-id"] == "GKtest"
    assert body["delete-profile"] == {"type": "hard"}


def test_storage_validation_error_is_raised() -> None:
    fake = FakeLakekeeper(bootstrapped=True)
    fake.fail_create = True
    with pytest.raises(RuntimeError, match="storage validation"):
        catalog.init(make_settings(), fake.client())


def test_wait_ready_times_out() -> None:
    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    client = httpx.Client(base_url="http://lk/management", transport=httpx.MockTransport(down))
    with pytest.raises(TimeoutError):
        catalog.wait_ready(client, attempts=2, delay_s=0)
