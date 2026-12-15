"""Minimal HTTP client for the monitored service's telemetry and control endpoints."""
from __future__ import annotations

import json
import urllib.request
from typing import Any, Protocol


class ServiceClient(Protocol):
    name: str

    def get(self, path: str) -> Any: ...

    def post(self, path: str, body: dict) -> Any: ...


class HttpServiceClient:
    def __init__(self, base_url: str, name: str = "checkout", timeout_s: float = 5.0):
        self.base_url = base_url.rstrip("/")
        self.name = name
        self.timeout_s = timeout_s
        # Talk to the service directly, never through an outbound proxy.
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def get(self, path: str) -> Any:
        with self._opener.open(self.base_url + path, timeout=self.timeout_s) as r:
            return json.loads(r.read())

    def post(self, path: str, body: dict) -> Any:
        req = urllib.request.Request(self.base_url + path, data=json.dumps(body).encode(),
                                     headers={"content-type": "application/json"}, method="POST")
        with self._opener.open(req, timeout=self.timeout_s) as r:
            return json.loads(r.read())


class TestClientServiceClient:
    __test__ = False  # not a pytest test class
    """Adapter over fastapi.testclient.TestClient, for tests."""

    def __init__(self, client, name: str = "checkout"):
        self.client = client
        self.name = name

    def get(self, path: str) -> Any:
        return self.client.get(path).json()

    def post(self, path: str, body: dict) -> Any:
        return self.client.post(path, json=body).json()
