"""Contract tests for the EONET REST client; no network access is used."""

import requests
import pytest

from eonet_client import BASE_URL, fetch_endpoint


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


def install_transport(monkeypatch, response=None, expected_url=None, expected_params=None):
    captured = {}

    def fake_get(url, params=None, timeout=None):
        captured["url"] = url
        captured["params"] = params
        captured["timeout"] = timeout
        if expected_url is not None:
            assert url == expected_url
        if expected_params is not None:
            assert params == expected_params
        if response is None:
            raise requests.HTTPError("service unavailable")
        return response

    monkeypatch.setattr(requests, "get", fake_get)
    return captured


def test_fetch_endpoint_returns_parsed_json_and_sends_parameters(monkeypatch):
    payload = {"events": [{"id": "EONET_1"}]}
    install_transport(
        monkeypatch,
        FakeResponse(payload),
        expected_url=f"{BASE_URL}/events",
        expected_params={"days": 365},
    )

    assert fetch_endpoint("events", {"days": 365}) == payload


def test_fetch_endpoint_treats_missing_parameters_as_empty(monkeypatch):
    install_transport(
        monkeypatch,
        FakeResponse({"categories": []}),
        expected_url=f"{BASE_URL}/categories",
        expected_params={},
    )

    assert fetch_endpoint("categories", None) == {"categories": []}


def test_fetch_endpoint_propagates_http_errors(monkeypatch):
    install_transport(monkeypatch)

    with pytest.raises(requests.HTTPError, match="service unavailable"):
        fetch_endpoint("events")
