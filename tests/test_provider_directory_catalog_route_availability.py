# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Full A6 catalog advertisement and fresh executor route validation."""

import copy
import json

import pytest

from api import provider_directory_sources as catalog
from api.provider_directory_source_worker import ROUTES_ENV, _configured_routes, has_fresh_source_route
from process import provider_directory_excellus as excellus

SOURCE = excellus.SOURCE_ID
BASE = excellus.API_BASE
IMAGE = "ghcr.io/example/worker@sha256:" + "a" * 64


def fresh_route():
    return {
        "root_run_id": None,
        "source_id": SOURCE,
        "endpoint_scope": BASE,
        "image": IMAGE,
        "secret_name": "source-runtime",
    }


def test_full_a6_excellus_advertised_without_route_gating(monkeypatch):
    monkeypatch.delenv(ROUTES_ENV, raising=False)
    without_route = catalog.provider_directory_source_catalog()
    monkeypatch.setenv(ROUTES_ENV, json.dumps([fresh_route()]))
    with_route = catalog.provider_directory_source_catalog()
    assert without_route == with_route
    entry = next(item for item in without_route["items"] if item["source_ids"] == [SOURCE])
    assert entry["runnable"] is True
    assert entry["profile_enabled"] is True
    assert entry["resource_profile"] == "A6"
    assert entry["resources"] == list(excellus.RESOURCES)
    assert not entry.get("coverage_warning")


@pytest.mark.parametrize(
    "field,value",
    [
        ("root_run_id", "run_" + "a" * 32),
        ("source_id", "other-source"),
        ("endpoint_scope", "https://example.org/fhir"),
        ("endpoint_scope", BASE + "/"),
    ],
)
def test_has_fresh_source_route_requires_exact_match(monkeypatch, field, value):
    route = fresh_route()
    route[field] = value
    monkeypatch.setenv(ROUTES_ENV, json.dumps([route]))
    assert has_fresh_source_route(SOURCE, BASE) is False


@pytest.mark.parametrize("mutation", ["tag", "secret", "duplicate", "json"])
def test_malformed_routes_raise_and_disable_route_match(monkeypatch, mutation):
    route = fresh_route()
    routes = [route]
    if mutation == "tag":
        route["image"] = "ghcr.io/example/worker:latest"
    elif mutation == "secret":
        route.pop("secret_name")
    elif mutation == "duplicate":
        routes.append(copy.deepcopy(route))
    monkeypatch.setenv(ROUTES_ENV, "{" if mutation == "json" else json.dumps(routes))
    with pytest.raises(ValueError, match="fhir_source_worker_route_invalid"):
        _configured_routes()
    assert has_fresh_source_route(SOURCE, BASE) is False


def test_valid_fresh_source_route_matches_exact_scope(monkeypatch):
    monkeypatch.setenv(ROUTES_ENV, json.dumps([fresh_route()]))
    assert has_fresh_source_route(SOURCE, BASE) is True
