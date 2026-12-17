# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import json
import types
from datetime import datetime
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

import pytest

MODULE_PATH = Path(__file__).resolve().parents[1] / "api" / "endpoint" / "coverage.py"
MODULE_SPEC = spec_from_file_location("coverage_endpoint_unit", MODULE_PATH)
coverage_module = module_from_spec(MODULE_SPEC)
assert MODULE_SPEC and MODULE_SPEC.loader
MODULE_SPEC.loader.exec_module(coverage_module)

coverage_statistics = coverage_module.coverage_statistics


class FakeResult:
    def __init__(self, scalar=None):
        self._scalar = scalar

    def scalar(self):
        return self._scalar


class FakeYearsResult:
    def __init__(self, years):
        self._years = list(years)

    def scalars(self):
        return types.SimpleNamespace(all=lambda: list(self._years))


class FakeSession:
    def __init__(self, results=None):
        self._results = list(results or [])

    async def execute(self, *_args, **_kwargs):
        if not self._results:
            return FakeResult(0)
        return self._results.pop(0)


def make_request(results=None):
    session = FakeSession(results)
    return types.SimpleNamespace(ctx=types.SimpleNamespace(sa_session=session))


def test_coverage_helpers_require_session_and_use_default_schema():
    with pytest.raises(RuntimeError, match="session not available"):
        coverage_module._get_session(types.SimpleNamespace(ctx=types.SimpleNamespace(sa_session=None)))
    table = types.SimpleNamespace(schema=None, name="sample")
    assert coverage_module._qualified_table_name(table) == "mrf.sample"


@pytest.mark.asyncio
async def test_coverage_statistics_success(monkeypatch):
    async def _is_every_table_present(_session, _table):
        return True

    monkeypatch.setattr(coverage_module, "_is_table_available", _is_every_table_present)

    request = make_request(
        [
            FakeResult(datetime(2026, 3, 5, 11, 58, 22)),
            FakeResult(14311),
            FakeResult(735),
            FakeResult(1259245),
            FakeResult(20884),
            FakeResult(1175281),
            FakeResult(9297),
            FakeResult(8738),
            FakeResult(1158735),
            FakeResult(7441),
            FakeResult(3214),
            FakeResult(12692040),
            FakeResult(1259245),
            FakeYearsResult([2024, 2023]),
            FakeResult(1104162),
            FakeResult(3144),
        ]
    )

    response = await coverage_statistics(request)
    response_payload = json.loads(response.body)

    assert response_payload == {
        "snapshot_date": "2026-03-05T11:58:22",
        "marketplace_plans": 14311,
        "marketplace_issuers": 735,
        "provider_coverage_profiles": 1259245,
        "medicare_clinicians": 1158735,
        "hospitals_with_medicare_enrollment": 8738,
        "providers_with_procedure_history": 1175281,
        "procedure_codes_tracked": 9297,
        "zip_codes_with_procedure_coverage": 20884,
        "active_medicare_pharmacies": 7441,
        "formularies_tracked": 3214,
        "drug_coverage_rows": 12692040,
        "providers_with_quality_scores": 1259245,
        "quality_score_years": [2024, 2023],
        "latest_quality_score_year": 2024,
        "providers_with_prescription_history": 1104162,
        "prescription_codes_tracked": 3144,
    }


@pytest.mark.asyncio
async def test_coverage_statistics_missing_tables_return_zero(monkeypatch):
    async def _is_every_table_missing(_session, _table):
        return False

    monkeypatch.setattr(coverage_module, "_is_table_available", _is_every_table_missing)

    request = make_request([])
    response = await coverage_statistics(request)
    response_payload = json.loads(response.body)

    int_fields = {
        "marketplace_plans",
        "marketplace_issuers",
        "provider_coverage_profiles",
        "medicare_clinicians",
        "hospitals_with_medicare_enrollment",
        "providers_with_procedure_history",
        "procedure_codes_tracked",
        "zip_codes_with_procedure_coverage",
        "active_medicare_pharmacies",
        "formularies_tracked",
        "drug_coverage_rows",
        "providers_with_quality_scores",
        "providers_with_prescription_history",
        "prescription_codes_tracked",
    }

    assert isinstance(response_payload.get("snapshot_date"), str)
    assert response_payload["snapshot_date"]
    for field in int_fields:
        assert response_payload[field] == 0
        assert isinstance(response_payload[field], int)


@pytest.mark.asyncio
async def test_coverage_statistics_uses_snapshot_and_procedure_fallbacks(
    monkeypatch,
):
    present_table_names = {
        coverage_module.import_history_table.name,
        coverage_module.pricing_provider_table.name,
        coverage_module.provider_enrichment_summary_table.name,
    }

    async def _is_selected_table_present(_session, table):
        return table.name in present_table_names

    monkeypatch.setattr(
        coverage_module,
        "_is_table_available",
        _is_selected_table_present,
    )
    request = make_request(
        [
            FakeResult(None),
            FakeResult(100),
            FakeResult(20),
            FakeResult(30),
            FakeResult(4),
        ]
    )

    response = await coverage_statistics(request)
    response_payload = json.loads(response.body)

    assert response_payload["provider_coverage_profiles"] == 100
    assert response_payload["zip_codes_with_procedure_coverage"] == 20
    assert response_payload["providers_with_procedure_history"] == 30
    assert response_payload["hospitals_with_medicare_enrollment"] == 4
    assert response_payload["medicare_clinicians"] == 0
