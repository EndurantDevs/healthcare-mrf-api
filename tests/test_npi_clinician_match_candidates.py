"""Clinician-name matching through the normal provider candidate route."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import sanic.exceptions
from sanic.request.parameters import RequestParameters

from api import match_candidate_names
from api.endpoint import npi as npi_module
from tests.test_npi_match_candidates import _request


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["", "  ", "Single", "Surname, ", "a" * 161, "12, 34", "Aster\tVale"])
async def test_invalid_clinician_name(name):
    with pytest.raises(sanic.exceptions.InvalidUsage, match="clinician_name"):
        await npi_module._normalize_match_candidate_params(_request({"phone": "2125550100", "clinician_name": name}))


@pytest.mark.asyncio
async def test_repeated_clinician_name():
    args = RequestParameters({"phone": ["2125550100"], "clinician_name": ["Aster Vale", "Fern North"]})
    with pytest.raises(sanic.exceptions.InvalidUsage, match="supply clinician_name once"):
        await npi_module._normalize_match_candidate_params(_request(args))


@pytest.mark.asyncio
async def test_clinician_name_requires_person_and_locator():
    with pytest.raises(sanic.exceptions.InvalidUsage, match="locator"):
        await npi_module._normalize_match_candidate_params(_request({"clinician_name": "Aster Vale"}))
    with pytest.raises(sanic.exceptions.InvalidUsage, match="individual"):
        await npi_module._normalize_match_candidate_params(
            _request({"clinician_name": "Aster Vale", "entity_kind": "organization", "phone": "2125550100"})
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "locator,expected",
    [
        ({"address_key": "11111111-1111-1111-1111-111111111111"}, [(4, "exact"), (5, "exact"), (2, "relaxed_first")]),
        ({"phone": "2125550100"}, [(4, "exact"), (5, "exact")]),
    ],
)
async def test_name_lookup_precedes_caps(monkeypatch, locator, expected):
    def person(npi, first, last, **extra):
        return {"npi": npi, "provider_first_name": first, "provider_last_name": last, **extra}

    corpus = [
        person(1, "Hollis", "Vale"),
        person(2, "Astor", "Vale"),
        person(3, "Rowan", "Grove"),
        person(4, "Fern", "North", provider_other_first_name="Aster", provider_other_last_name="Vale"),
        person(5, "Aster", "Vale"),
    ]
    scan_cursors = []

    async def execute(query, bindings, session):
        sql = str(query)
        if "after_npi" in bindings:
            assert "ORDER BY npi LIMIT :name_page_size" in sql
            assert "LIMIT :candidate_limit" not in sql
            assert "nf.entity_type_code = :entity_type_code" in sql
            scan_cursors.append(bindings["after_npi"])
            rows = [clinician for clinician in corpus if clinician["npi"] > bindings["after_npi"]][
                : bindings["name_page_size"]
            ]
            return SimpleNamespace(mappings=lambda: SimpleNamespace(all=lambda: rows))
        assert "= ANY(CAST(:matched_npis AS bigint[]))" in sql
        assert set(bindings["matched_npis"]) == {npi for npi, _ in expected}
        matched_rows = [
            dict(clinician, entity_type_code=1, taxonomy_list=[])
            for clinician in corpus
            if clinician["npi"] in bindings["matched_npis"]
        ]
        return SimpleNamespace(all=lambda: matched_rows)

    monkeypatch.setattr(match_candidate_names, "_NAME_PAGE_SIZE", 2)
    monkeypatch.setattr(npi_module, "_address_serving_table_sql", AsyncMock(return_value="mrf.entity_address_unified"))
    monkeypatch.setattr(npi_module, "_execute_match_candidate_query", execute)
    enrichment = AsyncMock(return_value={})
    monkeypatch.setattr(npi_module, "_fetch_provider_enrichment_summary_map", enrichment)
    route_response = await npi_module.match_candidates(_request({**locator, "clinician_name": "Vale, Aster"}))
    response_body = json.loads(route_response.body)
    assert response_body["query"]["entity_kind"] == "individual"
    assert [
        (clinician["npi"], clinician["clinician_name_match"]) for clinician in response_body["candidates"]
    ] == expected
    assert scan_cursors == [0, 2, 4]
    assert set(enrichment.await_args.args[0]) == {npi for npi, _ in expected}
