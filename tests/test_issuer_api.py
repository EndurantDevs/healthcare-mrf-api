# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import json
import types

import pytest
import sanic.exceptions

from api.endpoint.issuer import _row_to_dict, get_issuer_data, get_issuers


class FakeRow(dict):
    @property
    def _mapping(self):
        return self


class FakeResult:
    def __init__(self, rows=None, scalar_value=None):
        self._rows = rows or []
        self._scalar_value = scalar_value

    def first(self):
        return self._rows[0] if self._rows else None

    def __iter__(self):
        return iter(self._rows)

    def scalar(self):
        return self._scalar_value

    def all(self):
        return list(self._rows)


class FakeSession:
    def __init__(self, results):
        self._results = list(results)

    async def execute(self, *_args, **_kwargs):
        if not self._results:
            return FakeResult()
        return self._results.pop(0)


@pytest.mark.asyncio
async def test_get_issuer_data_not_found(monkeypatch):
    with pytest.raises(sanic.exceptions.NotFound):
        await get_issuer_data(
            types.SimpleNamespace(ctx=types.SimpleNamespace(sa_session=FakeSession([FakeResult([])]))),
            "999",
        )


@pytest.mark.asyncio
async def test_get_issuer_data(monkeypatch):
    issuer_row = FakeRow({"issuer_id": 1001, "issuer_name": "Issuer", "state": "WI"})
    plan_row = FakeRow(
        {
            "plan_id": "P123",
            "year": 2024,
            "issuer_id": 1001,
            "state": "WI",
            "plan_id_type": "HMO",
            "marketing_name": "Sample Plan",
            "summary_url": None,
            "marketing_url": None,
            "formulary_url": None,
            "plan_contact": None,
            "network": ["A"],
            "benefits": None,
            "last_updated_on": None,
            "checksum": 1,
            "network_checksum": 999,
            "network_tier_value": "PREFERRED",
        }
    )
    stats_row = FakeRow(
        {
            "total_drugs": 10,
            "auth_required": 4,
            "auth_not_required": 6,
            "step_required": 2,
            "step_not_required": 8,
            "quantity_limit": 3,
            "quantity_no_limit": 7,
        }
    )
    tier_rows = [("Tier 1", 6), ("unknown tier", 1)]

    session = FakeSession(
        [
            FakeResult([issuer_row]),
            FakeResult(scalar_value=2),
            FakeResult([plan_row]),
            FakeResult([stats_row]),
            FakeResult(tier_rows),
        ]
    )

    response = await get_issuer_data(types.SimpleNamespace(ctx=types.SimpleNamespace(sa_session=session)), "1001")
    issuer_data_payload = json.loads(response.body)
    assert issuer_data_payload["import_errors"] == 2
    assert issuer_data_payload["plans_count"] == 1
    assert issuer_data_payload["drug_summary"]["total_drugs"] == 10
    assert issuer_data_payload["drug_summary"]["quantity_limits"]["has_limit"] == 3
    assert issuer_data_payload["drug_summary"]["tiers"][0]["tier_slug"] == "tier_1"
    assert issuer_data_payload["drug_summary"]["tiers"][1]["tier_slug"] == "other"


@pytest.mark.asyncio
async def test_get_issuer_data_deduplicates_plan_rows_without_network_data():
    issuer_row = FakeRow({"issuer_id": 1001, "issuer_name": "Issuer", "state": "WI"})
    plan_row = FakeRow(
        {
            "plan_id": "P123",
            "year": 2024,
            "issuer_id": 1001,
            "network": None,
            "network_checksum": None,
            "network_tier_value": None,
        }
    )
    session = FakeSession(
        [
            FakeResult([issuer_row]),
            FakeResult(scalar_value=0),
            FakeResult([plan_row, plan_row]),
            FakeResult([]),
            FakeResult([]),
        ]
    )

    response = await get_issuer_data(
        types.SimpleNamespace(ctx=types.SimpleNamespace(sa_session=session)),
        "1001",
    )

    issuer_payload = json.loads(response.body)
    assert issuer_payload["plans_count"] == 1
    assert issuer_payload["plans"][0]["network"] == {"cmsgov_network": None}


@pytest.mark.asyncio
async def test_get_issuers_not_found(monkeypatch):
    with pytest.raises(sanic.exceptions.NotFound):
        await get_issuers(
            types.SimpleNamespace(args={}, ctx=types.SimpleNamespace(sa_session=FakeSession([FakeResult([])]))),
            None,
        )


@pytest.mark.asyncio
async def test_get_issuers(monkeypatch):
    issuer_rows = [
        FakeRow({"issuer_id": 1, "issuer_name": "A", "state": "WI"}),
        FakeRow({"issuer_id": 2, "issuer_name": "B", "state": "WI"}),
    ]
    error_rows = [(1, 2), (2, 3)]
    plan_rows = [(1, 5), (2, 6)]

    session = FakeSession(
        [
            FakeResult(issuer_rows),
            FakeResult(error_rows),
            FakeResult(plan_rows),
        ]
    )

    response = await get_issuers(types.SimpleNamespace(args={}, ctx=types.SimpleNamespace(sa_session=session)), None)
    payload = json.loads(response.body)
    assert len(payload) == 2
    assert payload[0]["import_errors"] == 2
    assert payload[1]["plan_count"] == 6


@pytest.mark.asyncio
async def test_get_issuers_with_state():
    issuer_rows = [FakeRow({"issuer_id": 1, "issuer_name": "A", "state": "WI"})]
    error_rows = [(1, 2)]
    plan_rows = [(1, 5)]
    session = FakeSession([FakeResult(issuer_rows), FakeResult(error_rows), FakeResult(plan_rows)])
    response = await get_issuers(types.SimpleNamespace(args={}, ctx=types.SimpleNamespace(sa_session=session)), "wi")
    payload = json.loads(response.body)
    assert payload[0]["plan_count"] == 5
    assert payload[0]["import_errors"] == 2


@pytest.mark.asyncio
async def test_get_issuers_supports_state_query_text_and_pagination():
    issuer_rows = [
        FakeRow({"issuer_id": 1, "issuer_name": "Alpha Health", "issuer_marketing_name": "Alpha", "state": "NY"}),
        FakeRow({"issuer_id": 2, "issuer_name": "Beta Health", "issuer_marketing_name": "Beta", "state": "NY"}),
    ]
    error_rows = [(1, 2), (2, 0)]
    plan_rows = [(1, 5), (2, 3)]
    session = FakeSession([FakeResult(issuer_rows), FakeResult(error_rows), FakeResult(plan_rows)])
    request = types.SimpleNamespace(
        args={"state": "ny", "q": "alpha", "page": "1", "limit": "1"},
        ctx=types.SimpleNamespace(sa_session=session),
    )
    response = await get_issuers(request, None)
    payload = json.loads(response.body)
    assert len(payload) == 1
    assert payload[0]["issuer_name"] == "Alpha Health"
    assert payload[0]["plan_count"] == 5


@pytest.mark.asyncio
async def test_get_issuers_rejects_invalid_state_code():
    request = types.SimpleNamespace(
        args={"state": "new-york"},
        ctx=types.SimpleNamespace(sa_session=FakeSession([FakeResult([])])),
    )
    with pytest.raises(sanic.exceptions.BadRequest):
        await get_issuers(request, None)


@pytest.mark.asyncio
async def test_get_issuers_not_found_after_q_filter():
    issuer_rows = [FakeRow({"issuer_id": 1, "issuer_name": "Alpha Health", "state": "NY"})]
    error_rows = [(1, 0)]
    plan_rows = [(1, 1)]
    session = FakeSession([FakeResult(issuer_rows), FakeResult(error_rows), FakeResult(plan_rows)])
    request = types.SimpleNamespace(
        args={"q": "does-not-exist"},
        ctx=types.SimpleNamespace(sa_session=session),
    )
    with pytest.raises(sanic.exceptions.NotFound):
        await get_issuers(request, None)


@pytest.mark.asyncio
async def test_get_issuer_data_missing_session():
    request = types.SimpleNamespace(ctx=types.SimpleNamespace(sa_session=None))
    with pytest.raises(RuntimeError):
        await get_issuer_data(request, "1")


def test_row_to_dict_plain_dict():
    assert _row_to_dict({"k": "v"}) == {"k": "v"}


def test_row_to_dict_mapping_attribute():
    class WithMapping:
        def __init__(self):
            self._mapping = {"a": 1}

    assert _row_to_dict(WithMapping()) == {"a": 1}


def test_row_to_dict_mapping_typeerror():
    class BadMapping:
        def __iter__(self):
            raise TypeError

    class WithBadMapping:
        def __init__(self):
            self._mapping = BadMapping()

    # Falls through to dict() fallback which returns {}
    assert _row_to_dict(WithBadMapping()) == {}


def test_row_to_dict_keys_getitem():
    class WithKeys:
        def __init__(self):
            self.values = {"b": 2}

        def keys(self):
            return self.values.keys()

        def __getitem__(self, item):
            return self.values[item]

    assert _row_to_dict(WithKeys()) == {"b": 2}


def test_row_to_dict_keys_typeerror():
    class KeysRow:
        def keys(self):
            return ["k"]

        def __getitem__(self, item):
            raise TypeError

    assert _row_to_dict(KeysRow()) == {}


def test_row_to_dict_handles_bad_iterable():
    class BadRow:
        def __iter__(self):
            raise TypeError

    assert _row_to_dict(BadRow()) == {}


def test_row_to_dict_dict_branch():
    class WeirdDict(dict):
        def __getattribute__(self, item):
            if item == "keys":
                raise AttributeError
            return super().__getattribute__(item)

        def __iter__(self):
            for item in super().items():
                yield item

    assert _row_to_dict(WeirdDict(k=1)) == {"k": 1}


@pytest.mark.asyncio
async def test_get_issuers_missing_session():
    request = types.SimpleNamespace(ctx=types.SimpleNamespace(sa_session=None), args={})
    with pytest.raises(RuntimeError):
        await get_issuers(request, None)


@pytest.mark.asyncio
async def test_get_issuer_data_falls_back_to_plans_and_marketing_attribute():
    plan_row = FakeRow(
        {
            "plan_id": "20001OH0010001",
            "year": 2027,
            "issuer_id": 20001,
            "state": "OH",
            "plan_id_type": "HMO",
            "marketing_name": "Synthetic Care Gold",
            "summary_url": None,
            "marketing_url": None,
            "formulary_url": None,
            "plan_contact": None,
            "network": None,
            "benefits": None,
            "last_updated_on": None,
            "checksum": 1,
            "network_checksum": None,
            "network_tier_value": None,
        }
    )
    session = FakeSession(
        [
            FakeResult([]),
            FakeResult([plan_row]),
            FakeResult(scalar_value="Synthetic Care Health"),
            FakeResult(scalar_value=0),
            FakeResult([]),
            FakeResult([]),
        ]
    )
    response = await get_issuer_data(
        types.SimpleNamespace(ctx=types.SimpleNamespace(sa_session=session)),
        "20001",
    )
    issuer_payload = json.loads(response.body)
    assert response.status == 200
    assert issuer_payload["issuer_id"] == 20001
    assert issuer_payload["state"] == "OH"
    assert issuer_payload["issuer_name"] == "Synthetic Care Health"
    assert issuer_payload["issuer_marketing_name"] == "Synthetic Care Health"
    assert issuer_payload["plans_count"] == 1
    assert issuer_payload["plans"][0]["plan_id"] == "20001OH0010001"


@pytest.mark.asyncio
async def test_get_issuer_data_falls_back_to_generated_name_without_attribute():
    plan_row = FakeRow(
        {
            "plan_id": "20002VA0010001",
            "year": 2026,
            "issuer_id": 20002,
            "state": "VA",
            "marketing_name": "Synthetic Dental",
            "network": None,
            "network_checksum": None,
            "network_tier_value": None,
        }
    )
    session = FakeSession(
        [
            FakeResult([]),
            FakeResult([plan_row]),
            FakeResult(scalar_value=None),
            FakeResult(scalar_value=1),
            FakeResult([]),
            FakeResult([]),
        ]
    )
    response = await get_issuer_data(
        types.SimpleNamespace(ctx=types.SimpleNamespace(sa_session=session)),
        "20002",
    )
    issuer_payload = json.loads(response.body)
    assert response.status == 200
    assert issuer_payload["issuer_id"] == 20002
    assert issuer_payload["state"] == "VA"
    assert issuer_payload["issuer_name"] == "Issuer 20002"
    assert issuer_payload["issuer_marketing_name"] == ""
    assert issuer_payload["import_errors"] == 1
    assert issuer_payload["plans_count"] == 1
