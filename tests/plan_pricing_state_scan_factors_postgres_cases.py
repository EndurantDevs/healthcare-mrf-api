# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compare physical and factorized state scan pages on the same priced providers."""

import os
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import meteorjson as orjson
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from api import plan_pricing_projection_contract as contract
from api import plan_pricing_projection_factor_generation as factor_generation
from api import plan_pricing_state_scan as scan
from api.billing_search_cursor import BillingSearchCursorGenerationExpired
from api.plan_pricing_projection_factor_prices import FactorCodePrices
from api.plan_pricing_projection_factor_storage import code_packets, factor_schema
from api.plan_pricing_provider_factor_pack import pack_provider_factors
from api.plan_pricing_state_scan_factors import StateScanFactorReader
from tests.test_plan_pricing_projection_postgres import POSTGRES_DSN_ENV, TEST_DATABASE_PATTERN, _sqlalchemy_async_dsn
from tests.test_plan_pricing_state_scan import _args, _binding, _keyring, _selection
from tests.test_plan_pricing_state_scan_hydration import _address, _install_price_mocks, _occurrence, _provider_fragment

IDENTITY = ("CPT", "27447")
NPIS = (1000000001, 1000000002, 1000000003)


async def _insert_state_providers(connection, schemas, projection):
    """Populate the same addresses for both statewide readers."""
    for schema in schemas:
        for npi in NPIS:
            fragment = _provider_fragment(
                npi, _address("1 Example Street", "Ann Arbor", "48104", f"office-{npi}"), taxonomy_codes=["207X00000X"]
            )
            await connection.execute(
                text(f"INSERT INTO \"{schema}\".plan_pricing_provider_state VALUES (:p,'MI',:npi,:f)"),
                {"p": projection, "npi": npi, "f": fragment},
            )


async def _create_storage(connection, v4, v5, projection):
    """Install equivalent statewide inputs in the two published storage formats."""
    columns_by_name = {
        "plan_pricing_provider_state": "projection_id text,state text,npi bigint,provider_fragment bytea",
        "plan_pricing_provider_membership": "projection_id text,binding_ordinal int,provider_set_key bigint,npi bigint",
        "plan_pricing_rate_occurrence": """projection_id text, code_system text, code text, binding_ordinal int,
            occurrence_ordinal int, provider_set_key bigint, provider_set_ref text, price_key bigint, price_set_ref text,
            rate_pack_ref text, source_artifact_key bigint, provider_count int, group_fragment jsonb,
            occurrence_multiplicity bigint""",
        "plan_pricing_provider_cell": "geo_cell text,npi bigint",
        "plan_pricing_prewarm_shape": "shape text",
    }
    await connection.execute(text(f'CREATE SCHEMA "{v4}"'))
    for name, columns in columns_by_name.items():
        await connection.execute(text(f'CREATE TABLE "{v4}".{name} ({columns})'))
    assert await factor_generation.create_storage(connection, projection) == v5
    await _insert_state_providers(connection, (v4, v5), projection)
    await connection.execute(
        text(f'''INSERT INTO "{v5}".plan_pricing_factor_provider VALUES
        (0,{NPIS[0]},ARRAY[10,20],:both), (0,{NPIS[1]},ARRAY[20],:second), (1,{NPIS[2]},ARRAY[10],:first)'''),
        {
            "both": pack_provider_factors([10, 20]),
            "second": pack_provider_factors([20]),
            "first": pack_provider_factors([10]),
        },
    )
    await connection.execute(
        text(f'''INSERT INTO "{v5}".plan_pricing_factor_set VALUES
        (0,7,2,ARRAY[10,20]), (0,8,1,ARRAY[10]), (1,7,1,ARRAY[10])''')
    )
    await connection.execute(
        text(f'''INSERT INTO "{v4}".plan_pricing_provider_membership VALUES
        (:p,0,7,{NPIS[0]}), (:p,0,8,{NPIS[0]}), (:p,0,7,{NPIS[1]}), (:p,1,7,{NPIS[2]})'''),
        {"p": projection},
    )
    for ordinal, multiplicity in ((0, 2), (1, scan.STATE_SCAN_RATE_OCCURRENCE_LIMIT + 1)):
        occurrence_by_field = {
            **_occurrence(NPIS[0]),
            "binding_ordinal": ordinal,
            "occurrence_multiplicity": multiplicity,
        }
        occurrence_by_field["group_fragment"] = orjson.dumps(occurrence_by_field["group_fragment"]).decode()
        await connection.execute(
            text(f'''INSERT INTO "{v4}".plan_pricing_rate_occurrence VALUES (
            :p,:system,:code,:binding_ordinal,0,:provider_set_key,:provider_set_ref,:price_key,:price_set_ref,:rate_pack_ref,
            :source_artifact_key,:provider_count,CAST(:group_fragment AS jsonb),:occurrence_multiplicity)'''),
            {**occurrence_by_field, "p": projection, "system": IDENTITY[0], "code": IDENTITY[1]},
        )
        facts = FactorCodePrices(multiplicity, {7: ((Decimal("10.00"), multiplicity),)}, (occurrence_by_field,))
        for packet in code_packets(ordinal, IDENTITY, facts):
            await connection.exec_driver_sql(
                f'INSERT INTO "{v5}".plan_pricing_factor_code_pack VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)', packet
            )


@pytest.mark.asyncio
async def test_factorized_state_scan_matches_pages_and_respects_admitted_work(monkeypatch):
    dsn = os.getenv(POSTGRES_DSN_ENV)
    if not dsn:
        pytest.skip(f"set {POSTGRES_DSN_ENV} for the PostgreSQL proof")
    engine = create_async_engine(_sqlalchemy_async_dsn(dsn))
    projection = uuid4().hex + uuid4().hex
    v5, v4 = factor_schema(projection), "state_scan_" + projection[:32]
    monkeypatch.setattr(contract, "SCHEMA", v4)
    monkeypatch.setattr(scan, "_cursor_keyring", _keyring)
    _install_price_mocks(monkeypatch)
    try:
        async with engine.connect() as connection:
            name = await connection.scalar(text("SELECT current_database()"))
            assert TEST_DATABASE_PATTERN.search(name)
            writer = await connection.scalar(text("SELECT current_user"))
            monkeypatch.setattr(factor_generation, "model_family_roles", lambda: (writer, ()))
            await _create_storage(connection, v4, v5, projection)
            await factor_generation.index_storage(connection, v5)
            for page_limit in (1, len(NPIS)):
                await _compare_pages(connection, projection, page_limit)
            await _check_binding_keyset(connection, projection)
            await _check_scoped_budgets(connection, v4, v5, projection)
            # All disposable schema DDL rolls back with this connection.
    finally:
        await engine.dispose()


async def _compare_pages(connection, projection, page_limit):
    args = _args(code=IDENTITY[1])
    pagination = SimpleNamespace(limit=page_limit, offset=0)
    bindings = (_binding(), _binding(1, "other-snapshot"))
    old = _selection(pricing_projection_id=projection, in_network_bindings=bindings)
    new = _selection(contract=contract.FACTOR_CONTRACT, pricing_projection_id=projection, in_network_bindings=bindings)
    first, second = NPIS[:2]
    pages = []
    for selection in (old, new):
        first_page = await scan.search_plan_pricing_state_scan(connection, selection, args, pagination)
        follow = await scan.search_plan_pricing_state_scan(
            connection, selection, {**args, "cursor": first_page["pagination"]["next_cursor"]}, pagination
        )
        assert [x["npi"] for x in first_page["items"]] == [first]
        assert [x["npi"] for x in follow["items"]] == [second]
        assert first_page["query"]["projection_contract"] == contract.PROJECTION_CONTRACT
        # The third provider alone exceeds the occurrence budget. A full-size
        # request narrows to the first provider and resumes at its successor.
        with pytest.raises(scan.PlanPricingStateScanBudgetExceeded, match="rate-group"):
            await scan.search_plan_pricing_state_scan(
                connection, selection, {**args, "cursor": follow["pagination"]["next_cursor"]}, pagination
            )
        pages.append((first_page, follow))
    with pytest.raises(BillingSearchCursorGenerationExpired):
        await scan.search_plan_pricing_state_scan(
            connection,
            new,
            {
                **args,
                "cursor": pages[0][0]["pagination"]["next_cursor"],
            },
            pagination,
        )
    for old_page, new_page in zip(*pages, strict=True):
        # Cursors authenticate the actual generation and have a fresh nonce.
        for page in (old_page, new_page):
            page["pagination"].pop("next_cursor")
        assert old_page == new_page


async def _check_binding_keyset(connection, projection):
    for scope_options in ({}, {"factor_projection": projection}):

        async def keyset(ordinals, after=0):
            selected, _, more = await scan._read_state_npis(
                connection, projection, "MI", after, 1, binding_ordinals=ordinals, **scope_options
            )
            return selected, more

        assert await keyset(()) == ((), False)
        assert await keyset((0,)) == (NPIS[:1], True)
        assert await keyset((0,), NPIS[0]) == (NPIS[1:2], False)
        assert await keyset((1,)) == (NPIS[2:], False)


async def _check_scoped_budgets(connection, v4, v5, projection):
    reader = StateScanFactorReader(connection, projection, (0,), IDENTITY)
    actual = scan._validated_occurrences(await reader.read_occurrences(NPIS))
    original = scan._validated_occurrences(
        await scan._read_projected_occurrences(
            connection,
            projection,
            *IDENTITY,
            NPIS,
            len(NPIS),
            binding_ordinals=(0,),
        )
    )
    assert actual == [
        {field: entry for field, entry in occurrence_row.items() if field != "membership_budget_exceeded"}
        for occurrence_row in original
    ]
    assert [(occurrence_row["npi"], occurrence_row["occurrence_multiplicity"]) for occurrence_row in actual] == [
        (npi, 2) for npi in NPIS[:2]
    ]
    # These sets have prices on other codes. Both page budgets count their memberships before filtering occurrences.
    count = scan.STATE_SCAN_PROVIDER_MEMBERSHIP_LIMIT
    await connection.execute(
        text(f'''INSERT INTO "{v4}".plan_pricing_provider_membership
        SELECT :p,0,100+i,{NPIS[0]} FROM generate_series(1,{count}) i'''),
        {"p": projection},
    )
    await connection.execute(
        text(f'''INSERT INTO "{v5}".plan_pricing_factor_set
        SELECT 0,100+i,1,ARRAY[10] FROM generate_series(1,{count}) i''')
    )
    with pytest.raises(scan.PlanPricingStateScanBudgetExceeded, match="membership"):
        await reader.read_occurrences(NPIS[:1])
    with pytest.raises(scan.PlanPricingStateScanBudgetExceeded, match="membership"):
        scan._validated_occurrences(
            await scan._read_projected_occurrences(
                connection,
                projection,
                *IDENTITY,
                NPIS[:1],
                1,
                binding_ordinals=(0,),
            )
        )
    with pytest.raises(scan.PlanPricingStateScanBudgetExceeded, match="rate-group"):
        await StateScanFactorReader(connection, projection, (1,), IDENTITY).read_occurrences(NPIS)
    with pytest.raises(scan.PlanPricingStateScanBudgetExceeded, match="rate-group"):
        scan._validated_occurrences(
            await scan._read_projected_occurrences(
                connection,
                projection,
                *IDENTITY,
                NPIS,
                len(NPIS),
                binding_ordinals=(1,),
            )
        )
    assert await StateScanFactorReader(connection, projection, (), IDENTITY).read_occurrences(NPIS) == []
