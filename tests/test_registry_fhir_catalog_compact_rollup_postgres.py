# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity and fallback tests for compact-v2 catalog reference rollup."""

import pytest

from process import provider_directory_compact_edition as edition
from process import registry_fhir_catalog_reference_rollup as rollup
from tests.test_provider_directory_compact_payload import resource
from tests.test_provider_directory_compact_v2_postgres import _publish_v2_and_flat_schemas, _v2_storage

pytestmark = pytest.mark.asyncio

_BASE_URL = "https://api.example.test/fhir/r4"


def _role_record(resource_type, resource_id, *, omit_network_refs=False, **fields):
    record_by_field = {
        **resource(
            resource_id,
            resource_url=f"{_BASE_URL}/{resource_type}/{resource_id}",
            fhir_self_url=f"{_BASE_URL}/{resource_type}/{resource_id}",
            **fields,
        ),
        "resource_type": resource_type,
    }
    if omit_network_refs:
        record_by_field["payload_json"].pop("network_refs", None)
    return record_by_field


def _compact_rollup_fixture_rows():
    return [
        _role_record(
            "PractitionerRole",
            "#ROLE001; M.S. & BCBA",
            network_refs=["Organization/net-b", "Organization/net-a", "Organization/net-b"],
        ),
        _role_record(
            "PractitionerRole",
            "role-002",
            network_refs=["Organization/net-a", "https://foreign.test/Organization/net-x"],
        ),
        _role_record(
            "PractitionerRole",
            "role-003",
            network_refs=["Organization/net-b", "Organization/net-a", "Organization/net-b"],
        ),
        _role_record("PractitionerRole", "role-004", network_refs=[]),
        _role_record("PractitionerRole", "role-005", network_refs=None),
        _role_record("PractitionerRole", "role-006", omit_network_refs=True, npi="1234567890"),
        _role_record(
            "OrganizationAffiliation",
            "aff-001",
            network_refs=["Organization/net-a", "Organization/net-c"],
        ),
        _role_record(
            "OrganizationAffiliation",
            "aff-002",
            network_refs=["Organization/net-c"],
        ),
        _role_record("Location", "loc-001", city="Detroit"),
        _role_record("Practitioner", "prac-001", npi="1234567890"),
    ]


async def _collect_rollup(
    connection, schema_name, *, workspace=None, page_bytes=rollup.DEFAULT_BYTES, plan_tiers=False
):
    stage_factory = rollup.staged_plan_tier_references if plan_tiers else rollup.staged_fhir_catalog_references
    async with stage_factory(
        connection,
        schema_name=schema_name,
        dataset_id="dataset",
        source_uri=_BASE_URL,
        resource_relation={"schema": schema_name, "name": "provider_directory_dataset_resource"},
        workspace=workspace,
        page_bytes=page_bytes,
    ) as stage:
        observations = [entry async for batch in stage.iter_batches(page_rows=3) for entry in batch]
        return stage.accounting, observations


async def test_compact_v2_rollup_matches_flat_view_in_readonly_workspace(monkeypatch):
    """Direct compact-v2 rollup matches the SQL view path identically inside a read-only workspace."""
    sample_rows = _compact_rollup_fixture_rows()
    async with _v2_storage() as (connection, tables):
        await _publish_v2_and_flat_schemas(connection, tables, sample_rows)
        async with rollup.fhir_catalog_reference_workspace(connection) as workspace:
            async with connection.transaction(isolation="repeatable_read", readonly=True):
                flat_accounting, flat_observations = await _collect_rollup(
                    connection, "plain_v2_test", workspace=workspace
                )

            original_fill_stage = rollup._fill_stage

            async def fail_if_fallback(*args, **kwargs):
                pytest.fail("compact-v2 fast path unexpectedly fell back to _fill_stage")
                return await original_fill_stage(*args, **kwargs)

            monkeypatch.setattr(rollup, "_fill_stage", fail_if_fallback)
            async with connection.transaction(isolation="repeatable_read", readonly=True):
                compact_accounting, compact_observations = await _collect_rollup(
                    connection, "compact_v2_test", workspace=workspace
                )

    assert compact_observations == flat_observations
    assert compact_accounting.source_rows == flat_accounting.source_rows == 8
    assert compact_accounting.reference_rows == flat_accounting.reference_rows == 11
    assert compact_accounting.distinct_references == flat_accounting.distinct_references == 5
    assert compact_accounting.source_without_references == flat_accounting.source_without_references == 3
    assert (
        compact_accounting.resource_counts
        == flat_accounting.resource_counts
        == {
            "OrganizationAffiliation": 2,
            "PractitionerRole": 6,
        }
    )
    assert compact_accounting.source_bytes > 0


async def test_compact_v2_rollup_falls_back_for_body_network_refs(monkeypatch):
    """Rows whose network_refs contain nulls remain in shared_bodies and trigger exact view fallback."""
    sample_rows = [
        *_compact_rollup_fixture_rows(),
        _role_record("PractitionerRole", "role-007", network_refs=["Organization/net-a", None]),
    ]
    fallback_calls = []
    original_fill_stage = rollup._fill_stage

    async def record_fallback(*args, **kwargs):
        fallback_calls.append(args[1])
        return await original_fill_stage(*args, **kwargs)

    async with _v2_storage() as (connection, tables):
        await _publish_v2_and_flat_schemas(connection, tables, sample_rows)
        async with connection.transaction(isolation="repeatable_read"):
            flat_accounting, flat_observations = await _collect_rollup(connection, "plain_v2_test")
        monkeypatch.setattr(rollup, "_fill_stage", record_fallback)
        async with connection.transaction(isolation="repeatable_read"):
            compact_accounting, compact_observations = await _collect_rollup(connection, "compact_v2_test")

    assert len(fallback_calls) == 1
    assert compact_observations == flat_observations
    assert compact_accounting.source_rows == flat_accounting.source_rows
    assert compact_accounting.reference_rows == flat_accounting.reference_rows
    assert compact_accounting.distinct_references == flat_accounting.distinct_references
    assert compact_accounting.source_without_references == flat_accounting.source_without_references
    assert compact_accounting.resource_counts == flat_accounting.resource_counts
    assert compact_accounting.source_bytes > 0


async def test_compact_v2_rollup_empty_dataset_and_plan_tiers_bypass(monkeypatch):
    """Empty compact-v2 datasets short-circuit cleanly, while plan-tier mode stays on _fill_stage."""
    sample_rows = [_role_record("Location", "loc-only", city="Lansing")]
    fallback_calls = []
    original_fill_stage = rollup._fill_stage

    async def record_fallback(*args, **kwargs):
        fallback_calls.append(kwargs.get("plan_tiers"))
        return await original_fill_stage(*args, **kwargs)

    async with _v2_storage() as (connection, tables):
        await _publish_v2_and_flat_schemas(connection, tables, sample_rows)
        monkeypatch.setattr(rollup, "_fill_stage", record_fallback)
        async with connection.transaction(isolation="repeatable_read"):
            empty_accounting, empty_observations = await _collect_rollup(connection, "compact_v2_test")
        assert fallback_calls == []
        assert empty_observations == []
        assert empty_accounting.source_rows == 0
        assert empty_accounting.distinct_references == 0
        assert empty_accounting.resource_counts == {"OrganizationAffiliation": 0, "PractitionerRole": 0}

        async with connection.transaction(isolation="repeatable_read"):
            tier_accounting, tier_observations = await _collect_rollup(connection, "compact_v2_test", plan_tiers=True)
        assert fallback_calls == [True]
        assert tier_observations == [] and tier_accounting.source_rows == 0


async def test_compact_v2_rollup_rejects_invalid_tokens_ids_and_oversized_bounds():
    """Invalid tokens/identifiers fail identically and tiny page_bytes falls back for exact bounds."""
    sample_rows = [
        _role_record("PractitionerRole", "role-001", network_refs=["Organization/net-a"]),
    ]
    async with _v2_storage() as (connection, tables):
        await _publish_v2_and_flat_schemas(connection, tables, sample_rows)

        async with connection.transaction(isolation="repeatable_read"):
            with pytest.raises(rollup.FHIRCatalogReferenceRollupError, match="source_page_bounds"):
                await _collect_rollup(connection, "compact_v2_test", page_bytes=128)

        for sql, params in (
            (
                f"UPDATE compact_v2_test.{edition.REFERENCE_TOKENS} "
                "SET reference_text=$1 WHERE reference_text='Organization/net-a'",
                ("Organization/bad\x07net",),
            ),
            (
                f"UPDATE compact_v2_test.{edition.REFERENCE_TOKENS} "
                "SET reference_text=$1 WHERE reference_text='Organization/net-a'",
                ("Organization/" + "x" * 2048,),
            ),
            (
                f"UPDATE compact_v2_test.{edition.OUTPUT_ALIASES} "
                "SET payload_hash='not-a-valid-sha256' WHERE resource_id='role-001'",
                (),
            ),
            (
                f"UPDATE compact_v2_test.{edition.OUTPUT_ALIASES} "
                "SET resource_id='bad/id' WHERE resource_id='role-001'",
                (),
            ),
        ):
            tx = connection.transaction(isolation="repeatable_read")
            await tx.start()
            try:
                await connection.execute(sql, *params)
                with pytest.raises(rollup.FHIRCatalogReferenceRollupError, match="source_page_invalid"):
                    await _collect_rollup(connection, "compact_v2_test")
            finally:
                await tx.rollback()


async def test_compact_v2_rollup_parallel_plan_and_cap_fallback(monkeypatch):
    """The read-only compact-v2 rollup SQL allows PG parallel workers and falls back above distinct cap."""
    from process import registry_fhir_catalog_compact_rollup as compact_rollup

    sample_rows = _compact_rollup_fixture_rows()
    fallback_calls = []
    original_fill_stage = rollup._fill_stage

    async def record_fallback(*args, **kwargs):
        fallback_calls.append(args[1])
        return await original_fill_stage(*args, **kwargs)

    async with _v2_storage() as (connection, tables):
        await _publish_v2_and_flat_schemas(connection, tables, sample_rows)
        published_tables = await edition.compact_edition_tables(connection, "compact_v2_test")
        query = compact_rollup._COMPACT_V2_ROLLUP_SQL.format(
            aliases=published_tables.relation("aliases"),
            reference_sets=published_tables.relation("reference_sets"),
            reference_tokens=published_tables.relation("reference_tokens"),
        )
        async with connection.transaction(isolation="repeatable_read", readonly=True):
            await connection.execute(
                "SET LOCAL max_parallel_workers_per_gather=2; "
                "SET LOCAL min_parallel_table_scan_size=0; "
                "SET LOCAL parallel_setup_cost=0; "
                "SET LOCAL parallel_tuple_cost=0; "
                "SET LOCAL enable_indexscan=off; "
                "SET LOCAL enable_bitmapscan=off"
            )
            plan_lines = await connection.fetch(
                "EXPLAIN " + query,
                "dataset",
                rollup.RESOURCE_TYPES,
                rollup.DEFAULT_BYTES,
                rollup.MAX_PAGE_REFERENCES,
                rollup.MAX_MEMORY_DISTINCT_REFERENCES,
                compact_rollup._MAX_MEMORY_RESOLVED_JSON_BYTES,
            )
        plan_text = "\n".join(line["QUERY PLAN"] for line in plan_lines)
        assert "Gather" in plan_text and "Parallel Seq Scan" in plan_text
        assert "array_agg(" not in compact_rollup._COMPACT_V2_ROLLUP_SQL.lower()
        assert "CTE token_agg" in plan_text
        token_agg_plan = plan_text.split("CTE token_agg", 1)[1].split("CTE resolved", 1)[0]
        assert "HashAggregate" in token_agg_plan and "Sort" not in token_agg_plan

        monkeypatch.setattr(rollup, "MAX_MEMORY_DISTINCT_REFERENCES", 2)
        monkeypatch.setattr(rollup, "_fill_stage", record_fallback)
        async with connection.transaction(isolation="repeatable_read"):
            accounting, observations = await _collect_rollup(connection, "compact_v2_test")
        assert len(fallback_calls) == 1
        assert accounting.distinct_references == 5 and len(observations) == 5

        monkeypatch.setattr(rollup, "MAX_MEMORY_DISTINCT_REFERENCES", 200_000)
        monkeypatch.setattr(compact_rollup, "_MAX_MEMORY_RESOLVED_JSON_BYTES", 64)
        async with connection.transaction(isolation="repeatable_read"):
            byte_accounting, byte_observations = await _collect_rollup(connection, "compact_v2_test")
    assert len(fallback_calls) == 2
    assert byte_accounting.distinct_references == 5 and len(byte_observations) == 5
