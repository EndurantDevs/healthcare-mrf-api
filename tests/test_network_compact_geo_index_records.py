# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compact catalog records retain their digest while satisfying named geo checks."""

import copy
import hashlib
import json
import re
from dataclasses import asdict
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest

from process import network_compact_readiness as compact
from process import network_geo_search as search
from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout
from process.network_membership_copy import MembershipCopyTarget

_COMPACT_PATHS = (
    ("network_slice_ref", ["network_id", "office_bucket"], True, True),
    ("network_office_edge", ["slice_id", "location_key"], True, True),
    ("network_office_edge", ["location_key", "slice_id"], False, False),
)


@pytest.fixture
def compact_geo_catalog():
    """Model compact lookup and named geo index records."""
    candidate_id = UUID(int=4)
    copy_target = MembershipCopyTarget(
        *(str(UUID(int=number)) for number in (1, 2, 3)),
        str(candidate_id),
        "network_candidate_" + candidate_id.hex,
    )
    layout = CompactNetworkLayout(
        CompactAddressRelation(copy_target.schema_name, "network_slice_ref"),
        CompactAddressRelation("addresses", "base"),
        (),
    )
    table = copy_target.schema_name + ".network_geo_search"
    predicate = "type=ANY ARRAY['primary','secondary','practice','site'] AND COALESCE(address_precision,'')<>'city_zip' AND lat IS NOT NULL AND long IS NOT NULL"
    definitions_by_name = {
        "network_geo_search_pkey": f"CREATE UNIQUE INDEX network_geo_search_pkey ON {table} USING btree(location_key)",
        "network_geo_search_gn": f"CREATE INDEX network_geo_search_gn ON {table} USING gist(geo,canonical_network_ids gist__intbig_ops) INCLUDE(max_network_score) WHERE {predicate}",
    }
    descriptor_by_field = {
        "contract": search.CONTRACT,
        "scope": {field: getattr(copy_target, field) for field in search._SCOPE_FIELDS},
        "table_name": search.TABLE,
        "row_count": 0,
        "sources": json.loads(json.dumps(asdict(layout))),
        "indexes": [{"name": name, "definition": definition} for name, definition in definitions_by_name.items()],
    }
    descriptor_by_field["sha256"] = search._digest(descriptor_by_field)
    index_records = [
        dict(
            table_name=name,
            columns=columns,
            indisprimary=primary,
            indisunique=unique,
            indnkeyatts=len(columns),
            indnatts=len(columns),
            amname="btree",
            no_predicate=True,
            no_expressions=True,
            index_name=f"compact_{position}",
            definition=f"compact lookup {position}",
        )
        for position, (name, columns, primary, unique) in enumerate(_COMPACT_PATHS)
    ]
    index_records.extend(
        dict(table_name=search.TABLE, index_name=name, definition=definition)
        for name, definition in definitions_by_name.items()
    )
    for index_record in index_records:
        index_record.update(indisvalid=True, indisready=True, indislive=True)
    candidate_by_field = descriptor_by_field["scope"] | {
        "source_generations": {},
        "validation_json": {"serving_readiness": {"geo_search": descriptor_by_field}},
    }
    return SimpleNamespace(
        target=copy_target, candidate=candidate_by_field, descriptor=descriptor_by_field, records=index_records
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("as_json", [False, True])
async def test_compact_catalog_preserves_digest_and_geo_profile(compact_geo_catalog, as_json):
    case = compact_geo_catalog
    original = copy.deepcopy(case.records)

    async def fetchval(statement, schema_name):
        assert schema_name == case.target.schema_name
        assert "pg_catalog.jsonb_agg(pg_catalog.to_jsonb(index_row)" in statement
        alias = re.search(r"ic\.relname AS (\w+)", statement).group(1)
        assert alias == "index_name"
        records = [
            {alias: record["index_name"], **{key: value for key, value in record.items() if key != "index_name"}}
            for record in case.records
        ]
        return json.dumps(records) if as_json else records

    connection = SimpleNamespace(fetchval=AsyncMock(side_effect=fetchval))
    digest = await compact.compact_index_digest(connection, case.target.schema_name, candidate=case.candidate)
    expected = hashlib.sha256(
        json.dumps(original, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
    ).hexdigest()
    assert digest == expected and case.records == original
    assert all("name" not in record for record in case.records)
    connection.fetchval.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "corruption", ["missing", "definition", "indisvalid", "indisready", "indislive", "keys", "method", "predicate"]
)
async def test_compact_catalog_refuses_required_geo_corruption(compact_geo_catalog, corruption):
    case = compact_geo_catalog
    actual = case.records[-1]
    if corruption == "missing":
        case.records.pop()
    elif corruption in {"indisvalid", "indisready", "indislive"}:
        actual[corruption] = False
    elif corruption == "definition":
        actual["definition"] += " AND false"
    else:
        original, changed = {
            "keys": ("geo,canonical_network_ids", "canonical_network_ids,geo"),
            "method": ("USING gist", "USING gin"),
            "predicate": ("'city_zip'", "'other'"),
        }[corruption]
        actual["definition"] = actual["definition"].replace(original, changed)
        case.descriptor["indexes"][-1]["definition"] = actual["definition"]
    connection = SimpleNamespace(fetchval=AsyncMock(return_value=case.records))
    with pytest.raises((compact.NetworkCompactReadinessError, search.NetworkGeoSearchError)):
        await compact.compact_index_digest(connection, case.target.schema_name, candidate=case.candidate)


def _with_rehashed_gn_definition(case, *, definition: str, contract: str | None = None) -> None:
    """Update both the catalog entry and rehashed receipt so _require_index_profile is exercised directly."""
    if contract is not None:
        case.descriptor["contract"] = contract
    gn_name = search.TABLE + "_gn"
    matching_records = [entry for entry in case.records if entry["index_name"] == gn_name]
    matching_descriptor_indexes = [entry for entry in case.descriptor["indexes"] if entry["name"] == gn_name]
    assert len(matching_records) == 1 and len(matching_descriptor_indexes) == 1
    matching_records[0]["definition"] = definition
    matching_descriptor_indexes[0]["definition"] = definition
    case.descriptor.pop("sha256", None)
    case.descriptor["sha256"] = search._digest(case.descriptor)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("contract", "opclass", "include_clause"),
    [
        (search.CONTRACT, "gist__intbig_ops", " INCLUDE(max_network_score)"),
        (search.CONTRACT, "public.gist__intbig_ops", " INCLUDE(max_network_score)"),
        (search.CONTRACT, "gist__intbig_ops (siglen='120')", " INCLUDE(max_network_score)"),
        (search.CONTRACT, "public.gist__intbig_ops (siglen='120')", " INCLUDE(max_network_score)"),
        (search.V2_CONTRACT, "gist__intbig_ops", " INCLUDE(max_network_score)"),
        (search.V2_CONTRACT, "public.gist__intbig_ops", " INCLUDE(max_network_score)"),
        (search.V2_CONTRACT, "gist__intbig_ops (siglen='120')", " INCLUDE(max_network_score)"),
        (search.V2_CONTRACT, "public.gist__intbig_ops (siglen='120')", " INCLUDE(max_network_score)"),
        (search.LEGACY_CONTRACT, "gist__intbig_ops", ""),
        (search.LEGACY_CONTRACT, "public.gist__intbig_ops", ""),
    ],
)
async def test_compact_catalog_accepts_legacy_and_compact_gn_siglen(
    compact_geo_catalog, contract, opclass, include_clause
):
    case = compact_geo_catalog
    table = case.target.schema_name + ".network_geo_search"
    predicate = "type=ANY ARRAY['primary','secondary','practice','site'] AND COALESCE(address_precision,'')<>'city_zip' AND lat IS NOT NULL AND long IS NOT NULL"
    definition = (
        f"CREATE INDEX network_geo_search_gn ON {table} USING gist(geo,canonical_network_ids {opclass})"
        f"{include_clause} WHERE {predicate}"
    )
    _with_rehashed_gn_definition(case, definition=definition, contract=contract)
    connection = SimpleNamespace(fetchval=AsyncMock(return_value=case.records))
    digest = await compact.compact_index_digest(connection, case.target.schema_name, candidate=case.candidate)
    assert isinstance(digest, str) and len(digest) == 64


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("contract", "opclass", "include_clause", "predicate_override"),
    [
        (search.CONTRACT, "gist__intbig_ops (siglen='124')", " INCLUDE(max_network_score)", None),
        (search.CONTRACT, "gist__intbig_ops (siglen='60')", " INCLUDE(max_network_score)", None),
        (search.CONTRACT, "gist__intbig_ops (siglen='252')", " INCLUDE(max_network_score)", None),
        (search.CONTRACT, "gist__intbig_ops (siglen=120)", " INCLUDE(max_network_score)", None),
        (search.CONTRACT, "gist__intbig_ops (siglen='120', buff='1')", " INCLUDE(max_network_score)", None),
        (search.CONTRACT, "gist__intbig_ops (siglen='120')", "", None),
        (search.LEGACY_CONTRACT, "gist__intbig_ops (siglen='120')", "", None),
        (
            search.CONTRACT,
            "gist__intbig_ops (siglen='120')",
            " INCLUDE(max_network_score)",
            "type=ANY ARRAY['primary','secondary','practice','site'] AND COALESCE(address_precision,'')<>'other' AND lat IS NOT NULL AND long IS NOT NULL",
        ),
        (
            search.CONTRACT,
            "gist__intbig_ops (siglen='120')",
            " INCLUDE(max_network_score)",
            "type=ANY ARRAY['primary','secondary','practice','site'] AND COALESCE(address_precision,'')<>'city_zip' AND (lat)::text IS NOT NULL AND long IS NOT NULL",
        ),
    ],
)
async def test_compact_catalog_rejects_disallowed_gn_siglen_variants(
    compact_geo_catalog, contract, opclass, include_clause, predicate_override
):
    case = compact_geo_catalog
    table = case.target.schema_name + ".network_geo_search"
    predicate = (
        predicate_override
        or "type=ANY ARRAY['primary','secondary','practice','site'] AND COALESCE(address_precision,'')<>'city_zip' AND lat IS NOT NULL AND long IS NOT NULL"
    )
    definition = (
        f"CREATE INDEX network_geo_search_gn ON {table} USING gist(geo,canonical_network_ids {opclass})"
        f"{include_clause} WHERE {predicate}"
    )
    _with_rehashed_gn_definition(case, definition=definition, contract=contract)
    connection = SimpleNamespace(fetchval=AsyncMock(return_value=case.records))
    with pytest.raises(search.NetworkGeoSearchError):
        await compact.compact_index_digest(connection, case.target.schema_name, candidate=case.candidate)


def _built_geo_index_fixture(schema_name: str, *, tax_definition: str | None = None) -> list[dict]:
    table = f"{schema_name}.{search.TABLE}"
    predicate = (
        "(((type)::text = ANY ((ARRAY['primary'::character varying, 'secondary'::character varying, "
        "'practice'::character varying, 'site'::character varying])::text[])) "
        "AND ((COALESCE(address_precision, ''::character varying))::text <> 'city_zip'::text) "
        "AND (lat IS NOT NULL) AND (long IS NOT NULL))"
    )
    default_tax_def = (
        f"CREATE INDEX {search._TAXONOMY_SCORE_INDEX} ON {table} USING gist "
        f"(geo, canonical_network_ids public.gist__intbig_ops, taxonomy_array public.gist__intbig_ops (siglen='56')) "
        f"WHERE ({predicate} AND (max_network_score >= 45))"
    )
    return [
        {
            "name": name,
            "indisvalid": True,
            "indisready": True,
            "indislive": True,
            "definition": (tax_definition or default_tax_def)
            if name == search._TAXONOMY_SCORE_INDEX
            else f"idx {name}",
        }
        for name in (
            search.TABLE + "_pkey",
            search.TABLE + "_gn",
            search._DEFAULT_SCORE_INDEX,
            search._TAXONOMY_SCORE_INDEX,
            search._NETWORK_INDEX,
            search._CITY_INDEX,
        )
    ]


def test_require_built_geo_indexes_accepts_valid_six_index_set():
    schema_name = "network_candidate_test"
    search._require_built_geo_indexes(_built_geo_index_fixture(schema_name), schema_name)


@pytest.mark.parametrize(
    "mutation",
    [
        "missing_index",
        "indisvalid",
        "indisready",
        "indislive",
        "unparameterized_tax",
        "wrong_tax_siglen",
        "score_text_cast",
    ],
)
def test_require_built_geo_indexes_rejects_corrupted_or_incomplete_indexes(mutation):
    schema_name = "network_candidate_test"
    index_entries = _built_geo_index_fixture(schema_name)
    tax_entry = next(entry for entry in index_entries if entry["name"] == search._TAXONOMY_SCORE_INDEX)
    replacements_by_mutation = {
        "unparameterized_tax": (" (siglen='56')", ""),
        "wrong_tax_siglen": ("siglen='56'", "siglen='120'"),
        "score_text_cast": ("(max_network_score >= 45)", "((max_network_score)::text >= (45)::text)"),
    }
    if mutation == "missing_index":
        index_entries = [entry for entry in index_entries if entry["name"] != search._CITY_INDEX]
    if mutation in {"indisvalid", "indisready", "indislive"}:
        tax_entry[mutation] = False
    if mutation in replacements_by_mutation:
        old_text, new_text = replacements_by_mutation[mutation]
        tax_entry["definition"] = tax_entry["definition"].replace(old_text, new_text)
    with pytest.raises(search.NetworkGeoSearchError):
        search._require_built_geo_indexes(index_entries, schema_name)


@pytest.mark.asyncio
async def test_serial_geo_index_fallback_applies_per_job_maintenance_work_mem():
    """Verify serial fallback applies 1GB maintenance_work_mem on GiST jobs instead of 4GB."""
    settings_by_name: dict[str, str] = {}
    recorded_mem_by_index: dict[str, str] = {}

    class _RecordingConnection:
        async def fetch(self, _query, names):
            return [{"name": name, "value": settings_by_name.get(name, "default")} for name in names]

        async def execute(self, statement, *args):
            if statement.startswith("SELECT set_config"):
                settings_by_name[args[0]] = args[1]
            elif statement.startswith("CREATE ") and " INDEX " in statement:
                tokens = statement.split()
                idx_name = tokens[tokens.index("INDEX") + 1]
                recorded_mem_by_index[idx_name] = settings_by_name["maintenance_work_mem"]

    await search._build_geo_search_index(_RecordingConnection(), "candidate.network_geo_search")
    assert recorded_mem_by_index[search.TABLE + "_gn"] == "1GB"
    assert recorded_mem_by_index[search._TAXONOMY_SCORE_INDEX] == "1GB"
    assert recorded_mem_by_index[search._DEFAULT_SCORE_INDEX] == "1GB"
    assert recorded_mem_by_index[search._NETWORK_INDEX] == "2GB"
    assert recorded_mem_by_index[search.TABLE + "_pkey"] == "1GB"
    assert recorded_mem_by_index[search._CITY_INDEX] == "1GB"
