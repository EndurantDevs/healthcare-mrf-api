# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for absent-false boolean query fields and boolean source row filters."""

from __future__ import annotations

import copy
from types import SimpleNamespace

import pytest
from sqlalchemy import BigInteger, Column, MetaData, Table, column, select

from api import custom_import_billing_query as billing_query
from api import custom_import_plan_pricing as plan_pricing
from api import custom_import_plan_sql as plan_sql
from api import custom_import_provider_http as provider_http
from api import custom_import_provider_service_sql as service_sql
from api import custom_import_provider_sql as provider_sql
from api import provider_geo_sql as geo_sql
from api import provider_list_sql as list_sql
from process.custom_import import read_core
from process.custom_import.definition import CustomImportDefinition, DefinitionError
from process.custom_import.read_contracts import (
    CustomImportReadRequestError,
    ExtensionReadScope,
    PinnedReadTarget,
)
from process.custom_import.read_core import (
    NpiEntityRelationQuery,
    ReadFilter,
    ReadOrderTerm,
)
from process.custom_import.snowflake import (
    SnowflakeConnectorError,
    SnowflakeDeclaredColumn,
    SnowflakeRelation,
    SnowflakeRowFilter,
)
from process.custom_import.snowflake_bundle import (
    SnowflakeBundleBinding,
    SnowflakeBundleError,
    SnowflakeBundleRequest,
)
from process.custom_import.snowflake_bundle_scope import _row_filter_parameters, _row_filter_sql


def _boolean_definition_mapping(*, absent_false=None, with_context_profile=False):
    query_by_key = {
        "root_fields": ["is_flagged", "has_secondary", "label", "rank_num"],
        "order": [],
        "sortable_fields": ["is_flagged", "rank_num"],
    }
    if absent_false is not None:
        query_by_key["absent_false_boolean_fields"] = list(absent_false)
    profiles = [{"id": "default", "selection": [], "context_dimensions": []}]
    if with_context_profile:
        profiles = [{"id": "default", "selection": [], "context_dimensions": ["label"]}]
    return {
        "contract": "custom-import/v1",
        "revision": {"definition": 1, "schema": 1},
        "refresh_mode": "snapshot",
        "streams": [
            {
                "id": "markers",
                "kind": "root",
                "format": "parquet",
                "compression": "none",
                "snapshot_token": "source_snapshot",
            }
        ],
        "schema": {
            "root": {
                "logical_key": ["npi"],
                "entity": {"adapter": "npi", "field": "npi"},
                "fields": [
                    {"id": "npi", "slot": 1, "type": "string", "nullable": False},
                    {"id": "is_flagged", "slot": 2, "type": "boolean", "nullable": False, "projection_slot": 1},
                    {"id": "has_secondary", "slot": 3, "type": "boolean", "nullable": True, "projection_slot": 2},
                    {"id": "label", "slot": 4, "type": "string", "nullable": True, "projection_slot": 3},
                    {"id": "rank_num", "slot": 5, "type": "integer", "nullable": True, "projection_slot": 4},
                ],
            },
            "children": [],
        },
        "aliases": {
            "markers": {
                "NPI": "npi",
                "IS_FLAGGED": "is_flagged",
                "HAS_SECONDARY": "has_secondary",
                "LABEL": "label",
                "RANK_NUM": "rank_num",
            }
        },
        "query": query_by_key,
        "selection_profiles": profiles,
    }


def _read_context(definition: CustomImportDefinition) -> read_core._ReadContext:
    return read_core._ReadContext(
        target=PinnedReadTarget(
            dataset_id=7,
            generation_id=19,
            definition_revision_id=3,
            schema_revision_id=1,
            profile_id="default",
        ),
        definition=definition,
        profile_slot=1,
        profile_context_slot=0,
        collection_slots_by_name={},
        collection_names_by_slot={},
    )


def test_definition_accepts_absent_false_fields_preserving_schema():
    previous = CustomImportDefinition.from_mapping(_boolean_definition_mapping())
    updated_doc = _boolean_definition_mapping(absent_false=["is_flagged"])
    updated_doc["revision"]["definition"] = 2
    updated = CustomImportDefinition.from_mapping(updated_doc, previous=previous)

    assert updated.query.absent_false_boolean_fields == ("is_flagged",)
    assert updated.schema_digest == previous.schema_digest
    assert updated.digest != previous.digest


@pytest.mark.parametrize(
    "mutate,message",
    [
        (lambda d: d["query"].update(absent_false_boolean_fields=["label"]), "exposed root boolean"),
        (lambda d: d["query"].update(absent_false_boolean_fields=["is_flagged", "is_flagged"]), "unique"),
        (lambda d: d["query"].update(absent_false_boolean_fields="is_flagged"), "array"),
        (
            lambda d: (
                d["query"]["root_fields"].remove("is_flagged"),
                d["query"].update(sortable_fields=["rank_num"], absent_false_boolean_fields=["is_flagged"]),
            ),
            "exposed root boolean",
        ),
    ],
)
def test_definition_rejects_invalid_absent_false_boolean_fields(mutate, message):
    raw = _boolean_definition_mapping()
    mutate(raw)
    with pytest.raises(DefinitionError, match=message):
        CustomImportDefinition.from_mapping(raw)


def test_definition_rejects_absent_false_with_context_profile_or_entity_selection():
    with pytest.raises(DefinitionError, match="context selection profiles"):
        CustomImportDefinition.from_mapping(
            _boolean_definition_mapping(absent_false=["is_flagged"], with_context_profile=True)
        )

    from tests.custom_import_grouped_support import definition_document

    grouped = definition_document()
    grouped["schema"]["root"]["fields"].append(
        {"id": "is_flagged", "slot": 99, "type": "boolean", "nullable": False, "projection_slot": 19}
    )
    grouped["aliases"][grouped["streams"][0]["id"]]["IS_FLAGGED"] = "is_flagged"
    grouped["query"]["root_fields"].append("is_flagged")
    grouped["query"]["absent_false_boolean_fields"] = ["is_flagged"]
    with pytest.raises(DefinitionError, match="entity_selection"):
        CustomImportDefinition.from_mapping(grouped)


def test_snowflake_row_filter_supports_boolean_eq_and_rejects_invalid_combinations():
    flag_filter = SnowflakeRowFilter("is_flagged", "eq", True)
    assert flag_filter.to_mapping() == {"field_id": "is_flagged", "operator": "eq", "value": True}

    with pytest.raises(SnowflakeConnectorError):
        SnowflakeRowFilter("is_flagged", "in", [True])

    definition = CustomImportDefinition.from_mapping(_boolean_definition_mapping(absent_false=["is_flagged"]))
    binding = SnowflakeBundleBinding(
        stream_id="markers",
        relation=SnowflakeRelation("SYNTH_DB", "SYNTH_SCHEMA", "SYNTH_VIEW"),
        source_snapshot_token_relation=None,
        selected_field_ids=("npi", "is_flagged", "has_secondary", "label", "rank_num"),
        semantic_token_metadata_key="source_snapshot",
        row_filters=(SnowflakeRowFilter("is_flagged", "eq", True), SnowflakeRowFilter("label", "eq", "tier_a")),
    )
    request = SnowflakeBundleRequest(
        definition=definition,
        bindings=(binding,),
        snapshot_token_mode="statement_query_id",
    )
    assert len(request.bindings[0].row_filters) == 2

    columns = (
        SnowflakeDeclaredColumn("is_flagged", "IS_FLAGGED"),
        SnowflakeDeclaredColumn("label", "LABEL"),
    )
    assert _row_filter_sql(binding, columns) == '"IS_FLAGGED" = %s AND "LABEL" = %s'
    assert _row_filter_parameters(binding, columns) == (True, "tier_a")

    bad_bool_on_string = SnowflakeBundleBinding(
        stream_id="markers",
        relation=SnowflakeRelation("SYNTH_DB", "SYNTH_SCHEMA", "SYNTH_VIEW"),
        source_snapshot_token_relation=None,
        selected_field_ids=("npi", "is_flagged", "has_secondary", "label", "rank_num"),
        semantic_token_metadata_key="source_snapshot",
        row_filters=(SnowflakeRowFilter("label", "eq", True),),
    )
    with pytest.raises(SnowflakeBundleError, match="string values"):
        SnowflakeBundleRequest(
            definition=definition,
            bindings=(bad_bool_on_string,),
            snapshot_token_mode="statement_query_id",
        )

    bad_str_on_bool = SnowflakeBundleBinding(
        stream_id="markers",
        relation=SnowflakeRelation("SYNTH_DB", "SYNTH_SCHEMA", "SYNTH_VIEW"),
        source_snapshot_token_relation=None,
        selected_field_ids=("npi", "is_flagged", "has_secondary", "label", "rank_num"),
        semantic_token_metadata_key="source_snapshot",
        row_filters=(SnowflakeRowFilter("is_flagged", "eq", "true"),),
    )
    with pytest.raises(SnowflakeBundleError, match="boolean value"):
        SnowflakeBundleRequest(
            definition=definition,
            bindings=(bad_str_on_bool,),
            snapshot_token_mode="statement_query_id",
        )


def test_read_core_absent_false_builds_exclude_match():
    """Verify absent-false filters build an exclude_match anti-join relation."""

    definition = CustomImportDefinition.from_mapping(_boolean_definition_mapping(absent_false=["is_flagged"]))
    context = _read_context(definition)
    scope = ExtensionReadScope("scope:synthetic")

    prepared = read_core._prepare_single_family_relation(
        context,
        NpiEntityRelationQuery(
            context_filters=(),
            filters=(ReadFilter("is_flagged", "eq", False),),
            order_terms=None,
            require_match=False,
        ),
        scope,
    )
    assert prepared.exclude_match is True
    assert prepared.effective_require_match is False
    assert prepared.normalized_order_terms == ()
    compiled = provider_sql.compile_npi_entity_relation(prepared.statement)
    assert "boolean_value IS true" in compiled.sql

    prepared_with_same_order = read_core._prepare_single_family_relation(
        context,
        NpiEntityRelationQuery(
            context_filters=(),
            filters=(ReadFilter("is_flagged", "eq", False),),
            order_terms=(ReadOrderTerm("is_flagged", "desc", "last"),),
            require_match=False,
        ),
        scope,
    )
    assert prepared_with_same_order.exclude_match is True
    assert prepared_with_same_order.normalized_order_terms == ()
    assert prepared_with_same_order.query_fingerprint != prepared.query_fingerprint

    prepared_strict = read_core._prepare_single_family_relation(
        context,
        NpiEntityRelationQuery(
            context_filters=(),
            filters=(ReadFilter("is_flagged", "eq", False),),
            order_terms=None,
            require_match=True,
        ),
        scope,
    )
    assert prepared_strict.exclude_match is False
    assert prepared_strict.effective_require_match is None
    assert prepared_strict.query_fingerprint != prepared.query_fingerprint
    strict_sql = provider_sql.compile_npi_entity_relation(prepared_strict.statement).sql
    assert "NOT (EXISTS" in strict_sql


def test_read_core_absent_false_rejects_invalid_combinations():
    """Reject absent-false optional-match queries with incompatible sorts or filters."""

    definition = CustomImportDefinition.from_mapping(_boolean_definition_mapping(absent_false=["is_flagged"]))
    context = _read_context(definition)
    scope = ExtensionReadScope("scope:synthetic")

    with pytest.raises(CustomImportReadRequestError, match="cannot sort by other imported fields"):
        read_core._prepare_single_family_relation(
            context,
            NpiEntityRelationQuery(
                context_filters=(),
                filters=(ReadFilter("is_flagged", "eq", False),),
                order_terms=(ReadOrderTerm("rank_num", "desc", "last"),),
                require_match=False,
            ),
            scope,
        )

    with pytest.raises(CustomImportReadRequestError, match="metric predicates require imported membership"):
        read_core._prepare_single_family_relation(
            context,
            NpiEntityRelationQuery(
                context_filters=(),
                filters=(ReadFilter("is_flagged", "eq", True),),
                order_terms=None,
                require_match=False,
            ),
            scope,
        )

    with pytest.raises(CustomImportReadRequestError, match="metric predicates require imported membership"):
        read_core._prepare_single_family_relation(
            context,
            NpiEntityRelationQuery(
                context_filters=(),
                filters=(ReadFilter("is_flagged", "eq", False), ReadFilter("label", "eq", "a")),
                order_terms=None,
                require_match=False,
            ),
            scope,
        )


def test_read_core_order_by_absent_false_boolean_sets_order_absent_defaults():
    definition = CustomImportDefinition.from_mapping(_boolean_definition_mapping(absent_false=["is_flagged"]))
    context = _read_context(definition)
    scope = ExtensionReadScope("scope:synthetic")

    prepared_order = read_core._prepare_single_family_relation(
        context,
        NpiEntityRelationQuery(
            context_filters=(),
            filters=(),
            order_terms=(ReadOrderTerm("is_flagged", "asc", "last"),),
            require_match=False,
        ),
        scope,
    )
    assert prepared_order.exclude_match is False
    assert prepared_order.order_absent_defaults == (False,)

    import_context = provider_sql.ProviderImportQuery(
        prepared_order,
        provider_sql.compile_npi_entity_relation(prepared_order.statement),
        require_match=False,
    )
    list_order = list_sql._provider_import_order_clause(import_context, "imported.npi")
    assert "entity_value IS NULL" not in list_order
    assert list_order == "COALESCE(imported.sort_0, FALSE) ASC, imported.npi ASC"

    geo_order = geo_sql._order_clause(import_context, "selected_geo")
    assert "_custom_import_entity_value IS NULL" not in geo_order
    assert geo_order.startswith("COALESCE(selected_geo.sort_0, FALSE) ASC, ")

    geo_keyset = geo_sql._keyset_clause(import_context, "selected_geo", "cursor_anchor")
    assert "COALESCE(selected_geo.sort_0, FALSE) > COALESCE(cursor_anchor.sort_0, FALSE)" in geo_keyset

    plan_order = plan_sql._group_order(
        service_sql.ProviderServiceImportQuery(prepared_order, require_match=False),
        {},
    )
    assert plan_order.startswith("COALESCE(import_rank, 0) ASC, npi")


def test_sql_composition_generates_anti_join_clauses_for_exclude_match():
    definition = CustomImportDefinition.from_mapping(_boolean_definition_mapping(absent_false=["is_flagged"]))
    context = _read_context(definition)
    scope = ExtensionReadScope("scope:synthetic")

    prepared = read_core._prepare_single_family_relation(
        context,
        NpiEntityRelationQuery(
            context_filters=(),
            filters=(ReadFilter("is_flagged", "eq", False),),
            order_terms=None,
            require_match=False,
        ),
        scope,
    )
    compiled = provider_sql.compile_npi_entity_relation(prepared.statement)
    import_context = provider_sql.ProviderImportQuery(prepared, compiled, require_match=False)
    assert import_context.require_match is False
    assert import_context.exclude_match is True

    membership_clause = list_sql._provider_import_membership_clause(import_context, "c.npi")
    assert membership_clause is not None
    assert membership_clause.startswith("NOT EXISTS (SELECT 1 FROM custom_import_provider_relation AS imported")

    ctes, _page = list_sql._provider_import_count_page("SELECT 1000000004::bigint AS npi", import_context)
    assert "WHERE imported.entity_value IS NULL" in ctes
    assert "INTERSECT" not in ctes

    selected_geo = geo_sql._selected_geo_cte(import_context)
    assert "WHERE NOT EXISTS (" in selected_geo

    metadata = MetaData()
    native_table = Table("native_claims", metadata, Column("npi", BigInteger))
    service_query = service_sql.ProviderServiceImportQuery(prepared, require_match=False)
    claims_relation = service_sql.compose_provider_service_claims_relation(select(native_table), service_query)
    claims_sql = str(claims_relation.statement)
    assert "NOT (EXISTS" in claims_sql

    # Plan pricing candidate query anti-join
    fake_serving = SimpleNamespace(
        _required_shared_snapshot_key=lambda _t: "snap",
        _manifest_provider_predicates=lambda _a, _p, npi_sql: [],
        _ptg2_npi_scope_table=lambda _t: "mrf.ptg_scope",
    )
    fake_scope = SimpleNamespace(serving_tables=None, args={}, location_context=None)
    plan_candidate_sql, _params = plan_pricing._candidate_query(fake_scope, service_query, fake_serving)
    assert "WHERE imported.npi IS NULL" in plan_candidate_sql


def test_provider_http_allows_optional_match_filters():
    order = provider_http._parse_provider_order(
        {
            "order": None,
            "require_match": False,
            "filters": [{"field_id": "is_flagged", "operator": "eq", "value": False}],
        },
        None,
    )
    assert order is None

    with pytest.raises(CustomImportReadRequestError, match="order-only queries require imported ordering"):
        provider_http._parse_provider_order({"order": None, "require_match": False, "filters": []}, None)


def test_billing_query_fingerprint_and_seal_include_exclude_match():
    definition = CustomImportDefinition.from_mapping(_boolean_definition_mapping(absent_false=["is_flagged"]))
    context = _read_context(definition)
    scope = ExtensionReadScope("scope:synthetic")

    prepared = read_core._prepare_single_family_relation(
        context,
        NpiEntityRelationQuery(
            context_filters=(),
            filters=(ReadFilter("is_flagged", "eq", False),),
            order_terms=None,
            require_match=False,
        ),
        scope,
    )
    sealed = billing_query._new_billing_import_query(
        prepared,
        require_match=False,
        pinned_target=context.target,
        endpoint_access_state_sha256="a" * 64,
    )
    assert sealed.require_match is False
    assert sealed.prepared.exclude_match is True
    assert billing_query.validate_billing_import_query(sealed, endpoint_access_state_sha256="a" * 64) is sealed


def test_legacy_eav_npi_entity_relation_uses_outerjoin_for_root_order_terms():
    """Legacy EAV root sort terms should join CustomImportRootScalar once rather than running correlated subplans."""
    from sqlalchemy.dialects import postgresql

    definition = CustomImportDefinition.from_mapping(_boolean_definition_mapping(absent_false=["is_flagged"]))
    context = _read_context(definition)
    statement = read_core._npi_entity_relation_statement(
        context,
        filters=(),
        context_filters=(),
        order_terms=(read_core.ReadOrderTerm("is_flagged", "desc", "last"),),
    )
    compiled_sql = str(statement.compile(dialect=postgresql.dialect()))
    assert "LEFT OUTER JOIN mrf.custom_import_root_scalar AS order_root_scalar_0" in compiled_sql
    assert "AS sort_0" in compiled_sql
    assert "(SELECT mrf.custom_import_root_scalar." not in compiled_sql
