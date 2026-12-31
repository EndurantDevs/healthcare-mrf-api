# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and SQL-shape tests for telehealth-only location modality classification and propagation."""

from __future__ import annotations

import importlib
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import text

from db.models.entity_address_unified import EntityAddressUnified, has_supported_address_storage_columns
from process import (
    address_corroboration_aliases,
    address_corroboration_phase,
    entity_address_snapshot_source,
    network_address_projection,
    network_compact_layout,
    network_geo_search,
    network_geo_search_delta,
    network_geo_search_office,
    provider_directory_address_overlay_collapse,
    provider_directory_address_overlay_rekey,
    provider_directory_address_overlay_rekey_native,
    provider_directory_address_overlay_role_parallel_sql,
    provider_directory_overlay_compact_staging,
    provider_geo_search,
)
from process import address_corroboration_scoring as corroboration_scoring
from process import address_corroboration_v8_sql as corroboration_v8_sql
from process.telehealth_location_modality import (
    is_contradictory_modality_text,
    is_telehealth_only_location,
    is_virtual_placeholder_address,
    location_telehealth_only_sql,
    modality_blind_telehealth_sql,
    role_virtual_only_sql,
    stage_telehealth_vote_sql,
)


def test_physical_type_vi_and_system_matching():
    standard_sys = "http://terminology.hl7.org/CodeSystem/location-physical-type"
    assert is_telehealth_only_location(physical_type_codes=[{"system": standard_sys, "code": "vi"}]) is True
    assert is_telehealth_only_location(physical_type_codes=[{"code": "VI"}]) is True
    assert (
        is_telehealth_only_location(physical_type_codes=[{"system": "http://example.org/custom", "code": "vi"}])
        is False
    )
    assert is_telehealth_only_location(physical_type_codes=[{"system": standard_sys, "code": "bu"}]) is False


def test_rolecode_type_vi_respects_physical_type_override():
    role_sys = "http://terminology.hl7.org/CodeSystem/v3-RoleCode"
    phys_sys = "http://terminology.hl7.org/CodeSystem/location-physical-type"
    assert is_telehealth_only_location(type_codes=[{"system": role_sys, "code": "VI"}]) is True
    assert is_telehealth_only_location(type_codes=[{"code": "vi"}]) is True
    assert is_telehealth_only_location(type_codes=[{"system": "http://example.org/other", "code": "VI"}]) is False
    assert (
        is_telehealth_only_location(
            type_codes=[{"system": role_sys, "code": "VI"}],
            physical_type_codes=[{"system": phys_sys, "code": "bu"}],
        )
        is False
    )
    assert (
        is_telehealth_only_location(
            type_codes=[{"system": role_sys, "code": "VI"}],
            physical_type_codes=[{"code": "cl"}],
        )
        is False
    )


@pytest.mark.parametrize(
    "name_text,desc_text,first_line,expected",
    [
        ("This Location Offers Telehealth Services Only", None, "100 Main St", True),
        ("Example Behavioral Health - Telemedicine Only", None, "200 Oak Ave", True),
        (None, "Clinic only offers virtual care for enrolled members", "300 Pine Rd", True),
        ("Virtual Visits Only Clinic", None, "400 Elm St", True),
        ("Virtual Counseling Only", None, "500 Birch Ln", True),
        ("Telemedicine Provider", None, "600 Cedar St", True),
        ("Example Health Clinic", None, "VIRTUAL VISITS ONLY", True),
        ("Example Health Clinic", None, "VIRTUAL COUNSELING ONLY", True),
        ("Example Health Clinic", None, "TELEMEDICINE PROVIDER", True),
        ("Example Health Clinic", None, "TELEHEALTH ONLY", True),
        ("Example Health Clinic", "Offers telehealth and primary care", "100 Main St", False),
        ("Example Health Clinic", None, "100 Main St", False),
    ],
)
def test_explicit_phrases_and_virtual_placeholders(name_text, desc_text, first_line, expected):
    assert is_telehealth_only_location(name=name_text, description=desc_text, first_line=first_line) is expected


@pytest.mark.parametrize(
    "contradictory_text",
    [
        "Not telehealth only",
        "This site is not a telehealth-only office",
        "In-person and telehealth visits available",
        "In person appointments welcome",
        "Walk-in clinic with telehealth support",
        "Walk in care available",
        "On-site laboratory and virtual visits",
        "Onsite consultations offered",
    ],
)
def test_contradictory_phrases_override_all_virtual_signals(contradictory_text):
    assert is_contradictory_modality_text(contradictory_text) is True
    assert is_virtual_placeholder_address(f"VIRTUAL VISITS ONLY - {contradictory_text}") is False
    assert (
        is_telehealth_only_location(
            physical_type_codes=[{"code": "vi"}],
            type_codes=[{"code": "VI"}],
            name=contradictory_text,
            first_line="VIRTUAL VISITS ONLY",
            role_telehealth=[{"supported": True, "virtual_only": True}],
        )
        is False
    )


def test_role_telehealth_array_contract():
    assert is_telehealth_only_location(role_telehealth=[{"supported": True, "virtual_only": True}]) is True
    assert is_telehealth_only_location(role_telehealth=[{"supported": True}]) is False
    assert is_telehealth_only_location(role_telehealth=[{"supported": True, "virtual_only": False}]) is False
    assert is_telehealth_only_location(role_telehealth=[{"supported": True, "virtual_only": "true"}]) is False
    assert is_telehealth_only_location(role_telehealth={"virtual_only": True}) is False


def test_reviewed_telehealth_preserves_physical_delivery_methods():
    delivery_url = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/delivery-method"
    virtual_only_resource = {
        "extension": [
            {
                "url": delivery_url,
                "extension": [
                    {"url": "type", "valueCodeableConcept": {"coding": [{"code": "virtual"}]}},
                    {"url": "virtualModalities", "valueCodeableConcept": {"coding": [{"code": "web"}]}},
                ],
            }
        ]
    }
    hybrid_resource = {
        "extension": [
            {
                "url": delivery_url,
                "extension": [{"url": "type", "valueCodeableConcept": {"coding": [{"code": "physical"}]}}],
            },
            {
                "url": delivery_url,
                "extension": [{"url": "type", "valueCodeableConcept": {"coding": [{"code": "virtual"}]}}],
            },
        ]
    }
    legacy_bool_resource = {
        "extension": [
            {
                "url": "https://healthporta.com/fhir/provider-directory/telehealth",
                "valueBoolean": True,
            }
        ]
    }
    provider_directory_fhir_mod = importlib.import_module("process.provider_directory_fhir")
    virtual_entries = provider_directory_fhir_mod._reviewed_telehealth(virtual_only_resource)
    assert len(virtual_entries) == 1
    assert virtual_entries[0]["supported"] is True
    assert virtual_entries[0]["virtual_only"] is True

    hybrid_entries = provider_directory_fhir_mod._reviewed_telehealth(hybrid_resource)
    assert len(hybrid_entries) == 1
    assert hybrid_entries[0]["supported"] is True
    assert "virtual_only" not in hybrid_entries[0]

    legacy_entries = provider_directory_fhir_mod._reviewed_telehealth(legacy_bool_resource)
    assert legacy_entries == [{"supported": True}]


def test_sql_expressions_use_postgres_word_boundaries_never_backslash_b():
    loc_sql = location_telehealth_only_sql("loc", role_alias="role")
    role_sql = role_virtual_only_sql("role.telehealth")
    blind_sql = modality_blind_telehealth_sql("a.first_line", "a.second_line")
    for fragment in (loc_sql, role_sql, blind_sql):
        assert r"\b" not in fragment
    assert r"\m" in loc_sql and r"\M" in loc_sql
    assert "jsonb_typeof((role.telehealth)::jsonb) = 'array'" in role_sql
    assert "@> '[{\"virtual_only\": true}]'::jsonb" in role_sql
    assert "THEN NULL::boolean ELSE false::boolean END" in blind_sql


def test_overlay_collapse_and_role_parallel_sql_normalize_before_content_key():
    collapse_sql = provider_directory_address_overlay_collapse.collapse_component_select_sql(
        "SELECT * FROM mrf.stage_overlay", "source_record_id"
    )
    assert "BOOL_AND(COALESCE(deduped_raw.is_telehealth_only, false)) OVER (" in collapse_sql
    assert "PARTITION BY deduped_raw.source_id, deduped_raw.npi, deduped_raw.address_key" in collapse_sql
    assert "is_telehealth_only" in collapse_sql

    assert "is_telehealth_only" in provider_directory_address_overlay_role_parallel_sql.LOCATION_SCRATCH_COLUMNS_SQL
    assert "role_is_virtual_only" in provider_directory_address_overlay_role_parallel_sql.ROLE_SCRATCH_COLUMNS_SQL
    assert "is_telehealth_only" in provider_directory_address_overlay_role_parallel_sql.FINAL_SCRATCH_COLUMNS_SQL
    stage2b_sql = provider_directory_address_overlay_role_parallel_sql.build_stage2_select_sql(
        None, {}, child_partition_ref="mrf.final_part_0"
    )
    assert "BOOL_AND(COALESCE(raw_joined.is_telehealth_only, false)) OVER (" in stage2b_sql


def test_source_select_sql_projects_three_valued_modality_for_blind_sources():
    entity_address_unified_mod = importlib.import_module("process.entity_address_unified")
    available_by_table = {
        "npi_address": True,
        "doctor_clinician_address": True,
        "provider_enrollment_ffs": True,
        "provider_enrollment_ffs_address": True,
        "mrf_address": True,
        "facility_anchor": True,
        "provider_directory_practitioner": True,
        "provider_directory_practitioner_role": True,
        "provider_directory_location": True,
        "provider_directory_organization": True,
        "provider_directory_organization_affiliation": True,
    }
    selects = entity_address_unified_mod._source_selects("mrf", available_by_table)
    joined_sql = "\n".join(selects)
    blind_count = sum(1 for sql_text in selects if "THEN NULL::boolean ELSE false::boolean END" in sql_text)
    assert blind_count == 3
    assert "AS is_telehealth_only" in joined_sql
    assert "false::boolean AS is_telehealth_only" in joined_sql
    assert "location-physical-type" in joined_sql


def test_corroboration_wiring_excludes_telehealth_modality():
    fhir_cfg = corroboration_scoring.FhirOverlayExportConfig(has_dataset_table=True, has_overlay_telehealth_only=True)
    assert "NOT COALESCE(overlay.is_telehealth_only, false)" in corroboration_scoring.fhir_overlay_export_sql(
        "mrf", fhir_cfg
    )
    obs = corroboration_scoring.fhir_observations(
        "mrf",
        corroboration_scoring.FhirCorroborationSqlConfig(
            shards=8, has_source_table=True, has_dataset_table=True, has_overlay_telehealth_only=True
        ),
    )
    assert "NOT COALESCE(overlay.is_telehealth_only, false)" in obs.filters
    stage_export_sql = corroboration_scoring.copy_stage_export_sql("mrf", "stage_tbl", has_telehealth_only_column=True)
    assert "WHEN COALESCE(t.is_telehealth_only, false) THEN 'mail'::varchar" in stage_export_sql
    v8_stage_cte = corroboration_v8_sql.stage_rows_cte_sql(
        "mrf",
        "stage_tbl",
        "TRUE",
        ("", "NULL::uuid"),
        has_entity_subtype_column=False,
        has_second_line_column=True,
        has_telehealth_only_column=True,
    )
    assert "OR COALESCE(t.is_telehealth_only, false)" in v8_stage_cte


def test_geo_projection_delta_rejects_unpopulated_telehealth_receipt(monkeypatch):
    """Geo delta reuse rejects predecessor receipts that did not populate is_telehealth_only."""
    assert (
        dict(network_compact_layout.OPTIONAL_ADDRESS_COLUMN_DEFAULTS)["is_telehealth_only"].lower() == "false::boolean"
    )
    assert "is_telehealth_only" in network_geo_search._OPTIONAL_LOCATION_COLUMNS
    monkeypatch.setattr(
        network_geo_search,
        "geo_search_receipt",
        lambda _cand: {
            "source_count_populated": True,
            "telehealth_only_populated": False,
            "sources": {"artifacts": [{"candidate_id": "cand-1", "schema_name": "network_candidate_1"}]},
        },
    )
    pred_candidate = {
        "candidate_id": "cand-1",
        "schema_name": "network_candidate_1",
        "validation_json": {
            "serving_readiness": {
                "slice_contract_version": 2,
                "office_dict_network_ids": True,
                "geo_search_office_key": True,
                "geo_search_delta_chain_depth": 0,
                "geo_search_loo_plan": {
                    "v": 2,
                    "has_plan": False,
                    "has_inline_logits": False,
                    "direct": [],
                    "fallback": [],
                },
                "geo_search_ref_generations_verified": True,
                "geo_search_ref_generations": {},
            }
        },
    }
    delta_ctx = network_geo_search_delta.GeoDeltaPredecessorContext(
        expected_head=1,
        source_generations_by_key={},
        address_artifact_by_field={},
        control_schema="mrf",
        has_telehealth_only=True,
    )
    with pytest.raises(network_geo_search_delta._GeoDeltaFallback, match="predecessor_geo_receipt_incompatible"):
        network_geo_search_delta._validate_predecessor_metadata(
            pred_candidate, delta_ctx, has_source_count=True, has_telehealth_only=True
        )


def test_geo_projections_wire_telehealth_modality():
    """Provider and network geo projection SQL builders exclude telehealth-only offices."""
    assert "attname = 'is_telehealth_only'" in provider_geo_search.geo_telehealth_only_column_available("rel")
    copy_sql = provider_geo_search._addresses_copy_plan_sql(
        "mrf",
        "mrf.load_stage",
        uses_service_locations=True,
        has_entity_type=True,
        has_row_origin=True,
        has_telehealth_only=True,
        available_office_cols=frozenset(),
    )
    assert "AND NOT COALESCE(a.is_telehealth_only, false)" in copy_sql
    _prefix, office_cte = network_geo_search_office._visible_serving_cte_sql(
        "mrf.staged_geo",
        loo_scores_table=None,
        loo_plan=None,
        layout=None,
        has_carried_loo=False,
        has_staged_confidence=False,
        has_staged_telehealth_only=True,
    )
    assert "NOT COALESCE(g.is_telehealth_only, false)" in office_cte


def test_sql_templates_have_zero_stray_sqlalchemy_bind_params():
    """SQLAlchemy text() must never parse regex groups as named bind parameters."""
    fhir_mod = importlib.import_module("process.provider_directory_fhir")
    entity_mod = importlib.import_module("process.entity_address_unified")
    standalone_exprs = (
        location_telehealth_only_sql("loc", role_alias="role"),
        role_virtual_only_sql("role.telehealth"),
        modality_blind_telehealth_sql("a.first_line", "a.second_line"),
        stage_telehealth_vote_sql("s"),
    )
    for expr_sql in standalone_exprs:
        assert "(?:" not in expr_sql
        assert dict(text(expr_sql).compile().params) == {}

    for component_name in fhir_mod.ADDRESS_OVERLAY_COMPONENT_INSERT_TEMPLATES:
        rendered_sql = fhir_mod._address_overlay_component_insert_sql("mrf", "stage_ov", component=component_name)
        assert "(?:" not in rendered_sql
        stray_params = set(text(rendered_sql).compile().params) - {"run_id", "source_ids"}
        assert stray_params == set(), f"{component_name} leaked bind params: {stray_params}"

    available_tables = {
        tbl: True
        for tbl in (
            "npi_address",
            "doctor_clinician_address",
            "provider_enrollment_ffs",
            "provider_enrollment_ffs_address",
            "mrf_address",
            "facility_anchor",
            "provider_directory_practitioner",
            "provider_directory_practitioner_role",
            "provider_directory_location",
            "provider_directory_organization",
            "provider_directory_organization_affiliation",
        )
    }
    for select_sql in entity_mod._source_selects("mrf", available_tables):
        assert dict(text(select_sql).compile().params) == {}


def test_compact_staging_rekey_and_corroboration_alias_modality():
    role_cols = provider_directory_overlay_compact_staging.OVERLAY_USED_COLUMNS_BY_TABLE[
        "provider_directory_practitioner_role"
    ]
    loc_cols = provider_directory_overlay_compact_staging.OVERLAY_USED_COLUMNS_BY_TABLE["provider_directory_location"]
    assert "telehealth" in role_cols
    assert {"name", "description", "physical_type_codes", "type_codes"}.issubset(loc_cols)

    fhir_mod = importlib.import_module("process.provider_directory_fhir")
    batch_exprs = provider_directory_address_overlay_rekey._rekey_batch_expressions(
        fhir_mod, '"mrf"', "overlay.state_name", "'US'", None
    )
    rekey_subquery = provider_directory_address_overlay_rekey._rekey_source_subquery_sql(
        "mrf.overlay_src",
        batch_exprs,
        country_input="'US'",
        has_existing_members=True,
    )
    assert "BOOL_AND(rekeyed.is_telehealth_only) OVER (" in rekey_subquery
    assert "PARTITION BY rekeyed.source_id, rekeyed.npi, rekeyed.address_key" in rekey_subquery

    native_options = SimpleNamespace(source_bound_values=None, include_tableoid=False, batch_relation=None)
    native_subquery = provider_directory_address_overlay_rekey_native._rekey_projected_source_sql(
        fhir_mod, "mrf", "mrf.overlay_src", native_options, include_physical_ids=False, include_members=True
    )
    assert "BOOL_AND(rekeyed.is_telehealth_only) OVER (" in native_subquery

    alias_sql = address_corroboration_aliases.select_aliases(
        "mrf",
        "stage_u",
        address_corroboration_aliases.AliasSqlConfig(
            overlay_table="provider_directory_address_overlay",
            has_stage_telehealth_only=True,
            has_overlay_telehealth_only=True,
        ),
        "",
    )
    assert "NOT COALESCE(t.is_telehealth_only, false)" in alias_sql
    assert "NOT COALESCE(f.is_telehealth_only, false)" in alias_sql
    assert hasattr(address_corroboration_phase, "_enforce_virtual_only_stage_scores")


@pytest.mark.asyncio
async def test_legacy_immutable_address_snapshot_layout_and_copy_compatibility():
    all_cols = set(EntityAddressUnified.__table__.columns.keys())
    legacy_cols = all_cols - {"is_telehealth_only"}
    assert has_supported_address_storage_columns(all_cols) is True
    assert has_supported_address_storage_columns(legacy_cols) is True
    assert has_supported_address_storage_columns(legacy_cols | {"payer_positive_logits"}) is True
    assert has_supported_address_storage_columns(all_cols - {"location_key"}) is False
    assert has_supported_address_storage_columns(all_cols | {"unexpected_col"}) is False

    legacy_model = entity_address_snapshot_source._copy_model(EntityAddressUnified, False, has_telehealth_only=False)
    assert "is_telehealth_only" not in legacy_model.__table__.columns

    def _attr(col_name: str, type_oid: int, type_name: str):
        return SimpleNamespace(name=col_name, type=SimpleNamespace(oid=type_oid, schema="pg_catalog", name=type_name))

    src_attrs = (_attr("location_key", 25, "text"), _attr("confidence_score", 21, "int2"))
    dst_attrs = (*src_attrs, _attr("is_telehealth_only", 16, "bool"))
    prepare_mock = AsyncMock(
        side_effect=[
            SimpleNamespace(get_attributes=lambda: src_attrs),
            SimpleNamespace(get_attributes=lambda: dst_attrs),
        ]
    )
    projection = await network_address_projection.retained_address_copy_columns(
        SimpleNamespace(prepare=prepare_mock), "SELECT * FROM old_addr", "new_addr"
    )
    assert 'FALSE::boolean AS "is_telehealth_only"' in projection
    assert '"is_telehealth_only":false' in network_address_projection.retained_address_payload("a")


def test_not_only_telehealth_phrases_rejected_in_python():
    """Reject 'not only/just telehealth' constructions without breaking valid telehealth-only text."""
    assert is_telehealth_only_location(description="We offer not only telehealth but also office visits.") is False
    assert is_telehealth_only_location(description="Not only offers virtual care for families.") is False
    assert is_telehealth_only_location(description="This office is not just a telemedicine center.") is False
    assert is_telehealth_only_location(description="We offer only telehealth") is True
    assert (
        is_telehealth_only_location(description="Telehealth only — we treat not only adults but also children.") is True
    )


@pytest.mark.asyncio
async def test_v2_snapshot_copy_models_handle_missing_and_present_telehealth():
    """Verify v2 source-copy adapts to pre-modality and modality-capable sources."""
    from db.models import EntityAddressUnified
    from process import entity_address_snapshot_source

    models = (EntityAddressUnified, SimpleNamespace(__tablename__="support_tbl"))
    legacy_session = SimpleNamespace(scalar=AsyncMock(side_effect=[None, None]), execute=AsyncMock())
    legacy_models = await entity_address_snapshot_source._prepare_score_copy_models(
        legacy_session, models, "src_legacy", "stage_dst"
    )
    assert "is_telehealth_only" not in legacy_models[0].__table__.columns
    assert "payer_positive_logits" not in legacy_models[0].__table__.columns

    modern_session = SimpleNamespace(scalar=AsyncMock(side_effect=[True, True]), execute=AsyncMock())
    modern_models = await entity_address_snapshot_source._prepare_score_copy_models(
        modern_session, models, "src_modern", "stage_dst"
    )
    assert "is_telehealth_only" in modern_models[0].__table__.columns
    assert "payer_positive_logits" in modern_models[0].__table__.columns

    bad_session = SimpleNamespace(scalar=AsyncMock(side_effect=[None, False]), execute=AsyncMock())
    with pytest.raises(RuntimeError, match="ordinary boolean"):
        await entity_address_snapshot_source._prepare_score_copy_models(bad_session, models, "src_bad", "stage_dst")


@pytest.mark.asyncio
async def test_mixed_compact_layouts_preserve_payer_logits_and_custom_telehealth(monkeypatch):
    """Preserve base payer_positive_logits and detect custom is_telehealth_only in compact layouts."""
    from process import network_approved_site_source, network_geo_search, network_serving_read
    from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout

    candidate_id = "11111111-1111-4111-8111-111111111111"
    cand_schema = "network_candidate_" + candidate_id.replace("-", "")
    layout = CompactNetworkLayout(
        CompactAddressRelation(cand_schema, "network_slice_ref"),
        CompactAddressRelation("mrf", "entity_address_unified"),
        (CompactEdgeArtifact(candidate_id, cand_schema),),
        custom=CompactAddressRelation(cand_schema, "entity_address_unified"),
    )
    geo_conn = SimpleNamespace(fetchval=AsyncMock(side_effect=[False, True]))
    assert await network_geo_search._has_telehealth_only_column(geo_conn, layout) is True
    assert "geo_search,sources,custom,table_name" in network_serving_read._pinned_address_columns_sql()

    base_cols = ('"location_key"', '"is_telehealth_only"', '"payer_positive_logits"')
    custom_cols = ('"location_key"', '"is_telehealth_only"')
    fake_receipt = SimpleNamespace(
        schema_name="mrf",
        compact_address_relations=True,
        generation_id=1,
        records=(),
        as_dict=lambda: {"records": []},
    )
    monkeypatch.setattr(
        network_approved_site_source,
        "resolve_network_serving_manifest",
        AsyncMock(return_value=SimpleNamespace(compact_layout=layout)),
    )
    monkeypatch.setattr(
        network_approved_site_source, "resolve_retained_site_adoptions", AsyncMock(return_value=fake_receipt)
    )
    monkeypatch.setattr(
        network_approved_site_source, "_address_copy_columns", AsyncMock(side_effect=[base_cols, custom_cols])
    )
    import api.network_compact_address as compact_address

    monkeypatch.setattr(compact_address, "compact_address_native_sql", lambda *_a, **kw: (f"COLS:{kw['columns']}", ()))
    _sql, _args, merged_cols = await network_approved_site_source._copy_source_context(
        object(), fake_receipt, '"dst"', "registry"
    )
    assert '"payer_positive_logits"' in merged_cols and '"is_telehealth_only"' in merged_cols


@pytest.mark.asyncio
async def test_compact_office_pin_handles_mixed_optional_columns(monkeypatch):
    """Compact office pinning keeps both payer_positive_logits and is_telehealth_only across mixed heaps."""
    from process import network_compact_offices
    from process.network_address_projection import PinnedAddressSource
    from process.network_compact_layout import CompactAddressRelation
    from process.network_membership_copy import MembershipCopyTarget

    candidate_id = "11111111-1111-4111-8111-111111111111"
    cand_schema = "network_candidate_" + candidate_id.replace("-", "")
    custom_rel = CompactAddressRelation(cand_schema, "entity_address_unified")

    def _column_entry(col_name: str, pg_type: str, is_not_null: bool) -> dict[str, object]:
        return {
            "attname": col_name,
            "type_name": pg_type,
            "attnotnull": is_not_null,
            "collation_schema": None,
            "collation_name": None,
            "attgenerated": "",
        }

    base_shape_rows = [
        _column_entry("location_key", "text", True),
        _column_entry("payer_positive_logits", "jsonb", False),
        _column_entry("is_telehealth_only", "boolean", True),
    ]
    custom_shape_rows = [base_shape_rows[0], base_shape_rows[2]]
    copy_target = MembershipCopyTarget(
        "22222222-2222-4222-8222-222222222222",
        "33333333-3333-4333-8333-333333333333",
        "44444444-4444-4444-8444-444444444444",
        candidate_id,
        cand_schema,
    )
    pin_conn = SimpleNamespace(execute=AsyncMock(), fetchval=AsyncMock(return_value=False))
    monkeypatch.setattr(network_compact_offices, "_projection_columns", AsyncMock())
    monkeypatch.setattr(network_compact_offices, "_shape", AsyncMock(return_value=custom_shape_rows))
    pinned_cols = await network_compact_offices._pin_custom(
        pin_conn, copy_target, custom_rel, '"mrf"."entity_address_unified"', base_shape_rows, None
    )
    assert "payer_positive_logits" in pinned_cols and "is_telehealth_only" in pinned_cols
    rel_sql = network_compact_offices.compact_office_relation_sql(
        network_compact_offices.CompactOfficeSources(
            PinnedAddressSource("mrf", "entity_address_unified", "a" * 64), custom=custom_rel
        ),
        columns=pinned_cols,
    )
    assert "FALSE::boolean" in rel_sql and "NULL::jsonb" in rel_sql
