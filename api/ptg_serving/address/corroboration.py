# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory corroboration lookups and address contact overlays."""

from __future__ import annotations

import logging
from collections.abc import (
    Iterable,
    Mapping,
)
from typing import Any

from sanic.exceptions import ServiceUnavailable
from sqlalchemy import text

from api.code_systems import EQUIVALENT_PROCEDURE_CODE_SYSTEMS
from api.ptg2_code_filters import (
    INFERRED_PROVIDER_TAXONOMY_RULES,
    InferredProviderTaxonomyRule,
    _normalize_code,
    _normalize_code_system,
    _normalize_npi,
)
from api.ptg2_response import (
    _coerce_json_payload,
    _shape_ptg2_response,
)
from api.ptg2_serving_utils import (
    _row_mapping,
    _uuid_to_hex,
)
from api.ptg2_tables import PTG2_V3_ARCH_VERSION
from api.ptg_serving.address.contact import (
    _coerce_str_list_payload,
    _is_truthy_payload,
    _optional_ptg2_query,
)
from api.ptg_serving.address.evidence import _has_table_columns
from api.ptg_serving.address.models import (
    PTG2_SCHEMA,
    _is_relation_available,
    _is_unified_address_requested,
    normalize_ptg2_mode,
)
from api.ptg_serving.compat import serving_override
from process.ptg_parts.ptg2_shared_blocks import PTG2_V3_SHARED_GENERATION

logger = logging.getLogger(__name__)


def _ptg2_row_address_key(row: dict[str, Any]) -> str | None:
    address_key = row.get("address_key")
    if address_key not in (None, ""):
        return str(address_key)
    address_payload = _coerce_json_payload(row.get("address_payload") or row.get("address"), {})
    if isinstance(address_payload, dict):
        address_key = address_payload.get("address_key")
        if address_key not in (None, ""):
            return str(address_key)
    return None


async def _ptg2_provider_directory_corroboration_table(session) -> str | None:
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    relation = f"{schema}.provider_directory_address_corroboration"
    if await serving_override("_is_relation_available", _is_relation_available)(session, relation):
        return relation
    return None


_PTG2_PROVIDER_DIRECTORY_CORROBORATION_SQL = """
    SELECT DISTINCT ON (npi, address_key::text)
        npi, address_key::text AS address_key, source_key, snapshot_id,
        plan_id, ptg_plan_id, provider_directory_source_id,
        provider_directory_org_name, provider_directory_plan_name,
        provider_directory_provider_resource_id, provider_directory_provider_name,
        provider_directory_role_resource_id, provider_directory_location_resource_id,
        provider_directory_location_name, provider_directory_telephone_number,
        provider_directory_phone_number, provider_directory_phone_extension,
        provider_directory_fax_number, provider_directory_fax_number_digits,
        provider_directory_fax_extension, provider_directory_network_refs,
        provider_directory_insurance_plan_refs, provider_directory_network_names,
        provider_directory_network_matches, provider_directory_plan_context_matched,
        provider_directory_network_context_present,
        provider_directory_insurance_plan_matches, provider_directory_match_type,
        provider_directory_observed_at, address_network_binding,
        address_verification_evidence
    FROM {corroboration_table}
    WHERE provider_directory_active_match IS TRUE
      AND npi = ANY(CAST(:npis AS bigint[]))
      AND address_key = ANY(CAST(:address_keys AS uuid[]))
      AND (CAST(:source_key AS text) IS NULL OR source_key IS NULL OR source_key = CAST(:source_key AS text))
      AND (CAST(:snapshot_id AS text) IS NULL OR snapshot_id IS NULL OR snapshot_id = CAST(:snapshot_id AS text))
      AND (
            CAST(:plan_id AS text) IS NULL
         OR (plan_id IS NULL AND ptg_plan_id IS NULL)
         OR plan_id = CAST(:plan_id AS text)
         OR ptg_plan_id = CAST(:plan_id AS text)
      )
    ORDER BY npi, address_key::text,
             provider_directory_observed_at DESC NULLS LAST,
             provider_directory_source_id
"""


def _provider_directory_lookup_pairs(
    provider_rows: Iterable[dict[str, Any]],
) -> list[tuple[int, str]]:
    """Collect valid NPI and address-key lookup identities."""

    lookup_pairs: list[tuple[int, str]] = []
    for provider_row in provider_rows:
        npi = provider_row.get("npi")
        address_key = _ptg2_row_address_key(provider_row)
        if npi in (None, "") or not address_key:
            continue
        try:
            lookup_pairs.append((int(npi), address_key))
        except TypeError, ValueError:
            continue
    return lookup_pairs


async def _provider_directory_corroboration_by_key(
    session,
    corroboration_table: str,
    lookup_pairs: Iterable[tuple[int, str]],
    *,
    plan_id: str | None,
    snapshot_id: str | None,
    source_key: str | None,
) -> dict[tuple[int, str], dict[str, Any]] | None:
    """Read the newest active corroboration for each provider address."""

    try:
        query = await serving_override("_optional_ptg2_query", _optional_ptg2_query)(
            session,
            text(_PTG2_PROVIDER_DIRECTORY_CORROBORATION_SQL.format(corroboration_table=corroboration_table)),
            {
                "npis": sorted({npi for npi, _ in lookup_pairs}),
                "address_keys": sorted({key for _, key in lookup_pairs}),
                "source_key": source_key,
                "snapshot_id": snapshot_id,
                "plan_id": plan_id,
            },
        )
    except ServiceUnavailable:
        raise
    except Exception as exc:
        logger.warning(
            "ptg2 optional read failed: operation=provider_directory_corroboration error_type=%s",
            type(exc).__name__,
        )
        return None
    return {
        (int(fields["npi"]), str(fields["address_key"])): fields
        for fields in (_row_mapping(corroboration_record) for corroboration_record in query)
        if fields.get("npi") is not None and fields.get("address_key")
    }


def _directory_address_binding(corroboration: Mapping[str, Any]) -> str:
    """Downgrade network binding when plan-context proof is absent."""

    binding = str(corroboration.get("address_network_binding") or "payer_directory_corroborated_location").strip()
    if binding == "payer_directory_corroborated_location" and not _is_truthy_payload(
        corroboration.get("provider_directory_plan_context_matched")
    ):
        return "provider_directory_address"
    return binding


def _overlay_directory_contact_fields(
    provider_fields: dict[str, Any],
    corroboration: Mapping[str, Any],
) -> None:
    """Copy non-empty payer-directory contact fields."""

    for field_name in (
        "telephone_number",
        "phone_number",
        "phone_extension",
        "fax_number",
        "fax_number_digits",
        "fax_extension",
    ):
        corroboration_value = corroboration.get(f"provider_directory_{field_name}")
        if corroboration_value:
            provider_fields[field_name] = corroboration_value


def _directory_address_payload(
    provider_fields: dict[str, Any],
    corroboration: Mapping[str, Any],
    address_network_binding: str,
) -> dict[str, Any]:
    """Merge directory provenance into an owned address payload."""

    address_by_field = _coerce_json_payload(
        provider_fields.get("address_payload") or provider_fields.get("address"),
        {},
    )
    if not isinstance(address_by_field, dict):
        address_by_field = {}
    address_sources = _coerce_str_list_payload(address_by_field.get("address_sources"))
    if "provider_directory_fhir" not in address_sources:
        address_sources.append("provider_directory_fhir")
    directory_fields = (
        "source_id",
        "org_name",
        "plan_name",
        "provider_resource_id",
        "provider_name",
        "role_resource_id",
        "location_resource_id",
        "location_name",
        "network_refs",
        "insurance_plan_refs",
        "network_names",
        "network_matches",
        "plan_context_matched",
        "network_context_present",
        "insurance_plan_matches",
        "match_type",
    )
    address_by_field.update(
        {
            "address_sources": address_sources,
            "address_network_binding": address_network_binding,
            **{
                f"provider_directory_{field_name}": corroboration.get(f"provider_directory_{field_name}")
                for field_name in directory_fields
            },
            "address_verification_evidence": corroboration.get("address_verification_evidence"),
        }
    )
    for contact_field in (
        "telephone_number",
        "phone_number",
        "phone_extension",
        "fax_number",
        "fax_number_digits",
        "fax_extension",
    ):
        if provider_fields.get(contact_field):
            address_by_field[contact_field] = provider_fields[contact_field]
    return address_by_field


def _overlay_provider_directory_row(
    provider_row: dict[str, Any],
    corroboration: Mapping[str, Any],
) -> dict[str, Any]:
    """Apply one exact provider-directory corroboration row."""

    address_network_binding = _directory_address_binding(corroboration)
    updated_provider_by_field = dict(provider_row)
    updated_provider_by_field["location_source"] = "provider_directory_fhir"
    updated_provider_by_field["location_confidence_code"] = address_network_binding
    _overlay_directory_contact_fields(
        updated_provider_by_field,
        corroboration,
    )
    updated_provider_by_field["address_payload"] = _directory_address_payload(
        updated_provider_by_field,
        corroboration,
        address_network_binding,
    )
    return updated_provider_by_field


async def _overlay_provider_directory_corroboration(
    session,
    provider_rows: list[dict[str, Any]],
    *,
    plan_id: str | None = None,
    snapshot_id: str | None = None,
    source_key: str | None = None,
) -> list[dict[str, Any]]:
    """Overlay plan-scoped directory corroboration onto provider rows."""

    if not provider_rows or not (plan_id or snapshot_id or source_key):
        return provider_rows
    lookup_pairs = _provider_directory_lookup_pairs(provider_rows)
    if not lookup_pairs:
        return provider_rows
    corroboration_table = await serving_override(
        "_ptg2_provider_directory_corroboration_table",
        _ptg2_provider_directory_corroboration_table,
    )(session)
    if not corroboration_table:
        return provider_rows
    corroboration_by_key = await serving_override(
        "_provider_directory_corroboration_by_key",
        _provider_directory_corroboration_by_key,
    )(
        session,
        corroboration_table,
        lookup_pairs,
        plan_id=plan_id,
        snapshot_id=snapshot_id,
        source_key=source_key,
    )
    if corroboration_by_key is None:
        return provider_rows
    if not corroboration_by_key:
        return provider_rows
    overlaid_provider_rows: list[dict[str, Any]] = []
    for provider_row in provider_rows:
        raw_npi = provider_row.get("npi")
        if raw_npi is None:
            overlaid_provider_rows.append(provider_row)
            continue
        try:
            match_key = (
                int(raw_npi),
                str(_ptg2_row_address_key(provider_row)),
            )
        except TypeError, ValueError:
            overlaid_provider_rows.append(provider_row)
            continue
        corroboration = corroboration_by_key.get(match_key)
        if not corroboration:
            overlaid_provider_rows.append(provider_row)
            continue
        overlaid_provider_rows.append(_overlay_provider_directory_row(provider_row, corroboration))
    return overlaid_provider_rows


async def _ptg2_address_serving_table(
    session,
    required_columns: set[str],
    *,
    require_legacy_available: bool = False,
) -> str | None:
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    legacy_table = f"{schema}.npi_address"
    if serving_override("_is_unified_address_requested", _is_unified_address_requested)():
        unified_table = f"{schema}.entity_address_unified"
        if await serving_override("_has_table_columns", _has_table_columns)(session, unified_table, required_columns):
            return unified_table
    if require_legacy_available and not await serving_override("_is_relation_available", _is_relation_available)(
        session, legacy_table
    ):
        return None
    return legacy_table


def _inferred_provider_taxonomy_rule(args: dict[str, Any]) -> InferredProviderTaxonomyRule | None:
    # A source-scoped occurrence or explicit NPI is already an exact provider
    # selection. Do not replace that source evidence with a code-family guess.
    if (
        str(args.get("mode") or "").strip().lower() == "exact_source"
        or serving_override("_normalize_npi", _normalize_npi)(args.get("npi")) is not None
    ):
        return None
    requested_system = serving_override("_normalize_code_system", _normalize_code_system)(
        args.get("code_system") or args.get("reported_code_system")
    )
    requested_code = _normalize_code(args.get("code") or args.get("reported_code"))
    # OpenAPI compatibility paths can arrive with only a 5-digit CPT code.
    # Keep the default narrow so short numeric revenue codes such as "450" do not
    # accidentally inherit CPT taxonomy inference.
    if not requested_system and requested_code and requested_code.isdigit() and len(requested_code) == 5:
        requested_system = "CPT"
    if requested_system not in EQUIVALENT_PROCEDURE_CODE_SYSTEMS or not requested_code or not requested_code.isdigit():
        return None
    code_value = int(requested_code)
    return next(
        (rule for rule in INFERRED_PROVIDER_TAXONOMY_RULES if rule.is_match(code_value)),
        None,
    )


def _inferred_provider_taxonomy_code_sql(
    args: dict[str, Any],
    *,
    nt_alias: str,
    schema: str,
    params: dict[str, Any],
    param_prefix: str,
) -> str:
    rule = serving_override("_inferred_provider_taxonomy_rule", _inferred_provider_taxonomy_rule)(args)
    if rule is None:
        return ""
    code_placeholders = []
    for idx, taxonomy_code in enumerate(rule.taxonomy_codes):
        key = f"{param_prefix}_code_{idx}"
        params[key] = taxonomy_code
        code_placeholders.append(f":{key}")
    clauses = []
    if code_placeholders:
        clauses.append(f"{nt_alias}.healthcare_provider_taxonomy_code IN ({', '.join(code_placeholders)})")
    return "(" + " OR ".join(clauses) + ")" if clauses else ""


def _shape_ptg2_manifest_response(
    response_by_field: dict[str, Any],
    args: dict[str, Any],
    *,
    database_evidence: Mapping[str, Any] | None = None,
    storage_generation: str = PTG2_V3_SHARED_GENERATION,
) -> dict[str, Any]:
    manifest_response_by_field = dict(response_by_field)
    manifest_response_by_field["query"] = {
        key: field_value
        for key, field_value in dict(response_by_field.get("query") or {}).items()
        if key != "result_granularity"
    }
    query_payload = manifest_response_by_field["query"]
    provenance_by_field: dict[str, Any] = {
        "arch_version": PTG2_V3_ARCH_VERSION,
        "storage_generation": str(storage_generation),
        "database_backend": "postgresql",
        "plan_id": str(
            query_payload.get("plan_id") or args.get("plan_id") or args.get("plan_external_id") or ""
        ).strip(),
        "snapshot_id": str(query_payload.get("snapshot_id") or args.get("snapshot_id") or "").strip(),
        "source_key": str(query_payload.get("source_key") or args.get("source_key") or "").strip(),
        "mode": normalize_ptg2_mode(query_payload.get("mode") or args.get("mode")),
        "pricing_scope": "plan_scoped_ptg",
    }
    if isinstance(database_evidence, Mapping):
        provenance_by_field["database_evidence"] = dict(database_evidence)
    manifest_response_by_field["provenance"] = provenance_by_field
    manifest_response_by_field["items"] = []
    for response_item_by_field in response_by_field.get("items", []):
        shaped_item_by_field = dict(response_item_by_field)
        shaped_item_by_field.pop("service_code", None)
        shaped_item_by_field.pop("service_code_system", None)
        shaped_item_by_field.pop("tic_prices", None)
        manifest_response_by_field["items"].append(shaped_item_by_field)
    return serving_override("_shape_ptg2_response", _shape_ptg2_response)(manifest_response_by_field, args)


def _ptg2_manifest_id(value: Any) -> str:
    return _uuid_to_hex(value)
