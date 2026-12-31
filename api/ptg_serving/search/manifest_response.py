# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Manifest procedure details, provenance, compact items, and no-match responses."""

from __future__ import annotations

import logging
from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)
from typing import Any

from sanic.exceptions import ServiceUnavailable
from sqlalchemy import text

from api.code_systems import canonical_catalog_code
from api.network_read_execution import qualified_relation_sql
from api.plan_release_serving import (
    PlanReleaseServingSelection,
    PlanReleaseSnapshotBinding,
    _empty_plan_release_pagination,
    _plan_release_no_match_query,
    annotate_plan_release_response,
)
from api.ptg2_candidate_audit import PTG2CandidateAuditAccess
from api.ptg2_code_filters import _normalize_code_system
from api.ptg2_response import (
    _catalog_key,
    _coerce_json_payload,
    _include_ptg2_sources,
    _price_response_fields,
)
from api.ptg2_serving_utils import _row_mapping
from api.ptg2_serving_utils import has_location_filter as _has_location_filter
from api.ptg2_serving_utils import sanitize_address_contact_payload as _sanitize_address_contact_payload
from api.ptg2_shared_blocks import (
    PTG2SharedBlockError,
    fetch_snapshot_source_provenance,
)
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.contact import (
    _apply_address_display_policy,
    _coerce_str_list_payload,
    _first_payload_value,
    _optional_ptg2_query,
    _promote_address_provenance_fields,
)
from api.ptg_serving.address.evidence import (
    _add_location_phone_fields,
    _address_verification_payload,
)
from api.ptg_serving.address.models import (
    PTG2_SCHEMA,
    normalize_ptg2_mode,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.manifests.scope import (
    _required_logical_snapshot_id,
    _required_source_count,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

logger = logging.getLogger(__name__)


def _cached_procedure_details(
    session: Any,
    schema: str,
    lookup_keys: list[tuple[str, str]],
) -> tuple[dict[tuple[str, str], dict[str, Any]], list[tuple[str, str]]]:
    """Read cached procedure catalog descriptions for verified reader sessions."""
    from api.reader_metadata_cache import reader_metadata_get

    resolved: dict[tuple[str, str], dict[str, Any]] = {}
    missing_keys: list[tuple[str, str]] = []
    for code_system, code in lookup_keys:
        hit, cached_detail = reader_metadata_get(session, "code_catalog", f"{schema}:{code_system}:{code}")
        if hit:
            if cached_detail is not None:
                resolved[(code_system, code)] = dict(cached_detail)
        else:
            missing_keys.append((code_system, code))
    return resolved, missing_keys


def _store_procedure_details_cache(
    session: Any,
    schema: str,
    missing_keys: Sequence[tuple[str, str]],
    fetched: Mapping[tuple[str, str], dict[str, Any]],
) -> None:
    """Persist fetched procedure catalog descriptions in the bind metadata cache."""
    from api.reader_metadata_cache import reader_metadata_set

    for code_system, code in missing_keys:
        detail = fetched.get((code_system, code))
        reader_metadata_set(
            session,
            "code_catalog",
            f"{schema}:{code_system}:{code}",
            dict(detail) if detail is not None else None,
            ttl_seconds=300.0 if detail is not None else 30.0,
        )


async def _fetch_catalog_details(
    session,
    schema: str,
    missing_keys: Sequence[tuple[str, str]],
    optional_query_fn,
) -> dict[tuple[str, str], dict[str, Any]] | None:
    """Query uncached procedure display names from code_catalog."""
    clauses = [f"(code_system = :code_system_{idx} AND code = :code_{idx})" for idx in range(len(missing_keys))]
    query_parameters_by_name = {
        key: value
        for idx, (code_system, code) in enumerate(missing_keys)
        for key, value in ((f"code_system_{idx}", code_system), (f"code_{idx}", code))
    }
    catalog_relation = (
        qualified_relation_sql(schema, "code_catalog")
        if getattr(session, "info", {}).get("api_reader_verified") is True
        else f"{schema}.code_catalog"
    )
    try:
        catalog_rows = await optional_query_fn(
            session,
            text(
                f"SELECT code_system, code, display_name, short_description FROM {catalog_relation} WHERE {' OR '.join(clauses)}"
            ),
            query_parameters_by_name,
        )
    except ServiceUnavailable:
        raise
    except Exception as exc:
        logger.warning(
            "ptg2 optional read failed: operation=procedure_details_for_rows error_type=%s",
            type(exc).__name__,
        )
        return None
    return {
        (str(meta.get("code_system") or ""), str(meta.get("code") or "")): {
            "procedure_name": meta.get("display_name"),
            "procedure_description": meta.get("short_description") or meta.get("display_name"),
        }
        for meta in (_row_mapping(record) for record in catalog_rows)
    }


async def _procedure_details_for_rows(
    session,
    serving_rows: Sequence[Mapping[str, Any]],
) -> dict[tuple[str, str], dict[str, Any]]:
    """Load display names and short descriptions for distinct reported procedure codes."""
    lookup_keys = sorted(
        key
        for key in {
            _catalog_key(serving_row.get("reported_code_system"), serving_row.get("reported_code"))
            for serving_row in serving_rows
            if serving_row.get("reported_code_system") and serving_row.get("reported_code")
        }
        if key is not None
    )
    if not lookup_keys:
        return {}
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    optional_query_fn = serving_override("_optional_ptg2_query", _optional_ptg2_query)
    use_cache = (
        getattr(session, "info", {}).get("api_reader_verified") is True and optional_query_fn is _optional_ptg2_query
    )
    resolved, missing_keys = _cached_procedure_details(session, schema, lookup_keys) if use_cache else ({}, lookup_keys)
    if not missing_keys:
        return resolved
    fetched = await _fetch_catalog_details(session, schema, missing_keys, optional_query_fn)
    if fetched is None:
        return resolved
    if use_cache:
        _store_procedure_details_cache(session, schema, missing_keys, fetched)
    resolved.update(fetched)
    return resolved


async def _ptg2_source_provenance_for_rows(
    session: Any,
    serving_tables: PTG2ServingTables,
    serving_rows: Iterable[Mapping[str, Any]],
    *,
    candidate_audit_access: PTG2CandidateAuditAccess | None = None,
) -> dict[int, dict[str, Any]]:
    source_keys: set[int] = set()
    for serving_row in serving_rows:
        source_key = serving_row.get("source_artifact_key")
        if source_key is None:
            source_key = serving_row.get("source_key")
        if isinstance(source_key, bool) or source_key is None:
            raise PTG2ManifestArtifactError("PTG2 v3 serving row is missing exact source provenance")
        try:
            source_keys.add(int(source_key))
        except (TypeError, ValueError) as exc:
            raise PTG2ManifestArtifactError("PTG2 v3 serving row has an invalid source key") from exc
    read_options_by_name = (
        {"serving_tables": serving_tables, "candidate_audit_access": candidate_audit_access}
        if getattr(serving_tables, "physical_binding", None) is not None
        else {}
    )
    try:
        return await serving_override("fetch_snapshot_source_provenance", fetch_snapshot_source_provenance)(
            session,
            schema_name=serving_override("PTG2_SCHEMA", PTG2_SCHEMA),
            logical_snapshot_id=_required_logical_snapshot_id(serving_tables),
            source_keys=source_keys,
            expected_source_count=serving_override("_required_source_count", _required_source_count)(serving_tables),
            **read_options_by_name,
        )
    except PTG2SharedBlockError as exc:
        raise PTG2ManifestArtifactError(str(exc)) from exc


def _logical_source_key(
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
) -> str | None:
    source_key = serving_tables.source_key or args.get("source_key")
    normalized = str(source_key or "").strip()
    return normalized or None


def _item_source_provenance(
    provenance: Mapping[str, Any],
) -> dict[str, Any]:
    source_key = provenance.get("source_key")
    if isinstance(source_key, bool) or source_key is None:
        raise PTG2ManifestArtifactError("PTG2 v3 source provenance is missing its dense artifact key")
    return {
        **{key: value for key, value in provenance.items() if key != "source_key"},
        "source_artifact_key": int(source_key),
    }


def _hide_source_artifact_key_unless_requested(
    items: Iterable[dict[str, Any]],
    args: Mapping[str, Any],
) -> None:
    if _include_ptg2_sources(dict(args)):
        return
    for item in items:
        item.pop("source_artifact_key", None)


def _row_price_response_fields(
    serving_row_by_field: Mapping[str, Any],
) -> dict[str, list[dict[str, Any]]]:
    response_field_names = ("prices", "tic_prices", "price_summary")
    if all(field_name in serving_row_by_field for field_name in response_field_names):
        return {field_name: list(serving_row_by_field.get(field_name) or []) for field_name in response_field_names}
    return _price_response_fields(serving_row_by_field.get("prices") or [])


def _compact_provider_identity_fields(
    serving_row: Mapping[str, Any],
    args: Mapping[str, Any],
    address_payload: dict[str, Any],
    provider_set_hash: Any,
    specialties: list[Any],
    classifications: list[Any],
    specializations: list[Any],
) -> dict[str, Any]:
    """Shape provider identity, taxonomy, and address fields."""

    primary_specialty = serving_row.get("primary_specialty") or (specialties[0] if specialties else None)
    primary_specialization = serving_row.get("primary_specialization") or (
        specializations[0] if specializations else None
    )
    return {
        "npi": serving_row.get("npi") or args.get("npi"),
        "provider_ordinal": serving_row.get("provider_ordinal") or serving_row.get("npi") or provider_set_hash,
        "provider_name": serving_row.get("provider_name"),
        "plan_id": serving_row.get("plan_id"),
        "plan_market_type": serving_row.get("plan_market_type"),
        "state": serving_row.get("state"),
        "city": serving_row.get("city"),
        "zip5": serving_row.get("zip5"),
        "location_hash": serving_row.get("location_hash"),
        "location_source": serving_row.get("location_source"),
        "location_confidence_code": serving_row.get("location_confidence_code"),
        "address": address_payload,
        "taxonomy_codes": _coerce_json_payload(serving_row.get("taxonomy_codes"), []),
        "specialties": specialties,
        "primary_specialty": primary_specialty,
        "classification": classifications[0] if classifications else None,
        "classifications": classifications,
        "specialization": primary_specialization,
        "primary_specialization": primary_specialization,
        "specializations": specializations,
    }


def _compact_procedure_rate_fields(
    serving_row: Mapping[str, Any],
    provider_set_hash: Any,
    provider_set_hashes: list[Any],
) -> dict[str, Any]:
    """Shape procedure identity and negotiated-rate reference fields."""

    billing_code = serving_row.get("billing_code") or serving_row.get("reported_code")
    billing_system = serving_row.get("billing_code_type") or serving_row.get("reported_code_system")
    return {
        "procedure_code": serving_row.get("procedure_code"),
        "hp_procedure_code": serving_row.get("procedure_code"),
        "procedure_name": (
            serving_row.get("procedure_name")
            if "procedure_name" in serving_row
            else serving_row.get("procedure_display_name")
        ),
        "procedure_description": serving_row.get("procedure_description"),
        "billing_code_type_version": serving_row.get("billing_code_type_version"),
        "source_procedure_name": serving_row.get("source_procedure_name"),
        "source_procedure_description": serving_row.get("source_procedure_description"),
        "catalog_procedure_name": serving_row.get("catalog_procedure_name"),
        "catalog_procedure_description": serving_row.get("catalog_procedure_description"),
        "service_code": billing_code,
        "service_code_system": billing_system,
        "reported_code": serving_row.get("reported_code"),
        "reported_code_system": serving_row.get("reported_code_system"),
        "negotiation_arrangement": serving_row.get("negotiation_arrangement"),
        "billing_code": billing_code,
        "billing_code_type": billing_system,
        "provider_set_hash": provider_set_hash,
        "provider_set_hashes": provider_set_hashes or ([provider_set_hash] if provider_set_hash else []),
        "provider_count": serving_row.get("provider_count"),
        "provider_set_count": serving_row.get("provider_set_count"),
        "price_set_hash": serving_row.get("price_set_hash"),
        "rate_pack_hash": serving_row.get("rate_pack_hash") or serving_row.get("serving_rate_id"),
    }


def _compact_source_fields(
    serving_row: Mapping[str, Any],
    args: Mapping[str, Any],
) -> dict[str, Any]:
    """Shape source provenance and request snapshot fields."""

    return {
        "source_key": serving_row.get("source_key") or args.get("source_key"),
        "source_artifact_key": serving_row.get("source_artifact_key"),
        "source_type": serving_row.get("source_type"),
        "identity_kind": serving_row.get("identity_kind"),
        "identity_sha256": serving_row.get("identity_sha256"),
        "raw_container_sha256": serving_row.get("raw_container_sha256"),
        "logical_json_sha256": serving_row.get("logical_json_sha256"),
        "logical_hash_deferred": serving_row.get("logical_hash_deferred"),
        "source_trace_set_hash": serving_row.get("source_trace_set_hash"),
        "snapshot_id": serving_row.get("snapshot_id") or args.get("snapshot_id"),
        "network_names": _coerce_str_list_payload(serving_row.get("network_names")),
        "source_trace": _coerce_json_payload(
            _first_payload_value(
                serving_row.get("hydrated_source_trace"),
                serving_row.get("source_trace"),
            ),
            [],
        ),
        "confidence": serving_row.get("confidence") or {"network": "tic_rate_npi_tin"},
    }


def _apply_compact_location_fields(
    provider_item_by_field: dict[str, Any],
    serving_row_by_field: dict[str, Any],
    address_payload: dict[str, Any],
    args: dict[str, Any],
) -> None:
    """Attach optional geography, phones, and address verification."""

    for field_name in (
        "distance_miles",
        "zip_match_type",
        "anchor_zip5",
        "zip_radius_miles",
    ):
        field_value = serving_row_by_field.get(field_name)
        if field_value is not None:
            provider_item_by_field[field_name] = field_value
    _add_location_phone_fields(
        provider_item_by_field,
        serving_row_by_field,
        address_payload,
    )
    _promote_address_provenance_fields(provider_item_by_field, address_payload)
    provider_item_by_field["address_verification"] = _address_verification_payload(
        provider_item_by_field,
        serving_row_by_field,
        address_payload,
    )
    _apply_address_display_policy(provider_item_by_field, args)


def _finalize_compact_item(
    provider_item_by_field: dict[str, Any],
    args: Mapping[str, Any],
) -> dict[str, Any]:
    """Remove nulls while retaining explicit exact-source fields."""

    compact_item_by_field = {
        field_name: field_value for field_name, field_value in provider_item_by_field.items() if field_value is not None
    }
    if normalize_ptg2_mode(args.get("mode")) == "exact_source":
        for field_name in (
            "billing_code_type_version",
            "procedure_name",
            "procedure_description",
        ):
            compact_item_by_field[field_name] = provider_item_by_field[field_name]
    return compact_item_by_field


def _compact_item_from_row(
    serving_row_by_field: dict[str, Any],
    args: dict[str, Any],
) -> dict[str, Any]:
    """Shape one compact database row into the public provider payload."""

    price_response_by_field = _row_price_response_fields(serving_row_by_field)
    provider_set_hashes = _coerce_json_payload(
        serving_row_by_field.get("provider_set_hashes"),
        [],
    )
    provider_set_hash = serving_row_by_field.get("provider_set_hash") or (
        provider_set_hashes[0] if provider_set_hashes else None
    )
    specialties = _coerce_json_payload(
        serving_row_by_field.get("specialties"),
        [],
    )
    specializations = _coerce_json_payload(
        serving_row_by_field.get("specializations"),
        [],
    )
    classifications = _coerce_json_payload(
        serving_row_by_field.get("classifications"),
        [],
    )
    address_payload = _coerce_json_payload(
        serving_row_by_field.get("address_payload"),
        {},
    )
    if isinstance(address_payload, dict):
        _sanitize_address_contact_payload(address_payload)
    provider_item_by_field = {
        **_compact_provider_identity_fields(
            serving_row_by_field,
            args,
            address_payload,
            provider_set_hash,
            specialties,
            classifications,
            specializations,
        ),
        **_compact_procedure_rate_fields(
            serving_row_by_field,
            provider_set_hash,
            provider_set_hashes,
        ),
        **_compact_source_fields(serving_row_by_field, args),
        **price_response_by_field,
    }
    _apply_compact_location_fields(
        provider_item_by_field,
        serving_row_by_field,
        address_payload,
        args,
    )
    return _finalize_compact_item(provider_item_by_field, args)


def _plan_release_no_match_response(
    selection: PlanReleaseServingSelection,
    args: Mapping[str, Any],
    pagination,
    *,
    npi: int | None = None,
    contributing_bindings: tuple[PlanReleaseSnapshotBinding, ...] | None = None,
) -> dict[str, Any]:
    """Represent a valid exact release with zero matching priced rows."""

    response_by_field = {
        "result_state": ("no_match_in_radius" if _has_location_filter(dict(args)) else "no_matching_rates"),
        "pricing_scope": "plan_scoped_ptg",
        "resolved": True,
        "items": [],
        "pagination": _empty_plan_release_pagination(pagination),
        "query": _plan_release_no_match_query(selection, args, npi=npi, contributing_bindings=contributing_bindings),
    }
    return (
        annotate_plan_release_response(response_by_field, selection, contributing_bindings=contributing_bindings)
        or response_by_field
    )


def _plan_release_response_or_no_match(
    response_by_field: dict[str, Any] | None,
    selection: PlanReleaseServingSelection,
    args: Mapping[str, Any],
    pagination,
    *,
    npi: int | None = None,
    contributing_bindings: tuple[PlanReleaseSnapshotBinding, ...] | None = None,
) -> dict[str, Any]:
    """Keep matched data; normalize every valid empty release to no-match."""

    procedure_items = response_by_field.get("items") if isinstance(response_by_field, dict) else None
    pagination_by_field = response_by_field.get("pagination") if isinstance(response_by_field, dict) else None
    try:
        total = int(
            pagination_by_field.get("total")
            if isinstance(pagination_by_field, dict) and pagination_by_field.get("total") is not None
            else 0
        )
    except TypeError, ValueError:
        total = 0
    if response_by_field is None or (isinstance(procedure_items, list) and not procedure_items and total <= 0):
        return _plan_release_no_match_response(
            selection,
            args,
            pagination,
            npi=npi,
            contributing_bindings=contributing_bindings,
        )
    return (
        annotate_plan_release_response(response_by_field, selection, contributing_bindings=contributing_bindings)
        or response_by_field
    )


def _ptg2_manifest_plan_code_values(args: dict[str, Any]) -> tuple[str, str | None, str] | None:
    requested_plan = str(args.get("plan_id") or args.get("plan_external_id") or "").strip()
    requested_system = serving_override("_normalize_code_system", _normalize_code_system)(
        args.get("code_system") or args.get("reported_code_system")
    )
    requested_code = (
        serving_override("canonical_catalog_code", canonical_catalog_code)(
            requested_system, args.get("code") or args.get("reported_code")
        )
        if requested_system
        else str(args.get("code") or args.get("reported_code") or "").strip()
    )
    if not requested_plan or not requested_code:
        return None
    return requested_plan, requested_system or None, requested_code
