# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Scoring, ranking, corroboration, and response assembly for /npi/match-candidates."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

import sanic.exceptions
from sanic import response

from api.match_candidate_deadline import match_candidate_deadline
from api.match_candidate_names import name_rule_priority
from api.match_candidate_parameters import _entity_kind_from_code
from api.npi import npi_endpoint
from api.npi_address_score_helpers import PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY, _merge_unique_list_values
from api.provider_directory_dataset_sql import geo_evidence_by_candidate, prune_editions_for_overlay_npis
from api.provider_directory_overlay_members import execute_geo_evidence_with_fallback
from api.provider_profile import _without_uncounted_postal_addresses


def _json_array_value(value: Any) -> list[Any]:
    if value in (None, ""):
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, tuple):
        return list(value)
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def _match_candidate_name(provider_row: Mapping[str, Any]) -> str:
    organization_name = provider_row.get("provider_organization_name") or provider_row.get(
        "provider_other_organization_name"
    )
    if organization_name:
        return str(organization_name)
    parts = [
        provider_row.get("provider_first_name"),
        provider_row.get("provider_last_name"),
        provider_row.get("provider_credential_text"),
    ]
    display = " ".join(str(part).strip() for part in parts if str(part or "").strip())
    return display or str(provider_row.get("entity_name") or provider_row.get("npi") or "Unknown")


def _primary_taxonomy(taxonomy_list: Sequence[Any]) -> dict[str, Any]:
    first_taxonomy_map: dict[str, Any] = {}
    for raw_entry in taxonomy_list:
        if not isinstance(raw_entry, Mapping):
            continue
        taxonomy_map = dict(raw_entry)
        if not first_taxonomy_map:
            first_taxonomy_map = taxonomy_map
        if taxonomy_map.get("primary") is True:
            return taxonomy_map
    return first_taxonomy_map


def _facility_payload(
    provider_row: Mapping[str, Any],
    taxonomy_list: Sequence[Any],
    enrichment: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    del provider_row
    primary = _primary_taxonomy(taxonomy_list)
    taxonomy_code = str(primary.get("taxonomy_code") or "")
    facility_type = primary.get("display_name") or primary.get("classification")
    evidence_labels: list[str] = []
    confidence = "medium" if taxonomy_code else "low"
    if taxonomy_code:
        evidence_labels.append(f"primary_taxonomy_{taxonomy_code}")
    if taxonomy_code.startswith("282N"):
        facility_type = facility_type or "General Acute Care Hospital"
        confidence = "high"
    if enrichment:
        flag_map = {
            "has_hospital_enrollment": "hospital_enrollment",
            "has_fqhc_enrollment": "fqhc_enrollment",
            "has_rhc_enrollment": "rhc_enrollment",
            "has_snf_enrollment": "snf_enrollment",
            "has_hha_enrollment": "hha_enrollment",
            "has_hospice_enrollment": "hospice_enrollment",
        }
        for key, label in flag_map.items():
            if enrichment.get(key):
                evidence_labels.append(label)
                confidence = "high"
        provider_type = enrichment.get("primary_provider_type_text") or enrichment.get("primary_provider_type_code")
        if provider_type:
            evidence_labels.append(f"ffs_provider_type:{provider_type}")
    if not facility_type and not evidence_labels:
        return None
    return {
        "type": facility_type,
        "taxonomy": taxonomy_code or None,
        "classification_confidence": confidence,
        "evidence": evidence_labels,
    }


def _has_match_candidate_taxonomy_context(params: Mapping[str, Any]) -> bool:
    return bool(
        params.get("taxonomy_exact")
        or params.get("taxonomy_prefixes")
        or params.get("provider_type")
        or params.get("specialty_filter")
    )


def _should_boost_general_acute_care_candidate(
    provider_row: Mapping[str, Any],
    params: Mapping[str, Any],
    taxonomy_list: Sequence[Any],
    enrichment: Mapping[str, Any] | None,
) -> bool:
    if _has_match_candidate_taxonomy_context(params):
        return False
    if _entity_kind_from_code(provider_row.get("entity_type_code")) != "organization":
        return False
    requested_kind = str(params.get("entity_kind") or "").strip().lower()
    if requested_kind and requested_kind != "organization":
        return False
    primary = _primary_taxonomy(taxonomy_list)
    taxonomy_code = str(primary.get("taxonomy_code") or "").upper()
    return taxonomy_code.startswith("282N") and bool(enrichment and enrichment.get("has_hospital_enrollment"))


def _match_signal_payload(
    provider_row: Mapping[str, Any],
    params: Mapping[str, Any],
    taxonomy_matched: bool,
    is_provider_type_matched: bool,
    fhir_matched: bool,
    ffs_matched: bool,
) -> tuple[dict[str, Any], float]:
    ep = npi_endpoint()
    signal_map: dict[str, dict[str, Any]] = {
        "address_site_key": {"matched": bool(provider_row.get("address_site_key_matched"))},
        "address_key": {"matched": bool(provider_row.get("address_key_matched"))},
        "phone": {"matched": bool(provider_row.get("phone_matched"))},
        "taxonomy": {"matched": taxonomy_matched},
        "fhir": {"matched": fhir_matched},
        "ffs": {"matched": ffs_matched},
    }
    score = 0.0
    if provider_row.get("address_site_key_matched"):
        score += 0.55
        signal_map["address_site_key"]["contribution"] = 0.55
    if provider_row.get("address_key_matched"):
        score += 0.50
        signal_map["address_key"]["contribution"] = 0.50
    if provider_row.get("phone_matched"):
        score += 0.25
        signal_map["phone"]["contribution"] = 0.25
    distance = provider_row.get("geo_distance_miles")
    if distance is not None:
        distance_float = float(distance)
        radius = float(params.get("radius_miles") or ep._MATCH_CANDIDATES_DEFAULT_RADIUS_MILES)
        contribution = round(max(0.0, 0.55 * (1.0 - min(distance_float / max(radius, 0.01), 1.0))), 4)
        score += contribution
        signal_map["geo_distance"] = {"miles": round(distance_float, 4), "contribution": contribution}
    else:
        signal_map["geo_distance"] = {"matched": False}
    if taxonomy_matched:
        taxonomy_contribution = 0.10
        if is_provider_type_matched:
            taxonomy_contribution += 0.04
            signal_map["taxonomy"]["provider_type_matched"] = True
        score += taxonomy_contribution
        signal_map["taxonomy"]["contribution"] = round(taxonomy_contribution, 4)
    if fhir_matched:
        score += 0.05
        signal_map["fhir"]["contribution"] = 0.05
    if ffs_matched:
        score += 0.05
        signal_map["ffs"]["contribution"] = 0.05
    return signal_map, round(min(score, 1.0), 4)


def _boost_general_acute_care_score(signals: dict[str, Any], match_score: float) -> float:
    signals["facility"] = {"matched": True, "canonical_hospital": True, "contribution": 0.06}
    return round(min(match_score + 0.06, 1.0), 4)


def _confidence_band(score: float) -> str:
    if score >= 0.75:
        return "high"
    if score >= 0.45:
        return "medium"
    return "low"


def _match_candidate_source_count(item: Mapping[str, Any]) -> int:
    """Return the corroborating address source count for ranking ties."""
    candidate_sources = item.get("sources")
    if not isinstance(candidate_sources, Mapping):
        return 0
    fhir_sources = candidate_sources.get("fhir")
    if not isinstance(fhir_sources, Mapping):
        return 0
    return int(fhir_sources.get("source_count") or 0)


def _is_match_candidate_provider_type_matched(candidate: Mapping[str, Any]) -> bool:
    match_signals = candidate.get("match_signals")
    if not isinstance(match_signals, Mapping):
        return False
    taxonomy_signal = match_signals.get("taxonomy")
    if not isinstance(taxonomy_signal, Mapping):
        return False
    return bool(taxonomy_signal.get("provider_type_matched"))


def _match_candidate_sort_key(
    candidate: Mapping[str, Any],
    *,
    phone_provider_directory_matched: bool = False,
) -> tuple[int, float, int, int, int]:
    """Keep exact directory phone witnesses ahead of score tie-breakers."""
    return (
        -int(phone_provider_directory_matched),
        -float(candidate.get("match_score") or 0),
        -int(_is_match_candidate_provider_type_matched(candidate)),
        -_match_candidate_source_count(candidate),
        int(candidate.get("npi") or 0),
    )


def _rank_match_candidate_outputs(
    candidate_rows: Sequence[Mapping[str, Any]],
    candidate_params: Mapping[str, Any],
    enrichment_map: Mapping[int, Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Rank directory phone witnesses before applying the public result limit."""
    ranked_candidates = [
        (
            _match_candidate_output(
                candidate_row,
                candidate_params,
                enrichment_map.get(int(candidate_row["npi"])),
            ),
            bool(candidate_row.get("phone_provider_directory_matched")),
        )
        for candidate_row in candidate_rows
        if candidate_row.get("npi") is not None
    ]
    ranked_candidates.sort(
        key=lambda ranked: _match_candidate_sort_key(
            ranked[0],
            phone_provider_directory_matched=ranked[1],
        )
    )
    if candidate_params.get("clinician_name") is not None:
        ranked_candidates.sort(key=lambda ranked: name_rule_priority(ranked[0]["clinician_name_match"]))
    return [
        candidate
        for candidate, _phone_provider_directory_matched in ranked_candidates[: int(candidate_params["limit"])]
    ]


def _is_provider_type_filter_matched(provider_row: Mapping[str, Any], params: Mapping[str, Any]) -> bool:
    if not (params.get("taxonomy_exact") or params.get("taxonomy_prefixes") or params.get("provider_type")):
        return False
    taxonomy_list = _json_array_value(provider_row.get("taxonomy_list"))
    exact_codes = set(params.get("taxonomy_exact") or [])
    specialty_filter = params.get("specialty_filter")
    if specialty_filter is not None:
        exact_codes.update(str(code).upper() for code in specialty_filter.taxonomy_codes)
    prefixes = tuple(params.get("taxonomy_prefixes") or ())
    for taxonomy_entry in taxonomy_list:
        if not isinstance(taxonomy_entry, Mapping):
            continue
        code = str(taxonomy_entry.get("taxonomy_code") or "").upper()
        if code in exact_codes or any(code.startswith(prefix) for prefix in prefixes):
            return True
        if specialty_filter is not None and specialty_filter.classification:
            if taxonomy_entry.get("classification") == specialty_filter.classification:
                return True
    return False


def _is_provider_type_taxonomy_matched(provider_row: Mapping[str, Any], params: Mapping[str, Any]) -> bool:
    specialty_filter = params.get("specialty_filter")
    if specialty_filter is None:
        return False
    taxonomy_list = _json_array_value(provider_row.get("taxonomy_list"))
    specialty_codes = {str(code).upper() for code in specialty_filter.taxonomy_codes}
    for taxonomy_entry in taxonomy_list:
        if not isinstance(taxonomy_entry, Mapping):
            continue
        code = str(taxonomy_entry.get("taxonomy_code") or "").upper()
        if code in specialty_codes:
            return True
        if specialty_filter.classification and taxonomy_entry.get("classification") == specialty_filter.classification:
            return True
    return False


def _match_candidate_source_flags(
    provider_row: Mapping[str, Any],
    public_provider_map: Mapping[str, Any],
    enrichment: Mapping[str, Any] | None,
) -> tuple[list[Any], list[Any], bool, Any, bool]:
    fhir_sources = _json_array_value(public_provider_map.get(PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY))
    address_sources = _json_array_value(provider_row.get("address_sources"))
    fhir_matched = bool(fhir_sources) or "provider_directory_fhir" in address_sources
    fhir_source_count = provider_row.get("provider_directory_source_count")
    if fhir_source_count is None:
        fhir_source_count = provider_row.get("source_count") or len(fhir_sources)
    ffs_matched = bool(
        enrichment
        and (
            enrichment.get("has_any_enrollment")
            or enrichment.get("has_ffs_enrollment")
            or enrichment.get("has_medicare_claims")
        )
    )
    return (
        fhir_sources,
        address_sources,
        fhir_matched,
        fhir_source_count,
        ffs_matched,
    )


def _match_candidate_address_map(provider_row: Mapping[str, Any]) -> dict[str, Any]:
    address_map = {
        "type": provider_row.get("address_type"),
        "first_line": provider_row.get("first_line"),
        "second_line": provider_row.get("second_line"),
        "city_name": provider_row.get("city_name"),
        "state_name": provider_row.get("state_name"),
        "postal_code": provider_row.get("postal_code"),
        "country_code": provider_row.get("country_code"),
        "telephone_number": provider_row.get("telephone_number"),
        "phone_number": provider_row.get("phone_number"),
        "lat": provider_row.get("lat"),
        "long": provider_row.get("long"),
        "address_key": provider_row.get("address_key"),
        "address_site_key": provider_row.get("address_site_key"),
    }
    return {key: field_value for key, field_value in address_map.items() if field_value not in (None, "", [])}


def _match_candidate_source_map(
    enrichment: Mapping[str, Any] | None,
    *,
    fhir_matched: bool,
    fhir_source_count: Any,
    ffs_matched: bool,
) -> dict[str, Any]:
    return {
        "nppes": {"matched": True},
        "fhir": {
            "matched": fhir_matched,
            "source_count": fhir_source_count,
        },
        "ffs": {
            "matched": ffs_matched,
            "has_ffs_enrollment": bool(enrichment and enrichment.get("has_ffs_enrollment")),
            "has_medicare_claims": bool(enrichment and enrichment.get("has_medicare_claims")),
        },
    }


def _match_candidate_evidence_map(
    provider_row: Mapping[str, Any],
    enrichment: Mapping[str, Any] | None,
    address_sources: Sequence[Any],
) -> dict[str, Any]:
    evidence_map = {
        "provider_enrichment_summary": dict(enrichment or {}),
        "source_record_ids": _json_array_value(provider_row.get("source_record_ids")),
        "address_sources": list(address_sources),
    }
    phone_source_record_ids = _json_array_value(provider_row.get("phone_source_record_ids"))
    if phone_source_record_ids:
        evidence_map["phone_source_record_ids"] = phone_source_record_ids
    return evidence_map


def _match_candidate_response_map(
    provider_row: Mapping[str, Any],
    taxonomy_list: Sequence[Any],
    enrichment: Mapping[str, Any] | None,
    match_score: float,
    match_signals: Mapping[str, Any],
    address_map: Mapping[str, Any],
    source_map: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "npi": provider_row.get("npi"),
        "display_name": _match_candidate_name(provider_row),
        "organization_name": provider_row.get("provider_organization_name"),
        "entity_type_code": provider_row.get("entity_type_code"),
        "entity_kind": _entity_kind_from_code(provider_row.get("entity_type_code")),
        "address_key": provider_row.get("address_key"),
        "address_site_key": provider_row.get("address_site_key"),
        "match_score": match_score,
        "confidence_band": _confidence_band(match_score),
        "match_signals": dict(match_signals),
        "facility": _facility_payload(provider_row, taxonomy_list, enrichment),
        "address": dict(address_map),
        "sources": dict(source_map),
    }


def _include_match_candidate_source_details(
    candidate_map: dict[str, Any],
    public_provider_map: Mapping[str, Any],
    fhir_sources: Sequence[Any],
) -> None:
    """Attach opt-in FHIR and MRF source details to one candidate."""
    ep = npi_endpoint()
    if fhir_sources:
        candidate_map[PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY] = fhir_sources
    mrf_sources = _json_array_value(public_provider_map.get(ep.MRF_SOURCE_DETAIL_KEY))
    if not mrf_sources:
        return
    mrf_source_count = int(public_provider_map.get(ep.MRF_SOURCE_COUNT_KEY) or len(mrf_sources))
    candidate_map[ep.MRF_SOURCE_DETAIL_KEY] = mrf_sources
    candidate_map[ep.MRF_SOURCE_COUNT_KEY] = mrf_source_count
    candidate_map["sources"]["mrf"] = {
        "matched": True,
        "source_count": mrf_source_count,
    }


def _match_candidate_output(
    provider_row: Mapping[str, Any],
    params: Mapping[str, Any],
    enrichment: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Build one redacted, scored provider candidate response object."""
    ep = npi_endpoint()
    if params.get("min_address_sources"):
        enrichment = _without_uncounted_postal_addresses(enrichment)
    public_provider_map = dict(provider_row)
    ep._redact_internal_address_fields(public_provider_map)
    taxonomy_list = _json_array_value(provider_row.get("taxonomy_list"))
    fhir_sources, address_sources, fhir_matched, fhir_source_count, ffs_matched = _match_candidate_source_flags(
        provider_row, public_provider_map, enrichment
    )
    match_signals, match_score = _match_signal_payload(
        provider_row,
        params,
        _is_provider_type_filter_matched(provider_row, params),
        _is_provider_type_taxonomy_matched(provider_row, params),
        fhir_matched,
        ffs_matched,
    )
    if _should_boost_general_acute_care_candidate(provider_row, params, taxonomy_list, enrichment):
        match_score = _boost_general_acute_care_score(match_signals, match_score)
    source_map = _match_candidate_source_map(
        enrichment, fhir_matched=fhir_matched, fhir_source_count=fhir_source_count, ffs_matched=ffs_matched
    )
    candidate_map = _match_candidate_response_map(
        provider_row,
        taxonomy_list,
        enrichment,
        match_score,
        match_signals,
        _match_candidate_address_map(provider_row),
        source_map,
    )
    if provider_row.get("clinician_name_match"):
        candidate_map["clinician_name_match"] = provider_row["clinician_name_match"]
    if taxonomy_list:
        candidate_map["taxonomy"] = taxonomy_list
    if params.get("include_sources"):
        _include_match_candidate_source_details(candidate_map, public_provider_map, fhir_sources)
    if params.get("include_evidence"):
        candidate_map["evidence"] = _match_candidate_evidence_map(provider_row, enrichment, address_sources)
    return {key: field_value for key, field_value in candidate_map.items() if field_value is not None}


async def _attach_match_candidate_source_details(
    candidate_rows: list[dict[str, Any]],
    params: dict[str, Any],
    *,
    session: Any = None,
) -> None:
    """Attach compact address-local provenance without role expansion."""
    ep = npi_endpoint()
    await ep._attach_geo_candidate_record_ids(
        candidate_rows,
        params,
        database_session=session,
    )
    if not (params.get("include_sources") or params.get("include_evidence")):
        return
    if params.get("include_evidence") and (params.get("lat") is None or params.get("long") is None):
        await ep._expand_overlay_member_record_ids(candidate_rows, session=session)
    await ep._attach_selected_address_source_details(
        candidate_rows,
        include_sources=bool(params.get("include_sources")),
        include_role_evidence=False,
        session=session,
    )


def _geo_candidate_address_pairs(
    candidate_rows: Sequence[Mapping[str, Any]],
) -> list[tuple[int, str]]:
    max_internal_rows = npi_endpoint()._MATCH_CANDIDATES_MAX_INTERNAL_ROWS
    candidate_pairs: list[tuple[int, str]] = []
    for candidate_row in candidate_rows:
        npi_value = candidate_row.get("npi")
        address_key = str(candidate_row.get("address_key") or "").strip()
        if npi_value is None or not address_key:
            continue
        candidate_pair = (int(npi_value), address_key)
        if candidate_pair not in candidate_pairs:
            candidate_pairs.append(candidate_pair)
        if len(candidate_pairs) >= max_internal_rows:
            break
    return candidate_pairs


def _replace_stale_geo_provider_directory_evidence(
    candidate_row_list: Sequence[dict[str, Any]],
) -> None:
    """Remove serving-row FHIR evidence before exact current corroboration."""
    for candidate_row in candidate_row_list:
        candidate_row.pop(PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY, None)
        candidate_row["source_record_ids"] = [
            record_id
            for record_id in _merge_unique_list_values(None, candidate_row.get("source_record_ids"))
            if not str(record_id).startswith("provider_directory_fhir:")
        ]
        candidate_row["address_sources"] = [
            address_source
            for address_source in _merge_unique_list_values(None, candidate_row.get("address_sources"))
            if str(address_source).strip().lower() != "provider_directory_fhir"
        ]
        _sync_match_candidate_source_counts(candidate_row)
        candidate_row["provider_directory_source_count"] = 0


def _sync_match_candidate_source_counts(candidate_row: dict[str, Any]) -> None:
    """Keep candidate corroboration counts aligned with filtered sources."""
    source_count = len(_json_array_value(candidate_row.get("address_sources")))
    candidate_row["source_count"] = source_count
    candidate_row["independent_source_count"] = source_count
    candidate_row["multi_source_confirmed"] = source_count > 1


async def _attach_geo_candidate_record_ids(
    candidate_row_list: list[dict[str, Any]],
    candidate_params: Mapping[str, Any],
    *,
    database_session: Any = None,
) -> None:
    """Corroborate bounded geo rows with exact current overlay evidence."""
    ep = npi_endpoint()
    if candidate_params.get("lat") is None or candidate_params.get("long") is None:
        return
    ep._replace_stale_geo_provider_directory_evidence(candidate_row_list)
    candidate_pairs = ep._geo_candidate_address_pairs(candidate_row_list)
    if not candidate_pairs:
        return
    schema = ep._runtime_db_schema()
    candidate_npis = [npi for npi, _address_key in candidate_pairs]
    candidate_keys = [address_key for _npi, address_key in candidate_pairs]
    editions = await ep._named_directory_editions(database_session, schema) if database_session is not None else ()
    editions = await prune_editions_for_overlay_npis(
        ep._execute_stmt,
        ep._schema_cache_key(ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
        editions,
        candidate_npis,
        session=database_session,
        address_keys=candidate_keys,
    )
    if editions is None:
        return
    overlay_cache_key = ep._schema_cache_key(ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
    evidence_result = await execute_geo_evidence_with_fallback(
        execute_stmt=ep._execute_stmt,
        build_geo_sql=ep._current_provider_directory_geo_evidence_sql,
        schema=schema,
        overlay_cache_key=overlay_cache_key,
        editions=editions,
        params_by_name={"candidate_npis": candidate_npis, "candidate_address_keys": candidate_keys},
        session=database_session,
    )
    evidence_by_candidate = geo_evidence_by_candidate(evidence_result)
    for candidate_row in candidate_row_list:
        evidence = evidence_by_candidate.get((int(candidate_row["npi"]), str(candidate_row.get("address_key") or "")))
        if evidence:
            record_ids, provider_directory_source_count = evidence
            candidate_row["source_record_ids"] = _merge_unique_list_values(
                candidate_row.get("source_record_ids"),
                record_ids,
            )
            candidate_row["address_sources"] = _merge_unique_list_values(
                candidate_row.get("address_sources"),
                "provider_directory_fhir",
            )
            _sync_match_candidate_source_counts(candidate_row)
            candidate_row["provider_directory_source_count"] = provider_directory_source_count


async def _run_match_candidate_stage_bounded(
    operation: Callable[[], Awaitable[Any]],
    *,
    started_at: float,
    stage_name: str,
    database_session: Any = None,
) -> Any:
    """Run one endpoint stage within the shared remaining query budget."""
    ep = npi_endpoint()
    timeout_seconds = ep._MATCH_CANDIDATES_TIMEOUT_SECONDS
    try:
        async with match_candidate_deadline(started_at + timeout_seconds, database_session):
            return await operation()
    except asyncio.CancelledError:
        raise
    except TimeoutError as exc:
        await ep._rollback_match_candidate_session(database_session)
        raise sanic.exceptions.ServiceUnavailable(
            f"match candidate {stage_name} exceeded the {timeout_seconds:g} second endpoint budget"
        ) from exc
    except Exception as exc:
        await ep._rollback_match_candidate_session(database_session)
        ep.logger.warning(
            "match candidate %s failed: %s",
            stage_name,
            type(exc).__name__,
        )
        raise sanic.exceptions.ServiceUnavailable(f"match candidate {stage_name} is temporarily unavailable") from exc


async def _attach_candidate_sources_bounded(
    candidate_row_list: list[dict[str, Any]],
    candidate_params: dict[str, Any],
    *,
    started_at: float,
    database_session: Any = None,
) -> None:
    """Attach source details within the endpoint's remaining query budget."""
    ep = npi_endpoint()
    await _run_match_candidate_stage_bounded(
        lambda: ep._attach_match_candidate_source_details(
            candidate_row_list,
            candidate_params,
            session=database_session,
        ),
        started_at=started_at,
        stage_name="source lookup",
        database_session=database_session,
    )


async def _fetch_enriched_match_candidate_rows_bounded(
    candidate_params: dict[str, Any],
    *,
    started_at: float,
    database_session: Any = None,
) -> tuple[list[dict[str, Any]], Mapping[int, Mapping[str, Any]]]:
    """Run candidate lookup, corroboration, and enrichment on one deadline."""
    ep = npi_endpoint()
    candidate_rows = await _run_match_candidate_stage_bounded(
        lambda: ep._fetch_match_candidate_rows(
            candidate_params,
            session=database_session,
        ),
        started_at=started_at,
        stage_name="lookup",
        database_session=database_session,
    )
    await _attach_candidate_sources_bounded(
        candidate_rows,
        candidate_params,
        started_at=started_at,
        database_session=database_session,
    )
    enrichment_map = await _run_match_candidate_stage_bounded(
        lambda: ep._fetch_provider_enrichment_summary_map(
            [candidate_row.get("npi") for candidate_row in candidate_rows],
            session=database_session,
        ),
        started_at=started_at,
        stage_name="enrichment lookup",
        database_session=database_session,
    )
    return candidate_rows, enrichment_map


async def run_match_candidates(request: Any, *, session: Any = None) -> Any:
    """Return bounded provider candidates for an address or identity query."""
    ep = npi_endpoint()
    started = ep.time.monotonic()
    params = await ep._normalize_match_candidate_params(request, request_session=session)
    request_session = session if session is not None else ep._request_session(request)
    candidate_rows, enrichment_map = await ep._fetch_enriched_match_candidate_rows_bounded(
        params,
        started_at=started,
        database_session=request_session,
    )
    candidates = ep._rank_match_candidate_outputs(candidate_rows, params, enrichment_map)
    return response.json(
        {
            "candidates": candidates,
            "total": len(candidates),
            "query": {
                "entity_type_code": params.get("entity_type_code"),
                "entity_kind": params.get("entity_kind"),
                "taxonomy_scope": list(params.get("taxonomy_exact") or [])
                + [f"{prefix}*" for prefix in (params.get("taxonomy_prefixes") or [])],
                "provider_type": params.get("provider_type"),
                "include_subspecialties": params.get("include_subspecialties"),
                "limit": params.get("limit"),
            },
            "meta": {
                "elapsed_ms": round((ep.time.monotonic() - started) * 1000.0, 2),
                "timeout_ms": int(ep._MATCH_CANDIDATES_TIMEOUT_SECONDS * 1000),
            },
        },
        default=str,
    )
