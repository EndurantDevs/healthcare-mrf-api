# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Core fact payload builders and practitioner-profile mapped/indicator adapters."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .compat import florida_override, florida_patched
from .constants import (
    _PROFILE_RAW_ONLY_FIELDS,
    _RESTRICTED_PROFILE_INDICATORS,
    _SAFE_PROFILE_INDICATORS,
    FL_MQA_AGENCY,
    FL_MQA_SOURCE_KEY,
)
from .parsing import _first, _human_display, _normalize_source_date, _utcnow, _without_empty
from .source_catalog import FloridaSource
from .source_schemas import (
    _PROFILE_DATE_VALUE_FIELDS,
    _PROFILE_DISPLAY_VALUE_FIELDS,
    _PROFILE_EFFECTIVE_FIELDS,
    _PROFILE_VALUE_FIELDS,
)


@dataclass(frozen=True)
class FactBuildContext:
    """Shared provenance identity carried into every fact built for one source row."""

    run_id: str
    record_id: str
    npi: int | None
    artifact: Mapping[str, Any]


@dataclass(frozen=True)
class FactBuildOptions:
    """Optional semantic overrides for building one provider-profile fact payload."""

    category: str | None = None
    fact_type: str | None = None
    display: str | None = None
    value_json: Mapping[str, Any] | None = None
    effective_start: str | None = None
    effective_end: str | None = None
    fact_key: str | Mapping[str, Any] = "default"
    assertion_type: str | None = None
    verification_status: str | None = None
    sensitive: bool | None = None
    public_default: bool | None = None
    infer_effective_period: bool = True


def _fact_value(source_row: Mapping[str, str], value_json: Mapping[str, Any] | None) -> dict[str, Any]:
    if value_json is not None:
        return dict(value_json)
    return _without_empty(
        {key: field_value for key, field_value in source_row.items() if key not in _PROFILE_RAW_ONLY_FIELDS}
    )


def _logical_fact_key(
    category: str,
    fact_type: str,
    fact_key: str | Mapping[str, Any],
    fact_value: Mapping[str, Any],
) -> str:
    discriminator: Any = fact_key if fact_key != "default" else fact_value
    return hashlib.sha256(
        json.dumps(
            [category, fact_type, discriminator],
            sort_keys=True,
            default=str,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()


def _fact_effective_date(
    source_row: Mapping[str, str],
    explicit_date: str | None,
    fields: tuple[str, ...],
    infer_effective_period: bool,
) -> str | None:
    return explicit_date or (_first(source_row, *fields) if infer_effective_period else None) or None


def _fact_source(
    profile_source: FloridaSource,
    artifact: Mapping[str, Any],
    record_id: str,
) -> dict[str, Any]:
    return {
        "source_key": FL_MQA_SOURCE_KEY,
        "dataset": profile_source.key,
        "agency": FL_MQA_AGENCY,
        "jurisdiction": "FL",
        "artifact_id": artifact["artifact_id"],
        "content_sha256": artifact["content_sha256"],
        "source_url": artifact["source_url"],
        "source_record_id": record_id,
    }


def _invoke_patched_fact_payload(
    patched_fn: Any,
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    context: FactBuildContext,
    opts: FactBuildOptions,
) -> dict[str, Any]:
    return patched_fn(
        profile_source,
        source_row,
        run_id=context.run_id,
        record_id=context.record_id,
        npi=context.npi,
        artifact=context.artifact,
        category=opts.category,
        fact_type=opts.fact_type,
        display=opts.display,
        value_json=opts.value_json,
        effective_start=opts.effective_start,
        effective_end=opts.effective_end,
        fact_key=opts.fact_key,
        assertion_type=opts.assertion_type,
        verification_status=opts.verification_status,
        sensitive=opts.sensitive,
        public_default=opts.public_default,
        infer_effective_period=opts.infer_effective_period,
    )


def build_fact_payload(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    context: FactBuildContext,
    options: FactBuildOptions | None = None,
) -> dict[str, Any]:
    """Build the reviewed public and restricted payloads for one source fact."""
    opts = options or FactBuildOptions()
    patched = florida_patched("_fact_payload")
    if patched is not None:
        return _invoke_patched_fact_payload(patched, profile_source, source_row, context, opts)
    resolved_category = opts.category or profile_source.category
    resolved_fact_type = opts.fact_type or profile_source.fact_type
    resolved_value = florida_override("_fact_value", _fact_value)(source_row, opts.value_json)
    logical_fact_key = florida_override("_logical_fact_key", _logical_fact_key)(
        resolved_category, resolved_fact_type, opts.fact_key, resolved_value
    )
    effective_date_fn = florida_override("_fact_effective_date", _fact_effective_date)
    return {
        "fact_id": hashlib.sha256(f"{context.run_id}:{context.record_id}:{logical_fact_key}".encode()).hexdigest(),
        "run_id": context.run_id,
        "npi": context.npi,
        "source_record_id": context.record_id,
        "logical_fact_key": logical_fact_key,
        "category": resolved_category,
        "fact_type": resolved_fact_type,
        "display": opts.display or florida_override("_human_display", _human_display)(profile_source, source_row),
        "value_json": resolved_value,
        "availability": "available",
        "assertion_type": opts.assertion_type or profile_source.assertion_type,
        "verification_status": opts.verification_status or profile_source.verification_status,
        "effective_start": effective_date_fn(
            source_row,
            opts.effective_start,
            ("effective_date", "action_date", "orig_dte", "issue_date"),
            opts.infer_effective_period,
        ),
        "effective_end": effective_date_fn(
            source_row,
            opts.effective_end,
            ("expiration_date", "expr_dte", "end_date"),
            opts.infer_effective_period,
        ),
        "source_json": florida_override("_fact_source", _fact_source)(
            profile_source, context.artifact, context.record_id
        ),
        "sensitive": profile_source.sensitive if opts.sensitive is None else opts.sensitive,
        "public_default": profile_source.public_default if opts.public_default is None else opts.public_default,
        "published_at": florida_override("_utcnow", _utcnow)() if context.npi is not None else None,
    }


def _indicator_value(source_value: str) -> dict[str, Any]:
    value = source_value.strip()
    token = value.upper()
    if token in {"Y", "YES", "TRUE", "1", "X"}:
        return {"reported": True, "source_code": value}
    if token in {"N", "NO", "FALSE", "0"}:
        return {"reported": False, "source_code": value}
    return {"status": "source_reported", "source_value": value}


def _mapped_profile_display(
    profile_source: FloridaSource,
    field_value_by_key: Mapping[str, Any],
) -> str:
    """Return the stable display label for one mapped profile fact."""
    display_values = [
        str(field_value_by_key[field])
        for field in _PROFILE_DISPLAY_VALUE_FIELDS.get(profile_source.key, ())
        if field_value_by_key.get(field)
    ]
    unique_display_values = tuple(dict.fromkeys(display_values))
    if not unique_display_values:
        return profile_source.title
    return f"{profile_source.title}: {' — '.join(unique_display_values)}"


def _mapped_profile_data_fact(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> dict[str, Any]:
    """Build one reviewed fact from a mapped practitioner-profile source."""
    field_map = _PROFILE_VALUE_FIELDS.get(profile_source.key)
    if field_map is None:
        raise RuntimeError(f"provider_profile_source_adapter_missing:{profile_source.key}")
    date_fields = _PROFILE_DATE_VALUE_FIELDS.get(profile_source.key, frozenset())
    field_value_by_key: dict[str, Any] = {}
    for output_field, source_field in field_map:
        source_value = source_row.get(source_field, "")
        if not source_value:
            continue
        if output_field in date_fields:
            normalized_date, precision = _normalize_source_date(source_value)
            field_value_by_key[output_field] = normalized_date
            field_value_by_key[f"{output_field}_precision"] = precision
        else:
            field_value_by_key[output_field] = source_value
    field_value_by_key = _without_empty(field_value_by_key)
    start_field, end_field = _PROFILE_EFFECTIVE_FIELDS.get(profile_source.key, (None, None))
    return build_fact_payload(
        profile_source,
        source_row,
        FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
        FactBuildOptions(
            display=florida_override("_mapped_profile_display", _mapped_profile_display)(
                profile_source, field_value_by_key
            ),
            value_json=field_value_by_key,
            effective_start=(str(field_value_by_key.get(start_field) or "") if start_field else None) or None,
            effective_end=(str(field_value_by_key.get(end_field) or "") if end_field else None) or None,
            fact_key=field_value_by_key,
        ),
    )


def _restricted_indicator_facts(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> list[dict[str, Any]]:
    restricted_facts: list[dict[str, Any]] = []
    context = FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact)
    for output_field, source_field, category, fact_type in _RESTRICTED_PROFILE_INDICATORS:
        if not source_row.get(source_field):
            continue
        indicator = _indicator_value(source_row[source_field])
        restricted_facts.append(
            build_fact_payload(
                profile_source,
                source_row,
                context,
                FactBuildOptions(
                    category=category,
                    fact_type=fact_type,
                    display=f"Restricted {output_field.replace('_', ' ')}",
                    value_json={output_field: indicator},
                    fact_key={output_field: indicator},
                    sensitive=True,
                    public_default=False,
                ),
            )
        )
    return restricted_facts


def _profile_indicator_facts(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Build reviewed practitioner-profile indicator facts."""
    sections_by_key = {
        output_field: _indicator_value(source_row[source_field])
        for output_field, source_field, _label in _SAFE_PROFILE_INDICATORS
        if source_row.get(source_field)
    }
    facts: list[dict[str, Any]] = []
    if sections_by_key:
        available_labels = [
            label
            for output_field, _source_field, label in _SAFE_PROFILE_INDICATORS
            if sections_by_key.get(output_field, {}).get("reported") is True
        ]
        display = (
            "Profile information reported for: " + ", ".join(available_labels)
            if available_labels
            else "Profile information coverage reported"
        )
        facts.append(
            build_fact_payload(
                profile_source,
                source_row,
                FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
                FactBuildOptions(
                    fact_type="profile_section_availability",
                    display=display,
                    value_json={"sections": sections_by_key},
                    fact_key={"sections": sections_by_key},
                ),
            )
        )
    return facts + florida_override("_restricted_indicator_facts", _restricted_indicator_facts)(
        profile_source, source_row, run_id, record_id, npi, artifact
    )


def _financial_public_value(source_row: Mapping[str, str]) -> dict[str, Any]:
    return _without_empty(
        {
            "financial_responsibility": source_row.get("financial_resp", ""),
            "financial_exemption": (
                _indicator_value(source_row["financial_exempt"]) if source_row.get("financial_exempt") else {}
            ),
            "insurance": _without_empty(
                {
                    "currently_insured": (_indicator_value(source_row["insured"]) if source_row.get("insured") else {}),
                    "insured_for_ten_years": (
                        _indicator_value(source_row["insured_10_yr"]) if source_row.get("insured_10_yr") else {}
                    ),
                }
            ),
        }
    )


def _financial_display_values(source_row: Mapping[str, str]) -> list[str]:
    return [
        field_value
        for field_value in (
            source_row.get("financial_resp", ""),
            "exemption reported"
            if source_row.get("financial_exempt", "").upper() in {"Y", "YES", "TRUE", "1", "X"}
            else "",
            "insurance reported" if source_row.get("insured", "").upper() in {"Y", "YES", "TRUE", "1", "X"} else "",
        )
        if field_value
    ]


def _liability_fact(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> dict[str, Any]:
    liability_indicator = _indicator_value(source_row["liability_claim"])
    liability_by_field = {"liability_claim_indicator": liability_indicator}
    return build_fact_payload(
        profile_source,
        source_row,
        FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
        FactBuildOptions(
            category="liability_claims",
            fact_type="liability_claim_indicator",
            display="Restricted liability claim indicator",
            value_json=liability_by_field,
            fact_key=liability_by_field,
            sensitive=True,
            public_default=False,
        ),
    )


def _financial_responsibility_facts(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Build reviewed financial-responsibility facts from one source row."""
    public_value = florida_override("_financial_public_value", _financial_public_value)(source_row)
    facts: list[dict[str, Any]] = []
    if public_value:
        display_values = florida_override("_financial_display_values", _financial_display_values)(source_row)
        facts.append(
            build_fact_payload(
                profile_source,
                source_row,
                FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
                FactBuildOptions(
                    display=(
                        f"{profile_source.title}: {' — '.join(display_values)}"
                        if display_values
                        else profile_source.title
                    ),
                    value_json=public_value,
                    fact_key=public_value,
                ),
            )
        )
    if source_row.get("liability_claim"):
        facts.append(
            florida_override("_liability_fact", _liability_fact)(
                profile_source, source_row, run_id, record_id, npi, artifact
            )
        )
    return facts


def _profile_data_facts(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> list[dict[str, Any]]:
    if profile_source.key == "profile_indicators":
        return florida_override("_profile_indicator_facts", _profile_indicator_facts)(
            profile_source,
            source_row,
            run_id=run_id,
            record_id=record_id,
            npi=npi,
            artifact=artifact,
        )
    if profile_source.key == "financial_responsibility":
        return florida_override("_financial_responsibility_facts", _financial_responsibility_facts)(
            profile_source,
            source_row,
            run_id=run_id,
            record_id=record_id,
            npi=npi,
            artifact=artifact,
        )
    return [
        florida_override("_mapped_profile_data_fact", _mapped_profile_data_fact)(
            profile_source,
            source_row,
            run_id=run_id,
            record_id=record_id,
            npi=npi,
            artifact=artifact,
        )
    ]
