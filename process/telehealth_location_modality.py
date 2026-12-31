# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic telehealth-only location modality classification (Python and PostgreSQL SQL)."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from typing import Any

PHYSICAL_LOCATION_TYPE_CODES: frozenset[str] = frozenset({"bu", "si", "wi", "wa", "ro", "bd", "cl", "ho", "ca", "jdn"})
PHYSICAL_DELIVERY_METHOD_TOKENS: frozenset[str] = frozenset({"physical", "in-person", "in person", "onsite", "on-site"})

_CONTRADICTORY_TEXT_PATTERN = (
    r"not\s+(?:a\s+)?(?:telehealth|telemedicine|virtual(?:\s+visits?)?)(?:\s+services?)?[\s-]+only"
    r"|not\s+(?:only|just)\s+(?:(?:offers?|offering|provides?|providing)\s+)?(?:a\s+)?"
    r"(?:telehealth|telemedicine|virtual|video|remote|online)"
    r"|in[\s-]+person"
    r"|walk[\s-]+in"
    r"|on[\s-]*site"
)
_CONTRADICTORY_TEXT_RE = re.compile(rf"\b(?:{_CONTRADICTORY_TEXT_PATTERN})\b", re.IGNORECASE)
_CONTRADICTORY_TEXT_SQL_REGEX = rf"\m({_CONTRADICTORY_TEXT_PATTERN.replace('(?:', '(')})\M"

_TELEHEALTH_NAME_OR_DESC_PATTERN = (
    r"telehealth\s+services?\s+only"
    r"|(?:telehealth|telemedicine|virtual(?:\s+visits?)?)[\s-]+only"
    r"|only\s+(?:offers?\s+)?(?:telehealth|telemedicine|virtual\s+(?:care|visits?|services?))"
)
_TELEHEALTH_PREFIX_PATTERN = r"^\s*(?:virtual\s+visits?\s+only|telemedicine\s+provider|virtual\s+counseling\s+only)"
_TELEHEALTH_NAME_OR_DESC_RE = re.compile(
    rf"(?:\b(?:{_TELEHEALTH_NAME_OR_DESC_PATTERN})\b|(?:{_TELEHEALTH_PREFIX_PATTERN})\b)",
    re.IGNORECASE,
)
_TELEHEALTH_NAME_OR_DESC_SQL_REGEX = (
    rf"(\m({_TELEHEALTH_NAME_OR_DESC_PATTERN.replace('(?:', '(')})\M"
    rf"|({_TELEHEALTH_PREFIX_PATTERN.replace('(?:', '(')})\M)"
)

_VIRTUAL_PLACEHOLDER_LINE_PATTERN = (
    r"virtual\s+visits?\s+only"
    r"|virtual\s+counseling\s+only"
    r"|telemedicine\s+provider"
    r"|telehealth\s+only"
)
_VIRTUAL_PLACEHOLDER_LINE_RE = re.compile(
    rf"\b(?:{_VIRTUAL_PLACEHOLDER_LINE_PATTERN})\b",
    re.IGNORECASE,
)
_VIRTUAL_PLACEHOLDER_LINE_SQL_REGEX = rf"\m({_VIRTUAL_PLACEHOLDER_LINE_PATTERN.replace('(?:', '(')})\M"

_MAILBOX_LINE_FALLBACK_SQL_REGEX = (
    r"(^\s*(p\.?\s*o\.?\s*box(\s*#?\s*\d+|\M)|post\s+office\s+box\M|p\.?\s*o\.?\s*b\.?(\s*#?\s*\d+|\M)"
    r"|pmb(\s*#?\s*[a-z0-9-]+|\M))"
    r"|\m(p\.?\s*o\.?\s*box(\s*#?\s*\d+|\M)|post\s+office\s+box\M|p\.?\s*o\.?\s*b\.?(\s*#?\s*\d+|\M)"
    r"|pmb(\s*#?\s*[a-z0-9-]+|\M)"
    r"|private\s+mail\s*box\M|mail\s*box\s*#?\s*\d+\M|box\s+#?\s*\d+\M))"
)

_PHYSICAL_CODES_SQL_LIST = ", ".join(f"'{code}'" for code in sorted(PHYSICAL_LOCATION_TYPE_CODES))


def _sql_literal(raw_text: str) -> str:
    return "'" + raw_text.replace("'", "''") + "'"


def _clean_string(raw_text: Any) -> str:
    if raw_text is None:
        return ""
    return str(raw_text).strip()


def is_contradictory_modality_text(*texts: str | None) -> bool:
    """Return True when any location text explicitly indicates physical or non-telehealth-only care."""
    return any(bool(cleaned) and bool(_CONTRADICTORY_TEXT_RE.search(cleaned)) for cleaned in map(_clean_string, texts))


def is_virtual_placeholder_address(first_line: str | None) -> bool:
    """Return True when an address first_line is an explicit virtual-only placeholder."""
    cleaned = _clean_string(first_line)
    if not cleaned or is_contradictory_modality_text(cleaned):
        return False
    return bool(_VIRTUAL_PLACEHOLDER_LINE_RE.search(cleaned))


def _has_physical_type_vi(physical_type_codes: Sequence[Mapping[str, Any]] | None) -> bool:
    for coding in physical_type_codes or ():
        if not isinstance(coding, Mapping):
            continue
        code = _clean_string(coding.get("code")).lower()
        system = _clean_string(coding.get("system")).lower()
        if code == "vi" and (not system or "location-physical-type" in system):
            return True
    return False


def _has_physical_location_type(physical_type_codes: Sequence[Mapping[str, Any]] | None) -> bool:
    for coding in physical_type_codes or ():
        if not isinstance(coding, Mapping):
            continue
        code = _clean_string(coding.get("code")).lower()
        system = _clean_string(coding.get("system")).lower()
        if code in PHYSICAL_LOCATION_TYPE_CODES and (not system or "location-physical-type" in system):
            return True
    return False


def _has_rolecode_type_vi(type_codes: Sequence[Mapping[str, Any]] | None) -> bool:
    for coding in type_codes or ():
        if not isinstance(coding, Mapping):
            continue
        code = _clean_string(coding.get("code")).upper()
        system = _clean_string(coding.get("system")).lower()
        if code == "VI" and (not system or "v3-rolecode" in system):
            return True
    return False


def _has_virtual_only_role(role_telehealth: Any) -> bool:
    if not isinstance(role_telehealth, Sequence) or isinstance(role_telehealth, (str, bytes)):
        return False
    return any(isinstance(entry, Mapping) and entry.get("virtual_only") is True for entry in role_telehealth)


def _has_telehealth_only_phrase(name: str | None, description: str | None) -> bool:
    for raw_text in (name, description):
        cleaned = _clean_string(raw_text)
        if cleaned and _TELEHEALTH_NAME_OR_DESC_RE.search(cleaned):
            return True
    return False


def is_telehealth_only_location(
    *,
    physical_type_codes: Sequence[Mapping[str, Any]] | None = None,
    type_codes: Sequence[Mapping[str, Any]] | None = None,
    name: str | None = None,
    description: str | None = None,
    first_line: str | None = None,
    role_telehealth: Any = None,
) -> bool:
    """Classify whether a FHIR Location/PractitionerRole observation is strictly telehealth-only."""
    if is_contradictory_modality_text(name, description, first_line):
        return False
    if _has_physical_type_vi(physical_type_codes):
        return True
    if _has_rolecode_type_vi(type_codes) and not _has_physical_location_type(physical_type_codes):
        return True
    if _has_telehealth_only_phrase(name, description):
        return True
    if is_virtual_placeholder_address(first_line):
        return True
    return _has_virtual_only_role(role_telehealth)


def reviewed_telehealth_entries(
    resource: Mapping[str, Any],
    *,
    extension_url_fn: Callable[[dict[str, Any]], str],
    codings_fn: Callable[[Any], list[dict[str, Any]]],
    clean_text_fn: Callable[[Any], str | None],
    telehealth_urls: frozenset[str],
    delivery_method_urls: frozenset[str],
) -> list[dict[str, Any]]:
    """Extract reviewed telehealth entries and flag virtual_only only when no physical delivery method exists."""
    entries: list[dict[str, Any]] = []
    virtual_indices: list[int] = []
    has_physical_method = False
    for extension in resource.get("extension") or []:
        if not isinstance(extension, dict):
            continue
        ext_url = extension_url_fn(extension)
        if ext_url in telehealth_urls:
            if isinstance(extension.get("valueBoolean"), bool):
                entries.append({"supported": extension["valueBoolean"]})
            continue
        if ext_url not in delivery_method_urls:
            continue
        type_codes: list[dict[str, Any]] = []
        virtual_modalities: list[dict[str, Any]] = []
        for nested in extension.get("extension") or []:
            if not isinstance(nested, dict):
                continue
            if nested.get("url") == "type":
                type_codes.extend(codings_fn(nested.get("valueCodeableConcept")))
            elif nested.get("url") == "virtualModalities":
                virtual_modalities.extend(codings_fn(nested.get("valueCodeableConcept")))
        type_tokens = {(clean_text_fn(coding.get("code")) or "").lower() for coding in type_codes}
        if type_tokens & PHYSICAL_DELIVERY_METHOD_TOKENS:
            has_physical_method = True
        if "virtual" in type_tokens or virtual_modalities:
            virtual_indices.append(len(entries))
            entries.append(
                {
                    "supported": True,
                    "type_codes": type_codes,
                    "virtual_modalities": virtual_modalities,
                }
            )
    if not has_physical_method:
        for entry_idx in virtual_indices:
            entries[entry_idx]["virtual_only"] = True
    return entries


def contradictory_text_sql(*text_exprs: str) -> str:
    """Return PostgreSQL boolean SQL expression detecting contradictory physical/non-telehealth phrases."""
    pattern_lit = _sql_literal(_CONTRADICTORY_TEXT_SQL_REGEX)
    checks = [f"(COALESCE({expr}, '') ~* {pattern_lit})" for expr in text_exprs if expr]
    return "(" + " OR ".join(checks) + ")" if checks else "FALSE"


def virtual_placeholder_line_sql(first_line_expr: str) -> str:
    """Return PostgreSQL boolean SQL matching explicit virtual-only address placeholders without contradictions."""
    placeholder_lit = _sql_literal(_VIRTUAL_PLACEHOLDER_LINE_SQL_REGEX)
    contradict_sql = contradictory_text_sql(first_line_expr)
    return f"((NOT {contradict_sql}) AND COALESCE({first_line_expr}, '') ~* {placeholder_lit})"


def role_virtual_only_sql(role_telehealth_expr: str) -> str:
    """Return PostgreSQL boolean SQL checking role.telehealth JSON array for virtual_only=true."""
    return (
        f"({role_telehealth_expr} IS NOT NULL "
        f"AND jsonb_typeof(({role_telehealth_expr})::jsonb) = 'array' "
        f"AND ({role_telehealth_expr})::jsonb @> '[{{\"virtual_only\": true}}]'::jsonb)"
    )


def _location_signals_sql(
    *,
    physical_type_expr: str,
    type_codes_expr: str,
    name_expr: str,
    description_expr: str,
    first_line_expr: str,
    role_telehealth_expr: str | None = None,
) -> str:
    phys_vi_sql = (
        f"({physical_type_expr} IS NOT NULL "
        f"AND jsonb_typeof(({physical_type_expr})::jsonb) = 'array' "
        f"AND EXISTS (SELECT 1 FROM jsonb_array_elements(({physical_type_expr})::jsonb) AS _pt(c) "
        f"WHERE lower(btrim(COALESCE(_pt.c->>'code', ''))) = 'vi' "
        f"AND (btrim(COALESCE(_pt.c->>'system', '')) = '' "
        f"OR strpos(lower(COALESCE(_pt.c->>'system', '')), 'location-physical-type') > 0)))"
    )
    has_phys_code_sql = (
        f"({physical_type_expr} IS NOT NULL "
        f"AND jsonb_typeof(({physical_type_expr})::jsonb) = 'array' "
        f"AND EXISTS (SELECT 1 FROM jsonb_array_elements(({physical_type_expr})::jsonb) AS _pp(c) "
        f"WHERE lower(btrim(COALESCE(_pp.c->>'code', ''))) IN ({_PHYSICAL_CODES_SQL_LIST}) "
        f"AND (btrim(COALESCE(_pp.c->>'system', '')) = '' "
        f"OR strpos(lower(COALESCE(_pp.c->>'system', '')), 'location-physical-type') > 0)))"
    )
    type_vi_sql = (
        f"((NOT {has_phys_code_sql}) AND {type_codes_expr} IS NOT NULL "
        f"AND jsonb_typeof(({type_codes_expr})::jsonb) = 'array' "
        f"AND EXISTS (SELECT 1 FROM jsonb_array_elements(({type_codes_expr})::jsonb) AS _tc(c) "
        f"WHERE upper(btrim(COALESCE(_tc.c->>'code', ''))) = 'VI' "
        f"AND (btrim(COALESCE(_tc.c->>'system', '')) = '' "
        f"OR strpos(lower(COALESCE(_tc.c->>'system', '')), 'v3-rolecode') > 0)))"
    )
    phrase_lit = _sql_literal(_TELEHEALTH_NAME_OR_DESC_SQL_REGEX)
    phrase_sql = f"(COALESCE({name_expr}, '') ~* {phrase_lit} OR COALESCE({description_expr}, '') ~* {phrase_lit})"
    placeholder_lit = _sql_literal(_VIRTUAL_PLACEHOLDER_LINE_SQL_REGEX)
    placeholder_sql = f"(COALESCE({first_line_expr}, '') ~* {placeholder_lit})"
    signals = [phys_vi_sql, type_vi_sql, phrase_sql, placeholder_sql]
    if role_telehealth_expr is not None:
        signals.append(role_virtual_only_sql(role_telehealth_expr))
    contradict_sql = contradictory_text_sql(name_expr, description_expr, first_line_expr)
    return f"((NOT {contradict_sql}) AND (" + " OR ".join(signals) + "))"


def location_telehealth_only_sql(
    loc_alias: str = "loc",
    *,
    role_alias: str | None = None,
    first_line_expr: str | None = None,
) -> str:
    """Return PostgreSQL boolean SQL classifying a ProviderDirectoryLocation (and optional role) row."""
    resolved_first_line = first_line_expr or f"{loc_alias}.first_line"
    role_expr = f"{role_alias}.telehealth" if role_alias else None
    return _location_signals_sql(
        physical_type_expr=f"{loc_alias}.physical_type_codes",
        type_codes_expr=f"{loc_alias}.type_codes",
        name_expr=f"{loc_alias}.name",
        description_expr=f"{loc_alias}.description",
        first_line_expr=resolved_first_line,
        role_telehealth_expr=role_expr,
    )


def location_json_telehealth_only_sql(
    office_expr: str = "office",
    *,
    payload_expr: str | None = None,
) -> str:
    """Return PostgreSQL boolean SQL classifying a JSONB CMS typed-office Location + role payload."""
    role_expr = f"({payload_expr})->'telehealth'" if payload_expr else None
    return _location_signals_sql(
        physical_type_expr=f"({office_expr})->'physical_type_codes'",
        type_codes_expr=f"({office_expr})->'type_codes'",
        name_expr=f"({office_expr})->>'name'",
        description_expr=f"({office_expr})->>'description'",
        first_line_expr=f"({office_expr})->>'first_line'",
        role_telehealth_expr=role_expr,
    )


def modality_blind_telehealth_sql(
    first_line_expr: str,
    second_line_expr: str | None = None,
    *,
    db_schema: str | None = None,
    has_addr_canon_fn: bool = False,
) -> str:
    """Return 3-valued boolean SQL (NULL for mailbox/placeholder rows, FALSE otherwise) for modality-blind sources."""
    del db_schema, has_addr_canon_fn
    mailbox_lit = _sql_literal(_MAILBOX_LINE_FALLBACK_SQL_REGEX)
    if second_line_expr:
        mailbox_sql = (
            f"(COALESCE({first_line_expr}, '') ~* {mailbox_lit} OR COALESCE({second_line_expr}, '') ~* {mailbox_lit})"
        )
    else:
        mailbox_sql = f"(COALESCE({first_line_expr}, '') ~* {mailbox_lit})"
    placeholder_sql = virtual_placeholder_line_sql(first_line_expr)
    return f"CASE WHEN ({mailbox_sql} OR {placeholder_sql}) THEN NULL::boolean ELSE false::boolean END"


def stage_telehealth_vote_sql(
    alias: str,
    *,
    db_schema: str | None = None,
    has_addr_canon_fn: bool = False,
) -> str:
    """Return 3-valued boolean SQL vote for cross-type stage evidence reconciliation."""
    blind_sql = modality_blind_telehealth_sql(
        f"{alias}.first_line",
        f"{alias}.second_line",
        db_schema=db_schema,
        has_addr_canon_fn=has_addr_canon_fn,
    )
    return (
        f"(CASE WHEN COALESCE({alias}.is_telehealth_only, false) THEN true::boolean "
        f"WHEN COALESCE({alias}.address_sources, ARRAY[]::varchar[]) @> ARRAY['provider_directory_fhir']::varchar[] "
        f"OR EXISTS (SELECT 1 FROM unnest(COALESCE({alias}.address_sources, ARRAY[]::varchar[])) AS _s(src) "
        f"WHERE starts_with(_s.src, 'facility_anchor:')) THEN false::boolean "
        f"ELSE ({blind_sql}) END)"
    )


def telehealth_overlay_sql_context() -> dict[str, str]:
    """Return shared SQL expressions for Provider Directory address overlay templates."""
    return {
        "org_addr_telehealth_expr": virtual_placeholder_line_sql("NULLIF(TRIM(addr.value->'line'->>0), '')"),
        "raw_addr_telehealth_expr": virtual_placeholder_line_sql("raw.first_line"),
        "role_loc_telehealth_expr": location_telehealth_only_sql("loc", role_alias="role"),
        "affiliation_loc_telehealth_expr": location_telehealth_only_sql("loc"),
        "direct_loc_telehealth_expr": location_telehealth_only_sql("location"),
    }


def _evidence_group_join_predicates(alias: str, prefix: str, joined_keys: Mapping[str, str]) -> str:
    return (
        f"{alias}.{prefix}entity_type = aggregated.entity_type AND {alias}.{prefix}entity_id = aggregated.entity_id "
        f"AND {alias}.{prefix}address_key IS NOT DISTINCT FROM aggregated.address_key "
        f"AND {alias}.{prefix}street_key IS NOT DISTINCT FROM ({joined_keys['street']})::varchar "
        f"AND {alias}.{prefix}city_key IS NOT DISTINCT FROM ({joined_keys['city']})::varchar "
        f"AND {alias}.{prefix}state_key IS NOT DISTINCT FROM ({joined_keys['state']})::varchar "
        f"AND {alias}.{prefix}zip_key IS NOT DISTINCT FROM ({joined_keys['zip']})::varchar "
        f"AND {alias}.{prefix}country_key IS NOT DISTINCT FROM ({joined_keys['country']})::varchar"
    )


def _inline_evidence_key_select(prefix: str, agg_keys: Mapping[str, str]) -> str:
    return (
        f"agg.entity_type AS {prefix}entity_type, agg.entity_id AS {prefix}entity_id, "
        f"agg.address_key AS {prefix}address_key, ({agg_keys['street']})::varchar AS {prefix}street_key, "
        f"({agg_keys['city']})::varchar AS {prefix}city_key, ({agg_keys['state']})::varchar AS {prefix}state_key, "
        f"({agg_keys['zip']})::varchar AS {prefix}zip_key, ({agg_keys['country']})::varchar AS {prefix}country_key"
    )


def inline_source_evidence_modality_sql(
    sql: str,
    *,
    agg_keys: Mapping[str, str],
    joined_keys: Mapping[str, str],
    agg_batch_join: str,
    final_batch_join: str,
) -> str:
    """Attach inline cross-type source-evidence and 3-valued modality CTEs to aggregated SQL."""
    marker = "\n    SELECT\n        entity_type,"
    idx = sql.rindex(marker)
    evidence_cols = _inline_evidence_key_select("e_", agg_keys)
    modality_cols = _inline_evidence_key_select("m_", agg_keys)
    evidence_cte = f"""
    , evidence AS (
        SELECT {evidence_cols},
               ARRAY_REMOVE(ARRAY_AGG(DISTINCT src.src ORDER BY src.src), NULL)::varchar[] AS evidence_sources,
               ARRAY_REMOVE(ARRAY_AGG(DISTINCT rid.rid ORDER BY rid.rid), NULL)::varchar[] AS evidence_record_ids
          FROM aggregated AS agg {agg_batch_join}
          LEFT JOIN LATERAL unnest(COALESCE(agg.address_sources, ARRAY[]::varchar[])) AS src(src) ON TRUE
          LEFT JOIN LATERAL unnest(COALESCE(agg.source_record_ids, ARRAY[]::varchar[])) AS rid(rid) ON TRUE
         WHERE COALESCE(LOWER(agg.type), '') <> 'mail' GROUP BY 1,2,3,4,5,6,7,8
    ), modality_groups AS (
        SELECT {modality_cols}, COALESCE(BOOL_AND(agg.is_telehealth_only_raw), false)::boolean AS group_telehealth_only
          FROM aggregated AS agg {agg_batch_join} GROUP BY 1,2,3,4,5,6,7,8
    )"""
    sql = sql[:idx] + evidence_cte + sql[idx:]
    sql = sql.replace(
        "COALESCE(CARDINALITY(address_sources), 0)::int AS source_count,\n"
        "        COALESCE(CARDINALITY(address_sources), 0)::int AS independent_source_count,\n"
        "        (COALESCE(CARDINALITY(address_sources), 0) > 1) AS multi_source_confirmed,",
        "COALESCE(CARDINALITY(COALESCE(e.evidence_sources, address_sources)), 0)::int AS source_count,\n"
        "        COALESCE(CARDINALITY(COALESCE(e.evidence_sources, address_sources)), 0)::int AS independent_source_count,\n"
        "        (COALESCE(CARDINALITY(COALESCE(e.evidence_sources, address_sources)), 0) > 1) AS multi_source_confirmed,",
    )
    sql = sql.replace(
        "COALESCE(address_sources, ARRAY[]::varchar[]) AS address_sources,\n"
        "        COALESCE(source_record_ids, ARRAY[]::varchar[]) AS source_record_ids,",
        "COALESCE(e.evidence_sources, address_sources, ARRAY[]::varchar[]) AS address_sources,\n"
        "        COALESCE(e.evidence_record_ids, source_record_ids, ARRAY[]::varchar[]) AS source_record_ids,",
    ).replace(
        "COALESCE(is_telehealth_only, false)",
        "COALESCE(mg.group_telehealth_only, is_telehealth_only, false)",
    )
    join_sql = (
        f"FROM aggregated{final_batch_join}\n"
        f"      LEFT JOIN evidence e ON COALESCE(LOWER(aggregated.type), '') <> 'mail' AND "
        f"{_evidence_group_join_predicates('e', 'e_', joined_keys)}\n"
        f"      LEFT JOIN modality_groups mg ON {_evidence_group_join_predicates('mg', 'm_', joined_keys)}"
    )
    final_from = "\n      FROM aggregated"
    final_idx = sql.rindex(final_from)
    suffix = sql[final_idx + len(final_from) :].replace(final_batch_join, "", 1)
    return sql[:final_idx] + "\n      " + join_sql + suffix
