# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Install the human-readable canonical formatted-address renderer.

Revision ID: 20260815010000_address_formatted_display_v2
Revises: 20260814010000_fhir_formulary_uhc_selected_receipt
"""

from __future__ import annotations

import os
import re

from alembic import op
from process.ext.address_canon_v7_sql import (
    _ROUTE_HASH_CANON_SQL_PAT,
    _compound_route_slash_sql,
    _route_hash_can_peel_sql,
    fold_translate_args_sql,
    sql_in_list,
    sql_literal,
)
from process.ext.address_format import ADDRESS_UNIT_PREFIX_DISPLAY
from process.ext.address_format_constants import (
    _AMBIGUOUS_UNIT_WORDS,
    DISPLAY_CONTAINER_UNIT_PREFIXES,
    DISPLAY_KEPT_UNIT_PREFIXES,
    DISPLAY_MAILBOX_UNIT_PREFIXES,
    DISPLAY_TENANT_UNIT_PREFIXES,
)
from process.ext.address_pub28 import PUB28_DIRECTIONAL_MAP, PUB28_UNIT_DESIGNATOR_MAP

revision = "20260815010000_address_formatted_display_v2"
down_revision = "20260814010000_fhir_formulary_uhc_selected_receipt"
branch_labels = None
depends_on = None

_DISPLAY_SPACE_CODEPOINTS = (
    160,
    8239,
    8201,
    8202,
    8199,
    8198,
    8197,
    8196,
    8195,
    8194,
    8193,
    8192,
)
_DISPLAY_SPACE_CODEPOINTS_V9 = (
    *_DISPLAY_SPACE_CODEPOINTS,
    8200,
    5760,
    8287,
    12288,
    8232,
    8233,
    133,
)


def _schema() -> str:
    runtime_schema = os.getenv("HLTHPRT_DB_SCHEMA")
    legacy_schema = os.getenv("DB_SCHEMA")
    if runtime_schema and legacy_schema and runtime_schema != legacy_schema:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must match")
    return runtime_schema or legacy_schema or "mrf"


def _q(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _sql_in(values: set[str] | frozenset[str]) -> str:
    return ", ".join("'" + value.replace("'", "''") + "'" for value in sorted(values))


_CLEANUP_PEEL_LOOP_TEMPLATE = """
            IF us_style THEN
              LOOP
                unit_prefix_code := NULL;
                unit_prefix := NULL;
                unit_value := NULL;
                unit_source_value := NULL;
                unit_display := NULL;
                street_value := NULL;
                parse_value := cleaned;
                IF strpos(lower(parse_value), 'mail') > 0 THEN
                    ms_pos := 1;
                    WHILE ms_pos <= char_length(parse_value) LOOP
                        ms_hit := regexp_instr(parse_value, '{mail_stop_pat}', ms_pos, 1, 0, 'i');
                        EXIT WHEN ms_hit = 0;
                        ms_end := regexp_instr(parse_value, '{mail_stop_pat}', ms_pos, 1, 1, 'i');
                        parse_value := left(parse_value, ms_hit - 1)
                            || 'mailstop' || repeat(' ', (ms_end - ms_hit) - 8)
                            || substring(parse_value FROM ms_end);
                        ms_pos := ms_end;
                    END LOOP;
                END IF;
                IF strpos(parse_value, '/') > 0 AND strpos(lower(parse_value), 'm') > 0 THEN
                    ms_pos := 1;
                    WHILE ms_pos <= char_length(parse_value) LOOP
                        ms_hit := regexp_instr(parse_value, '{ms_slash_pat}', ms_pos, 1, 0, 'i');
                        EXIT WHEN ms_hit = 0;
                        ms_end := regexp_instr(parse_value, '{ms_slash_pat}', ms_pos, 1, 1, 'i');
                        parse_value := left(parse_value, ms_hit - 1)
                            || 'ms' || repeat(' ', (ms_end - ms_hit) - 2)
                            || substring(parse_value FROM ms_end);
                        ms_pos := ms_end;
                    END LOOP;
                END IF;
                IF strpos(parse_value, '#') > 0 AND strpos(lower(parse_value), 'ms') > 0 THEN
                    ms_pos := 1;
                    WHILE ms_pos <= char_length(parse_value) LOOP
                        ms_hit := regexp_instr(parse_value, '{hash_ms_pat}', ms_pos, 1, 0, 'i');
                        EXIT WHEN ms_hit = 0;
                        ms_end := regexp_instr(parse_value, '{hash_ms_pat}', ms_pos, 1, 1, 'i');
                        parse_value := left(parse_value, ms_hit - 1)
                            || 'ms' || repeat(' ', (ms_end - ms_hit) - 2)
                            || substring(parse_value FROM ms_end);
                        ms_pos := ms_end;
                    END LOOP;
                END IF;
                parse_value := regexp_replace(
                    parse_value,
                    '(^|[[:space:],])({unit_designators})[-/]([#A-Za-z0-9])',
                    '\\1\\2 \\3',
                    'gi'
                );
                padded := ' ' || parse_value || ' ';
                SELECT tail_row.unit_key, tail_row.cut_pos
                  INTO unit_norm, cut_pos
                  FROM {raw_tail_unit}(
                      ' ' || translate(
                          parse_value,
                          'ABCDEFGHIJKLMNOPQRSTUVWXYZ',
                          'abcdefghijklmnopqrstuvwxyz'
                      ) || ' '
                  ) AS tail_row;
                EXIT WHEN unit_norm IS NULL;
                unit_prefix_code := CASE
{unit_prefix_code_cases}
                    ELSE NULL
                END;
                unit_prefix := CASE
{unit_prefix_cases}
                    ELSE NULL
                END;
                unit_value := CASE
{unit_value_cases}
                    ELSE NULL
                END;
                EXIT WHEN unit_prefix_code IS NULL OR unit_prefix IS NULL;
                source_tail_hit := regexp_instr(padded, '{display_tail_pat}', cut_pos + 1, 1, 0, 'i');
                IF source_tail_hit > 0 THEN
                    unit_match := regexp_match(substring(padded FROM source_tail_hit), '{display_tail_pat}', 'i');
                ELSE
                    unit_match := NULL;
                END IF;
                IF unit_prefix_code IN ({kept_prefixes})
                   AND unit_match IS NULL
                   AND substring(padded FROM cut_pos + 1) ~ '[/&]' THEN
                    EXIT;
                END IF;
                IF unit_match IS NOT NULL
                   AND source_tail_hit = cut_pos + 1
                   AND unit_match[2] <> '#'
                   AND unit_match[4] IS NOT NULL
                   AND COALESCE(unit_match[3], '') = ''
                   AND unit_value ~ '^[a-z]+$' THEN
                    EXIT;
                END IF;
                street_value := NULLIF(
                    rtrim(btrim(substring(' ' || cleaned FROM 1 FOR cut_pos)), ' ,;:'),
                    ''
                );
                EXIT WHEN unit_prefix_code = 'rm' AND NOT allow_rm_unit AND street_value IS NULL;{hash_guard_exit_sql}
                IF component_kind = 'line1'
                   AND unit_match IS NOT NULL
                   AND lower(COALESCE(unit_match[2], '')) = ANY(ARRAY[{ambiguous_words}])
                   AND COALESCE(unit_match[1], '') <> ','
                   AND {street_suffix_normalizer}(
                       regexp_replace(
                           COALESCE(street_value, ''),
                           '[[:space:]]+(N|S|E|W|NE|NW|SE|SW)[.]?$',
                           '',
                           'i'
                       ),
                       NULL::text
                   ) IS NULL THEN
                    EXIT;
                END IF;
                IF unit_match IS NOT NULL AND unit_match[4] IS NOT NULL THEN
                    unit_source_value := unit_match[4] || CASE
                        WHEN unit_match[5] IS NOT NULL THEN ' ' || unit_match[5]
                        ELSE ''
                    END;
                ELSE
                    unit_source_value := unit_value;
                END IF;
                unit_display := unit_prefix;
                IF COALESCE(unit_source_value, '') <> '' THEN
                  unit_display := unit_prefix || ' ' || CASE
                    WHEN unit_source_value ~* '^[0-9]+(st|nd|rd|th)$'
                    THEN substring(unit_source_value FROM 1 FOR char_length(unit_source_value) - 2)
                         || lower(right(unit_source_value, 2))
                    WHEN unit_source_value ~ '[0-9]'
                         AND unit_source_value ~* '[a-z]'
                    THEN upper(unit_source_value)
                    WHEN upper(unit_source_value) = ANY(ARRAY[
                        {unit_value_acronyms}
                    ])
                    THEN upper(unit_source_value)
                    WHEN unit_source_value ~ '^[A-Z][a-z]+([A-Z][a-z]+)*$'
                    THEN unit_source_value
                    ELSE initcap(lower(unit_source_value COLLATE "und-x-icu"))
                  END;
                END IF;
                IF street_value IS NOT NULL
                   AND char_length(street_value) >= char_length(cleaned) THEN
                    EXIT;
                END IF;
                unit_prefixes := array_prepend(unit_prefix_code, unit_prefixes);
                unit_parts := array_prepend(unit_display, unit_parts);
                cleaned := street_value;
                EXIT WHEN cleaned IS NULL;
              END LOOP;
            END IF;
{filter_kept_units_sql}
            IF component_kind = 'line2' THEN
                IF cleaned IS NULL AND cardinality(unit_parts) > 0 THEN
                    IF keep_streetless THEN
                        RETURN NULLIF(array_to_string(unit_parts, ', '), '');
                    END IF;
                    RETURN NULLIF(array_to_string(kept_unit_parts, ', '), '');
                END IF;
                cleaned := original_cleaned;
                kept_unit_parts := ARRAY[]::text[];
            END IF;
            IF cleaned IS NULL THEN
                IF component_kind = 'line1' AND cardinality(unit_parts) > 0 THEN
                    RETURN NULLIF(array_to_string(unit_parts, ', '), '');
                END IF;
                RETURN NULLIF(array_to_string(kept_unit_parts, ', '), '');
            END IF;
            unit_parts := kept_unit_parts;"""


def _display_filter_kept_units_sql(ruleset_version: int) -> tuple[frozenset[str], str]:
    """Return the kept-prefix set and PL/pgSQL unit filter block for V8 or V9 display cleanup."""
    if ruleset_version >= 9:
        kept_set = DISPLAY_KEPT_UNIT_PREFIXES
        filter_sql = rf"""            kept_unit_parts := ARRAY[]::text[];
            IF cardinality(unit_parts) > 0 THEN
                FOR index_value IN 1..cardinality(unit_parts) LOOP
                    IF unit_prefixes[index_value] IN ({_sql_in(kept_set)})
                       AND NOT (strip_containers AND unit_prefixes[index_value] IN ({_sql_in(DISPLAY_CONTAINER_UNIT_PREFIXES)})) THEN
                        kept_unit_parts := array_append(kept_unit_parts, unit_parts[index_value]);
                    END IF;
                END LOOP;
            END IF;"""
        return kept_set, filter_sql
    v8_tenants = frozenset({"ste", "unit", "apt"})
    kept_set = v8_tenants | DISPLAY_CONTAINER_UNIT_PREFIXES
    filter_sql = rf"""            has_local_tenant := ('ste' = ANY(unit_prefixes))
                OR ('unit' = ANY(unit_prefixes))
                OR ('apt' = ANY(unit_prefixes));
            drop_containers := strip_containers OR has_local_tenant;
            kept_unit_parts := ARRAY[]::text[];
            IF cardinality(unit_parts) > 0 THEN
                FOR index_value IN 1..cardinality(unit_parts) LOOP
                    IF unit_prefixes[index_value] IN ({_sql_in(v8_tenants)})
                       OR (NOT drop_containers AND unit_prefixes[index_value] IN ({_sql_in(DISPLAY_CONTAINER_UNIT_PREFIXES)})) THEN
                        kept_unit_parts := array_append(kept_unit_parts, unit_parts[index_value]);
                    END IF;
                END LOOP;
            END IF;"""
    return kept_set, filter_sql


def _display_unit_peel_loop_cleanup_sql(
    *,
    raw_tail_unit: str,
    street_suffix_normalizer: str,
    unit_designators: str,
    unit_prefix_code_cases: str,
    unit_prefix_cases: str,
    unit_value_cases: str,
    compound_tail: str,
    ruleset_version: int = 9,
) -> str:
    """Build the PL/pgSQL tail-peeling and subpremise-filtering block for V8/V9 display cleanup."""
    display_tail_pat = (
        rf"(^|[[:space:],])({unit_designators})([.]?[[:space:]]*(?:#[[:space:]]*)?)"
        rf"(?:([A-Za-z0-9][A-Za-z0-9-]*{compound_tail})(?:[[:space:]]+([A-Za-z0-9]))?)?[.,;:]*[[:space:]]*$"
    )
    mail_stop_pat = (
        r"\mmail[[:space:]]+stop\M[.]?(?=[[:space:]]*[-:/#]?[[:space:]]*"
        r"((no|num|number)[.]?[[:space:]]*)?(#?[[:space:]]*)?[a-z]?-?[0-9])"
    )
    ms_slash_pat = r"\mm[[:space:]]*/[[:space:]]*s\M[.]?(?=[[:space:]]*[-:/#]?[[:space:]]*[a-z]?-?[0-9])"
    hash_ms_pat = r"#[[:space:]]*ms\M[.]?(?=[[:space:]]*[-:/#]?[[:space:]]*[a-z]?-?[0-9])"
    kept_set, filter_kept_units_sql = _display_filter_kept_units_sql(ruleset_version)
    return _CLEANUP_PEEL_LOOP_TEMPLATE.format(
        raw_tail_unit=raw_tail_unit,
        street_suffix_normalizer=street_suffix_normalizer,
        unit_designators=unit_designators,
        unit_prefix_code_cases=unit_prefix_code_cases,
        unit_prefix_cases=unit_prefix_cases,
        unit_value_cases=unit_value_cases,
        display_tail_pat=display_tail_pat,
        mail_stop_pat=mail_stop_pat,
        ms_slash_pat=ms_slash_pat,
        hash_ms_pat=hash_ms_pat,
        kept_prefixes=_sql_in(kept_set),
        filter_kept_units_sql=filter_kept_units_sql,
        ambiguous_words=_sql_in(_AMBIGUOUS_UNIT_WORDS),
        unit_value_acronyms=_unit_value_acronyms_sql(ruleset_version),
        hash_guard_exit_sql=(
            "\n                EXIT WHEN unit_prefix_code = 'ste' AND NOT allow_hash_unit "
            "AND street_value IS NULL AND left(ltrim(cleaned, E' \\t\\r\\n\\f/' || chr(11)), 1) = '#';"
            if ruleset_version >= 9
            else ""
        ),
    )


def _unit_value_acronyms_sql(ruleset_version: int) -> str:
    return (
        "'APO', 'CMR', 'CR', 'DPO', 'FM', 'FPO', 'HC', 'I', 'PMB', 'PO', 'PSC', 'RM', 'RR', 'SH', 'SR', 'US'"
        if ruleset_version >= 9
        else "'APO', 'CMR', 'CR', 'DPO', 'FM', 'FPO', 'HC', 'I', 'PMB', 'PO', 'PSC', 'RR', 'SH', 'SR', 'US'"
    )


def _space_translation_args(ruleset_version: int) -> tuple[str, str]:
    """Return PostgreSQL translate() source and target expressions for display whitespace."""
    codepoints = _DISPLAY_SPACE_CODEPOINTS_V9 if ruleset_version >= 9 else _DISPLAY_SPACE_CODEPOINTS
    return " || ".join(f"chr({cp})" for cp in codepoints), "'" + (" " * len(codepoints)) + "'"


def _humanize_component_function_sql(
    schema: str,
    *,
    compound_units: bool = True,
    subpremise_cleanup: bool = True,
    ruleset_version: int = 9,
) -> str:
    compound_tail = "(?:[[:space:]]*[/&][[:space:]]*[A-Za-z0-9-]+)?" if compound_units else ""
    qschema = _q(schema)
    function = f"{qschema}.{_q('addr_humanize_component_v2')}"
    unit_normalizer = f"{qschema}.{_q('addr_unit_norm_v1')}"
    unit_stripper = f"{qschema}.{_q('addr_strip_duplicate_tail_unit_v1')}"
    raw_tail_unit = f"{qschema}.{_q('addr_raw_tail_unit_v1')}"
    street_suffix_normalizer = f"{qschema}.{_q('addr_street_suffix_token_v1')}"
    translated_spaces, translated_space_targets = _space_translation_args(ruleset_version)
    unit_designators = "|".join(
        re.escape(value).replace("'", "''") for value in sorted(PUB28_UNIT_DESIGNATOR_MAP, key=len, reverse=True)
    )
    ambiguous_unit_designators = "|".join(
        re.escape(value).replace("'", "''")
        for value in sorted(PUB28_UNIT_DESIGNATOR_MAP, key=len, reverse=True)
        if value != "#"
    )
    unit_prefix_code_cases = "\n".join(
        f"                    WHEN unit_norm = '{prefix}' OR ("
        f"unit_norm LIKE '{prefix}%' AND char_length(unit_norm) > {len(prefix)}"
        f") THEN '{prefix}'"
        for prefix in sorted(
            ADDRESS_UNIT_PREFIX_DISPLAY,
            key=len,
            reverse=True,
        )
    )
    unit_prefix_cases = "\n".join(
        f"                    WHEN unit_norm = '{prefix}' OR ("
        f"unit_norm LIKE '{prefix}%' AND char_length(unit_norm) > {len(prefix)}"
        f") THEN '{display}'"
        for prefix, display in sorted(
            ADDRESS_UNIT_PREFIX_DISPLAY.items(),
            key=lambda item: -len(item[0]),
        )
    )
    unit_value_cases = "\n".join(
        f"                    WHEN unit_norm = '{prefix}' THEN ''\n"
        f"                    WHEN unit_norm LIKE '{prefix}%' "
        f"THEN substring(unit_norm FROM {len(prefix) + 1})"
        for prefix in sorted(
            ADDRESS_UNIT_PREFIX_DISPLAY,
            key=len,
            reverse=True,
        )
    )
    cleanup_decls = (
        """
        unit_prefixes text[] := ARRAY[]::text[];
        kept_unit_parts text[] := ARRAY[]::text[];
        unit_prefix_code text;
        padded text;
        cut_pos integer;
        source_tail_hit integer;
        ms_pos integer;
        ms_hit integer;
        ms_end integer;
        strip_containers boolean := false;
        keep_streetless boolean := false;
        allow_rm_unit boolean := true;"""
        + ("\n        allow_hash_unit boolean := true;" if ruleset_version >= 9 else "")
        + """
        has_local_tenant boolean := false;
        drop_containers boolean := false;"""
        if subpremise_cleanup
        else ""
    )
    normalize_kind_sql = (
        """
        IF component_kind = 'line1_no_container' THEN
            component_kind := 'line1';
            strip_containers := true;
        ELSIF component_kind = 'line2_no_container' THEN
            component_kind := 'line2';
            strip_containers := true;
        ELSIF component_kind = 'line2_streetless' THEN
            component_kind := 'line2';
            keep_streetless := true;
        ELSIF component_kind = 'line2_no_rm' THEN
            component_kind := 'line2';
            allow_rm_unit := false;"""
        + (
            """
        ELSIF component_kind = 'line2_no_hash' THEN
            component_kind := 'line2';
            allow_hash_unit := false;
        ELSIF component_kind = 'line2_no_rm_hash' THEN
            component_kind := 'line2';
            allow_rm_unit := false;
            allow_hash_unit := false;"""
            if ruleset_version >= 9
            else ""
        )
        + """
        END IF;"""
        if subpremise_cleanup
        else ""
    )
    legacy_peel_block = f"""
            IF us_style THEN
              LOOP
                unit_prefix := NULL;
                unit_value := NULL;
                unit_source_value := NULL;
                unit_display := NULL;
                street_value := NULL;
                parse_value := regexp_replace(
                    cleaned,
                    '(^|[[:space:],])({unit_designators})[-/]([#A-Za-z0-9])',
                    '\\1\\2 \\3',
                    'gi'
                );
                floor_tail_match := regexp_match(
                    parse_value,
                    '((^|[[:space:],])([A-Za-z0-9]+)[[:space:]]+(floor|flr|fl)[.]?[.,;:]*[[:space:]]*)$',
                    'i'
                );
                IF floor_tail_match IS NOT NULL THEN
                    tail_candidate := btrim(floor_tail_match[1], E' \t\n\r,');
                ELSE
                    unit_match := regexp_match(
                        parse_value,
                        '((^|[[:space:],])({unit_designators})[.]?[[:space:]]*(#[[:space:]]*)?(([A-Za-z0-9][A-Za-z0-9-]*{compound_tail})([[:space:]]+[A-Za-z0-9])?)?[.,;:]*[[:space:]]*)$',
                        'i'
                    );
                    IF unit_match IS NOT NULL THEN
                        tail_candidate := btrim(unit_match[1], E' \t\n\r,');
                    ELSE
                        tail_candidate := NULL;
                    END IF;
                END IF;
                unit_norm := CASE
                    WHEN tail_candidate IS NOT NULL THEN {unit_normalizer}(NULL::text, tail_candidate)
                    WHEN component_kind = 'line1' THEN {unit_normalizer}(parse_value, NULL::text)
                    ELSE {unit_normalizer}(NULL::text, parse_value)
                END;
                unit_prefix := CASE
{unit_prefix_cases}
                    ELSE NULL
                END;
                unit_value := CASE
{unit_value_cases}
                    ELSE NULL
                END;
                IF unit_prefix IS NOT NULL
                   AND unit_value ~ '^[a-z]+$'
                   AND lower(parse_value) ~ (
                       '(^|[[:space:],])({ambiguous_unit_designators})'
                       || CASE
                           WHEN char_length(unit_value) > 1
                           THEN left(unit_value, -1)
                                || '[[:space:]]*'
                                || right(unit_value, 1)
                           ELSE unit_value
                       END
                       || '[.,;:]*[[:space:]]*$'
                   )
                THEN
                    unit_prefix := NULL;
                    unit_value := NULL;
                END IF;
                IF unit_prefix IS NOT NULL THEN
                    unit_match := regexp_match(
                        parse_value,
                        '(^|[[:space:],])({unit_designators})[.]?[[:space:]]*(#[[:space:]]*)?(([A-Za-z0-9][A-Za-z0-9-]*{compound_tail})([[:space:]]+[A-Za-z0-9])?)?[.,;:]*[[:space:]]*$',
                        'i'
                    );
                    unit_source_value := COALESCE(unit_match[4], unit_value);
                    unit_display := unit_prefix;
                    IF COALESCE(unit_source_value, '') <> '' THEN
                      unit_display := unit_prefix || ' ' || CASE
                        WHEN unit_source_value ~* '^[0-9]+(st|nd|rd|th)$'
                        THEN substring(unit_source_value FROM 1 FOR char_length(unit_source_value) - 2)
                             || lower(right(unit_source_value, 2))
                        WHEN unit_source_value ~ '[0-9]'
                             AND unit_source_value ~* '[a-z]'
                        THEN upper(unit_source_value)
                        WHEN upper(unit_source_value) = ANY(ARRAY[
                            {_unit_value_acronyms_sql(ruleset_version)}
                        ])
                        THEN upper(unit_source_value)
                        WHEN unit_source_value ~ '^[A-Z][a-z]+([A-Z][a-z]+)*$'
                        THEN unit_source_value
                        ELSE initcap(lower(unit_source_value COLLATE "und-x-icu"))
                      END;
                    END IF;
                    street_value := NULLIF(btrim(
                        {unit_stripper}(' ' || lower(parse_value) || ' ', unit_norm),
                        E' \t\n\r,;:'
                    ), '');
                    IF {"true" if compound_units else "false"} AND unit_match IS NULL
                       AND substring(parse_value FROM coalesce(char_length(street_value), 0) + 1) ~ '[/&]' THEN
                        EXIT;
                    END IF;
                    IF street_value IS NOT NULL THEN
                        street_value := NULLIF(btrim(
                            substring(cleaned FROM 1 FOR char_length(street_value)),
                            E' \t\n\r,;:'
                        ), '');
                    END IF;
                    IF component_kind = 'line1'
                       AND lower(COALESCE(unit_match[2], '')) = ANY(ARRAY[
                           'apartment', 'basement', 'building', 'department',
                           'floor', 'front', 'hanger', 'key', 'lobby', 'lot',
                           'lower', 'office', 'penthouse', 'pier', 'rear',
                           'room', 'side', 'slip', 'space', 'stop', 'suite',
                           'trailer', 'unit', 'upper'
                       ])
                       AND COALESCE(unit_match[1], '') <> ','
                       AND {street_suffix_normalizer}(
                           regexp_replace(
                               street_value,
                               '[[:space:]]+(N|S|E|W|NE|NW|SE|SW)[.]?$',
                               '',
                               'i'
                           ),
                           NULL::text
                       ) IS NULL
                    THEN
                        EXIT;
                    END IF;
                    IF street_value IS NOT NULL
                       AND char_length(street_value) >= char_length(cleaned) THEN
                        EXIT;
                    END IF;
                    unit_parts := array_prepend(unit_display, unit_parts);
                    cleaned := street_value;
                    EXIT WHEN cleaned IS NULL;
                ELSE
                    EXIT;
                END IF;
              END LOOP;
            END IF;
            IF component_kind = 'line2' THEN
                IF cleaned IS NULL AND cardinality(unit_parts) > 0 THEN
                    RETURN array_to_string(unit_parts, ', ');
                END IF;
                cleaned := original_cleaned;
                unit_parts := ARRAY[]::text[];
            END IF;
            IF cleaned IS NULL THEN
                RETURN NULLIF(array_to_string(unit_parts, ', '), '');
            END IF;"""
    peel_block = (
        _display_unit_peel_loop_cleanup_sql(
            raw_tail_unit=raw_tail_unit,
            street_suffix_normalizer=street_suffix_normalizer,
            unit_designators=unit_designators,
            unit_prefix_code_cases=unit_prefix_code_cases,
            unit_prefix_cases=unit_prefix_cases,
            unit_value_cases=unit_value_cases,
            compound_tail=compound_tail,
            ruleset_version=ruleset_version,
        )
        if subpremise_cleanup
        else legacy_peel_block
    )
    return f"""
    CREATE OR REPLACE FUNCTION {function}(
        input_value text,
        component_kind text,
        us_style boolean
    )
    RETURNS text
    LANGUAGE plpgsql
    IMMUTABLE
    PARALLEL SAFE
    AS $function$
    DECLARE
        cleaned text;
        original_cleaned text;
        parse_value text;
        pieces text[];
        rendered_parts text[] := ARRAY[]::text[];
        unit_parts text[] := ARRAY[]::text[];
        token text;
        upper_token text;
        rendered_token text;
        rendered text;
        unit_norm text;
        tail_candidate text;
        floor_tail_match text[];
        unit_prefix text;
        unit_value text;
        unit_source_value text;
        unit_match text[];
        unit_display text;
        street_value text;
        index_value integer;
        first_alpha integer;
        suffix_position integer;
        drop_suffix_period boolean := false;{cleanup_decls}
    BEGIN{normalize_kind_sql}
        cleaned := NULLIF(btrim(regexp_replace(
            translate(
                normalize(COALESCE(input_value, ''), NFC),
                {translated_spaces},
                {translated_space_targets}
            ),
            '[[:space:]]+', ' ', 'g'
        )), '');
        cleaned := NULLIF(rtrim(cleaned, ' ,;:'), '');
        IF cleaned IS NULL THEN
            RETURN NULL;
        END IF;
        IF us_style AND component_kind IN ('line1', 'line2', 'city') THEN
            cleaned := regexp_replace(
                cleaned,
                '\\m([NS])([[:space:]]*[.][[:space:]]*|[[:space:]]+)([EW])[.]?\\M',
                '\\1\\3',
                'gi'
            );
        END IF;
        IF component_kind IN ('line1', 'line2') THEN
            IF us_style THEN
                cleaned := regexp_replace(
                    cleaned,
                    '\\mBOX\\M[[:space:]]*#[[:space:]]*([[:alnum:]])',
                    'BOX \\1',
                    'gi'
                );
            END IF;
            original_cleaned := cleaned;{peel_block}
            cleaned := btrim(regexp_replace(
                cleaned,
                '^(P[[:space:]]*[.]?[[:space:]]*O[[:space:]]*[.]?|POST[[:space:]]+OFFICE)[[:space:]]+BOX[.]?([[:space:]]*#[[:space:]]*|[[:space:]]+|$)',
                'PO Box ',
                'i'
            ));
            cleaned := NULLIF(rtrim(cleaned, ' ,;:'), '');
            IF cleaned IS NULL THEN
                RETURN NULLIF(array_to_string(unit_parts, ', '), '');
            END IF;
        END IF;
        IF component_kind = 'postal' THEN
            RETURN upper(cleaned);
        END IF;
        IF component_kind = 'state'
           AND cleaned COLLATE "und-x-icu" ~ '^[[:alpha:]]{{1,3}}$' THEN
            RETURN upper(cleaned);
        END IF;

        SELECT array_agg(part[1] ORDER BY ordinality)
          INTO pieces
          FROM regexp_matches(
                   cleaned COLLATE "und-x-icu",
                   '([[:alnum:]]+|[^[:alnum:]]+)',
                   'g'
               ) WITH ORDINALITY AS token_parts(part, ordinality);
        IF pieces IS NULL THEN
            RETURN cleaned;
        END IF;

        FOR index_value IN 1..array_length(pieces, 1) LOOP
            token := pieces[index_value];
            IF first_alpha IS NULL
               AND token COLLATE "und-x-icu" ~ '[[:alpha:]]' THEN
                first_alpha := index_value;
            END IF;
        END LOOP;
        FOR index_value IN REVERSE array_length(pieces, 1)..1 LOOP
            token := pieces[index_value];
            IF token COLLATE "und-x-icu" ~ '[[:alpha:]]'
               AND char_length(token) > 1
               AND upper(token) <> ALL(ARRAY[
                   'N', 'S', 'E', 'W', 'NE', 'NW', 'SE', 'SW'
               ]) THEN
                suffix_position := index_value;
                EXIT;
            END IF;
        END LOOP;

        FOR index_value IN 1..array_length(pieces, 1) LOOP
            token := pieces[index_value];
            IF token COLLATE "und-x-icu" !~ '[[:alnum:]]' THEN
                IF drop_suffix_period THEN
                    rendered_token := regexp_replace(
                        token,
                        '^([[:space:]]*)[.]',
                        '\\1'
                    );
                    drop_suffix_period := rendered_token = token
                                          AND btrim(token) = '';
                    token := rendered_token;
                END IF;
                rendered_parts := array_append(rendered_parts, token);
                CONTINUE;
            END IF;
            upper_token := upper(token);
            rendered_token := NULL;
            IF index_value <> suffix_position THEN
                drop_suffix_period := false;
            END IF;
            IF us_style AND component_kind IN ('line1', 'line2') THEN
                IF index_value = suffix_position THEN
                    rendered_token := CASE upper_token
                        WHEN 'ALLEE' THEN 'Alley'
                        WHEN 'ALLEY' THEN 'Alley'
                        WHEN 'ALLY' THEN 'Alley'
                        WHEN 'ALY' THEN 'Alley'
                        WHEN 'AV' THEN 'Avenue'
                        WHEN 'AVE' THEN 'Avenue'
                        WHEN 'AVEN' THEN 'Avenue'
                        WHEN 'AVENU' THEN 'Avenue'
                        WHEN 'AVENUE' THEN 'Avenue'
                        WHEN 'AVN' THEN 'Avenue'
                        WHEN 'AVNUE' THEN 'Avenue'
                        WHEN 'BLVD' THEN 'Boulevard'
                        WHEN 'BOUL' THEN 'Boulevard'
                        WHEN 'BOULEVARD' THEN 'Boulevard'
                        WHEN 'BOULV' THEN 'Boulevard'
                        WHEN 'CEN' THEN 'Center'
                        WHEN 'CENT' THEN 'Center'
                        WHEN 'CENTER' THEN 'Center'
                        WHEN 'CENTR' THEN 'Center'
                        WHEN 'CENTRE' THEN 'Center'
                        WHEN 'CIR' THEN 'Circle'
                        WHEN 'CIRC' THEN 'Circle'
                        WHEN 'CIRCL' THEN 'Circle'
                        WHEN 'CIRCLE' THEN 'Circle'
                        WHEN 'CNTER' THEN 'Center'
                        WHEN 'CNTR' THEN 'Center'
                        WHEN 'COURT' THEN 'Court'
                        WHEN 'CRCL' THEN 'Circle'
                        WHEN 'CRCLE' THEN 'Circle'
                        WHEN 'CT' THEN 'Court'
                        WHEN 'CTR' THEN 'Center'
                        WHEN 'DR' THEN 'Drive'
                        WHEN 'DRIV' THEN 'Drive'
                        WHEN 'DRIVE' THEN 'Drive'
                        WHEN 'DRV' THEN 'Drive'
                        WHEN 'EXP' THEN 'Expressway'
                        WHEN 'EXPR' THEN 'Expressway'
                        WHEN 'EXPRESS' THEN 'Expressway'
                        WHEN 'EXPRESSWAY' THEN 'Expressway'
                        WHEN 'EXPW' THEN 'Expressway'
                        WHEN 'EXPY' THEN 'Expressway'
                        WHEN 'FREEWAY' THEN 'Freeway'
                        WHEN 'FREEWY' THEN 'Freeway'
                        WHEN 'FRWAY' THEN 'Freeway'
                        WHEN 'FRWY' THEN 'Freeway'
                        WHEN 'FWY' THEN 'Freeway'
                        WHEN 'HIGHWAY' THEN 'Highway'
                        WHEN 'HIGHWY' THEN 'Highway'
                        WHEN 'HIWAY' THEN 'Highway'
                        WHEN 'HIWY' THEN 'Highway'
                        WHEN 'HWAY' THEN 'Highway'
                        WHEN 'HWY' THEN 'Highway'
                        WHEN 'LANE' THEN 'Lane'
                        WHEN 'LN' THEN 'Lane'
                        WHEN 'PARKWAY' THEN 'Parkway'
                        WHEN 'PARKWAYS' THEN 'Parkway'
                        WHEN 'PARKWY' THEN 'Parkway'
                        WHEN 'PKWAY' THEN 'Parkway'
                        WHEN 'PKWY' THEN 'Parkway'
                        WHEN 'PKWYS' THEN 'Parkway'
                        WHEN 'PKY' THEN 'Parkway'
                        WHEN 'PL' THEN 'Place'
                        WHEN 'PLACE' THEN 'Place'
                        WHEN 'PLAZA' THEN 'Plaza'
                        WHEN 'PLZ' THEN 'Plaza'
                        WHEN 'PLZA' THEN 'Plaza'
                        WHEN 'RD' THEN 'Road'
                        WHEN 'ROAD' THEN 'Road'
                        WHEN 'ROUTE' THEN 'Route'
                        WHEN 'RT' THEN 'Route'
                        WHEN 'RTE' THEN 'Route'
                        WHEN 'SQ' THEN 'Square'
                        WHEN 'SQR' THEN 'Square'
                        WHEN 'SQRE' THEN 'Square'
                        WHEN 'SQU' THEN 'Square'
                        WHEN 'SQUARE' THEN 'Square'
                        WHEN 'ST' THEN 'Street'
                        WHEN 'STR' THEN 'Street'
                        WHEN 'STREET' THEN 'Street'
                        WHEN 'STRT' THEN 'Street'
                        WHEN 'TER' THEN 'Terrace'
                        WHEN 'TERR' THEN 'Terrace'
                        WHEN 'TERRACE' THEN 'Terrace'
                        WHEN 'TPKE' THEN 'Turnpike'
                        WHEN 'TRAIL' THEN 'Trail'
                        WHEN 'TRAILS' THEN 'Trail'
                        WHEN 'TRL' THEN 'Trail'
                        WHEN 'TRLS' THEN 'Trail'
                        WHEN 'TRNPK' THEN 'Turnpike'
                        WHEN 'TURNPIKE' THEN 'Turnpike'
                        WHEN 'TURNPK' THEN 'Turnpike'
                        WHEN 'WAY' THEN 'Way'
                        WHEN 'WY' THEN 'Way'
                        ELSE NULL
                    END;
                    drop_suffix_period := rendered_token IS NOT NULL;
                END IF;
                IF rendered_token IS NULL
                   AND upper_token = ANY(ARRAY[
                       'N', 'S', 'E', 'W', 'NE', 'NW', 'SE', 'SW'
                   ])
                   AND (
                       index_value = first_alpha
                       OR (
                           suffix_position IS NOT NULL
                           AND index_value > suffix_position
                       )
                   ) THEN
                    rendered_token := CASE upper_token
                        WHEN 'N' THEN 'North'
                        WHEN 'S' THEN 'South'
                        WHEN 'E' THEN 'East'
                        WHEN 'W' THEN 'West'
                        ELSE upper_token
                    END;
                    drop_suffix_period := rendered_token IS NOT NULL;
                END IF;
            ELSIF us_style
                  AND component_kind = 'city'
                  AND index_value = first_alpha THEN
                rendered_token := CASE upper_token
                    WHEN 'N' THEN 'North'
                    WHEN 'S' THEN 'South'
                    WHEN 'E' THEN 'East'
                    WHEN 'W' THEN 'West'
                    WHEN 'NE' THEN 'NE'
                    WHEN 'NW' THEN 'NW'
                    WHEN 'SE' THEN 'SE'
                    WHEN 'SW' THEN 'SW'
                    WHEN 'FT' THEN 'Fort'
                    WHEN 'MT' THEN 'Mount'
                    ELSE NULL
                END;
                drop_suffix_period := rendered_token IS NOT NULL;
            END IF;
            IF rendered_token IS NULL THEN
                rendered_token := CASE
                    WHEN token ~* '^[0-9]+(ST|ND|RD|TH)$'
                    THEN substring(upper_token FROM 1 FOR char_length(token) - 2)
                         || lower(right(upper_token, 2))
                    WHEN token COLLATE "und-x-icu" ~ '[[:digit:]]'
                         AND token COLLATE "und-x-icu" ~ '[[:alpha:]]'
                    THEN upper_token
                    WHEN upper_token = ANY(ARRAY[
                        'APO', 'CMR', 'CR', 'DPO', 'FM', 'FPO', 'HC', 'I',
                        'PMB', 'PO', 'PSC', {"'RM', " if ruleset_version >= 9 else ""}'RR', 'SH', 'SR', 'US'
                    ])
                    THEN upper_token
                    WHEN token ~ '^[A-Z][a-z]+([A-Z][a-z]+)*$'
                    THEN token
                    ELSE initcap(lower(token COLLATE "und-x-icu"))
                END;
            END IF;
            rendered_parts := array_append(rendered_parts, rendered_token);
        END LOOP;

        rendered := array_to_string(rendered_parts, '');
        IF component_kind = 'line1' AND cardinality(unit_parts) > 0 THEN
            unit_display := array_to_string(unit_parts, ', ');
            rendered := CASE
                WHEN COALESCE(rtrim(rendered, ' ,;:'), '') = '' THEN unit_display
                ELSE rtrim(rendered, ' ,;:') || ', ' || unit_display
            END;
        END IF;
        RETURN rendered;
    END
    $function$;
    """


def _formatted_address_v9_guards_sql() -> tuple[str, str, str]:
    """Return V9 split-route RM and ``#`` guard declarations, setup SQL, and CASE branch."""
    fold_from, fold_to = fold_translate_args_sql(ruleset_version=9)
    route_pat_sql = sql_literal(_ROUTE_HASH_CANON_SQL_PAT)
    directionals_in = sql_in_list(set(PUB28_DIRECTIONAL_MAP))
    rm_can_peel_sql = _route_hash_can_peel_sql("f1_rm_pre", "f1_rm_toks", directionals_in=directionals_in)
    compound_rm_sql = _compound_route_slash_sql("f1_rm_pre", "f1_rm_toks")
    route_can_peel_sql = _route_hash_can_peel_sql("f1_fold", "f1_toks", directionals_in=directionals_in)
    decls_sql = (
        "\n        allow_line2_hash boolean := true;"
        "\n        f1_fold text;"
        "\n        f1_toks text[];"
        "\n        f1_rm_pre text;"
        "\n        f1_rm_toks text[];"
        "\n        f2_fold text;"
        "\n        l2_lead_sep text;"
        "\n        f2_after_sep text;"
    )
    setup_sql = (
        f"strip_containers := false;\n"
        f"            f1_fold := translate(COALESCE(first_line, ''), {fold_from}, {fold_to});\n"
        f"            f2_fold := btrim(translate(COALESCE(second_line, ''), {fold_from}, {fold_to}), E' \\t\\r\\n\\f' || chr(11));\n"
        f"            l2_lead_sep := CASE WHEN left(f2_fold, 1) IN ('/', '&') THEN left(f2_fold, 1) ELSE '' END;\n"
        f"            f2_after_sep := CASE WHEN l2_lead_sep <> '' THEN ltrim(substring(f2_fold FROM 2), E' \\t\\r\\n\\f' || chr(11)) ELSE f2_fold END;\n"
        f"            f1_rm_pre := f1_fold || l2_lead_sep;\n"
        f"            f1_rm_toks := array_remove(regexp_split_to_array(f1_rm_pre, '[^a-z0-9]+'), '');\n"
        f"            allow_line2_rm := NOT (NOT ({rm_can_peel_sql}) AND f2_after_sep ~ '^rm(\\.?[-:/#\\s0-9]|$)');\n"
        f"            allow_line2_hash := NOT (l2_lead_sep <> '' AND {compound_rm_sql});\n"
        f"            IF allow_line2_hash AND f1_fold ~ {route_pat_sql} THEN\n"
        f"                f1_fold := regexp_replace(f1_fold, {route_pat_sql}, '\\1');\n"
        f"                f1_toks := array_remove(regexp_split_to_array(f1_fold, '[^a-z0-9]+'), '');\n"
        f"                allow_line2_hash := ({route_can_peel_sql});\n"
        f"            END IF;"
    )
    case_sql = (
        "\n                WHEN NOT allow_line2_rm AND NOT allow_line2_hash THEN 'line2_no_rm_hash'"
        "\n                WHEN NOT allow_line2_rm THEN 'line2_no_rm'"
        "\n                WHEN NOT allow_line2_hash THEN 'line2_no_hash'"
    )
    return decls_sql, setup_sql, case_sql


def _formatted_address_function_sql(
    schema: str,
    *,
    compound_units: bool = True,
    subpremise_cleanup: bool = True,
    ruleset_version: int = 9,
) -> str:
    humanizer = f"{_q(schema)}.{_q('addr_humanize_component_v2')}"
    function = f"{_q(schema)}.{_q('addr_formatted_address_v2')}"
    street_normalizer = f"{_q(schema)}.{_q('addr_street_norm_v1')}"
    unit_normalizer = f"{_q(schema)}.{_q('addr_unit_norm_v1')}"
    space_codepoints = _DISPLAY_SPACE_CODEPOINTS_V9 if ruleset_version >= 9 else _DISPLAY_SPACE_CODEPOINTS
    translated_spaces = " || ".join(f"chr({codepoint})" for codepoint in space_codepoints)
    translated_space_targets = "'" + (" " * len(space_codepoints)) + "'"
    v9_decls_sql, v9_setup_sql, no_hash_branch_sql = (
        _formatted_address_v9_guards_sql()
        if ruleset_version >= 9
        else ("", "", "\n                WHEN NOT allow_line2_rm THEN 'line2_no_rm'")
    )
    cleanup_decls = (
        """
        combined_unit text;
        combined_street text;
        strip_containers boolean := false;
        keep_line2_all boolean := false;
        allow_line2_rm boolean := true;"""
        + v9_decls_sql
        if subpremise_cleanup
        else ""
    )
    strip_containers_sql = (
        v9_setup_sql
        if ruleset_version >= 9
        else """strip_containers := (
                combined_unit LIKE 'ste%'
                OR combined_unit LIKE 'unit%'
                OR combined_unit LIKE 'apt%'
            );"""
    )
    line_render_sql = (
        f"""
        IF us_style THEN
            combined_unit := COALESCE({unit_normalizer}(first_line, second_line), '');
            combined_street := COALESCE({street_normalizer}(first_line, second_line), '');
            {strip_containers_sql}
            keep_line2_all := (combined_street = '' OR combined_street LIKE 'pobox%');
        END IF;
        line_one := {humanizer}(
            first_line,
            CASE WHEN strip_containers THEN 'line1_no_container' ELSE 'line1' END,
            us_style
        );
        line_two := {humanizer}(
            second_line,
            CASE
                WHEN keep_line2_all THEN 'line2_streetless'
                WHEN strip_containers THEN 'line2_no_container'{no_hash_branch_sql}
                ELSE 'line2'
            END,
            us_style
        );"""
        if subpremise_cleanup
        else f"""
        line_one := {humanizer}(first_line, 'line1', us_style);
        line_two := {humanizer}(second_line, 'line2', us_style);"""
    )
    postal_format_sql = (
        """
        IF us_style AND postal_value ~ '^[0-9]{9}$' THEN
            postal_value := substring(postal_value FROM 1 FOR 5);
        ELSIF us_style AND postal_value ~ '^[0-9]{5}[- ][0-9]{4}$' THEN
            postal_value := substring(postal_value FROM 1 FOR 5);
        END IF;"""
        if subpremise_cleanup
        else """
        IF us_style AND postal_value ~ '^[0-9]{9}$' THEN
            postal_value := substring(postal_value FROM 1 FOR 5)
                            || '-' || substring(postal_value FROM 6 FOR 4);
        ELSIF us_style AND postal_value ~ '^[0-9]{5}[- ][0-9]{4}$' THEN
            postal_value := substring(postal_value FROM 1 FOR 5)
                            || '-' || substring(postal_value FROM 7 FOR 4);
        END IF;"""
    )
    return f"""
    CREATE OR REPLACE FUNCTION {function}(
        first_line text,
        second_line text,
        city_name text,
        state_name text,
        postal_code text,
        country_code text
    )
    RETURNS text
    LANGUAGE plpgsql
    IMMUTABLE
    PARALLEL SAFE
    AS $function$
    DECLARE
        country_value text;
        country_key text;
        us_style boolean;
        line_one text;
        line_two text;
        city_value text;
        state_value text;
        postal_value text;
        locality_value text;
        displayed_country text;
        rendered text;
        suffix_start integer;{cleanup_decls}
    BEGIN
        country_value := NULLIF(btrim(regexp_replace(
            translate(
                normalize(COALESCE(country_code, ''), NFC),
                {translated_spaces},
                {translated_space_targets}
            ),
            '[[:space:]]+', ' ', 'g'
        )), '');
        country_key := regexp_replace(
            upper(COALESCE(country_value, '')),
            '[^A-Z]', '', 'g'
        );
        us_style := country_value IS NULL OR country_key = ANY(ARRAY[
            'US', 'USA', 'UNITEDSTATES', 'UNITEDSTATESOFAMERICA'
        ]);
{line_render_sql}
        city_value := {humanizer}(city_name, 'city', us_style);
        state_value := {humanizer}(state_name, 'state', us_style);
        postal_value := {humanizer}(postal_code, 'postal', us_style);{postal_format_sql}

        IF line_one IS NOT NULL AND line_two IS NOT NULL THEN
            suffix_start := char_length(line_one) - char_length(line_two);
            IF lower(line_one) = lower(line_two) THEN
                line_two := NULL;
            ELSIF {"true" if compound_units else "false"}
                  AND (substring(line_one FROM greatest(strpos(line_one, ', '), 1)) ~ '[/&]' OR line_two ~ '[/&]') THEN
                IF lower(btrim(first_line)) = lower(btrim(second_line))
                   OR strpos(
                       ', ' || regexp_replace(lower(line_one), ' *([/&]) *', '\\1', 'g') || ', ',
                       ', ' || regexp_replace(lower(line_two), ' *([/&]) *', '\\1', 'g') || ', '
                   ) > 0 THEN
                    line_two := NULL;
                END IF;
            ELSIF (
                   suffix_start > 0
                   AND lower(right(line_one, char_length(line_two))) = lower(line_two)
                   AND substring(line_one FROM suffix_start FOR 1) IN (' ', ',', ';')
               )
               OR (
                   NULLIF({unit_normalizer}(first_line, NULL::text), '') IS NOT NULL
                   AND {unit_normalizer}(first_line, NULL::text)
                       = {unit_normalizer}(second_line, NULL::text)
                   AND {street_normalizer}(first_line, NULL::text) IS NOT NULL
                   AND {street_normalizer}(first_line, NULL::text)
                       = {street_normalizer}(second_line, NULL::text)
               )
               OR (
                   NULLIF({unit_normalizer}(first_line, NULL::text), '') IS NOT NULL
                   AND {unit_normalizer}(first_line, NULL::text)
                       = {unit_normalizer}(first_line, second_line)
                   AND {street_normalizer}(first_line, NULL::text) IS NOT NULL
                   AND {street_normalizer}(first_line, NULL::text)
                       = {street_normalizer}(first_line, second_line)
               ) THEN
                line_two := NULL;
            END IF;
        END IF;

        locality_value := NULLIF(concat_ws(
            ', ',
            city_value,
            NULLIF(concat_ws(' ', state_value, postal_value), '')
        ), '');
        IF NOT us_style THEN
            IF country_value COLLATE "und-x-icu"
               ~ '^[[:alpha:]]{{1,3}}$' THEN
                displayed_country := upper(country_value);
            ELSE
                displayed_country := {humanizer}(
                    country_value,
                    'country',
                    false
                );
            END IF;
        END IF;
        rendered := NULLIF(concat_ws(
            ', ',
            line_one,
            line_two,
            locality_value,
            displayed_country
        ), '');
        IF rendered IS NULL THEN
            RETURN NULL;
        END IF;
        rendered := normalize(rendered, NFC);
        IF char_length(rendered) > 1024 THEN
            RETURN NULLIF(rtrim(
                substring(rendered FROM 1 FOR 1024),
                E' \t\n\r,;'
            ), '');
        END IF;
        RETURN rendered;
    END
    $function$;
    """


def upgrade() -> None:
    schema = _schema()
    op.execute(_humanize_component_function_sql(schema))
    op.execute(_formatted_address_function_sql(schema))


def downgrade() -> None:
    schema = _schema()
    op.execute(
        f"DROP FUNCTION IF EXISTS {_q(schema)}.{_q('addr_formatted_address_v2')}(text, text, text, text, text, text);"
    )
    op.execute(f"DROP FUNCTION IF EXISTS {_q(schema)}.{_q('addr_humanize_component_v2')}(text, text, boolean);")
