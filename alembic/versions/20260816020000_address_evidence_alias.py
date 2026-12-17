# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Add reviewed evidence-gated address aliases.

Revision ID: 20260816020000_address_evidence_alias
Revises: 20260816010000_provider_directory_terminal_publication_guard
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
from process.ext.address_pub28 import (
    PUB28_DIRECTIONAL_MAP,
    PUB28_STREET_SUFFIX_MAP,
    PUB28_UNIT_DESIGNATOR_MAP,
)

revision = "20260816020000_address_evidence_alias"
down_revision = "20260816010000_provider_directory_terminal_publication_guard"
branch_labels = None
depends_on = None


_EVIDENCE_KIND = "evidence_gated_address_match_v1"
_NUMERIC_KIND = "numeric_grid_direction_v1"
_MATCH_RULES = (
    "candidate_confirmed_bare_unit",
    "unit_designator_punctuation",
    "candidate_confirmed_spaced_unit",
    "unit_designator_synonym",
    "direction_relocation",
    "missing_directional",
    "terminal_suffix_omission",
)


def _schema() -> str:
    return os.getenv("DB_SCHEMA") or os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"


def _q(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _ql(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


_LATIN1_FOLD_FROM = "'ÀÁÂÃÄÅÇÈÉÊËÌÍÎÏÑÒÓÔÕÖÙÚÛÜÝàáâãäåçèéêëìíîïñòóôõöùúûüýÿ'"
_LATIN1_FOLD_TO = "'aaaaaaceeeeiiiinooooouuuuyaaaaaaceeeeiiiinooooouuuuyy'"
_EVIDENCE_SPACE_FROM = (
    "chr(160) || chr(8239) || chr(8201) || chr(8202) || chr(8199) || chr(8198) || chr(8197) "
    "|| chr(8196) || chr(8195) || chr(8194) || chr(8193) || chr(8192) || chr(8200) || chr(5760) "
    "|| chr(8287) || chr(12288) || chr(8232) || chr(8233) || chr(133)"
)
_EVIDENCE_DASH_FROM = (
    "chr(8208) || chr(8209) || chr(8210) || chr(8211) || chr(8212) || chr(8213) || chr(8722) "
    f"|| chr(65112) || chr(65123) || chr(65293) || {_EVIDENCE_SPACE_FROM}"
)
_EVIDENCE_DASH_TO = "'----------                   '"


def _route_guard_sql_fragments(*, is_v2: bool) -> dict[str, str]:
    """Return V2 PL/pgSQL route-prefix guard declarations and bare/spaced-unit rejection fragments."""
    if not is_v2:
        return {"decls": "", "bare": "", "spaced": ""}
    fold_from, fold_to = fold_translate_args_sql(ruleset_version=9)
    route_pat_sql = sql_literal(_ROUTE_HASH_CANON_SQL_PAT)
    compound_slash_sql = _compound_route_slash_sql("route_pre", "route_toks")
    route_can_peel_sql = _route_hash_can_peel_sql(
        "route_pre", "route_toks", directionals_in=sql_in_list(set(PUB28_DIRECTIONAL_MAP))
    )
    decls_sql = "\n        route_pre text;\n        route_toks text[];"
    bare_sql = f"""
                    route_pre := rtrim(translate(COALESCE(base_first, ''), {fold_from}, {fold_to}), E' \\t\\n\\r\\x0b\\x0c,#');
                    route_toks := array_remove(regexp_split_to_array(route_pre, '[^a-z0-9]+'), '');
                    CONTINUE WHEN {compound_slash_sql};
                    IF route_pre ~ {route_pat_sql} THEN
                        route_pre := regexp_replace(route_pre, {route_pat_sql}, '\\1');
                        route_toks := array_remove(regexp_split_to_array(route_pre, '[^a-z0-9]+'), '');
                        CONTINUE WHEN NOT ({route_can_peel_sql});
                    END IF;"""
    spaced_sql = f"""
            IF bare_value IS NOT NULL THEN
                route_pre := rtrim(translate(COALESCE(source_first_line, ''), {fold_from}, {fold_to}), E' \\t\\n\\r\\x0b\\x0c,#');
                route_toks := array_remove(regexp_split_to_array(route_pre, '[^a-z0-9]+'), '');
                IF {compound_slash_sql} THEN
                    bare_value := NULL;
                ELSIF route_pre ~ {route_pat_sql} THEN
                    route_pre := regexp_replace(route_pre, {route_pat_sql}, '\\1');
                    route_toks := array_remove(regexp_split_to_array(route_pre, '[^a-z0-9]+'), '');
                    IF NOT ({route_can_peel_sql}) THEN
                        bare_value := NULL;
                    END IF;
                END IF;
            END IF;"""
    return {"decls": decls_sql, "bare": bare_sql, "spaced": spaced_sql}


def _evidence_match_function_sql(schema: str, *, match_ruleset_version: int = 1) -> str:
    qschema = _q(schema)
    is_v2 = match_ruleset_version >= 2
    unit_prefixes = ", ".join(
        _ql(value)
        for value in sorted(
            set(PUB28_UNIT_DESIGNATOR_MAP.values()),
            key=lambda value: (-len(value), value),
        )
    )
    unit_designators = "|".join(
        re.escape(value) for value in sorted(PUB28_UNIT_DESIGNATOR_MAP, key=len, reverse=True)
    ).replace("'", "''")
    route_marker_values = ", ".join(
        _ql(value)
        for value in sorted(
            {token for token, normalized in PUB28_STREET_SUFFIX_MAP.items() if normalized == "hwy"}
            | (
                {"route", "rte", "rt", "interstate", "ih", "us", "sr", "sh", "cr", "i", "fm", "rm"}
                if is_v2
                else {"route", "rte", "interstate", "us", "sr", "sh", "cr", "i", "fm"}
            )
        )
    )
    punctuation_pattern_decl = (
        f"punctuation_ws constant text := E' \\t\\n\\r\\f' || chr(11) || {_EVIDENCE_SPACE_FROM};\n"
        f"        punctuation_pattern constant text :=\n"
        f"            '\\m({unit_designators})\\M[' || punctuation_ws || ']*:[' || punctuation_ws || ']*';"
        if is_v2
        else f"punctuation_pattern constant text :=\n            '\\m({unit_designators})\\M\\s*:\\s*';"
    )
    geo_guard_sql = (
        f"""
        IF {qschema}.addr_country_code_v1(source_country)
             IS DISTINCT FROM {qschema}.addr_country_code_v1(target_country)
          OR {qschema}.addr_state_code_v1(source_state) IS NULL
          OR {qschema}.addr_state_code_v1(source_state)
             IS DISTINCT FROM {qschema}.addr_state_code_v1(target_state)
          OR {qschema}.addr_zip5_norm_v1(source_postal) IS NULL
          OR {qschema}.addr_zip5_norm_v1(source_postal)
             IS DISTINCT FROM {qschema}.addr_zip5_norm_v1(target_postal) THEN
            RETURN;
        END IF;"""
        if is_v2
        else ""
    )
    pmb_guard_sql = (
        """
        IF source_unit ~ '(^|~)pmb' OR target_unit ~ '(^|~)pmb' THEN
            RETURN;
        END IF;"""
        if is_v2
        else ""
    )
    no_tilde_target_sql = "\n          AND strpos(target_unit, '~') = 0" if is_v2 else ""
    explicit_unit_sql = (
        ""
        if is_v2
        else f"""
          AND (
                strpos(target_text, '#') > 0
                OR EXISTS (
                    SELECT 1
                    FROM regexp_split_to_table(target_text, '[^a-z0-9#]+') AS token(value)
                    WHERE {qschema}.addr_unit_prefix_v1(token.value) IS NOT NULL
                )
          )"""
    )
    no_tilde_both_sql = (
        "\n          AND strpos(source_unit, '~') = 0\n          AND strpos(target_unit, '~') = 0" if is_v2 else ""
    )
    target_prefix_check = "target_prefix IN ('ste', 'unit', 'apt')" if is_v2 else "target_prefix IS NOT NULL"
    rm_rank_sql = "" if is_v2 else "\n                    WHEN 'rm' THEN 4"
    folded_first_expr = (
        f"translate(COALESCE(source_first_line, ''), {_LATIN1_FOLD_FROM}, {_LATIN1_FOLD_TO})"
        if is_v2
        else "COALESCE(source_first_line, '')"
    )
    folded_second_expr = (
        f"translate(COALESCE(source_second_line, ''), {_LATIN1_FOLD_FROM}, {_LATIN1_FOLD_TO})"
        if is_v2
        else "COALESCE(source_second_line, '')"
    )
    route_guards_by_name = _route_guard_sql_fragments(is_v2=is_v2)
    bare_tail_sql = (
        f"""                    prev_tok_end := regexp_instr(
                        folded_first,
                        '[a-z0-9]+',
                        1,
                        base_end,
                        1,
                        'i'
                    );
                    cur_tok_start := regexp_instr(
                        folded_first,
                        '[a-z0-9]+',
                        1,
                        base_end + 1,
                        0,
                        'i'
                    );
                    gap_before := translate(
                        substring(
                            folded_first
                            FROM prev_tok_end FOR GREATEST(0, cur_tok_start - prev_tok_end)
                        ),
                        {_EVIDENCE_DASH_FROM},
                        {_EVIDENCE_DASH_TO}
                    );
                    CONTINUE WHEN gap_before ~ '[&/+-]';
                    CONTINUE WHEN translate(substring(folded_first FROM prev_tok_end), {_EVIDENCE_DASH_FROM}, {_EVIDENCE_DASH_TO}) ~ '[^\\x00-\\x7f]';
                    IF tail_size = 1 THEN
                        bare_value := tail_tokens[1];
                    ELSE
                        cur_tok_end := regexp_instr(
                            folded_first,
                            '[a-z0-9]+',
                            1,
                            base_end + 1,
                            1,
                            'i'
                        );
                        next_tok_start := regexp_instr(
                            folded_first,
                            '[a-z0-9]+',
                            1,
                            base_end + 2,
                            0,
                            'i'
                        );
                        gap_between := translate(
                            substring(
                                folded_first
                                FROM cur_tok_end FOR GREATEST(0, next_tok_start - cur_tok_end)
                            ),
                            {_EVIDENCE_DASH_FROM},
                            {_EVIDENCE_DASH_TO}
                        );
                        IF gap_between ~ '^\\s+$' THEN
                            CONTINUE WHEN tail_tokens[1] ~ '^[0-9]+$' AND tail_tokens[2] ~ '^[0-9]+$';
                            bare_value := tail_tokens[1] || tail_tokens[2];
                        ELSIF gap_between ~ '^\\s*-\\s*$' THEN
                            bare_value := tail_tokens[1] || '-' || tail_tokens[2];
                        ELSE
                            CONTINUE;
                        END IF;
                    END IF;
                    base_first := rtrim(
                        left(
                            folded_first,
                            cur_tok_start - 1
                        ),
                        ' ,'
                    );{route_guards_by_name["bare"]}"""
        if is_v2
        else """                    base_first := rtrim(
                        left(
                            COALESCE(source_first_line, ''),
                            regexp_instr(
                                COALESCE(source_first_line, ''),
                                '[a-z0-9]+',
                                1,
                                base_end + 1,
                                0,
                                'i'
                            ) - 1
                        ),
                        ' ,'
                    );
                    bare_value := array_to_string(tail_tokens, '');"""
    )
    spaced_second_sql = (
        f"""            bare_value := NULL;
            IF {target_prefix_check}
              AND translate(folded_second, {_EVIDENCE_DASH_FROM}, {_EVIDENCE_DASH_TO}) !~ '[^\\x00-\\x7f]'
              AND folded_second !~ '[&/,]'
              AND cardinality(second_tokens) BETWEEN 1 AND 2
              AND NOT EXISTS (
                    SELECT 1
                    FROM unnest(second_tokens) AS token(value)
                    WHERE {qschema}.addr_street_token_is_directional_v1(token.value)
                       OR {qschema}.addr_street_token_is_suffix_v1(token.value)
              ) THEN
                IF cardinality(second_tokens) = 1 THEN
                    bare_value := second_tokens[1];
                ELSE
                    cur_tok_end := regexp_instr(
                        folded_second,
                        '[a-z0-9]+',
                        1,
                        1,
                        1,
                        'i'
                    );
                    next_tok_start := regexp_instr(
                        folded_second,
                        '[a-z0-9]+',
                        1,
                        2,
                        0,
                        'i'
                    );
                    gap_between := translate(
                        substring(
                            folded_second
                            FROM cur_tok_end FOR GREATEST(0, next_tok_start - cur_tok_end)
                        ),
                        {_EVIDENCE_DASH_FROM},
                        {_EVIDENCE_DASH_TO}
                    );
                    IF gap_between ~ '^\\s+$' THEN
                        IF NOT (second_tokens[1] ~ '^[0-9]+$' AND second_tokens[2] ~ '^[0-9]+$') THEN
                            bare_value := second_tokens[1] || second_tokens[2];
                        END IF;
                    ELSIF gap_between ~ '^\\s*-\\s*$' THEN
                        bare_value := second_tokens[1] || '-' || second_tokens[2];
                    END IF;
                END IF;
            END IF;{route_guards_by_name["spaced"]}
            IF bare_value IS NOT NULL
              AND {qschema}.addr_unit_norm_v1(
                    source_first_line,
                    target_prefix || ' ' || bare_value
                  ) = target_unit THEN"""
        if is_v2
        else f"""            target_value := substring(target_unit FROM length(target_prefix) + 1);
            IF target_prefix IS NOT NULL
              AND cardinality(second_tokens) BETWEEN 1 AND 2
              AND target_value = array_to_string(second_tokens, '')
              AND NOT EXISTS (
                    SELECT 1
                    FROM unnest(second_tokens) AS token(value)
                    WHERE {qschema}.addr_street_token_is_directional_v1(token.value)
                       OR {qschema}.addr_street_token_is_suffix_v1(token.value)
              ) THEN"""
    )
    return rf"""
    CREATE OR REPLACE FUNCTION {qschema}.addr_evidence_alias_match_v1(
        source_first_line text,
        source_second_line text,
        source_city text,
        source_state text,
        source_postal text,
        source_country text,
        target_first_line text,
        target_second_line text,
        target_city text,
        target_state text,
        target_postal text,
        target_country text,
        target_address_key uuid
    )
    RETURNS TABLE(
        match_rule text,
        effective_source_first_line text,
        street_relation text
    )
    LANGUAGE plpgsql
    IMMUTABLE
    PARALLEL SAFE
    AS $function$
    DECLARE
        source_unit text := {qschema}.addr_unit_norm_v1(
            source_first_line, source_second_line
        );
        target_unit text := {qschema}.addr_unit_norm_v1(
            target_first_line, target_second_line
        );
        source_street text := {qschema}.addr_street_norm_v1(
            source_first_line, source_second_line
        );
        target_street text := {qschema}.addr_street_norm_v1(
            target_first_line, target_second_line
        );
        source_direction text := {qschema}.addr_street_direction_token_v1(
            source_first_line, source_second_line
        );
        target_direction text := {qschema}.addr_street_direction_token_v1(
            target_first_line, target_second_line
        );
        source_suffix text := {qschema}.addr_street_suffix_token_v1(
            source_first_line, source_second_line
        );
        target_suffix text := {qschema}.addr_street_suffix_token_v1(
            target_first_line, target_second_line
        );
        relation text;
        source_tokens text[];
        second_tokens text[];
        tail_tokens text[];
        tail_size integer;
        base_end integer;
        base_first text;
        bare_value text;
        prev_tok_end integer;
        cur_tok_start integer;
        cur_tok_end integer;
        next_tok_start integer;
        gap_before text;
        gap_between text;
        target_prefix text;
        source_prefix text;
        candidate_prefix text;
        target_value text;
        source_value text;
        source_rank integer;
        target_rank integer;
        target_text text := lower(
            COALESCE(target_first_line, '') || ' ' ||
            COALESCE(target_second_line, '')
        );
        alternate_first text;
        alternate_second text;
        folded_first text := {folded_first_expr};
        folded_second text := {folded_second_expr};
        prefixes constant text[] := ARRAY[{unit_prefixes}];
        route_markers constant text[] := ARRAY[{route_marker_values}];{route_guards_by_name["decls"]}
        {punctuation_pattern_decl}
    BEGIN{geo_guard_sql}{pmb_guard_sql}
        IF source_street = target_street THEN
            relation := 'same_street';
        ELSIF source_direction IS NOT NULL
          AND source_direction = target_direction
          AND {qschema}.addr_street_directionless_norm_v1(
                source_first_line, source_second_line
              ) = {qschema}.addr_street_directionless_norm_v1(
                target_first_line, target_second_line
              ) THEN
            relation := 'direction_relocation';
        ELSIF source_direction IS NULL
          AND target_direction IS NOT NULL
          AND source_suffix IS NOT DISTINCT FROM target_suffix
          AND COALESCE(source_street, '') ~ '^[0-9]'
          AND COALESCE((regexp_match(lower(COALESCE(source_first_line, '')), '([a-z0-9]+)'))[1], '') ~ '^[0-9]+[a-z]?$'
          AND {qschema}.addr_street_directionless_norm_v1(
                source_first_line, source_second_line
              ) = {qschema}.addr_street_directionless_norm_v1(
                target_first_line, target_second_line
              ) THEN
            relation := 'missing_directional';
        ELSIF (source_suffix IS NULL) <> (target_suffix IS NULL)
          AND source_direction IS NOT DISTINCT FROM target_direction
          AND {qschema}.addr_street_suffixless_norm_v1(
                source_first_line, source_second_line
              ) = {qschema}.addr_street_suffixless_norm_v1(
                target_first_line, target_second_line
              ) THEN
            relation := 'terminal_suffix_omission';
        END IF;

        IF COALESCE(trim(source_second_line), '') = ''
          AND source_unit = ''
          AND target_unit <> ''{no_tilde_target_sql}{explicit_unit_sql} THEN
            SELECT array_agg(lower(hit.part[1]) ORDER BY hit.ord)
              INTO source_tokens
              FROM regexp_matches(
                    folded_first,
                    '([a-z0-9]+)',
                    'gi'
                   ) WITH ORDINALITY AS hit(part, ord);
            target_prefix := NULL;
            FOREACH candidate_prefix IN ARRAY prefixes LOOP
                IF length(target_unit) > length(candidate_prefix)
                  AND left(target_unit, length(candidate_prefix)) = candidate_prefix THEN
                    target_prefix := candidate_prefix;
                    EXIT;
                END IF;
            END LOOP;
            IF {target_prefix_check} THEN
                FOR tail_size IN 1..2 LOOP
                    base_end := cardinality(source_tokens) - tail_size;
                    CONTINUE WHEN base_end < 2;
                    tail_tokens := source_tokens[base_end + 1:cardinality(source_tokens)];
                    CONTINUE WHEN EXISTS (
                        SELECT 1
                        FROM unnest(tail_tokens) AS token(value)
                        WHERE {qschema}.addr_street_token_is_directional_v1(token.value)
                           OR {qschema}.addr_street_token_is_suffix_v1(token.value)
                    );
                    CONTINUE WHEN source_tokens[base_end] = ANY(route_markers)
                        OR (
                            source_tokens[base_end] = 's'
                            AND source_tokens[base_end - 1] = 'u'
                        )
                        OR (
                            source_tokens[base_end] IN ('road', 'rd')
                            AND source_tokens[base_end - 1] IN ('county', 'state', 'market', 'country')
                        )
                        OR (
                            source_tokens[base_end] IN ('no', 'number')
                            AND source_tokens[base_end - 1] = ANY(route_markers)
                        )
                        OR (
                            source_tokens[base_end] = 'loop'
                            AND (
                                base_end = 2
                                OR {qschema}.addr_street_token_is_directional_v1(
                                    source_tokens[base_end - 1]
                                )
                                OR source_tokens[base_end - 1] IN ('business', 'state')
                            )
                        );
{bare_tail_sql}
                    CONTINUE WHEN {qschema}.addr_unit_norm_v1(
                        base_first,
                        target_prefix || ' ' || bare_value
                    ) <> target_unit;
                    IF {qschema}.addr_street_norm_v1(base_first, '') = target_street THEN
                        relation := 'same_street';
                    ELSIF {qschema}.addr_street_direction_token_v1(base_first, '')
                            IS NOT NULL
                      AND {qschema}.addr_street_direction_token_v1(base_first, '')
                            = target_direction
                      AND {qschema}.addr_street_directionless_norm_v1(base_first, '')
                            = {qschema}.addr_street_directionless_norm_v1(
                                target_first_line, target_second_line
                              ) THEN
                        relation := 'direction_relocation';
                    ELSIF {qschema}.addr_street_direction_token_v1(base_first, '') IS NULL
                      AND target_direction IS NOT NULL
                      AND {qschema}.addr_street_suffix_token_v1(base_first, '')
                            IS NOT DISTINCT FROM target_suffix
                      AND COALESCE({qschema}.addr_street_norm_v1(base_first, ''), '') ~ '^[0-9]'
                      AND COALESCE((regexp_match(lower(COALESCE(base_first, '')), '([a-z0-9]+)'))[1], '') ~ '^[0-9]+[a-z]?$'
                      AND {qschema}.addr_street_directionless_norm_v1(base_first, '')
                            = {qschema}.addr_street_directionless_norm_v1(
                                target_first_line, target_second_line
                              ) THEN
                        relation := 'missing_directional';
                    ELSIF (
                            {qschema}.addr_street_suffix_token_v1(base_first, '') IS NULL
                          ) <> (target_suffix IS NULL)
                      AND {qschema}.addr_street_direction_token_v1(base_first, '')
                            IS NOT DISTINCT FROM target_direction
                      AND {qschema}.addr_street_suffixless_norm_v1(base_first, '')
                            = {qschema}.addr_street_suffixless_norm_v1(
                                target_first_line, target_second_line
                              ) THEN
                        relation := 'terminal_suffix_omission';
                    ELSE
                        relation := NULL;
                    END IF;
                    CONTINUE WHEN relation IS NULL;
                    CONTINUE WHEN relation = 'same_street'
                      AND {qschema}.addr_key_v1(
                            base_first,
                            target_prefix || ' ' || bare_value,
                            source_city,
                            source_state,
                            source_postal,
                            source_country
                          ) IS DISTINCT FROM target_address_key;
                    match_rule := 'candidate_confirmed_bare_unit';
                    effective_source_first_line := base_first;
                    street_relation := relation;
                    RETURN NEXT;
                    RETURN;
                END LOOP;
            END IF;
        END IF;

        IF source_unit = '' THEN
            alternate_first := regexp_replace(
                COALESCE(source_first_line, ''),
                punctuation_pattern,
                '\1 ',
                'gi'
            );
            alternate_second := regexp_replace(
                COALESCE(source_second_line, ''),
                punctuation_pattern,
                '\1 ',
                'gi'
            );
            IF (alternate_first, alternate_second) IS DISTINCT FROM
               (COALESCE(source_first_line, ''), COALESCE(source_second_line, ''))
              AND {qschema}.addr_unit_norm_v1(
                    alternate_first, alternate_second
                  ) <> ''
              AND {qschema}.addr_unit_norm_v1(
                    alternate_first, alternate_second
                  ) = target_unit
              AND {qschema}.addr_key_v1(
                    alternate_first,
                    alternate_second,
                    source_city,
                    source_state,
                    source_postal,
                    source_country
                  ) = target_address_key THEN
                match_rule := 'unit_designator_punctuation';
                effective_source_first_line := alternate_first;
                street_relation := 'same_street';
                RETURN NEXT;
                RETURN;
            END IF;
        END IF;

        IF source_unit = ''
          AND target_unit <> ''{no_tilde_target_sql}
          AND COALESCE(trim(source_second_line), '') <> '' THEN
            SELECT array_agg(lower(hit.part[1]) ORDER BY hit.ord)
              INTO second_tokens
              FROM regexp_matches(
                    folded_second,
                    '([a-z0-9]+)',
                    'gi'
                   ) WITH ORDINALITY AS hit(part, ord);
            target_prefix := NULL;
            FOREACH candidate_prefix IN ARRAY prefixes LOOP
                IF length(target_unit) > length(candidate_prefix)
                  AND left(target_unit, length(candidate_prefix)) = candidate_prefix THEN
                    target_prefix := candidate_prefix;
                    EXIT;
                END IF;
            END LOOP;
{spaced_second_sql}
                IF {qschema}.addr_street_norm_v1(source_first_line, '') = target_street THEN
                    relation := 'same_street';
                ELSIF {qschema}.addr_street_direction_token_v1(source_first_line, '')
                        IS NOT NULL
                  AND {qschema}.addr_street_direction_token_v1(source_first_line, '')
                        = target_direction
                  AND {qschema}.addr_street_directionless_norm_v1(source_first_line, '')
                        = {qschema}.addr_street_directionless_norm_v1(
                            target_first_line, target_second_line
                          ) THEN
                    relation := 'direction_relocation';
                ELSIF {qschema}.addr_street_direction_token_v1(source_first_line, '') IS NULL
                  AND target_direction IS NOT NULL
                  AND {qschema}.addr_street_suffix_token_v1(source_first_line, '')
                        IS NOT DISTINCT FROM target_suffix
                  AND COALESCE({qschema}.addr_street_norm_v1(source_first_line, ''), '') ~ '^[0-9]'
                  AND COALESCE((regexp_match(lower(COALESCE(source_first_line, '')), '([a-z0-9]+)'))[1], '') ~ '^[0-9]+[a-z]?$'
                  AND {qschema}.addr_street_directionless_norm_v1(source_first_line, '')
                        = {qschema}.addr_street_directionless_norm_v1(
                            target_first_line, target_second_line
                          ) THEN
                    relation := 'missing_directional';
                ELSIF (
                        {qschema}.addr_street_suffix_token_v1(source_first_line, '') IS NULL
                      ) <> (target_suffix IS NULL)
                  AND {qschema}.addr_street_direction_token_v1(source_first_line, '')
                        IS NOT DISTINCT FROM target_direction
                  AND {qschema}.addr_street_suffixless_norm_v1(source_first_line, '')
                        = {qschema}.addr_street_suffixless_norm_v1(
                            target_first_line, target_second_line
                          ) THEN
                    relation := 'terminal_suffix_omission';
                ELSE
                    relation := NULL;
                END IF;
                IF relation IS NOT NULL THEN
                    match_rule := 'candidate_confirmed_spaced_unit';
                    effective_source_first_line := source_first_line;
                    street_relation := relation;
                    RETURN NEXT;
                    RETURN;
                END IF;
            END IF;
        END IF;

        IF relation = 'same_street'
          AND source_unit <> ''
          AND target_unit <> ''{no_tilde_both_sql}
          AND source_unit <> target_unit THEN
            source_prefix := NULL;
            FOREACH candidate_prefix IN ARRAY prefixes LOOP
                IF length(source_unit) > length(candidate_prefix)
                  AND left(source_unit, length(candidate_prefix)) = candidate_prefix THEN
                    source_prefix := candidate_prefix;
                    EXIT;
                END IF;
            END LOOP;
            target_prefix := NULL;
            FOREACH candidate_prefix IN ARRAY prefixes LOOP
                IF length(target_unit) > length(candidate_prefix)
                  AND left(target_unit, length(candidate_prefix)) = candidate_prefix THEN
                    target_prefix := candidate_prefix;
                    EXIT;
                END IF;
            END LOOP;
            IF source_prefix IS NOT NULL AND target_prefix IS NOT NULL THEN
                source_value := substring(source_unit FROM length(source_prefix) + 1);
                target_value := substring(target_unit FROM length(target_prefix) + 1);
                source_rank := CASE source_prefix
                    WHEN 'ste' THEN 0
                    WHEN 'unit' THEN 1
                    WHEN 'apt' THEN 2
                    WHEN 'ofc' THEN 3{rm_rank_sql}
                    ELSE NULL
                END;
                target_rank := CASE target_prefix
                    WHEN 'ste' THEN 0
                    WHEN 'unit' THEN 1
                    WHEN 'apt' THEN 2
                    WHEN 'ofc' THEN 3{rm_rank_sql}
                    ELSE NULL
                END;
                IF source_value = target_value
                  AND source_rank IS NOT NULL
                  AND target_rank IS NOT NULL
                  AND source_rank > target_rank THEN
                    match_rule := 'unit_designator_synonym';
                    effective_source_first_line := source_first_line;
                    street_relation := relation;
                    RETURN NEXT;
                    RETURN;
                END IF;
            END IF;
        END IF;

        IF source_unit = target_unit
          AND source_suffix IS NULL
          AND target_suffix IS NOT NULL
          AND relation = 'terminal_suffix_omission' THEN
            match_rule := 'terminal_suffix_omission';
            effective_source_first_line := source_first_line;
            street_relation := relation;
            RETURN NEXT;
            RETURN;
        END IF;
        IF source_unit = target_unit
          AND relation = 'missing_directional' THEN
            match_rule := 'missing_directional';
            effective_source_first_line := source_first_line;
            street_relation := relation;
            RETURN NEXT;
            RETURN;
        END IF;
        IF source_unit = target_unit
          AND source_direction IS NOT NULL
          AND source_direction = target_direction
          AND relation = 'direction_relocation' THEN
            match_rule := 'direction_relocation';
            effective_source_first_line := source_first_line;
            street_relation := relation;
            RETURN NEXT;
            RETURN;
        END IF;
    END;
    $function$;
    """


def _candidate_guard_sql(schema: str, *, include_evidence: bool) -> str:
    qschema = _q(schema)
    run_table = f"{qschema}.{_q('address_alias_run_v1')}"
    candidate_table = f"{qschema}.{_q('address_alias_candidate_v1')}"
    evidence_validation = ""
    evidence_old = ""
    evidence_new = ""
    if include_evidence:
        evidence_validation = rf"""
        IF TG_OP <> 'DELETE' THEN
            IF parent_kind = '{_EVIDENCE_KIND}' AND num_nonnulls(
                NEW.match_rule,
                NEW.match_classification,
                NEW.evidence_npi,
                NEW.evidence_npi_count
            ) <> 4 THEN
                RAISE EXCEPTION 'evidence address alias candidates require exact match evidence'
                    USING ERRCODE = '23514';
            END IF;
            IF parent_kind = '{_NUMERIC_KIND}' AND num_nonnulls(
                NEW.match_rule,
                NEW.match_classification,
                NEW.evidence_npi,
                NEW.evidence_npi_count
            ) <> 0 THEN
                RAISE EXCEPTION 'numeric-grid candidates cannot carry address match evidence'
                    USING ERRCODE = '23514';
            END IF;
        END IF;
        """
        evidence_old = """,
                OLD.match_rule,
                OLD.match_classification,
                OLD.evidence_npi,
                OLD.evidence_npi_count"""
        evidence_new = """,
                NEW.match_rule,
                NEW.match_classification,
                NEW.evidence_npi,
                NEW.evidence_npi_count"""
    return rf"""
    CREATE OR REPLACE FUNCTION {qschema}.addr_alias_candidate_guard_v1()
    RETURNS trigger
    LANGUAGE plpgsql
    AS $function$
    DECLARE
        parent_status varchar(16);
        parent_kind varchar(64);
    BEGIN
        SELECT status, alias_kind
          INTO parent_status, parent_kind
          FROM {run_table}
         WHERE run_id = CASE
             WHEN TG_OP = 'DELETE' THEN OLD.run_id
             ELSE NEW.run_id
         END
         FOR SHARE;
        IF parent_status IS NULL THEN
            RAISE EXCEPTION 'address alias candidate parent run is missing'
                USING ERRCODE = '23514';
        END IF;
        {evidence_validation}
        IF TG_OP = 'INSERT' THEN
            IF parent_status <> 'running' THEN
                RAISE EXCEPTION 'address alias candidates may only be inserted into a running run'
                    USING ERRCODE = '23514';
            END IF;
            RETURN NEW;
        END IF;
        IF TG_OP = 'DELETE' THEN
            IF parent_status <> 'running' THEN
                RAISE EXCEPTION 'sealed address alias candidate evidence is immutable'
                    USING ERRCODE = '23514';
            END IF;
            RETURN OLD;
        END IF;
        IF ROW(
                OLD.run_id,
                OLD.source_address_key,
                OLD.source_identity_key,
                OLD.target_address_key,
                OLD.target_identity_key,
                OLD.candidate_count,
                OLD.target_strict_source_bits,
                OLD.target_strict_source_count,
                OLD.decision{evidence_old}
            ) IS DISTINCT FROM ROW(
                NEW.run_id,
                NEW.source_address_key,
                NEW.source_identity_key,
                NEW.target_address_key,
                NEW.target_identity_key,
                NEW.candidate_count,
                NEW.target_strict_source_bits,
                NEW.target_strict_source_count,
                NEW.decision{evidence_new}
            ) THEN
            IF parent_status <> 'running' THEN
                RAISE EXCEPTION 'sealed address alias candidate evidence is immutable'
                    USING ERRCODE = '23514';
            END IF;
            RETURN NEW;
        END IF;
        IF parent_status = 'running' THEN
            RETURN NEW;
        END IF;
        IF OLD.decision = 'eligible'
           AND OLD.review_status = 'pending'
           AND NEW.review_status IN ('approved', 'rejected') THEN
            RETURN NEW;
        END IF;
        RAISE EXCEPTION 'address alias candidate review is terminal and immutable'
            USING ERRCODE = '23514';
    END;
    $function$;
    """


def _upgrade_statements(schema: str, *, match_ruleset_version: int = 1) -> tuple[str, ...]:
    qschema = _q(schema)
    state = f"{qschema}.{_q('address_alias_state_v1')}"
    runs = f"{qschema}.{_q('address_alias_run_v1')}"
    candidates = f"{qschema}.{_q('address_alias_candidate_v1')}"
    aliases = f"{qschema}.{_q('address_alias_v1')}"
    match_rules = ", ".join(_ql(value) for value in _MATCH_RULES)
    return (
        f"ALTER TABLE {state} DROP CONSTRAINT address_alias_state_v1_schema_ck;",
        f"ALTER TABLE {state} ALTER COLUMN schema_version SET DEFAULT 2;",
        f"UPDATE {state} SET schema_version = 2, generation = generation + 1, "
        "updated_at = now() "
        "WHERE singleton = true;",
        f"ALTER TABLE {state} ADD CONSTRAINT address_alias_state_v1_schema_ck CHECK (schema_version = 2);",
        f"""
        ALTER TABLE {runs}
            DROP CONSTRAINT address_alias_run_v1_kind_ck,
            ADD CONSTRAINT address_alias_run_v1_kind_ck
                CHECK (alias_kind IN ('{_NUMERIC_KIND}', '{_EVIDENCE_KIND}'));
        """,
        f"""
        ALTER TABLE {aliases}
            DROP CONSTRAINT address_alias_v1_kind_ck,
            ADD CONSTRAINT address_alias_v1_kind_ck
                CHECK (alias_kind IN ('{_NUMERIC_KIND}', '{_EVIDENCE_KIND}'));
        """,
        f"""
        ALTER TABLE {candidates}
            ADD COLUMN match_rule varchar(64),
            ADD COLUMN match_classification varchar(16),
            ADD COLUMN evidence_npi bigint,
            ADD COLUMN evidence_npi_count integer,
            ADD CONSTRAINT address_alias_candidate_v1_match_evidence_ck CHECK (
                num_nonnulls(
                    match_rule, match_classification,
                    evidence_npi, evidence_npi_count
                ) = 0
                OR (
                    num_nonnulls(
                        match_rule, match_classification,
                        evidence_npi, evidence_npi_count
                    ) = 4
                    AND
                    match_rule IN ({match_rules})
                    AND match_classification = 'exact'
                    AND evidence_npi BETWEEN 1000000000 AND 2999999999
                    AND {qschema}.public_evidence_npi_valid(evidence_npi::text)
                    AND evidence_npi_count >= 1
                )
            );
        """,
        _candidate_guard_sql(schema, include_evidence=True),
        _evidence_match_function_sql(schema, match_ruleset_version=match_ruleset_version),
    )


def _downgrade_statements(schema: str) -> tuple[str, ...]:
    qschema = _q(schema)
    state = f"{qschema}.{_q('address_alias_state_v1')}"
    runs = f"{qschema}.{_q('address_alias_run_v1')}"
    candidates = f"{qschema}.{_q('address_alias_candidate_v1')}"
    aliases = f"{qschema}.{_q('address_alias_v1')}"
    return (
        f"""
        DO $block$
        BEGIN
            IF EXISTS (SELECT 1 FROM {runs} WHERE alias_kind = '{_EVIDENCE_KIND}')
               OR EXISTS (SELECT 1 FROM {aliases} WHERE alias_kind = '{_EVIDENCE_KIND}') THEN
                RAISE EXCEPTION 'cannot downgrade with evidence-gated alias history';
            END IF;
        END;
        $block$;
        """,
        f"DROP FUNCTION {qschema}.addr_evidence_alias_match_v1(text, text, text, text, text, text, text, text, text, text, text, text, uuid);",
        _candidate_guard_sql(schema, include_evidence=False),
        f"""
        ALTER TABLE {candidates}
            DROP CONSTRAINT address_alias_candidate_v1_match_evidence_ck,
            DROP COLUMN evidence_npi_count,
            DROP COLUMN evidence_npi,
            DROP COLUMN match_classification,
            DROP COLUMN match_rule;
        """,
        f"""
        ALTER TABLE {aliases}
            DROP CONSTRAINT address_alias_v1_kind_ck,
            ADD CONSTRAINT address_alias_v1_kind_ck
                CHECK (alias_kind = '{_NUMERIC_KIND}');
        """,
        f"""
        ALTER TABLE {runs}
            DROP CONSTRAINT address_alias_run_v1_kind_ck,
            ADD CONSTRAINT address_alias_run_v1_kind_ck
                CHECK (alias_kind = '{_NUMERIC_KIND}');
        """,
        f"ALTER TABLE {state} DROP CONSTRAINT address_alias_state_v1_schema_ck;",
        f"ALTER TABLE {state} ALTER COLUMN schema_version SET DEFAULT 1;",
        f"UPDATE {state} SET schema_version = 1, updated_at = now() WHERE singleton = true;",
        f"ALTER TABLE {state} ADD CONSTRAINT address_alias_state_v1_schema_ck CHECK (schema_version = 1);",
    )


def upgrade() -> None:
    for statement in _upgrade_statements(_schema()):
        op.execute(statement.strip())


def downgrade() -> None:
    for statement in _downgrade_statements(_schema()):
        op.execute(statement.strip())
