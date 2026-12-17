# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""PostgreSQL PL/pgSQL template builders for V7 address canonicalization."""

from __future__ import annotations

import re

from process.ext.address_canon_v7 import (
    ASCII_LOWER_CHARS,
    ASCII_UPPER_CHARS,
    DIACRITIC_FROM_CHARS,
    DIACRITIC_FROM_CHARS_V8,
    DIACRITIC_TO_CHARS,
    DIACRITIC_TO_CHARS_V8,
    DIRECTION_WORD_TO_LETTER_MAP,
    FLOOR_VALUE_V7_PATTERN,
    ORDINAL_SUFFIX_BY_DIGIT_MAP,
    TENS_WORD_TO_INT_MAP,
    TEXT_UNIT_PATTERN,
    UNICODE_SPACE_CHARS,
    UNIT_GLUED_VALUE_PATTERN,
    UNIT_RANK_BY_PREFIX_MAP,
    UNIT_VALUE_CORE_PATTERN,
    UNITS_CARDINAL_TO_INT_MAP,
    UNITS_ORDINAL_TO_INT_MAP,
    V7_DIR_WORD_UNIT_PREFIXES,
    V7_NAMED_ROUTE_DESIGNATOR_TOKENS,
    V7_ROUTE_DESIGNATOR_TOKENS,
    V7_SINGLE_LETTER_UNIT_PREFIXES,
    V7_SPACED_UNIT_SUFFIX_PREFIXES,
    WING_VALUE_V7_PATTERN,
)
from process.ext.address_pub28 import (
    PUB28_DIRECTIONAL_MAP,
    PUB28_INVALID_UNIT_VALUES,
    PUB28_STREET_SUFFIX_MAP,
    PUB28_UNIT_DESIGNATOR_MAP,
    PUB28_UNIT_NO_RANGE,
)


def sql_literal(raw_text: str) -> str:
    """Quote a string literal for PostgreSQL."""
    return "'" + raw_text.replace("'", "''") + "'"


def sql_in_list(values: set[str] | frozenset[str]) -> str:
    """Render a deterministic SQL IN (...) value list."""
    return ", ".join(sql_literal(item) for item in sorted(values))


def fold_translate_args_sql(*, ruleset_version: int = 9) -> tuple[str, str]:
    """Return the from/to SQL string literals for ASCII lowercase, diacritic, and space folding."""
    diacritic_from = DIACRITIC_FROM_CHARS if ruleset_version >= 9 else DIACRITIC_FROM_CHARS_V8
    diacritic_to = DIACRITIC_TO_CHARS if ruleset_version >= 9 else DIACRITIC_TO_CHARS_V8
    from_chars = ASCII_UPPER_CHARS + diacritic_from + UNICODE_SPACE_CHARS
    to_chars = ASCII_LOWER_CHARS + diacritic_to + (" " * len(UNICODE_SPACE_CHARS))
    return sql_literal(from_chars), sql_literal(to_chars)


_V8_ADDED_UNIT_DESIGNATORS = frozenset("# floors hangar mailstop ms pav pavilion pmb tower twr wing".split())
_V7_SINGLE_LETTER_PREFIXES = frozenset("apt ste unit bldg rm ofc lot spc".split())
_V7_SPACED_SUFFIX_PREFIXES = frozenset("ste apt unit rm bldg".split())
_V7_DIR_WORD_PREFIXES = frozenset("ste apt unit bldg fl rm ofc".split())


def _text_unit_sql_pattern(*, ruleset_version: int = 9) -> str:
    if ruleset_version >= 8:
        return TEXT_UNIT_PATTERN
    keys = sorted(
        (tok for tok in PUB28_UNIT_DESIGNATOR_MAP if tok not in _V8_ADDED_UNIT_DESIGNATORS), key=len, reverse=True
    )
    return "|".join(re.escape(tok) for tok in keys)


def _unit_body_sql_pattern(*, ruleset_version: int = 9) -> str:
    val_core = UNIT_VALUE_CORE_PATTERN
    val_glued = UNIT_GLUED_VALUE_PATTERN
    text_pat = _text_unit_sql_pattern(ruleset_version=ruleset_version)
    return (
        rf"(?:(#)\s*({val_core})|({text_pat})(?:"
        rf"(?:\.?\s*[-:/]\s*|\.\s*|\s+)(?:(?:no|num|number)(?:\.\s*|\s+))?(?:#\s*)?({val_core})?"
        rf"|(?:\.?\s*#\s*)({val_core})|({val_glued})|(?=\.?[-\s.,;:)]*$)))"
    )


def _floor_list_sql_pattern() -> str:
    sep = r"\s*(?:,\s*(?:&|\mand\M)|[-,/&]|\mand\M)\s*"
    atom = rf"(?:{FLOOR_VALUE_V7_PATTERN})"
    return rf"{atom}(?:{sep}{atom}){{0,4}}"


def _pobox_replace_rules_sql(var_name: str, *, ruleset_version: int) -> str:
    if ruleset_version >= 9:
        post_cond = f"strpos({var_name}, 'post') > 0 AND strpos({var_name}, 'x') > 0"
        post_pat = r"\mpost\s+office\s+b[\s./,:;_-]*o[\s./,:;_-]*x(?:(?=[0-9])|\M\.?)"
        po_cond = f"strpos({var_name}, 'b') > 0 AND strpos({var_name}, 'o') > 0 AND strpos({var_name}, 'x') > 0"
        po_pat = r"\mp\s*\.?\s*o\s*\.?\s*b[\s./,:;_-]*o[\s./,:;_-]*x(?:(?=[0-9])|\M\.?)"
    else:
        post_cond = f"strpos({var_name}, 'post') > 0"
        post_pat = r"\mpost\s+office\s+box\M\.?"
        po_cond = f"strpos({var_name}, 'box') > 0"
        po_pat = r"\mp\s*\.?\s*o\s*\.?\s*box\M\.?"
    return (
        f"IF {post_cond} THEN\n"
        f"            {var_name} := regexp_replace({var_name}, '{post_pat}', ' pobox ', 'g');\n"
        f"        END IF;\n"
        f"        IF {po_cond} THEN\n"
        f"            {var_name} := regexp_replace({var_name}, '{po_pat}', ' pobox ', 'g');\n"
        f"        END IF;"
    )


def fold_and_pobox_sql(
    var_name: str,
    *,
    ruleset_version: int = 9,
    save_folded_var: str | None = None,
    save_norm_var: str | None = None,
) -> str:
    """Emit PL/pgSQL statements folding text, normalizing PO Box forms, and unifying mail-stop tags."""
    from_lit, to_lit = fold_translate_args_sql(ruleset_version=ruleset_version)
    pobox_rules = _pobox_replace_rules_sql(var_name, ruleset_version=ruleset_version)
    save_folded_sql = f"\n    {save_folded_var} := {var_name};" if save_folded_var else ""
    save_norm_sql = f"\n    {save_norm_var} := {var_name};" if save_norm_var else ""
    mailstop_sql = (
        rf"""
    IF strpos({var_name}, 'mail') > 0 THEN
        {var_name} := regexp_replace({var_name}, '\mmail\s+stop\M\.?(?=\s*[-:/#]?\s*(?:(?:no|num|number)\.?\s*)?(?:#\s*)?[a-z]?-?[0-9])', ' mailstop ', 'g');
    END IF;
    IF strpos({var_name}, '/') > 0 AND strpos({var_name}, 'm') > 0 THEN
        {var_name} := regexp_replace({var_name}, '\mm\s*/\s*s\M\.?(?=\s*[-:/#]?\s*[a-z]?-?[0-9])', ' mailstop ', 'g');
    END IF;
    IF strpos({var_name}, '#') > 0 AND strpos({var_name}, 'ms') > 0 THEN
        {var_name} := regexp_replace({var_name}, '#\s*ms\M\.?(?=\s*[-:/#]?\s*[a-z]?-?[0-9])', ' mailstop ', 'g');
    END IF;"""
        if ruleset_version >= 8
        else ""
    )
    return rf"""
    {var_name} := translate(COALESCE({var_name}, ''), {from_lit}, {to_lit});{save_folded_sql}
    IF strpos({var_name}, 'p') > 0 THEN
        {pobox_rules}
        IF strpos({var_name}, '.') > 0 THEN
            {var_name} := regexp_replace({var_name}, '\mp\s*\.\s*o\s*\.\s*b\M\.?', ' pobox ', 'g');
        END IF;
        IF strpos({var_name}, 'pob') > 0 THEN
            {var_name} := regexp_replace({var_name}, '\mpob\M\.?', ' pobox ', 'g');
        END IF;
        IF strpos({var_name}, 'pobox') > 0 AND strpos({var_name}, '#') > 0 THEN
            {var_name} := regexp_replace({var_name}, '\mpobox\.?\s*(?:no\.?\s*)?#\s*([0-9a-z]+)', 'pobox \1', 'g');
        END IF;
    END IF;{mailstop_sql}{save_norm_sql}"""


def _dir_word_case_sql(expr: str) -> str:
    lines = [
        f"WHEN {sql_literal(word)} THEN {sql_literal(letter)}"
        for word, letter in sorted(DIRECTION_WORD_TO_LETTER_MAP.items())
    ]
    return f"CASE {expr} " + " ".join(lines) + " ELSE NULL END"


_COMPOUND_CORE_SQL_TEMPLATE = r"""
            u_slash_parts := regexp_split_to_array(u_core_in, '[/&]');
            u_norm_parts := ARRAY[]::text[];
            FOREACH u_piece IN ARRAY u_slash_parts LOOP
                u_segs := ARRAY(
                    SELECT cleaned
                      FROM (
                          SELECT regexp_replace(seg, '[^a-z0-9]', '', 'g') AS cleaned, ord
                            FROM unnest(string_to_array(u_piece, '-')) WITH ORDINALITY AS t(seg, ord)
                      ) AS s
                     WHERE cleaned <> ''
                     ORDER BY ord
                );
                IF cardinality(u_segs) = 1 THEN
                    u_atom := regexp_replace(u_segs[1], '^0+([1-9][0-9]*[a-z]?)$', '\1');
                ELSIF cardinality(u_segs) = 2 THEN
                    IF u_segs[1] ~ '^[0-9]+$' AND u_segs[2] ~ '^[a-z]+$' THEN
                        u_dir := CASE WHEN u_pfx IN ({dir_prefixes}) AND length(u_segs[2]) > 1
                                      THEN {dir_case_seg2} ELSE NULL END;
                        u_atom := regexp_replace(u_segs[1], '^0+([1-9][0-9]*[a-z]?)$', '\1')
                                  || COALESCE(u_dir, u_segs[2]);
                    ELSIF u_segs[1] ~ '^[a-z]+$' AND u_segs[2] ~ '^[0-9]+$' THEN
                        u_atom := u_segs[1] || regexp_replace(u_segs[2], '^0+([1-9][0-9]*[a-z]?)$', '\1');
                    ELSE
                        u_atom := regexp_replace(u_segs[1], '^0+([1-9][0-9]*[a-z]?)$', '\1')
                                  || '-'
                                  || regexp_replace(u_segs[2], '^0+([1-9][0-9]*[a-z]?)$', '\1');
                    END IF;
                ELSIF cardinality(u_segs) >= 3 THEN
                    SELECT string_agg(regexp_replace(seg, '^0+([1-9][0-9]*[a-z]?)$', '\1'), '-' ORDER BY ord)
                      INTO u_atom
                      FROM unnest(u_segs) WITH ORDINALITY AS t(seg, ord);
                ELSE
                    u_atom := '';
                END IF;
                IF u_atom <> '' THEN
                    u_norm_parts := u_norm_parts || u_atom;
                END IF;
            END LOOP;
            IF cardinality(u_norm_parts) = 0 THEN
                u_core_out := '';
            ELSIF cardinality(u_norm_parts) = 1 THEN
                u_core_out := u_norm_parts[1];
                IF strpos(u_core_out, '-') = 0 AND u_pfx IN ({dir_prefixes}) THEN
                    u_dir := {dir_case_core};
                    IF u_dir IS NOT NULL THEN
                        u_core_out := u_dir;
                    END IF;
                END IF;
            ELSE
                u_core_out := array_to_string(u_norm_parts, '-');
            END IF;"""


_PARSE_UNIT_BLOCK_TEMPLATE = r"""
        <<parse_unit_v7>>
        DECLARE
            u_pfx text := {qschema}.addr_unit_prefix_v1(in_pfx);
            u_raw text := btrim(translate(COALESCE(in_val, ''), {fold_from}, {fold_to}));
            u_compact text;
            u_parts text[];
            u_core_in text;
            u_core_out text;
            u_slash_parts text[];
            u_norm_parts text[];
            u_piece text;
            u_segs text[];
            u_atom text;
            u_p1 text;
            u_p1_has_sep boolean;
            u_dir text;
            u_clean text;
            u_fl text;
        BEGIN
            out_u := '';
            out_has_val := false;
            EXIT parse_unit_v7 WHEN u_pfx IS NULL;
            IF u_raw = '' THEN
                IF u_pfx IN ({no_range}) THEN
                    out_u := u_pfx;
                END IF;
                EXIT parse_unit_v7;
            END IF;
            IF u_pfx = 'fl' THEN
                u_fl := {qschema}.{floor_norm_fn}(u_raw);
                IF COALESCE(u_fl, '') <> '' THEN
                    out_u := 'fl' || u_fl;
                    out_has_val := true;
                    EXIT parse_unit_v7;
                END IF;
                IF regexp_replace(u_raw, '^[^a-z0-9]+|[^a-z0-9]+$', '', 'g') ~ '^[0-9]{{4,}}(st|nd|rd|th)?$' THEN
                    EXIT parse_unit_v7;
                END IF;
            END IF;
            u_compact := regexp_replace(u_raw, '\s*([/&])\s*', '\1', 'g');
            u_parts := regexp_split_to_array(u_compact, '\s+');
            IF cardinality(u_parts) = 1 THEN
                u_core_in := u_parts[1];
                {compound_core_sql}
                EXIT parse_unit_v7 WHEN u_core_out = '';
                IF NOT (u_pfx IN ({single_letter}) AND u_core_out ~ '^[a-z]$')
                   AND u_core_out IN ({invalid_vals}) THEN
                    EXIT parse_unit_v7;
                END IF;
                out_u := {ofc_prefix_expr} || u_core_out;
                out_has_val := true;
            ELSIF cardinality(u_parts) = 2 THEN
                u_p1 := regexp_replace(u_parts[2], '[^a-z0-9]', '', 'g');
                u_p1_has_sep := (u_parts[2] ~ '[/&-]');
                IF u_parts[1] ~ '^[a-z]$' AND u_parts[2] ~ '^[0-9]{{1,5}}[a-z]?$' THEN
                    EXIT parse_unit_v7 WHEN NOT (u_pfx IN ({spaced_suffix}));
                    u_clean := u_parts[1] || regexp_replace(u_parts[2], '^0+([1-9][0-9]*[a-z]?)$', '\1');
                ELSIF NOT u_p1_has_sep AND length(u_p1) > 1 AND ({dir_case_p1}) IS NOT NULL THEN
                    EXIT parse_unit_v7 WHEN NOT (u_pfx IN ({dir_prefixes}));
                    u_core_in := u_parts[1];
                    {compound_core_sql}
                    EXIT parse_unit_v7 WHEN u_core_out = '';
                    u_clean := u_core_out || ({dir_case_p1});
                ELSIF NOT u_p1_has_sep AND u_p1 ~ '^[a-z]$' THEN
                    EXIT parse_unit_v7 WHEN NOT (u_pfx IN ({spaced_suffix}));
                    u_core_in := u_parts[1];
                    {compound_core_sql}
                    EXIT parse_unit_v7 WHEN u_core_out = '';
                    u_clean := u_core_out || u_p1;
                ELSE
                    EXIT parse_unit_v7;
                END IF;
                EXIT parse_unit_v7 WHEN u_clean = '' OR u_clean IN ({invalid_vals});
                out_u := {ofc_prefix_expr} || u_clean;
                out_has_val := true;
            END IF;
        END;"""


def parse_unit_block_sql(qschema: str, *, ruleset_version: int = 9) -> str:
    """Emit a PL/pgSQL block turning ``in_pfx`` and ``in_val`` into ``out_u`` and ``out_has_val``."""
    fold_from, fold_to = fold_translate_args_sql(ruleset_version=ruleset_version)
    dir_prefixes = sql_in_list(V7_DIR_WORD_UNIT_PREFIXES if ruleset_version >= 8 else _V7_DIR_WORD_PREFIXES)
    compound_core_sql = _COMPOUND_CORE_SQL_TEMPLATE.format(
        dir_prefixes=dir_prefixes,
        dir_case_seg2=_dir_word_case_sql("u_segs[2]"),
        dir_case_core=_dir_word_case_sql("u_core_out"),
    )
    return _PARSE_UNIT_BLOCK_TEMPLATE.format(
        qschema=qschema,
        fold_from=fold_from,
        fold_to=fold_to,
        single_letter=sql_in_list(
            V7_SINGLE_LETTER_UNIT_PREFIXES if ruleset_version >= 8 else _V7_SINGLE_LETTER_PREFIXES
        ),
        spaced_suffix=sql_in_list(
            V7_SPACED_UNIT_SUFFIX_PREFIXES if ruleset_version >= 8 else _V7_SPACED_SUFFIX_PREFIXES
        ),
        dir_prefixes=dir_prefixes,
        no_range=sql_in_list(PUB28_UNIT_NO_RANGE),
        invalid_vals=sql_in_list(PUB28_INVALID_UNIT_VALUES),
        dir_case_p1=_dir_word_case_sql("u_p1"),
        compound_core_sql=compound_core_sql,
        floor_norm_fn="addr_floor_list_norm_v1" if ruleset_version >= 8 else "addr_floor_value_norm_v1",
        ofc_prefix_expr="(CASE WHEN u_pfx = 'ofc' THEN 'ste' ELSE u_pfx END)" if ruleset_version >= 8 else "u_pfx",
    )


_TAIL_UNIT_BLOCK_TEMPLATE = r"""
        <<tail_unit_v7>>
        DECLARE
            t_scan integer := 1;
            t_hit integer;
            t_m text[];
            t_fl text;
            t_wing text;
            t_pre text;
            t_pre_toks text[];
            t_can_peel boolean;
            t_raw_pfx text;
            in_pfx text;
            in_val text;
            out_u text;
            out_has_val boolean;
        BEGIN
            tail_u := '';
            tail_rem := tail_src;
            tail_has_val := false;
            IF strpos(tail_src, 'fl') > 0 THEN
                t_scan := 1;
                WHILE t_scan <= length(tail_src) LOOP
                    t_hit := regexp_instr(tail_src, {floor_tail_pat}, t_scan);
                    EXIT WHEN t_hit = 0;
                    t_m := regexp_match(substring(tail_src FROM t_hit), {floor_tail_pat});
                    t_fl := {qschema}.{floor_norm_fn}(t_m[2]);
                    IF COALESCE(t_fl, '') <> '' THEN
                        tail_u := 'fl' || t_fl;
                        tail_rem := left(tail_src, t_hit - 1);
                        tail_has_val := true;
                        EXIT tail_unit_v7;
                    END IF;
                    t_scan := t_hit + 1;
                END LOOP;{floor_pfx_tail_sql}
            END IF;{wing_tail_sql}
            IF strpos(tail_src, '#') > 0 OR tail_src ~ '(^|[-\s,(/])(?:{text_unit_pattern})' THEN
                t_scan := 1;
                WHILE t_scan <= length(tail_src) LOOP
                    t_hit := regexp_instr(tail_src, {unit_tail_pat}, t_scan);
                    EXIT WHEN t_hit = 0;
                    t_m := regexp_match(substring(tail_src FROM t_hit), {unit_tail_pat});
                    in_pfx := COALESCE(t_m[2], t_m[4]);
                    in_val := COALESCE(t_m[3], t_m[5], t_m[6], t_m[7], '');
                    t_raw_pfx := lower(btrim(COALESCE(in_pfx, '')));
{pmb_pobox_skip_sql}{ms_tail_guard_sql}
{rm_guard_sql}
                    {parse_unit_sql}
                    IF out_u <> '' THEN
                        tail_u := out_u;
                        tail_rem := left(tail_src, t_hit - 1);
                        tail_has_val := out_has_val;
                        EXIT tail_unit_v7;
                    END IF;
                    t_scan := t_hit + 1;
                END LOOP;
            END IF;
            IF strpos(tail_src, '#') > 0 AND strpos(tail_src, 'pobox') = 0 THEN
                t_scan := 1;
                WHILE t_scan <= length(tail_src) LOOP
                    t_hit := regexp_instr(tail_src, {glued_hash_pat}, t_scan);
                    EXIT WHEN t_hit = 0;
                    t_m := regexp_match(substring(tail_src FROM t_hit), {glued_hash_pat});
{glued_rm_hash_guard_sql}
                    in_pfx := '#';
                    in_val := COALESCE(t_m[3], '');
                    {parse_unit_sql}
                    IF out_u <> '' THEN
                        tail_u := out_u;
                        tail_rem := left(tail_src, t_hit);
                        tail_has_val := out_has_val;
                        EXIT tail_unit_v7;
                    END IF;
                    t_scan := t_hit + 1;
                END LOOP;
            END IF;
        END;"""


_ROUTE_HASH_SQL_SEP = r"[[:space:]_-]"
_ROUTE_HASH_CANON_SQL_PAT = (
    rf"(^|[^a-z0-9])("
    rf"(farm|ranch)({_ROUTE_HASH_SQL_SEP}+to)?{_ROUTE_HASH_SQL_SEP}+market({_ROUTE_HASH_SQL_SEP}+(rd|road|hwy|highway))?"
    rf"|((county|state|market|ranch|fm|rm|rr){_ROUTE_HASH_SQL_SEP}+"
    rf"|(co|st)(\.{_ROUTE_HASH_SQL_SEP}*|{_ROUTE_HASH_SQL_SEP}+))(rd|road|hwy|highway|route|rte|rt)"
    rf"|((us|u(\.{_ROUTE_HASH_SQL_SEP}*|{_ROUTE_HASH_SQL_SEP}+)s\.?"
    rf"|interstate|sr|sh|cr|fm|rm|ih|rr){_ROUTE_HASH_SQL_SEP}+)?(hwy|highway|route|rte|rt)"
    rf"|u(\.{_ROUTE_HASH_SQL_SEP}*|{_ROUTE_HASH_SQL_SEP}+)s"
    rf"|us|sr|sh|cr|fm|rm|ih|interstate|i|rr"
    rf")\.?{_ROUTE_HASH_SQL_SEP}*$"
)
_ROUTE_HASH_COMPOUND_TOKENS = frozenset(
    "us state st sr sh county co cr interstate ih i route rte rt hwy highway road rd farm ranch to market fm rm rr".split()
)


def _rm_can_peel_sql(prefix_expr: str, toks_var: str, *, directionals_in: str) -> str:
    """Return a boolean SQL expression matching ``can_peel_rm_tail_v9``."""
    return rf"""(
        cardinality({toks_var}) = 0
        OR right(rtrim({prefix_expr}, E' \t\n\r\x0b\x0c'), 1) IN (',', '#')
        OR {toks_var}[1] !~ '^[0-9]+[a-z]?$'
        OR EXISTS (
            SELECT 1
              FROM generate_subscripts({toks_var}, 1) AS rm_i
             WHERE rm_i >= 2
               AND NOT (rm_i = 2 AND {toks_var}[1] ~ '^[0-9]+$' AND {toks_var}[2] ~ '^[a-z]$')
               AND NOT ({toks_var}[rm_i] IN ({directionals_in}))
        )
    )"""


def _compound_route_slash_sql(prefix_expr: str, toks_var: str) -> str:
    """Return a boolean SQL expression matching ``_is_compound_route_slash_prefix``."""
    allowed_in = sql_in_list(set(PUB28_DIRECTIONAL_MAP) | set(_ROUTE_HASH_COMPOUND_TOKENS))
    route_in = sql_in_list(set(_ROUTE_HASH_COMPOUND_TOKENS))
    body_filter = (
        f"rt_i >= 2 AND NOT (rt_i = 2 AND {toks_var}[1] ~ '^[0-9]+$' AND {toks_var}[2] ~ '^[a-z]$' "
        f"AND NOT ({toks_var}[2] = 'i' AND COALESCE({toks_var}[3], '') ~ '^[0-9]+[a-z]?$') "
        f"AND NOT ({toks_var}[2] = 'u' AND COALESCE({toks_var}[3], '') = 's'))"
    )
    us_pair = f"({toks_var}[rt_i] = 'u' AND COALESCE({toks_var}[rt_i + 1], '') = 's')"
    return rf"""(
            right(rtrim({prefix_expr}, E' \t\n\r\x0b\x0c'), 1) IN ('/', '&')
            AND cardinality({toks_var}) >= 2 AND {toks_var}[1] ~ '^[0-9]+[a-z]?$'
            AND EXISTS (SELECT 1 FROM generate_subscripts({toks_var}, 1) AS rt_i WHERE {body_filter} AND {toks_var}[rt_i] ~ '[0-9]')
            AND EXISTS (
                SELECT 1 FROM generate_subscripts({toks_var}, 1) AS rt_i
                 WHERE {body_filter}
                   AND ({toks_var}[rt_i] IN ({route_in}) OR {us_pair} OR {toks_var}[rt_i] ~ '^(us|ih|sr|sh|cr|fm|rm|rr|hwy|rte|rt|i)[0-9]+[a-z]?$')
            )
            AND NOT EXISTS (
                SELECT 1 FROM generate_subscripts({toks_var}, 1) AS rt_i
                 WHERE {body_filter}
                   AND NOT ({toks_var}[rt_i] IN ({allowed_in})) AND NOT {us_pair} AND {toks_var}[rt_i] !~ '^(us|ih|sr|sh|cr|fm|rm|rr|hwy|rte|rt|i)?[0-9]+[a-z]?$'
            )
        )"""


def _route_hash_can_peel_sql(prefix_expr: str, toks_var: str, *, directionals_in: str) -> str:
    """Return True when ``prefix_expr`` before a route designator permits peeling trailing ``#``."""
    rm_expr = _rm_can_peel_sql(prefix_expr, toks_var, directionals_in=directionals_in)
    compound_expr = _compound_route_slash_sql(prefix_expr, toks_var)
    return rf"""(
        {rm_expr}
        AND NOT {compound_expr}
    )"""


def _rm_hash_guards_sql(
    fold_from: str,
    fold_to: str,
    rm_can_peel_expr: str,
    route_hash_can_peel_expr: str,
    *,
    ruleset_version: int,
) -> tuple[str, str]:
    """Return PL/pgSQL guards preventing route designators (including ``#number``) from peeling as units."""
    if ruleset_version < 9:
        return "", ""
    route_pat = sql_literal(_ROUTE_HASH_CANON_SQL_PAT)
    rm_guard_sql = rf"""                    IF t_raw_pfx = 'rm' THEN
                        t_pre := translate(left(tail_src, CASE WHEN substr(tail_src, t_hit, 1) = '/' THEN t_hit ELSE t_hit - 1 END), {fold_from}, {fold_to});
                        t_pre_toks := array_remove(regexp_split_to_array(t_pre, '[^a-z0-9]+'), '');
                        t_can_peel := {route_hash_can_peel_expr};
                        IF NOT t_can_peel THEN t_scan := t_hit + 1; CONTINUE; END IF;
                    ELSIF t_raw_pfx = '#' THEN
                        t_pre := translate(left(tail_src, t_hit - 1), {fold_from}, {fold_to});
                        IF t_pre ~ {route_pat} THEN
                            t_pre := regexp_replace(t_pre, {route_pat}, '\1');
                            t_pre_toks := array_remove(regexp_split_to_array(t_pre, '[^a-z0-9]+'), '');
                            IF NOT ({route_hash_can_peel_expr}) THEN t_scan := t_hit + 1; CONTINUE; END IF;
                        END IF;
                    END IF;"""
    glued_rm_hash_guard_sql = rf"""                    t_pre := translate(left(tail_src, t_hit), {fold_from}, {fold_to});
                    IF t_pre ~ {route_pat} THEN
                        t_pre := regexp_replace(t_pre, {route_pat}, '\1');
                        t_pre_toks := array_remove(regexp_split_to_array(t_pre, '[^a-z0-9]+'), '');
                        IF NOT ({route_hash_can_peel_expr}) THEN t_scan := t_hit + 1; CONTINUE; END IF;
                    END IF;"""
    return rm_guard_sql, glued_rm_hash_guard_sql


def _v8_tail_fragments_sql(
    qschema: str, fold_from: str, fold_to: str, suffixes_in: str, has_route_t_pre: str, floor_list_pat: str
) -> tuple[str, str, str]:
    floor_pfx_tail_pat = sql_literal(
        rf"(^|[-\s,(/])(?:floors|floor|flr|fl)\.?(?:\s*[-:/#]\s*|\s+)({floor_list_pat})\s*\)?[-\s.,;:]*$"
    )
    wing_tail_pat = sql_literal(rf"(^|[-\s,(/])({WING_VALUE_V7_PATTERN})\s+wing\.?\s*\)?[-\s.,;:]*$")
    floor_pfx = rf"""
                t_scan := 1;
                WHILE t_scan <= length(tail_src) LOOP
                    t_hit := regexp_instr(tail_src, {floor_pfx_tail_pat}, t_scan); EXIT WHEN t_hit = 0;
                    t_m := regexp_match(substring(tail_src FROM t_hit), {floor_pfx_tail_pat});
                    t_fl := {qschema}.addr_floor_list_norm_v1(t_m[2]);
                    IF COALESCE(t_fl, '') <> '' THEN tail_u := 'fl' || t_fl; tail_rem := left(tail_src, t_hit - 1); tail_has_val := true; EXIT tail_unit_v7; END IF;
                    t_scan := t_hit + 1;
                END LOOP;"""
    wing_sql = rf"""
            IF strpos(tail_src, 'wing') > 0 THEN
                t_scan := 1;
                WHILE t_scan <= length(tail_src) LOOP
                    t_hit := regexp_instr(tail_src, {wing_tail_pat}, t_scan); EXIT WHEN t_hit = 0;
                    t_m := regexp_match(substring(tail_src FROM t_hit), {wing_tail_pat});
                    t_wing := {qschema}.addr_wing_value_norm_v1(t_m[2]);
                    IF COALESCE(t_wing, '') <> '' THEN
                        t_pre := translate(left(tail_src, t_hit - 1), {fold_from}, {fold_to});
                        t_pre_toks := array_remove(regexp_split_to_array(t_pre, '[^a-z0-9]+'), '');
                        t_can_peel := cardinality(t_pre_toks) = 0 OR right(rtrim(t_pre), 1) IN (',', '#') OR t_pre_toks[2:] && ARRAY[{suffixes_in}] OR {has_route_t_pre} OR t_pre_toks[1] !~ '^[0-9]+[a-z]?$' OR t_pre_toks[cardinality(t_pre_toks)] IN ('floor', 'floors', 'flr', 'fl');
                        IF t_can_peel THEN tail_u := t_wing; tail_rem := left(tail_src, t_hit - 1); tail_has_val := true; EXIT tail_unit_v7; END IF;
                    END IF;
                    t_scan := t_hit + 1;
                END LOOP;
            END IF;"""
    ms_guard = rf"""
                    IF t_raw_pfx = 'ms' THEN
                        t_pre := translate(left(tail_src, t_hit - 1), {fold_from}, {fold_to});
                        t_pre_toks := array_remove(regexp_split_to_array(t_pre, '[^a-z0-9]+'), '');
                        t_can_peel := cardinality(t_pre_toks) = 0 OR right(rtrim(t_pre), 1) IN (',', '#')
                            OR t_pre_toks[2:] && ARRAY[{suffixes_in}] OR {has_route_t_pre} OR t_pre_toks[1] !~ '^[0-9]+[a-z]?$';
                        IF NOT t_can_peel THEN t_scan := t_hit + 1; CONTINUE; END IF;
                    END IF;"""
    return floor_pfx, wing_sql, ms_guard


def tail_unit_block_sql(qschema: str, *, ruleset_version: int = 9) -> str:
    """Emit a PL/pgSQL block finding a trailing unit in ``tail_src``."""
    floor_list_pat = _floor_list_sql_pattern()
    fold_from, fold_to = fold_translate_args_sql(ruleset_version=ruleset_version)
    directionals_in = sql_in_list(set(PUB28_DIRECTIONAL_MAP))
    suffixes_in = sql_in_list(set(PUB28_STREET_SUFFIX_MAP))
    has_route_t_pre = _has_route_sql("t_pre_toks", named_only=False, ruleset_version=ruleset_version)
    pmb_pobox_skip_sql = (
        "                    IF t_raw_pfx = 'pmb' AND strpos(tail_src, 'pobox') > 0 THEN t_scan := t_hit + 1; CONTINUE; END IF;"
        if ruleset_version < 9
        else ""
    )
    floor_pfx_tail_sql, wing_tail_sql, ms_tail_guard_sql = (
        _v8_tail_fragments_sql(qschema, fold_from, fold_to, suffixes_in, has_route_t_pre, floor_list_pat)
        if ruleset_version >= 8
        else ("", "", "")
    )
    floor_tail_pat = (
        sql_literal(rf"(^|[-\s,(/])({floor_list_pat})\s+(?:floors|floor|flr|fl)\.?\s*\)?[-\s.,;:]*$")
        if ruleset_version >= 8
        else sql_literal(rf"(^|[-\s,(/])({FLOOR_VALUE_V7_PATTERN})\s+(?:floor|flr|fl)\.?\s*\)?[-\s.,;:]*$")
    )
    rm_can_peel_expr = _rm_can_peel_sql("t_pre", "t_pre_toks", directionals_in=directionals_in)
    route_hash_can_peel_expr = _route_hash_can_peel_sql("t_pre", "t_pre_toks", directionals_in=directionals_in)
    rm_guard_sql, glued_rm_hash_guard_sql = _rm_hash_guards_sql(
        fold_from, fold_to, rm_can_peel_expr, route_hash_can_peel_expr, ruleset_version=ruleset_version
    )
    return _TAIL_UNIT_BLOCK_TEMPLATE.format(
        qschema=qschema,
        floor_tail_pat=floor_tail_pat,
        floor_norm_fn="addr_floor_list_norm_v1" if ruleset_version >= 8 else "addr_floor_value_norm_v1",
        floor_pfx_tail_sql=floor_pfx_tail_sql,
        wing_tail_sql=wing_tail_sql,
        unit_tail_pat=sql_literal(
            rf"(^|[-\s,(/]){_unit_body_sql_pattern(ruleset_version=ruleset_version)}\s*\)?[-\s.,;:]*$"
        ),
        glued_hash_pat=sql_literal(rf"([a-z0-9])(#)\s*({UNIT_VALUE_CORE_PATTERN})\s*\)?[-\s.,;:]*$"),
        text_unit_pattern=_text_unit_sql_pattern(ruleset_version=ruleset_version),
        parse_unit_sql=parse_unit_block_sql(qschema, ruleset_version=ruleset_version),
        pmb_pobox_skip_sql=pmb_pobox_skip_sql,
        ms_tail_guard_sql=ms_tail_guard_sql,
        rm_guard_sql=rm_guard_sql,
        glued_rm_hash_guard_sql=glued_rm_hash_guard_sql,
    )


def _unit_rank_case_sql(*, ruleset_version: int = 9) -> tuple[str, str]:
    rank_map = dict(UNIT_RANK_BY_PREFIX_MAP)
    if ruleset_version < 9:
        rank_map["pmb"] = 5
    sorted_prefixes = sorted(rank_map, key=lambda p: (-len(p), p))
    rank_clauses = [f"WHEN u LIKE {sql_literal(prefix + '%')} THEN {rank_map[prefix]}" for prefix in sorted_prefixes]
    pfx_clauses = [f"WHEN u LIKE {sql_literal(prefix + '%')} THEN {sql_literal(prefix)}" for prefix in sorted_prefixes]
    return (
        "CASE " + " ".join(rank_clauses) + " ELSE 9 END",
        "CASE " + " ".join(pfx_clauses) + " ELSE '' END",
    )


_INLINE_UNIT_TAIL_TEMPLATE = r"""
        <<inline_tail>>
        DECLARE
            parts text[] := {parts_sql};
            part_count integer := cardinality(parts);
            suffix_at integer;
            tail_at integer;
            t0 text;
            t1 text;
        BEGIN
            inline_tail_at := NULL;
            EXIT inline_tail WHEN part_count < 4 OR parts[1] !~ '^[0-9]+[a-z]?$';
            IF part_count = 5
               AND parts[1] ~ '^[0-9]+$'
               AND parts[2] IN ({directionals_in})
               AND parts[3] ~ '^([0-9]+|0*[1-9][0-9]*(st|nd|rd|th))$'
               AND parts[4] IN ({directionals_in})
               AND parts[5] ~ '^([0-9]{{1,5}}[a-z]?|[a-z][0-9]{{1,5}}[a-z]?)$'
               AND parts[5] !~ '^0*[1-9][0-9]*(st|nd|rd|th)$' THEN
                inline_tail_at := 5;
                EXIT inline_tail;
            END IF;
            FOR part_at IN REVERSE part_count..3 LOOP
                IF parts[part_at] IN ({inline_suffixes_in}) THEN
                    suffix_at := part_at;
                    EXIT;
                END IF;
                IF parts[part_at] IN ({tpke_byp_suffixes_in})
                   AND NOT (parts[part_at - 1] IN ({route_prefixes_in}))
                   AND NOT (parts[part_at - 1] IN ({directionals_in})) THEN
                    suffix_at := part_at;
                    EXIT;
                END IF;
            END LOOP;
            EXIT inline_tail WHEN suffix_at IS NULL
                OR suffix_at = part_count
                OR parts[suffix_at - 1] IN ({route_prefixes_in});
            tail_at := suffix_at + 1;
            IF parts[tail_at] IN ({directionals_in}) AND tail_at < part_count THEN
                tail_at := tail_at + 1;
            END IF;
            t0 := parts[tail_at];
            t1 := parts[tail_at + 1];
            EXIT inline_tail WHEN part_count - tail_at > 1
                OR t0 IN ({units_and_suffixes_in})
                OR COALESCE(t1 IN ({units_and_suffixes_in}), false);
            IF (
                t1 IS NULL
                AND t0 !~ '^0*[1-9][0-9]*(st|nd|rd|th|h)$'
                AND (
                    (t0 ~ '^[a-z]$' AND NOT (t0 IN ({compass_letters_in})))
                    OR t0 ~ '^([0-9]{{1,5}}[a-z]?|[a-z][0-9]{{1,5}}[a-z]?)$'
                )
            ) OR (
                t1 IS NOT NULL
                AND (
                    (t0 ~ '^[0-9]{{1,5}}$' AND t1 ~ '^[a-z]$')
                    OR (t0 ~ '^[a-z]$' AND NOT (t0 IN ({compass_letters_in})) AND t1 ~ '^[0-9]{{1,5}}$')
                )
            ) THEN
                inline_tail_at := tail_at;
            END IF;
        END;"""


def inline_unit_tail_v7_sql(
    parts_sql: str,
    *,
    excluded_suffixes: frozenset[str],
    route_prefixes: frozenset[str],
    compass_letters: frozenset[str],
) -> str:
    """Emit V7 inline trailing unit finder supporting numeric grids and named turnpikes/bypasses."""
    inline_suffixes = {key for key, mapped in PUB28_STREET_SUFFIX_MAP.items() if mapped not in excluded_suffixes}
    tpke_byp_suffixes = {key for key, mapped in PUB28_STREET_SUFFIX_MAP.items() if mapped in {"tpke", "byp"}}
    return _INLINE_UNIT_TAIL_TEMPLATE.format(
        parts_sql=parts_sql,
        directionals_in=sql_in_list(set(PUB28_DIRECTIONAL_MAP)),
        inline_suffixes_in=sql_in_list(inline_suffixes),
        tpke_byp_suffixes_in=sql_in_list(tpke_byp_suffixes),
        route_prefixes_in=sql_in_list(route_prefixes),
        units_and_suffixes_in=sql_in_list(set(PUB28_UNIT_DESIGNATOR_MAP) | set(PUB28_STREET_SUFFIX_MAP)),
        compass_letters_in=sql_in_list(compass_letters),
    )


def _has_route_sql(parts: str, *, named_only: bool, ruleset_version: int = 9) -> str:
    base_set = V7_NAMED_ROUTE_DESIGNATOR_TOKENS if named_only else V7_ROUTE_DESIGNATOR_TOKENS
    route_set = base_set if ruleset_version >= 9 else (base_set - {"rm"})
    return rf"""EXISTS (
        SELECT 1 FROM generate_subscripts({parts}, 1) AS r_at
         WHERE r_at >= 2 AND {parts}[r_at] IN ({sql_in_list(route_set)})
           AND COALESCE({parts}[r_at + 1], '') ~ '[0-9]')"""


def _named_street_type_v7_sql(parts: str, *, ruleset_version: int = 9) -> str:
    suffixes = sql_in_list(set(PUB28_STREET_SUFFIX_MAP))
    directionals = sql_in_list(set(PUB28_DIRECTIONAL_MAP))
    return rf"""(EXISTS (
        SELECT 1 FROM generate_subscripts({parts}, 1) AS type_at
         WHERE type_at >= 2 AND {parts}[type_at] IN ({suffixes})
           AND (COALESCE({parts}[type_at + 1], '') ~ '[0-9]' OR EXISTS (
                SELECT 1 FROM generate_subscripts({parts}, 1) AS name_at
                 WHERE name_at >= 2 AND name_at < type_at
                   AND NOT ({parts}[name_at] IN ({directionals})))))
        OR {_has_route_sql(parts, named_only=True, ruleset_version=ruleset_version)})"""


_UNIT_DECISION_V7_TEMPLATE = r"""
    <<unit_decision_v7>>
    DECLARE
        l1 text := line1;
        l2 text := line2;
        l1_c text;
        l2_c text;
        t1 text[];
        t2 text[];
        m_line text[];
        in_pfx text;
        in_val text;
        out_u text;
        out_has_val boolean;
        l2_is_unit boolean := false;
        l1_is_unit boolean := false;
        phrase_parts text[];
        kept text[] := ARRAY[]::text[];
        dropped text[] := ARRAY[]::text[];
        bare text := '';
        phrase_at integer := 1;
        base_end integer;
        value_end integer;
        unit_value text;
        tok text;
        raw_nxt text;
        nxt text;
        pfx text;
        dir_ltr text;
        inline_tail_at integer;
        tail_src text;
        tail_u text;
        tail_rem text;
        tail_has_val boolean;
        peeled text[] := ARRAY[]::text[];
        st_work text;
        joined text;
        pmb_hit integer;
        rem_toks text[];
        bare_clean text;
        bare_norm text;
        peel_pass integer;{v9_raw_line_decls}
    BEGIN
        decided_unit := '';
        decided_street := '';
        {fold_l1}
        {fold_l2}

        -- Line pair cleanup
        <<line_pair_v7>>
        BEGIN
            t2 := array_remove(regexp_split_to_array(l2, '[^a-z0-9]+'), '');
            EXIT line_pair_v7 WHEN cardinality(t2) = 0;
            m_line := {floor_l2_match_sql};
            IF m_line IS NOT NULL AND COALESCE({qschema}.{floor_norm_fn}(m_line[1]), '') <> '' THEN
                l2_is_unit := true;{wing_l2_check_sql}
            ELSE
                m_line := CASE
                    WHEN {line2_pobox_hash_skip_sql} THEN NULL::text[]
                    ELSE regexp_match(l2, {unit_full_pat})
                END;
                IF m_line IS NOT NULL THEN
                    in_pfx := COALESCE(m_line[1], m_line[3]);
                    in_val := COALESCE(m_line[2], m_line[4], m_line[5], m_line[6], '');
                    {parse_unit_sql}
                    l2_is_unit := (out_u <> '');
                END IF;
            END IF;
            EXIT line_pair_v7 WHEN l2_is_unit;
            t1 := array_remove(regexp_split_to_array(l1, '[^a-z0-9]+'), '');
            IF cardinality(t1) > 0 AND t1 = t2 THEN
                l2 := '';
                EXIT line_pair_v7;
            END IF;
            l1_c := btrim(regexp_replace(l1, '\s+', ' ', 'g'));
            l2_c := btrim(regexp_replace(l2, '\s+', ' ', 'g'));
            IF l1_c <> '' AND l2_c <> '' AND right(l1_c, length(l2_c) + 1) = ' ' || l2_c THEN
                IF cardinality(t2) = 1 AND t2[1] IN ({directionals_in}) THEN
                    l2 := '';
                END IF;
                EXIT line_pair_v7;
            END IF;
            IF cardinality(t1) > 0
               AND t1[1] !~ '^[0-9]+[a-z]?$'
               AND NOT (t1[1] IN ({cardinals_in}))
               AND cardinality(t2) >= 3
               AND t2[1] ~ '^[0-9]+[a-z]?$'
               AND (t2[2:] && ARRAY[{suffixes_in}] OR {has_route_t2}) THEN
                m_line := {floor_l1_match_sql};
                IF m_line IS NOT NULL AND COALESCE({qschema}.{floor_norm_fn}(m_line[1]), '') <> '' THEN
                    l1_is_unit := true;{wing_l1_check_sql}
                ELSE
                    m_line := regexp_match(l1, {unit_full_pat});
                    IF m_line IS NOT NULL THEN
                        in_pfx := COALESCE(m_line[1], m_line[3]);
                        in_val := COALESCE(m_line[2], m_line[4], m_line[5], m_line[6], '');
                        {parse_unit_sql}
                        l1_is_unit := (out_u <> '');
                    END IF;
                END IF;
                l1_c := l1;
                l1 := l2;
                l2 := CASE WHEN l1_is_unit THEN l1_c ELSE '' END;
                EXIT line_pair_v7;
            END IF;
            EXIT line_pair_v7 WHEN cardinality(t1) < 2 OR t1[1] !~ '^[0-9]+[a-z]?$'
                OR NOT (t1[2:] && ARRAY[{suffixes_in}] OR {has_route_t1});
            {inline_both}
            EXIT line_pair_v7 WHEN inline_tail_at IS NOT NULL;{line2_route_hash_exit_sql}
            phrase_parts := ARRAY(
                SELECT found.part[1]
                  FROM regexp_matches(l2, '(#|(?<=[a-z0-9])-[a-z0-9]+|[a-z0-9]+)', 'g')
                       WITH ORDINALITY AS found(part, at)
                 ORDER BY found.at
            );
            phrase_parts := ARRAY(
                SELECT found.part
                  FROM unnest(phrase_parts) WITH ORDINALITY AS found(part, at)
                 WHERE found.part <> '#' OR found.at = 1
                    OR ({qschema}.addr_unit_prefix_v1(ltrim(phrase_parts[found.at::integer - 1], '-')) IS NULL
                        AND NOT (ltrim(phrase_parts[found.at::integer - 1], '-') IN ('box', 'pmb', 'pobox')))
                 ORDER BY found.at
            );
            WHILE phrase_at <= cardinality(phrase_parts) LOOP
                tok := ltrim(phrase_parts[phrase_at], '-');
                raw_nxt := ltrim(COALESCE(phrase_parts[phrase_at + 1], ''), '-');
                pfx := {qschema}.addr_unit_prefix_v1(tok);
                IF pfx IS NOT NULL AND raw_nxt IN ('no', 'num', 'number') AND phrase_at + 2 <= cardinality(phrase_parts) THEN
                    base_end := phrase_at + 2;
                    IF phrase_parts[base_end] = '#' AND base_end + 1 <= cardinality(phrase_parts) THEN
                        base_end := base_end + 1;
                    END IF;
                    nxt := ltrim(phrase_parts[base_end], '-');
                    base_end := base_end + 1;
                ELSE
                    nxt := raw_nxt;
                    base_end := phrase_at + 2;
                END IF;
                unit_value := nxt;
                value_end := base_end;
                WHILE COALESCE(phrase_parts[value_end], '') ~ '^-' LOOP
                    unit_value := unit_value || phrase_parts[value_end];
                    value_end := value_end + 1;
                END LOOP;
                dir_ltr := CASE WHEN pfx IN ({dir_prefixes_in}) AND length(nxt) > 1 THEN ({dir_case_nxt}) ELSE NULL END;
                IF nxt IN ({floor_words_in})
                   AND COALESCE({qschema}.addr_floor_value_norm_v1(tok), '') <> '' THEN
                    kept := kept || ARRAY[tok, 'floor'];
                    phrase_at := phrase_at + 2;
                ELSIF pfx = 'fl' AND COALESCE({qschema}.addr_floor_value_norm_v1(nxt), '') <> '' THEN
                    kept := kept || ARRAY[nxt, 'floor'];
                    phrase_at := base_end;{wing_phrase_elsif_sql}
                ELSIF pfx IS NOT NULL AND (
                    unit_value ~ '[0-9]'
                    OR (pfx IN ({single_letter_in}) AND nxt ~ '^[a-z]$')
                    OR dir_ltr IS NOT NULL
                ) THEN
                    IF dir_ltr IS NOT NULL THEN
                        unit_value := dir_ltr;
                    END IF;
                    kept := kept || ARRAY[pfx, unit_value];
                    phrase_at := value_end;
                    IF COALESCE(phrase_parts[phrase_at], '') <> ''
                       AND NOT (ltrim(COALESCE(phrase_parts[phrase_at + 1], ''), '-') IN ({floor_words_in})
                                AND COALESCE({qschema}.addr_floor_value_norm_v1(phrase_parts[phrase_at]), '') <> '')
                       AND (
                           phrase_parts[phrase_at] ~ '^[a-z]$'
                           OR (unit_value ~ '^[a-z]$' AND phrase_parts[phrase_at] ~ '^[0-9]{{1,5}}[a-z]?$')
                       ) THEN
                        kept[cardinality(kept)] := kept[cardinality(kept)] || '-' || phrase_parts[phrase_at];
                        phrase_at := phrase_at + 1;
                    END IF;
                ELSIF phrase_at = 1 AND tok ~ '^([0-9]{{1,5}}[a-z]?|[a-z][0-9]{{1,5}}[a-z]?)$' THEN
                    bare := tok;
                    phrase_at := phrase_at + 1;
                ELSIF tok IN ('box', 'pmb', 'pobox') AND nxt ~ '^[0-9]+$' THEN
                    dropped := dropped || tok;
                    phrase_at := phrase_at + 2;
                ELSE
                    EXIT line_pair_v7 WHEN tok ~ '[0-9]' OR (pfx IS NOT NULL AND nxt ~ '^[a-z]$');
                    dropped := dropped || tok;
                    phrase_at := phrase_at + 1;
                END IF;
            END LOOP;
            EXIT line_pair_v7 WHEN cardinality(dropped) = 0
                OR array_to_string(dropped, ' ') !~ '[a-z0-9]{{2}}'
                OR dropped <@ ARRAY[{street_words_in}]
                OR (dropped[cardinality(dropped) - (dropped[cardinality(dropped)] IN ({directionals_in}))::integer]
                        IN ({suffixes_in})
                    AND NOT {named_street_t1});
            IF bare = '' THEN
                l2 := array_to_string(kept, ' ');
                EXIT line_pair_v7;
            END IF;
            EXIT line_pair_v7 WHEN cardinality(kept) > 0;
            {inline_bare}
            IF inline_tail_at IS NOT NULL THEN
                l2 := bare;
            END IF;
        END;

        -- Primary unit selection
        <<pick_primary>>
        BEGIN
            IF l2 <> '' THEN
                IF strpos(l2, 'fl') > 0 THEN
                    m_line := {floor_l2_match_sql};
                    IF m_line IS NOT NULL AND COALESCE({qschema}.{floor_norm_fn}(m_line[1]), '') <> '' THEN
                        out_u := 'fl' || {qschema}.{floor_norm_fn}(m_line[1]);
                        peeled := ARRAY[out_u];
                        tail_src := ' ' || l1 || ' ';
                        {tail_unit_sql}
                        st_work := CASE WHEN tail_u = out_u THEN tail_rem ELSE tail_src END;
                        EXIT pick_primary;
                    END IF;
                END IF;{wing_l2_block_sql}

                m_line := CASE
                    WHEN {line2_pobox_hash_skip_sql} THEN NULL::text[]
                    ELSE regexp_match(l2, {unit_full_pat})
                END;
                IF m_line IS NOT NULL THEN
                    in_pfx := COALESCE(m_line[1], m_line[3]);
                    in_val := COALESCE(m_line[2], m_line[4], m_line[5], m_line[6], '');
                    IF {line2_pmb_guard_sql} THEN
                        rem_toks := array_remove(regexp_split_to_array(l1, '[^a-z0-9]+'), '');{line2_hash_guard_prep_sql}
                        IF (
                            in_pfx <> 'ms'
                            OR cardinality(rem_toks) = 0
                            OR right(rtrim(l1), 1) IN (',', '#')
                            OR rem_toks[2:] && ARRAY[{suffixes_in}]
                            OR {has_route_rem}
                            OR rem_toks[1] !~ '^[0-9]+[a-z]?$'
                        ) {line2_rm_guard_sql} THEN
                            {parse_unit_sql}
                            IF out_u <> '' THEN
                                peeled := ARRAY[out_u];
                                tail_src := ' ' || l1 || ' ';
                                {tail_unit_sql}
                                st_work := CASE WHEN tail_u = out_u THEN tail_rem ELSE tail_src END;
                            ELSE
                                decided_unit := '';
                                decided_street := ' ' || l1 || ' ' || l2 || ' ';
                                EXIT unit_decision_v7;
                            END IF;
                            EXIT pick_primary;
                        END IF;
                    END IF;
                END IF;

                l1_c := btrim(regexp_replace(l1, '\s+', ' ', 'g'));
                l2_c := btrim(regexp_replace(l2, '\s+', ' ', 'g'));
                IF l1_c <> '' AND l2_c <> '' AND (
                    right(l1_c, length(l2_c) + 1) = ' ' || l2_c
                    OR right(l1_c, length(l2_c) + 1) = '#' || l2_c
                ) THEN
                    bare_clean := regexp_replace(l2_c, '[^a-z0-9]', '', 'g');
                    IF bare_clean <> '' THEN
                        bare_norm := regexp_replace(bare_clean, '^0+([1-9][0-9]*[a-z]?)$', '\1');
                        tail_src := ' ' || l1_c || ' ';
                        {tail_unit_sql}
                        IF tail_u <> '' AND EXISTS (
                            SELECT 1 FROM unnest(ARRAY[{unit_vals_in}]) AS p(val)
                             WHERE tail_u IN (p.val || bare_clean, p.val || bare_norm)
                        ) THEN
                            peeled := ARRAY[tail_u];
                            st_work := tail_rem;
                            EXIT pick_primary;
                        END IF;
                    END IF;
                END IF;

                IF l1_c <> '' AND l2_c <> '' AND (l1_c = l2_c OR right(l1_c, length(l2_c) + 1) = ' ' || l2_c) THEN
                    tail_src := ' ' || l2_c || ' ';
                    {tail_unit_sql}
                    IF tail_u <> '' THEN
                        out_u := tail_u;
                        peeled := ARRAY[out_u];
                        tail_src := ' ' || l1_c || ' ';
                        {tail_unit_sql}
                        st_work := CASE WHEN tail_u = out_u THEN tail_rem ELSE tail_src END;
                        EXIT pick_primary;
                    END IF;
                END IF;
            END IF;

            joined := ' ' || l1 || ' ' || l2 || ' ';
{joined_pmb_strip_sql}
            tail_src := joined;
            {tail_unit_sql}
            IF tail_u <> '' AND (tail_has_val OR btrim(l2) = '') THEN
                peeled := ARRAY[tail_u];
                st_work := tail_rem || ' ';
                EXIT pick_primary;
            END IF;

            decided_unit := '';
            decided_street := joined;
            EXIT unit_decision_v7;
        END;

        -- Compound unit peeling
        FOR peel_pass IN 1..{peel_passes} LOOP
{peel_pmb_strip_sql}
            tail_src := st_work;
            {tail_unit_sql}
            EXIT WHEN tail_u = '';
            rem_toks := array_remove(regexp_split_to_array(tail_rem, '[^a-z0-9]+'), '');
            EXIT WHEN cardinality(rem_toks) < 2 OR NOT (rem_toks[1] ~ '^[0-9]+[a-z]?$' OR rem_toks[1] = 'pobox');
            EXIT WHEN NOT tail_has_val{peel_valueless_guard_sql};
            peeled := peeled || tail_u;
            st_work := tail_rem || ' ';
        END LOOP;

{combine_units_sql}
        decided_street := st_work;
    END;"""


def _v7_pmb_strip_sql(var_name: str, pmb_tail_pat: str, *, continue_loop: bool) -> str:
    """Emit the legacy V7/V8 trailing-PMB strip snippet."""
    continue_line = "\n                        CONTINUE;" if continue_loop else ""
    return rf"""            IF strpos({var_name}, 'pmb') > 0 AND strpos({var_name}, 'pobox') = 0 THEN
                pmb_hit := regexp_instr({var_name}, {pmb_tail_pat}, 1);
                IF pmb_hit > 0 THEN
                    rem_toks := array_remove(regexp_split_to_array(left({var_name}, pmb_hit - 1), '[^a-z0-9]+'), '');
                    IF cardinality(rem_toks) >= 2 THEN
                        {var_name} := left({var_name}, pmb_hit - 1) || ' ';{continue_line}
                    END IF;
                END IF;
            END IF;"""


def _joined_pobox_v9_sql() -> str:
    return r"""            IF l1 <> '' AND l2 <> '' THEN
                IF l1 = raw_n1 AND l2 = raw_n2 THEN
                    joined := ' ' || raw_f1 || ' ' || raw_f2 || ' ';
                END IF;
                IF strpos(joined, 'p') > 0 THEN
                    IF strpos(joined, 'post') > 0 AND strpos(joined, 'x') > 0 THEN
                        joined := regexp_replace(
                            joined, '\mpost\s+office\s+b[\s./,:;_-]*o[\s./,:;_-]*x(?:(?=[0-9])|\M\.?)', ' pobox ', 'g'
                        );
                    END IF;
                    IF strpos(joined, 'b') > 0 AND strpos(joined, 'o') > 0 AND strpos(joined, 'x') > 0 THEN
                        joined := regexp_replace(
                            joined, '\mp\s*\.?\s*o\s*\.?\s*b[\s./,:;_-]*o[\s./,:;_-]*x(?:(?=[0-9])|\M\.?)', ' pobox ', 'g'
                        );
                    END IF;
                    IF strpos(joined, '.') > 0 THEN
                        joined := regexp_replace(joined, '\mp\s*\.\s*o\s*\.\s*b\M\.?', ' pobox ', 'g');
                    END IF;
                    IF strpos(joined, 'pob') > 0 THEN
                        joined := regexp_replace(joined, '\mpob\M\.?', ' pobox ', 'g');
                    END IF;
                    IF strpos(joined, 'pobox') > 0 AND strpos(joined, '#') > 0 THEN
                        joined := regexp_replace(joined, '\mpobox\.?\s*(?:no\.?\s*)?#\s*([0-9a-z]+)', 'pobox \1', 'g');
                    END IF;
                END IF;
                IF strpos(joined, 'm') > 0 THEN
                    IF strpos(joined, 'mail') > 0 THEN
                        joined := regexp_replace(
                            joined,
                            '\mmail\s+stop\M\.?(?=\s*[-:/#]?\s*(?:(?:no|num|number)\.?\s*)?(?:#\s*)?[a-z]?-?[0-9])',
                            ' mailstop ',
                            'g'
                        );
                    END IF;
                    IF strpos(joined, '/') > 0 THEN
                        joined := regexp_replace(
                            joined,
                            '\mm\s*/\s*s\M\.?(?=\s*[-:/#]?\s*[a-z]?-?[0-9])',
                            ' mailstop ',
                            'g'
                        );
                    END IF;
                    IF strpos(joined, '#') > 0 THEN
                        joined := regexp_replace(
                            joined,
                            '#\s*ms\M\.?(?=\s*[-:/#]?\s*[a-z]?-?[0-9])',
                            ' mailstop ',
                            'g'
                        );
                    END IF;
                END IF;
            END IF;"""


def _line2_route_hash_guard_sql(directionals_in: str) -> tuple[str, str, str]:
    """Return PL/pgSQL line-pair exit, prep, and predicate fragments guarding split-line route ``#`` and ``RM``."""
    route_pat = sql_literal(_ROUTE_HASH_CANON_SQL_PAT)
    route_can_peel = _route_hash_can_peel_sql("l1_hash_pre", "l1_hash_toks", directionals_in=directionals_in)
    line_pair_exit_sql = (
        f"\n            IF strpos(l2, '#') > 0 THEN"
        f"\n                l2_hscan := 1;"
        f"\n                LOOP"
        f"\n                    l2_hrel := strpos(substring(l2 FROM l2_hscan), '#');"
        f"\n                    EXIT WHEN l2_hrel = 0;"
        f"\n                    l1_hash_pre := l1 || ' ' || left(l2, l2_hscan + l2_hrel - 2);"
        f"\n                    IF l1_hash_pre ~ {route_pat} THEN"
        f"\n                        l1_hash_pre := regexp_replace(l1_hash_pre, {route_pat}, '\\1');"
        f"\n                        l1_hash_toks := array_remove(regexp_split_to_array(l1_hash_pre, '[^a-z0-9]+'), '');"
        f"\n                        EXIT line_pair_v7 WHEN NOT ({route_can_peel});"
        f"\n                    END IF;"
        f"\n                    l2_hscan := l2_hscan + l2_hrel;"
        f"\n                END LOOP;"
        f"\n            END IF;"
    )
    prep_sql = (
        f"\n                        l1_hash_guarded := false;"
        f"\n                        IF in_pfx = '#' AND l1 ~ {route_pat} THEN"
        f"\n                            l1_hash_pre := regexp_replace(l1, {route_pat}, '\\1');"
        f"\n                            l1_hash_toks := array_remove(regexp_split_to_array(l1_hash_pre, '[^a-z0-9]+'), '');"
        f"\n                            l1_hash_guarded := NOT ({route_can_peel});"
        f"\n                        END IF;"
    )
    pred_sql = (
        f"AND (in_pfx <> 'rm' OR {_route_hash_can_peel_sql('l1', 'rem_toks', directionals_in=directionals_in)}) "
        f"AND NOT l1_hash_guarded"
    )
    return line_pair_exit_sql, prep_sql, pred_sql


def _combine_units_sql(pfx_case: str, rank_case: str, *, ruleset_version: int) -> str:
    """Return PL/pgSQL combining peeled units into ``decided_unit`` for V7, V8, or V9."""
    if ruleset_version >= 9:
        return rf"""        WITH uniq AS (
            SELECT DISTINCT u, ({pfx_case}) AS u_kind, ({rank_case}) AS rnk
              FROM unnest(peeled) AS t(u)
             WHERE u <> ''
        ),
        flags AS (
            SELECT (st_work ~ '[a-z0-9]') AS has_street
        )
        SELECT COALESCE(
            string_agg(uniq.u, '~' ORDER BY uniq.rnk, uniq.u_kind COLLATE "C", uniq.u COLLATE "C"),
            ''
        )
          INTO decided_unit
          FROM uniq, flags
         WHERE NOT flags.has_street
            OR uniq.u_kind IN ('ste', 'unit', 'apt', 'rm', 'bldg', 'twr', 'pav', 'pmb');"""
    if ruleset_version <= 7:
        return rf"""        SELECT COALESCE(string_agg(u, '' ORDER BY ({rank_case}), ({pfx_case}), u), '')
          INTO decided_unit
          FROM (SELECT DISTINCT u FROM unnest(peeled) AS t(u) WHERE u <> '') AS uniq;"""
    return rf"""        WITH uniq AS (
            SELECT DISTINCT u, ({pfx_case}) AS u_kind, ({rank_case}) AS rnk
              FROM unnest(peeled) AS t(u)
             WHERE u <> ''
        ),
        flags AS (
            SELECT
                (st_work ~ '[a-z0-9]') AS has_street,
                EXISTS (SELECT 1 FROM uniq WHERE uniq.u_kind IN ('ste', 'unit', 'apt')) AS has_tenant
        )
        SELECT COALESCE(string_agg(uniq.u, '' ORDER BY uniq.rnk, uniq.u_kind, uniq.u), '')
          INTO decided_unit
          FROM uniq, flags
         WHERE NOT flags.has_street
            OR (flags.has_tenant AND uniq.u_kind IN ('ste', 'unit', 'apt'))
            OR (NOT flags.has_tenant AND uniq.u_kind IN ('bldg', 'twr', 'pav'));"""


def _unit_decision_ruleset_fragments_sql(
    *,
    ruleset_version: int,
    rank_case: str,
    pfx_case: str,
    directionals_in: str,
    pmb_tail_pat: str,
) -> dict[str, str]:
    """Return ruleset-specific route/RM guard, PMB strip, and unit combination SQL blocks."""
    combine_units_sql = _combine_units_sql(pfx_case, rank_case, ruleset_version=ruleset_version)
    if ruleset_version >= 9:
        line2_route_hash_exit_sql, line2_hash_guard_prep_sql, line2_rm_guard_sql = _line2_route_hash_guard_sql(
            directionals_in
        )
        return {
            "line2_route_hash_exit_sql": line2_route_hash_exit_sql,
            "line2_hash_guard_prep_sql": line2_hash_guard_prep_sql,
            "line2_rm_guard_sql": line2_rm_guard_sql,
            "line2_pobox_hash_skip_sql": (
                "((l1 ~ '^\\s*pobox(?:\\s*\\.?\\s*no\\.?)?\\s*$' AND l2 ~ '^\\s*#') "
                "OR (l1 ~ '\\mmail\\.?\\s*$' AND l2 ~ '^\\s*stop\\M\\.?\\s*[-:/#]?\\s*(?:(?:no|num|number)\\.?\\s*)?(?:#\\s*)?[a-z]?-?[0-9]'))"
            ),
            "joined_pmb_strip_sql": _joined_pobox_v9_sql(),
            "peel_pmb_strip_sql": "",
            "combine_units_sql": combine_units_sql,
        }
    return {
        "line2_route_hash_exit_sql": "",
        "line2_hash_guard_prep_sql": "",
        "line2_rm_guard_sql": "",
        "line2_pobox_hash_skip_sql": "FALSE",
        "joined_pmb_strip_sql": _v7_pmb_strip_sql("joined", pmb_tail_pat, continue_loop=False),
        "peel_pmb_strip_sql": _v7_pmb_strip_sql("st_work", pmb_tail_pat, continue_loop=True),
        "combine_units_sql": combine_units_sql,
    }


def _line_fold_fragments_sql(ruleset_version: int) -> dict[str, str]:
    is_v9 = ruleset_version >= 9
    return {
        "v9_raw_line_decls": (
            "\n        raw_f1 text;\n        raw_f2 text;\n        raw_n1 text;\n        raw_n2 text;"
            "\n        l1_hash_guarded boolean := false;\n        l1_hash_pre text;\n        l1_hash_toks text[];"
            "\n        l2_hscan integer;\n        l2_hrel integer;"
            if is_v9
            else ""
        ),
        "fold_l1": fold_and_pobox_sql(
            "l1",
            ruleset_version=ruleset_version,
            save_folded_var="raw_f1" if is_v9 else None,
            save_norm_var="raw_n1" if is_v9 else None,
        ),
        "fold_l2": fold_and_pobox_sql(
            "l2",
            ruleset_version=ruleset_version,
            save_folded_var="raw_f2" if is_v9 else None,
            save_norm_var="raw_n2" if is_v9 else None,
        ),
    }


def _floor_wing_decision_fragments_sql(
    qschema: str, tail_unit_sql: str, named_street_rem: str, *, ruleset_version: int
) -> dict[str, str]:
    floor_list_pat = _floor_list_sql_pattern()
    if ruleset_version < 8:
        floor_full_pat = sql_literal(rf"^\s*\(?\s*({FLOOR_VALUE_V7_PATTERN})\s+(?:floor|flr|fl)\.?\s*\)?[-\s.,;:]*$")
        return {
            "floor_l1_match_sql": f"regexp_match(l1, {floor_full_pat})",
            "floor_l2_match_sql": f"regexp_match(l2, {floor_full_pat})",
            "floor_norm_fn": "addr_floor_value_norm_v1",
            "floor_words_in": "'floor', 'fl', 'flr'",
            "wing_phrase_elsif_sql": "",
            "wing_l1_check_sql": "",
            "wing_l2_check_sql": "",
            "wing_l2_block_sql": "",
            "peel_passes": "4",
            "peel_valueless_guard_sql": "",
        }
    floor_full_pat = sql_literal(rf"^\s*\(?\s*({floor_list_pat})\s+(?:floors|floor|flr|fl)\.?\s*\)?[-\s.,;:]*$")
    floor_pfx_full_pat = sql_literal(
        rf"^\s*\(?\s*(?:floors|floor|flr|fl)\.?(?:\s*[-:/#]\s*|\s+)({floor_list_pat})\s*\)?[-\s.,;:]*$"
    )
    wing_full_pat = sql_literal(rf"^\s*\(?\s*({WING_VALUE_V7_PATTERN})\s+wing\.?\s*\)?[-\s.,;:]*$")
    return {
        "floor_l1_match_sql": f"COALESCE(regexp_match(l1, {floor_full_pat}), regexp_match(l1, {floor_pfx_full_pat}))",
        "floor_l2_match_sql": f"COALESCE(regexp_match(l2, {floor_full_pat}), regexp_match(l2, {floor_pfx_full_pat}))",
        "floor_norm_fn": "addr_floor_list_norm_v1",
        "floor_words_in": "'floor', 'floors', 'fl', 'flr'",
        "wing_phrase_elsif_sql": (
            f"\n                ELSIF nxt = 'wing' AND COALESCE({qschema}.addr_wing_value_norm_v1(tok), '') <> '' THEN"
            f"\n                    kept := kept || ARRAY['wing', substring({qschema}.addr_wing_value_norm_v1(tok) FROM 5)];"
            "\n                    phrase_at := phrase_at + 2;"
        ),
        "wing_l1_check_sql": (
            f"\n                ELSIF regexp_match(l1, {wing_full_pat}) IS NOT NULL"
            f" AND COALESCE({qschema}.addr_wing_value_norm_v1((regexp_match(l1, {wing_full_pat}))[1]), '') <> '' THEN"
            f"\n                    l1_is_unit := true;"
        ),
        "wing_l2_check_sql": (
            f"\n            ELSIF regexp_match(l2, {wing_full_pat}) IS NOT NULL"
            f" AND COALESCE({qschema}.addr_wing_value_norm_v1((regexp_match(l2, {wing_full_pat}))[1]), '') <> '' THEN"
            f"\n                l2_is_unit := true;"
        ),
        "wing_l2_block_sql": (
            f"\n                IF strpos(l2, 'wing') > 0 THEN"
            f"\n                    m_line := regexp_match(l2, {wing_full_pat});"
            f"\n                    IF m_line IS NOT NULL AND COALESCE({qschema}.addr_wing_value_norm_v1(m_line[1]), '') <> '' THEN"
            f"\n                        out_u := {qschema}.addr_wing_value_norm_v1(m_line[1]); peeled := ARRAY[out_u];"
            f"\n                        tail_src := ' ' || l1 || ' '; {tail_unit_sql}"
            f"\n                        st_work := CASE WHEN tail_u = out_u THEN tail_rem ELSE tail_src END; EXIT pick_primary;"
            f"\n                    END IF;\n                END IF;"
        ),
        "peel_passes": "6",
        "peel_valueless_guard_sql": f" AND NOT ({named_street_rem} OR right(rtrim(tail_rem), 1) = ',')",
    }


def unit_decision_v7_sql(
    qschema: str,
    *,
    cardinal_words: set[str],
    excluded_suffixes: frozenset[str],
    route_prefixes: frozenset[str],
    compass_letters: frozenset[str],
    ruleset_version: int = 9,
) -> str:
    """Emit the shared V7/V8/V9 PL/pgSQL unit-decision block producing ``decided_unit`` and ``decided_street``."""
    rank_case, pfx_case = _unit_rank_case_sql(ruleset_version=ruleset_version)
    directionals_in = sql_in_list(set(PUB28_DIRECTIONAL_MAP))
    pmb_tail_pat = sql_literal(r"(^|[-\s,(/])pmb\.?\s*[-:/#]?\s*(?:#\s*)?[0-9]+[a-z]?\s*\)?[-\s.,;:]*$")
    ruleset_fragments_by_name = _unit_decision_ruleset_fragments_sql(
        ruleset_version=ruleset_version,
        rank_case=rank_case,
        pfx_case=pfx_case,
        directionals_in=directionals_in,
        pmb_tail_pat=pmb_tail_pat,
    )
    inline_args_map = dict(
        excluded_suffixes=excluded_suffixes, route_prefixes=route_prefixes, compass_letters=compass_letters
    )
    tail_unit_sql = tail_unit_block_sql(qschema, ruleset_version=ruleset_version)
    named_street_rem = _named_street_type_v7_sql("rem_toks", ruleset_version=ruleset_version)
    return _UNIT_DECISION_V7_TEMPLATE.format(
        qschema=qschema,
        **_line_fold_fragments_sql(ruleset_version),
        **ruleset_fragments_by_name,
        **_floor_wing_decision_fragments_sql(qschema, tail_unit_sql, named_street_rem, ruleset_version=ruleset_version),
        unit_full_pat=sql_literal(
            rf"^\s*\(?\s*{_unit_body_sql_pattern(ruleset_version=ruleset_version)}\s*\)?[-\s.,;:]*$"
        ),
        suffixes_in=sql_in_list(set(PUB28_STREET_SUFFIX_MAP)),
        directionals_in=directionals_in,
        street_words_in=sql_in_list(set(PUB28_STREET_SUFFIX_MAP) | set(PUB28_DIRECTIONAL_MAP)),
        single_letter_in=sql_in_list(
            V7_SINGLE_LETTER_UNIT_PREFIXES if ruleset_version >= 8 else _V7_SINGLE_LETTER_PREFIXES
        ),
        dir_prefixes_in=sql_in_list(V7_DIR_WORD_UNIT_PREFIXES if ruleset_version >= 8 else _V7_DIR_WORD_PREFIXES),
        unit_vals_in=sql_in_list(
            set(PUB28_UNIT_DESIGNATOR_MAP.values())
            if ruleset_version >= 8
            else set(PUB28_UNIT_DESIGNATOR_MAP.values()) - {"twr", "pav", "pmb", "wing"}
        ),
        cardinals_in=sql_in_list(cardinal_words),
        dir_case_nxt=_dir_word_case_sql("nxt"),
        parse_unit_sql=parse_unit_block_sql(qschema, ruleset_version=ruleset_version),
        tail_unit_sql=tail_unit_sql,
        has_route_t1=_has_route_sql("t1", named_only=False, ruleset_version=ruleset_version),
        has_route_t2=_has_route_sql("t2", named_only=False, ruleset_version=ruleset_version),
        has_route_rem=_has_route_sql("rem_toks", named_only=False, ruleset_version=ruleset_version),
        named_street_t1=_named_street_type_v7_sql("t1", ruleset_version=ruleset_version),
        line2_pmb_guard_sql="TRUE" if ruleset_version >= 9 else "NOT (in_pfx = 'pmb' AND strpos(l1, 'pobox') > 0)",
        inline_both=inline_unit_tail_v7_sql("t1 || t2", **inline_args_map),
        inline_bare=inline_unit_tail_v7_sql("t1 || bare", **inline_args_map),
    )


def v9_street_tokens_array_sql(raw_expr: str) -> str:
    """Emit a pure-SQL ARRAY(...) expression preserving matcher-relevant numeric separators."""
    unit_desig_in = sql_in_list(set(PUB28_UNIT_DESIGNATOR_MAP))
    can_join = (
        "tok ~ '^[0-9]+[a-z]?$' AND ("
        "(raw_ord >= 4 AND prev_tok ~ '^[a-z]*[0-9]+[a-z]?$') "
        "OR (raw_ord = 3 AND prev_tok ~ '^[a-z]+[0-9]+[a-z]?$'))"
    )
    not_unit_ctx = f"COALESCE(prev_non_digit, '') NOT IN ({unit_desig_in})"
    return (
        "ARRAY("
        "SELECT string_agg("
        "CASE WHEN is_dash THEN '-' || tok "
        "WHEN is_cmpd THEN '/' || tok "
        "WHEN is_soft THEN '_' || tok "
        "WHEN is_other THEN ',' || tok "
        "ELSE tok END, '' ORDER BY raw_ord) "
        "FROM ("
        "SELECT tok, raw_ord, is_dash, is_cmpd, is_soft, is_other, "
        "sum(CASE WHEN is_dash OR is_cmpd OR is_soft OR is_other THEN 0 ELSE 1 END) OVER (ORDER BY raw_ord) AS grp "
        "FROM ("
        "SELECT tok, raw_ord, "
        f"({can_join} AND sep ~ '^\\s*-\\s*$') AS is_dash, "
        f"({can_join} AND NOT (sep ~ '^\\s*-\\s*$') AND sep ~ '[&/+-]') AS is_cmpd, "
        f"({can_join} AND sep ~ '^\\s+$' AND {not_unit_ctx}) AS is_soft, "
        f"({can_join} AND sep <> '' AND NOT (sep ~ '[&/+-]') AND NOT (sep ~ '^\\s+$') AND {not_unit_ctx}) AS is_other "
        "FROM ("
        "SELECT parts[1] AS sep, parts[2] AS tok, raw_ord, "
        "lag(parts[2]) OVER (ORDER BY raw_ord) AS prev_tok, "
        "first_value(parts[2]) OVER (PARTITION BY nd_grp ORDER BY raw_ord) AS prev_non_digit "
        "FROM ("
        "SELECT parts, raw_ord, "
        "sum(CASE WHEN parts[2] !~ '^[a-z]*[0-9]+[a-z]?$' THEN 1 ELSE 0 END) OVER (ORDER BY raw_ord) AS nd_grp "
        f"FROM regexp_matches(lower(COALESCE({raw_expr}, '')), '([^a-z0-9]*)([a-z0-9]+)', 'g') "
        "WITH ORDINALITY AS m(parts, raw_ord)"
        ") tagged"
        ") with_nd"
        ") stepped"
        ") grouped "
        "GROUP BY grp "
        "ORDER BY min(raw_ord)"
        ")"
    )


_EXPAND_STREET_TEXT_TEMPLATE = r"""
    <<expand_street_v7>>
    DECLARE
        raw_toks text[] := {raw_toks_expr};
        exp_toks text[] := ARRAY[]::text[];
        e_idx integer := 1;
        e_len integer := cardinality(raw_toks);
        e_tok text;
        e_nxt text;
        e_thr text;
        e_tens integer;
        e_uord integer;
        e_ucard integer;
        e_num integer;
        e_m text[];
        e_changed boolean := false;
    BEGIN
        WHILE e_idx <= e_len LOOP
            e_tok := raw_toks[e_idx];
            e_nxt := COALESCE(raw_toks[e_idx + 1], '');
            e_thr := COALESCE(raw_toks[e_idx + 2], '');
            e_tens := CASE e_tok {tens_cases} ELSE NULL END;
            IF e_tens IS NOT NULL AND e_thr <> '' THEN
                e_uord := CASE e_nxt {ord_cases} ELSE NULL END;
                IF e_uord IS NOT NULL AND (e_thr IN ({suffixes_in}) OR e_thr = 'mile') THEN
                    e_num := e_tens + e_uord;
                    exp_toks := exp_toks || (e_num::text || CASE (e_num % 10) {suf_cases} ELSE 'th' END);
                    e_changed := true;
                    e_idx := e_idx + 2;
                    CONTINUE;
                END IF;
                e_ucard := CASE e_nxt {card_cases} ELSE NULL END;
                IF e_ucard IS NOT NULL AND e_thr = 'mile' THEN
                    {mile_card_emit}
                    e_changed := true;
                    e_idx := e_idx + 2;
                    CONTINUE;
                END IF;
            END IF;
            IF e_nxt IN ({suffixes_in}) AND e_tok ~ '^(ne|nw|se|sw|n|s|e|w)0*[1-9][0-9]*(st|nd|rd|th)$' THEN
                e_m := regexp_match(e_tok, '^(ne|nw|se|sw|n|s|e|w)0*([1-9][0-9]*)(?:st|nd|rd|th)$');
                exp_toks := exp_toks || ARRAY[e_m[1], e_m[2]];
                e_changed := true;
                e_idx := e_idx + 1;
                CONTINUE;
            END IF;
            exp_toks := exp_toks || e_tok;
            e_idx := e_idx + 1;
        END LOOP;
        IF e_changed THEN
            {var_name} := ' ' || replace(array_to_string(exp_toks, ' '), '_', ' ') || ' ';
        END IF;
    END;"""


def expand_street_text_v7_sql(var_name: str, *, ruleset_version: int = 8) -> str:
    """Emit PL/pgSQL expanding compound ordinal/cardinal words and glued directional-ordinals."""
    raw_toks_expr = (
        v9_street_tokens_array_sql(var_name)
        if ruleset_version >= 9
        else f"array_remove(regexp_split_to_array(lower(COALESCE({var_name}, '')), '[^a-z0-9]+'), '')"
    )
    suf_cases_sql = " ".join(
        f"WHEN {digit} THEN {sql_literal(suf)}" for digit, suf in sorted(ORDINAL_SUFFIX_BY_DIGIT_MAP.items())
    )
    mile_card_emit = (
        f"e_num := e_tens + e_ucard;\n                    "
        f"exp_toks := exp_toks || (e_num::text || CASE (e_num % 10) {suf_cases_sql} ELSE 'th' END);"
        if ruleset_version >= 9
        else "exp_toks := exp_toks || (e_tens + e_ucard)::text;"
    )
    return _EXPAND_STREET_TEXT_TEMPLATE.format(
        var_name=var_name,
        raw_toks_expr=raw_toks_expr,
        suffixes_in=sql_in_list(set(PUB28_STREET_SUFFIX_MAP)),
        tens_cases=" ".join(
            f"WHEN {sql_literal(word)} THEN {val}" for word, val in sorted(TENS_WORD_TO_INT_MAP.items())
        ),
        ord_cases=" ".join(
            f"WHEN {sql_literal(word)} THEN {val}" for word, val in sorted(UNITS_ORDINAL_TO_INT_MAP.items())
        ),
        card_cases=" ".join(
            f"WHEN {sql_literal(word)} THEN {val}" for word, val in sorted(UNITS_CARDINAL_TO_INT_MAP.items())
        ),
        suf_cases=suf_cases_sql,
        mile_card_emit=mile_card_emit,
    )
