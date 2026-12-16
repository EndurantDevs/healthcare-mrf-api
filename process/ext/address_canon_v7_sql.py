# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""PostgreSQL PL/pgSQL template builders for V7 address canonicalization."""

from __future__ import annotations

from process.ext.address_canon_v7 import (
    ASCII_LOWER_CHARS,
    ASCII_UPPER_CHARS,
    DIACRITIC_FROM_CHARS,
    DIACRITIC_TO_CHARS,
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


def fold_translate_args_sql() -> tuple[str, str]:
    """Return the from/to SQL string literals for V7 ASCII lowercase, diacritic, and space folding."""
    from_chars = ASCII_UPPER_CHARS + DIACRITIC_FROM_CHARS + UNICODE_SPACE_CHARS
    to_chars = ASCII_LOWER_CHARS + DIACRITIC_TO_CHARS + (" " * len(UNICODE_SPACE_CHARS))
    return sql_literal(from_chars), sql_literal(to_chars)


def _unit_body_sql_pattern() -> str:
    val_core = UNIT_VALUE_CORE_PATTERN
    val_glued = UNIT_GLUED_VALUE_PATTERN
    return (
        rf"(?:(#)\s*({val_core})"
        rf"|({TEXT_UNIT_PATTERN})(?:"
        rf"(?:\.?\s*[-:/]\s*|\.\s*|\s+)(?:(?:no|num|number)(?:\.\s*|\s+))?(?:#\s*)?({val_core})?"
        rf"|(?:\.?\s*#\s*)({val_core})"
        rf"|({val_glued})"
        rf"|(?=\.?[-\s.,;:)]*$)"
        rf"))"
    )


def _floor_list_sql_pattern() -> str:
    sep = r"\s*(?:,\s*(?:&|\mand\M)|[-,/&]|\mand\M)\s*"
    atom = rf"(?:{FLOOR_VALUE_V7_PATTERN})"
    return rf"{atom}(?:{sep}{atom}){{0,4}}"


def fold_and_pobox_sql(var_name: str) -> str:
    """Emit PL/pgSQL statements folding text, normalizing PO Box forms, and unifying mail-stop tags."""
    from_lit, to_lit = fold_translate_args_sql()
    return rf"""
    {var_name} := translate(COALESCE({var_name}, ''), {from_lit}, {to_lit});
    IF strpos({var_name}, 'p') > 0 THEN
        IF strpos({var_name}, 'post') > 0 THEN
            {var_name} := regexp_replace({var_name}, '\mpost\s+office\s+box\M\.?', ' pobox ', 'g');
        END IF;
        IF strpos({var_name}, 'box') > 0 THEN
            {var_name} := regexp_replace({var_name}, '\mp\s*\.?\s*o\s*\.?\s*box\M\.?', ' pobox ', 'g');
        END IF;
        IF strpos({var_name}, '.') > 0 THEN
            {var_name} := regexp_replace({var_name}, '\mp\s*\.\s*o\s*\.\s*b\M\.?', ' pobox ', 'g');
        END IF;
        IF strpos({var_name}, 'pob') > 0 THEN
            {var_name} := regexp_replace({var_name}, '\mpob\M\.?', ' pobox ', 'g');
        END IF;
        IF strpos({var_name}, 'pobox') > 0 AND strpos({var_name}, '#') > 0 THEN
            {var_name} := regexp_replace({var_name}, '\mpobox\.?\s*(?:no\.?\s*)?#\s*([0-9a-z]+)', 'pobox \1', 'g');
        END IF;
    END IF;
    IF strpos({var_name}, 'mail') > 0 THEN
        {var_name} := regexp_replace(
            {var_name},
            '\mmail\s+stop\M\.?(?=\s*[-:/#]?\s*(?:(?:no|num|number)\.?\s*)?(?:#\s*)?[a-z]?-?[0-9])',
            ' mailstop ',
            'g'
        );
    END IF;
    IF strpos({var_name}, '/') > 0 AND strpos({var_name}, 'm') > 0 THEN
        {var_name} := regexp_replace(
            {var_name},
            '\mm\s*/\s*s\M\.?(?=\s*[-:/#]?\s*[a-z]?-?[0-9])',
            ' mailstop ',
            'g'
        );
    END IF;
    IF strpos({var_name}, '#') > 0 AND strpos({var_name}, 'ms') > 0 THEN
        {var_name} := regexp_replace(
            {var_name},
            '#\s*ms\M\.?(?=\s*[-:/#]?\s*[a-z]?-?[0-9])',
            ' mailstop ',
            'g'
        );
    END IF;"""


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
                u_fl := {qschema}.addr_floor_list_norm_v1(u_raw);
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
                out_u := (CASE WHEN u_pfx = 'ofc' THEN 'ste' ELSE u_pfx END) || u_core_out;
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
                out_u := (CASE WHEN u_pfx = 'ofc' THEN 'ste' ELSE u_pfx END) || u_clean;
                out_has_val := true;
            END IF;
        END;"""


def parse_unit_block_sql(qschema: str) -> str:
    """Emit a PL/pgSQL block turning ``in_pfx`` and ``in_val`` into ``out_u`` and ``out_has_val``."""
    fold_from, fold_to = fold_translate_args_sql()
    dir_prefixes = sql_in_list(V7_DIR_WORD_UNIT_PREFIXES)
    compound_core_sql = _COMPOUND_CORE_SQL_TEMPLATE.format(
        dir_prefixes=dir_prefixes,
        dir_case_seg2=_dir_word_case_sql("u_segs[2]"),
        dir_case_core=_dir_word_case_sql("u_core_out"),
    )
    return _PARSE_UNIT_BLOCK_TEMPLATE.format(
        qschema=qschema,
        fold_from=fold_from,
        fold_to=fold_to,
        single_letter=sql_in_list(V7_SINGLE_LETTER_UNIT_PREFIXES),
        spaced_suffix=sql_in_list(V7_SPACED_UNIT_SUFFIX_PREFIXES),
        dir_prefixes=dir_prefixes,
        no_range=sql_in_list(PUB28_UNIT_NO_RANGE),
        invalid_vals=sql_in_list(PUB28_INVALID_UNIT_VALUES),
        dir_case_p1=_dir_word_case_sql("u_p1"),
        compound_core_sql=compound_core_sql,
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
                    t_fl := {qschema}.addr_floor_list_norm_v1(t_m[2]);
                    IF COALESCE(t_fl, '') <> '' THEN
                        tail_u := 'fl' || t_fl;
                        tail_rem := left(tail_src, t_hit - 1);
                        tail_has_val := true;
                        EXIT tail_unit_v7;
                    END IF;
                    t_scan := t_hit + 1;
                END LOOP;
                t_scan := 1;
                WHILE t_scan <= length(tail_src) LOOP
                    t_hit := regexp_instr(tail_src, {floor_pfx_tail_pat}, t_scan);
                    EXIT WHEN t_hit = 0;
                    t_m := regexp_match(substring(tail_src FROM t_hit), {floor_pfx_tail_pat});
                    t_fl := {qschema}.addr_floor_list_norm_v1(t_m[2]);
                    IF COALESCE(t_fl, '') <> '' THEN
                        tail_u := 'fl' || t_fl;
                        tail_rem := left(tail_src, t_hit - 1);
                        tail_has_val := true;
                        EXIT tail_unit_v7;
                    END IF;
                    t_scan := t_hit + 1;
                END LOOP;
            END IF;
            IF strpos(tail_src, 'wing') > 0 THEN
                t_scan := 1;
                WHILE t_scan <= length(tail_src) LOOP
                    t_hit := regexp_instr(tail_src, {wing_tail_pat}, t_scan);
                    EXIT WHEN t_hit = 0;
                    t_m := regexp_match(substring(tail_src FROM t_hit), {wing_tail_pat});
                    t_wing := {qschema}.addr_wing_value_norm_v1(t_m[2]);
                    IF COALESCE(t_wing, '') <> '' THEN
                        t_pre := translate(left(tail_src, t_hit - 1), {fold_from}, {fold_to});
                        t_pre_toks := array_remove(regexp_split_to_array(t_pre, '[^a-z0-9]+'), '');
                        t_can_peel := cardinality(t_pre_toks) = 0
                            OR right(rtrim(t_pre), 1) IN (',', '#')
                            OR t_pre_toks[2:] && ARRAY[{suffixes_in}]
                            OR {has_route_t_pre}
                            OR t_pre_toks[1] !~ '^[0-9]+[a-z]?$'
                            OR t_pre_toks[cardinality(t_pre_toks)] IN ('floor', 'floors', 'flr', 'fl');
                        IF t_can_peel THEN
                            tail_u := t_wing;
                            tail_rem := left(tail_src, t_hit - 1);
                            tail_has_val := true;
                            EXIT tail_unit_v7;
                        END IF;
                    END IF;
                    t_scan := t_hit + 1;
                END LOOP;
            END IF;
            IF strpos(tail_src, '#') > 0 OR tail_src ~ '(^|[-\s,(/])(?:{text_unit_pattern})' THEN
                t_scan := 1;
                WHILE t_scan <= length(tail_src) LOOP
                    t_hit := regexp_instr(tail_src, {unit_tail_pat}, t_scan);
                    EXIT WHEN t_hit = 0;
                    t_m := regexp_match(substring(tail_src FROM t_hit), {unit_tail_pat});
                    in_pfx := COALESCE(t_m[2], t_m[4]);
                    in_val := COALESCE(t_m[3], t_m[5], t_m[6], t_m[7], '');
                    t_raw_pfx := lower(btrim(COALESCE(in_pfx, '')));
                    IF t_raw_pfx = 'pmb' AND strpos(tail_src, 'pobox') > 0 THEN
                        t_scan := t_hit + 1;
                        CONTINUE;
                    END IF;
                    IF t_raw_pfx = 'ms' THEN
                        t_pre := translate(left(tail_src, t_hit - 1), {fold_from}, {fold_to});
                        t_pre_toks := array_remove(regexp_split_to_array(t_pre, '[^a-z0-9]+'), '');
                        t_can_peel := cardinality(t_pre_toks) = 0
                            OR right(rtrim(t_pre), 1) IN (',', '#')
                            OR t_pre_toks[2:] && ARRAY[{suffixes_in}]
                            OR {has_route_t_pre}
                            OR t_pre_toks[1] !~ '^[0-9]+[a-z]?$';
                        IF NOT t_can_peel THEN
                            t_scan := t_hit + 1;
                            CONTINUE;
                        END IF;
                    END IF;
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


def tail_unit_block_sql(qschema: str) -> str:
    """Emit a PL/pgSQL block finding a trailing unit in ``tail_src``."""
    floor_list_pat = _floor_list_sql_pattern()
    fold_from, fold_to = fold_translate_args_sql()
    return _TAIL_UNIT_BLOCK_TEMPLATE.format(
        qschema=qschema,
        fold_from=fold_from,
        fold_to=fold_to,
        floor_tail_pat=sql_literal(rf"(^|[-\s,(/])({floor_list_pat})\s+(?:floors|floor|flr|fl)\.?\s*\)?[-\s.,;:]*$"),
        floor_pfx_tail_pat=sql_literal(
            rf"(^|[-\s,(/])(?:floors|floor|flr|fl)\.?(?:\s*[-:/#]\s*|\s+)({floor_list_pat})\s*\)?[-\s.,;:]*$"
        ),
        wing_tail_pat=sql_literal(rf"(^|[-\s,(/])({WING_VALUE_V7_PATTERN})\s+wing\.?\s*\)?[-\s.,;:]*$"),
        unit_tail_pat=sql_literal(rf"(^|[-\s,(/]){_unit_body_sql_pattern()}\s*\)?[-\s.,;:]*$"),
        glued_hash_pat=sql_literal(rf"([a-z0-9])(#)\s*({UNIT_VALUE_CORE_PATTERN})\s*\)?[-\s.,;:]*$"),
        text_unit_pattern=TEXT_UNIT_PATTERN,
        suffixes_in=sql_in_list(set(PUB28_STREET_SUFFIX_MAP)),
        has_route_t_pre=_has_route_sql("t_pre_toks", named_only=False),
        parse_unit_sql=parse_unit_block_sql(qschema),
    )


def _unit_rank_case_sql() -> tuple[str, str]:
    sorted_prefixes = sorted(UNIT_RANK_BY_PREFIX_MAP, key=lambda p: (-len(p), p))
    rank_clauses = [
        f"WHEN u LIKE {sql_literal(prefix + '%')} THEN {UNIT_RANK_BY_PREFIX_MAP[prefix]}" for prefix in sorted_prefixes
    ]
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


def _has_route_sql(parts: str, *, named_only: bool) -> str:
    route_set = V7_NAMED_ROUTE_DESIGNATOR_TOKENS if named_only else V7_ROUTE_DESIGNATOR_TOKENS
    return rf"""EXISTS (
        SELECT 1 FROM generate_subscripts({parts}, 1) AS r_at
         WHERE r_at >= 2 AND {parts}[r_at] IN ({sql_in_list(route_set)})
           AND COALESCE({parts}[r_at + 1], '') ~ '[0-9]')"""


def _named_street_type_v7_sql(parts: str) -> str:
    suffixes = sql_in_list(set(PUB28_STREET_SUFFIX_MAP))
    directionals = sql_in_list(set(PUB28_DIRECTIONAL_MAP))
    return rf"""(EXISTS (
        SELECT 1 FROM generate_subscripts({parts}, 1) AS type_at
         WHERE type_at >= 2 AND {parts}[type_at] IN ({suffixes})
           AND (COALESCE({parts}[type_at + 1], '') ~ '[0-9]' OR EXISTS (
                SELECT 1 FROM generate_subscripts({parts}, 1) AS name_at
                 WHERE name_at >= 2 AND name_at < type_at
                   AND NOT ({parts}[name_at] IN ({directionals})))))
        OR {_has_route_sql(parts, named_only=True)})"""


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
        peel_pass integer;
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
            m_line := COALESCE(regexp_match(l2, {floor_full_pat}), regexp_match(l2, {floor_pfx_full_pat}));
            IF m_line IS NOT NULL AND COALESCE({qschema}.addr_floor_list_norm_v1(m_line[1]), '') <> '' THEN
                l2_is_unit := true;
            ELSE
                m_line := regexp_match(l2, {wing_full_pat});
                IF m_line IS NOT NULL AND COALESCE({qschema}.addr_wing_value_norm_v1(m_line[1]), '') <> '' THEN
                    l2_is_unit := true;
                ELSE
                    m_line := regexp_match(l2, {unit_full_pat});
                    IF m_line IS NOT NULL THEN
                        in_pfx := COALESCE(m_line[1], m_line[3]);
                        in_val := COALESCE(m_line[2], m_line[4], m_line[5], m_line[6], '');
                        {parse_unit_sql}
                        l2_is_unit := (out_u <> '');
                    END IF;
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
                m_line := COALESCE(regexp_match(l1, {floor_full_pat}), regexp_match(l1, {floor_pfx_full_pat}));
                IF m_line IS NOT NULL AND COALESCE({qschema}.addr_floor_list_norm_v1(m_line[1]), '') <> '' THEN
                    l1_is_unit := true;
                ELSE
                    m_line := regexp_match(l1, {wing_full_pat});
                    IF m_line IS NOT NULL AND COALESCE({qschema}.addr_wing_value_norm_v1(m_line[1]), '') <> '' THEN
                        l1_is_unit := true;
                    ELSE
                        m_line := regexp_match(l1, {unit_full_pat});
                        IF m_line IS NOT NULL THEN
                            in_pfx := COALESCE(m_line[1], m_line[3]);
                            in_val := COALESCE(m_line[2], m_line[4], m_line[5], m_line[6], '');
                            {parse_unit_sql}
                            l1_is_unit := (out_u <> '');
                        END IF;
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
            EXIT line_pair_v7 WHEN inline_tail_at IS NOT NULL;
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
                IF nxt IN ('floor', 'floors', 'fl', 'flr')
                   AND COALESCE({qschema}.addr_floor_value_norm_v1(tok), '') <> '' THEN
                    kept := kept || ARRAY[tok, 'floor'];
                    phrase_at := phrase_at + 2;
                ELSIF pfx = 'fl' AND COALESCE({qschema}.addr_floor_value_norm_v1(nxt), '') <> '' THEN
                    kept := kept || ARRAY[nxt, 'floor'];
                    phrase_at := base_end;
                ELSIF nxt = 'wing' AND COALESCE({qschema}.addr_wing_value_norm_v1(tok), '') <> '' THEN
                    kept := kept || ARRAY['wing', substring({qschema}.addr_wing_value_norm_v1(tok) FROM 5)];
                    phrase_at := phrase_at + 2;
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
                       AND NOT (ltrim(COALESCE(phrase_parts[phrase_at + 1], ''), '-') IN ('floor', 'floors', 'fl', 'flr')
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
                    m_line := COALESCE(regexp_match(l2, {floor_full_pat}), regexp_match(l2, {floor_pfx_full_pat}));
                    IF m_line IS NOT NULL AND COALESCE({qschema}.addr_floor_list_norm_v1(m_line[1]), '') <> '' THEN
                        out_u := 'fl' || {qschema}.addr_floor_list_norm_v1(m_line[1]);
                        peeled := ARRAY[out_u];
                        tail_src := ' ' || l1 || ' ';
                        {tail_unit_sql}
                        st_work := CASE WHEN tail_u = out_u THEN tail_rem ELSE tail_src END;
                        EXIT pick_primary;
                    END IF;
                END IF;

                IF strpos(l2, 'wing') > 0 THEN
                    m_line := regexp_match(l2, {wing_full_pat});
                    IF m_line IS NOT NULL AND COALESCE({qschema}.addr_wing_value_norm_v1(m_line[1]), '') <> '' THEN
                        out_u := {qschema}.addr_wing_value_norm_v1(m_line[1]);
                        peeled := ARRAY[out_u];
                        tail_src := ' ' || l1 || ' ';
                        {tail_unit_sql}
                        st_work := CASE WHEN tail_u = out_u THEN tail_rem ELSE tail_src END;
                        EXIT pick_primary;
                    END IF;
                END IF;

                m_line := regexp_match(l2, {unit_full_pat});
                IF m_line IS NOT NULL THEN
                    in_pfx := COALESCE(m_line[1], m_line[3]);
                    in_val := COALESCE(m_line[2], m_line[4], m_line[5], m_line[6], '');
                    IF NOT (in_pfx = 'pmb' AND strpos(l1, 'pobox') > 0) THEN
                        rem_toks := array_remove(regexp_split_to_array(l1, '[^a-z0-9]+'), '');
                        IF in_pfx <> 'ms'
                           OR cardinality(rem_toks) = 0
                           OR right(rtrim(l1), 1) IN (',', '#')
                           OR rem_toks[2:] && ARRAY[{suffixes_in}]
                           OR {has_route_rem}
                           OR rem_toks[1] !~ '^[0-9]+[a-z]?$' THEN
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
            IF strpos(joined, 'pmb') > 0 AND strpos(joined, 'pobox') = 0 THEN
                pmb_hit := regexp_instr(joined, {pmb_tail_pat}, 1);
                IF pmb_hit > 0 THEN
                    rem_toks := array_remove(regexp_split_to_array(left(joined, pmb_hit - 1), '[^a-z0-9]+'), '');
                    IF cardinality(rem_toks) >= 2 THEN
                        joined := left(joined, pmb_hit - 1) || ' ';
                    END IF;
                END IF;
            END IF;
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

        -- Compound unit peeling (up to 6 passes)
        FOR peel_pass IN 1..6 LOOP
            IF strpos(st_work, 'pmb') > 0 AND strpos(st_work, 'pobox') = 0 THEN
                pmb_hit := regexp_instr(st_work, {pmb_tail_pat}, 1);
                IF pmb_hit > 0 THEN
                    rem_toks := array_remove(regexp_split_to_array(left(st_work, pmb_hit - 1), '[^a-z0-9]+'), '');
                    IF cardinality(rem_toks) >= 2 THEN
                        st_work := left(st_work, pmb_hit - 1) || ' ';
                        CONTINUE;
                    END IF;
                END IF;
            END IF;
            tail_src := st_work;
            {tail_unit_sql}
            EXIT WHEN tail_u = '';
            rem_toks := array_remove(regexp_split_to_array(tail_rem, '[^a-z0-9]+'), '');
            EXIT WHEN cardinality(rem_toks) < 2 OR NOT (rem_toks[1] ~ '^[0-9]+[a-z]?$' OR rem_toks[1] = 'pobox');
            EXIT WHEN NOT tail_has_val
                AND NOT ({named_street_rem} OR right(rtrim(tail_rem), 1) = ',');
            peeled := peeled || tail_u;
            st_work := tail_rem || ' ';
        END LOOP;

        WITH uniq AS (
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
            OR (NOT flags.has_tenant AND uniq.u_kind IN ('bldg', 'twr', 'pav'));
        decided_street := st_work;
    END;"""


def unit_decision_v7_sql(
    qschema: str,
    *,
    cardinal_words: set[str],
    excluded_suffixes: frozenset[str],
    route_prefixes: frozenset[str],
    compass_letters: frozenset[str],
) -> str:
    """Emit the shared V7 PL/pgSQL unit-decision block producing ``decided_unit`` and ``decided_street``."""
    rank_case, pfx_case = _unit_rank_case_sql()
    floor_list_pat = _floor_list_sql_pattern()
    return _UNIT_DECISION_V7_TEMPLATE.format(
        qschema=qschema,
        fold_l1=fold_and_pobox_sql("l1"),
        fold_l2=fold_and_pobox_sql("l2"),
        floor_full_pat=sql_literal(rf"^\s*\(?\s*({floor_list_pat})\s+(?:floors|floor|flr|fl)\.?\s*\)?[-\s.,;:]*$"),
        floor_pfx_full_pat=sql_literal(
            rf"^\s*\(?\s*(?:floors|floor|flr|fl)\.?(?:\s*[-:/#]\s*|\s+)({floor_list_pat})\s*\)?[-\s.,;:]*$"
        ),
        wing_full_pat=sql_literal(rf"^\s*\(?\s*({WING_VALUE_V7_PATTERN})\s+wing\.?\s*\)?[-\s.,;:]*$"),
        unit_full_pat=sql_literal(rf"^\s*\(?\s*{_unit_body_sql_pattern()}\s*\)?[-\s.,;:]*$"),
        pmb_tail_pat=sql_literal(r"(^|[-\s,(/])pmb\.?\s*[-:/#]?\s*(?:#\s*)?[0-9]+[a-z]?\s*\)?[-\s.,;:]*$"),
        suffixes_in=sql_in_list(set(PUB28_STREET_SUFFIX_MAP)),
        directionals_in=sql_in_list(set(PUB28_DIRECTIONAL_MAP)),
        street_words_in=sql_in_list(set(PUB28_STREET_SUFFIX_MAP) | set(PUB28_DIRECTIONAL_MAP)),
        single_letter_in=sql_in_list(V7_SINGLE_LETTER_UNIT_PREFIXES),
        dir_prefixes_in=sql_in_list(V7_DIR_WORD_UNIT_PREFIXES),
        unit_vals_in=sql_in_list(set(PUB28_UNIT_DESIGNATOR_MAP.values())),
        cardinals_in=sql_in_list(cardinal_words),
        dir_case_nxt=_dir_word_case_sql("nxt"),
        parse_unit_sql=parse_unit_block_sql(qschema),
        tail_unit_sql=tail_unit_block_sql(qschema),
        rank_case=rank_case,
        pfx_case=pfx_case,
        has_route_t1=_has_route_sql("t1", named_only=False),
        has_route_t2=_has_route_sql("t2", named_only=False),
        has_route_rem=_has_route_sql("rem_toks", named_only=False),
        named_street_t1=_named_street_type_v7_sql("t1"),
        named_street_rem=_named_street_type_v7_sql("rem_toks"),
        inline_both=inline_unit_tail_v7_sql(
            "t1 || t2",
            excluded_suffixes=excluded_suffixes,
            route_prefixes=route_prefixes,
            compass_letters=compass_letters,
        ),
        inline_bare=inline_unit_tail_v7_sql(
            "t1 || bare",
            excluded_suffixes=excluded_suffixes,
            route_prefixes=route_prefixes,
            compass_letters=compass_letters,
        ),
    )


_EXPAND_STREET_TEXT_TEMPLATE = r"""
    <<expand_street_v7>>
    DECLARE
        raw_toks text[] := array_remove(regexp_split_to_array(lower(COALESCE({var_name}, '')), '[^a-z0-9]+'), '');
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
                    exp_toks := exp_toks || (e_tens + e_ucard)::text;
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
            {var_name} := ' ' || array_to_string(exp_toks, ' ') || ' ';
        END IF;
    END;"""


def expand_street_text_v7_sql(var_name: str) -> str:
    """Emit PL/pgSQL expanding compound ordinal/cardinal words and glued directional-ordinals."""
    return _EXPAND_STREET_TEXT_TEMPLATE.format(
        var_name=var_name,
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
        suf_cases=" ".join(
            f"WHEN {digit} THEN {sql_literal(suf)}" for digit, suf in sorted(ORDINAL_SUFFIX_BY_DIGIT_MAP.items())
        ),
    )
