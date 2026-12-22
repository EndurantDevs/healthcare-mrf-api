# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL pure-SQL builders for V4 building keys and site-compatibility signatures."""

from __future__ import annotations

from process.address_corroboration_building_key import (
    DIRECTIONAL_TOKENS,
    NON_STREET_LEAD_TOKENS,
    PRIMARY_CANON_MAP,
    PURE_ROAD_SUFFIX_TOKENS,
    ROUTE_CONTINUATION_TOKENS,
    SUITE_STOP_TOKENS,
)

_DOTTED_ROUTE_PAIRS: tuple[tuple[str, str], ...] = (
    ("U", "S"),
    ("S", "R"),
    ("C", "R"),
    ("F", "M"),
    ("S", "H"),
    ("R", "M"),
    ("I", "H"),
    ("N", "E"),
    ("N", "W"),
    ("S", "E"),
    ("S", "W"),
)
_ROUTE_NUM_PAT = r"[0-9]+[A-Z]?(_[0-9]+[A-Z]?)*"
_CHAR_FOLD_FROM = (
    "chr(8208) || chr(8209) || chr(8210) || chr(8211) || chr(8212) || chr(8213) || "
    "chr(8722) || chr(65112) || chr(65123) || chr(65293) || "
    "chr(9) || chr(10) || chr(11) || chr(12) || chr(13) || "
    "chr(160) || chr(8239) || chr(8201) || chr(8202) || chr(8199) || chr(8198) || chr(8197) || "
    "chr(8196) || chr(8195) || chr(8194) || chr(8193) || chr(8192) || chr(8200) || chr(5760) || "
    "chr(8287) || chr(12288) || chr(8232) || chr(8233) || chr(133)"
)
_CHAR_FOLD_TO = "'" + ("-" * 10) + (" " * 24) + "'"
_ROUTE_HASH_PREFIX_PAT = (
    r"(^|[^A-Z0-9])("
    r"((COUNTY|STATE|MARKET|RANCH|FM|RM|RR)[[:space:]_-]+|(CO|ST)(\.[[:space:]_-]*|[[:space:]_-]+))(RD|ROAD)"
    r"|(FARM|RANCH)([[:space:]_-]+TO)?[[:space:]_-]+MARKET"
    r"|U[[:space:]_-]+S"
    r"|ROUTE|RTE|RT|HWY|HIGHWAY|US|SR|SH|CR|FM|RM|IH|INTERSTATE|I|RR"
    r")\.?[[:space:]_-]*#"
)
_PURE_ROAD_SUFFIX_NO_ST: tuple[str, ...] = tuple(tok for tok in PURE_ROAD_SUFFIX_TOKENS if tok != "ST")
_PARTNER_EXCLUDED_TOKENS: tuple[str, ...] = tuple(
    sorted(set(SUITE_STOP_TOKENS) | set(PURE_ROAD_SUFFIX_TOKENS) | set(DIRECTIONAL_TOKENS))
)
_COUNTY_EXCLUDED_TOKENS: tuple[str, ...] = _PARTNER_EXCLUDED_TOKENS
_ROUTE_WORD_ARRAY = "ARRAY['HIGHWAY','HWY','ROUTE','RTE','RT']"
_STATE_WORD_ARRAY = "ARRAY['ROUTE','RTE','RT','ROAD','RD','HIGHWAY','HWY']"
_COUNTY_WORD_ARRAY = "ARRAY['ROAD','RD','ROUTE','RTE','RT','HIGHWAY','HWY']"
_FM_WORD_ARRAY = "ARRAY['RD','ROAD','HWY','HIGHWAY']"


def _sql_text_array(tokens: tuple[str, ...]) -> str:
    quoted = ",".join(f"'{tok}'" for tok in tokens)
    return f"ARRAY[{quoted}]::text[]"


def _canonical_token_case_sql(tok_expr: str) -> str:
    when_clauses = " ".join(f"WHEN '{src}' THEN '{dst}'" for src, dst in PRIMARY_CANON_MAP)
    return f"CASE {tok_expr} {when_clauses} ELSE {tok_expr} END"


def _strip_num_zeros_sql(num_expr: str) -> str:
    # Strip leading zeros from each `_`-separated route member like 020, 009A, or 027_0441.
    return f"regexp_replace({num_expr}, '(^|_)0+([0-9])', '\\1\\2', 'g')"


def _collapse_dotted_routes_sql(line_expr: str) -> str:
    collapsed = line_expr
    for first_char, second_char in _DOTTED_ROUTE_PAIRS:
        pattern = f"(^|[^A-Z0-9]){first_char}\\.\\s*{second_char}(\\.(?![A-Z](?![A-Z]))|(?![A-Z0-9.]))"
        collapsed = f"regexp_replace({collapsed}, '{pattern}', '\\1{first_char}{second_char} ', 'g')"
    return f"CASE WHEN position('.' IN {line_expr}) > 0 THEN {collapsed} ELSE {line_expr} END"


def _fold_tail_compounds_sql(raw_tail_expr: str) -> str:
    spaced_pfx = (
        r"(?:[U]\s+S|US|STATE|ST|SR|SH|COUNTY|CO|CR|INTERSTATE|IH|I|"
        r"ROUTE|RTE|RT|HWY|HIGHWAY|ROAD|RD|FARM|RANCH|TO|MARKET|FM|RM|RR)"
    )
    compact_pfx = r"(?:[U]S|IH|SR|SH|CR|FM|RM|RR|HWY|RTE|RT|I)"
    rsep = r"(?:\.?\s*#\s*|\.?\s+|\.?\s*-\s*|\.)"
    repeat_pfx = rf"(?:(?:{spaced_pfx}{rsep}){{1,4}}{compact_pfx}?|{compact_pfx}?)"
    pat = rf"([0-9]+[A-Z]?)\s*[/&-]\s*{repeat_pfx}([0-9]+[A-Z]?)(?![A-Z0-9])"
    once = f"regexp_replace(REPLACE({raw_tail_expr}, '_', ' '), '{pat}', '\\1_\\2', 'g')"
    twice = f"regexp_replace({once}, '{pat}', '\\1_\\2', 'g')"
    return (
        f"CASE WHEN {raw_tail_expr} ~ '[/&-]' "
        f"THEN BTRIM(regexp_replace({twice}, '[^A-Z0-9_]+', ' ', 'g')) "
        f"ELSE BTRIM(regexp_replace({raw_tail_expr}, '[^A-Z0-9]+', ' ', 'g')) END"
    )


def _strip_unit_hash_sql(line_expr: str) -> str:
    return (
        f"CASE WHEN position('#' IN {line_expr}) > 0 "
        f"AND NOT ({line_expr} ~ '{_ROUTE_HASH_PREFIX_PAT}') "
        f"THEN BTRIM(regexp_replace({line_expr}, '\\s*#.*$', '')) "
        f"ELSE {line_expr} END"
    )


def _house_and_rest_step_sql(cleaned_expr: str, trimmed_expr: str, first_tok_expr: str) -> tuple[str, str, str]:
    hyph_queens_pat = r"^([0-9]+)\s*-\s*([0-9]+)([A-Z])?([^A-Z0-9-]|$)"
    hyph_queens_strip = r"^[0-9]+\s*-\s*[0-9]+[A-Z]?"
    hyph_letter_pat = r"^([0-9]+)-([A-Z])([^A-Z0-9-]|$)"
    hyph_letter_strip = r"^[0-9]+-[A-Z]"
    house = (
        f"(CASE WHEN {cleaned_expr} ~ '{hyph_queens_pat}' THEN "
        f"COALESCE(NULLIF(LTRIM((regexp_match({cleaned_expr}, '{hyph_queens_pat}'))[1], '0'), ''), '0') || '-' || "
        f"COALESCE(NULLIF(LTRIM((regexp_match({cleaned_expr}, '{hyph_queens_pat}'))[2], '0'), ''), '0') "
        f"WHEN {cleaned_expr} ~ '{hyph_letter_pat}' THEN "
        f"COALESCE(NULLIF(LTRIM((regexp_match({cleaned_expr}, '{hyph_letter_pat}'))[1], '0'), ''), '0') "
        f"WHEN {first_tok_expr} ~ '^[0-9]+$' THEN COALESCE(NULLIF(LTRIM({first_tok_expr}, '0'), ''), '0') "
        f"WHEN {first_tok_expr} ~ '^[0-9]+[A-Z]$' THEN "
        f"COALESCE(NULLIF(LTRIM(LEFT({first_tok_expr}, length({first_tok_expr}) - 1), '0'), ''), '0') "
        f"WHEN {first_tok_expr} ~ '^[NSEW][0-9]+([NSEW][0-9]+)?$' THEN {first_tok_expr} "
        "ELSE '' END)"
    )
    house_suffix = (
        f"(CASE WHEN {cleaned_expr} ~ '{hyph_queens_pat}' THEN "
        f"COALESCE((regexp_match({cleaned_expr}, '{hyph_queens_pat}'))[3], '') "
        f"WHEN {cleaned_expr} ~ '{hyph_letter_pat}' THEN "
        f"COALESCE((regexp_match({cleaned_expr}, '{hyph_letter_pat}'))[2], '') "
        f"WHEN {first_tok_expr} ~ '^[0-9]+[A-Z]$' THEN RIGHT({first_tok_expr}, 1) "
        "ELSE '' END)"
    )
    raw_tail = (
        f"(CASE WHEN {cleaned_expr} ~ '{hyph_queens_pat}' THEN "
        f"regexp_replace({cleaned_expr}, '{hyph_queens_strip}', '') "
        f"WHEN {cleaned_expr} ~ '{hyph_letter_pat}' THEN "
        f"regexp_replace({cleaned_expr}, '{hyph_letter_strip}', '') "
        f"ELSE substr({trimmed_expr}, length({first_tok_expr}) + 1) END)"
    )
    return house, house_suffix, raw_tail


def _pre_dir_and_tail_sql(rest_line: str) -> tuple[str, str]:
    dir_pat = "|".join(DIRECTIONAL_TOKENS)
    suffix_no_st_pat = "|".join(tok for tok in _PURE_ROAD_SUFFIX_NO_ST if tok not in ("HWY", "HIGHWAY"))
    excl_pat = "|".join(_PARTNER_EXCLUDED_TOKENS)
    stop_after_dir = (
        f"(({suffix_no_st_pat})( |$)"
        f"|(HWY|HIGHWAY)($| (?!{_ROUTE_NUM_PAT}( |$)))"
        f"|ST($| (?!(ROUTE|RTE|RT|ROAD|RD|HIGHWAY|HWY) {_ROUTE_NUM_PAT}( |$))([0-9]|({excl_pat})( |$))))"
    )
    strip_dir_re = f"^(({dir_pat}) (?!{stop_after_dir}))+"
    tail_line = f"BTRIM(regexp_replace({rest_line}, '{strip_dir_re}', ''))"
    first_rest = _canonical_token_case_sql(f"split_part({rest_line}, ' ', 1)")
    second_rest = _canonical_token_case_sql(f"split_part({rest_line}, ' ', 2)")
    stripped_cnt = (
        f"(cardinality(string_to_array({rest_line}, ' ')) - "
        f"CASE WHEN ({tail_line}) = '' THEN 0 ELSE cardinality(string_to_array(({tail_line}), ' ')) END)"
    )
    pre_dir = (
        f"(CASE WHEN {rest_line} ~ '{strip_dir_re}' THEN "
        f"(CASE WHEN {stripped_cnt} >= 2 AND ({first_rest}) IN ('N','S') AND ({second_rest}) IN ('E','W') "
        f"THEN ({first_rest}) || ({second_rest}) ELSE ({first_rest}) END) ELSE '' END)"
    )
    return pre_dir, tail_line


def _route_primary_branches(
    t1: str,
    t2: str,
    t3: str,
    t4: str,
    rnum: str,
) -> tuple[tuple[str, str, int], ...]:
    cexcl = _sql_text_array(_COUNTY_EXCLUDED_TOKENS)
    is_c2 = f"({t2} ~ '{rnum}' OR ({t2} ~ '^[A-Z]{{1,2}}$' AND NOT ({t2} = ANY({cexcl}))))"
    is_c3 = f"({t3} ~ '{rnum}' OR ({t3} ~ '^[A-Z]{{1,2}}$' AND NOT ({t3} = ANY({cexcl}))))"
    c2 = f"CASE WHEN {t2} ~ '{rnum}' THEN {_strip_num_zeros_sql(t2)} ELSE {t2} END"
    c3 = f"CASE WHEN {t3} ~ '{rnum}' THEN {_strip_num_zeros_sql(t3)} ELSE {t3} END"
    return (
        (
            f"{t1} = 'U' AND {t2} = 'S' AND {t3} = ANY({_ROUTE_WORD_ARRAY}) AND {t4} ~ '{rnum}'",
            f"'US_' || {_strip_num_zeros_sql(t4)}",
            4,
        ),
        (f"{t1} = 'U' AND {t2} = 'S' AND {t3} ~ '{rnum}'", f"'US_' || {_strip_num_zeros_sql(t3)}", 3),
        (
            f"{t1} = 'US' AND {t2} = ANY({_ROUTE_WORD_ARRAY}) AND {t3} ~ '{rnum}'",
            f"'US_' || {_strip_num_zeros_sql(t3)}",
            3,
        ),
        (f"{t1} = 'US' AND {t2} ~ '{rnum}'", f"'US_' || {_strip_num_zeros_sql(t2)}", 2),
        (f"{t1} ~ '^US{_ROUTE_NUM_PAT}$'", f"'US_' || {_strip_num_zeros_sql(f'substr({t1}, 3)')}", 1),
        (
            f"{t1} IN ('INTERSTATE','IH','I') AND {t2} = ANY({_ROUTE_WORD_ARRAY}) AND {t3} ~ '{rnum}'",
            f"'I_' || {_strip_num_zeros_sql(t3)}",
            3,
        ),
        (f"{t1} IN ('INTERSTATE','IH','I') AND {t2} ~ '{rnum}'", f"'I_' || {_strip_num_zeros_sql(t2)}", 2),
        (f"{t1} ~ '^IH{_ROUTE_NUM_PAT}$'", f"'I_' || {_strip_num_zeros_sql(f'substr({t1}, 3)')}", 1),
        (f"{t1} ~ '^I{_ROUTE_NUM_PAT}$'", f"'I_' || {_strip_num_zeros_sql(f'substr({t1}, 2)')}", 1),
        (
            f"{t1} IN ('STATE','ST') AND {t2} = ANY({_STATE_WORD_ARRAY}) AND {t3} ~ '{rnum}'",
            f"'SR_' || {_strip_num_zeros_sql(t3)}",
            3,
        ),
        (f"{t1} IN ('SR','SH') AND {t2} ~ '{rnum}'", f"'SR_' || {_strip_num_zeros_sql(t2)}", 2),
        (f"{t1} ~ '^(SR|SH){_ROUTE_NUM_PAT}$'", f"'SR_' || {_strip_num_zeros_sql(f'substr({t1}, 3)')}", 1),
        (f"{t1} IN ('COUNTY','CO') AND {t2} = ANY({_COUNTY_WORD_ARRAY}) AND {is_c3}", f"'CR_' || ({c3})", 3),
        (f"{t1} = 'CR' AND {is_c2}", f"'CR_' || ({c2})", 2),
        (f"{t1} ~ '^CR{_ROUTE_NUM_PAT}$'", f"'CR_' || {_strip_num_zeros_sql(f'substr({t1}, 3)')}", 1),
    )


def _route_fm_branches(
    t1: str,
    t2: str,
    t3: str,
    t4: str,
    t5: str,
    rnum: str,
) -> tuple[tuple[str, str, int], ...]:
    """Return SQL match branches for FM and RM farm/ranch-to-market routes."""
    return (
        (
            f"{t1} = 'FARM' AND {t2} = 'TO' AND {t3} = 'MARKET' AND {t4} = ANY({_FM_WORD_ARRAY}) AND {t5} ~ '{rnum}'",
            f"'FM_' || {_strip_num_zeros_sql(t5)}",
            5,
        ),
        (
            f"{t1} = 'FARM' AND {t2} = 'TO' AND {t3} = 'MARKET' AND {t4} ~ '{rnum}'",
            f"'FM_' || {_strip_num_zeros_sql(t4)}",
            4,
        ),
        (
            f"{t1} = 'FARM' AND {t2} = 'MARKET' AND {t3} = ANY({_FM_WORD_ARRAY}) AND {t4} ~ '{rnum}'",
            f"'FM_' || {_strip_num_zeros_sql(t4)}",
            4,
        ),
        (f"{t1} = 'FARM' AND {t2} = 'MARKET' AND {t3} ~ '{rnum}'", f"'FM_' || {_strip_num_zeros_sql(t3)}", 3),
        (
            f"{t1} = 'FM' AND {t2} = ANY({_FM_WORD_ARRAY}) AND {t3} ~ '{rnum}'",
            f"'FM_' || {_strip_num_zeros_sql(t3)}",
            3,
        ),
        (f"{t1} = 'FM' AND {t2} ~ '{rnum}'", f"'FM_' || {_strip_num_zeros_sql(t2)}", 2),
        (f"{t1} ~ '^FM{_ROUTE_NUM_PAT}$'", f"'FM_' || {_strip_num_zeros_sql(f'substr({t1}, 3)')}", 1),
        (
            f"{t1} = 'RANCH' AND {t2} = 'TO' AND {t3} = 'MARKET' AND {t4} = ANY({_FM_WORD_ARRAY}) AND {t5} ~ '{rnum}'",
            f"'RM_' || {_strip_num_zeros_sql(t5)}",
            5,
        ),
        (
            f"{t1} = 'RANCH' AND {t2} = 'TO' AND {t3} = 'MARKET' AND {t4} ~ '{rnum}'",
            f"'RM_' || {_strip_num_zeros_sql(t4)}",
            4,
        ),
        (
            f"{t1} = 'RANCH' AND {t2} = 'MARKET' AND {t3} = ANY({_FM_WORD_ARRAY}) AND {t4} ~ '{rnum}'",
            f"'RM_' || {_strip_num_zeros_sql(t4)}",
            4,
        ),
        (f"{t1} = 'RANCH' AND {t2} = 'MARKET' AND {t3} ~ '{rnum}'", f"'RM_' || {_strip_num_zeros_sql(t3)}", 3),
        (
            f"{t1} = 'RM' AND {t2} = ANY({_FM_WORD_ARRAY}) AND {t3} ~ '{rnum}'",
            f"'RM_' || {_strip_num_zeros_sql(t3)}",
            3,
        ),
        (f"{t1} = 'RM' AND {t2} ~ '{rnum}'", f"'RM_' || {_strip_num_zeros_sql(t2)}", 2),
        (f"{t1} ~ '^RM{_ROUTE_NUM_PAT}$'", f"'RM_' || {_strip_num_zeros_sql(f'substr({t1}, 3)')}", 1),
    )


def _route_generic_branches(t1: str, t2: str, t3: str, rnum: str) -> tuple[tuple[str, str, int], ...]:
    """Return SQL match branches for RR, Highway, and generic Route designations."""
    return (
        (f"{t1} = 'RANCH' AND {t2} IN ('ROAD','RD') AND {t3} ~ '{rnum}'", f"'RR_' || {_strip_num_zeros_sql(t3)}", 3),
        (f"{t1} = 'RR' AND {t2} IN ('ROAD','RD') AND {t3} ~ '{rnum}'", f"'RR_' || {_strip_num_zeros_sql(t3)}", 3),
        (f"{t1} = 'RR' AND {t2} ~ '{rnum}'", f"'RR_' || {_strip_num_zeros_sql(t2)}", 2),
        (f"{t1} ~ '^RR{_ROUTE_NUM_PAT}$'", f"'RR_' || {_strip_num_zeros_sql(f'substr({t1}, 3)')}", 1),
        (f"{t1} IN ('HIGHWAY','HWY') AND {t2} ~ '{rnum}'", f"'HWY_' || {_strip_num_zeros_sql(t2)}", 2),
        (f"{t1} ~ '^HWY{_ROUTE_NUM_PAT}$'", f"'HWY_' || {_strip_num_zeros_sql(f'substr({t1}, 4)')}", 1),
        (f"{t1} IN ('ROUTE','RTE','RT') AND {t2} ~ '{rnum}'", f"'RT_' || {_strip_num_zeros_sql(t2)}", 2),
        (f"{t1} ~ '^RTE{_ROUTE_NUM_PAT}$'", f"'RT_' || {_strip_num_zeros_sql(f'substr({t1}, 4)')}", 1),
        (f"{t1} ~ '^RT{_ROUTE_NUM_PAT}$'", f"'RT_' || {_strip_num_zeros_sql(f'substr({t1}, 3)')}", 1),
    )


def _route_match_sql(tokens_expr: str) -> tuple[str, str]:
    """Emit SQL CASE expressions returning the normalized route token and consumed token count."""
    t1 = f"COALESCE({tokens_expr}[1], '')"
    t2 = f"COALESCE({tokens_expr}[2], '')"
    t3 = f"COALESCE({tokens_expr}[3], '')"
    t4 = f"COALESCE({tokens_expr}[4], '')"
    t5 = f"COALESCE({tokens_expr}[5], '')"
    rnum = f"^{_ROUTE_NUM_PAT}$"
    branches = (
        _route_primary_branches(t1, t2, t3, t4, rnum)
        + _route_fm_branches(t1, t2, t3, t4, t5, rnum)
        + _route_generic_branches(t1, t2, t3, rnum)
    )
    route_tok = "CASE " + " ".join(f"WHEN {cond} THEN {val}" for cond, val, _ in branches) + " ELSE '' END"
    route_len = "CASE " + " ".join(f"WHEN {cond} THEN {cnt}" for cond, _, cnt in branches) + " ELSE 0 END"
    return route_tok, route_len


def _street_components_sql(tokens_expr: str, route_tok_expr: str, route_len_expr: str) -> dict[str, str]:
    t1 = f"COALESCE({tokens_expr}[1], '')"
    t2 = f"COALESCE({tokens_expr}[2], '')"
    non_street_arr = _sql_text_array(NON_STREET_LEAD_TOKENS)
    excl_arr = _sql_text_array(_PARTNER_EXCLUDED_TOKENS)
    stop_arr = _sql_text_array(SUITE_STOP_TOKENS)
    suffix_arr = _sql_text_array(PURE_ROAD_SUFFIX_TOKENS)
    dir_arr = _sql_text_array(DIRECTIONAL_TOKENS)
    canon_t1 = _canonical_token_case_sql(t1)
    primary = (
        f"(CASE WHEN {t1} = '' OR {t1} = ANY({non_street_arr}) THEN '' "
        f"WHEN {route_tok_expr} <> '' THEN {route_tok_expr} "
        f"WHEN {t1} IN ('SAINT','ST','MOUNT','MT','FORT','FT') "
        f"AND {t2} ~ '^[A-Z]' AND NOT ({t2} = ANY({excl_arr})) "
        f"THEN ({canon_t1}) || '_' || {t2} "
        f"ELSE ({canon_t1}) END)"
    )
    span_len_map = {
        "__from__": f"unnest({tokens_expr}) WITH ORDINALITY AS u(tok, ord)",
        "span_len": (
            f"COALESCE(MIN(u.ord) FILTER (WHERE u.ord >= 2 AND u.tok = ANY({stop_arr})) - 1, "
            f"COALESCE(cardinality({tokens_expr}), 0))"
        ),
    }
    suffix_ord_map = {
        "__from__": f"unnest({tokens_expr}[1:bk6a.span_len]) WITH ORDINALITY AS u(tok, ord)",
        "suffix_ord": f"MAX(u.ord) FILTER (WHERE u.ord >= 2 AND u.tok = ANY({suffix_arr}))",
    }
    return {
        "primary": primary,
        "span_len_step": span_len_map,
        "suffix_ord_step": suffix_ord_map,
        "dir_arr": dir_arr,
    }


def _pair_post_dir_sql(tok1_expr: str, tok2_expr: str, dir_arr: str, *, second_in_bounds: str) -> str:
    c1 = _canonical_token_case_sql(tok1_expr)
    c2 = _canonical_token_case_sql(tok2_expr)
    return (
        f"CASE WHEN ({second_in_bounds}) AND {tok2_expr} = ANY({dir_arr}) "
        f"AND ({c1}) IN ('N','S') AND ({c2}) IN ('E','W') "
        f"THEN ({c1}) || ({c2}) ELSE ({c1}) END"
    )


def _post_dir_and_core_end_sql(dir_arr: str) -> tuple[str, str]:
    """Compute post-directional token and street-core end index SQL expressions."""
    route_post_tok = "COALESCE(bk4.tail_arr[bk5.route_len + 1], '')"
    route_post_tok2 = "COALESCE(bk4.tail_arr[bk5.route_len + 2], '')"
    sfx_post_tok = "COALESCE(bk4.tail_arr[bk6a2.suffix_ord + 1], '')"
    sfx_post_tok2 = "COALESCE(bk4.tail_arr[bk6a2.suffix_ord + 2], '')"
    span_last_tok = "COALESCE(bk4.tail_arr[bk6a.span_len], '')"
    span_prev_tok = "COALESCE(bk4.tail_arr[bk6a.span_len - 1], '')"
    route_post_pair = _pair_post_dir_sql(route_post_tok, route_post_tok2, dir_arr, second_in_bounds="TRUE")
    sfx_post_pair = _pair_post_dir_sql(
        sfx_post_tok, sfx_post_tok2, dir_arr, second_in_bounds="bk6a2.suffix_ord + 2 <= bk6a.span_len"
    )
    span_prev_canon = _canonical_token_case_sql(span_prev_tok)
    span_last_canon = _canonical_token_case_sql(span_last_tok)
    span_is_pair = (
        f"(bk6a.span_len >= 3 AND {span_prev_tok} = ANY({dir_arr}) AND {span_last_tok} = ANY({dir_arr}) "
        f"AND ({span_prev_canon}) IN ('N','S') AND ({span_last_canon}) IN ('E','W'))"
    )
    post_dir = (
        f"(CASE WHEN bk6.primary = '' THEN '' "
        f"WHEN bk5.route_tok <> '' THEN "
        f"CASE WHEN {route_post_tok} = ANY({dir_arr}) THEN ({route_post_pair}) ELSE '' END "
        f"WHEN bk6a2.suffix_ord IS NOT NULL THEN "
        f"CASE WHEN bk6a2.suffix_ord < bk6a.span_len AND {sfx_post_tok} = ANY({dir_arr}) "
        f"THEN ({sfx_post_pair}) ELSE '' END "
        f"WHEN {span_is_pair} THEN ({span_prev_canon}) || ({span_last_canon}) "
        f"WHEN bk6a.span_len >= 2 AND {span_last_tok} = ANY({dir_arr}) "
        f"THEN ({span_last_canon}) "
        "ELSE '' END)"
    )
    core_end = (
        f"CASE WHEN bk6a2.suffix_ord IS NOT NULL THEN bk6a2.suffix_ord - 1 "
        f"WHEN {span_is_pair} THEN bk6a.span_len - 2 "
        f"WHEN bk6a.span_len >= 2 AND {span_last_tok} = ANY({dir_arr}) THEN bk6a.span_len - 1 "
        "ELSE bk6a.span_len END"
    )
    return post_dir, core_end


def _final_compat_step_sql(dir_arr: str) -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    """Build final lateral steps computing building_key, compat_sig, is_route, and rest_all_dirs."""
    post_dir, core_end = _post_dir_and_core_end_sql(dir_arr)
    street_suffix = (
        "CASE WHEN bk6.primary = '' OR bk5.route_tok <> '' OR bk6a2.suffix_ord IS NULL THEN '' "
        f"ELSE ({_canonical_token_case_sql('bk4.tail_arr[bk6a2.suffix_ord]')}) END"
    )
    step6b_meta_map = {"core_end": core_end, "post_dir": post_dir}
    step6c_core_map = {
        "__from__": "unnest(bk4.tail_arr[1:bk6b.core_end]) WITH ORDINALITY AS u(tok, ord)",
        "core_agg": f"COALESCE(string_agg(({_canonical_token_case_sql('u.tok')}), '_' ORDER BY u.ord), '')",
    }
    street_core = (
        "CASE WHEN bk6.primary = '' THEN '' WHEN bk5.route_tok <> '' THEN LEFT(bk5.route_tok, 96) "
        "ELSE LEFT(bk6c.core_agg, 96) END"
    )
    building_key = (
        "(CASE WHEN bk1.zip5 <> '' AND bk3.house <> '' AND bk6.primary <> '' "
        "THEN LEFT(bk3.house || '|' || bk6.primary || '|' || bk1.zip5, 128) "
        "WHEN bk0.fallback IS NOT NULL THEN LEFT('uuid:' || bk0.fallback, 128) "
        "ELSE NULL::text END)::varchar(128)"
    )
    norm_pre = "CASE WHEN bk4.pre_dir <> '' THEN bk4.pre_dir ELSE bk6b.post_dir END"
    norm_post = (
        "CASE WHEN bk4.pre_dir <> '' AND bk6b.post_dir <> '' AND bk6b.post_dir <> bk4.pre_dir "
        "THEN bk6b.post_dir ELSE '' END"
    )
    compat_sig = (
        f"(CASE WHEN bk1.zip5 <> '' AND bk3.house <> '' AND bk6.primary <> '' "
        f"THEN bk3.house_suffix || '|' || ({norm_pre}) || '|' || ({norm_post}) || '|' || "
        f"({street_core}) || '|' || ({street_suffix}) "
        "ELSE '' END)::varchar(128)"
    )
    route_cont_arr = _sql_text_array(sorted(set(ROUTE_CONTINUATION_TOKENS)))
    route_tail_arr = _sql_text_array(sorted(set(ROUTE_CONTINUATION_TOKENS) - set(DIRECTIONAL_TOKENS)))
    rest_all_dirs = (
        f"(bk3.house <> '' AND ("
        f"bk3b.rest_line = '' "
        f"OR string_to_array(bk3b.rest_line, ' ') <@ {route_cont_arr} "
        f"OR (bk5.route_tok <> '' AND (right(bk1.cleaned, 1) IN ('/', '&') "
        f"OR (string_to_array(bk3b.rest_line, ' '))[cardinality(string_to_array(bk3b.rest_line, ' '))] = ANY({route_tail_arr})))))"
    )
    return (
        step6b_meta_map,
        step6c_core_map,
        {
            "building_key": building_key,
            "compat_sig": compat_sig,
            "is_route": "(bk5.route_tok <> '')",
            "rest_all_dirs": rest_all_dirs,
        },
    )


def _prefix_steps_sql(
    first_line_expr: str,
    postal_code_expr: str,
    fallback_uuid_expr: str,
) -> list[tuple[str, dict[str, str]]]:
    raw_line = (
        f"BTRIM(REPLACE(REPLACE(translate(UPPER(COALESCE(({first_line_expr})::text, '')), "
        f"{_CHAR_FOLD_FROM}, {_CHAR_FOLD_TO}), '''', ''), CHR(8217), ''))"
    )
    step0_map = {
        "raw_line": raw_line,
        "zip_digits": f"regexp_replace(COALESCE(({postal_code_expr})::text, ''), '[^0-9]+', '', 'g')",
        "fallback": f"NULLIF(BTRIM(LOWER(COALESCE(({fallback_uuid_expr})::text, ''))), '')",
    }
    step0b_map = {
        "dotted": _collapse_dotted_routes_sql("bk0.raw_line"),
        "zip5": "CASE WHEN length(bk0.zip_digits) >= 5 THEN left(bk0.zip_digits, 5) ELSE '' END",
    }
    step1_map = {"cleaned": _strip_unit_hash_sql("bk0b.dotted"), "zip5": "bk0b.zip5"}
    trimmed = "regexp_replace(bk1.cleaned, '^[^A-Z0-9]+', '')"
    step2_map = {
        "trimmed": trimmed,
        "first_tok": f"COALESCE((regexp_match({trimmed}, '^[A-Z0-9]+'))[1], '')",
    }
    house, house_suffix, raw_tail = _house_and_rest_step_sql("bk1.cleaned", "bk2.trimmed", "bk2.first_tok")
    step3_map = {"house": house, "house_suffix": house_suffix, "raw_tail": raw_tail}
    step3b_map = {"rest_line": _fold_tail_compounds_sql("bk3.raw_tail")}
    pre_dir, tail_line = _pre_dir_and_tail_sql("bk3b.rest_line")
    step4_map = {
        "pre_dir": pre_dir,
        "tail_arr": f"CASE WHEN ({tail_line}) = '' THEN ARRAY[]::text[] ELSE string_to_array(({tail_line}), ' ') END",
    }
    route_tok, route_len = _route_match_sql("bk4.tail_arr")
    return [
        ("bk0", step0_map),
        ("bk0b", step0b_map),
        ("bk1", step1_map),
        ("bk2", step2_map),
        ("bk3", step3_map),
        ("bk3b", step3b_map),
        ("bk4", step4_map),
        ("bk5", {"route_tok": route_tok, "route_len": route_len}),
    ]


def _build_steps_sql(
    first_line_expr: str,
    postal_code_expr: str,
    fallback_uuid_expr: str,
    *,
    include_compat: bool = True,
) -> list[tuple[str, dict[str, str]]]:
    steps = _prefix_steps_sql(first_line_expr, postal_code_expr, fallback_uuid_expr)
    parts_by_name = _street_components_sql("bk4.tail_arr", "bk5.route_tok", "bk5.route_len")
    if include_compat:
        step6_map = {"primary": parts_by_name["primary"]}
        step6b_map, step6c_map, step7_map = _final_compat_step_sql(parts_by_name["dir_arr"])
        return [
            *steps,
            ("bk6", step6_map),
            ("bk6a", parts_by_name["span_len_step"]),
            ("bk6a2", parts_by_name["suffix_ord_step"]),
            ("bk6b", step6b_map),
            ("bk6c", step6c_map),
            ("bk7", step7_map),
        ]
    route_cont_arr = _sql_text_array(sorted(set(ROUTE_CONTINUATION_TOKENS)))
    route_tail_arr = _sql_text_array(sorted(set(ROUTE_CONTINUATION_TOKENS) - set(DIRECTIONAL_TOKENS)))
    step7_map = {
        "building_key": (
            "(CASE WHEN bk1.zip5 <> '' AND bk3.house <> '' AND bk6.primary <> '' "
            "THEN LEFT(bk3.house || '|' || bk6.primary || '|' || bk1.zip5, 128) "
            "WHEN bk0.fallback IS NOT NULL THEN LEFT('uuid:' || bk0.fallback, 128) "
            "ELSE NULL::text END)::varchar(128)"
        ),
        "compat_sig": "''::varchar(128)",
        "is_route": "(bk5.route_tok <> '')",
        "rest_all_dirs": (
            f"(bk3.house <> '' AND ("
            f"bk3b.rest_line = '' "
            f"OR string_to_array(bk3b.rest_line, ' ') <@ {route_cont_arr} "
            f"OR (bk5.route_tok <> '' AND (right(bk1.cleaned, 1) IN ('/', '&') "
            f"OR (string_to_array(bk3b.rest_line, ' '))[cardinality(string_to_array(bk3b.rest_line, ' '))] = ANY({route_tail_arr})))))"
        ),
    }
    return [*steps, ("bk6", {"primary": parts_by_name["primary"]}), ("bk7", step7_map)]


def _render_lateral_pipeline(
    steps: list[tuple[str, dict[str, str]]],
    alias_prefix: str,
) -> tuple[list[str], str]:
    joins: list[str] = []
    alias_map = {name: f"{alias_prefix}_{idx}" for idx, (name, _) in enumerate(steps)}
    for raw_name, cols in steps:
        mapped = alias_map[raw_name]
        from_clause = cols.get("__from__")
        rendered_cols: list[str] = []
        for col_name, col_expr in cols.items():
            if col_name == "__from__":
                continue
            expr = col_expr
            for old_alias, new_alias in alias_map.items():
                expr = expr.replace(f"{old_alias}.", f"{new_alias}.")
            rendered_cols.append(f"{expr} AS {col_name}")
        source_sql = ""
        if from_clause is not None:
            for old_alias, new_alias in alias_map.items():
                from_clause = from_clause.replace(f"{old_alias}.", f"{new_alias}.")
            source_sql = f" FROM {from_clause}"
        # The always-true ON keeps each step a separate plan node. Without it the planner drops the step and
        # EXPLAIN inlines its expression into every reference, so the plan text grows to hundreds of MB.
        anchor = f"{mapped}.{next(name for name in cols if name != '__from__')}"
        joins.append(
            f"JOIN LATERAL (SELECT {', '.join(rendered_cols)}{source_sql} OFFSET 0) AS {mapped} "
            f"ON {anchor} IS NULL OR {anchor} IS NOT NULL"
        )
    return joins, alias_map[steps[-1][0]]


def _line2_fold_guards_sql(second_line_expr: str) -> tuple[str, str]:
    folded = f"translate(COALESCE(({second_line_expr})::text, ''), {_CHAR_FOLD_FROM}, {_CHAR_FOLD_TO})"
    return (
        f"NULLIF(BTRIM({folded}), '') IS NOT NULL",
        f"(left(ltrim({folded}, ' '), 1) IN ('/', '&'))",
    )


def _render_line2_fallback_joins(
    first_line_expr: str,
    second_line_expr: str,
    postal_code_expr: str,
    fallback_uuid_expr: str,
    prefix: str,
    *,
    include_compat: bool = True,
) -> tuple[list[str], str]:
    steps_l1 = _build_steps_sql(first_line_expr, postal_code_expr, "NULL::text", include_compat=include_compat)
    joins_l1, final_l1 = _render_lateral_pipeline(steps_l1, f"{prefix}_l1")
    combined_expr = f"(COALESCE(({first_line_expr})::text, '') || ' ' || COALESCE(({second_line_expr})::text, ''))"
    steps_comb = _build_steps_sql(combined_expr, postal_code_expr, "NULL::text", include_compat=include_compat)
    joins_comb, final_comb = _render_lateral_pipeline(steps_comb, f"{prefix}_cb")
    steps_l2 = _build_steps_sql(second_line_expr, postal_code_expr, "NULL::text", include_compat=include_compat)
    joins_l2, final_l2 = _render_lateral_pipeline(steps_l2, f"{prefix}_l2")
    comb_alias = f"{prefix}_cbres"
    l2_alias = f"{prefix}_l2res"
    out_alias = f"{prefix}_out"
    fallback_norm = f"NULLIF(BTRIM(LOWER(COALESCE(({fallback_uuid_expr})::text, ''))), '')"
    l2_present, l2_starts_route_sep = _line2_fold_guards_sql(second_line_expr)
    comb_lateral = (
        f"LEFT JOIN LATERAL ("
        f"SELECT {final_comb}.building_key, {final_comb}.compat_sig "
        f"FROM (SELECT 1 WHERE ({final_l1}.rest_all_dirs OR ({final_l1}.is_route AND {l2_starts_route_sep})) "
        f"AND {l2_present}) AS _{prefix}_need_cb "
        + " ".join(joins_comb)
        + f" WHERE {final_comb}.is_route AND {final_comb}.building_key IS NOT NULL"
        + f") AS {comb_alias} ON TRUE"
    )
    l2_lateral = (
        f"LEFT JOIN LATERAL ("
        f"SELECT {final_l2}.building_key, {final_l2}.compat_sig "
        f"FROM (SELECT 1 WHERE {comb_alias}.building_key IS NULL AND {final_l1}.building_key IS NULL "
        f"AND {l2_present}) AS _{prefix}_need_l2 " + " ".join(joins_l2) + f") AS {l2_alias} ON TRUE"
    )
    out_lateral = (
        f"CROSS JOIN LATERAL (SELECT "
        f"COALESCE({comb_alias}.building_key, {final_l1}.building_key, {l2_alias}.building_key, "
        f"CASE WHEN ({fallback_norm}) IS NOT NULL THEN LEFT('uuid:' || ({fallback_norm}), 128) END)::varchar(128) AS building_key, "
        f"CASE WHEN {comb_alias}.building_key IS NOT NULL THEN {comb_alias}.compat_sig "
        f"WHEN {final_l1}.building_key IS NOT NULL THEN {final_l1}.compat_sig "
        f"WHEN {l2_alias}.building_key IS NOT NULL THEN {l2_alias}.compat_sig "
        f"ELSE '' END::varchar(128) AS compat_sig OFFSET 0) AS {out_alias}"
    )
    return [*joins_l1, comb_lateral, l2_lateral, out_lateral], out_alias


def building_key_and_compat_sql(
    first_line_expr: str,
    postal_code_expr: str,
    fallback_uuid_expr: str = "NULL::text",
    *,
    second_line_expr: str | None = None,
    lateral_joins: list[str] | None = None,
    alias_prefix: str = "bkv4",
    include_compat: bool = True,
) -> tuple[str, str]:
    """Return ``(building_key_expr, compat_sig_expr)`` sharing one SQL normalization pass."""
    short_prefix = (
        f"b{len(lateral_joins)}"
        if (lateral_joins is not None and alias_prefix == "bkv4")
        else (f"{alias_prefix}_{len(lateral_joins)}" if lateral_joins is not None else alias_prefix)
    )
    if second_line_expr is not None:
        joins, final_alias = _render_line2_fallback_joins(
            first_line_expr,
            second_line_expr,
            postal_code_expr,
            fallback_uuid_expr,
            short_prefix,
            include_compat=include_compat,
        )
    else:
        steps = _build_steps_sql(first_line_expr, postal_code_expr, fallback_uuid_expr, include_compat=include_compat)
        joins, final_alias = _render_lateral_pipeline(steps, short_prefix)
    if lateral_joins is not None:
        lateral_joins.extend(joins)
        return f"{final_alias}.building_key", f"{final_alias}.compat_sig"
    from_clause = "FROM (VALUES (1)) AS _bkv4_seed " + " ".join(joins)
    return (
        f"(SELECT {final_alias}.building_key {from_clause})",
        f"(SELECT {final_alias}.compat_sig {from_clause})",
    )


def building_key_sql(
    first_line_expr: str,
    postal_code_expr: str,
    fallback_uuid_expr: str = "NULL::text",
    *,
    second_line_expr: str | None = None,
    lateral_joins: list[str] | None = None,
) -> str:
    """Build the V4 scalar building key, sharing intermediate joins when provided."""
    bldg_expr, _compat_expr = building_key_and_compat_sql(
        first_line_expr,
        postal_code_expr,
        fallback_uuid_expr,
        second_line_expr=second_line_expr,
        lateral_joins=lateral_joins,
        include_compat=False,
    )
    return bldg_expr


def alias_compat_sig_sql(
    compat_sig_expr: str,
    legacy_key_expr: str,
    canonical_key_expr: str,
) -> str:
    """Rewrite a leading aliased street-core token when clinician-scoped office aliasing fires."""
    leg_primary = f"split_part({legacy_key_expr}, '|', 2)"
    can_primary = f"split_part({canonical_key_expr}, '|', 2)"
    hs = f"split_part({compat_sig_expr}, '|', 1)"
    pre = f"split_part({compat_sig_expr}, '|', 2)"
    post = f"split_part({compat_sig_expr}, '|', 3)"
    core = f"split_part({compat_sig_expr}, '|', 4)"
    sfx = f"split_part({compat_sig_expr}, '|', 5)"
    rewritten_core = (
        f"LEFT(CASE WHEN {core} = {leg_primary} THEN {can_primary} "
        f"WHEN LEFT({core}, length({leg_primary}) + 1) = ({leg_primary} || '_') "
        f"THEN {can_primary} || substr({core}, length({leg_primary}) + 1) "
        f"ELSE {core} END, 96)"
    )
    return (
        f"(CASE WHEN {compat_sig_expr} = '' OR {canonical_key_expr} IS NULL "
        f"OR {canonical_key_expr} = {legacy_key_expr} OR {leg_primary} = '' OR {can_primary} = '' "
        f"THEN {compat_sig_expr} "
        f"ELSE {hs} || '|' || {pre} || '|' || {post} || '|' || ({rewritten_core}) || '|' || {sfx} "
        "END)::varchar(128)"
    )


def compat_compatible_sql(left_alias: str, right_alias: str) -> str:
    """Return a SQL boolean predicate testing symmetric site-signature compatibility."""
    return (
        f"({left_alias}.hs = '' OR {right_alias}.hs = '' OR {left_alias}.hs = {right_alias}.hs) "
        f"AND ({left_alias}.pre = '' OR {right_alias}.pre = '' OR {left_alias}.pre = {right_alias}.pre) "
        f"AND ({left_alias}.post = '' OR {right_alias}.post = '' OR {left_alias}.post = {right_alias}.post) "
        f"AND NOT ({left_alias}.pre <> '' AND {left_alias}.post = '' AND {right_alias}.pre = '' "
        f"AND {right_alias}.post <> '' AND {left_alias}.pre <> {right_alias}.post) "
        f"AND NOT ({right_alias}.pre <> '' AND {right_alias}.post = '' AND {left_alias}.pre = '' "
        f"AND {left_alias}.post <> '' AND {right_alias}.pre <> {left_alias}.post) "
        f"AND ({left_alias}.core = '' OR {right_alias}.core = '' OR {left_alias}.core = {right_alias}.core) "
        f"AND ({left_alias}.sfx = '' OR {right_alias}.sfx = '' OR {left_alias}.sfx = {right_alias}.sfx)"
    )


def compat_subsumes_sql(broad_alias: str, narrow_alias: str) -> str:
    """Return a SQL boolean predicate testing whether ``broad_alias`` subsumes ``narrow_alias``."""
    return (
        f"({compat_compatible_sql(broad_alias, narrow_alias)}) "
        f"AND ({narrow_alias}.hs = '' OR {broad_alias}.hs = {narrow_alias}.hs) "
        f"AND ({narrow_alias}.pre = '' OR {broad_alias}.pre = {narrow_alias}.pre) "
        f"AND ({narrow_alias}.post = '' OR {broad_alias}.post = {narrow_alias}.post) "
        f"AND ({narrow_alias}.core = '' OR {broad_alias}.core = {narrow_alias}.core) "
        f"AND ({narrow_alias}.sfx = '' OR {broad_alias}.sfx = {narrow_alias}.sfx)"
    )


def site_key_for_resolved_sig_sql(base_key_expr: str, resolved_sig_expr: str) -> str:
    """Build the deterministic bounded <=128-char split site key matching Python and Rust."""
    digest12 = f"left(encode(sha256(convert_to({resolved_sig_expr}, 'UTF8')), 'hex'), 12)"
    return f"(LEFT({base_key_expr}, 112) || '#s:' || {digest12})::varchar(128)"
