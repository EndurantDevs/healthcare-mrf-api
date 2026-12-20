# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Tokenized, wildcard-safe provider name search SQL predicates and query validation."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import sanic

NAME_LIKE_TEMPLATE = (
    "LOWER("
    "COALESCE({alias}provider_first_name,'') || ' ' || "
    "COALESCE({alias}provider_last_name,'') || ' ' || "
    "COALESCE({alias}provider_organization_name,'') || ' ' || "
    "COALESCE({alias}provider_other_organization_name,'') || ' ' || "
    "COALESCE({alias}do_business_as_text,'')"
    ")"
)

ORGANIZATION_LIKE_TEMPLATE = (
    "LOWER("
    "COALESCE({alias}provider_organization_name,'') || ' ' || "
    "COALESCE({alias}provider_other_organization_name,'') || ' ' || "
    "COALESCE({alias}do_business_as_text,'')"
    ")"
)

_EXACT_NPI_QUERY_RE = re.compile(r"^\s*(?:npi(?:\s+|\s*[:#-]\s*))?([1-9][0-9]{9})\s*$", re.IGNORECASE)
_ATTACHED_PREFIX_DOT_RE = re.compile(r"\b(dr|prof|st)\.(?=[A-Za-z]{2,})", flags=re.IGNORECASE)
_RAW_WORD_RE = re.compile(r"[^\W_]+(?:['’.-][^\W_]+)*", flags=re.UNICODE)
_DOTTED_CREDENTIAL_RE = re.compile(r"^[a-z](?:\.[a-z])+\.?$", re.IGNORECASE)
_APOSTROPHE_CANDIDATE_RE = re.compile(
    r"^(?:o(?:bri|con|don|gra|har|kee|lea|mal|mea|nei|rei|rou|she|sul|too)"
    r"|d(?:ang|ami|ama|and|ant|ago|ale|amb|ono))[a-z]+$"
)

_LEADING_TITLES = frozenset({"dr", "doctor", "prof", "professor"})

_UNAMBIGUOUS_CREDENTIALS = frozenset(
    {
        "md",
        "dds",
        "dmd",
        "dpm",
        "phd",
        "psyd",
        "pharmd",
        "pac",
        "pa-c",
        "fnp",
        "fnp-c",
        "fnp-bc",
        "aprn",
        "arnp",
        "crna",
        "cnm",
        "lcsw",
        "lmft",
        "lpc",
        "lcpc",
        "lmhc",
        "dpt",
        "bcba",
        "np-c",
        "anp",
        "agnp",
        "pmhnp",
        "whnp",
        "acnp",
        "slp",
        "ccc-slp",
        "msw",
        "mspt",
        "mbbs",
        "facs",
    }
)

_GENERATIONAL_SUFFIXES = frozenset({"jr", "sr", "ii", "iii", "iv"})

# Short 2-letter credentials that collide with real surnames or partial words
# (e.g. "Kim Do", "Jack Ma", "Orofacial pa"). Strip immediately only when
# comma-preceded or dotted (e.g. "Smith, DO", "Smith D.O."), otherwise keep in
# primary search and offer a fallback when 3+ tokens yield zero hits.
_AMBIGUOUS_CREDENTIALS = frozenset({"do", "pa", "np", "ma", "rn", "pt", "ot", "dc", "od", "ms"})

_ORG_HINT_KEYWORDS = frozenset(
    {
        "advanced",
        "associates",
        "care",
        "center",
        "clinic",
        "dental",
        "dentistry",
        "family",
        "general",
        "group",
        "health",
        "healthcare",
        "hospital",
        "imaging",
        "institute",
        "medical",
        "medicine",
        "memorial",
        "new",
        "north",
        "oral",
        "orthopedic",
        "pediatric",
        "pharmacy",
        "primary",
        "regional",
        "river",
        "south",
        "surgery",
        "surgical",
        "therapy",
        "university",
        "urgent",
        "west",
        "east",
    }
)

_NICKNAME_GROUPS: tuple[tuple[str, ...], ...] = (
    ("dave", "david"),
    ("bob", "rob", "bobby", "robert"),
    ("bill", "will", "billy", "william"),
    ("mike", "mikey", "michael"),
    ("jim", "jimmy", "james"),
    ("dan", "danny", "daniel"),
    ("chris", "christopher"),
    ("matt", "matthew"),
    ("tom", "tommy", "thomas"),
    ("joe", "joey", "joseph"),
    ("nick", "nicholas"),
    ("alex", "alexander", "alexandra"),
    ("sam", "samuel", "samantha"),
    ("ben", "benjamin"),
    ("jon", "jonathan"),
    ("steve", "steven", "stephen"),
    ("jeff", "jeffrey"),
    ("greg", "gregory"),
    ("josh", "joshua"),
    ("rick", "rich", "richard"),
    ("ed", "eddie", "edward"),
    ("andy", "drew", "andrew"),
    ("tony", "anthony"),
    ("tim", "timmy", "timothy"),
    ("ken", "kenny", "kenneth"),
    ("ron", "ronald"),
    ("pat", "patrick", "patricia"),
    ("liz", "beth", "betty", "elizabeth"),
    ("kate", "katie", "kathy", "cathy", "katherine", "catherine"),
    ("jen", "jenny", "jennifer"),
    ("meg", "maggie", "margaret"),
    ("sue", "suzie", "susan"),
    ("deb", "debbie", "deborah"),
    ("becky", "rebecca"),
    ("steph", "stephanie"),
    ("kim", "kimberly"),
    ("vicky", "victoria"),
    ("chuck", "charlie", "charles"),
    ("phil", "phillip", "philip"),
    ("al", "alan", "allen", "albert"),
)

_NICKNAME_MAP: dict[str, tuple[str, ...]] = {}
for _group in _NICKNAME_GROUPS:
    for _member in _group:
        _NICKNAME_MAP[_member] = tuple(other for other in _group if other != _member)


@dataclass(frozen=True, slots=True)
class ParsedProviderQuery:
    """Structured interpretation of a user-supplied provider autocomplete query."""

    raw: str
    exact_npi: int | None = None
    tokens: tuple[str, ...] = ()
    comma_reversed: bool = False
    middle_hint: str | None = None
    credential_hints: tuple[str, ...] = ()
    has_org_hint: bool = False
    fallback_without_trailing_credential: ParsedProviderQuery | None = None
    fallback_without_middle: ParsedProviderQuery | None = None
    fallback_leading_person: ParsedProviderQuery | None = None


def _alias_prefix(alias: str) -> str:
    return alias if not alias or alias.endswith(".") else f"{alias}."


def escape_like_literal(value: str) -> str:
    """Escape SQL LIKE metacharacters using backslash escaping."""

    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def extract_npi_from_query(raw_text: Any) -> int | None:
    """Return an exact 10-digit NPI when the entire query represents an NPI."""

    match = _EXACT_NPI_QUERY_RE.match(str(raw_text or ""))
    return int(match.group(1)) if match else None


def name_like_clause(alias: str = "", param: str = "name_like") -> str:
    """Return a single full-name LIKE predicate referencing a named bind parameter."""

    expr = NAME_LIKE_TEMPLATE.format(alias=_alias_prefix(alias))
    param_ref = param if param.startswith(":") else f":{param}"
    return f"({expr} LIKE {param_ref})"


def name_search_tokens(raw_text: Any) -> tuple[str, ...]:
    """Return stable lowercased alphanumeric terms for order-insensitive name matching."""

    return tuple(
        dict.fromkeys(token.lower() for token in re.findall(r"[^\W_]+", str(raw_text or ""), flags=re.UNICODE) if token)
    )


def validate_name_query_tokens(raw_text: Any, param_name: str = "q") -> tuple[str, ...]:
    """Require at least one alphanumeric term of at least two characters in a supplied name query."""

    tokens = name_search_tokens(raw_text)
    if not any(len(token) >= 2 for token in tokens):
        raise sanic.exceptions.InvalidUsage(
            f"{param_name} must contain at least one alphanumeric term of at least 2 characters"
        )
    return tokens


def _normalize_raw_word(raw_word: str) -> str:
    normalized = raw_word.replace("’", "'").strip(".-'").lower()
    if "." in normalized:
        normalized = normalized.replace(".", "")
    return normalized


def _extract_raw_words(segment: str) -> list[tuple[str, str]]:
    expanded = _ATTACHED_PREFIX_DOT_RE.sub(r"\1 ", segment)
    words: list[tuple[str, str]] = []
    for raw_word in _RAW_WORD_RE.findall(expanded):
        cleaned = _normalize_raw_word(raw_word)
        if cleaned:
            words.append((raw_word, cleaned))
    return words


def _is_credential_or_suffix(raw_word: str, cleaned: str, *, allow_ambiguous: bool) -> tuple[bool, bool]:
    """Return (is_strippable, is_credential_hint) for one trailing token."""

    if cleaned in _GENERATIONAL_SUFFIXES:
        return True, False
    if cleaned in _UNAMBIGUOUS_CREDENTIALS:
        return True, True
    if cleaned in _AMBIGUOUS_CREDENTIALS and (allow_ambiguous or bool(_DOTTED_CREDENTIAL_RE.match(raw_word))):
        return True, True
    return False, False


def _strip_trailing_credentials(
    words: list[tuple[str, str]],
    *,
    allow_ambiguous: bool,
) -> tuple[list[tuple[str, str]], list[str]]:
    kept_words = list(words)
    credential_hints: list[str] = []
    while len(kept_words) > 1:
        raw_word, cleaned = kept_words[-1]
        is_strippable, is_credential_hint = _is_credential_or_suffix(
            raw_word,
            cleaned,
            allow_ambiguous=allow_ambiguous,
        )
        if not is_strippable:
            break
        has_remaining_searchable = any(len(word_pair[1]) >= 2 for word_pair in kept_words[:-1])
        if not has_remaining_searchable:
            break
        kept_words.pop()
        if is_credential_hint and cleaned not in credential_hints:
            credential_hints.append(cleaned)
    credential_hints.reverse()
    return kept_words, credential_hints


def _strip_leading_titles(words: list[tuple[str, str]]) -> list[tuple[str, str]]:
    kept_words = list(words)
    while len(kept_words) > 1 and kept_words[0][1] in _LEADING_TITLES:
        if not any(len(word_pair[1]) >= 2 for word_pair in kept_words[1:]):
            break
        kept_words.pop(0)
    return kept_words


def _split_comma_segments(raw_text: str) -> tuple[list[tuple[str, str]], bool, list[str]]:
    if "," not in raw_text:
        words = _strip_leading_titles(_extract_raw_words(raw_text))
        words, credential_hints = _strip_trailing_credentials(words, allow_ambiguous=False)
        return words, False, credential_hints
    segments = [part.strip() for part in raw_text.split(",") if part.strip()]
    if len(segments) <= 1:
        words = _strip_leading_titles(_extract_raw_words(segments[0] if segments else raw_text))
        words, credential_hints = _strip_trailing_credentials(words, allow_ambiguous=False)
        return words, False, credential_hints
    credential_hints: list[str] = []
    name_segments: list[list[tuple[str, str]]] = []
    for index, segment in enumerate(segments):
        seg_words = _extract_raw_words(segment)
        if not seg_words:
            continue
        is_credential_segment = index > 0 and all(
            _is_credential_or_suffix(raw_w, clean_w, allow_ambiguous=True)[0] for raw_w, clean_w in seg_words
        )
        if is_credential_segment:
            for raw_w, clean_w in seg_words:
                is_strippable_token, is_credential_hint = _is_credential_or_suffix(
                    raw_w,
                    clean_w,
                    allow_ambiguous=True,
                )
                if is_strippable_token and is_credential_hint and clean_w not in credential_hints:
                    credential_hints.append(clean_w)
            continue
        name_segments.append(seg_words)
    if len(name_segments) >= 2:
        left_words = _strip_leading_titles(name_segments[0])
        right_words = _strip_leading_titles([word for seg in name_segments[1:] for word in seg])
        right_words, trailing_hints = _strip_trailing_credentials(right_words, allow_ambiguous=True)
        for hint in trailing_hints:
            if hint not in credential_hints:
                credential_hints.append(hint)
        return left_words + right_words, True, credential_hints
    words = _strip_leading_titles(name_segments[0] if name_segments else [])
    words, trailing_hints = _strip_trailing_credentials(words, allow_ambiguous=False)
    for hint in trailing_hints:
        if hint not in credential_hints:
            credential_hints.append(hint)
    return words, False, credential_hints


def _extract_middle_initial(tokens: tuple[str, ...], comma_reversed: bool) -> tuple[tuple[str, ...], str | None]:
    if len(tokens) != 3:
        return tokens, None
    t0, t1, t2 = tokens
    if comma_reversed and len(t0) >= 2 and len(t1) >= 2 and len(t2) == 1 and t2.isalpha():
        return (t0, t1), t2
    if not comma_reversed and len(t0) >= 2 and len(t1) == 1 and t1.isalpha() and len(t2) >= 2:
        return (t0, t2), t1
    return tokens, None


def _build_ambiguous_credential_fallback(
    tokens: tuple[str, ...],
    *,
    raw: str,
    comma_reversed: bool,
    middle_hint: str | None,
    credential_hints: tuple[str, ...],
) -> ParsedProviderQuery | None:
    if len(tokens) < 3 or tokens[-1] not in _AMBIGUOUS_CREDENTIALS:
        return None
    stripped_tokens, stripped_middle = _extract_middle_initial(tokens[:-1], comma_reversed)
    hints = tuple(dict.fromkeys((*credential_hints, tokens[-1])))
    return ParsedProviderQuery(
        raw=raw,
        tokens=stripped_tokens,
        comma_reversed=comma_reversed,
        middle_hint=middle_hint or stripped_middle,
        credential_hints=hints,
        has_org_hint=any(tok in _ORG_HINT_KEYWORDS for tok in stripped_tokens),
    )


def _build_middle_name_fallback(
    tokens: tuple[str, ...],
    *,
    raw: str,
    comma_reversed: bool,
    has_org_hint: bool,
    credential_hints: tuple[str, ...],
) -> ParsedProviderQuery | None:
    if len(tokens) != 3 or has_org_hint:
        return None
    if not all(len(token) >= 2 and token.replace("'", "").replace("-", "").isalpha() for token in tokens):
        return None
    if comma_reversed:
        return ParsedProviderQuery(
            raw=raw,
            tokens=(tokens[0], tokens[1]),
            comma_reversed=True,
            middle_hint=tokens[2][0],
            credential_hints=credential_hints,
            has_org_hint=False,
        )
    return ParsedProviderQuery(
        raw=raw,
        tokens=(tokens[0], tokens[2]),
        comma_reversed=False,
        middle_hint=tokens[1][0],
        credential_hints=credential_hints,
        has_org_hint=False,
    )


def _build_leading_person_fallback(
    tokens: tuple[str, ...],
    *,
    raw: str,
    comma_reversed: bool,
    credential_hints: tuple[str, ...],
) -> ParsedProviderQuery | None:
    if len(tokens) < 4 or comma_reversed:
        return None
    first, second = tokens[0], tokens[1]
    if len(first) < 2 or len(second) < 2 or not (first.isalpha() and second.isalpha()):
        return None
    if first in _ORG_HINT_KEYWORDS or second in _ORG_HINT_KEYWORDS:
        return None
    extra_hints = list(credential_hints)
    if len(tokens) >= 3 and (tokens[2] in _UNAMBIGUOUS_CREDENTIALS or tokens[2] in _AMBIGUOUS_CREDENTIALS):
        if tokens[2] not in extra_hints:
            extra_hints.append(tokens[2])
    return ParsedProviderQuery(
        raw=raw,
        tokens=(first, second),
        comma_reversed=False,
        middle_hint=None,
        credential_hints=tuple(extra_hints),
        has_org_hint=False,
    )


def parse_provider_query(raw_text: Any) -> ParsedProviderQuery:
    """Parse a user provider query into NPI, name tokens, and autocomplete hints."""

    raw = str(raw_text or "").strip()
    if not raw:
        return ParsedProviderQuery(raw="")
    exact_npi = extract_npi_from_query(raw)
    if exact_npi is not None:
        return ParsedProviderQuery(raw=raw, exact_npi=exact_npi)
    words, is_comma_reversed, credential_hints = _split_comma_segments(raw)
    deduped_tokens = tuple(dict.fromkeys(cleaned for _, cleaned in words if cleaned))
    if not any(len(token) >= 2 for token in deduped_tokens):
        deduped_tokens = name_search_tokens(raw)
    core_tokens, middle_hint = _extract_middle_initial(deduped_tokens, is_comma_reversed)
    normalized_hints = tuple(credential_hints)
    has_org_hint = any(token in _ORG_HINT_KEYWORDS for token in core_tokens)
    ambiguous_fallback = _build_ambiguous_credential_fallback(
        core_tokens,
        raw=raw,
        comma_reversed=is_comma_reversed,
        middle_hint=middle_hint,
        credential_hints=normalized_hints,
    )
    middle_fallback = _build_middle_name_fallback(
        core_tokens,
        raw=raw,
        comma_reversed=is_comma_reversed,
        has_org_hint=has_org_hint,
        credential_hints=normalized_hints,
    )
    leading_person_fallback = _build_leading_person_fallback(
        core_tokens,
        raw=raw,
        comma_reversed=is_comma_reversed,
        credential_hints=normalized_hints,
    )
    return ParsedProviderQuery(
        raw=raw,
        tokens=core_tokens,
        comma_reversed=is_comma_reversed,
        middle_hint=middle_hint,
        credential_hints=normalized_hints,
        has_org_hint=has_org_hint,
        fallback_without_trailing_credential=ambiguous_fallback,
        fallback_without_middle=middle_fallback,
        fallback_leading_person=leading_person_fallback,
    )


def token_like_variants(token: str) -> tuple[str, ...]:
    """Return apostrophe- and hyphen-tolerant base variants for a lowercased name token."""

    variants = [token]
    if "'" in token:
        collapsed = token.replace("'", "")
        if len(collapsed) >= 2 and collapsed not in variants:
            variants.append(collapsed)
    elif _APOSTROPHE_CANDIDATE_RE.match(token):
        apostrophe_form = f"{token[0]}'{token[1:]}"
        if apostrophe_form not in variants:
            variants.append(apostrophe_form)
    if "-" in token:
        spaced = token.replace("-", " ")
        collapsed = token.replace("-", "")
        if len(spaced) >= 2 and spaced not in variants:
            variants.append(spaced)
        if len(collapsed) >= 2 and collapsed not in variants:
            variants.append(collapsed)
    return tuple(variants)


def nickname_variants(token: str) -> tuple[str, ...]:
    """Return curated bidirectional given-name nickname equivalents."""

    return _NICKNAME_MAP.get(token, ())


def first_name_expr(alias: str) -> str:
    """Return the indexed lowercased first-name SQL expression."""

    return f"LOWER(COALESCE({_alias_prefix(alias)}provider_first_name, ''))"


def last_name_expr(alias: str) -> str:
    """Return the indexed lowercased last-name SQL expression."""

    return f"LOWER(COALESCE({_alias_prefix(alias)}provider_last_name, ''))"


def middle_name_expr(alias: str) -> str:
    """Return the lowercased middle-name SQL expression."""

    return f"LOWER(COALESCE({_alias_prefix(alias)}provider_middle_name, ''))"


def organization_expr(alias: str) -> str:
    """Return the indexed lowercased organization/DBA SQL expression."""

    return ORGANIZATION_LIKE_TEMPLATE.format(alias=_alias_prefix(alias))


def _like_patterns_clause(
    column_expr: str,
    patterns: Sequence[str],
    param_name: str,
    parameter_map: dict[str, Any],
) -> str:
    unique_patterns = tuple(dict.fromkeys(patterns))
    if len(unique_patterns) == 1:
        parameter_map[param_name] = unique_patterns[0]
        return f"({column_expr} LIKE :{param_name})"
    parameter_map[param_name] = list(unique_patterns)
    return f"({column_expr} LIKE ANY(CAST(:{param_name} AS text[])))"


def _person_prefix_patterns(
    token: str, *, include_inner_word: bool = False, include_nicknames: bool = False
) -> list[str]:
    base_variants = list(token_like_variants(token))
    if include_nicknames:
        for alias_name in nickname_variants(token):
            if alias_name not in base_variants:
                base_variants.append(alias_name)
    patterns: list[str] = []
    for variant in base_variants:
        escaped = escape_like_literal(variant)
        patterns.append(f"{escaped}%")
        if include_inner_word and len(variant) >= 3:
            patterns.append(f"% {escaped}%")
            patterns.append(f"%-{escaped}%")
    return patterns


def _word_boundary_check_sql(
    column_expr: str,
    variants: Sequence[str],
    param_name: str,
    parameter_map: dict[str, Any],
) -> str:
    checks: list[str] = []
    for index, variant in enumerate(variants):
        raw_param = f"{param_name}_w{index}"
        parameter_map[raw_param] = variant
        checks.append(
            f"(LEFT({column_expr}, {len(variant)}) = :{raw_param} "
            f"OR POSITION(' ' || :{raw_param} IN {column_expr}) > 0 "
            f"OR POSITION('-' || :{raw_param} IN {column_expr}) > 0)"
        )
    return checks[0] if len(checks) == 1 else f"({' OR '.join(checks)})"


def _org_token_clause(
    org_sql: str,
    token: str,
    param_name: str,
    parameter_map: dict[str, Any],
    *,
    use_single_scan: bool = False,
) -> str:
    if len(token) == 1:
        parameter_map[param_name] = token
        return f"(LEFT({org_sql}, 1) = :{param_name} OR POSITION(' ' || :{param_name} IN {org_sql}) > 0)"
    variants = token_like_variants(token)
    if use_single_scan and len(token) >= 3:
        sub_patterns = [f"%{escape_like_literal(variant)}%" for variant in variants]
        sub_clause = _like_patterns_clause(org_sql, sub_patterns, param_name, parameter_map)
        boundary_clause = _word_boundary_check_sql(org_sql, variants, param_name, parameter_map)
        return f"({sub_clause} AND {boundary_clause})"
    patterns: list[str] = []
    for variant in variants:
        escaped = escape_like_literal(variant)
        patterns.append(f"{escaped}%")
        patterns.append(f"% {escaped}%")
    return _like_patterns_clause(org_sql, patterns, param_name, parameter_map)


def _field_initial_or_prefix_clause(
    column_expr: str,
    token: str,
    param_name: str,
    parameter_map: dict[str, Any],
    *,
    include_inner_word: bool = False,
    include_nicknames: bool = False,
) -> str:
    if len(token) == 1:
        parameter_map[param_name] = token
        return f"(LEFT({column_expr}, 1) = :{param_name})"
    patterns = _person_prefix_patterns(
        token,
        include_inner_word=include_inner_word,
        include_nicknames=include_nicknames,
    )
    return _like_patterns_clause(column_expr, patterns, param_name, parameter_map)


def _compound_surname_patterns(first_tok: str, second_tok: str) -> list[str]:
    f_esc = escape_like_literal(first_tok)
    s_esc = escape_like_literal(second_tok)
    patterns = [f"{f_esc}%{s_esc}%"]
    if first_tok == "st":
        patterns.append(f"saint%{s_esc}%")
    elif first_tok == "saint":
        patterns.append(f"st%{s_esc}%")
    elif first_tok == "mt":
        patterns.append(f"mount%{s_esc}%")
    elif first_tok == "mount":
        patterns.append(f"mt%{s_esc}%")
    return patterns


def _two_token_provider_clause(
    alias: str,
    t0: str,
    t1: str,
    base_param: str,
    parameter_map: dict[str, Any],
    *,
    comma_reversed: bool,
) -> str:
    f_sql = first_name_expr(alias)
    l_sql = last_name_expr(alias)
    org_sql = organization_expr(alias)
    arms: list[str] = []
    pairs = ((t1, t0), (t0, t1)) if comma_reversed else ((t0, t1), (t1, t0))
    seen_pairs: set[tuple[str, str]] = set()
    for pair_idx, (first_tok, last_tok) in enumerate(pairs):
        if (first_tok, last_tok) in seen_pairs:
            continue
        seen_pairs.add((first_tok, last_tok))
        first_clause = _field_initial_or_prefix_clause(
            f_sql,
            first_tok,
            f"{base_param}_f{pair_idx}",
            parameter_map,
            include_nicknames=len(last_tok) >= 3,
        )
        last_clause = _field_initial_or_prefix_clause(
            l_sql,
            last_tok,
            f"{base_param}_l{pair_idx}",
            parameter_map,
            include_inner_word=len(last_tok) >= 3,
        )
        arms.append(f"({first_clause} AND {last_clause})")
    if len(t0) >= 2 and len(t1) >= 2:
        compound = _like_patterns_clause(
            l_sql,
            _compound_surname_patterns(t0, t1),
            f"{base_param}_cmp",
            parameter_map,
        )
        arms.append(compound)
    elif t0 in {"o", "d"} and len(t1) >= 3:
        s_esc = escape_like_literal(t1)
        arms.append(
            _like_patterns_clause(
                l_sql,
                [f"{t0}'{s_esc}%", f"{t0} {s_esc}%", f"{t0}{s_esc}%"],
                f"{base_param}_apo",
                parameter_map,
            )
        )
    org_0 = _org_token_clause(org_sql, t0, f"{base_param}_o0", parameter_map, use_single_scan=True)
    org_1 = _org_token_clause(org_sql, t1, f"{base_param}_o1", parameter_map, use_single_scan=True)
    arms.append(f"({org_0} AND {org_1})")
    return f"({' OR '.join(arms)})"


def _middle_name_or_initial_clause(
    m_sql: str,
    token: str,
    param_name: str,
    parameter_map: dict[str, Any],
) -> str:
    if len(token) == 1:
        parameter_map[param_name] = token
        return f"(LEFT({m_sql}, 1) = :{param_name})"
    prefix_clause = _field_initial_or_prefix_clause(m_sql, token, param_name, parameter_map)
    init_param = f"{param_name}_init"
    parameter_map[init_param] = token[0]
    return f"({prefix_clause} OR {m_sql} = :{init_param})"


def _multi_token_provider_clause(
    alias: str,
    tokens: tuple[str, ...],
    base_param: str,
    parameter_map: dict[str, Any],
    *,
    comma_reversed: bool,
) -> str:
    f_sql = first_name_expr(alias)
    l_sql = last_name_expr(alias)
    m_sql = middle_name_expr(alias)
    org_sql = organization_expr(alias)
    arms: list[str] = []
    if len(tokens) == 3:
        t0, t1, t2 = tokens
        if comma_reversed:
            l_c = _field_initial_or_prefix_clause(l_sql, t0, f"{base_param}_ml", parameter_map, include_inner_word=True)
            f_c = _field_initial_or_prefix_clause(
                f_sql, t1, f"{base_param}_mf", parameter_map, include_nicknames=len(t0) >= 3
            )
            m_c = _middle_name_or_initial_clause(m_sql, t2, f"{base_param}_mm", parameter_map)
            arms.append(f"({l_c} AND {f_c} AND {m_c})")
        else:
            f_c = _field_initial_or_prefix_clause(
                f_sql, t0, f"{base_param}_mf", parameter_map, include_nicknames=len(t2) >= 3
            )
            m_c = _middle_name_or_initial_clause(m_sql, t1, f"{base_param}_mm", parameter_map)
            l_c = _field_initial_or_prefix_clause(l_sql, t2, f"{base_param}_ml", parameter_map, include_inner_word=True)
            arms.append(f"({f_c} AND {l_c} AND {m_c})")
            cmp_l = _like_patterns_clause(
                l_sql, _compound_surname_patterns(t1, t2), f"{base_param}_mcmp", parameter_map
            )
            arms.append(f"({f_c} AND {cmp_l})")
    org_clauses = [
        _org_token_clause(org_sql, tok, f"{base_param}_mo{idx}", parameter_map, use_single_scan=True)
        for idx, tok in enumerate(tokens)
    ]
    arms.append(f"({' AND '.join(org_clauses)})")
    return f"({' OR '.join(arms)})"


def parsed_query_filter_clause(
    alias: str,
    parsed: ParsedProviderQuery,
    base_param: str = "q",
) -> tuple[str, dict[str, Any]]:
    """Build indexed word-prefix and cross-field SQL predicates for a parsed q query."""

    tokens = parsed.tokens
    if not tokens:
        return "FALSE", {}
    parameter_map: dict[str, Any] = {}
    if len(tokens) == 1:
        tok = tokens[0]
        l_clause = _field_initial_or_prefix_clause(
            last_name_expr(alias),
            tok,
            f"{base_param}_l",
            parameter_map,
            include_inner_word=len(tok) >= 3,
        )
        f_clause = _field_initial_or_prefix_clause(
            first_name_expr(alias),
            tok,
            f"{base_param}_f",
            parameter_map,
        )
        o_clause = _org_token_clause(organization_expr(alias), tok, f"{base_param}_o", parameter_map)
        return f"({l_clause} OR {f_clause} OR {o_clause})", parameter_map
    if len(tokens) == 2:
        clause = _two_token_provider_clause(
            alias,
            tokens[0],
            tokens[1],
            base_param,
            parameter_map,
            comma_reversed=parsed.comma_reversed,
        )
        return clause, parameter_map
    clause = _multi_token_provider_clause(
        alias,
        tokens,
        base_param,
        parameter_map,
        comma_reversed=parsed.comma_reversed,
    )
    return clause, parameter_map


def fuzzy_threshold_for_token(token: str) -> float:
    """Return a conservative pg_trgm similarity threshold calibrated by token length."""

    return 0.45 if len(token) >= 7 else 0.50


def _two_token_fuzzy_clause(
    f_sql: str,
    l_sql: str,
    first_token: str,
    last_token: str,
    base_param: str,
    parameter_map: dict[str, Any],
) -> tuple[str, dict[str, Any], float, str] | None:
    arm_specs: list[tuple[str, str, float]] = []
    if len(last_token) >= 5 and last_token.replace("'", "").replace("-", "").isalpha():
        f_clause = _field_initial_or_prefix_clause(
            f_sql,
            first_token,
            f"{base_param}_fp",
            parameter_map,
            include_nicknames=True,
        )
        parameter_map[f"{base_param}_lf"] = last_token
        arm_specs.append(
            (
                f"{f_clause} AND {l_sql} % :{base_param}_lf",
                f"similarity({l_sql}, :{base_param}_lf)",
                fuzzy_threshold_for_token(last_token),
            )
        )
    if len(first_token) >= 5 and first_token.replace("'", "").replace("-", "").isalpha() and len(last_token) >= 3:
        l_clause = _field_initial_or_prefix_clause(
            l_sql,
            last_token,
            f"{base_param}_lp",
            parameter_map,
            include_inner_word=True,
        )
        parameter_map[f"{base_param}_ff"] = first_token
        arm_specs.append(
            (
                f"{l_clause} AND {f_sql} % :{base_param}_ff",
                f"similarity({f_sql}, :{base_param}_ff)",
                fuzzy_threshold_for_token(first_token),
            )
        )
    if not arm_specs:
        return None
    session_threshold = min(arm_threshold for _, _, arm_threshold in arm_specs)
    arms: list[str] = []
    score_terms: list[str] = []
    for arm_where, arm_score, arm_threshold in arm_specs:
        if arm_threshold > session_threshold:
            arms.append(f"({arm_where} AND {arm_score} >= {arm_threshold:.2f})")
        else:
            arms.append(f"({arm_where})")
        score_terms.append(arm_score)
    score_sql = score_terms[0] if len(score_terms) == 1 else f"GREATEST({', '.join(score_terms)})"
    return f"({' OR '.join(arms)})", parameter_map, session_threshold, score_sql


def fuzzy_name_filter_clause(
    alias: str,
    parsed: ParsedProviderQuery,
    base_param: str = "q_fuzzy",
) -> tuple[str, dict[str, Any], float, str] | None:
    """Build a bounded per-column pg_trgm fuzzy predicate and similarity score expression.

    Returns ``(where_sql, params, threshold, score_sql)`` or ``None`` when no token
    is eligible for safe trigram fuzzy matching.
    """

    tokens = parsed.tokens
    if parsed.exact_npi is not None or not tokens or len(tokens) > 2:
        return None
    f_sql = first_name_expr(alias)
    l_sql = last_name_expr(alias)
    parameter_map: dict[str, Any] = {}
    if len(tokens) == 1:
        tok = tokens[0]
        if parsed.has_org_hint or len(tok) < 5 or not tok.replace("'", "").replace("-", "").isalpha():
            return None
        threshold = fuzzy_threshold_for_token(tok)
        parameter_map[base_param] = tok
        return f"({l_sql} % :{base_param})", parameter_map, threshold, f"similarity({l_sql}, :{base_param})"
    first_token, last_token = (tokens[1], tokens[0]) if parsed.comma_reversed else (tokens[0], tokens[1])
    return _two_token_fuzzy_clause(f_sql, l_sql, first_token, last_token, base_param, parameter_map)


def nearby_name_filter_clause(alias: str, raw_query: str, base_param: str = "q") -> tuple[str, dict[str, Any], bool]:
    """Build normalized, wildcard-safe indexed name predicates and trigram eligibility for nearby search."""

    validate_name_query_tokens(raw_query, "q")
    parsed = parse_provider_query(raw_query)
    predicate, parameter_map = parsed_query_filter_clause(alias, parsed, base_param=base_param)
    has_trigram = any(len(token) >= 3 for token in parsed.tokens)
    return f"\n            AND {predicate}", parameter_map, has_trigram


def _indexed_token_clause(
    token: str,
    param_like: str,
    indexed_like_expressions: tuple[str, ...],
    full_name_expr: str,
    parameter_map: dict[str, str],
    *,
    enable_trgm_fuzzy: bool,
) -> str:
    if len(token) == 1:
        parameter_map[param_like] = f"% {token}%"
        clauses = " OR ".join(f"(' ' || {expr} LIKE :{param_like})" for expr in indexed_like_expressions)
        return f"({clauses})"
    parameter_map[param_like] = f"%{token}%"
    clauses = " OR ".join(f"({expr} LIKE :{param_like})" for expr in indexed_like_expressions)
    if enable_trgm_fuzzy:
        param_fuzzy = f"{param_like}_fuzzy"
        parameter_map[param_fuzzy] = token
        return f"(({clauses}) OR ({full_name_expr} % :{param_fuzzy}))"
    return f"({clauses})"


def names_like_filter_clause(
    alias: str,
    names: Sequence[str],
    base_param: str = "name_like",
    *,
    enable_trgm_fuzzy: bool = False,
) -> tuple[str, dict[str, str]]:
    """Build tokenized, wildcard-safe indexed name LIKE predicates for legacy name_like queries."""

    if not names:
        return "", {}
    prefix = _alias_prefix(alias)
    full_name_expr = NAME_LIKE_TEMPLATE.format(alias=prefix)
    indexed_like_expressions = (
        f"LOWER(COALESCE({prefix}provider_first_name, ''))",
        f"LOWER(COALESCE({prefix}provider_last_name, ''))",
        ORGANIZATION_LIKE_TEMPLATE.format(alias=prefix),
    )
    clauses: list[str] = []
    parameter_map: dict[str, str] = {}
    for idx, name in enumerate(names):
        tokens = name_search_tokens(name)
        if not tokens:
            continue
        token_clauses = [
            _indexed_token_clause(
                token,
                f"{base_param}_{idx}" if len(tokens) == 1 else f"{base_param}_{idx}_{token_index}",
                indexed_like_expressions,
                full_name_expr,
                parameter_map,
                enable_trgm_fuzzy=enable_trgm_fuzzy,
            )
            for token_index, token in enumerate(tokens)
        ]
        clauses.append(f"({' AND '.join(token_clauses)})")
    if not clauses:
        return "FALSE", {}
    joined = " OR ".join(clauses)
    return f"({joined})", parameter_map
