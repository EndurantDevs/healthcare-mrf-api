# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compare clinician names against NPPES legal and alternate names within established location evidence."""

import re
import unicodedata
from collections.abc import Mapping
from functools import lru_cache, partial
from itertools import combinations
from typing import NamedTuple

_STRIP_TITLES = frozenset(
    {
        "DDS",
        "DMD",
        "MD",
        "DO",
        "MS",
        "MSD",
        "PHD",
        "PC",
        "PLLC",
        "INC",
        "LLC",
        "JR",
        "SR",
        "II",
        "III",
        "IV",
        "V",
    }
)
_STRIP_GIVEN_TITLES = _STRIP_TITLES - {"V"}
_STRIP_SURNAME_TITLES = _STRIP_TITLES - {"DO"}
_SURNAME_PARTICLES = frozenset({"AL", "DA", "DE", "DI", "DU", "EL", "LA", "LO", "MC", "SAN", "ST", "VAN", "VON"})
# Canonical irregular English given-name equivalents used only at an already-verified office.
_OFFICE_GIVEN_EQUIVALENT_GROUPS = (
    frozenset({"ANTHONY", "TONY"}),
    frozenset({"CHARLES", "CHARLIE", "CHUCK"}),
    frozenset({"CHRISTOPHER", "CHRIS"}),
    frozenset({"CYNTHIA", "CINDY"}),
    frozenset({"DANIEL", "DAN", "DANNY"}),
    frozenset({"DAVID", "DAVE"}),
    frozenset({"EDWARD", "ED", "NED", "TED"}),
    frozenset({"ELIZABETH", "BETH", "BETTY", "LIZ", "LIZZIE"}),
    frozenset({"JAMES", "JIM", "JIMMY"}),
    frozenset({"JENNIFER", "JEN", "JENNY"}),
    frozenset({"JOHN", "JACK"}),
    frozenset({"JOSEPH", "JOE", "JOEY"}),
    frozenset({"KATHERINE", "KATHRYN", "KATE", "KATIE", "KATHY"}),
    frozenset({"LOUIS", "LOUIE"}),
    frozenset({"MARGARET", "MAGGIE", "MEG", "PEGGY"}),
    frozenset({"MATTHEW", "MATT"}),
    frozenset({"MICHAEL", "MIKE"}),
    frozenset({"NICHOLAS", "NICK"}),
    frozenset({"REBECCA", "BECKY"}),
    frozenset({"RICHARD", "DICK", "RICK", "RICKY"}),
    frozenset({"ROBERT", "BOB", "BOBBY", "ROB", "ROBBIE"}),
    frozenset({"SARAH", "SALLY"}),
    frozenset({"STEPHEN", "STEVEN", "STEVE"}),
    frozenset({"SUSAN", "SUE"}),
    frozenset({"THEODORE", "TED"}),
    frozenset({"THOMAS", "TOM", "TOMMY"}),
    frozenset({"WILLIAM", "BILL", "BILLY", "WILL"}),
)
_OFFICE_GIVEN_EQUIVALENTS: dict[str, frozenset[str]] = {}
for _group in _OFFICE_GIVEN_EQUIVALENT_GROUPS:
    for _token in _group:
        _OFFICE_GIVEN_EQUIVALENTS[_token] = _OFFICE_GIVEN_EQUIVALENTS.get(_token, frozenset()) | _group


@lru_cache(maxsize=32768)
def _clean_tokens(text, excluded):
    if text.isascii():
        normalized = re.sub(r"[^A-Z0-9\s]", " ", text.upper())
    else:
        upper = unicodedata.normalize("NFC", text.upper())
        normalized = "".join(
            (char if char.isalnum() or unicodedata.category(char).startswith("M") else " ") for char in upper
        )
    return tuple(tok for tok in normalized.split() if tok not in excluded)


def clean_name_tokens(raw_text):
    """Normalize name tokens and strip professional credentials."""
    return list(_clean_tokens(str(raw_text or ""), _STRIP_GIVEN_TITLES))


def clean_surname_tokens(raw_text):
    """Keep Do when it occurs in the surname field."""
    return list(_clean_tokens(str(raw_text or ""), _STRIP_SURNAME_TITLES))


class ClinicianName(NamedTuple):
    """Normalized query name, reusable across candidate rows and office pools."""

    surname: str
    surname_tokens: list[str]
    given_tokens: list[str]


def prepare_clinician_name(last_name: str, first_name: str, middle_name: str | None = None) -> ClinicianName:
    """Prepare separate surname, given and optional middle name fields."""
    last_tokens = clean_surname_tokens(last_name)
    given_tokens = clean_name_tokens(first_name)
    if middle_name:
        given_tokens.extend(clean_name_tokens(middle_name))
    return ClinicianName("".join(last_tokens), last_tokens, given_tokens)


def _without_display_credentials(raw_name):
    tokens = raw_name.split()
    end = len(tokens)
    while end > 2:
        token = tokens[end - 1].strip(".,()")
        compact = token.replace(".", "")
        suffix = compact.upper()
        if suffix not in _STRIP_TITLES:
            break
        has_preceding_comma = tokens[end - 2].endswith(",")
        if suffix == "V" and not has_preceding_comma and any("," in field for field in tokens[: end - 1]):
            break
        if suffix == "DO" and not ("." in token or has_preceding_comma or (compact == "DO" and not raw_name.isupper())):
            break
        end -= 1
    return " ".join(tokens[:end]).rstrip(",") if end < len(tokens) else raw_name


def _parse_display_fields(raw_name):
    if "," in raw_name:
        last_part, given_part = raw_name.split(",", 1)
    else:
        tokens = raw_name.split()
        last_part, given_part = (tokens[-1], " ".join(tokens[:-1])) if len(tokens) > 1 else (raw_name, "")
    return prepare_clinician_name(last_part, given_part)


def parse_clinician_display_name(raw_name: str) -> ClinicianName:
    """Read both name orders, retaining incomplete and surname-first source fields."""
    if "," not in raw_name or raw_name.count(",") > 1:
        raw_name = _without_display_credentials(raw_name)
    return _parse_display_fields(raw_name)


def parse_clinician_search_name(raw_name: str) -> ClinicianName | None:
    """Read a display name only when both the surname and given name contain letters."""
    raw_name = _without_display_credentials(raw_name)
    if raw_name.count(",") > 1 or any(char.isdigit() for char in raw_name):
        return None
    name = _parse_display_fields(raw_name)
    if not name.surname or not name.given_tokens:
        return None
    if not all(any(char.isalpha() for char in token) for token in (*name.surname_tokens, *name.given_tokens)):
        return None
    return name


def is_edit_distance_le_one(left, right):
    """Return True when two >=4-char tokens differ by at most 1 edit or adjacent transposition."""
    if left == right:
        return True
    len_l, len_r = len(left), len(right)
    if min(len_l, len_r) < 4 or abs(len_l - len_r) > 1:
        return False
    if len_l == len_r:
        diff_indices = [idx for idx in range(len_l) if left[idx] != right[idx]]
        if len(diff_indices) == 1:
            return True
        return (
            len(diff_indices) == 2
            and diff_indices[1] == diff_indices[0] + 1
            and left[diff_indices[0]] == right[diff_indices[1]]
            and left[diff_indices[1]] == right[diff_indices[0]]
        )
    if len_l > len_r:
        left, right, len_l, len_r = right, left, len_r, len_l
    idx_l = idx_r = diffs = 0
    while idx_l < len_l and idx_r < len_r:
        if left[idx_l] == right[idx_r]:
            idx_l += 1
            idx_r += 1
        else:
            diffs += 1
            if diffs > 1:
                return False
            idx_r += 1
    return True


def is_given_sequence_compatible(query_given, npi_first_tokens, npi_mid_tokens, *, allow_initial_middle=False):
    """Require first token match (compound join or optional initial+middle) plus compatible middle initials."""
    if not query_given or not npi_first_tokens:
        return False
    npi_full = npi_first_tokens + npi_mid_tokens
    if query_given[0] == npi_full[0]:
        query_remaining, rem_npi = query_given[1:], npi_full[1:]
    elif "".join(query_given[:2]) == "".join(npi_first_tokens):
        query_remaining, rem_npi = query_given[2:], npi_mid_tokens
    elif (
        allow_initial_middle
        and len(query_given) >= 2
        and len(query_given[0]) == 1
        and len(query_given[1]) >= 3
        and npi_first_tokens[0].startswith(query_given[0])
        and npi_mid_tokens
        and npi_mid_tokens[0] == query_given[1]
    ):
        query_remaining, rem_npi = query_given[2:], npi_mid_tokens[1:]
    else:
        return False
    for query_token, npi_tok in zip(query_remaining, rem_npi, strict=False):
        if len(query_token) == 1 or len(npi_tok) == 1:
            if query_token[0] != npi_tok[0]:
                return False
        elif query_token != npi_tok:
            return False
    return True


def _is_first_token_exact(query_given, npi_first_tokens):
    if not query_given or not npi_first_tokens:
        return False
    if npi_first_tokens[0] == query_given[0]:
        return True
    return len(query_given) >= 2 and "".join(query_given[:2]) == "".join(npi_first_tokens)


def _candidate_names(candidate):
    last, first, middle = (
        candidate.get("provider_last_name"),
        candidate.get("provider_first_name"),
        candidate.get("provider_middle_name"),
    )
    yield last, first, middle
    other_last, other_first, other_middle = (
        candidate.get("provider_other_last_name"),
        candidate.get("provider_other_first_name"),
        candidate.get("provider_other_middle_name"),
    )
    if other_last or other_first or other_middle:
        yield other_last or last, other_first or first, other_middle or middle


def is_exact_name_match(name, candidate_by_field):
    """Exact surname + compatible first/middle tokens regardless of gender."""
    query_last, query_given = name.surname, name.given_tokens
    if not query_last:
        return False
    for last, first, middle in _candidate_names(candidate_by_field):
        if "".join(clean_surname_tokens(last)) != query_last:
            continue
        first_tokens = clean_name_tokens(first)
        mid_tokens = clean_name_tokens(middle)
        if is_given_sequence_compatible(query_given, first_tokens, mid_tokens, allow_initial_middle=True):
            return True
    return False


def is_first_name_match_ignore_middle(name, candidate_by_field):
    """Exact surname + exact first token ignoring middle-name typos/splits (office-only)."""
    query_last, query_given = name.surname, name.given_tokens
    if not query_last or not query_given:
        return False
    for last, first, _ in _candidate_names(candidate_by_field):
        if "".join(clean_surname_tokens(last)) == query_last and _is_first_token_exact(
            query_given, clean_name_tokens(first)
        ):
            return True
    return False


def meaningful_surname_tokens(tokens):
    """Return non-particle surname tokens (preserving 2-char surnames like Do/Yu/Vo)."""
    return {tok for tok in tokens if len(tok) >= 2 and tok not in _SURNAME_PARTICLES}


def compound_lookup_tokens(last_tokens, query_given):
    """Tokens used to index candidate clinicians for compound/split/maiden-in-middle matching."""
    token_set = meaningful_surname_tokens(last_tokens)
    if len(query_given) >= 2 and len(query_given[1]) >= 3 and query_given[1] not in _SURNAME_PARTICLES:
        token_set.add(query_given[1])
    return token_set


def is_compound_surname_match(name, candidate_by_field):
    """Match compound/hyphen/split surnames or maiden-in-middle tokens with compatible given names."""
    query_last_tokens, query_given = name.surname_tokens, name.given_tokens
    if not query_given:
        return False
    last_meaningful = meaningful_surname_tokens(query_last_tokens)
    long_tokens = {tok for tok in last_meaningful if len(tok) >= 3}
    query_middle = (
        {query_given[1]}
        if len(query_given) >= 2 and len(query_given[1]) >= 3 and query_given[1] not in _SURNAME_PARTICLES
        else set()
    )
    if not (last_meaningful or query_middle):
        return False
    for last, first, middle in _candidate_names(candidate_by_field):
        first_tokens = clean_name_tokens(first)
        mid_tokens = clean_name_tokens(middle)
        if not is_given_sequence_compatible(query_given, first_tokens, mid_tokens, allow_initial_middle=True):
            continue
        cand_last_toks = meaningful_surname_tokens(clean_surname_tokens(last))
        cand_mid_toks = {tok for tok in mid_tokens if len(tok) >= 3}
        if (last_meaningful & cand_last_toks) or (query_middle & cand_last_toks) or (long_tokens & cand_mid_toks):
            return True
    return False


def _is_office_given_token_compatible(query_first, candidate_token, *, allow_initial):
    """Compare one first-name token against an office candidate's given or middle token."""
    if not candidate_token:
        return False
    is_initial = allow_initial and min(len(query_first), len(candidate_token)) == 1
    if is_initial and query_first[0] == candidate_token[0]:
        return True
    if is_edit_distance_le_one(query_first, candidate_token):
        return True
    if min(len(query_first), len(candidate_token)) >= 4 and (
        candidate_token.startswith(query_first) or query_first.startswith(candidate_token)
    ):
        return True
    return candidate_token in _OFFICE_GIVEN_EQUIVALENTS.get(query_first, ())


def is_relaxed_first_match(name, candidate_by_field):
    """Exact surname + initial, typo, prefix, nickname, or preferred middle match (office-only)."""
    query_last, query_given = name.surname, name.given_tokens
    if not query_last or not query_given:
        return False
    query_first = query_given[0]
    for last, first, middle in _candidate_names(candidate_by_field):
        if "".join(clean_surname_tokens(last)) != query_last:
            continue
        first_tokens = clean_name_tokens(first)
        if first_tokens and _is_office_given_token_compatible(query_first, first_tokens[0], allow_initial=True):
            return True
        mid_tokens = clean_name_tokens(middle)
        if (
            len(query_first) >= 4
            and mid_tokens
            and _is_office_given_token_compatible(query_first, mid_tokens[0], allow_initial=False)
        ):
            return True
    return False


def is_surname_typo_match(name, candidate_by_field):
    """1-edit surname typo + exact first name match (office-only)."""
    query_last, query_given = name.surname, name.given_tokens
    if not query_last or not query_given:
        return False
    for last, first, _ in _candidate_names(candidate_by_field):
        cand_last = "".join(clean_surname_tokens(last))
        if (
            cand_last
            and is_edit_distance_le_one(cand_last, query_last)
            and _is_first_token_exact(query_given, clean_name_tokens(first))
        ):
            return True
    return False


def select_unique_with_sex_tiebreak(candidates, matcher, sex):
    """Return unique matching NPI, using sex only as a multi-candidate tie-breaker."""
    matched_cands = [cand for cand in candidates if matcher(cand)]
    unique_npi_set = {cand["npi"] for cand in matched_cands}
    if not unique_npi_set:
        return None, False
    if len(unique_npi_set) == 1:
        return next(iter(unique_npi_set)), False
    if sex in {"M", "F"}:
        narrowed_npis = {
            cand["npi"] for cand in matched_cands if (cand.get("provider_sex_code") or "").strip().upper() == sex
        }
        if len(narrowed_npis) == 1:
            return next(iter(narrowed_npis)), False
    return None, True


# Location evidence is established by the caller before a name rule is permitted.
_OFFICE_RULES = (
    ("exact", is_exact_name_match),
    ("mid_mismatch", is_first_name_match_ignore_middle),
    ("compound_last", is_compound_surname_match),
    ("relaxed_first", is_relaxed_first_match),
    ("surname_typo", is_surname_typo_match),
)
CLINICIAN_NAME_RULES = tuple(rule for rule, _ in _OFFICE_RULES)
_RULES_BY_CONTEXT = {
    "office": _OFFICE_RULES,
    "zip": (
        ("exact", is_exact_name_match),
        ("compound_last", is_compound_surname_match),
    ),
    "exact": (("exact", is_exact_name_match),),
}


def classify_clinician_name(name: ClinicianName, candidate: Mapping, *, context: str) -> str | None:
    """Return the strongest permitted name rule for one NPPES person row, or None.

    Supply 'office' for a verified common office, 'zip' for a verified shared ZIP,
    and 'exact' without either. A rule is name evidence, not proof of identity.
    Rows use provider_{last,first,middle}_name and optional provider_other_* fields.
    """
    try:
        permitted_rules = _RULES_BY_CONTEXT[context]
    except KeyError:
        raise ValueError(f"Unknown clinician name matching context: {context!r}") from None
    for rule, matches in permitted_rules:
        if matches(name, candidate):
            return rule
    return None


class OfficeSelection(NamedTuple):
    """The selected NPPES row, its rule, or whether the strongest tier was ambiguous."""

    candidate: Mapping | None
    rule: str | None
    ambiguous: bool


def select_office_clinician(name: ClinicianName, candidates, *, sex=None, exact_only=()) -> OfficeSelection:
    """Select a unique NPI at one verified office and stop at an ambiguous tier.

    All candidates supply npi and may supply provider_sex_code to break ties.
    Additional candidates in exact_only participate only in the exact-name tier.
    """
    primary_rows = tuple(candidates)
    candidates_by_npi = {row["npi"]: row for row in primary_rows}
    candidates_by_npi.update((row["npi"], row) for row in exact_only)
    if not candidates_by_npi:
        return OfficeSelection(None, None, False)
    for rule, matches in _OFFICE_RULES:
        pool = candidates_by_npi.values() if rule == "exact" else primary_rows
        npi, ambiguous = select_unique_with_sex_tiebreak(pool, partial(matches, name), sex)
        if ambiguous:
            return OfficeSelection(None, rule, True)
        if npi is not None:
            return OfficeSelection(candidates_by_npi[npi], rule, False)
    return OfficeSelection(None, None, False)


def is_sibling_middle_compatible(query_given, candidate_by_field):
    """Verify middle initial compatibility before propagating an NPI across state offices."""
    if len(query_given) < 2:
        return True
    initials = set()
    matching_first_initials = set()
    for _, first, middle in _candidate_names(candidate_by_field):
        first_tokens = clean_name_tokens(first)
        mid_tokens = clean_name_tokens(middle) or first_tokens[1:]
        if mid_tokens:
            initial = mid_tokens[0][0]
            initials.add(initial)
            if _is_first_token_exact(query_given, first_tokens):
                matching_first_initials.add(initial)
    known_initials = matching_first_initials or initials
    return not known_initials or query_given[1][0] in known_initials


def is_surname_group_compatible(surname_records):
    """Allow compound/maiden/1-edit surname variants on one NPI; block unrelated surnames."""
    if len({rec[0] for rec in surname_records if rec[0]}) <= 1:
        return True
    variants = {
        (
            surname,
            frozenset(meaningful_surname_tokens(tokens)),
            frozenset(tok for tok in given[1:] if len(tok) >= 3 and tok not in _SURNAME_PARTICLES),
        )
        for surname, tokens, given in surname_records
        if surname
    }
    for (left, left_tokens, left_middle), (
        right,
        right_tokens,
        right_middle,
    ) in combinations(variants, 2):
        if not (
            is_edit_distance_le_one(left, right)
            or left_tokens & right_tokens
            or left_tokens & right_middle
            or right_tokens & left_middle
        ):
            return False
    return True
