# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Cross-source canonicalizers for provider identity, contact telecoms, and licenses."""

from __future__ import annotations

import copy
import re
from collections.abc import Iterable, Mapping, MutableMapping
from typing import Any

from api.provider_profile_canonical_core import (
    CanonicalPolicy,
    canonicalize_semantic_category,
    clean_entity_display_case,
    compact_text,
    default_preference_key,
    folded_alnum_text,
    is_placeholder_text,
    normalize_state_code,
    visibility_key,
)
from api.provider_profile_display import license_number

_NAME_PREFIXES = frozenset({"dr", "doctor", "prof", "professor", "mr", "mrs", "ms", "miss"})
_SURNAME_COLLIDING_CREDENTIALS = frozenset({"do", "pa", "ms", "od", "dc", "rn"})
_CREDENTIAL_TOKENS = frozenset(
    {
        "md",
        "do",
        "dpm",
        "dds",
        "dmd",
        "dc",
        "od",
        "np",
        "pa",
        "pac",
        "aprn",
        "dnp",
        "rn",
        "phd",
        "psyd",
        "pharmd",
        "dpt",
        "crna",
        "cnm",
        "lcsw",
        "lmft",
        "lpc",
        "mph",
        "mba",
        "mhs",
        "ms",
        "msn",
        "mbbs",
        "mbchb",
        "facs",
        "facp",
        "faap",
        "facc",
        "facog",
        "faan",
        "fccp",
        "faha",
        "fapa",
        "fasm",
        "fscai",
    }
)
_CREDENTIAL_DISPLAY_BY_KEY: dict[str, str] = {
    "md": "MD",
    "do": "DO",
    "dpm": "DPM",
    "dds": "DDS",
    "dmd": "DMD",
    "dc": "DC",
    "od": "OD",
    "np": "NP",
    "pa": "PA",
    "pac": "PA-C",
    "aprn": "APRN",
    "dnp": "DNP",
    "rn": "RN",
    "phd": "PhD",
    "psyd": "PsyD",
    "pharmd": "PharmD",
    "dpt": "DPT",
    "crna": "CRNA",
    "cnm": "CNM",
    "lcsw": "LCSW",
    "lmft": "LMFT",
    "lpc": "LPC",
    "mph": "MPH",
    "mba": "MBA",
    "mbbs": "MBBS",
    "facs": "FACS",
    "facp": "FACP",
    "faap": "FAAP",
    "facc": "FACC",
    "facog": "FACOG",
}
_GENERATION_SUFFIXES = frozenset({"jr", "sr", "ii", "iii", "iv", "v"})
_GENERATION_DISPLAY_BY_KEY: dict[str, str] = {
    "jr": "Jr.",
    "sr": "Sr.",
    "ii": "II",
    "iii": "III",
    "iv": "IV",
    "v": "V",
}
_NAME_LABEL_PREFIX_RE = re.compile(r"^(?:practitioner|provider)?\s*name\s*:\s*", re.IGNORECASE)
_PHONE_EXT_RE = re.compile(r"(?:\s*(?:ext\.?|extension|x)\s*([0-9]{1,6}))\s*$", re.IGNORECASE)
_TELECOM_NUMBER_SYSTEMS = frozenset({"phone", "fax", "sms", "pager"})
_SYSTEM_LABEL_BY_KEY: dict[str, str] = {
    "phone": "Phone",
    "fax": "Fax",
    "email": "Email",
    "url": "URL",
    "sms": "SMS",
    "pager": "Pager",
}
_LICENSE_DISPLAY_STATE_RE = re.compile(
    r"^(?:license\s+number:\s*)?(?P<state>[A-Z]{2})\s*(?:[-—–:]|\s+license:)\s*(?P<num>[A-Za-z0-9._/-]+)",
    re.IGNORECASE,
)
_CT_PREFIX_RE = re.compile(r"^(?:0*[0-9]+\.)?0*([1-9][0-9]*)(?:\.[A-Z]{2,4})?$", re.IGNORECASE)
_IL_LICENSE_RE = re.compile(r"^0?36[-.\s]?([0-9]{6})$")
_NJ_FULL_LICENSE_RE = re.compile(r"^25(M[AB])[-.\s]?([0-9]{6})00$", re.IGNORECASE)
_NJ_SHORT_LICENSE_RE = re.compile(r"^(?:25)?(M[AB])[-.\s]?0*([0-9]{4,6})$", re.IGNORECASE)
_WA_TYPED_RE = re.compile(r"^(?:MD\.MD|DO\.OP|MD|OP)\.?0*([1-9][0-9]*)$", re.IGNORECASE)
_CO_TYPED_RE = re.compile(r"^(CDR|DRP|DR|TL)\.?0*([1-9][0-9]*)$", re.IGNORECASE)
_AL_TYPED_RE = re.compile(r"^(MD|DO|L)\.?0*([1-9][0-9]*)([A-Z]{0,2})$", re.IGNORECASE)
_DE_TYPED_RE = re.compile(r"^(C12|C[127NVLT])-?([0-9A-Z]{5,9})$", re.IGNORECASE)
_KS_TYPED_RE = re.compile(r"^0?([45])[-.\s]?0*([1-9][0-9]*)$")
_MD_TYPED_RE = re.compile(r"^([DHXT])[-.\s]?0*([1-9][0-9]*)$", re.IGNORECASE)
_OR_TYPED_RE = re.compile(r"^(MD|DO)[-.\s]?0*([1-9][0-9]*)$", re.IGNORECASE)
_VA_LICENSE_RE = re.compile(r"^0?(10[12])[-.\s]?([0-9]{6})$")
_ALPHA_ZERO_STRIP_RE = re.compile(r"^([A-Z]+)0+([1-9][0-9]*)$")
_QUAL_LICENSE_TEXT_RE = re.compile(
    r"^(?:(?P<st>[A-Z]{2})\s+)?(?:state\s+)?(?:medical\s+|physician\s+|professional\s+)?licen[cs]e(?:\s+(?:number|num|no\.?|#))?$",
    re.IGNORECASE,
)


def _is_credential_token_for_position(
    raw_token: str,
    folded_token: str,
    *,
    allow_ambiguous_case: bool,
) -> bool:
    if folded_token not in _CREDENTIAL_TOKENS:
        return False
    if allow_ambiguous_case or folded_token not in _SURNAME_COLLIDING_CREDENTIALS:
        return True
    cleaned = raw_token.strip("., ")
    return cleaned.isupper() or "." in raw_token


def _pop_trailing_name_noise(
    non_empty_tokens: list[str],
    *,
    min_remaining: int,
    allow_ambiguous_case: bool,
) -> tuple[list[str], list[str], str | None]:
    folded_tokens = [folded_alnum_text(tok).replace(" ", "") for tok in non_empty_tokens]
    if all(folded in _CREDENTIAL_TOKENS or folded in _GENERATION_SUFFIXES for folded in folded_tokens):
        all_creds = [
            _CREDENTIAL_DISPLAY_BY_KEY.get(folded, folded.upper())
            for folded in folded_tokens
            if folded in _CREDENTIAL_TOKENS
        ]
        all_gen = next(
            (
                _GENERATION_DISPLAY_BY_KEY[folded_tok]
                for folded_tok in reversed(folded_tokens)
                if folded_tok in _GENERATION_SUFFIXES
            ),
            None,
        )
        return [], list(dict.fromkeys(all_creds)), all_gen
    remaining_tokens = list(non_empty_tokens)
    found_creds: list[str] = []
    generation: str | None = None
    while len(remaining_tokens) > min_remaining:
        tail_raw = remaining_tokens[-1]
        tail_folded = folded_alnum_text(tail_raw).replace(" ", "")
        if _is_credential_token_for_position(tail_raw, tail_folded, allow_ambiguous_case=allow_ambiguous_case):
            found_creds.insert(0, _CREDENTIAL_DISPLAY_BY_KEY.get(tail_folded, tail_folded.upper()))
            remaining_tokens.pop()
        elif tail_folded in _GENERATION_SUFFIXES:
            generation = generation or _GENERATION_DISPLAY_BY_KEY[tail_folded]
            remaining_tokens.pop()
        else:
            break
    return [tok.strip("., ") for tok in remaining_tokens], list(dict.fromkeys(found_creds)), generation


def _strip_name_noise(
    raw_tokens: list[str],
    *,
    strip_credentials: bool = True,
    trailing_only_min_remaining: int = 0,
    allow_ambiguous_case: bool = True,
) -> tuple[list[str], list[str], str | None]:
    """Strip name prefixes, credentials, and generation suffixes while preserving surname tokens."""
    non_empty_tokens = [tok for tok in raw_tokens if folded_alnum_text(tok).replace(" ", "")]
    if not non_empty_tokens:
        return [], [], None
    if len(non_empty_tokens) > 1 and folded_alnum_text(non_empty_tokens[0]).replace(" ", "") in _NAME_PREFIXES:
        non_empty_tokens = non_empty_tokens[1:]
    if not strip_credentials:
        generation: str | None = None
        if (
            len(non_empty_tokens) >= 2
            and folded_alnum_text(non_empty_tokens[-1]).replace(" ", "") in _GENERATION_SUFFIXES
        ):
            generation = _GENERATION_DISPLAY_BY_KEY[folded_alnum_text(non_empty_tokens.pop()).replace(" ", "")]
        return [tok.strip("., ") for tok in non_empty_tokens], [], generation
    if trailing_only_min_remaining > 0:
        return _pop_trailing_name_noise(
            non_empty_tokens,
            min_remaining=trailing_only_min_remaining,
            allow_ambiguous_case=allow_ambiguous_case,
        )
    core_tokens: list[str] = []
    credentials: list[str] = []
    generation = None
    for raw_token in non_empty_tokens:
        folded = folded_alnum_text(raw_token).replace(" ", "")
        if _is_credential_token_for_position(raw_token, folded, allow_ambiguous_case=allow_ambiguous_case):
            credentials.append(_CREDENTIAL_DISPLAY_BY_KEY.get(folded, folded.upper()))
            continue
        if folded in _GENERATION_SUFFIXES and core_tokens:
            generation = _GENERATION_DISPLAY_BY_KEY[folded]
            continue
        core_tokens.append(raw_token.strip("., "))
    return core_tokens, list(dict.fromkeys(credentials)), generation


def _parse_person_name_text(raw_text: str) -> tuple[list[str], str | None, list[str], str | None]:
    cleaned = _NAME_LABEL_PREFIX_RE.sub("", compact_text(raw_text)).strip()
    if not cleaned or is_placeholder_text(cleaned):
        return [], None, [], None
    comma_parts = [part.strip() for part in cleaned.split(",") if part.strip()]
    trailing_creds: list[str] = []
    trailing_gen: str | None = None
    while len(comma_parts) > 1:
        tail_tokens = comma_parts[-1].split()
        tail_core, found_creds, found_gen = _strip_name_noise(tail_tokens)
        if not tail_core and (found_creds or found_gen):
            trailing_creds = [*found_creds, *trailing_creds]
            trailing_gen = trailing_gen or found_gen
            comma_parts.pop()
        else:
            break
    if len(comma_parts) >= 2:
        raw_family_tokens = comma_parts[0].split()
        family_tokens, fam_creds, fam_gen = _strip_name_noise(
            raw_family_tokens,
            strip_credentials=len(raw_family_tokens) > 1,
            trailing_only_min_remaining=1,
            allow_ambiguous_case=False,
        )
        given_tokens, giv_creds, giv_gen = _strip_name_noise(
            " ".join(comma_parts[1:]).split(),
            trailing_only_min_remaining=1,
            allow_ambiguous_case=False,
        )
        creds = list(dict.fromkeys([*fam_creds, *giv_creds, *trailing_creds]))
        gen = trailing_gen or giv_gen or fam_gen
        family = " ".join(family_tokens) if family_tokens else None
        return given_tokens, family, creds, gen
    all_tokens, creds, gen = _strip_name_noise(
        comma_parts[0].split(),
        trailing_only_min_remaining=2,
        allow_ambiguous_case=False,
    )
    creds = list(dict.fromkeys([*creds, *trailing_creds]))
    gen = trailing_gen or gen
    if len(all_tokens) == 1:
        return [], all_tokens[0], creds, gen
    if len(all_tokens) >= 2:
        return all_tokens[:-1], all_tokens[-1], creds, gen
    return [], None, creds, gen


def _extract_structured_name_parts(
    fact_value: Any,
) -> tuple[str, list[str], str | None, list[str], str | None]:
    if isinstance(fact_value, str):
        return compact_text(fact_value), [], None, [], None
    if not isinstance(fact_value, Mapping):
        return "", [], None, [], None
    raw_text = compact_text(fact_value.get("text"))
    struct_given_tokens: list[str] = []
    struct_family: str | None = None
    struct_creds: list[str] = []
    struct_gen: str | None = None
    raw_family = compact_text(fact_value.get("family"))
    if raw_family:
        fam_core, fam_creds, fam_gen = _strip_name_noise(raw_family.split(), strip_credentials=False)
        struct_family = " ".join(fam_core) or None
        struct_creds.extend(fam_creds)
        struct_gen = struct_gen or fam_gen
    raw_given = fact_value.get("given")
    if isinstance(raw_given, list):
        flat_given_tokens = [
            tok for entry in raw_given if isinstance(entry, str) for tok in compact_text(entry).split()
        ]
        giv_core, giv_creds, giv_gen = _strip_name_noise(
            flat_given_tokens,
            trailing_only_min_remaining=1,
            allow_ambiguous_case=False,
        )
        struct_given_tokens = giv_core
        struct_creds.extend(giv_creds)
        struct_gen = struct_gen or giv_gen
    for suffix_entry in fact_value.get("suffix") or []:
        if isinstance(suffix_entry, str):
            _, s_creds, s_gen = _strip_name_noise(compact_text(suffix_entry).split())
            struct_creds.extend(s_creds)
            struct_gen = struct_gen or s_gen
    return raw_text, struct_given_tokens, struct_family, struct_creds, struct_gen


def _person_name_profile(fact: Mapping[str, Any]) -> dict[str, Any] | None:
    """Extract normalized person name tokens, credentials, and generation suffix from a name fact."""
    raw_text, struct_given_tokens, struct_family, struct_creds, struct_gen = _extract_structured_name_parts(
        fact.get("value")
    )
    text_source = raw_text or compact_text(fact.get("display"))
    parsed_given, parsed_family, parsed_creds, parsed_gen = _parse_person_name_text(text_source)

    # Guard against broken FHIR given arrays that duplicate the surname (e.g. given=["Jordan", "Example"])
    if (
        struct_family
        and len(struct_given_tokens) >= 2
        and folded_alnum_text(struct_given_tokens[-1]) == folded_alnum_text(struct_family)
    ):
        struct_given_tokens = struct_given_tokens[:-1]

    family = struct_family or parsed_family
    given_tokens = (
        parsed_given if len(parsed_given) > len(struct_given_tokens) else (struct_given_tokens or parsed_given)
    )
    if not family or not given_tokens:
        return None
    family_key = folded_alnum_text(family)
    first_key = folded_alnum_text(given_tokens[0])
    middle_tokens = given_tokens[1:]
    middle_keys = [folded_alnum_text(tok) for tok in middle_tokens if folded_alnum_text(tok)]
    if not family_key or not first_key:
        return None
    return {
        "family": family,
        "family_key": family_key,
        "given_tokens": given_tokens,
        "first_key": first_key,
        "middle_tokens": middle_tokens,
        "middle_keys": middle_keys,
        "credentials": list(dict.fromkeys([*struct_creds, *parsed_creds])),
        "generation": struct_gen or parsed_gen,
    }


def _is_middle_name_typo(left_mid: str, right_mid: str) -> bool:
    if len(left_mid) < 5 or len(left_mid) != len(right_mid):
        return False
    if left_mid[:4] != right_mid[:4]:
        return False
    return sum(1 for a, b in zip(left_mid, right_mid, strict=True) if a != b) == 1


def _is_compatible_name_pair(left: Mapping[str, Any], right: Mapping[str, Any]) -> bool:
    if left["family_key"] != right["family_key"]:
        return False
    lf, rf = left["first_key"], right["first_key"]
    if lf != rf and not ((len(lf) == 1 and rf.startswith(lf)) or (len(rf) == 1 and lf.startswith(rf))):
        return False
    if left["generation"] and right["generation"] and left["generation"] != right["generation"]:
        return False
    lm = left["middle_keys"][0] if left["middle_keys"] else None
    rm = right["middle_keys"][0] if right["middle_keys"] else None
    if (
        lm
        and rm
        and lm != rm
        and not ((len(lm) == 1 and rm.startswith(lm)) or (len(rm) == 1 and lm.startswith(rm)))
        and not _is_middle_name_typo(lm, rm)
    ):
        return False
    return True


def _is_identity_compatible(left_fact: Mapping[str, Any], right_fact: Mapping[str, Any]) -> bool:
    if visibility_key(left_fact) != visibility_key(right_fact):
        return False
    left_profile = _person_name_profile(left_fact)
    right_profile = _person_name_profile(right_fact)
    if left_profile is None or right_profile is None:
        return False
    return _is_compatible_name_pair(left_profile, right_profile)


def _identity_core(fact: Mapping[str, Any]) -> tuple[str, str] | None:
    profile = _person_name_profile(fact)
    if profile is None:
        return None
    return profile["family_key"], profile["first_key"][:1]


def _identity_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    profiles = [_person_name_profile(fact) for fact in facts]
    if any(profile is None for profile in profiles):
        return []
    return ["name"]


def _clean_person_token_case(token: str) -> str:
    if "-" in token:
        return "-".join(_clean_person_token_case(part) for part in token.split("-"))
    if "'" in token:
        parts = token.split("'")
        if len(parts) == 2 and parts[0].upper() in {"O", "D"} and parts[1]:
            return f"{parts[0].upper()}'{parts[1].capitalize()}"
    lowered = token.lower()
    if lowered.startswith("mc") and len(lowered) >= 4:
        return "Mc" + lowered[2:].capitalize()
    return lowered.capitalize()


def _best_cased_token(candidates: list[str]) -> str:
    cleaned_tokens = [compact_text(tok).strip("., ") for tok in candidates if compact_text(tok).strip("., ")]
    if not cleaned_tokens:
        return ""
    mixed_case_tokens = [tok for tok in cleaned_tokens if not tok.isupper() and not tok.islower()]
    pool = mixed_case_tokens or cleaned_tokens
    longest = max(pool, key=lambda tok: (len(tok), not tok.isupper(), tok))
    return _clean_person_token_case(longest) if longest.isupper() or longest.islower() else longest


def _best_middle_tokens(profiles: list[dict[str, Any]]) -> list[str]:
    middle_lists = [profile["middle_tokens"] for profile in profiles if profile["middle_tokens"]]
    if not middle_lists:
        return []
    max_len = max(len(tokens) for tokens in middle_lists)
    if max_len == 1:
        best_single = _best_cased_token([tokens[0] for tokens in middle_lists])
        if len(best_single) == 1:
            return [f"{best_single.upper()}."]
        return [best_single] if best_single else []
    longest_lists = [tokens for tokens in middle_lists if len(tokens) == max_len]
    resolved_tokens: list[str] = []
    for idx in range(max_len):
        token = _best_cased_token([tokens[idx] for tokens in longest_lists])
        if token:
            resolved_tokens.append(token)
    return resolved_tokens


def _finalize_merged_identity(merged_fact: dict[str, Any], facts: list[dict[str, Any]]) -> None:
    profiles = [profile for fact in facts if (profile := _person_name_profile(fact)) is not None]
    if not profiles:
        return
    first_name = _best_cased_token([profile["given_tokens"][0] for profile in profiles if profile["given_tokens"]])
    middle_tokens = _best_middle_tokens(profiles)
    family_name = _best_cased_token([profile["family"] for profile in profiles if profile["family"]])
    generation = next((profile["generation"] for profile in profiles if profile["generation"]), None)
    all_credentials = list(dict.fromkeys(cred for profile in profiles for cred in profile["credentials"]))

    base_parts = [part for part in (first_name, *middle_tokens, family_name) if part]
    full_name = " ".join(base_parts)
    if generation:
        full_name = f"{full_name} {generation}"
    display_name = f"{full_name}, {', '.join(all_credentials)}" if all_credentials else full_name
    merged_fact["display"] = display_name

    existing_value = merged_fact.get("value")
    is_single_text_only = (
        len(facts) == 1
        and isinstance(existing_value, Mapping)
        and "given" not in existing_value
        and "family" not in existing_value
        and not all_credentials
    )
    if is_single_text_only:
        return

    given_list = [part for part in (first_name, *(tok.rstrip(".") for tok in middle_tokens)) if part]
    existing_use = (
        existing_value.get("use") if isinstance(existing_value, Mapping) and existing_value.get("use") else None
    )
    new_value_by_field: dict[str, Any] = {"text": display_name, "given": given_list, "family": family_name}
    if existing_use:
        new_value_by_field["use"] = existing_use
    if all_credentials:
        new_value_by_field["suffix"] = all_credentials
    merged_fact["value"] = new_value_by_field


_IDENTITY_POLICY = CanonicalPolicy(
    domain_tag="identity/v1",
    eligible_types=frozenset({"name"}),
    is_compatible=_is_identity_compatible,
    core_identity=_identity_core,
    corroborated_fields=_identity_corroborated_fields,
    post_merge=_finalize_merged_identity,
    allow_same_source_merge=True,
    allow_scalar_values=True,
)


def canonicalize_identity_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Drop non-name degree noise, unify name formatting variants, and format clean display."""
    raw_items = list(category_group.get("items", []))
    filtered_items = [
        item
        for item in raw_items
        if not isinstance(item, Mapping) or item.get("type") != "name" or _person_name_profile(item) is not None
    ]
    category_group["items"] = filtered_items
    if raw_items and not filtered_items and category_group.get("availability") == "available":
        category_group["availability"] = "unavailable"
    canonicalize_semantic_category(category_group, _IDENTITY_POLICY, fhir_source_rows=fhir_source_rows)
    for item in category_group.get("items", []):
        if isinstance(item, dict) and item.get("type") == "name":
            _finalize_merged_identity(item, [item])


def _normalize_phone_target(raw_value: str) -> tuple[str | None, str | None, str | None]:
    """Return (canonical_key, formatted_display, extension)."""
    ext_match = _PHONE_EXT_RE.search(raw_value)
    ext = ext_match.group(1) if ext_match else None
    body = raw_value[: ext_match.start()] if ext_match else raw_value
    digits = "".join(ch for ch in body if ch.isascii() and ch.isdigit())
    if len(digits) < 7 or set(digits) == {"0"}:
        return None, None, None
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) == 10:
        formatted = f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"
    elif len(digits) == 7:
        formatted = f"{digits[:3]}-{digits[3:]}"
    else:
        formatted = compact_text(body)
    if ext:
        formatted = f"{formatted} ext. {ext}"
    key = f"{digits}x{ext}" if ext else digits
    return key, formatted, ext


def _contact_profile(fact: Mapping[str, Any]) -> dict[str, Any] | None:
    fact_type = str(fact.get("type") or "")
    fact_value = fact.get("value")
    if fact_type == "endpoint" and isinstance(fact_value, Mapping):
        address = compact_text(fact_value.get("address"))
        if not address:
            return None
        conn_type = folded_alnum_text(fact_value.get("connection_type") or fact_value.get("connection_type_display"))
        return {"kind": "endpoint", "system": conn_type or "endpoint", "target": address.casefold(), "use": None}
    if fact_type != "contact":
        return None
    if isinstance(fact_value, str):
        cleaned = compact_text(fact_value)
        if not cleaned or is_placeholder_text(cleaned):
            return None
        if "@" in cleaned:
            return {
                "kind": "contact",
                "system": "email",
                "target": cleaned.casefold(),
                "formatted": cleaned.lower(),
                "use": None,
            }
        return {"kind": "contact", "system": "contact", "target": cleaned.casefold(), "formatted": cleaned, "use": None}
    if not isinstance(fact_value, Mapping):
        return None
    if "system" not in fact_value and "value" not in fact_value:
        return None
    system = compact_text(fact_value.get("system")).casefold() or "contact"
    raw_val = compact_text(str(fact_value.get("value") or ""))
    if not raw_val or is_placeholder_text(raw_val):
        return None
    use_norm = compact_text(fact_value.get("use")).casefold() or None
    if system in _TELECOM_NUMBER_SYSTEMS:
        key, formatted, _ext = _normalize_phone_target(raw_val)
        if key is None:
            return None
        return {"kind": "contact", "system": system, "target": key, "formatted": formatted, "use": use_norm}
    if system == "email":
        return {
            "kind": "contact",
            "system": "email",
            "target": raw_val.casefold(),
            "formatted": raw_val.lower(),
            "use": use_norm,
        }
    return {"kind": "contact", "system": system, "target": raw_val.casefold(), "formatted": raw_val, "use": use_norm}


def _contact_partition_key(fact: Mapping[str, Any]) -> tuple[Any, ...] | None:
    profile = _contact_profile(fact)
    if profile is None:
        return None
    use_bucket = None if profile["use"] in {None, "work", "office", "primary"} else profile["use"]
    return profile["kind"], profile["system"], profile["target"], use_bucket


def _contact_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    profiles = [_contact_profile(fact) for fact in facts]
    if any(profile is None for profile in profiles):
        return []
    return ["contact"]


def _format_contact_item(merged_fact: dict[str, Any], facts: list[dict[str, Any]]) -> None:
    profile = _contact_profile(merged_fact)
    if profile is None or profile["kind"] != "contact":
        return
    system_label = _SYSTEM_LABEL_BY_KEY.get(profile["system"], profile["system"].capitalize())
    use_suffix = ""
    if profile["use"] and profile["use"] not in {"work", "office", "primary"}:
        use_suffix = f" ({profile['use']})"
    merged_fact["display"] = f"{system_label}: {profile['formatted']}{use_suffix}"
    if isinstance(merged_fact.get("value"), dict):
        distinct_addresses = {
            compact_text(
                f"{addr.get('line1', '')}|{addr.get('line2', '')}|{addr.get('city', '')}|{addr.get('state', '')}"
            ).casefold()
            for fact in facts
            if isinstance(fact.get("value"), Mapping) and isinstance((addr := fact["value"].get("address")), Mapping)
        }
        if len(distinct_addresses) > 1:
            merged_fact["value"].pop("address", None)
            merged_fact["value"].pop("name", None)
        merged_fact["value"].pop("rank", None)
        if (
            profile["system"] in _TELECOM_NUMBER_SYSTEMS
            and len(profile["target"]) == 10
            and profile["target"].isdigit()
        ):
            merged_fact["value"]["e164"] = f"+1{profile['target']}"


def _contact_preference_key(fact: Mapping[str, Any]) -> tuple[Any, ...]:
    val = fact.get("value")
    has_address = isinstance(val, Mapping) and isinstance(val.get("address"), Mapping) and bool(val["address"])
    has_use_work = isinstance(val, Mapping) and compact_text(val.get("use")).casefold() == "work"
    return (not has_address, not has_use_work, *default_preference_key(fact))


_CONTACT_POLICY = CanonicalPolicy(
    domain_tag="contact/v1",
    eligible_types=frozenset({"contact", "endpoint"}),
    is_compatible=lambda left_fact, right_fact: (
        _contact_partition_key(left_fact) is not None
        and _contact_partition_key(left_fact) == _contact_partition_key(right_fact)
    ),
    core_identity=_contact_partition_key,
    corroborated_fields=_contact_corroborated_fields,
    prefer_key=_contact_preference_key,
    post_merge=_format_contact_item,
    partition_key=_contact_partition_key,
    allow_scalar_values=True,
)


def canonicalize_contact_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Drop non-telecom street/metro contact noise, deduplicate phones/faxes/emails, and format display."""
    raw_items = list(category_group.get("items", []))
    filtered_items = [item for item in raw_items if not isinstance(item, Mapping) or _contact_profile(item) is not None]
    category_group["items"] = filtered_items
    if raw_items and not filtered_items and category_group.get("availability") == "available":
        category_group["availability"] = "unavailable"
    canonicalize_semantic_category(category_group, _CONTACT_POLICY, fhir_source_rows=fhir_source_rows)
    for item in category_group.get("items", []):
        if isinstance(item, dict):
            _format_contact_item(item, [item])


def extract_qualification_license(fact_value: Any) -> tuple[str, str | None] | None:
    """Extract (license_number, optional_state) from HL7 LN/SL or 'State Medical License Number' codings."""
    if not isinstance(fact_value, Mapping):
        return None
    direct_ln = license_number(fact_value)
    if direct_ln:
        return direct_ln, normalize_state_code(fact_value.get("state") or fact_value.get("jurisdiction"))
    raw_entries: list[Mapping[str, Any]] = []
    coding = fact_value.get("coding")
    if isinstance(coding, Mapping):
        raw_entries.append(coding)
    code_codes = fact_value.get("code_codes")
    if isinstance(code_codes, list):
        raw_entries.extend(entry for entry in code_codes if isinstance(entry, Mapping))
    for entry in raw_entries:
        label = compact_text(entry.get("display") or entry.get("text"))
        code = compact_text(entry.get("code"))
        matched = _QUAL_LICENSE_TEXT_RE.fullmatch(label) if label else None
        if matched is None or not code:
            continue
        upper_code = code.upper()
        digit_count = sum(1 for ch in upper_code if ch.isascii() and ch.isdigit())
        if digit_count < 3 or not (4 <= len(upper_code) <= 20):
            continue
        if len(upper_code) == 10 and upper_code.endswith("X") and upper_code[:3].isdigit():
            continue
        if upper_code in {"LIC", "LN", "SL", "REG", "CERT"}:
            continue
        return code, normalize_state_code(matched.group("st"))
    return None


def _normalize_typed_prefix_license(state: str, compact: str) -> tuple[str, str] | None:
    if state == "WA":
        matched = _WA_TYPED_RE.fullmatch(compact)
        if matched:
            prefix = "OP" if "OP" in compact[:6] else "MD"
            return f"{prefix}{matched.group(1)}", compact
    if state == "CO":
        matched = _CO_TYPED_RE.fullmatch(compact)
        if matched:
            return f"{matched.group(1).upper()}{matched.group(2)}", compact
    if state == "AL":
        matched = _AL_TYPED_RE.fullmatch(compact)
        if matched:
            return f"{matched.group(1).upper()}{matched.group(2)}{matched.group(3).upper()}", compact
    if state == "DE":
        matched = _DE_TYPED_RE.fullmatch(compact)
        if matched:
            return f"{matched.group(1).upper()}{matched.group(2).upper().lstrip('0')}", compact
    if state == "KS":
        matched = _KS_TYPED_RE.fullmatch(compact)
        if matched:
            formatted = f"0{matched.group(1)}-{matched.group(2)}"
            return formatted, formatted
    if state == "MD":
        matched = _MD_TYPED_RE.fullmatch(compact)
        if matched:
            return f"{matched.group(1).upper()}{matched.group(2)}", compact
    if state == "OR":
        matched = _OR_TYPED_RE.fullmatch(compact)
        if matched:
            return f"{matched.group(1).upper()}{matched.group(2)}", compact
    if state == "VA":
        matched = _VA_LICENSE_RE.fullmatch(compact)
        if matched:
            full = f"0{matched.group(1)}{matched.group(2)}"
            return full, full
    return None


def _normalize_state_license_number(state: str | None, raw_num: str) -> tuple[str | None, str | None]:
    """Return (canonical_key, display_number) for one state license."""
    cleaned = compact_text(raw_num).upper()
    if not cleaned:
        return None, None
    if state and cleaned.startswith(f"{state} ") and len(cleaned) >= 6:
        cleaned = cleaned[len(state) :].strip(" -:")
    elif state and cleaned.startswith(f"{state}-") and len(cleaned) >= 6:
        cleaned = cleaned[len(state) + 1 :].strip()
    compact = re.sub(r"[\s]+", "", cleaned)
    alnum = re.sub(r"[^A-Z0-9]", "", compact)
    if not alnum:
        return None, None
    if state == "CT":
        matched = _CT_PREFIX_RE.fullmatch(compact)
        if matched:
            body = matched.group(1)
            return body, body
    if state == "IL":
        matched = _IL_LICENSE_RE.fullmatch(compact)
        if matched:
            return f"036{matched.group(1)}", f"036-{matched.group(1)}"
    if state == "NJ" or _NJ_FULL_LICENSE_RE.fullmatch(compact):
        matched_full = _NJ_FULL_LICENSE_RE.fullmatch(compact)
        if matched_full:
            key = f"25{matched_full.group(1).upper()}{matched_full.group(2)}00"
            return key, key
        matched_short = _NJ_SHORT_LICENSE_RE.fullmatch(compact)
        if matched_short:
            key = f"25{matched_short.group(1).upper()}{int(matched_short.group(2)):06d}00"
            return key, key
    if state is not None:
        typed_result = _normalize_typed_prefix_license(state, compact)
        if typed_result is not None:
            return typed_result
    if state == "FL":
        return _ALPHA_ZERO_STRIP_RE.sub(r"\1\2", alnum), compact
    if alnum.isdigit():
        body = alnum.lstrip("0") or "0"
        return body, body
    return _ALPHA_ZERO_STRIP_RE.sub(r"\1\2", alnum), compact


def _license_profile(fact: Mapping[str, Any]) -> dict[str, Any] | None:
    fact_value = fact.get("value")
    state: str | None = None
    raw_num: str | None = None
    if isinstance(fact_value, Mapping):
        state = normalize_state_code(fact_value.get("jurisdiction") or fact_value.get("state"))
        raw_num = compact_text(str(fact_value.get("license_number") or "")) or None
        if raw_num is None:
            extracted = extract_qualification_license(fact_value)
            if extracted is not None:
                raw_num, extracted_state = extracted
                state = state or extracted_state
    display_text = compact_text(fact.get("display"))
    if raw_num is None or state is None:
        matched = _LICENSE_DISPLAY_STATE_RE.match(display_text)
        if matched:
            state = state or normalize_state_code(matched.group("state"))
            raw_num = raw_num or matched.group("num")
    if raw_num is not None and state is None:
        inner_match = _LICENSE_DISPLAY_STATE_RE.match(raw_num)
        if inner_match:
            state = normalize_state_code(inner_match.group("state"))
            raw_num = inner_match.group("num")
    if not raw_num:
        return None
    if state is None and _NJ_FULL_LICENSE_RE.fullmatch(re.sub(r"\s+", "", raw_num)):
        state = "NJ"
    canonical_key, display_num = _normalize_state_license_number(state, raw_num)
    if not canonical_key:
        return None
    return {"state": state, "canonical_key": canonical_key, "display_num": display_num}


def _license_class_token(fact: Mapping[str, Any]) -> str | None:
    fact_value = fact.get("value")
    if not isinstance(fact_value, Mapping):
        return None
    raw_class = folded_alnum_text(fact_value.get("license_type") or fact_value.get("credential"))
    return raw_class or None


def _is_license_compatible(left_fact: Mapping[str, Any], right_fact: Mapping[str, Any]) -> bool:
    if visibility_key(left_fact) != visibility_key(right_fact):
        return False
    left = _license_profile(left_fact)
    right = _license_profile(right_fact)
    if left is None or right is None:
        return False
    if left["state"] and right["state"] and left["state"] != right["state"]:
        return False
    left_type = str(left_fact.get("type") or "")
    right_type = str(right_fact.get("type") or "")
    if left_type == "state_licensure_record" and right_type == "state_licensure_record":
        left_class = _license_class_token(left_fact)
        right_class = _license_class_token(right_fact)
        if left_class and right_class and left_class != right_class:
            return False
    if left["canonical_key"] == right["canonical_key"]:
        return True
    # Allow untyped bare-digit FHIR/NPPES license to match same-state typed license on same provider
    if (
        left["state"]
        and left["state"] == right["state"]
        and not (left_type == "state_licensure_record" and right_type == "state_licensure_record")
    ):
        l_digits = re.sub(r"[^0-9]", "", left["canonical_key"]).lstrip("0")
        r_digits = re.sub(r"[^0-9]", "", right["canonical_key"]).lstrip("0")
        is_left_digits_only = left["canonical_key"].isdigit()
        is_right_digits_only = right["canonical_key"].isdigit()
        if (is_left_digits_only != is_right_digits_only) and l_digits and l_digits == r_digits:
            return True
    return False


def _license_core(fact: Mapping[str, Any]) -> tuple[str | None, str] | None:
    profile = _license_profile(fact)
    if profile is None:
        return None
    return profile["state"], profile["canonical_key"]


def _license_preference_key(fact: Mapping[str, Any]) -> tuple[Any, ...]:
    fact_type = str(fact.get("type") or "")
    type_rank = 0 if fact_type == "state_licensure_record" else (1 if fact_type == "state_license" else 2)
    profile = _license_profile(fact)
    has_state = profile is not None and profile["state"] is not None
    return (type_rank, not has_state, *default_preference_key(fact))


def _license_corroborated_fields(facts: list[dict[str, Any]]) -> list[str]:
    profiles = [_license_profile(fact) for fact in facts]
    if any(profile is None for profile in profiles):
        return []
    return ["license_number"]


def _format_license_display(merged_fact: dict[str, Any], _facts: list[dict[str, Any]]) -> None:
    profile = _license_profile(merged_fact)
    if profile is None:
        return
    fact_type = str(merged_fact.get("type") or "")
    val = merged_fact.get("value")
    if fact_type == "state_licensure_record" and isinstance(val, Mapping):
        state = profile["state"] or compact_text(val.get("jurisdiction"))
        num = profile["display_num"] or compact_text(val.get("license_number"))
        cred = compact_text(val.get("credential") or val.get("license_type"))
        status_raw = compact_text(val.get("status") or ("Active" if val.get("currently_licensed") is True else ""))
        status = status_raw.capitalize() if status_raw.isupper() else status_raw
        parts = [part for part in (state, num, cred, status) if part]
        if parts:
            merged_fact["display"] = " — ".join(parts)
        return
    if profile["state"] and profile["display_num"]:
        merged_fact["display"] = f"{profile['state']} license: {profile['display_num']}"


_LICENSES_POLICY = CanonicalPolicy(
    domain_tag="license/v1",
    eligible_types=frozenset(
        {"state_licensure_record", "state_license", "license", "other_state_license", "secondary_state_license"}
    ),
    is_compatible=_is_license_compatible,
    core_identity=_license_core,
    corroborated_fields=_license_corroborated_fields,
    prefer_key=_license_preference_key,
    post_merge=_format_license_display,
    allow_same_source_merge=True,
)


def canonicalize_licenses_category(
    category_group: MutableMapping[str, Any],
    *,
    fhir_source_rows: Iterable[Mapping[str, Any]] = (),
) -> None:
    """Canonicalize state and FHIR licenses across all 19 state license number formats."""
    canonicalize_semantic_category(category_group, _LICENSES_POLICY, fhir_source_rows=fhir_source_rows)
    for item in category_group.get("items", []):
        if isinstance(item, dict) and item.get("type") in _LICENSES_POLICY.eligible_types:
            _format_license_display(item, [item])
