# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read network members from a Transparency in Coverage in-network rate file."""

import argparse
import fnmatch
import gzip
import hashlib
import json
import sys
from collections.abc import Iterator, Mapping
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import date
from math import isfinite
from pathlib import Path
from typing import Any
from zipfile import ZipFile, is_zipfile

import ijson

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_http import strict_json

_READ_BYTES = 1024 * 1024
_IDENTITY_FIELDS = {
    "practitioner": {"provider_type", "first_name", "last_name"},
    "facility": {"provider_type", "organization_name"},
}


def list_zip_rate_members(path: Path) -> tuple[str, ...]:
    """Return sorted top-level JSON member names inside a zip archive."""
    with ZipFile(path) as archive:
        return tuple(sorted(name for name in archive.namelist() if "/" not in name and name.endswith(".json")))


def _select_zip_member(archive: ZipFile, zip_member: str | None) -> str:
    members = sorted(name for name in archive.namelist() if "/" not in name and name.endswith(".json"))
    if zip_member is not None:
        members = [name for name in members if name == zip_member or fnmatch.fnmatchcase(name, zip_member)]
    if len(members) != 1:
        raise ValueError("tic_roster_rate_file_ambiguous")
    return members[0]


def _iter_items(path, archive, prefix, *, zip_member: str | None = None):
    """Stream the items at one prefix from a gzip file or one selected top-level JSON member of a zip."""
    if archive is None:
        if zip_member is not None:
            raise ValueError("tic_roster_rate_file_ambiguous")
        stream = gzip.open(path)
    else:
        stream = archive.open(_select_zip_member(archive, zip_member))
    with stream:
        yield from ijson.items(stream, prefix, buf_size=_READ_BYTES, use_float=True)


def _provider_groups(reference, archive):
    if "provider_groups" in reference:
        return reference["provider_groups"]
    if archive is None:
        raise ValueError("tic_roster_provider_reference_unavailable")
    try:
        content = archive.read(reference["location"])
    except KeyError:
        raise ValueError("tic_roster_provider_reference_unavailable") from None
    return strict_json(content)["provider_groups"]


def _validate_undefined_groups(
    undefined_count: int,
    rated_count: int,
    *,
    undefined_groups: int,
    max_undefined_groups: int | None,
    max_undefined_ratio: float | None,
) -> None:
    if max_undefined_groups is None and max_undefined_ratio is None:
        if undefined_count != undefined_groups:
            raise ValueError(f"tic_roster_provider_reference_unavailable: {undefined_count} rated groups")
        return
    if max_undefined_groups is not None and (max_undefined_groups < 0 or undefined_count > max_undefined_groups):
        raise ValueError(f"tic_roster_provider_reference_unavailable: {undefined_count} rated groups")
    if max_undefined_ratio is not None:
        if not 0.0 <= max_undefined_ratio <= 1.0:
            raise ValueError("tic_roster_undefined_ratio_invalid")
        ratio = (undefined_count / rated_count) if rated_count else 0.0
        if ratio > max_undefined_ratio:
            raise ValueError(f"tic_roster_provider_reference_unavailable: {undefined_count} rated groups")


def _tin_digest(group: Mapping[str, Any]) -> str | None:
    """Return a SHA-256 digest of a valid normalized provider-group TIN, never persisting raw EINs."""
    tin = group.get("tin")
    if not isinstance(tin, Mapping):
        return None
    tin_type = str(tin.get("type") or "").strip().lower()
    raw_value = str(tin.get("value") or "").strip()
    if any(ch.isdigit() and not ch.isascii() for ch in raw_value):
        return None
    digits = "".join(ch for ch in raw_value if ch.isascii() and ch.isdigit())
    if len(digits) < 9 or set(digits) <= {"0"} or set(digits) <= {"9"}:
        return None
    if tin_type not in {"ein", "npi"}:
        tin_type = "ein" if len(digits) == 9 else "npi"
    return hashlib.sha256(f"{tin_type}:{digits}".encode("ascii")).hexdigest()


def _record_provider_groups(
    groups: Any,
    members: set[Any],
    tin_groups: dict[str, set[str]] | None,
) -> None:
    for group in groups or ():
        if not isinstance(group, Mapping):
            continue
        raw_npis = group.get("npi") or ()
        members.update(raw_npis)
        if tin_groups is None:
            continue
        digest = _tin_digest(group)
        if digest is None:
            continue
        valid_group_npis = [npi_str for raw in raw_npis if is_valid_npi(npi_str := str(raw))]
        if valid_group_npis:
            tin_groups.setdefault(digest, set()).update(valid_group_npis)


def _is_active_price(price: Mapping[str, Any], cutoff: date) -> bool:
    amount = price.get("negotiated_rate")
    if type(amount) not in (int, float) or not isfinite(amount) or amount <= 0:
        return False
    expires = price.get("expiration_date")
    return isinstance(expires, str) and date.fromisoformat(expires) >= cutoff


def _has_network_name(reference: Mapping[str, Any], included: frozenset[str]) -> bool:
    names = reference.get("network_name")
    if isinstance(names, str):
        return names in included
    return isinstance(names, list) and any(name in included for name in names)


@dataclass(frozen=True)
class RatedNetworkFilter:
    """Optional exact network, price cutoff and file date for one rate release."""

    names: frozenset[str] = frozenset()
    active_on: date | None = None
    release_date: str | None = None


def _read_rated_members(
    path: Path,
    *,
    network_filter: RatedNetworkFilter = RatedNetworkFilter(),
    excluded_network_names: frozenset[str] = frozenset(),
    undefined_groups: int = 0,
    max_undefined_groups: int | None = None,
    max_undefined_ratio: float | None = None,
    zip_member: str | None = None,
    collect_tin_groups: bool = False,
) -> tuple[set[str], dict[str, set[str]], dict[str, int]]:
    cutoff = network_filter.active_on
    rated_ids, npis, excluded_npis = set(), set(), set()
    tin_groups: dict[str, set[str]] | None = {} if collect_tin_groups else None
    with ZipFile(path) if is_zipfile(path) else nullcontext() as archive:
        if network_filter.release_date is not None:
            publication = next(_iter_items(path, archive, "last_updated_on", zip_member=zip_member), None)
            if publication != network_filter.release_date:
                raise ValueError("tic_roster_release_date_mismatch")
        for rate in _iter_items(path, archive, "in_network.item.negotiated_rates.item", zip_member=zip_member):
            if cutoff and not any(_is_active_price(price, cutoff) for price in rate.get("negotiated_prices", ())):
                continue
            rated_ids.update(rate.get("provider_references", ()))
            if not network_filter.names or _has_network_name(rate, network_filter.names):
                _record_provider_groups(rate.get("provider_groups", ()), npis, tin_groups)
        undefined_ids = set(rated_ids)
        for reference in _iter_items(path, archive, "provider_references.item", zip_member=zip_member):
            if reference["provider_group_id"] not in rated_ids:
                continue
            undefined_ids.discard(reference["provider_group_id"])
            names = reference.get("network_name")
            if network_filter.names and not _has_network_name(reference, network_filter.names):
                continue
            is_excluded = bool(names and excluded_network_names.issuperset(names))
            _record_provider_groups(
                _provider_groups(reference, archive),
                excluded_npis if is_excluded else npis,
                None if is_excluded else tin_groups,
            )
    _validate_undefined_groups(
        len(undefined_ids),
        len(rated_ids),
        undefined_groups=undefined_groups,
        max_undefined_groups=max_undefined_groups,
        max_undefined_ratio=max_undefined_ratio,
    )
    npis = {str(npi) for npi in npis}
    valid_npis = {npi for npi in npis if is_valid_npi(npi)}
    counts_by_exclusion = {
        "invalid_npis": len(npis) - len(valid_npis),
        "excluded_network_npis": len({str(npi) for npi in excluded_npis} - npis),
        "undefined_groups": len(undefined_ids),
    }
    return valid_npis, (tin_groups if tin_groups is not None else {}), counts_by_exclusion


def read_rated_provider_groups(
    path: Path,
    *,
    excluded_network_names: frozenset[str] = frozenset(),
    undefined_groups: int = 0,
    max_undefined_groups: int | None = None,
    max_undefined_ratio: float | None = None,
    zip_member: str | None = None,
) -> tuple[set[str], dict[str, set[str]], dict[str, int]]:
    """Return rated valid NPIs, SHA-256 TIN-digest -> NPI groups, and exclusion counts."""
    return _read_rated_members(
        path,
        excluded_network_names=excluded_network_names,
        undefined_groups=undefined_groups,
        max_undefined_groups=max_undefined_groups,
        max_undefined_ratio=max_undefined_ratio,
        zip_member=zip_member,
        collect_tin_groups=True,
    )


def read_rated_npis(
    path: Path,
    *,
    network_filter: RatedNetworkFilter = RatedNetworkFilter(),
    excluded_network_names: frozenset[str] = frozenset(),
    undefined_groups: int = 0,
    max_undefined_groups: int | None = None,
    max_undefined_ratio: float | None = None,
    zip_member: str | None = None,
) -> tuple[set[str], dict[str, int]]:
    """Return valid NPIs that carry a negotiated rate, and the count of each exclusion.

    A provider group that no rate references does not show network membership. The
    file is read twice because either array can come first and neither fits in memory.
    """
    valid_npis, _tin_groups, counts = _read_rated_members(
        path,
        network_filter=network_filter,
        excluded_network_names=excluded_network_names,
        undefined_groups=undefined_groups,
        max_undefined_groups=max_undefined_groups,
        max_undefined_ratio=max_undefined_ratio,
        zip_member=zip_member,
        collect_tin_groups=False,
    )
    return valid_npis, counts


def iter_tic_roster(
    npis_by_network: Mapping[str, set[str]], identities: Mapping[str, dict | None]
) -> Iterator[dict[str, str]]:
    """Yield one site-less membership per network and NPI that has a reviewed registry identity.

    The identities must answer for every NPI. A null identity excludes an NPI that
    the registry does not know or has deactivated.
    """
    if identities.keys() != set().union(*npis_by_network.values()):
        raise ValueError("tic_roster_identity_scope_changed")
    for network_id, npis in npis_by_network.items():
        for npi in sorted(npis):
            identity = identities[npi]
            if identity is None:
                continue
            if not isinstance(identity, dict) or set(identity) != _IDENTITY_FIELDS.get(identity.get("provider_type")):
                raise ValueError("tic_roster_identity_invalid")
            yield {"network_id": network_id, "npi": npi, **identity}


def print_rated_npis(argv=None):
    """Print the sorted members of one rate file and report its exclusions on standard error."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("rate_file", type=Path, help="one published in-network rate file, as gzip or zip")
    parser.add_argument(
        "--exclude-network-name",
        action="append",
        default=[],
        help="skip provider groups that the publisher labels only with this name",
    )
    parser.add_argument(
        "--undefined-groups",
        type=int,
        default=0,
        help="reviewed number of rated provider groups that the file does not define",
    )
    parser.add_argument(
        "--max-undefined-groups",
        type=int,
        default=None,
        help="upper bound on undefined rated provider groups for automated runs",
    )
    parser.add_argument(
        "--max-undefined-ratio",
        type=float,
        default=None,
        help="upper bound on the fraction of undefined rated provider groups for automated runs",
    )
    parser.add_argument(
        "--zip-member",
        action="append",
        default=[],
        help="select one or more top-level JSON member patterns inside a multi-member zip archive",
    )
    args = parser.parse_args(argv)
    members = tuple(args.zip_member) or (None,)
    npis: set[str] = set()
    totals_by_kind = {"invalid_npis": 0, "excluded_network_npis": 0, "undefined_groups": 0}
    for zip_member in members:
        member_npis, member_counts = read_rated_npis(
            args.rate_file,
            excluded_network_names=frozenset(args.exclude_network_name),
            undefined_groups=args.undefined_groups,
            max_undefined_groups=args.max_undefined_groups,
            max_undefined_ratio=args.max_undefined_ratio,
            zip_member=zip_member,
        )
        npis.update(member_npis)
        for key in totals_by_kind:
            totals_by_kind[key] += int(member_counts[key])
    print(json.dumps({"excluded": totals_by_kind}), file=sys.stderr)
    print(*sorted(npis), sep="\n")


if __name__ == "__main__":
    print_rated_npis()
