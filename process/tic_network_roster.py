# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read network members from a Transparency in Coverage in-network rate file."""

import argparse
import fnmatch
import gzip
import json
import sys
from collections.abc import Iterator, Mapping
from contextlib import nullcontext
from pathlib import Path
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


def read_rated_npis(
    path: Path,
    *,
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
    rated_ids, npis, excluded_npis = set(), set(), set()
    with ZipFile(path) if is_zipfile(path) else nullcontext() as archive:
        for rate in _iter_items(path, archive, "in_network.item.negotiated_rates.item", zip_member=zip_member):
            rated_ids.update(rate.get("provider_references", ()))
            npis.update(npi for group in rate.get("provider_groups", ()) for npi in group["npi"])
        undefined_ids = set(rated_ids)
        for reference in _iter_items(path, archive, "provider_references.item", zip_member=zip_member):
            if reference["provider_group_id"] not in rated_ids:
                continue
            undefined_ids.discard(reference["provider_group_id"])
            names = reference.get("network_name")
            members = excluded_npis if names and excluded_network_names.issuperset(names) else npis
            members.update(npi for group in _provider_groups(reference, archive) for npi in group["npi"])
    _validate_undefined_groups(
        len(undefined_ids),
        len(rated_ids),
        undefined_groups=undefined_groups,
        max_undefined_groups=max_undefined_groups,
        max_undefined_ratio=max_undefined_ratio,
    )
    npis = {str(npi) for npi in npis}
    valid_npis = {npi for npi in npis if is_valid_npi(npi)}
    return valid_npis, {
        "invalid_npis": len(npis) - len(valid_npis),
        "excluded_network_npis": len({str(npi) for npi in excluded_npis} - npis),
        "undefined_groups": len(undefined_ids),
    }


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
