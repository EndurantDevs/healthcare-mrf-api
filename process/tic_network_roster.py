# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read network members from a Transparency in Coverage in-network rate file."""

import argparse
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


def _iter_items(path, archive, prefix):
    """Stream the items at one prefix from a gzip file or from the only top-level JSON member of a zip."""
    if archive is None:
        stream = gzip.open(path)
    else:
        members = [name for name in archive.namelist() if "/" not in name and name.endswith(".json")]
        if len(members) != 1:
            raise ValueError("tic_roster_rate_file_ambiguous")
        stream = archive.open(members[0])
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


def read_rated_npis(
    path: Path, *, excluded_network_names: frozenset[str] = frozenset(), undefined_groups: int = 0
) -> tuple[set[str], dict[str, int]]:
    """Return valid NPIs that carry a negotiated rate, and the count of each exclusion.

    A provider group that no rate references does not show network membership. The
    file is read twice because either array can come first and neither fits in memory.
    """
    rated_ids, npis, excluded_npis = set(), set(), set()
    with ZipFile(path) if is_zipfile(path) else nullcontext() as archive:
        for rate in _iter_items(path, archive, "in_network.item.negotiated_rates.item"):
            rated_ids.update(rate.get("provider_references", ()))
            npis.update(npi for group in rate.get("provider_groups", ()) for npi in group["npi"])
        undefined_ids = set(rated_ids)
        for reference in _iter_items(path, archive, "provider_references.item"):
            if reference["provider_group_id"] not in rated_ids:
                continue
            undefined_ids.discard(reference["provider_group_id"])
            names = reference.get("network_name")
            members = excluded_npis if names and excluded_network_names.issuperset(names) else npis
            members.update(npi for group in _provider_groups(reference, archive) for npi in group["npi"])
    if len(undefined_ids) != undefined_groups:
        raise ValueError(f"tic_roster_provider_reference_unavailable: {len(undefined_ids)} rated groups")
    npis = {str(npi) for npi in npis}
    valid_npis = {npi for npi in npis if is_valid_npi(npi)}
    return valid_npis, {
        "invalid_npis": len(npis) - len(valid_npis),
        "excluded_network_npis": len({str(npi) for npi in excluded_npis} - npis),
        "undefined_groups": undefined_groups,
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
    args = parser.parse_args(argv)
    npis, count_by_exclusion = read_rated_npis(
        args.rate_file,
        excluded_network_names=frozenset(args.exclude_network_name),
        undefined_groups=args.undefined_groups,
    )
    print(json.dumps({"excluded": count_by_exclusion}), file=sys.stderr)
    print(*sorted(npis), sep="\n")


if __name__ == "__main__":
    print_rated_npis()
