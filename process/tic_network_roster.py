# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read network members from a Transparency in Coverage in-network rate archive."""

import sys
from collections.abc import Iterator, Mapping
from pathlib import Path
from zipfile import ZipFile

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_http import strict_json

# The parsed file stays in memory. Stream it before raising this limit.
_MAX_UNPACKED_BYTES = 256 * 1024 * 1024
_IDENTITY_FIELDS = {
    "practitioner": {"provider_type", "first_name", "last_name"},
    "facility": {"provider_type", "organization_name"},
}


def _member_json(archive, name):
    try:
        return strict_json(archive.read(name))
    except KeyError:
        raise ValueError("tic_roster_provider_reference_unavailable") from None


def read_rated_npis(path: Path) -> tuple[set[str], int]:
    """Return valid NPIs that carry a negotiated rate, and the count of invalid ones.

    A provider group that no rate references does not show network membership.
    """
    with ZipFile(path) as archive:
        if sum(member.file_size for member in archive.infolist()) > _MAX_UNPACKED_BYTES:
            raise ValueError("tic_roster_rate_file_too_large")
        members = [name for name in archive.namelist() if "/" not in name and name.endswith(".json")]
        if len(members) != 1:
            raise ValueError("tic_roster_rate_file_ambiguous")
        rate_file = _member_json(archive, members[0])
        rates = [rate for item in rate_file["in_network"] for rate in item["negotiated_rates"]]
        rated_ids = {group_id for rate in rates for group_id in rate.get("provider_references", ())}
        references = [item for item in rate_file["provider_references"] if item["provider_group_id"] in rated_ids]
        if {item["provider_group_id"] for item in references} != rated_ids:
            raise ValueError("tic_roster_provider_reference_unavailable")
        files = [item if "provider_groups" in item else _member_json(archive, item["location"]) for item in references]
    groups = [group for rate in rates for group in rate.get("provider_groups", ())]
    groups += [group for file in files for group in file["provider_groups"]]
    npis = {str(npi) for group in groups for npi in group["npi"]}
    valid_npis = {npi for npi in npis if is_valid_npi(npi)}
    return valid_npis, len(npis) - len(valid_npis)


def iter_tic_roster(
    npis: set[str], identities: Mapping[str, dict | None], *, network_id: str
) -> Iterator[dict[str, str]]:
    """Yield one site-less membership per NPI that has a reviewed registry identity.

    The identities must answer for every NPI. A null identity excludes an NPI that
    the registry does not know or has deactivated.
    """
    if identities.keys() != npis:
        raise ValueError("tic_roster_identity_scope_changed")
    for npi in sorted(npis):
        identity = identities[npi]
        if identity is None:
            continue
        if not isinstance(identity, dict) or set(identity) != _IDENTITY_FIELDS.get(identity.get("provider_type")):
            raise ValueError("tic_roster_identity_invalid")
        yield {"network_id": network_id, "npi": npi, **identity}


if __name__ == "__main__":
    print(*sorted(read_rated_npis(Path(sys.argv[1]))[0]), sep="\n")
