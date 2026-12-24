# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare verified operator input for an isolated provider roster acquisition."""

import argparse
import csv
import hashlib
import json
import sys
from contextlib import ExitStack
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from process import sharp_health_plan_roster
from process.alliance_directory_roster import iter_alliance_roster
from process.provider_roster_directory_integration import (
    MANIFEST_NAME,
    ROSTER_ADAPTERS,
    ROSTER_NAME,
    _read_manifest,
    iter_roster_csv,
)
from process.provider_roster_directory_normalization import normalize_roster
from process.sentara_medicare_roster import iter_memberships, iter_reconciled_memberships
from process.tic_network_roster import iter_tic_roster
from process.vsp_directory_http import strict_json

_ROSTER_FIELDS = (
    "network_id",
    "provider_type",
    "npi",
    "site_id",
    "first_name",
    "last_name",
    "organization_name",
    "address_line1",
    "address_line2",
    "city",
    "state",
    "postal_code",
    "effective_start",
    "effective_end",
)


def prepare_roster_artifact(memberships, *, source_id, networks, snapshot_date, output):
    """Publish the local manifest and CSV as a unit after the complete roster validates."""
    adapter = next(adapter for adapter in ROSTER_ADAPTERS if adapter.SOURCE_ID == source_id)
    day = date.fromisoformat(snapshot_date)
    if day.isoformat() != snapshot_date or output.exists():
        raise ValueError("provider_roster_artifact_destination_invalid")
    with TemporaryDirectory(prefix="roster-artifact-", dir=output.parent) as temp:
        candidate = Path(temp) / "candidate"
        candidate.mkdir(mode=0o700)
        roster = candidate / ROSTER_NAME
        with roster.open("x", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=_ROSTER_FIELDS)
            writer.writeheader()

            def copied_memberships():
                """Emit each row to the CSV and the validator in the same pass."""
                for membership in memberships:
                    writer.writerow(membership)
                    yield membership

            with normalize_roster(copied_memberships(), networks, adapter.ORG_NAME, temp) as capture:
                network_counts = capture.network_counts
                provider_site_count = capture.provider_site_count
        with roster.open("rb") as stream:
            roster_sha256 = hashlib.file_digest(stream, "sha256").hexdigest()
        manifest_by_field = {
            "version": 1,
            "source_id": source_id,
            "snapshot_date": snapshot_date,
            "roster_sha256": roster_sha256,
            "row_count": sum(network_counts.values()),
            "provider_site_count": provider_site_count,
            "networks": {key: {"name": networks[key], "row_count": count} for key, count in network_counts.items()},
        }
        manifest_bytes = (json.dumps(manifest_by_field, sort_keys=True) + "\n").encode("utf-8")
        _read_manifest(manifest_bytes, source_id)
        manifest_path = candidate / MANIFEST_NAME
        manifest_path.write_bytes(manifest_bytes)
        roster.chmod(0o600)
        manifest_path.chmod(0o600)
        candidate.rename(output)
    return manifest_by_field


def _named_networks(entries):
    names_by_network = dict(entries)
    if len(names_by_network) != len(entries):
        raise ValueError("provider_roster_duplicate_network_scope")
    return names_by_network


def _sentara_rows(plans, year, review_path, scratch_dir):
    review = None
    if review_path is not None:
        review = strict_json(review_path.read_bytes())
        if (
            not isinstance(review, dict)
            or set(review) != {"identities", "plans"}
            or not isinstance(review["plans"], dict)
            or set(review["plans"]) != {plan_id for _, plan_id, _ in plans}
        ):
            raise ValueError("provider_roster_review_scope_invalid")
    for roster_path, plan_id, _ in plans:
        with Path(roster_path).open("rb") as roster:
            if review is None:
                yield from iter_memberships(roster, plan_id=plan_id, plan_year=year)
            else:
                plan = review["plans"][plan_id]
                if (
                    not isinstance(plan, dict)
                    or set(plan) != {"sha256", "exclusions"}
                    or hashlib.file_digest(roster, "sha256").hexdigest() != plan["sha256"]
                ):
                    raise ValueError("provider_roster_reviewed_file_changed")
                roster.seek(0)
                yield from iter_reconciled_memberships(
                    roster,
                    plan_id=plan_id,
                    plan_year=year,
                    reviewed_identities=review["identities"],
                    expected_rejections=plan["exclusions"],
                    scratch_dir=scratch_dir,
                )


def _tic_rows(members, identities_path, networks):
    """Combine the member lists of each network and report the NPIs without an identity."""
    if {network_id for network_id, _ in members} != networks.keys():
        raise ValueError("tic_roster_network_scope_invalid")
    npis_by_network = {network_id: set() for network_id in networks}
    for network_id, path in members:
        npis_by_network[network_id].update(Path(path).read_text(encoding="ascii").split())
    identities = strict_json(identities_path.read_bytes())
    print(json.dumps({"excluded": {"unregistered_npis": list(identities.values()).count(None)}}), file=sys.stderr)
    return iter_tic_roster(npis_by_network, identities)


def _parse_roster_args(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-date", required=True, help="publisher snapshot date in YYYY-MM-DD format")
    parser.add_argument("--output", type=Path, required=True, help="new output directory")
    kinds = parser.add_subparsers(dest="kind", required=True)
    sentara = kinds.add_parser("sentara-medicare")
    sentara.add_argument("--plan-year", type=int, required=True)
    sentara.add_argument("--plan", nargs=3, action="append", metavar=("FILE", "ID", "NAME"), required=True)
    sentara.add_argument(
        "--review", type=Path, help="private reviewed identity and exclusion evidence for this release"
    )
    sharp = kinds.add_parser("sharp-health-plan")
    sharp.add_argument("directory", type=Path, help="directory of four raw-order commercial directory text extracts")
    sharp.add_argument("--review", type=Path, required=True, help="reviewed file totals, hashes, and NPI identities")
    alliance = kinds.add_parser("alliance")
    alliance.add_argument("demographics", type=Path)
    alliance.add_argument("approvals", type=Path)
    csv_parser = kinds.add_parser("authorized-csv")
    csv_parser.add_argument("roster", type=Path)
    tic = kinds.add_parser("tic-in-network")
    tic.add_argument("identities", type=Path, help="reviewed JSON identity, or null, for every rated NPI")
    tic.add_argument(
        "--members",
        nargs=2,
        action="append",
        metavar=("ID", "FILE"),
        required=True,
        help="network ID and an NPI list from process.tic_network_roster; repeat the ID to combine rate files",
    )
    for named in (csv_parser, tic):
        named.add_argument("--source-id", choices=[adapter.SOURCE_ID for adapter in ROSTER_ADAPTERS], required=True)
    for scoped in (alliance, csv_parser, tic):
        scoped.add_argument("--network", nargs=2, action="append", metavar=("ID", "NAME"), required=True)
    return parser.parse_args(argv)


def _roster_inputs(args, stack):
    if args.kind == "sentara-medicare":
        networks = _named_networks([(plan_id, name) for _, plan_id, name in args.plan])
        memberships = _sentara_rows(args.plan, args.plan_year, args.review, args.output.parent)
        return "sentara-roster-directory", networks, memberships
    if args.kind == "sharp-health-plan":
        memberships = sharp_health_plan_roster.iter_sharp_roster(args.directory, args.review, args.snapshot_date)
        return sharp_health_plan_roster.SOURCE_ID, sharp_health_plan_roster.NETWORK_NAMES, memberships

    networks = _named_networks(args.network)
    if args.kind == "alliance":
        demographics = stack.enter_context(args.demographics.open(newline="", encoding="cp1252"))
        approvals = stack.enter_context(args.approvals.open(newline="", encoding="utf-8"))
        memberships = iter_alliance_roster(demographics, approvals, as_of=date.fromisoformat(args.snapshot_date))
        return "wps-alliance-roster-directory", networks, memberships
    if args.kind == "tic-in-network":
        return args.source_id, networks, _tic_rows(args.members, args.identities, networks)
    roster = stack.enter_context(args.roster.open(newline="", encoding="utf-8"))
    return args.source_id, networks, iter_roster_csv(roster)


def prepare_roster_from_args(argv=None):
    """Prepare one complete, explicitly scoped and repeatable import artifact."""
    args = _parse_roster_args(argv)
    with ExitStack() as stack:
        source_id, networks, memberships = _roster_inputs(args, stack)
        manifest = prepare_roster_artifact(
            memberships, source_id=source_id, networks=networks, snapshot_date=args.snapshot_date, output=args.output
        )
    print(
        json.dumps({key: manifest[key] for key in ("source_id", "snapshot_date", "row_count", "provider_site_count")})
    )


if __name__ == "__main__":
    prepare_roster_from_args()
