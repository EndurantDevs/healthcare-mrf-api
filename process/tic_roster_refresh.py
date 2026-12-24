# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Declarative recipes, active-only NPPES resolution, and fail-closed gates for TiC roster refreshes."""

from __future__ import annotations

import hashlib
import os
import re
import shutil
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from process.provider_roster_artifacts import prepare_roster_artifact
from process.tic_network_roster import RatedNetworkFilter, iter_tic_roster, read_rated_npis
from process.vsp_directory_http import strict_json

_DEFAULT_MIN_MEMBER_RATIO = 0.75
_DEFAULT_MAX_MEMBER_RATIO = 2.0
_DEFAULT_MAX_UNREGISTERED_RATIO = 0.15
_NPPES_CHUNK_SIZE = 50_000


@dataclass(frozen=True)
class TicRateFileRule:
    """Selection and parsing rule for one published in-network rate file or zip archive."""

    file_pattern: str
    zip_members: tuple[str, ...] = ()
    excluded_network_names: frozenset[str] = frozenset()
    max_undefined_groups: int = 0
    max_undefined_ratio: float = 0.0
    included_network_names: frozenset[str] = frozenset()
    require_active_prices: bool = False


@dataclass(frozen=True)
class TicNetworkRecipe:
    """Maps one canonical roster network ID and display name to one or more rate-file rules."""

    network_id: str
    display_name: str
    file_rules: tuple[TicRateFileRule, ...]
    service_area_states: frozenset[str] = frozenset()
    corroboration_payer_key: str | None = None


@dataclass(frozen=True)
class TicRosterGatePolicy:
    """Fail-closed membership parity, drift, and identity-resolution thresholds."""

    min_member_ratio: float = _DEFAULT_MIN_MEMBER_RATIO
    max_member_ratio: float = _DEFAULT_MAX_MEMBER_RATIO
    max_unregistered_ratio: float = _DEFAULT_MAX_UNREGISTERED_RATIO


@dataclass(frozen=True)
class TicRosterSourceRecipe:
    """Complete monthly refresh specification for one rate-file roster directory source."""

    source_id: str
    networks: tuple[TicNetworkRecipe, ...]
    gate_policy: TicRosterGatePolicy = TicRosterGatePolicy()


@dataclass(frozen=True)
class TicRosterGateDecision:
    """Structured release-gate verdict; a held release leaves the incumbent untouched."""

    accepted: bool
    status: str
    reasons: tuple[str, ...]
    network_deltas: dict[str, dict[str, Any]]


@dataclass(frozen=True)
class TicRosterRefreshResult:
    """Outcome of building, verifying, and optionally publishing one TiC roster release."""

    source_id: str
    snapshot_date: str
    status: str
    published: bool
    manifest_sha256: str
    roster_sha256: str
    manifest: dict[str, Any]
    decision: TicRosterGateDecision
    extraction_metrics: dict[str, Any]
    source_files: tuple[str, ...]


def _mgb_network(file_code: str, display_name: str, publisher_label: str) -> TicNetworkRecipe:
    # Each file declares one shared provider scope, even when its label lists several products.
    rule = TicRateFileRule(
        file_pattern=rf"(?:^|/)INN_{file_code}_[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}\.json\.gz\Z",
        included_network_names=frozenset({publisher_label}),
        require_active_prices=True,
    )
    return TicNetworkRecipe(
        network_id="mgb-" + file_code.lower().replace("_", "-"),
        display_name=f"Mass General Brigham {display_name}",
        file_rules=(rule,),
        service_area_states=frozenset({"MA", "NH"}),
    )


_HEALTHLINK_HMO_RULE = TicRateFileRule(file_pattern=r"healthlink-hm2-hl")
_HEALTHLINK_PPO_RULE = TicRateFileRule(file_pattern=r"healthlink-ppo-hl")

_HEALTHLINK_STATES = frozenset({"IL", "MO", "AR", "IN", "IA", "KY", "TN", "WI"})
_MEDCOST_STATES = frozenset({"NC", "SC", "GA", "VA"})
_HNE_STATES = frozenset({"CT", "MA", "ME", "NH", "NY", "RI", "VT"})
_SENTARA_STATES = frozenset({"VA", "NC", "MD", "DC", "TN"})
_HMSA_STATES = frozenset({"HI"})
_MAGNACARE_STATES = frozenset({"NY", "NJ", "CT", "PA"})
_BCBS_IL_STATES = frozenset({"IL", "IN", "WI"})
_UHC_NHP_STATES = frozenset({"FL"})
_MULTIPLAN_HEALTHEOS_STATES = frozenset({"WI", "MN", "IL", "IA", "MI"})

TIC_ROSTER_RECIPES: tuple[TicRosterSourceRecipe, ...] = (
    TicRosterSourceRecipe(
        source_id="curative-roster-directory",
        networks=(
            TicNetworkRecipe(
                "curative-network",
                "Curative Network",
                tuple(
                    TicRateFileRule(
                        file_pattern=(
                            r"(?:^|/)[0-9]{4}-[0-9]{2}-[0-9]{2}"
                            rf"_curative_in-network-rates_{part:03d}-of-006\.json\.gz$"
                        ),
                        included_network_names=frozenset({"Curative Network"}),
                        require_active_prices=True,
                    )
                    for part in range(1, 7)
                ),
            ),
        ),
    ),
    TicRosterSourceRecipe(
        source_id="healthlink-roster-directory",
        networks=(
            TicNetworkRecipe(
                "healthlink-hmo",
                "HealthLink HMO",
                (_HEALTHLINK_HMO_RULE,),
                service_area_states=_HEALTHLINK_STATES,
                corroboration_payer_key="ELEVANCE_HEALTH",
            ),
            TicNetworkRecipe(
                "healthlink-ppo",
                "HealthLink PPO",
                (_HEALTHLINK_PPO_RULE,),
                service_area_states=_HEALTHLINK_STATES,
                corroboration_payer_key="ELEVANCE_HEALTH",
            ),
            TicNetworkRecipe(
                "healthlink-open-access-iii",
                "HealthLink Open Access III",
                (_HEALTHLINK_HMO_RULE, _HEALTHLINK_PPO_RULE),
                service_area_states=_HEALTHLINK_STATES,
                corroboration_payer_key="ELEVANCE_HEALTH",
            ),
        ),
    ),
    TicRosterSourceRecipe(
        source_id="medcost-roster-directory",
        networks=(
            TicNetworkRecipe(
                "medcost-ppo",
                "MedCost PPO",
                (TicRateFileRule(file_pattern=r"MedCost_Preferred_ffs_in-network"),),
                service_area_states=_MEDCOST_STATES,
            ),
        ),
    ),
    TicRosterSourceRecipe(
        source_id="health-new-england-roster-directory",
        networks=tuple(
            TicNetworkRecipe(
                network_id,
                f"Health New England {label.removeprefix('HNE ')}",
                tuple(
                    TicRateFileRule(
                        file_pattern=(
                            r"(?:^|/inNetworkRates/)[0-9]{4}-[0-9]{2}-[0-9]{2}_"
                            rf"{kind}_HEALTH-NEW-ENGLAND\.json\.gz$"
                        ),
                        included_network_names=frozenset({label.upper()}),
                        require_active_prices=True,
                    )
                    for kind in ("MA", "HS", "CONNECTORCARE")
                ),
                service_area_states=_HNE_STATES,
            )
            for network_id, label in (
                ("hne-hmo", "HMO Plan"),
                ("hne-advantage-pos", "HNE Advantage POS"),
                ("hne-fully-insured-ppo", "HNE Fully Insured PPO"),
                ("hne-select-exclusive-baystate-hmo", "Select Exclusive Baystate HMO"),
                ("hne-select-exclusive-hmo", "Select Exclusive HMO"),
                ("hne-select-exclusive-non-cap-hmo", "Select Exclusive Non Cap HMO"),
                ("hne-select-group-hmo", "Select Group HMO"),
                ("hne-select-ppo", "Select PPO"),
                ("hne-select-preferred-pos", "Select Preferred POS"),
            )
        ),
    ),
    TicRosterSourceRecipe(
        source_id="sentara-commercial-roster-directory",
        networks=(
            TicNetworkRecipe(
                "sentara-vantage",
                "Sentara Vantage (HMO, POS)",
                (
                    TicRateFileRule(
                        file_pattern=r"Sentara-Health-Plans_HMO_in-network-rates",
                        excluded_network_names=frozenset({"Not Available"}),
                    ),
                ),
                service_area_states=_SENTARA_STATES,
            ),
            TicNetworkRecipe(
                "sentara-plus",
                "Sentara Plus (PPO)",
                (
                    TicRateFileRule(
                        file_pattern=r"Sentara-Health-Plans_OHIC_in-network-rates",
                        excluded_network_names=frozenset({"Not Available"}),
                    ),
                ),
                service_area_states=_SENTARA_STATES,
            ),
        ),
    ),
    TicRosterSourceRecipe(
        source_id="hmsa-roster-directory",
        networks=(
            TicNetworkRecipe(
                "hmsa-hmo",
                "HMSA HMO",
                (TicRateFileRule(file_pattern=r"in-network-file-hmo"),),
                service_area_states=_HMSA_STATES,
            ),
        ),
    ),
    TicRosterSourceRecipe(
        source_id="magnacare-roster-directory",
        networks=(
            TicNetworkRecipe(
                "magnacare-ppo",
                "MagnaCare PPO",
                (
                    TicRateFileRule(
                        file_pattern=r"MagnaCarePPO_in-network",
                        max_undefined_groups=500,
                        max_undefined_ratio=0.05,
                    ),
                ),
                service_area_states=_MAGNACARE_STATES,
            ),
        ),
    ),
    TicRosterSourceRecipe(
        source_id="bcbs-il-roster-directory",
        networks=(
            TicNetworkRecipe(
                "blue-advantage-hmo",
                "BCBS IL Blue Advantage HMO",
                (
                    TicRateFileRule(
                        file_pattern=r"Blue-Cross-and-Blue-Shield-of-Illinois_Blue-Advantage-HMO_in-network-rates",
                    ),
                ),
                service_area_states=_BCBS_IL_STATES,
                corroboration_payer_key="HCSC",
            ),
        ),
    ),
    TicRosterSourceRecipe(
        source_id="uhc-commercial-roster-directory",
        networks=(
            TicNetworkRecipe(
                "uhc-heritage-plus",
                "UHC Heritage Plus",
                (
                    TicRateFileRule(
                        file_pattern=r"UnitedHealthcare-Plan-of-the-River-Valley--Inc-_Insurer_PS1-77_EL_in-network-rates",
                    ),
                ),
                corroboration_payer_key="UNITEDHEALTH_GROUP",
            ),
            TicNetworkRecipe(
                "uhc-nhp-hmo",
                "UHC NHP HMO",
                (
                    TicRateFileRule(
                        file_pattern=r"Neighborhood-Health-Partnership--Inc_Insurer_HM1-41_V1_in-network-rates",
                    ),
                    TicRateFileRule(file_pattern=r"OPH-195_in-network-rates"),
                ),
                service_area_states=_UHC_NHP_STATES,
                corroboration_payer_key="UNITEDHEALTH_GROUP",
            ),
        ),
    ),
    TicRosterSourceRecipe(
        source_id="mass-general-brigham-roster-directory",
        networks=(
            _mgb_network(
                "COMMERCIAL_HMO",
                "Complete HMO / Choice Easy Tier HMO",
                "Complete HMO, Choice Easy Tier HMO, 2026 Choice Easy Tier HMO",
            ),
            _mgb_network(
                "COMMERCIAL_PPO",
                "Complete PPO Plus / Choice Easy Tier PPO Plus",
                "Complete PPO Plus, Choice Easy Tier PPO Plus, 2026 Choice Easy Tier PPO Plus",
            ),
            _mgb_network("ALLIES_HMO", "Allies HMO / Allies Choice HMO", "Allies HMO, Allies Choice HMO"),
            _mgb_network("VALUE_HMO", "Value HMO", "Value HMO"),
        ),
    ),
    TicRosterSourceRecipe(
        source_id="healthsmart-roster-directory",
        networks=(
            TicNetworkRecipe(
                "healthsmart-preferred",
                "HealthSmart Preferred",
                (
                    TicRateFileRule(
                        file_pattern=r"HealthSmart-Preferred-Care-II-LP_HealthSmart-Preferred-SmartNET_in-network-rates",
                    ),
                ),
            ),
            TicNetworkRecipe(
                "healthsmart-physician-ancillary-only",
                "HealthSmart Physician/Ancillary Only",
                (
                    TicRateFileRule(
                        file_pattern=r"HealthSmart-Preferred-Care-II-LP_HealthSmart-Physician-Ancillary-Only_in-network-rates",
                    ),
                ),
            ),
            TicNetworkRecipe(
                "healthsmart-accel",
                "HealthSmart Accel",
                (
                    TicRateFileRule(
                        file_pattern=r"HealthSmart-Preferred-Care-II-LP_HealthSmart-Accel-SmartNET_in-network-rates",
                    ),
                ),
            ),
        ),
    ),
    TicRosterSourceRecipe(
        source_id="multiplan-healtheos-roster-directory",
        networks=(
            TicNetworkRecipe(
                "multiplan-healtheos",
                "MultiPlan HealthEOS",
                (
                    TicRateFileRule(
                        file_pattern=r"MultiPlan_HealthEOS|MPI_HEOS",
                        zip_members=("*MPI_HEOS_innetworkrates_PRAC*.json", "*MPI_HEOS_innetworkrates_FAC*.json"),
                    ),
                ),
                service_area_states=_MULTIPLAN_HEALTHEOS_STATES,
            ),
        ),
    ),
)

TIC_ROSTER_RECIPES_BY_SOURCE_ID: dict[str, TicRosterSourceRecipe] = {
    recipe.source_id: recipe for recipe in TIC_ROSTER_RECIPES
}


def select_rate_files_for_recipe(
    recipe: TicRosterSourceRecipe,
    available_files: Sequence[Path],
) -> dict[TicRateFileRule, Path]:
    """Match each distinct rate-file rule in a recipe to exactly one candidate path."""
    distinct_rules = tuple(dict.fromkeys(rule for net in recipe.networks for rule in net.file_rules))
    selected_by_rule: dict[TicRateFileRule, Path] = {}
    for rule in distinct_rules:
        matcher = re.compile(rule.file_pattern)
        matches = sorted(path for path in available_files if matcher.search(path.name))
        if not matches:
            raise ValueError(f"tic_roster_source_file_missing: {rule.file_pattern}")
        if len(matches) > 1:
            raise ValueError(f"tic_roster_source_file_ambiguous: {rule.file_pattern}")
        selected_by_rule[rule] = matches[0]
    return selected_by_rule


def _identity_from_nppes_row(row: Mapping[str, Any]) -> dict[str, str] | None:
    deactivated = row.get("npi_deactivation_date")
    reactivated = row.get("npi_reactivation_date")
    if deactivated is not None and (reactivated is None or reactivated < deactivated):
        return None
    entity_type = row.get("entity_type_code")
    if entity_type == 1:
        first_name = str(row.get("provider_first_name") or "").strip()
        last_name = str(row.get("provider_last_name") or "").strip()
        if first_name and last_name:
            return {"provider_type": "practitioner", "first_name": first_name, "last_name": last_name}
        return None
    if entity_type == 2:
        org_name = str(row.get("provider_organization_name") or "").strip()
        if org_name:
            return {"provider_type": "facility", "organization_name": org_name}
        return None
    return None


async def resolve_active_nppes_identities(
    connection: Any,
    npis: Sequence[str] | set[str],
    *,
    chunk_size: int = _NPPES_CHUNK_SIZE,
) -> dict[str, dict[str, str] | None]:
    """Resolve active entity type and legal name from mrf.npi without ever reading address tables."""
    sorted_npis = sorted({str(npi) for npi in npis})
    identities_by_npi: dict[str, dict[str, str] | None] = dict.fromkeys(sorted_npis)
    if not sorted_npis:
        return identities_by_npi
    query = (
        "SELECT npi::text AS npi, entity_type_code, provider_first_name, provider_last_name, "
        "provider_organization_name, npi_deactivation_date, npi_reactivation_date "
        "FROM mrf.npi WHERE npi = ANY($1::bigint[])"
    )
    step = max(1, int(chunk_size))
    for offset in range(0, len(sorted_npis), step):
        npi_values = [int(npi) for npi in sorted_npis[offset : offset + step]]
        fetched_rows = await connection.fetch(query, npi_values)
        for row in fetched_rows:
            npi_key = str(row["npi"])
            if npi_key in identities_by_npi:
                identities_by_npi[npi_key] = _identity_from_nppes_row(row)
    return identities_by_npi


def evaluate_tic_roster_release_gates(
    candidate_manifest: Mapping[str, Any],
    incumbent_manifest: Mapping[str, Any] | None,
    *,
    total_rated_npis: int,
    unregistered_npis: int,
    gate_policy: TicRosterGatePolicy = TicRosterGatePolicy(),
) -> TicRosterGateDecision:
    """Enforce network-set parity, membership drift bounds, and active NPPES resolution limits."""
    reasons: list[str] = []
    deltas_by_network: dict[str, dict[str, Any]] = {}
    if candidate_manifest.get("provider_site_count") != 0:
        reasons.append("site_less_invariant_violated")
    cand_networks = candidate_manifest.get("networks") or {}
    if not cand_networks:
        reasons.append("empty_network_set")
    if total_rated_npis <= 0:
        reasons.append("no_rated_npis")
    else:
        unreg_ratio = unregistered_npis / total_rated_npis
        if unreg_ratio > gate_policy.max_unregistered_ratio:
            reasons.append(f"unregistered_npi_ratio_exceeded:{unreg_ratio:.4f}")
    if incumbent_manifest is not None:
        if str(candidate_manifest.get("snapshot_date", "")) < str(incumbent_manifest.get("snapshot_date", "")):
            reasons.append("snapshot_date_regressed")
        inc_networks = incumbent_manifest.get("networks") or {}
        if set(cand_networks.keys()) != set(inc_networks.keys()):
            reasons.append("network_set_changed")
        for net_id in sorted(set(cand_networks.keys()) | set(inc_networks.keys())):
            cand_entry = cand_networks.get(net_id)
            inc_entry = inc_networks.get(net_id)
            cand_cnt = int(cand_entry["row_count"]) if cand_entry else 0
            inc_cnt = int(inc_entry["row_count"]) if inc_entry else 0
            ratio = (cand_cnt / inc_cnt) if inc_cnt > 0 else None
            deltas_by_network[net_id] = {"incumbent": inc_cnt, "candidate": cand_cnt, "ratio": ratio}
            if cand_entry and inc_entry:
                if cand_entry.get("name") != inc_entry.get("name"):
                    reasons.append(f"network_name_changed:{net_id}")
                if ratio is not None and ratio < gate_policy.min_member_ratio:
                    reasons.append(f"membership_drop_exceeded:{net_id}:{ratio:.4f}")
                if ratio is not None and ratio > gate_policy.max_member_ratio:
                    reasons.append(f"membership_surge_exceeded:{net_id}:{ratio:.4f}")
    else:
        for net_id, cand_entry in sorted(cand_networks.items()):
            deltas_by_network[net_id] = {"incumbent": None, "candidate": int(cand_entry["row_count"]), "ratio": None}
    is_accepted = not reasons
    return TicRosterGateDecision(
        accepted=is_accepted,
        status="accepted" if is_accepted else "held",
        reasons=tuple(reasons),
        network_deltas=deltas_by_network,
    )


def _extract_npis_for_rule(
    rule: TicRateFileRule, path: Path, *, snapshot_date: str, active_on: str
) -> tuple[set[str], dict[str, int]]:
    members = rule.zip_members or (None,)
    combined_npis: set[str] = set()
    totals_by_kind = {"invalid_npis": 0, "excluded_network_npis": 0, "undefined_groups": 0}
    for zip_member in members:
        npis, stats = read_rated_npis(
            path,
            excluded_network_names=rule.excluded_network_names,
            network_filter=RatedNetworkFilter(
                names=rule.included_network_names,
                active_on=date.fromisoformat(active_on) if rule.require_active_prices else None,
                release_date=snapshot_date if rule.require_active_prices else None,
            ),
            max_undefined_groups=rule.max_undefined_groups,
            max_undefined_ratio=rule.max_undefined_ratio,
            zip_member=zip_member,
        )
        combined_npis.update(npis)
        for key in totals_by_kind:
            totals_by_kind[key] += int(stats[key])
    if rule.included_network_names and not combined_npis:
        raise ValueError("tic_roster_named_network_empty")
    return combined_npis, totals_by_kind


def _load_incumbent_manifest(target_dir: Path) -> dict[str, Any] | None:
    manifest_path = target_dir / "manifest.json"
    if not manifest_path.is_file():
        return None
    return strict_json(manifest_path.read_bytes())


def _publish_staged_files(staged_dir: Path, target_dir: Path) -> None:
    target_dir.mkdir(parents=True, exist_ok=True)
    for filename in ("roster.csv", "manifest.json"):
        tmp_dest = target_dir / f".{filename}.tmp.{os.getpid()}"
        shutil.copyfile(staged_dir / filename, tmp_dest)
        with tmp_dest.open("rb") as handle:
            os.fsync(handle.fileno())
        os.replace(tmp_dest, target_dir / filename)


def _collect_network_npis(
    recipe: TicRosterSourceRecipe,
    available_files: Sequence[Path],
    *,
    snapshot_date: str,
    active_on: str,
) -> tuple[dict[str, set[str]], dict[str, str], dict[str, dict[str, int]], tuple[str, ...]]:
    matched_by_rule = select_rate_files_for_recipe(recipe, available_files)
    npis_by_rule: dict[TicRateFileRule, set[str]] = {}
    metrics_by_file: dict[str, dict[str, int]] = {}
    if any(rule.require_active_prices for rule in matched_by_rule) and date.fromisoformat(
        snapshot_date
    ) > date.fromisoformat(active_on):
        raise ValueError("tic_roster_future_release")
    for rule, path in matched_by_rule.items():
        npis, stats = _extract_npis_for_rule(rule, path, snapshot_date=snapshot_date, active_on=active_on)
        npis_by_rule[rule] = npis
        key = path.name
        if rule.included_network_names:
            key += ":" + "|".join(sorted(rule.included_network_names))
        metrics_by_file[key] = stats
    npis_by_network: dict[str, set[str]] = {}
    networks_by_id: dict[str, str] = {}
    for net in recipe.networks:
        networks_by_id[net.network_id] = net.display_name
        npis_by_network[net.network_id] = set().union(*(npis_by_rule[rule] for rule in net.file_rules))
    source_files = tuple(sorted({path.name for path in matched_by_rule.values()}))
    return npis_by_network, networks_by_id, metrics_by_file, source_files


async def stage_tic_roster_release(
    recipe: TicRosterSourceRecipe,
    available_files: Sequence[Path],
    *,
    snapshot_date: str,
    target_dir: Path,
    connection: Any,
    hold_only: bool = False,
) -> TicRosterRefreshResult:
    """Build, gate, and optionally publish one monthly TiC roster release without touching incumbent on hold."""
    active_on = datetime.now(UTC).date().isoformat()
    npis_by_network, networks_by_id, metrics_by_file, source_files = _collect_network_npis(
        recipe, available_files, snapshot_date=snapshot_date, active_on=active_on
    )
    all_npis = set().union(*npis_by_network.values()) if npis_by_network else set()
    identities_by_npi = await resolve_active_nppes_identities(connection, all_npis)
    unregistered_count = sum(1 for identity in identities_by_npi.values() if identity is None)

    target_dir.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=f".tic-stage-{recipe.source_id}-", dir=target_dir.parent) as tmp_root:
        staged_dir = Path(tmp_root) / "artifact"
        manifest_by_field = prepare_roster_artifact(
            iter_tic_roster(npis_by_network, identities_by_npi),
            source_id=recipe.source_id,
            networks=networks_by_id,
            snapshot_date=snapshot_date,
            output=staged_dir,
        )
        manifest_sha256 = hashlib.sha256((staged_dir / "manifest.json").read_bytes()).hexdigest()
        decision = evaluate_tic_roster_release_gates(
            manifest_by_field,
            _load_incumbent_manifest(target_dir),
            total_rated_npis=len(all_npis),
            unregistered_npis=unregistered_count,
            gate_policy=recipe.gate_policy,
        )
        is_published = decision.accepted and not hold_only
        if is_published:
            _publish_staged_files(staged_dir, target_dir)

    return TicRosterRefreshResult(
        source_id=recipe.source_id,
        snapshot_date=snapshot_date,
        status="held_dry_run" if (decision.accepted and hold_only) else decision.status,
        published=is_published,
        manifest_sha256=manifest_sha256,
        roster_sha256=str(manifest_by_field["roster_sha256"]),
        manifest=manifest_by_field,
        decision=decision,
        extraction_metrics={
            "total_rated_npis": len(all_npis),
            "evaluated_on": active_on,
            "unregistered_npis": unregistered_count,
            "files": metrics_by_file,
        },
        source_files=source_files,
    )
