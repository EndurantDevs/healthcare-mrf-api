# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Credential-free Provider Directory source catalog for control clients."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from api.provider_directory_rooted_fhir_publication import (
    ROOTED_FHIR_PUBLICATION_FIELD,
    is_rooted_fhir_catalog_entry,
    unavailable_rooted_fhir_publication,
)
from api.provider_directory_source_worker import has_fresh_source_route, is_delta_route_available
from process import ameritas_directory_integration as ameritas_directory
from process import apn_namci_directory_integration as apn_namci_directory
from process import beam_directory_integration as beam_directory
from process import canopy_dental_directory_integration as canopy_dental_directory
from process import careplus_dental_directory_integration as careplus_dental_directory
from process import cec_vision_directory_integration as cec_vision_directory
from process import cofinity_directory_integration as cofinity_directory
from process import community_health_options_directory_integration as community_health_options_directory
from process import davis_vision_directory_integration as davis_vision_directory
from process import eyemed_directory_integration as eyemed_directory
from process import first_health_directory_integration as first_health_directory
from process import guardian_directory_integration as guardian_directory
from process import henry_ford_directory_integration as henry_ford_directory
from process import hps_directory_integration as hps_directory
from process import motivhealth_directory_integration as motivhealth_directory
from process import mpcn_directory_integration as mpcn_directory
from process import nomi_directory_integration as nomi_directory
from process import nysdoh_pnds_directory_integration as nysdoh_pnds_directory
from process import ohio_health_choice_directory_integration as ohio_health_choice_directory
from process import ohio_ppo_connect_directory_integration as ohio_ppo_connect_directory
from process import parkview_signature_care_directory_integration as parkview_signature_care_directory
from process import phpkc_directory_integration as phpkc_directory
from process import primary_health_partners_directory_integration as primary_health_partners_directory
from process import prime_health_services_directory_integration as prime_health_services_directory
from process import principal_directory_integration as principal_directory
from process import provider_directory_profile as profile_artifact
from process import sunlife_dental_directory_integration as sunlife_dental_directory
from process import superior_vision_directory_integration as superior_vision_directory
from process import three_rivers_preferred_directory_integration as three_rivers_preferred_directory
from process import trilogy_directory_integration as trilogy_directory
from process import trinity_health_michigan_directory_integration as trinity_health_michigan_directory
from process import truassure_dental_directory_integration as truassure_dental_directory
from process import uha_directory_integration as uha_directory
from process import united_concordia_dental_directory_integration as united_concordia_dental_directory
from process import valenz_health_directory_integration as valenz_health_directory
from process import vba_vision_directory_integration as vba_vision_directory
from process import vision_care_direct_directory_integration as vision_care_direct_directory
from process import willamette_dental_directory_integration as willamette_dental_directory
from process import zelis_directory_integration as zelis_directory
from process.clover_health_directory_integration import CLOVER_ADAPTERS
from process.delta_dental_directory_json import SOURCE_ENDPOINT as DELTA_DENTAL_ENDPOINT
from process.delta_dental_directory_json import SOURCE_ID as DELTA_DENTAL_SOURCE_ID
from process.importers.provider_directory.unum_vision import integration as unum_vision_directory
from process.provider_directory_publication_catalog_authority import (
    canonical_manifest_digest,
)
from process.provider_directory_source_coverage import (
    MICHIGAN_COVERAGE_WARNING,
    acquisition_coverage_blocked_reason,
)
from process.provider_roster_directory_integration import ROSTER_ADAPTERS
from process.vsp_directory_contract import SOURCE_ID as VSP_DIRECTORY_SOURCE_ID

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_MANIFEST = ROOT / "specs/provider_directory_endpoint_acquisition_manifest.json"
RUNNABLE_CLASSIFICATIONS = frozenset({"acquisition", "bulk_acquisition"})
# These sources can publish an acquisition before separate Profile qualification.
PROFILE_OPT_IN_SOURCES = frozenset({"cms-npd", VSP_DIRECTORY_SOURCE_ID})
PUBLIC_ENTRY_FIELDS = (
    "entry_id",
    "display_name",
    "owner_id",
    "source_ids",
    "canonical_base",
    "classification",
    "resource_profile",
    "resources",
)


def _public_catalog_entry(
    raw_entry: dict[str, Any],
    support_by_entry: dict[str, Any],
) -> tuple[dict[str, Any], list[str], bool]:
    """Normalize and validate one reviewed manifest entry for public clients."""
    catalog_entry_by_field = {field_name: raw_entry.get(field_name) for field_name in PUBLIC_ENTRY_FIELDS}
    source_ids = catalog_entry_by_field.get("source_ids")
    if (
        not isinstance(catalog_entry_by_field.get("entry_id"), str)
        or not catalog_entry_by_field["entry_id"]
        or catalog_entry_by_field["entry_id"] != catalog_entry_by_field["entry_id"].strip()
        or len(catalog_entry_by_field["entry_id"]) > 160
        or not isinstance(source_ids, list)
        or not source_ids
        or not all(
            isinstance(source_id, str) and source_id and source_id == source_id.strip() and len(source_id) <= 96
            for source_id in source_ids
        )
        or len(source_ids) != len(set(source_ids))
    ):
        raise RuntimeError("provider_directory_source_manifest_invalid")
    is_runnable = catalog_entry_by_field["classification"] in RUNNABLE_CLASSIFICATIONS
    support_record = support_by_entry.get(catalog_entry_by_field["entry_id"], {})
    documented_resources = support_record.get("documented_resources") if isinstance(support_record, dict) else None
    if documented_resources is not None and (
        not isinstance(documented_resources, list)
        or not all(isinstance(resource_type, str) for resource_type in documented_resources)
        or len(documented_resources) != len(set(documented_resources))
    ):
        raise RuntimeError("provider_directory_source_manifest_invalid")
    executable_resources = catalog_entry_by_field.get("resources")
    catalog_entry_by_field["supported_resources"] = list(
        documented_resources if documented_resources is not None else executable_resources or []
    )
    catalog_entry_by_field["runnable"] = is_runnable
    if any(acquisition_coverage_blocked_reason(source_id) for source_id in source_ids):
        catalog_entry_by_field["acquisition_blocked_reason"] = "upstream_search_window_incomplete"
        catalog_entry_by_field["coverage_warning"] = MICHIGAN_COVERAGE_WARNING
    return catalog_entry_by_field, source_ids, is_runnable


def _nonrunnable_profile_source_ids(
    profile_source_ids: set[str],
) -> set[str]:
    """Return reviewed sources admitted outside the generic runnable catalog."""

    retained_source_ids = set(profile_artifact.configured_retained_profile_source_ids())
    dataset_source_ids = set(profile_artifact.configured_dataset_scoped_profile_source_ids())
    return (retained_source_ids | dataset_source_ids).intersection(profile_source_ids)


def _validated_catalog_items(
    raw_entries: list[Any],
    support_by_entry: dict[str, Any],
    profile_source_ids: set[str],
) -> tuple[list[dict[str, Any]], set[str]]:
    catalog_items: list[dict[str, Any]] = []
    runnable_source_ids: set[str] = set()
    seen_entry_ids: set[str] = set()
    seen_source_ids: set[str] = set()
    for raw_entry in raw_entries:
        if not isinstance(raw_entry, dict):
            raise RuntimeError("provider_directory_source_manifest_invalid")
        catalog_entry_by_field, source_ids, is_runnable = _public_catalog_entry(
            raw_entry,
            support_by_entry,
        )
        entry_id = catalog_entry_by_field["entry_id"]
        if entry_id in seen_entry_ids or seen_source_ids.intersection(source_ids):
            raise RuntimeError("provider_directory_source_manifest_invalid")
        seen_entry_ids.add(entry_id)
        seen_source_ids.update(source_ids)
        if is_runnable:
            runnable_source_ids.update(source_ids)
        catalog_entry_by_field["profile_enabled"] = all(source_id in profile_source_ids for source_id in source_ids)
        if is_rooted_fhir_catalog_entry(catalog_entry_by_field):
            catalog_entry_by_field[ROOTED_FHIR_PUBLICATION_FIELD] = unavailable_rooted_fhir_publication()
        catalog_items.append(catalog_entry_by_field)
    return catalog_items, runnable_source_ids


def _append_observation_entries(items, observations):
    """Expose the exact observation contract outside the FHIR acquisition catalog."""
    if observations == []:
        return
    if not isinstance(observations, list) or len(observations) != 1 or not isinstance(observations[0], dict):
        raise RuntimeError("provider_directory_source_manifest_invalid")
    entry = observations[0]
    if (
        set(entry) != {*PUBLIC_ENTRY_FIELDS, "coverage_warning"}
        or entry["entry_id"] != "delta-dental-provider-directory"
        or entry["owner_id"] != "delta-dental"
        or entry["source_ids"] != [DELTA_DENTAL_SOURCE_ID]
        or entry["canonical_base"] != DELTA_DENTAL_ENDPOINT
        or entry["classification"] != "observation"
        or entry["resources"] != []
        or entry["resource_profile"] is not None
        or not all(type(entry[name]) is str and entry[name].strip() for name in ("display_name", "coverage_warning"))
        or any(item["entry_id"] == entry["entry_id"] or DELTA_DENTAL_SOURCE_ID in item["source_ids"] for item in items)
    ):
        raise RuntimeError("provider_directory_source_manifest_invalid")
    items.append(
        {
            **entry,
            "supported_resources": [],
            "profile_enabled": False,
            "runnable": is_delta_route_available(),
        }
    )


_LOCATOR_SOURCE_SPECS = (
    (
        nomi_directory,
        "nomi-health",
        "Nomi Health",
        "Provider and facility results are scoped to the configured group and searches.",
    ),
    (
        guardian_directory,
        "guardian",
        "Guardian Dental",
        "Employer dental directory. Membership comes from provider and facility details.",
    ),
    (
        eyemed_directory,
        "eyemed",
        "EyeMed",
        "Network memberships come from ranked searches for the configured ZIP codes.",
    ),
    (
        beam_directory,
        "beam-benefits",
        "Beam Benefits",
        None,
    ),
    (
        ameritas_directory,
        "ameritas",
        "Ameritas Dental",
        "Dental network directory. Membership comes from network flags on provider-location records.",
    ),
    (
        careplus_dental_directory,
        "careplus-dental",
        "CarePlus Dental",
        "Wisconsin Dental Associates directory for the Diamond, Platinum and Preferred plans.",
    ),
    (
        community_health_options_directory,
        "community-health-options",
        "Community Health Options SHOP 2026",
        "Maine SHOP provider directory limited to exact 2026 plan and network tier affiliations.",
    ),
    (
        davis_vision_directory,
        "davis-vision",
        "Davis Vision",
        "Vision network directory. Membership comes from panel codes on provider-location records.",
    ),
    (
        sunlife_dental_directory,
        "sunlife-dental",
        "Sun Life Dental",
        "Commercial dental PPO and DHMO directory. Membership comes from published network rosters.",
    ),
    (
        superior_vision_directory,
        "superior-vision",
        "Superior Vision",
        "Employer vision directory. Membership comes from per-network office and clinician windows.",
    ),
    (
        united_concordia_dental_directory,
        "united-concordia-dental",
        "United Concordia Dental",
        "Commercial dental directory across all published United Concordia networks.",
    ),
    (
        unum_vision_directory,
        "unum-vision",
        "Unum First Look Vision",
        "First Look Vision provider directory. Membership comes from national location windows and clinician details.",
    ),
    (
        truassure_dental_directory,
        "truassure-dental",
        "TruAssure Dental",
        "Commercial dental directory covering TruAssure DenteMax Plus and its published sub-networks.",
    ),
    (
        canopy_dental_directory,
        "canopy-dental",
        "Canopy Insurance Dental",
        "Commercial dental provider directory covering published DenteMax Plus and DentaNet networks.",
    ),
    (
        cofinity_directory,
        "cofinity",
        "Cofinity",
        "Commercial PPO provider directory covering Cofinity participating clinicians and facilities.",
    ),
    (
        first_health_directory,
        "first-health",
        "First Health",
        "Commercial PPO provider directory covering First Health, First Choice of the Midwest, and Cofinity networks.",
    ),
    (
        principal_directory,
        "principal",
        "Principal Dental",
        "Dental network directory. Membership comes from network flags on provider-location records.",
    ),
    (
        nysdoh_pnds_directory,
        "nysdoh-pnds",
        "NYSDOH PNDS",
        "Quarterly New York State open-data provider directory selected by exact (PNDSID, PlanName, indicator) triples.",
    ),
    (
        cec_vision_directory,
        "cec-vision",
        "Community Eye Care (CEC)",
        "National vision provider directory covering independent clinicians and retail optical chains.",
    ),
    (
        willamette_dental_directory,
        "willamette-dental",
        "Willamette Dental",
        "Regional dental group directory across Oregon, Washington, and Idaho clinics, including Oregon Health Plan acceptance.",
    ),
    (
        vba_vision_directory,
        "vba-vision",
        "VBA Vision",
        "Vision Benefits of America provider directory covering the nationwide VBA Vision Network across clinicians and optical retail locations.",
    ),
    (
        vision_care_direct_directory,
        "vision-care-direct",
        "Vision Care Direct",
        "Nationwide vision directory of eye doctors and optical stores, including the VCD PLUS tier.",
    ),
    (
        mpcn_directory,
        "mpcn",
        "Mississippi Physicians Care Network (MPCN)",
        "Regional medical provider directory covering Full MPCN Network, MPCN Practitioner/Ancillary ONLY Network, and First Choice High Performance Network (HPN).",
    ),
    (
        motivhealth_directory,
        "motivhealth",
        "MotivHealth Insurance Company",
        "Regional medical provider directory covering Motiv Network, Wasatch Network, Wasatch Plus Network, and Custom Health Solutions.",
    ),
    (
        parkview_signature_care_directory,
        "parkview-signature-care",
        "Parkview Signature Care",
        "Regional medical provider directory covering Parkview Signature Care PPO and Parkview Signature Care EPO.",
    ),
    (
        prime_health_services_directory,
        "prime-health-services",
        "Prime Health Services",
        "National PPO provider directory covering Group Health, Workers Compensation, Auto Liability, Texas HCN, and Health2Business PON networks.",
    ),
    (
        hps_directory,
        "hps",
        "Health Payment Systems",
        "Public HPS PDX provider directory covering HPS PPO, HPS Integrated with WPS, and HPS Integrated with Trilogy.",
    ),
    (
        three_rivers_preferred_directory,
        three_rivers_preferred_directory.OWNER_ID,
        "Three Rivers Preferred",
        "Regional PPO directory for Northern Indiana. Some groups are listed only at group level, so their clinicians are not included.",
    ),
    (
        trilogy_directory,
        "trilogy",
        "Trilogy Health Solutions",
        "Multi-network provider directory covering Trilogy Health Networks, EverPointe, Upward, and Trilogy Works Network.",
    ),
    (
        phpkc_directory,
        "phpkc",
        "Preferred Health Professionals (PHP)",
        "Regional multi-network provider directory covering PHP PPO, PHP Physician Only, Freedom Network, Freedom Network Select, and Freedom Network Dental.",
    ),
    (
        uha_directory,
        "university-health-alliance",
        "University Health Alliance",
        "Hawaii provider directory for the UHA Participating Providers network.",
    ),
    (
        apn_namci_directory,
        "apn-namci",
        "Alabama Premier Network (NAMCI)",
        "Regional PPO provider and facility directory for Alabama Premier Network via NAMCI.",
    ),
    (
        zelis_directory,
        "zelis",
        "Zelis",
        "National multi-network medical and dental provider directory covering 4MOST, HFN, PPOPlus, Maverest, and Qualident networks.",
    ),
    (
        ohio_health_choice_directory,
        "ohio-health-choice",
        "Ohio Health Choice",
        "Ohio PPO directory for Preferred Health Choice, SummaCare, Summa Health 100, and NWOHP Choice. "
        "Membership comes from complete public network exports.",
    ),
    (
        ohio_ppo_connect_directory,
        "ohio-ppo-connect",
        "Ohio PPO Connect",
        "Ohio PPO Connect provider and facility directory from complete paginated public search results. "
        "The pages print no NPI, so clinicians are matched to NPPES by name and office.",
    ),
    (
        trinity_health_michigan_directory,
        "trinity-health-michigan",
        "Trinity Health Michigan",
        "Health system directory of clinicians and their offices. It states no insurance network membership.",
    ),
    (
        henry_ford_directory,
        "henry-ford-health",
        "Henry Ford Health",
        "Health system directory of clinicians and their offices. It states no insurance network membership. "
        "The pages print no NPI, so clinicians are matched to NPPES by name and office.",
    ),
    (
        valenz_health_directory,
        "valenz-health",
        "Valenz Health",
        "National provider and facility directory covering all active public Valenz Health networks "
        "(Valenz Access Directory and Valenz Friendly). Responses omit NPI, so clinicians are matched "
        "to NPPES by name and office.",
    ),
    (
        primary_health_partners_directory,
        "primary-health-partners",
        "Primary Health Partners",
        "Direct primary care clinic directory covering Primary Health Partners clinicians and offices as one "
        "searchable clinic network. It states no insurance plans. The public WordPress pages print no NPI, so "
        "clinicians are matched to NPPES by name and office.",
    ),
)


def _append_locator_sources(catalog_items):
    """Expose search directories only when their named routes are available."""
    named_specs = (
        (adapter, adapter.OWNER_ID, adapter.ORG_NAME, adapter.COVERAGE_WARNING)
        for adapter in (*CLOVER_ADAPTERS, *ROSTER_ADAPTERS)
    )
    for adapter, owner, name, warning in (*_LOCATOR_SOURCE_SPECS, *named_specs):
        if has_fresh_source_route(adapter.SOURCE_ID, adapter.ENDPOINT_SCOPE):
            catalog_entry_map = {
                "entry_id": adapter.ENTRY_ID,
                "display_name": f"{name} Provider Directory",
                "owner_id": owner,
                "source_ids": [adapter.SOURCE_ID],
                "canonical_base": adapter.ENDPOINT_SCOPE,
                "classification": "acquisition",
                "resource_profile": getattr(adapter, "RESOURCE_PROFILE", "M5"),
                "resources": list(adapter.RESOURCE_TYPES),
                "supported_resources": list(adapter.RESOURCE_TYPES),
                "profile_enabled": False,
                "runnable": True,
            }
            if warning is not None:
                catalog_entry_map["coverage_warning"] = warning
            catalog_items.append(catalog_entry_map)


def provider_directory_source_catalog(
    manifest_path: Path = DEFAULT_MANIFEST,
) -> dict[str, Any]:
    """Return every reviewed source while fencing runnable Profile aliases."""
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if (
        not isinstance(manifest, dict)
        or manifest.get("schema_version") != 1
        or manifest.get("importer") != "provider-directory-fhir"
        or not isinstance(manifest.get("entries"), list)
    ):
        raise RuntimeError("provider_directory_source_manifest_invalid")

    profile_source_ids = set(profile_artifact.configured_profile_source_ids())
    nonrunnable_profile_source_ids = _nonrunnable_profile_source_ids(profile_source_ids)
    support_documentation = manifest.get("support_documentation")
    support_by_entry = support_documentation.get("entry_support", {}) if isinstance(support_documentation, dict) else {}
    catalog_items, runnable_source_ids = _validated_catalog_items(
        manifest["entries"],
        support_by_entry,
        profile_source_ids,
    )

    required_profile_source_ids = (runnable_source_ids - PROFILE_OPT_IN_SOURCES) | nonrunnable_profile_source_ids
    if required_profile_source_ids != profile_source_ids - PROFILE_OPT_IN_SOURCES:
        raise RuntimeError("provider_directory_profile_source_catalog_drift")
    if manifest_path == DEFAULT_MANIFEST:
        _append_locator_sources(catalog_items)
    _append_observation_entries(catalog_items, manifest.get("observation_entries", []))
    return {
        "schema_version": 1,
        "campaign_id": manifest.get("campaign_id"),
        "catalog_digest": canonical_manifest_digest(manifest),
        "entry_count": len(catalog_items),
        "runnable_count": sum(bool(catalog_entry_by_field["runnable"]) for catalog_entry_by_field in catalog_items),
        "profile_source_count": len(profile_source_ids),
        "items": catalog_items,
    }


def delta_directory_operation(params, is_census_control):
    """Use exact reserved-scope validation before ordinary import classification."""
    from process.delta_dental_directory_producer import REVIEW_FIELD, TASK_FLAG, require_delta_observed_task
    from process.delta_dental_directory_worker import is_delta_observation, require_observation_task

    is_reviewed_publication = TASK_FLAG in params or REVIEW_FIELD in params
    if not is_reviewed_publication and not is_delta_observation(params):
        return None
    if is_census_control(params) or params.get("provider_directory_census_cutoff") not in (None, ""):
        return "exclusive", frozenset(), None
    validate = require_delta_observed_task if is_reviewed_publication else require_observation_task
    try:
        validate(params)
    except ValueError:
        return "exclusive", frozenset(), None
    kind = "scoped_artifact" if is_reviewed_publication else "delta_observation"
    return kind, frozenset({DELTA_DENTAL_SOURCE_ID}), DELTA_DENTAL_ENDPOINT
