# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Versioned graph accounting and named temporary workspaces."""

import json
from dataclasses import asdict, dataclass, field
from datetime import date

from process.ext.address_canon import CURRENT_ADDRESS_CANON_RULESET_VERSION
from process.network_address_projection import _identifier
from process.network_fhir_source_witness_contract import source_origin
from process.provider_directory_anthem import SOURCE_ID as ANTHEM_PROVIDER_DIRECTORY_SOURCE_ID
from process.provider_directory_bcbs_la import SOURCE_ID as BCBS_LA_PROVIDER_DIRECTORY_SOURCE_ID
from process.provider_directory_bcbs_ma import SOURCE_ID as BCBS_MA_PROVIDER_DIRECTORY_SOURCE_ID
from process.provider_directory_blue_kc import SOURCE_ID as BLUE_KC_PROVIDER_DIRECTORY_SOURCE_ID
from process.provider_directory_blue_shield_ca import SOURCE_ID as BLUE_SHIELD_CA_PROVIDER_DIRECTORY_SOURCE_ID
from process.provider_directory_communitycare_ok import (
    SOURCE_IDS as COMMUNITYCARE_OK_PROVIDER_DIRECTORY_SOURCE_IDS,
)
from process.provider_directory_priority_health import SOURCE_ID as PRIORITY_HEALTH_PROVIDER_DIRECTORY_SOURCE_ID
from process.provider_directory_providence_health_plan import (
    SOURCE_ID as PROVIDENCE_HEALTH_PLAN_PROVIDER_DIRECTORY_SOURCE_ID,
)
from process.provider_directory_uphp import SOURCE_ID as UPHP_DSNP_PROVIDER_DIRECTORY_SOURCE_ID

POLICY = "fhir-direct-network-office-v3"
DERIVATION_VERSION = 3
CONTRACT = "registry-fhir-typed-graph-v3"
PLAN_TIER_CONTRACT = "registry-fhir-typed-graph-v4"
PLAN_TIER_NETWORK_POLICY = "uhc-plan-tier-network-v1"
ROLE_NPI_POLICY = "practitioner-role-npi-v1"
AFFILIATION_SUBJECT_POLICY = "primary-organization-affiliation-v1"
AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID = "pdfhir_d68a896335981928bdbbb80e"
PRIMARY_ORGANIZATION_AFFILIATION_SOURCE_IDS = frozenset(
    {
        ANTHEM_PROVIDER_DIRECTORY_SOURCE_ID,
        BCBS_LA_PROVIDER_DIRECTORY_SOURCE_ID,
        BCBS_MA_PROVIDER_DIRECTORY_SOURCE_ID,
        BLUE_KC_PROVIDER_DIRECTORY_SOURCE_ID,
        BLUE_SHIELD_CA_PROVIDER_DIRECTORY_SOURCE_ID,
        *COMMUNITYCARE_OK_PROVIDER_DIRECTORY_SOURCE_IDS,
        PRIORITY_HEALTH_PROVIDER_DIRECTORY_SOURCE_ID,
        PROVIDENCE_HEALTH_PLAN_PROVIDER_DIRECTORY_SOURCE_ID,
        UPHP_DSNP_PROVIDER_DIRECTORY_SOURCE_ID,
        "pdfhir_1eed5b7129942590a5c9b5cb",  # advanced-health
        "pdfhir_c8ddf7fb760b7e5b87e592c3",  # bcbs-north-carolina
        "pdfhir_5c4da9c19d969edfdebc9ce1",  # capital-blue-cross-chip
        "pdfhir_a756316e811afc3e5c1b9330",  # capital-blue-cross-medicare
        "pdfhir_8ee2865f928f1d67b8a86090",  # contra-costa
        "pdfhir_dcb52e671b18d291de4e7c8e",  # globalhealth
        "pdfhir_3adba7f987062cfaa732e8e5",  # hamaspik
        "pdfhir_dbb43447f924f1262efe89d8",  # healthteam-advantage
        "pdfhir_9d5948bff9bc1873bf31c7b6",  # highmark-hmny
        "pdfhir_00a3d35311756763d420b0d6",  # humana
        "pdfhir_dd4d8d4cf1e5dd3e609ae0b3",  # independence-provider-directory
        "pdfhir_00acc07f058fe59d9130639a",  # mcs
        "pdfhir_fe28faee8697d32d26fb5851",  # mmm-medicare-advantage
        "pdfhir_268b82b02ce9e6079f1b66df",  # mmm-multihealth-medicaid
        "pdfhir_e3d82f2cd0a10ab4463dbdda",  # simpra-advantage
        "pdfhir_c8297209210c66b95b33e10e",  # south-country
        "pdfhir_08822e1bf5263f3dd5a3d4ce",  # the-health-plan
        "pdfhir_f69ca89ba9bac422fdccbd52",  # viva-health
        "pdfhir_a028e800fc0fab7709cddd4f",  # zing-health
    }
)
ROLE_NPI_POLICY_SOURCE_IDS = frozenset({AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID})
# shortcut: the largest captures keep their stored keys because ruleset 6 changes under 0.1% of them;
# empty this set when a later ruleset changes more.
KEPT_ADDRESS_RULESET_SOURCE_IDS = frozenset(
    {
        ANTHEM_PROVIDER_DIRECTORY_SOURCE_ID,
        "pdfhir_0b5cfd565c53364a73981dcb",  # uhc-community-plan-la
        "pdfhir_2754e999dd691175821ec26e",  # uhc-provider-files
    }
)


def uses_primary_organization_affiliation(source_id):
    """Allow OrganizationAffiliation.organization fallback only for verified sources that omit participatingOrganization."""
    return type(source_id) is str and source_id in PRIMARY_ORGANIZATION_AFFILIATION_SOURCE_IDS


def uses_role_npi_policy(source_id):
    """Force a fresh named typed capture for sources whose historical editions stored organization NPIs on PractitionerRole."""
    return type(source_id) is str and source_id in ROLE_NPI_POLICY_SOURCE_IDS


def capture_address_ruleset(source_id):
    """Name the canonical address ruleset a capture must be keyed with; None keeps any stored keys."""
    return None if source_id in KEPT_ADDRESS_RULESET_SOURCE_IDS else CURRENT_ADDRESS_CANON_RULESET_VERSION


KINDS = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")
ADDRESS_FIELDS = ("first_line", "second_line", "city_name", "state_name", "postal_code", "country_code")
CELL_COLUMNS = (
    "resource_type",
    "resource_id",
    "payload_sha256",
    "npi",
    "active",
    "subject_ref",
    "network_refs",
    "location_refs",
    "period_start",
    "period_end",
    "location_status",
    *ADDRESS_FIELDS,
    "site_id",
)
PAIR_COLUMNS = (
    "network_source_key",
    "provider_system",
    "provider_id",
    "location_id",
    "address_key",
    "canonical_identity",
    "resource_type",
    "resource_id",
    "location_resource_id",
    "evidence_basis",
    "reference_rows",
)
NETWORK_COLUMNS = ("network_seq", "network_source_key")
LOCATION_COLUMNS = ("location_seq", "location_resource_id", "location_id", "address_key", "canonical_identity")
NETWORK_SET_COLUMNS = ("network_set_id", "network_seqs", "network_multiplicities")
LOCATION_SET_COLUMNS = ("location_set_id", "location_seqs", "location_multiplicities")
ROLE_COLUMNS = ("provider_id", "is_affiliation", "resource_id", "network_set_id", "location_set_id")
HYPEREDGE_KINDS = ("networks", "locations", "network_sets", "location_sets", "roles")
PROVIDER_ONLY_ROLE_COLUMNS = ("network_source_key", "provider_id", "is_affiliation", "resource_id")
PERIOD_BOUND_COLUMNS = ("bound_seq", "period_start_date", "period_end_date")
ORGANIZATION_COLUMNS = ("resource_id", "payload_sha256")
V7_SUMMARY_KINDS = ("provider_only_roles", "period_bounds", "organizations")
V7_KINDS = (*HYPEREDGE_KINDS, *V7_SUMMARY_KINDS)


class TypedFHIRGraphError(ValueError):
    """A Source pass, projected graph or active workspace differs from its declared scope."""


def require(condition, reason="invalid"):
    """Reject a failed typed-graph invariant with its stable reason code."""
    if not condition:
        raise TypedFHIRGraphError("registry_fhir_typed_" + reason)


def policy_date(value):
    """Parse only canonical ISO dates used by the versioned membership policy."""
    require(type(value) is str, "as_of")
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        raise TypedFHIRGraphError("registry_fhir_typed_as_of") from None
    require(parsed.isoformat() == value, "as_of")
    return parsed


def graph_document(
    origin,
    membership_as_of,
    counts,
    *,
    plan_tiers=False,
    role_npi_policy=None,
    affiliation_subject_policy=None,
    address_ruleset=None,
):
    """Describe the logical Source edition and the complete graph accounting."""
    policy_date(membership_as_of)
    require(
        type(counts) is dict
        and set(counts) == {"source_rows", "projected_rows", "pair_rows", "reference_rows", "provider_only_roles"}
    )
    require(all(type(count_value) is int and 0 <= count_value < 2**63 for count_value in counts.values()))
    if plan_tiers:
        from process.uhc_provider_file_source_identity import UHC_PROVIDER_FILE_SOURCE_ID

        require(source_origin(origin).source_id == UHC_PROVIDER_FILE_SOURCE_ID, "plan_tier_source")
    if role_npi_policy is not None:
        require(role_npi_policy == ROLE_NPI_POLICY, "role_npi_policy")
    if affiliation_subject_policy is not None:
        require(affiliation_subject_policy == AFFILIATION_SUBJECT_POLICY, "affiliation_subject_policy")
    if address_ruleset is not None:
        require(type(address_ruleset) is int and address_ruleset > 0, "address_ruleset")
    return {
        "contract": PLAN_TIER_CONTRACT if plan_tiers else CONTRACT,
        "derivation_version": 4 if plan_tiers else DERIVATION_VERSION,
        "office_policy": POLICY,
        "canonicalizer_version": 2,
        "membership_as_of": membership_as_of,
        "origin": json.loads(json.dumps(asdict(source_origin(origin)))),
        "counts": dict(counts),
        **({"network_policy": PLAN_TIER_NETWORK_POLICY} if plan_tiers else {}),
        **({"role_npi_policy": ROLE_NPI_POLICY} if role_npi_policy is not None else {}),
        **(
            {"affiliation_subject_policy": AFFILIATION_SUBJECT_POLICY} if affiliation_subject_policy is not None else {}
        ),
        **({"address_ruleset": address_ruleset} if address_ruleset is not None else {}),
    }


def validate_graph_document(document):
    """Validate graph data and project historical documents to named Source scope."""
    has_plan_tiers = type(document) is dict and document.get("contract") == PLAN_TIER_CONTRACT
    has_role_npi_policy = type(document) is dict and "role_npi_policy" in document
    has_affiliation_policy = type(document) is dict and "affiliation_subject_policy" in document
    has_address_ruleset = type(document) is dict and "address_ruleset" in document
    fields = (
        {
            "contract",
            "derivation_version",
            "office_policy",
            "canonicalizer_version",
            "membership_as_of",
            "origin",
            "counts",
        }
        | ({"network_policy"} if has_plan_tiers else set())
        | ({"role_npi_policy"} if has_role_npi_policy else set())
        | ({"affiliation_subject_policy"} if has_affiliation_policy else set())
        | ({"address_ruleset"} if has_address_ruleset else set())
    )
    require(type(document) is dict and set(document) in (fields, fields | {"database_identity"}))
    if has_role_npi_policy:
        require(document["role_npi_policy"] == ROLE_NPI_POLICY, "role_npi_policy")
    if has_affiliation_policy:
        require(document["affiliation_subject_policy"] == AFFILIATION_SUBJECT_POLICY, "affiliation_subject_policy")
    if has_address_ruleset:
        require(type(document["address_ruleset"]) is int, "address_ruleset")
    rebuilt = graph_document(
        document["origin"],
        document["membership_as_of"],
        document["counts"],
        plan_tiers=has_plan_tiers,
        role_npi_policy=document["role_npi_policy"] if has_role_npi_policy else None,
        affiliation_subject_policy=document["affiliation_subject_policy"] if has_affiliation_policy else None,
        address_ruleset=document["address_ruleset"] if has_address_ruleset else None,
    )
    require(
        all(document[field] == rebuilt[field] for field in fields - {"origin"})
        and type(document["derivation_version"]) is int
        and type(document["canonicalizer_version"]) is int
    )
    return rebuilt


@dataclass
class TypedFHIRGraphStage:
    """Named graph tables and their data-validation progress."""

    names: dict
    schema_name: str = "pg_temp"
    document: dict | None = None
    active: bool = True
    checked: bool = False
    deferred_indexes: set[str] = field(default_factory=set)

    def relation(self, kind):
        """Render one declared graph table using validated SQL identifiers."""
        require(kind in self.names)
        return _identifier(self.schema_name) + "." + _identifier(self.names[kind])

    def require_ready(self, *, complete=True):
        """Require an active stage and, when requested, complete graph validation."""
        require(self.active, "workspace_closed")
        if complete:
            require(self.checked and self.document is not None, "source_incomplete")
            validate_graph_document(self.document)
