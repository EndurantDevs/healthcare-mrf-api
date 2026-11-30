# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Versioned graph accounting and named temporary workspaces."""

import json
from dataclasses import asdict, dataclass, field
from datetime import date

from process.network_address_projection import _identifier
from process.network_fhir_source_witness_contract import source_origin
from process.provider_directory_anthem import SOURCE_ID as ANTHEM_PROVIDER_DIRECTORY_SOURCE_ID

POLICY = "fhir-direct-network-office-v3"
DERIVATION_VERSION = 3
CONTRACT = "registry-fhir-typed-graph-v3"
PLAN_TIER_CONTRACT = "registry-fhir-typed-graph-v4"
PLAN_TIER_NETWORK_POLICY = "uhc-plan-tier-network-v1"
PRIMARY_ORGANIZATION_AFFILIATION_SOURCE_IDS = frozenset({ANTHEM_PROVIDER_DIRECTORY_SOURCE_ID})


def uses_primary_organization_affiliation(source_id):
    """Allow OrganizationAffiliation.organization fallback only for verified sources that omit participatingOrganization."""
    return type(source_id) is str and source_id in PRIMARY_ORGANIZATION_AFFILIATION_SOURCE_IDS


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


def graph_document(origin, membership_as_of, counts, *, plan_tiers=False):
    """Describe the logical Source edition and the complete graph accounting."""
    policy_date(membership_as_of)
    require(
        type(counts) is dict
        and set(counts) == {"source_rows", "projected_rows", "pair_rows", "reference_rows", "provider_only_roles"}
    )
    require(all(type(value) is int and 0 <= value < 2**63 for value in counts.values()))
    if plan_tiers:
        from process.uhc_provider_file_source_identity import UHC_PROVIDER_FILE_SOURCE_ID

        require(source_origin(origin).source_id == UHC_PROVIDER_FILE_SOURCE_ID, "plan_tier_source")
    return {
        "contract": PLAN_TIER_CONTRACT if plan_tiers else CONTRACT,
        "derivation_version": 4 if plan_tiers else DERIVATION_VERSION,
        "office_policy": POLICY,
        "canonicalizer_version": 2,
        "membership_as_of": membership_as_of,
        "origin": json.loads(json.dumps(asdict(source_origin(origin)))),
        "counts": dict(counts),
        **({"network_policy": PLAN_TIER_NETWORK_POLICY} if plan_tiers else {}),
    }


def validate_graph_document(document):
    """Validate graph data and project historical documents to named Source scope."""
    has_plan_tiers = type(document) is dict and document.get("contract") == PLAN_TIER_CONTRACT
    fields = {
        "contract",
        "derivation_version",
        "office_policy",
        "canonicalizer_version",
        "membership_as_of",
        "origin",
        "counts",
    } | ({"network_policy"} if has_plan_tiers else set())
    require(type(document) is dict and set(document) in (fields, fields | {"database_identity"}))
    rebuilt = graph_document(
        document["origin"], document["membership_as_of"], document["counts"], plan_tiers=has_plan_tiers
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
