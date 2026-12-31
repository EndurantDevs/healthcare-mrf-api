# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Contracts, exceptions, dataclasses, and family specifications for reference archives."""

from __future__ import annotations

import importlib
import json
import math
import re
from collections.abc import Awaitable, Callable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from typing import Any
from uuid import UUID

from db import models
from db.tiger_models import Zip_zcta5, ZipState
from process.mrf_address_publication import (
    MODEL_CLOSURE_CONTRACTS,
    STAGE_TABLE,
    canonical_contribution_model,
)
from process.reference_family_dictionary import (
    ClaimsCodeCatalog,
    ClaimsCodeCrosswalk,
    DrugClaimsCodeCatalog,
    DrugClaimsCodeCrosswalk,
)
from process.reference_family_result_generation import ReferenceFamilyServingGeneration
from process.reference_family_source_capture_contract import _validate_source_capture_contract
from process.reference_family_terminal_rollback import TerminalArchiveRollback

from .compat import archive_override

CONTRACT = "reference-replacement-family.postgres.v1"
NUCC_CONTRACT = "nucc.postgres.v2"
MRF_CONTRACT = "mrf.postgres.v2"
TYPED_MRF_CONTRACT = "mrf.postgres.v3"
NUCC_HANDOFF_CONTRACT = "nucc-native-handoff.v1"
NUCC_PUBLICATION_CONTRACT = "nucc-native-publication.v1"
NUCC_IMMUTABLE_HANDOFF_CONTRACT = "nucc-native-handoff.v2"
NUCC_IMMUTABLE_PUBLICATION_CONTRACT = "nucc-native-publication.v2"
IMMUTABLE_NUCC_SOURCE_CAPTURE_CONTRACT = "reference-family-immutable-capture.v1"
NUCC_HANDOFF_PHASE = "nucc stage awaiting publication"
NUCC_ABANDONMENT_CONTRACT = "reference-family-unpublished-abandonment.v1"
NUCC_CLEANUP_CONTRACT = "nucc-native-candidate-cleanup.v1"
VALIDATION_CONTRACT = "reference-replacement-family.validation.v1"
GUARDED_SOURCE_CAPTURE_CONTRACT = "reference-family.guarded-source-capture.v1"
CAPTURED_TIGER_CONTRACT = "tiger.immutable-captured-epoch.v1"
CAPTURED_TIGER_SNAPSHOT_CONTRACT = "tiger.readonly-snapshot-captured-epoch.v2"
TERMINAL_CAPTURE_IMPORTERS = frozenset({"claims-pricing", "drug-claims"})
TERMINAL_CAPTURE_CONTRACT = "reference-family-terminal-capture.v1"
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SNAPSHOT = re.compile(r"^[0-9A-Fa-f-]+$")
_STAGE_PREFIX = "reference_family_archive_"
_PREDECESSOR_PREFIX = "reference_family_predecessor_"
_LOCK_TIMEOUT = "500ms"
_CUTOVER_WAIT_SECONDS = 0.1
_FROZEN_CUTOVER: ContextVar[bool] = ContextVar("reference_family_frozen_cutover", default=False)
_CAPTURE_TIMEOUT = "5s"
_MAX_METADATA_BYTES = 16_384
_CLAIMS_DICTIONARY_SOURCE = "cms_physician_provider_service"


class ReferenceFamilyArchiveError(RuntimeError):
    """A closed family archive or its local ownership fence is invalid."""


@dataclass(frozen=True)
class ReferenceFamilySpec:
    """One reviewed replacement family; no names come from configuration."""

    importer_id: str
    model_types: tuple[Any, ...]
    dependencies: tuple[str, ...] = ()
    relationships: tuple[tuple[Any, str, Any, str, bool, bool], ...] = ()

    @property
    def table_names(self) -> tuple[str, ...]:
        """Return the exact ordered relation names owned by this family."""
        return tuple(model_type.__tablename__ for model_type in self.model_types)

    @property
    def archive_names(self) -> tuple[str, ...]:
        """Return table names included in the portable archive."""
        stage_table = archive_override("STAGE_TABLE", STAGE_TABLE)
        return self.table_names + (
            (stage_table,) if self.importer_id == "mrf" and stage_table not in self.table_names else ()
        )


@dataclass(frozen=True)
class ReferenceTableReceipt:
    """Portable schema and exact row-count identity for one relation."""

    model_name: str
    table_name: str
    schema_sha256: str
    row_count: int

    def as_dict(self) -> dict[str, Any]:
        """Return the portable representation used by the family manifest."""
        return {
            "model_name": self.model_name,
            "table_name": self.table_name,
            "schema_sha256": self.schema_sha256,
            "row_count": self.row_count,
        }


@dataclass(frozen=True)
class ReferenceFamilyManifest:
    """Portable semantics with explicit provenance and optional generation authority."""

    importer_id: str
    tables: tuple[ReferenceTableReceipt, ...]
    source_metadata: Mapping[str, Any]
    source_metadata_sha256: str
    schema_sha256: str
    dependencies: Mapping[str, str] = field(default_factory=dict)
    auxiliary: Mapping[str, Any] | None = None
    publication_authority: str = "manual-only"
    source_serving_generation: ReferenceFamilyServingGeneration | None = None
    source_capture_contract: str | None = None

    def as_dict(self) -> dict[str, Any]:
        """Return the strict portable archive manifest."""
        if (self.publication_authority == "tracked-generation") != (
            self.source_serving_generation is not None
        ) or self.publication_authority not in {"manual-only", "tracked-generation", "captured-epoch"}:
            raise ReferenceFamilyArchiveError("reference family manifest authority is invalid")

        manifest_by_field: dict[str, Any] = {
            "contract": archive_override("TYPED_MRF_CONTRACT", TYPED_MRF_CONTRACT)
            if (self.auxiliary or {}).get("contract")
            in archive_override("MODEL_CLOSURE_CONTRACTS", MODEL_CLOSURE_CONTRACTS)
            else archive_override("CONTRACT", CONTRACT),
            "importer_id": self.importer_id,
            "publication_authority": self.publication_authority,
            "tables": [table.as_dict() for table in self.tables],
            "source_metadata": dict(self.source_metadata),
            "source_metadata_sha256": self.source_metadata_sha256,
            "schema_sha256": self.schema_sha256,
        }
        if self.publication_authority == "tracked-generation" and self.source_serving_generation is not None:
            manifest_by_field["source_serving_generation"] = self.source_serving_generation.as_dict()
        if self.source_capture_contract is not None:
            manifest_by_field["source_capture_contract"] = self.source_capture_contract
            archive_override("_validate_source_capture_contract", _validate_source_capture_contract)(manifest_by_field)
        if self.dependencies:
            manifest_by_field["dependencies"] = dict(self.dependencies)
        if self.importer_id == "mrf":
            manifest_by_field["auxiliary"] = dict(self.auxiliary or {})
        return manifest_by_field


@dataclass(frozen=True)
class ReferenceFamilySourceCapture:
    """One pinned live source family for a consistent clone transaction."""

    manifest: ReferenceFamilyManifest
    schema_name: str
    postgres_snapshot: str
    frozen_source_projection: tuple[Any, ...] | None = None


@dataclass(frozen=True)
class ReferenceFamilyStageOwnership:
    """Exact local catalog ownership for one UUID-derived stage schema."""

    importer_id: str
    dataset_id: UUID
    schema_name: str
    schema_oid: int
    relation_oids: tuple[tuple[str, int], ...]
    sequence_oids: tuple[tuple[str, int, str, str], ...] = ()
    auxiliary_oid: int | None = None

    @property
    def relation_names(self) -> tuple[str, ...]:
        """Expose only the recorded logical relation names."""
        return tuple(name for name, _address in self.relation_oids)

    @property
    def sequence_names(self) -> tuple[tuple[str, str, str], ...]:
        """Expose recorded sequence names and their declared table columns."""
        return tuple((name, table, column) for name, _address, table, column in self.sequence_oids)


@dataclass(frozen=True)
class ReferenceFamilyStageCapture:
    """A validated committed clone pinned while native archive copy runs."""

    manifest: ReferenceFamilyManifest
    ownership: ReferenceFamilyStageOwnership
    postgres_snapshot: str


@dataclass(frozen=True)
class ReferenceFamilyPreparedSource:
    """A committed frozen clone whose exact ownership is durably recorded."""

    manifest: ReferenceFamilyManifest
    ownership: ReferenceFamilyStageOwnership


@dataclass(frozen=True)
class ReferenceFamilyIncumbent:
    """Compare-and-swap token for the complete destination family."""

    importer_id: str
    schema_name: str
    relation_oids: tuple[tuple[str, int | None], ...]
    companion_generation: str | None = None


@dataclass(frozen=True)
class ReferenceFamilyActivationReceipt:
    """Destination-local identity captured before the activation commits."""

    importer_id: str
    source_metadata_sha256: str
    relation_oids: tuple[tuple[str, int], ...]
    predecessor_oids: tuple[tuple[str, int | None], ...]
    predecessor_schema_name: str | None
    tables: tuple[ReferenceTableReceipt, ...]
    canonical_publication: Mapping[str, Any] | None = None
    result_generation_authority: Mapping[str, Any] | None = None
    dictionary_predecessor_schema: str | None = None
    previous_companion_generation: str | None = None
    published_companion_generation: str | None = None
    terminal_rollback: TerminalArchiveRollback | None = None


@dataclass(frozen=True)
class ReferenceFamilyValidationReceipt:
    """Content evidence for one named protected stage, with opaque old editions."""

    importer_id: str
    package_id: str
    profile_contract: str
    stage_schema: str
    relations: tuple[tuple[str, str], ...]
    manifest_sha256: str
    tables: tuple[ReferenceTableReceipt, ...]
    validation_sha256: str
    legacy_receipt: Mapping[str, Any] | None = None

    def as_dict(self) -> dict[str, Any]:
        """Return current named metadata or an unchanged historical receipt edition."""
        if self.legacy_receipt is not None:
            return json.loads(json.dumps(self.legacy_receipt))
        return {
            "contract": VALIDATION_CONTRACT,
            "importer_id": self.importer_id,
            "package_id": self.package_id,
            "profile_contract": self.profile_contract,
            "stage_schema": self.stage_schema,
            "relations": [{"schema_name": schema, "relation_name": name} for schema, name in self.relations],
            "manifest_sha256": self.manifest_sha256,
            "tables": [table.as_dict() for table in self.tables],
            "validation_sha256": self.validation_sha256,
        }


@dataclass(frozen=True)
class ReferenceFamilyCutoverAuthority:
    """Trusted controller bindings rechecked during a short cutover."""

    package_id: str
    profile_contract: str
    authority: str
    source_serving_generation: Mapping[str, Any] | None = None
    roles: object = None
    stage_read_only: bool = False
    catalog_publication: object = None
    source_copy: ReferenceFamilySourceCopy | None = None


@dataclass(frozen=True)
class ReferenceFamilySourceCopy:
    """Trusted local native COPY callback with fixed whole-source resource bounds."""

    copy_rows: Callable[..., Awaitable[int]]
    max_bytes: int
    timeout: float

    def __post_init__(self) -> None:
        if (
            not callable(self.copy_rows)
            or type(self.max_bytes) is not int
            or not 0 < self.max_bytes < 2**63
            or type(self.timeout) not in (int, float)
            or not math.isfinite(self.timeout)
            or self.timeout <= 0
        ):
            raise ReferenceFamilyArchiveError("reference family source COPY bounds are invalid")


_SPECS = {
    spec.importer_id: spec
    for spec in (
        ReferenceFamilySpec("nucc", (models.NUCCTaxonomy,)),
        ReferenceFamilySpec(
            "plan-attributes",
            (models.PlanAttributes, models.PlanPrices, models.PlanRatingAreas, models.PlanBenefits),
        ),
        ReferenceFamilySpec(
            "mrf",
            (
                models.Issuer,
                models.Plan,
                models.PlanFormulary,
                models.PlanBenefitsMarketplace,
                models.PlanTransparency,
                models.PlanDrugRaw,
                models.PlanDrugStats,
                models.PlanDrugTierStats,
                models.PlanNPIRaw,
                models.PlanNetworkTierRaw,
                models.MRFAddress,
                models.MRFAddressEvidence,
                models.PlanSearchSummary,
            ),
            ("plan-attributes",),
        ),
        ReferenceFamilySpec("mrf-address", (models.MRFAddress, models.MRFAddressEvidence)),
        ReferenceFamilySpec("places-zcta", (models.PricingPlacesZcta,)),
        ReferenceFamilySpec("geo", (models.GeoZipLookup,)),
        ReferenceFamilySpec("geo-census", (models.GeoZipCensusProfile,), ("geo",)),
        ReferenceFamilySpec("lodes", (models.LODESWorkplaceAggregate,)),
        ReferenceFamilySpec(
            "cms-doctors",
            (models.DoctorClinicianAddress, models.CMSDoctorEducation, models.CMSDoctorGroupSite),
        ),
        ReferenceFamilySpec("facility-anchors", (models.FacilityAnchor, models.FacilityAddressContribution)),
        ReferenceFamilySpec("tiger", (ZipState, Zip_zcta5)),
        ReferenceFamilySpec(
            "medicare-enrollment",
            (models.MedicareEnrollmentCountyStats, models.MedicareEnrollmentStats),
        ),
        ReferenceFamilySpec("pharmacy-economics", (models.PharmacyEconomicsSummary,)),
        ReferenceFamilySpec("terminology-synonyms", (models.TerminologySynonym,)),
        ReferenceFamilySpec(
            "claims-pricing",
            (
                models.PricingProvider,
                models.PricingProcedure,
                models.PricingProviderProcedure,
                models.PricingProviderProcedureLocation,
                models.PricingProviderProcedureCostProfile,
                models.PricingProcedurePeerStats,
                models.PricingProcedureGeoBenchmark,
                models.PricingProcedureTaxonomySignal,
                ClaimsCodeCatalog,
                ClaimsCodeCrosswalk,
            ),
        ),
        ReferenceFamilySpec(
            "drug-claims",
            (
                models.PricingPrescription,
                models.PricingProviderPrescription,
                models.PricingProviderPrescriptionAutocomplete,
                DrugClaimsCodeCatalog,
                DrugClaimsCodeCrosswalk,
            ),
        ),
        ReferenceFamilySpec(
            "provider-quality",
            models.PROVIDER_QUALITY_FAMILY_MODELS,
        ),
    )
}
_OWNED_SEQUENCES = {
    "tiger": (("zcta5_gid_seq", "zcta5", "gid"),),
    "mrf": (
        ("issuer_issuer_id_seq", "issuer", "issuer_id"),
        (
            "mrf_address_evidence_evidence_checksum_seq",
            "mrf_address_evidence",
            "evidence_checksum",
        ),
    ),
    "mrf-address": (
        (
            "mrf_address_evidence_evidence_checksum_seq",
            "mrf_address_evidence",
            "evidence_checksum",
        ),
    ),
}


def reference_family_spec(importer_id: str, *, canonical: bool = False) -> ReferenceFamilySpec:
    """Resolve only a compiled-in reviewed importer family."""
    if importer_id == "label":
        label_model = importlib.import_module("drug_snapshot_runtime.label").Label
        return ReferenceFamilySpec("label", (label_model,))
    specs_by_id = archive_override("_SPECS", _SPECS)
    identifier_re = archive_override("_IDENTIFIER", _IDENTIFIER)
    try:
        spec = specs_by_id[importer_id]
    except (KeyError, TypeError) as error:
        raise ReferenceFamilyArchiveError("reference family importer is unsupported") from error
    if (
        not spec.model_types
        or len(set(spec.table_names)) != len(spec.table_names)
        or any(identifier_re.fullmatch(table_name) is None for table_name in spec.table_names)
    ):
        raise ReferenceFamilyArchiveError("reference family model declaration is invalid")
    if canonical:
        if importer_id != "mrf":
            raise ReferenceFamilyArchiveError("reference canonical model family is unsupported")
        canonical_model = archive_override("canonical_contribution_model", canonical_contribution_model)(importer_id)
        spec = replace(spec, model_types=(*spec.model_types, canonical_model))
    return spec


def reference_family_stage_schema(dataset_id: UUID) -> str:
    """Derive the only admitted local stage namespace from a UUID owner."""
    if not isinstance(dataset_id, UUID):
        raise ReferenceFamilyArchiveError("reference family stage requires a UUID dataset_id")
    return _STAGE_PREFIX + dataset_id.hex


def reference_family_predecessor_schema(dataset_id: UUID) -> str:
    """Derive a collision-free retained namespace from the new UUID owner."""
    if not isinstance(dataset_id, UUID):
        raise ReferenceFamilyArchiveError("reference family predecessor requires a UUID dataset_id")
    return _PREDECESSOR_PREFIX + dataset_id.hex
