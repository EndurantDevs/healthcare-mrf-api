# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Closed typed recipe pins; serialization never establishes Source or office custody."""

import contextlib
import hashlib
import json
from dataclasses import dataclass

_EXACT_JSON_SCALARS = frozenset({str, int, float, bool})


def _is_strict_json_scalar(value):
    return value is None or type(value) in _EXACT_JSON_SCALARS


def _is_strict_json_object(value):
    if type(value) is not dict:
        return False
    pending_values = [value]
    seen_ids = set()
    while pending_values:
        current = pending_values.pop()
        current_id = id(current)
        if current_id in seen_ids:
            return False
        seen_ids.add(current_id)
        if type(current) is dict:
            if any(type(key) is not str for key in current):
                return False
            pending_values.extend(item for item in current.values() if not _is_strict_json_scalar(item))
        elif type(current) is list:
            pending_values.extend(item for item in current if not _is_strict_json_scalar(item))
        else:
            return False
    return True


def _has_validated_wire(pin, canonical, anchor_type):
    cached = pin.__dict__.get("_validated_wire")
    if (
        cached is None
        or type(pin.anchor) is not anchor_type
        or type(pin.anchor.capture_id) is not str
        or type(pin.anchor.observed_at) is not str
        or (pin.anchor.capture_id, pin.anchor.observed_at) != cached[1]
        or not _is_strict_json_object(pin.capture)
        or not _is_strict_json_object(pin.catalog_descriptor)
    ):
        return False
    with contextlib.suppress(TypeError, ValueError, RecursionError):
        return canonical(pin.capture) == cached[0] and canonical(pin.catalog_descriptor) == cached[2]
    return False


def _validated_catalog_for_capture(catalog_descriptor, capture_catalog, canonical, validate_catalog):
    capture_catalog_json = canonical(capture_catalog)
    if _is_strict_json_object(catalog_descriptor):
        with contextlib.suppress(TypeError, ValueError, RecursionError):
            if canonical(catalog_descriptor) == capture_catalog_json:
                return json.loads(capture_catalog_json), capture_catalog_json
    catalog = validate_catalog(catalog_descriptor)
    if catalog != capture_catalog:
        from process.network_fhir_typed_contract import require

        require(False, "recipe_catalog")
    return catalog, canonical(catalog)


def _require_catalog_matches_origin(catalog, origin, require, is_delta_positive):
    coordinates = catalog["coordinates"]
    require(
        catalog["profile"] == "published_normalized" and (catalog["complete"] is True or is_delta_positive(catalog)),
        "recipe_catalog",
    )
    require(
        (
            coordinates["dataset_schema"],
            coordinates["dataset_id"],
            catalog["endpoint_id"],
            catalog["dataset_sha256"],
            catalog["tables"]["resource"],
            catalog["tables"]["header"],
            catalog["source_uri"],
            tuple(catalog["source_aliases"]),
        )
        == (
            origin.schema_name,
            origin.dataset_id,
            origin.endpoint_id,
            origin.dataset_sha256,
            origin.resource_relation,
            origin.header_relation,
            origin.source_uri,
            origin.source_aliases,
        )
        and coordinates["source_id"] == origin.source_id,
        "recipe_catalog",
    )


@dataclass(frozen=True)
class PinnedTypedFHIRMembershipSource:
    capture: dict
    anchor: object
    catalog_descriptor: dict

    def __post_init__(self):
        """Validate closed capture, anchor, and catalog scope, retaining immutable canonical wire digests."""
        from process.network_fhir_source_witness_contract import canonical, source_origin
        from process.network_fhir_typed_capture import TypedGraphAnchor, validate_typed_capture
        from process.network_fhir_typed_contract import require
        from process.registry_fhir_catalog_sources import (
            is_delta_positive_catalog_descriptor,
            validate_fhir_catalog_source_descriptor,
        )

        if _has_validated_wire(self, canonical, TypedGraphAnchor):
            return
        capture = validate_typed_capture(self.capture)
        require(type(self.anchor) is TypedGraphAnchor, "recipe_anchor")
        self.anchor.__post_init__()
        require(
            (capture["capture_id"], capture["observed_at"]) == (self.anchor.capture_id, self.anchor.observed_at),
            "recipe_anchor",
        )
        catalog, catalog_json = _validated_catalog_for_capture(
            self.catalog_descriptor,
            capture["catalog_descriptor"],
            canonical,
            validate_fhir_catalog_source_descriptor,
        )
        _require_catalog_matches_origin(
            catalog, source_origin(capture["graph"]["origin"]), require, is_delta_positive_catalog_descriptor
        )
        capture_json = canonical(capture)
        catalog_generation = (
            capture["catalog_generation"]
            if capture["descriptor_version"] == 4
            else hashlib.sha256(catalog_json.encode()).hexdigest()
        )
        anchor_values = (self.anchor.capture_id, self.anchor.observed_at)
        object.__setattr__(self, "capture", json.loads(capture_json))
        object.__setattr__(self, "catalog_descriptor", json.loads(catalog_json))
        object.__setattr__(self, "_validated_wire", (capture_json, anchor_values, catalog_json, catalog_generation))

    @property
    def generation_id(self):
        """Return the retained capture hash without changing its historical encoding."""
        return self.capture["capture_sha256"]

    @property
    def catalog_generation(self):
        """Return the original logical catalog generation selected by this recipe."""
        cached = self.__dict__.get("_validated_wire")
        if cached is not None and _is_strict_json_object(self.capture):
            from process.network_fhir_source_witness_contract import canonical

            with contextlib.suppress(TypeError, ValueError, RecursionError):
                if canonical(self.capture) == cached[0]:
                    return cached[3]
        from process.network_fhir_typed_capture import typed_capture_catalog_generation

        return typed_capture_catalog_generation(self.capture)


@dataclass(frozen=True)
class TypedFHIRRecipeReference:
    """Small transport coordinates; only native hydration can produce a membership recipe."""

    capture_id: str
    observed_at: str
    capture_sha256: str
    catalog_generation: str

    def __post_init__(self):
        from process.network_fhir_typed_capture import TypedGraphAnchor
        from process.registry_source_office_summary_v3 import _sha

        TypedGraphAnchor(self.capture_id, self.observed_at)
        _sha(self.capture_sha256)
        _sha(self.catalog_generation)

    async def resolve(self, connection, runtime):
        """Hydrate the exact sealed capture and catalog through the configured runtime."""
        from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
        from process.network_fhir_typed_capture import TypedGraphAnchor, resolve_typed_graph_capture_reference
        from process.registry_source_recipe_composition import SourceWitnessRuntime
        from process.registry_source_recipe_store import RegistrySourceMembershipRecipe

        if type(runtime) is not SourceWitnessRuntime:
            raise ValueError("registry_source_typed_runtime_unavailable")
        self.__post_init__()
        runtime.__post_init__()
        anchor = TypedGraphAnchor(self.capture_id, self.observed_at)
        capture = await resolve_typed_graph_capture_reference(
            connection,
            expected_anchor=anchor,
            capture_sha256=self.capture_sha256,
            catalog_generation=self.catalog_generation,
        )
        pin = PinnedTypedFHIRMembershipSource(capture, anchor, capture["catalog_descriptor"])
        return RegistrySourceMembershipRecipe(
            pin, RegistryNetworkSourceCoordinates(**pin.catalog_descriptor["coordinates"])
        )
