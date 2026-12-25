# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parity, tamper-resistance, and bounded-revalidation tests for source inventory canonicalization."""

import hashlib
import json
from collections import OrderedDict
from dataclasses import FrozenInstanceError, asdict, replace
from uuid import UUID

import pytest

from process import (
    network_fhir_typed_capture as typed_capture,
)
from process import (
    registry_source_inventory_contract as contract,
)
from process import (
    registry_source_inventory_preparation as preparation,
)
from process import (
    registry_source_inventory_store as store,
)
from process import (
    registry_source_recipe_store as recipe_store,
)
from process.network_fhir_typed_capture import TypedGraphAnchor
from process.network_fhir_typed_contract import TypedFHIRGraphError
from process.network_fhir_typed_recipe import PinnedTypedFHIRMembershipSource
from process.registry_fhir_catalog_sources import FHIRCatalogSourceError
from tests.registry_source_recipe_support import _example
from tests.test_registry_fhir_catalog_sources import descriptor as catalog_descriptor
from tests.test_registry_ptg_office_membership_recipe import _recipe as _ptg_recipe
from tests.test_registry_source_recipe_store_postgres import _cms_custody_recipe, _cms_epoch_recipe
from tests.test_registry_typed_source_recipe import _metadata, _typed_v4_document
from tests.test_registry_typed_source_recipe import _recipe as _typed_recipe


class _SubStr(str):
    pass


class _SubInt(int):
    pass


class _SubList(list):
    pass


class _LieStr(str):
    def __eq__(self, other):
        return True

    def __hash__(self):
        return super().__hash__()


def test_prepare_source_inventory_bounds_revalidation_and_matches_cold_decode(monkeypatch):
    recipes = tuple(_typed_recipe(capture_id=10 + idx) for idx in range(5))
    contributions, derivations = zip(*(_metadata(recipe) for recipe in recipes), strict=True)
    counts_by_hook = {"capture": 0, "entry": 0, "decode": 0}

    orig_validate_capture = typed_capture.validate_typed_capture
    orig_validate_entry = contract._validate_entry_identity
    orig_decode = recipe_store.decode_registry_source_recipes

    def count_capture(document):
        counts_by_hook["capture"] += 1
        return orig_validate_capture(document)

    def count_entry(entry):
        counts_by_hook["entry"] += 1
        return orig_validate_entry(entry)

    def count_decode(value):
        counts_by_hook["decode"] += 1
        return orig_decode(value)

    monkeypatch.setattr(typed_capture, "validate_typed_capture", count_capture)
    monkeypatch.setattr(contract, "_validate_entry_identity", count_entry)
    monkeypatch.setattr(store, "decode_registry_source_recipes", count_decode)

    ref, entries = preparation.prepare_source_inventory(recipes, contributions, derivations)
    assert counts_by_hook["entry"] == len(recipes)
    assert counts_by_hook["capture"] == len(recipes)

    inventory_rows = [store.source_inventory_record(entry) for entry in entries]
    transfer_bytes = [store.source_inventory_record_bytes(entry) for entry in entries]
    assert counts_by_hook["decode"] == 0

    cold_entries = tuple(
        contract.SourceInventoryEntry(
            entry.ordinal,
            entry.recipe_json,
            entry.contribution_json,
            entry.office_derivation_json,
        )
        for entry in entries
    )
    assert contract.source_inventory_root(cold_entries) == ref.root
    for entry, cold_entry, fast_row, fast_bytes in zip(
        entries, cold_entries, inventory_rows, transfer_bytes, strict=True
    ):
        assert contract.encode_source_inventory_entry(entry) == contract.encode_source_inventory_entry(cold_entry)
        assert fast_row == store.source_inventory_record(cold_entry)
        assert fast_bytes == store.source_inventory_record_bytes(cold_entry)
        assert asdict(entry) == asdict(cold_entry)
        assert entry == cold_entry and hash(entry) == hash(cold_entry)
        with pytest.raises(FrozenInstanceError):
            entry.ordinal = 99

    digest_hex = recipe_store._source_inventory_recipe_digest(recipes).hexdigest()
    assert digest_hex == ref.root.recipes_sha256


def test_source_inventory_record_falls_back_and_caches_when_fields_missing():
    recipe = _typed_recipe(capture_id=21)
    entry = contract.make_source_inventory_entry(1, recipe)
    expected = store.source_inventory_record(entry)
    entry.__dict__.pop("_validated_record_fields", None)
    assert store.source_inventory_record(entry) == expected
    assert entry.__dict__.get("_validated_record_fields") is not None


def test_typed_recipe_fast_path_detects_every_inplace_mutation():
    """Verify in-place mutations of capture, catalog, and anchor fields invalidate cached validation."""
    recipe = _typed_recipe(capture_id=31)
    pin = recipe.source_pin
    bad_count_recipe = _typed_recipe(capture_id=32)
    bad_count_recipe.source_pin.capture["graph"]["counts"]["pair_rows"] = 999
    with pytest.raises(TypedFHIRGraphError):
        bad_count_recipe.source_pin.__post_init__()
    with pytest.raises(recipe_store.RegistrySourceRecipeError):
        recipe_store.canonical_registry_source_recipes((bad_count_recipe,))
    bad_obj_recipe = _typed_recipe(capture_id=33)
    bad_obj_recipe.source_pin.capture["unexpected"] = object()
    with pytest.raises(TypedFHIRGraphError):
        bad_obj_recipe.source_pin.__post_init__()
    bad_nan_recipe = _typed_recipe(capture_id=34)
    bad_nan_recipe.source_pin.capture["graph"]["counts"]["pair_rows"] = float("nan")
    with pytest.raises(TypedFHIRGraphError):
        bad_nan_recipe.source_pin.__post_init__()
    bad_cycle_recipe = _typed_recipe(capture_id=39)
    bad_cycle_recipe.source_pin.capture["cycle"] = bad_cycle_recipe.source_pin.capture
    with pytest.raises(TypedFHIRGraphError):
        bad_cycle_recipe.source_pin.__post_init__()
    bad_catalog_recipe = _typed_recipe(capture_id=35)
    bad_catalog_recipe.source_pin.catalog_descriptor["source_aliases"].append("tampered-alias")
    with pytest.raises(FHIRCatalogSourceError):
        bad_catalog_recipe.source_pin.__post_init__()
    with pytest.raises(recipe_store.RegistrySourceRecipeError):
        recipe_store.canonical_registry_source_recipes((bad_catalog_recipe,))
    bad_gen_recipe = _typed_recipe(capture_id=36)
    bad_gen_recipe.source_pin.capture["catalog_descriptor"]["endpoint_id"] = "tampered-endpoint"
    with pytest.raises(ValueError):
        _ = bad_gen_recipe.source_pin.catalog_generation
    bad_anchor_recipe = _typed_recipe(capture_id=37)
    object.__setattr__(
        bad_anchor_recipe.source_pin, "anchor", TypedGraphAnchor(str(UUID(int=999)), pin.anchor.observed_at)
    )
    with pytest.raises(TypedFHIRGraphError):
        bad_anchor_recipe.source_pin.__post_init__()
    mutated_anchor_recipe = _typed_recipe(capture_id=38)
    object.__setattr__(mutated_anchor_recipe.source_pin.anchor, "capture_id", "not-a-uuid")
    with pytest.raises(ValueError):
        mutated_anchor_recipe.source_pin.__post_init__()
    with pytest.raises(recipe_store.RegistrySourceRecipeError):
        recipe_store.canonical_registry_source_recipes((mutated_anchor_recipe,))
    tampered_catalog_by_field = json.loads(json.dumps(pin.catalog_descriptor))
    tampered_catalog_by_field["complete"] = 1
    with pytest.raises(ValueError):
        PinnedTypedFHIRMembershipSource(pin.capture, pin.anchor, tampered_catalog_by_field)


def test_typed_recipe_fast_path_rejects_subclass_and_tuple_coercions():
    recipe = _typed_recipe(capture_id=71)
    pin = recipe.source_pin

    # Fresh construction with OrderedDict in catalog_descriptor must fail identically to baseline
    ordered_catalog_by_field = json.loads(json.dumps(pin.catalog_descriptor))
    ordered_catalog_by_field["native_read_profile"] = OrderedDict(ordered_catalog_by_field["native_read_profile"])
    with pytest.raises(FHIRCatalogSourceError):
        PinnedTypedFHIRMembershipSource(pin.capture, pin.anchor, ordered_catalog_by_field)

    # In-place tuple / SubList / SubStr mutations bypass the fast path and re-normalize to plain JSON types
    tuple_recipe = _typed_recipe(capture_id=72)
    tuple_recipe.source_pin.catalog_descriptor["source_aliases"] = tuple(
        tuple_recipe.source_pin.catalog_descriptor["source_aliases"]
    )
    tuple_recipe.source_pin.__post_init__()
    assert type(tuple_recipe.source_pin.catalog_descriptor["source_aliases"]) is list

    sub_recipe = _typed_recipe(capture_id=73)
    sub_recipe.source_pin.capture["descriptor_version"] = _SubInt(6)
    with pytest.raises(TypedFHIRGraphError):
        sub_recipe.source_pin.__post_init__()

    sublist_recipe = _typed_recipe(capture_id=74)
    sublist_recipe.source_pin.catalog_descriptor["source_aliases"] = _SubList(
        [_SubStr(alias) for alias in sublist_recipe.source_pin.catalog_descriptor["source_aliases"]]
    )
    sublist_recipe.source_pin.__post_init__()
    aliases = sublist_recipe.source_pin.catalog_descriptor["source_aliases"]
    assert type(aliases) is list and all(type(alias) is str for alias in aliases)

    gen_ordered_recipe = _typed_recipe(capture_id=75)
    gen_ordered_recipe.source_pin.capture["catalog_descriptor"]["native_read_profile"] = OrderedDict(
        gen_ordered_recipe.source_pin.capture["catalog_descriptor"]["native_read_profile"]
    )
    with pytest.raises(FHIRCatalogSourceError):
        _ = gen_ordered_recipe.source_pin.catalog_generation

    # Mutated binding_coordinates with lying str subclass must be rejected
    coord_recipe = _typed_recipe(capture_id=76)
    object.__setattr__(coord_recipe.binding_coordinates, "source_id", _LieStr("evil\x00source"))
    with pytest.raises(recipe_store.RegistrySourceRecipeError):
        recipe_store.canonical_registry_source_recipes((coord_recipe,))


def test_preparation_isolates_caller_recipe_and_preserves_non_ascii_utf8():
    recipe = _typed_recipe(capture_id=41)
    contribution, derivation = _metadata(recipe)
    non_ascii_derivation_by_field = json.loads(json.dumps(derivation))
    non_ascii_derivation_by_field["address_source"]["generation_id"] = "gen-é-2026"

    prep = preparation.SourceInventoryPreparation((recipe,))
    recipe.source_pin.capture["graph"]["counts"]["pair_rows"] = 999
    assert prep.recipes[0].source_pin.capture["graph"]["counts"]["pair_rows"] == 1
    prep.add_contribution(contribution)
    prep.add_derivation(non_ascii_derivation_by_field)
    ref, entries = prep.finish()
    assert ref.root.entry_count == 1 and len(entries) == 1
    assert "gen-é-2026" in entries[0].office_derivation_json
    assert "\\u00e9" not in entries[0].office_derivation_json

    # Cold decode and store round-trip must succeed and match exact entry bytes
    reloaded = store.source_inventory_entry(
        {
            "ordinal": entries[0].ordinal,
            "recipe_json": entries[0].recipe_json,
            "contribution_json": entries[0].contribution_json,
            "office_derivation_json": entries[0].office_derivation_json,
        }
    )
    assert reloaded == entries[0]
    assert contract.encode_source_inventory_entry(reloaded) == contract.encode_source_inventory_entry(entries[0])


def test_mixed_family_parity_and_in_memory_list_isolation():
    mixed = (_example(2), _cms_custody_recipe(), _cms_epoch_recipe(), _ptg_recipe(), _typed_recipe(capture_id=51))
    canonical = recipe_store.canonical_registry_source_recipes(mixed)
    decoded = recipe_store.decode_registry_source_recipes(canonical)
    assert recipe_store.canonical_registry_source_recipes(decoded) == canonical
    assert recipe_store.registry_source_recipes_sha256(canonical) == hashlib.sha256(canonical.encode()).hexdigest()

    # Record parity across all source families
    for idx, recipe in enumerate(decoded, 1):
        entry = contract.make_source_inventory_entry(idx, recipe)
        fast_row = store.source_inventory_record(entry)
        fast_bytes = store.source_inventory_record_bytes(entry)
        entry.__dict__.pop("_validated_record_fields", None)
        assert store.source_inventory_record(entry) == fast_row
        assert store.source_inventory_record_bytes(entry) == fast_bytes

    # In-memory list input must not alias caller dict into decoded PinnedFHIRMembershipSource
    raw_fhir_docs = json.loads(recipe_store.canonical_registry_source_recipes((_example(3),)))
    (decoded_fhir,) = recipe_store.decode_registry_source_recipes(raw_fhir_docs)
    raw_fhir_docs[0]["source_pin"]["resource_relation"]["schema"] = "mutated_schema"
    assert decoded_fhir.source_pin.resource_relation["schema"] != "mutated_schema"

    with pytest.raises(recipe_store.RegistrySourceRecipeError):
        recipe_store.registry_source_recipes_sha256(" " + canonical)
    parsed = json.loads(canonical)
    with pytest.raises(recipe_store.RegistrySourceRecipeError):
        recipe_store.registry_source_recipes_sha256(json.dumps(list(reversed(parsed)), separators=(",", ":")))

    tables = catalog_descriptor()["tables"]
    tables["resource"]["name"] = "provider_directory_dataset_resource"
    v4_recipe = _typed_recipe(capture_id=52, tables=tables, descriptor_version=5)
    v4_doc = _typed_v4_document(v4_recipe)
    legacy_catalog_by_field = dict(v4_doc["source_pin"]["catalog_descriptor"])
    legacy_catalog_by_field["catalog_schema"] = legacy_catalog_by_field.pop("tables")["header"]["schema"]
    v4_doc["source_pin"]["catalog_descriptor"] = legacy_catalog_by_field
    v4_doc["source_pin"]["capture"]["catalog_descriptor"] = legacy_catalog_by_field
    v4_wire = json.dumps([v4_doc], sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    transport, (decoded_v4,) = recipe_store.decode_registry_source_recipe_transport(v4_wire)
    assert transport == v4_wire
    assert recipe_store.canonical_registry_source_recipes((decoded_v4,)) != v4_wire
    with pytest.raises(recipe_store.RegistrySourceRecipeError):
        recipe_store.registry_source_recipes_sha256(v4_wire)


def test_live_bounds_enforced_for_page_entries_and_receipt_sizes(monkeypatch):
    recipe = _typed_recipe(capture_id=61)
    contribution, derivation = _metadata(recipe)
    entry = contract.make_source_inventory_entry(1, recipe)
    encoded_len = len(contract.encode_source_inventory_entry(entry))
    monkeypatch.setattr(contract, "MAX_INVENTORY_PAGE_BYTES", encoded_len + 1)
    with pytest.raises(contract.RegistrySourceInventoryError, match="unsupported_bound"):
        contract.encode_source_inventory_entry(entry)
    with pytest.raises(contract.RegistrySourceInventoryError, match="unsupported_bound"):
        contract._validated_entry_copy(entry, ordinal=1)
    monkeypatch.setattr(contract, "MAX_INVENTORY_PAGE_BYTES", 1024 * 1024)
    monkeypatch.setattr(contract, "MAX_INVENTORY_ENTRIES", 1)
    with pytest.raises(contract.RegistrySourceInventoryError, match="unsupported_bound"):
        contract._validated_entry_copy(entry, ordinal=2)
    monkeypatch.setattr(contract, "MAX_INVENTORY_ENTRIES", 1000)

    # Non-entry and non-str metadata rejected
    with pytest.raises(contract.RegistrySourceInventoryError, match="registry_source_inventory_invalid"):
        contract._validated_entry_copy(object())
    with pytest.raises(contract.RegistrySourceInventoryError, match="registry_source_inventory_invalid"):
        contract._validated_entry_copy(entry, contribution_json=123)

    # Live contract.MAX_RECEIPT_BYTES / MAX_V3_RECEIPT_BYTES enforced with exact reason code
    prep_contrib = preparation.SourceInventoryPreparation((recipe,))
    monkeypatch.setattr(contract, "MAX_RECEIPT_BYTES", 10)
    with pytest.raises(contract.RegistrySourceInventoryError, match="^registry_source_inventory_invalid$"):
        prep_contrib.add_contribution(contribution)
    monkeypatch.setattr(contract, "MAX_RECEIPT_BYTES", 512 * 1024)

    prep_deriv = preparation.SourceInventoryPreparation((recipe,))
    prep_deriv.add_contribution(contribution)
    monkeypatch.setattr(contract, "MAX_V3_RECEIPT_BYTES", 10)
    with pytest.raises(contract.RegistrySourceInventoryError, match="^registry_source_inventory_invalid$"):
        prep_deriv.add_derivation(derivation)

    with pytest.raises(contract.RegistrySourceInventoryError):
        replace(entry, recipe_json="{}")
