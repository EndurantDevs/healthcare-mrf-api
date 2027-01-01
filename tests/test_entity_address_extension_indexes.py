# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Address index SQL must resolve extensions under the original Source search path."""

import importlib

import pytest

address = importlib.import_module("process.entity_address_unified")


@pytest.mark.parametrize(
    "name,elements",
    (
        ("canonical_network_ids", ("canonical_network_ids public.gin__int_ops",)),
        (
            "taxonomy_plans_network",
            ("taxonomy_array public.gin__int_ops", "plans_network_array public.gin__int_ops"),
        ),
        ("service_plans_network_array", ("plans_network_array public.gin__int_ops",)),
        (
            "serving_zip5_taxonomy",
            ("(COALESCE(zip5, LEFT(COALESCE(postal_code, ''), 5)))", "taxonomy_array public.gin__int_ops"),
        ),
        ("procedures_array", ("procedures_array public.gin__int_ops",)),
        ("medications_array", ("medications_array public.gin__int_ops",)),
        (
            "geo_idx",
            ("public.Geography(public.ST_MakePoint((long)::double precision, (lat)::double precision))",),
        ),
        (
            "geo_taxonomy",
            (
                "public.Geography(public.ST_MakePoint((long)::double precision, (lat)::double precision))",
                "taxonomy_array public.gist__intbig_ops(siglen=56)",
            ),
        ),
    ),
)
def test_stage_and_live_index_plans_resolve_exact_public_extensions(name, elements):
    """Keep predicates, index options and opclasses shared by both real builders."""
    indexes = address.EntityAddressUnified.__my_additional_indexes__
    index = next(entry for entry in indexes if entry["name"] == name)
    assert index["index_elements"] == elements
    staged_by_name = dict(
        address._stage_index_statements(
            address.EntityAddressUnified, "index_schema", indexes, {"complete_stage_indexes": True}
        )
    )
    live_statements, skipped = address._post_publish_index_plan("index_schema", "all", build_concurrently=False)
    assert not skipped
    live_by_name = dict(live_statements)
    for statement in (staged_by_name[name], live_by_name[name]):
        assert f"USING {index['using']} ({', '.join(elements)})" in statement
        if index.get("with"):
            assert f" WITH ({', '.join(index['with'])})" in statement
        if index.get("where"):
            assert statement.endswith(f" WHERE {index['where']};")


def test_primary_covering_index_is_prepared_before_publication():
    name = "geo_primary_bbox"
    indexes = address.EntityAddressUnified.__my_additional_indexes__
    staged_by_name = dict(
        address._stage_index_statements(
            address.EntityAddressUnified, "index_schema", indexes, {"complete_stage_indexes": True}
        )
    )
    live_statements, skipped_indexes = address._post_publish_index_plan("index_schema", "all", build_concurrently=True)
    assert "(lat, long) INCLUDE (npi) WHERE type = 'primary'" in staged_by_name[name]
    assert name not in dict(live_statements)
    assert not skipped_indexes


def test_spatial_stage_indexes_start_first():
    """The slowest builds must not wait for a free slot behind the short ones."""
    statements = address._stage_index_statements(
        address.EntityAddressUnified,
        "index_schema",
        address.EntityAddressUnified.__my_additional_indexes__,
        {"complete_stage_indexes": True},
    )
    assert {name for name, _statement in statements[:2]} == {"geo_idx", "geo_taxonomy"}


def test_service_scored_npi_index_includes_state_name():
    """Keep state_name in the covering INCLUDE list of service_scored_npi across all builders."""
    indexes = address.EntityAddressUnified.__my_additional_indexes__
    scored_index = next(entry for entry in indexes if entry["name"] == "service_scored_npi")
    assert scored_index["include"] == ("npi", "inferred_npi", "entity_type", "address_key", "state_name")

    staged_by_name = dict(
        address._stage_index_statements(
            address.EntityAddressUnified, "index_schema", indexes, {"complete_stage_indexes": True}
        )
    )
    serving_statements, skipped_indexes = address._post_publish_index_plan(
        "index_schema", "serving", build_concurrently=False
    )
    assert "entity_address_unified.service_scored_npi" not in skipped_indexes
    serving_by_name = dict(serving_statements)
    expected_include = "INCLUDE (npi, inferred_npi, entity_type, address_key, state_name)"
    assert expected_include in staged_by_name["service_scored_npi"]
    assert expected_include in serving_by_name["service_scored_npi"]
