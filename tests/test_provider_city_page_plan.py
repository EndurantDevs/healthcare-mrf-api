# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Network list pages read the search projection only for the filters its indexes can answer."""

from types import SimpleNamespace

from api import network_compact_address, provider_list_sql

PROBE = "JOIN LATERAL (SELECT 1) AS provider_taxonomy_match ON TRUE"
GROUPED = "CROSS JOIN (SELECT ARRAY_AGG(code) AS codes FROM mrf.nucc_taxonomy) AS q " + PROBE
TYPE = "c.type IN ('primary', 'practice')"
CITY_CLAUSES = [TYPE, "city_name = :city", "state_name = :state"]


def _plan(monkeypatch, taxonomy_page, clauses, *, searches=("city",), **filters_by_name):
    relation = object()
    layout = SimpleNamespace(
        city_search=relation if "city" in searches else None,
        network_search=relation if "network" in searches else None,
    )
    manifest = SimpleNamespace(supports_location_lookup=True, compact_layout=layout)
    scope = SimpleNamespace(is_compact_network_selection=True, network_ids=(7,), manifest=manifest)
    monkeypatch.setattr(provider_list_sql, "scoped_address_relation_sql", lambda *_args, **_options: "indexed")
    monkeypatch.setattr(
        network_compact_address, "compact_city_page", lambda *parts: (None, f"CITY {parts[2]} {parts[3]}", "FALSE")
    )
    monkeypatch.setattr(
        network_compact_address,
        "compact_network_search_page",
        lambda *parts: ("search_keys AS (SELECT 1)", f"SEARCH {' AND '.join(parts[2])} {parts[3]}", "NOT small"),
    )
    return provider_list_sql._provider_plain_network_page(
        scope, filters_by_name, clauses, "mrf", 51, is_plain=True, taxonomy_page=taxonomy_page
    )


def test_city_page_keeps_taxonomy_probe(monkeypatch):
    keys, fallback, wrap_page, hydration = _plan(
        monkeypatch, (PROBE, None), CITY_CLAUSES, city="EXAMPLE CITY", state="AA"
    )

    assert (keys, fallback, hydration) == (None, "FALSE", "indexed as c")
    assert wrap_page("GENERIC") == f"(CITY {TYPE} {PROBE}) UNION ALL (GENERIC)"


def test_unsupported_taxonomy_page_stays_generic(monkeypatch):
    city_by_name = {"city": "EXAMPLE CITY", "state": "AA"}

    assert _plan(monkeypatch, (GROUPED, None), CITY_CLAUSES, **city_by_name) is None
    assert _plan(monkeypatch, (PROBE, None), CITY_CLAUSES, searches=(), **city_by_name) is None
    assert _plan(monkeypatch, (PROBE, None), [TYPE, "state_name = :state"], state="AA") is None


def test_small_selection_reads_network_search(monkeypatch):
    clauses = ["c.taxonomy_array && q.int_codes", TYPE]
    keys, fallback, wrap_page, hydration = _plan(
        monkeypatch, (GROUPED, "prior_keys AS (SELECT 2)"), clauses, searches=("network",)
    )

    # A plan chosen earlier keeps its key relations for selections too large to read whole.
    assert keys == "prior_keys AS (SELECT 2),\nsearch_keys AS (SELECT 1)" and fallback == "NOT small"
    assert wrap_page("GENERIC") == f"(SEARCH {' AND '.join(clauses)} {GROUPED}) UNION ALL (GENERIC)"
    assert hydration == f"indexed as c {GROUPED}"
    state_page = _plan(monkeypatch, (PROBE, None), [TYPE, "state_name = :state"], searches=("network",), state="AA")
    assert state_page[0] == "search_keys AS (SELECT 1)"


def test_other_filters_skip_network_search(monkeypatch):
    with_search_by_name = {"searches": ("network",)}

    assert (
        _plan(monkeypatch, (PROBE, None), [TYPE, "plans_network_array && :plan_network_array"], **with_search_by_name)
        is None
    )
    assert (
        _plan(monkeypatch, (PROBE, None), CITY_CLAUSES, city="EXAMPLE CITY", state="AA", **with_search_by_name) is None
    )
    assert _plan(monkeypatch, (PROBE, None), [TYPE, "zip5 = :zip"], zip_code="00001", **with_search_by_name) is None
    assert _plan(monkeypatch, (GROUPED, None), ["c.taxonomy_array && q.int_codes", TYPE]) is None


def test_unfiltered_and_single_code_pages_combine_small_search_and_large_prefix(monkeypatch):
    monkeypatch.setattr(
        network_compact_address,
        "compact_npi_page",
        lambda _layout, _ids, addr_type, full_page, *, gate=None: f"NPI_PREFIX({addr_type}|{gate}|{full_page})",
    )
    monkeypatch.setattr(
        network_compact_address,
        "compact_taxonomy_npi_page",
        lambda _layout, _ids, clauses, placeholder, _join, full_page, *, primary_only=False, gate=None: (
            f"TAX_PREFIX({placeholder}|{primary_only}|{gate}|{' & '.join(clauses)}|{full_page})"
        ),
    )

    keys, fallback, wrap_page, hydration = _plan(monkeypatch, ("", None), [TYPE], searches=("network",))
    assert (keys, fallback, hydration) == ("search_keys AS (SELECT 1)", "NOT small", "indexed as c")
    assert wrap_page("GENERIC") == f"(SEARCH {TYPE} ) UNION ALL (NPI_PREFIX({TYPE}|NOT small|GENERIC))"

    tax_keys, tax_fallback, tax_wrap, tax_hydration = _plan(
        monkeypatch,
        (PROBE, None, ":page_provider_taxonomy_code_0"),
        [TYPE, "state_name = :state"],
        searches=("network",),
        state="AA",
    )
    assert (tax_keys, tax_fallback, tax_hydration) == (
        "search_keys AS (SELECT 1)",
        "NOT small",
        f"indexed as c {PROBE}",
    )
    assert tax_wrap("GENERIC") == (
        f"(SEARCH {TYPE} AND state_name = :state {PROBE}) UNION ALL "
        f"(TAX_PREFIX(:page_provider_taxonomy_code_0|False|NOT small|{TYPE} & state_name = :state|GENERIC))"
    )


def test_network_count_plan_prefers_stats_for_single_network_and_projection_otherwise(monkeypatch):
    """Single-network counts read network_stats; multi-network reads network_geo_search."""
    layout = SimpleNamespace(network_stats_schema="stats_schema", network_search=object(), city_search=None)
    single_scope = SimpleNamespace(
        is_compact_network_selection=True, network_ids=(42,), manifest=SimpleNamespace(compact_layout=layout)
    )
    multi_scope = SimpleNamespace(
        is_compact_network_selection=True, network_ids=(7, 42), manifest=SimpleNamespace(compact_layout=layout)
    )
    monkeypatch.setattr(
        network_compact_address,
        "compact_network_stats_count_sql",
        lambda _layout, ids, *, state=None, taxonomy_code_placeholder=None, primary_only=False: (
            f"STATS({ids}|{state}|{taxonomy_code_placeholder}|{primary_only})" if len(ids) == 1 else None
        ),
    )
    monkeypatch.setattr(
        network_compact_address, "compact_network_count_relation", lambda _layout, ids: f"GEO_COUNT({ids})"
    )
    cases = (
        (
            single_scope,
            {"state": "CA", "primary_only": True},
            0,
            False,
            ("STATS((42,)|CA|None|True)", "mrf.entity_address_unified", {"state": "CA", "_stats_network_id": 42}),
        ),
        (
            single_scope,
            {"state": "TX", "codes": ["207q00000x"], "primary_only": True},
            1,
            False,
            (
                "STATS((42,)|TX|:_stats_taxonomy_code|True)",
                "mrf.entity_address_unified",
                {"state": "TX", "_stats_network_id": 42, "_stats_taxonomy_code": "207Q00000X"},
            ),
        ),
        (multi_scope, {"state": "CA", "primary_only": True}, 0, False, (None, "GEO_COUNT((7, 42))", {})),
        (single_scope, {"state": "CA", "primary_only": True}, 0, True, (None, "mrf.entity_address_unified", {})),
    )
    for scope, filters_by_name, tax_count, has_extra, expected in cases:
        count_plan = provider_list_sql._provider_network_count_plan(
            scope,
            "mrf.entity_address_unified",
            filters_by_name,
            [TYPE, "state_name = :state"],
            taxonomy_filter_count=tax_count,
            has_extra_scope=has_extra,
        )
        assert count_plan == expected
