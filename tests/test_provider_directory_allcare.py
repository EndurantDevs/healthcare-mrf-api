# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
import asyncio
import importlib
import types
import urllib.parse

import pytest

from process import provider_directory_allcare as allcare

fhir = importlib.import_module("process.provider_directory_fhir")


def _role(resource_id, specialty, network="Organization/example-ntwk"):
    return {
        "resourceType": "PractitionerRole",
        "id": resource_id,
        "meta": {"lastUpdated": "2026-01-01T00:00:00Z"},
        "organization": {"reference": "Organization/1"},
        "specialty": [{"coding": [{"code": specialty}]}],
        "extension": [{"url": "network-reference", "valueReference": {"reference": network}}],
    }


def _collection_directory(collection_rows, page_cap=1000):
    """Serve one offset-paged collection the way the upstream does, capping each page."""
    request_urls = []

    def page(url):
        query_by_name = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        offset, count = int(query_by_name.get("_offset", ["0"])[0]), min(int(query_by_name["_count"][0]), page_cap)
        bundle_by_field = {
            "resourceType": "Bundle",
            "entry": [{"resource": row} for row in collection_rows[offset : offset + count]],
        }
        next_offset = offset + count
        bundle_by_field["link"] = (
            [{"relation": "next", "url": f"{allcare.API_BASE}/PractitionerRole?_count={count}&_offset={next_offset}"}]
            if next_offset < len(collection_rows)
            else []
        )
        return bundle_by_field

    async def fetch(_source_record, url, *, timeout):
        request_urls.append(url)
        return 200, page(url), None, 1

    directory = types.SimpleNamespace(
        _canonical_base=fhir._canonical_base,
        _bundle_entries=fhir._bundle_entries,
        _next_link=fhir._next_link,
        _url_with_replaced_query_item=fhir._url_with_replaced_query_item,
        _fetch_source_json=fetch,
    )
    return directory, page, request_urls


def _scan(collection_rows, page_count):
    directory, page, request_urls = _collection_directory(collection_rows)
    source_by_field = {"api_base": allcare.API_BASE}
    url, resources = f"{allcare.API_BASE}/PractitionerRole?_count={page_count}", []
    while url:
        bundle_by_field = page(url)
        entries = asyncio.run(allcare.page_entries(directory, source_by_field, bundle_by_field, url))
        resources += [entry["resource"] for entry in entries]
        url = fhir._next_link(bundle_by_field)
    return resources, request_urls


def test_merge_resources_unions_list_fields_only():
    merged_by_field = allcare.merge_resources(_role("r1", "A"), _role("r1", "B"))
    assert [item["coding"][0]["code"] for item in merged_by_field["specialty"]] == ["A", "B"]
    conflicting_by_field = {**_role("r1", "A"), "active": False}
    assert allcare.merge_resources(conflicting_by_field, {**_role("r1", "A"), "active": True}) is None
    newer_by_field = {**_role("r1", "B"), "meta": {"lastUpdated": "2026-02-01T00:00:00Z"}}
    assert allcare.merge_resources(_role("r1", "A"), newer_by_field)["meta"] == newer_by_field["meta"]
    other_source_by_field = {**_role("r1", "B"), "meta": {"lastUpdated": "2026-01-01T00:00:00Z", "source": "other"}}
    assert allcare.merge_resources(_role("r1", "A"), other_source_by_field) is None


def test_merge_resources_keeps_the_chronologically_newer_meta():
    """The later instant wins even when its UTC offset makes its text sort earlier."""

    def merged_last_updated(first_text, second_text):
        first_by_field = {**_role("r1", "A"), "meta": {"lastUpdated": first_text}}
        second_by_field = {**_role("r1", "B"), "meta": {"lastUpdated": second_text}}
        return allcare.merge_resources(first_by_field, second_by_field)["meta"]["lastUpdated"]

    first_text = "2026-02-01T00:30:00+00:00"
    assert merged_last_updated(first_text, "2026-01-31T23:45:00-05:00") == "2026-01-31T23:45:00-05:00"
    assert merged_last_updated(first_text, "2026-01-31T23:45:00+00:00") == first_text
    assert merged_last_updated(first_text, "not-an-instant") == first_text


@pytest.mark.parametrize("page_count", [1, 2, 3, 4, 10])
def test_page_entries_merge_repeats_inside_and_across_page_edges(page_count):
    collection_rows = [_role("r0", "A"), _role("r1", "A"), _role("r1", "B"), _role("r2", "A"), _role("r3", "C")]
    collection_rows += [_role("r3", "D"), _role("r4", "A")]
    resources, _ = _scan(collection_rows, page_count)

    assert [resource["id"] for resource in resources] == ["r0", "r1", "r2", "r3", "r4"]
    specialties_by_id = {
        resource["id"]: [item["coding"][0]["code"] for item in resource["specialty"]] for resource in resources
    }
    assert specialties_by_id["r1"] == ["A", "B"]
    assert specialties_by_id["r3"] == ["C", "D"]


@pytest.mark.parametrize("page_count", [1, 2])
def test_page_entries_fail_closed_on_longer_repeat_run_across_page_edge(page_count):
    collection_rows = [_role("r0", "A"), _role("r1", "A"), _role("r1", "B"), _role("r1", "C"), _role("r2", "A")]
    with pytest.raises(RuntimeError, match=allcare.EDGE_REPEAT_RUN_ERROR):
        _scan(collection_rows, page_count)


def test_page_entries_keep_unmergeable_repeat_for_conflict_check():
    entries = [{"resource": _role("r1", "A")}, {"resource": {**_role("r1", "B"), "active": False}}]
    assert len(allcare.merge_duplicate_entries(entries)) == 2


def test_page_entries_fail_closed_when_edge_row_is_unreadable():
    directory, page, _ = _collection_directory([_role("r0", "A"), _role("r1", "A"), _role("r2", "A")])

    async def failing_fetch(_source_record, _url, *, timeout):
        return 503, None, "http_503", 1

    directory._fetch_source_json = failing_fetch
    url = f"{allcare.API_BASE}/PractitionerRole?_count=2"
    with pytest.raises(RuntimeError, match=allcare.EDGE_FETCH_FAILED_ERROR):
        asyncio.run(allcare.page_entries(directory, {"api_base": allcare.API_BASE}, page(url), url))


@pytest.mark.asyncio
async def test_resource_scan_stores_each_repeated_role_once(monkeypatch):
    collection_rows = [_role("r0", "A"), _role("r1", "A"), _role("r1", "B"), _role("r2", "A"), _role("r2", "B")]
    directory, _page, request_urls = _collection_directory(collection_rows, page_cap=2)
    monkeypatch.setattr(fhir, "_fetch_source_json", directory._fetch_source_json)
    stored_rows = []

    async def store(_model, resource_rows):
        stored_rows.extend(resource_rows)
        return len(resource_rows)

    fetch_result = await fhir._fetch_resource_rows(
        {"source_id": allcare.SOURCE_ID, "api_base": allcare.API_BASE},
        "PractitionerRole",
        per_resource_limit=0,
        page_limit=0,
        page_count=2,
        timeout=3,
        run_id=None,
        row_batch_handler=store,
    )

    assert fetch_result.complete is True
    assert sorted(row["resource_id"] for row in stored_rows) == ["r0", "r1", "r2"]
    assert request_urls[0] == f"{allcare.API_BASE}/PractitionerRole?_count={allcare.PAGE_COUNT}"
