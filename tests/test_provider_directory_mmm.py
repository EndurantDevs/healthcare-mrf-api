from types import SimpleNamespace

import pytest

from process import provider_directory_mmm as mmm
from process import provider_directory_source_selection as selection


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("api_base", "expected_gzip"),
    [
        (mmm.MEDICARE_ADVANTAGE_API_BASE, True),
        (mmm.MEDICAID_API_BASE, True),
        ("https://api.capitalbluecrossfhir.com/r4/public-ma", False),
    ],
)
async def test_same_collection_fetch_asks_gzip_only_for_mmm(api_base, expected_gzip):
    sent_options = []

    async def fetch(_session, url, **options):
        sent_options.append(options)
        return url

    directory = SimpleNamespace(
        _SOURCE_HTTP_PINNED_ANONYMOUS_SESSION=SimpleNamespace(get=object),
        _fetch_json_with_source_session=fetch,
        _canonical_base=lambda base: base,
    )
    next_url = f"{api_base}/PractitionerRole?_count=100&_after=abc%3D&_offset=100"

    assert await selection.fetch_same_collection(directory, {"api_base": api_base}, next_url, timeout=1) == next_url
    assert sent_options == [
        {"timeout": 1, "allow_redirects": False, "preserve_url_bytes": True, "allow_gzip": expected_gzip}
    ]


def test_mmm_bases_use_checkpoints_and_full_pages():
    directory = SimpleNamespace(_canonical_base=lambda base: base)

    for api_base in mmm.API_BASES:
        assert api_base in selection.BCBS_CHECKPOINT_API_BASES
        assert mmm.is_source(directory, {"canonical_api_base": api_base})
    assert not mmm.is_source(directory, {"api_base": "https://gateway.1up.health/v1/mcs/r4/public"})
