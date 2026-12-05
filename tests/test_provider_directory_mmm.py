import json
from pathlib import Path

from process import provider_directory_mmm as mmm
from process import provider_directory_source_selection as selection

SUPPLEMENTAL_PATH = Path(__file__).parents[1] / "specs/provider_directory_supplemental_sources.json"


def test_mmm_bases_use_checkpoints_full_pages_and_gzip():
    metadata_by_base = {row["api_base"]: row.get("metadata_json") for row in json.loads(SUPPLEMENTAL_PATH.read_text())}

    for api_base in mmm.API_BASES:
        assert api_base in selection.BCBS_CHECKPOINT_API_BASES
        assert metadata_by_base[api_base]["provider_directory_pagination_same_collection"] is True
        assert metadata_by_base[api_base]["provider_directory_pagination_gzip"] is True
