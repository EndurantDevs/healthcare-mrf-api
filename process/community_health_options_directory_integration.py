# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Import the qualified 2026 SHOP capture through the shared directory candidate writer."""

from functools import partial

from process import community_health_options_directory_capture as capture
from process import provider_directory_locator_integration as shared
from process import provider_directory_publisher_shards as publisher

SOURCE_ID = capture.SOURCE_ID
OWNER_ID = capture.OWNER_ID
ENTRY_ID = capture.ENTRY_ID
TRANSPORT = capture.TRANSPORT
ADAPTER_ID = capture.ADAPTER_ID
ENDPOINT_SCOPE = capture.ENDPOINT_SCOPE
ORG_NAME = capture.ORG_NAME
RESOURCE_TYPES = capture.RESOURCE_TYPES
REQUIRES_PROXY = False
RESOURCE_PROFILE = "A6"

is_explicit_selection = partial(shared.is_explicit_selection, capture)
source_row = partial(shared.source_row, capture)
is_source = partial(shared.is_source, capture)
require_task = partial(shared.require_task, capture)


def endpoint_contract():
    """Keep the historically scoped adapter fingerprint stable across retries."""
    return {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
        "coverage": capture.COVERAGE_MODE,
    }


import_group = partial(publisher.import_group, capture)
