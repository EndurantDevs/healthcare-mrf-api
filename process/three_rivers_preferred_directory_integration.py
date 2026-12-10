# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Connect the Three Rivers Preferred capture to the ordinary source dataset publisher."""

from functools import partial

from process import provider_directory_locator_integration as shared
from process import three_rivers_preferred_directory_capture as capture

SOURCE_ID = capture.SOURCE_ID
ENDPOINT_SCOPE = capture.ENDPOINT_SCOPE
ENTRY_ID = capture.ENTRY_ID
TRANSPORT = capture.TRANSPORT
RESOURCE_TYPES = capture.RESOURCE_TYPES
ADAPTER_ID = capture.ADAPTER_ID
OWNER_ID = capture.OWNER_ID

is_explicit_selection = partial(shared.is_explicit_selection, capture)
source_row = partial(shared.source_row, capture)
is_source = partial(shared.is_source, capture)
require_task = partial(shared.require_task, capture)


def endpoint_contract():
    """Identify the finder adapter independently of captured entries."""
    return {"adapter": ADAPTER_ID, "transport": TRANSPORT, "resources": list(RESOURCE_TYPES)}


async def import_group(directory, source_record, **options):
    """Capture, normalize, and COPY the directory into its candidate dataset."""
    return await shared.import_group(capture, directory, source_record, load_plan=capture.load_plan, **options)
