# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Connect a scoped Unum First Look Vision capture to the ordinary source dataset publisher."""

from functools import partial

from process import provider_directory_locator_integration as shared
from process.importers.provider_directory.unum_vision import capture as capture

SOURCE_ID = capture.SOURCE_ID
ENDPOINT_SCOPE = capture.ENDPOINT_SCOPE
ENTRY_ID = capture.ENTRY_ID
TRANSPORT = capture.TRANSPORT
RESOURCE_TYPES = capture.RESOURCE_TYPES
ADAPTER_ID = capture.ADAPTER_ID
load_search_plan = capture.load_search_plan

is_explicit_selection = partial(shared.is_explicit_selection, capture)
source_row = partial(shared.source_row, capture)
is_source = partial(shared.is_source, capture)
require_task = partial(shared.require_task, capture)


def endpoint_contract():
    """Identify the Unum First Look Vision locator independently of captured offices."""
    return {"adapter": ADAPTER_ID, "transport": TRANSPORT, "resources": list(RESOURCE_TYPES)}


async def import_group(directory, source_record, **options):
    """Run the scoped Unum First Look Vision capture and COPY into the candidate dataset."""
    return await shared.import_group(capture, directory, source_record, load_plan=load_search_plan, **options)
