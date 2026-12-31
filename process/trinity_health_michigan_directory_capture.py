# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bind the shared provider page capture to the Trinity Health Michigan pages."""

from functools import partial

from process import health_system_directory_capture as shared
from process import trinity_health_michigan_directory_contract as contract
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.trinity_health_michigan_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    IS_FIRST_PARTY_OPERATOR,
    ORG_NAME,
    OWNER_ID,
    PREFIX,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
)

__all__ = [
    "ADAPTER_ID",
    "COVERAGE_MODE",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "IS_FIRST_PARTY_OPERATOR",
    "ORG_NAME",
    "OWNER_ID",
    "PREFIX",
    "RESOURCE_TYPES",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "acquire_directory",
    "candidate_write_scope",
    "load_plan",
    "prepare_capture",
]

load_plan = partial(shared.load_plan, contract)
acquire_directory = partial(shared.acquire_directory, contract)
prepare_capture = partial(shared.prepare_capture, contract)
