# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from process import provider_directory_source_selection as source_selection
from process import provider_directory_trillium as trillium
from process.provider_directory_insurance_network_identity import has_source_declared_network_role

PAYER_TYPE = {"coding": [{"system": trillium.ORG_TYPE_SYSTEM, "code": "payer", "display": "Payer"}]}


def _organization(tag: str, type_entries: list) -> dict:
    return {
        "resourceType": "Organization",
        "id": "networkorg1x1up",
        "name": "EXAMPLE PAYER 100 MAIN ST",
        "meta": {"tag": [{"code": tag}]},
        "type": type_entries,
    }


def test_payer_becomes_named_network():
    resource = _organization("LOB-TP", [PAYER_TYPE])

    normalized, url = source_selection.normalize_resource_and_url(
        trillium.SOURCE_ID, resource, "https://example.test/x"
    )

    assert url == "https://example.test/x"
    assert has_source_declared_network_role(normalized)
    assert normalized["type"][0] == PAYER_TYPE
    assert normalized["name"] == "Trillium Health Resources Tailored Plan"
    assert resource["type"] == [PAYER_TYPE] and resource["name"] == "EXAMPLE PAYER 100 MAIN ST"


def test_medicaid_direct_network_name():
    normalized, _ = trillium.normalize_resource_and_url(trillium.SOURCE_ID, _organization("LOB-MD", [PAYER_TYPE]), None)

    assert normalized["name"] == "Trillium Health Resources Medicaid Direct"


def test_unknown_tag_keeps_name():
    normalized, _ = trillium.normalize_resource_and_url(trillium.SOURCE_ID, _organization("LOB-XX", [PAYER_TYPE]), None)

    assert has_source_declared_network_role(normalized)
    assert normalized["name"] == "EXAMPLE PAYER 100 MAIN ST"


def test_other_resources_unchanged():
    provider_group_dict = _organization(
        "LOB-TP", [{"coding": [{"system": trillium.ORG_TYPE_SYSTEM, "code": "prvgrp"}]}]
    )
    payer_dict = _organization("LOB-TP", [PAYER_TYPE])
    role_dict = {"resourceType": "PractitionerRole", "id": "role1"}

    assert trillium.normalize_resource_and_url(trillium.SOURCE_ID, provider_group_dict, None)[0] is provider_group_dict
    assert trillium.normalize_resource_and_url(trillium.SOURCE_ID, role_dict, None)[0] is role_dict
    assert trillium.normalize_resource_and_url("pdfhir_other", payer_dict, None)[0] is payer_dict
