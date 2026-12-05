# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Declarative catalog of insurer Plan-Net FHIR directories using public Subject-Token access."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

A6_RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
M5_RESOURCES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
A6_CRAWLED_RESOURCES = (
    "InsurancePlan",
    "Organization",
    "OrganizationAffiliation",
    "PractitionerRole",
)
M5_CRAWLED_RESOURCES = (
    "Organization",
    "OrganizationAffiliation",
    "PractitionerRole",
)
PARTITIONED_RESOURCES = (
    "Organization",
    "OrganizationAffiliation",
    "PractitionerRole",
)
NODE_RESOURCES = (
    "Practitioner",
    "Location",
)

_PUBLIC_LOGIN_TOKEN_PATH = "/api/healthsparq-public-login-service/v1/token"
_INTERNAL_GATEWAY_NEXT_HOSTS = ("provider-fhir-service.prd2.healthsparq.com",)


@dataclass(frozen=True)
class InsurerDirectoryEndpoint:
    """Immutable descriptor for one insurer's public Plan-Net FHIR directory endpoint."""

    entry_id: str
    org_name: str
    owner_id: str
    host: str
    insurer_code: str
    brand_code: str
    source_id: str
    endpoint_id: str
    resource_profile: str = "A6"
    has_practitioner_roles: bool = True
    token_path: str = _PUBLIC_LOGIN_TOKEN_PATH
    internal_next_hosts: tuple[str, ...] = _INTERNAL_GATEWAY_NEXT_HOSTS

    @property
    def api_base(self) -> str:
        """Canonical public FHIR R4 gateway base URL for this insurer."""
        return f"https://{self.host}/api/provider-fhir-service/v1/fhir"

    @property
    def token_url(self) -> str:
        """Anonymous public login token endpoint for this insurer."""
        return f"https://{self.host}{self.token_path}"

    @property
    def doc_url(self) -> str:
        """Public OpenAPI specification URL for this insurer."""
        return f"https://{self.host}/api/provider-fhir-service/v3/api-docs"

    @property
    def insurer_raw_id(self) -> str:
        """Upstream raw Organization ID for the insurer's payer organization."""
        return f"insurer-{self.insurer_code}"

    @property
    def resources(self) -> tuple[str, ...]:
        """All collections belonging to this insurer's configured resource profile."""
        return A6_RESOURCES if self.resource_profile == "A6" else M5_RESOURCES

    @property
    def crawled_resources(self) -> tuple[str, ...]:
        """Collections directly scanned by the acquisition workflow."""
        return A6_CRAWLED_RESOURCES if self.resource_profile == "A6" else M5_CRAWLED_RESOURCES

    @property
    def expected_nonempty_resources(self) -> tuple[str, ...]:
        """Crawled collections expected to return populated search sets."""
        if self.has_practitioner_roles:
            return self.crawled_resources
        return tuple(rt for rt in self.crawled_resources if rt != "PractitionerRole")

    @property
    def probe_resource(self) -> str:
        """Collection used to verify live insurer access during probing."""
        return "InsurancePlan" if self.resource_profile == "A6" else "Organization"

    @property
    def allowed_next_hosts(self) -> frozenset[str]:
        """Strict hostnames accepted in server-issued pagination continuation links."""
        return frozenset({self.host, *self.internal_next_hosts})

    @property
    def token_payload_bytes(self) -> bytes:
        """JSON request body for minting an anonymous public Subject-Token."""
        return json.dumps({"insurerCode": self.insurer_code, "brandCode": self.brand_code}).encode("utf-8")


# Cambia Health Solutions insurers
CAMBIA_INSURERS: tuple[InsurerDirectoryEndpoint, ...] = (
    InsurerDirectoryEndpoint(
        entry_id="regence",
        org_name="Regence",
        owner_id="regence",
        host="providers.regence.com",
        insurer_code="RG_I",
        brand_code="RG",
        source_id="pdfhir_1400aece4f1a8a3665e7d9b6",
        endpoint_id="a551dc177fe0c83f4348288a43e9c1a85dfd16f19be6ccd5bf15f93cd88b7334",
    ),
    InsurerDirectoryEndpoint(
        entry_id="asuris",
        org_name="Asuris Northwest Health",
        owner_id="asuris-northwest-health",
        host="providers.asuris.com",
        insurer_code="AS_I",
        brand_code="AS",
        source_id="pdfhir_958ef17bde04323439d657c6",
        endpoint_id="31aebf996744858f79f2470db73e7316d1ad1bd6d2c1ababb45840d449f2c59b",
    ),
    InsurerDirectoryEndpoint(
        entry_id="bridgespan",
        org_name="BridgeSpan Health",
        owner_id="bridgespan-health",
        host="providers.bridgespanhealth.com",
        insurer_code="BS_I",
        brand_code="BS",
        source_id="pdfhir_bcdca50c8ab042d67deead35",
        endpoint_id="2e18ec3a42550611dbc257dcbcb9018a432055b6a655f8162ad5dc1fd55a3cf6",
        resource_profile="M5",
    ),
)

# USAble Mutual / Arkansas Blue Cross and Blue Shield insurers
ARKANSAS_USABLE_INSURERS: tuple[InsurerDirectoryEndpoint, ...] = (
    InsurerDirectoryEndpoint(
        entry_id="health-advantage",
        org_name="Health Advantage",
        owner_id="health-advantage",
        host="healthadvantagefhir.healthsparq.com",
        insurer_code="HLTHADV_I",
        brand_code="HLTHADV",
        source_id="pdfhir_18dcf5060e94580be80ac9bc",
        endpoint_id="f39468db4e6343fb11e5e762ed1ddb6915b7f0d2ebb46424aa8416dd52b20873",
        resource_profile="M5",
    ),
    InsurerDirectoryEndpoint(
        entry_id="arkansas-bcbs-medicare",
        org_name="Arkansas Blue Cross and Blue Shield Medicare",
        owner_id="arkansas-bcbs-medicare",
        host="arkbluecrossfhir.healthsparq.com",
        insurer_code="ARKBLUE_I",
        brand_code="ARKBLUEMC",
        source_id="pdfhir_00706f01c81c1974bc8b6325",
        endpoint_id="ce3beee30c659e7bc32b6d9f8c8d6a782152fab8ef63a851d83457272dad7b79",
    ),
)

# Regional and independent insurers
REGIONAL_INSURERS: tuple[InsurerDirectoryEndpoint, ...] = (
    InsurerDirectoryEndpoint(
        entry_id="independent-health",
        org_name="Independent Health",
        owner_id="independent-health",
        host="ihfhir.healthsparq.com",
        insurer_code="IHNY_I",
        brand_code="IHNY",
        source_id="pdfhir_435ace04d364178ef71d3849",
        endpoint_id="24aaef6414716014a30fc6e3ca0fdb9f4c954aef54b5ae6d47ab2b0e309d064c",
    ),
    InsurerDirectoryEndpoint(
        entry_id="cdphp",
        org_name="CDPHP",
        owner_id="cdphp",
        host="cdphpfhir.healthsparq.com",
        insurer_code="CDPHP_I",
        brand_code="CDPHP",
        source_id="pdfhir_36123fc4641fd6f8a4db2aa4",
        endpoint_id="e7c7ae678d59d2e96854483190336db4e43a86e730d400c31824c6713cb245cc",
    ),
    InsurerDirectoryEndpoint(
        entry_id="quartz",
        org_name="Quartz Health Solutions",
        owner_id="quartz-health-solutions",
        host="quartzfhir.healthsparq.com",
        insurer_code="QUARTZ_I",
        brand_code="QUARTZ",
        source_id="pdfhir_deeec35f635e279401008155",
        endpoint_id="1cff8f099a29f702fe0087dc5e73795f8f65d62429f95c170cc9cbf352741e86",
    ),
    InsurerDirectoryEndpoint(
        entry_id="hpn-shl",
        org_name="Health Plan of Nevada and Sierra Health and Life",
        owner_id="health-plan-of-nevada-sierra-health-and-life",
        host="hsprov.healthsparq.com",
        insurer_code="HPNSHL_I",
        brand_code="HPNSHL",
        source_id="pdfhir_ea8cd30fe527b3cd7e23ac04",
        endpoint_id="c425793012a705fc5d2dde9a042a1e6f9dc1a9811a140ce64893347ea4cc0258",
    ),
    InsurerDirectoryEndpoint(
        entry_id="mercycare",
        org_name="MercyCare Health Plans",
        owner_id="mercycare-health-plans",
        host="mercycarefhir.healthsparq.com",
        insurer_code="MERCYCARE_I",
        brand_code="MERCYCARE",
        source_id="pdfhir_1f9c4da535aed9879eb8bf63",
        endpoint_id="04bd138a34cd2833f8e0b8764efba3692f093ed9873b2cd50c922d4d2e656aaf",
    ),
)

# AmeriHealth Caritas family insurers
AMERIHEALTH_CARITAS_INSURERS: tuple[InsurerDirectoryEndpoint, ...] = (
    InsurerDirectoryEndpoint(
        entry_id="amerihealth-caritas-oh",
        org_name="AmeriHealth Caritas Ohio",
        owner_id="amerihealth-caritas-oh",
        host="amerihealthcaritasoh.healthsparq.com",
        insurer_code="ACOH_I",
        brand_code="ACOH",
        source_id="pdfhir_e9f01ca724c9d5e0c0d8f2ec",
        endpoint_id="27851c9ce0d7f4f1ec9b261269484735b9d917e8e09f39229da689e0c4f167fc",
    ),
    InsurerDirectoryEndpoint(
        entry_id="amerihealth-caritas-next",
        org_name="AmeriHealth Caritas Next",
        owner_id="amerihealth-caritas-next",
        host="amerihealthcaritasnext.healthsparq.com",
        insurer_code="ACNEXT_I",
        brand_code="ACNEXT",
        source_id="pdfhir_18406845d5a7ca489b233db4",
        endpoint_id="ba2687c0459c0ccbe78224caf80d77251ea5810e67d5cb072435fd8903161d9d",
    ),
    InsurerDirectoryEndpoint(
        entry_id="amerihealth-caritas-nc",
        org_name="AmeriHealth Caritas North Carolina Provider Directory",
        owner_id="amerihealth-caritas-nc",
        host="amerihealthcaritasnc.healthsparq.com",
        insurer_code="ACNC_I",
        brand_code="ACNC",
        source_id="pdfhir_bd8686899477a1686556eb88",
        endpoint_id="05b517a069685e2092cc160c085cd0dbc046262ffd0f28b4cf86736cbbb15288",
    ),
    InsurerDirectoryEndpoint(
        entry_id="amerihealth-caritas-pa",
        org_name="AmeriHealth Caritas Pennsylvania",
        owner_id="amerihealth-caritas-pa",
        host="amerihealthcaritaspa.healthsparq.com",
        insurer_code="ACP_I",
        brand_code="ACP",
        source_id="pdfhir_ab4be9ae97b9b4e78d364b2c",
        endpoint_id="9566cc8d7cc9ed673113e537c3480dbffbf5645ade5b554830114fa7f519c19a",
    ),
    InsurerDirectoryEndpoint(
        entry_id="amerihealth-caritas-la",
        org_name="AmeriHealth Caritas Louisiana Provider Directory",
        owner_id="amerihealth-caritas-la",
        host="amerihealthcaritasla.healthsparq.com",
        insurer_code="ACLA_I",
        brand_code="ACLA",
        source_id="pdfhir_28d009f58453ef913b19869b",
        endpoint_id="78d04d7a4a3afb117c755d582c39c444b7a7b1a307d0bef2a4ce303bd91370a6",
    ),
    InsurerDirectoryEndpoint(
        entry_id="amerihealth-caritas-de",
        org_name="AmeriHealth Caritas Delaware",
        owner_id="amerihealth-caritas-de",
        host="amerihealthcaritasde.healthsparq.com",
        insurer_code="ACDE_I",
        brand_code="ACDE",
        source_id="pdfhir_d9e6bc649e611d6b1d6457dd",
        endpoint_id="03ae9f55e1474b283c99a5057a837acf445604e22fada6e45fdaa38738496c70",
    ),
    InsurerDirectoryEndpoint(
        entry_id="amerihealth-caritas-nh",
        org_name="AmeriHealth Caritas New Hampshire",
        owner_id="amerihealth-caritas-nh",
        host="amerihealthcaritasnh.healthsparq.com",
        insurer_code="ACNH_I",
        brand_code="ACNH",
        source_id="pdfhir_e1d6b6e01f4f71a0b37e5e88",
        endpoint_id="7932bc713a8da132b37a03ae7021bf0cb2d6e5485b2712f01b3a72f7f1ef6ef4",
    ),
    InsurerDirectoryEndpoint(
        entry_id="amerihealth-caritas-dc",
        org_name="AmeriHealth Caritas District of Columbia",
        owner_id="amerihealth-caritas-dc",
        host="amerihealthcaritasdc.healthsparq.com",
        insurer_code="ACDC_I",
        brand_code="ACDC",
        source_id="pdfhir_eb09b7f62240dac3c24a4a57",
        endpoint_id="5a26abdc23de722de548eec9e0a65de0944d9401e36b0c05cd49a9a15723c826",
    ),
    InsurerDirectoryEndpoint(
        entry_id="keystone-first-chc",
        org_name="Keystone First Community HealthChoices",
        owner_id="keystone-first-chc",
        host="keystonefirstchc.healthsparq.com",
        insurer_code="KFCHC_I",
        brand_code="KFCHC",
        source_id="pdfhir_264d98d196e5af67fce06b20",
        endpoint_id="a60f51b3b49144cb08b49b68cf16c0f4b2a3e23511cceb8d28b50d93d2776ad1",
    ),
    InsurerDirectoryEndpoint(
        entry_id="keystone-first-pa",
        org_name="Keystone First",
        owner_id="keystone-first-pa",
        host="keystonefirstpa.healthsparq.com",
        insurer_code="KF_I",
        brand_code="KF",
        source_id="pdfhir_44940de10c59bc93255b4414",
        endpoint_id="2ffe3030f316fece72347e92669c997581e01af27e04ad01364608763261155e",
    ),
    InsurerDirectoryEndpoint(
        entry_id="first-choice-next",
        org_name="First Choice Next",
        owner_id="first-choice-next",
        host="firstchoicenext.healthsparq.com",
        insurer_code="FCNEXT_I",
        brand_code="FCNEXT",
        source_id="pdfhir_1ce0b03573d3c26bdacba45b",
        endpoint_id="d6979caa79907bf85c624193764a367015457f49b7b293cfa926d14347ba546e",
    ),
    InsurerDirectoryEndpoint(
        entry_id="select-health-sc",
        org_name="Select Health of South Carolina",
        owner_id="select-health-sc",
        host="selecthealthofsc.healthsparq.com",
        insurer_code="SHSC_I",
        brand_code="SHSC",
        source_id="pdfhir_c3f862910974eab4c29c26a1",
        endpoint_id="6d0ff863fa7f7aa2566572823f73e65bd8f51f685ffca3cec14b8098d6801298",
    ),
    InsurerDirectoryEndpoint(
        entry_id="performcare-pa",
        org_name="PerformCare Pennsylvania",
        owner_id="performcare-pa",
        host="performcarepa.healthsparq.com",
        insurer_code="PCPA_I",
        brand_code="PCPA",
        source_id="pdfhir_6425f75f71d36cc6de716801",
        endpoint_id="06dacb2b4bc83370fff5c4fcadcc6d7629c86749f3c5801e78f758a150d9bbab",
    ),
    InsurerDirectoryEndpoint(
        entry_id="performcare-nj",
        org_name="PerformCare New Jersey",
        owner_id="performcare-nj",
        host="performcarenj.healthsparq.com",
        insurer_code="PCNJ_I",
        brand_code="PCNJ",
        source_id="pdfhir_51e3000c1c00463e5fed4fc3",
        endpoint_id="4901f325412565836ce84583011a5750c98e88e01725fba27709b2bc7cd60270",
        has_practitioner_roles=False,
    ),
)

INSURER_DIRECTORIES: tuple[InsurerDirectoryEndpoint, ...] = (
    *CAMBIA_INSURERS,
    *ARKANSAS_USABLE_INSURERS,
    *REGIONAL_INSURERS,
    *AMERIHEALTH_CARITAS_INSURERS,
)

API_BASES: tuple[str, ...] = tuple(insurer.api_base for insurer in INSURER_DIRECTORIES)
API_BASE_SET: frozenset[str] = frozenset(API_BASES)
SOURCE_IDS: frozenset[str] = frozenset(insurer.source_id for insurer in INSURER_DIRECTORIES)
_INSURER_BY_API_BASE: dict[str, InsurerDirectoryEndpoint] = {
    insurer.api_base: insurer for insurer in INSURER_DIRECTORIES
}
_INSURER_BY_SOURCE_ID: dict[str, InsurerDirectoryEndpoint] = {
    insurer.source_id: insurer for insurer in INSURER_DIRECTORIES
}
_INSURER_BY_ENTRY_ID: dict[str, InsurerDirectoryEndpoint] = {
    insurer.entry_id: insurer for insurer in INSURER_DIRECTORIES
}


def insurer_for_api_base(api_base: str | None) -> InsurerDirectoryEndpoint | None:
    """Return the insurer endpoint descriptor matching a canonical API base."""
    if not isinstance(api_base, str):
        return None
    return _INSURER_BY_API_BASE.get(api_base.rstrip("/"))


def insurer_for_source_id(source_id: str | None) -> InsurerDirectoryEndpoint | None:
    """Return the insurer endpoint descriptor matching a deterministic source ID."""
    if not isinstance(source_id, str):
        return None
    return _INSURER_BY_SOURCE_ID.get(source_id)


def insurer_for_entry_id(entry_id: str | None) -> InsurerDirectoryEndpoint | None:
    """Return the insurer endpoint descriptor matching a manifest entry ID."""
    if not isinstance(entry_id, str):
        return None
    return _INSURER_BY_ENTRY_ID.get(entry_id)


def insurer_for_source(directory: Any, source_record: dict[str, Any]) -> InsurerDirectoryEndpoint | None:
    """Resolve the matching insurer endpoint descriptor for a source record."""
    base = directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
    return insurer_for_api_base(base)


def is_api_base(api_base: str | None) -> bool:
    """Return whether a canonical base belongs to a public Subject-Token insurer directory."""
    return insurer_for_api_base(api_base) is not None


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match any source configured as a public Subject-Token insurer directory."""
    return insurer_for_source(directory, source_record) is not None


def is_request_url(directory: Any, url: str) -> bool:
    """Return whether a request URL targets one of the registered insurer FHIR bases."""
    return any(directory._is_url_within_api_base(url, api_base) for api_base in API_BASES)
