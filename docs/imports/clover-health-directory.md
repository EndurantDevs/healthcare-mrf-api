# Clover Health Medicare Advantage provider directory

Select `clover-health-2026` or `clover-health-2027` for one complete plan
year. Each source reads both H5141 and H8010 contract indexes listed by
[Clover Health](https://www.cloverhealth.com/developers). The public
directories are FHIR collection bundles. They require no credentials.

Each contract index declares its own plan files and the same set of
provider files. The importer validates one release for the year, reads
each distinct file once and rechecks the indexes and file validators
before loading a candidate. Interrupted captures can resume completed
files only against the same manifest. A completed capture can be replayed
without contacting the publisher.

The A6 resource set consists of InsurancePlan, Location, Organization,
OrganizationAffiliation, Practitioner and PractitionerRole. Plan identifiers
and coverage periods must agree with the selected contract and year.
Network membership comes from the explicit network references on plans,
roles and affiliations, including the Plan-Net network extension. Shared
files confer no membership. When a facility affiliation omits
`participatingOrganization`, the typed network importer uses the
referenced `organization` as its subject and preserves both original fields.
