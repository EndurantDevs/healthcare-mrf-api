# Canopy Insurance Dental provider directory

The `canopy-dental-directory` source imports the public Canopy Insurance dental provider search API (`https://api.canopyinsurancecorp.com/api/v1/provider-search/search`) into Plan-Net `M5` FHIR resources (`Location`, `Organization`, `OrganizationAffiliation`, `Practitioner`, and `PractitionerRole`).

## Networks covered

All active dental networks returned by the API are emitted as separate `plannet-Network` `Organization` resources (never merged):

- `canopy-dental-network-dentemax-plus`: **Canopy Insurance DenteMax Plus** (leased national network outside Alabama)
- `canopy-dental-network-dentanet`: **Canopy Insurance DentaNet** (Alabama network)

## Acquisition and normalization flow

1. **Global paginated capture**: Validates filter metadata via `/api/v1/provider-search/filters?searchtype=dental`, freezes `TotalRecords` and `TotalPages` from page 1, and fetches all name-sorted pages (`ResultsPerPage=5000`) through the shared proxy pool with adaptive pacing.
2. **Page-boundary tie-break reconciliation**: Because equal `ProviderName` rows do not have a fixed secondary sort key across requests, any credential-stripped `ProviderName` straddling adjacent page boundaries is queried via `Search=<stripped_name>` and merged by `ProviderAddressId`, failing closed if distinct captured rows remain below `TotalRecords`.
3. **Off-plan completeness verification**: Probes a stratified sample of packaged U.S. Census ZCTAs via `ZipCode` proximity queries and fails closed if any returned `ProviderAddressId` is absent from the captured set.
4. **Deterministic NPI resolution**: Publisher-supplied Luhn-valid 10-digit NPIs on `Dentanet` (`DN<10-digit>`) are verified directly; `DenteMax Plus` rows carry internal network codes (`DMLN...`, preserved as secondary identifiers) and resolve clinician NPIs deterministically against canonical office address keys and active individual dental NPIs without inventing or dropping unmatched clinicians.
5. **Durable retries and atomic staging**: Raw pages, boundary searches, NPI bindings, and compressed `M5` resource blocks persist in local SQLite under the capture root so interrupted runs resume with zero refetched pages and hold no database locks during HTTP acquisition.
