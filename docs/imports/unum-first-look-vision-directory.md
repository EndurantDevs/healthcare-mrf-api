# Unum First Look Vision provider directory

The `unum-first-look-vision-directory` source imports the public Unum First Look Vision provider directory (`https://visionsearch.unumvisioncare.com`) into Plan-Net `M5` FHIR resources (`Location`, `Organization`, `OrganizationAffiliation`, `Practitioner`, and `PractitionerRole`).

## Network covered

- `first-look-vision` (`unum-vision-network-first-look`): **Unum First Look Vision**

## Acquisition and normalization flow

1. **Adaptive US boundary-tile disk cover**: Fetches a public access token via `/svcAPIKeyToken/api/apikey/token` and sweeps non-overlapping batches of 0.5-degree tiles intersecting the packaged 2025 U.S. Census state and territory boundaries (all 56 jurisdictions) against `/VisionSearchWebApi/api/Provider/getMember`. Each response returns up to 100 nearest offices sorted ascending by geodesic meter distance (`STDistance`) up to 100 miles, certifying either a conservative 150 km uncapped disk or `max(STDistance) - 250 m` when capped. Tiles are marked covered only when their geometry-derived corner-distance upper bound fits inside a certified disk; capped tiles whose radius is smaller than their corner bound are subdivided into quadrants (up to a fail-closed depth limit) until every quadrant is covered.
2. **Multi-row office merging**: Rows sharing the same `practice_office_id` (split provider lists) are merged in SQLite so every listed `(practice_office_id, provider_id)` membership, service, and designation is preserved.
3. **Off-plan completeness verification**: Probes a stratified sample of independent U.S. Census 2024 ZCTA points inside certified sweep disks and fails closed if any interior (or unlocated) office or clinician-office membership was absent from the captured roster.
4. **Clinician detail enrichment**: Fetches `/VisionSearchWebApi/api/Provider/getProviderInfo` for each unique `(practice_office_id, provider_id)` pair to capture publisher-supplied 10-digit NPIs (`NPID`), state licenses, specialties, gender, languages, accessibility, county, and new-patient acceptance.
5. **Durable retries and atomic staging**: Raw window JSON, provider details, and compressed `M5` resource blocks persist in local SQLite under the capture root so interrupted runs resume with zero refetched windows or details and hold no database locks during HTTP acquisition.
