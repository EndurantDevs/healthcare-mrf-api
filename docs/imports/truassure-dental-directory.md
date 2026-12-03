# TruAssure Dental Provider Directory

## Source Identity

- **Source ID:** `truassure-dental-directory`
- **Entry ID:** `truassure-dental-provider-directory`
- **Adapter ID:** `truassure-dental-directory-json-v1`
- **Transport:** `truassure_dental_directory_json`
- **Endpoint Scope:** `https://www.truassure.com`
- **Resource Profile:** Plan-Net `M5` (`Location`, `Organization`, `OrganizationAffiliation`, `Practitioner`, `PractitionerRole`)

## Acquisition Model

1. **Tenant Discovery (`GET /cognito`):** Reads the public Corvesta tenant identifier (`keyspring.tenant.id`) once per capture root and persists it in SQLite metadata.
2. **Adaptive Geometric ZCTA Cover (`POST /portals/public/services/dentistsearch/getdentistlocation`):**
   - Covers the packaged Census ZCTA universe (`support/zip/census-zcta-2024.tsv.gz`) using density-informed initial radii (up to 150 miles) and spatially independent concurrent workers through the authenticated proxy pool with conservative AIMD pacing and per-proxy cooldowns.
   - Verifies monotonic ascending `distance` ordering on capped responses (`5,000` rows) and certifies neighboring ZCTAs strictly by geometric polygon-extent bounds around the API's returned `originatingLatitude`/`originatingLongitude`.
   - Automatically retries any 1-mile window that caps at `5,000` rows using `maximumNumberOfRecordsToReturn = 10000`, failing closed if still capped.
3. **Off-Plan Completeness Verification:** Probes a stratified sample of unqueried ZCTAs at 5-mile radius and fails closed if any clinician-at-facility row is absent from the captured store.
4. **Stage 2 Read-Only NPPES Resolution & Plan-Net M5 Normalization:**
   - Runs the shared deterministic NPPES resolver (`process.ameritas_directory_npi_resolution`) using structured clinician names, sex tie-breaking (`genderCode`), office addresses, and phone numbers.
   - Emits the managing payer (`truassure-dental-payer`), the composite DenteMax Plus network (`truassure-dental-network-dentemax-plus`), and every observed sub-network (`DenteMax`, `GEHA Connection Dental Network`, `United Concordia`, plus dynamic slugs) as distinct `plannet-Network` Organizations without merging sub-networks.
   - Preserves per-network `acceptsNewPatient` indicators via `plannet-newpatients` extensions on `PractitionerRole`.
   - Stages compressed sorted M5 blocks in SQLite before opening the candidate database write transaction for bounded COPY.
