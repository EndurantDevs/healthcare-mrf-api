# MotivHealth Provider Directory

The `motivhealth-directory` source imports the public MotivHealth Insurance Company multi-network provider directory (`https://api.motivhealth.com`) into the `M5` FHIR Plan-Net resource surface (`Location`, `Organization`, `OrganizationAffiliation`, `Practitioner`, `PractitionerRole`).

No account, registration, API key, or rotating egress proxy is required. Acquisition runs directly over verified HTTPS against the allow-listed host `api.motivhealth.com`.

## Network coverage

All four first-party MotivHealth networks are emitted as Plan-Net `Organization` resources linked to `Organization/motivhealth-payer` (`MotivHealth Insurance Company`):

- `MOT` (`Organization/motivhealth-motiv-network`): **Motiv Network** (anchor ZIP `84101`, Utah)
- `WAS` (`Organization/motivhealth-wasatch-network`): **Wasatch Network** (anchor ZIP `84101`, Utah)
- `WSP` (`Organization/motivhealth-wasatch-plus-network`): **Wasatch Plus Network** (anchor ZIP `84101`, Utah)
- `TAC` (`Organization/motivhealth-custom-health-solutions-network`): **Custom Health Solutions** (anchor ZIP `80202`, Colorado)

Third-party rental and redirect networks (`CIG`, `LCP`, `FHN`, `BLU`/`BXA`) are intentionally excluded.

## Acquisition, normalization, and retry flow

1. **Complete specialty + alphabet enumeration per network**:
   - Fetches provider specialties (`GET /search/v1/SearchProviders/AllSpecialties?networkId={code}`) and facility specialties (`GET /search/v1/SearchFacilities/AllSpecialties?networkId={code}`).
   - Sweeps every unique specialty name plus all 26 single-letter supplemental terms (`a` through `z`) against `GET /search/v1/SearchProviders/ProviderResults` and `GET /search/v1/SearchFacilities/facilityResults` with `Distance=5000` and `count=5000`, paginating whenever `page * pageSize < totalRecords` within the publisher's 10,000-record search window.
   - If a primary specialty term would exceed the 10,000-record search window, acquisition fails closed (`motivhealth_directory_search_window_exceeded`). If a single-letter supplemental fallback term exceeds the 10,000-record window, acquisition stops at the window boundary without issuing out-of-window page requests and subdivides that term into distinct two-token letter pairs (`m a`, `m b`, ..., excluding repeated identical tokens such as `m m`, because MotivHealth evaluates whitespace-separated tokens as a set intersection where `m m` is idempotent with `m`); if any subdivided child term still exceeds the 10,000-record window, acquisition fails closed (`motivhealth_directory_search_window_exceeded`).
   - Requests execute with bounded concurrency (default 10 concurrent requests), adaptive retry on transient `429`/`5xx` and transport errors, and fail-closed handling on `401`/`403` holds or non-JSON responses.
2. **Multi-network M5 Plan-Net normalization**:
   - Clinician IDs are validated as 10-digit Luhn NPIs and emitted with `http://hl7.org/fhir/sid/us-npi` (falling back to a deterministic hashed ID when non-NPI).
   - Facilities are deduplicated across networks by normalized `(name, street, city, state, zip5)` while preserving valid organization NPIs and non-zero publisher IDs.
   - Locations include finite `position` (`latitude`, `longitude`) coordinates when present, plus virtual `VI` coding for telehealth-only entries.
   - `PractitionerRole` resources aggregate all networks where a `(practitioner, location)` participates via `plannet-network-reference` extensions and attach valid 10-character NUCC taxonomy codes when supplied.
   - `OrganizationAffiliation` resources bind each facility and practice group to `Organization/motivhealth-payer` and the exact set of MotivHealth networks it participates in.
3. **Durable zero-fetch retries**:
   - Deduplicated raw snapshots (`raw/directory_snapshot.json.gz`), immutable SHA-256 receipts (`raw/raw_receipt.json`), sorted gzipped normalized family NDJSON files (`normalized/*.ndjson.gz`), and verified completion manifests (`complete.json`) are committed atomically under `<artifact_root>/motivhealth-directory/<capture_id>/`.
   - Retrying the same `root_run_id` reuses verified `complete.json` (with its normalized family files) or a committed `raw/directory_snapshot.json.gz` + `raw/raw_receipt.json` pair with zero origin HTTP requests, provided those committed artifacts were retained on the persistent artifact volume (retries with `require_retained=True` fail closed if neither is present; non-retained retries re-fetch and atomically replace any uncommitted orphan `raw/directory_snapshot.json.gz`).
