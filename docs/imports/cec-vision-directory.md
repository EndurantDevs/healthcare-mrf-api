# Community Eye Care (CEC) Provider Directory

The `cec-vision-directory` source imports the public Community Eye Care (CEC) national vision provider directory (`https://secure.communityeyecare.net/api/providersearch`) into the `M5` FHIR Plan-Net resource surface (`Location`, `Organization`, `OrganizationAffiliation`, `Practitioner`, `PractitionerRole`).

No account, registration, API key, or rotating egress proxy is required. Acquisition runs directly over verified HTTPS from US egress against the allow-listed host `secure.communityeyecare.net`.

## Network coverage

Community Eye Care operates a single unified national vision network covering independent optometrists/ophthalmologists and national/regional retail optical chains across all 50 US states, DC, and US territories.

- `CEC` (`cec-vision-network`): **Community Eye Care (CEC)**

## Acquisition, NPI resolution, and retry flow

1. **Single-request national capture**: One `POST https://secure.communityeyecare.net/api/providersearch` request with an empty body retrieves the complete national roster (~17 MB JSON array) without geographic tiling or pagination. Capture fails closed on `401`/`403` holds, non-JSON responses, oversized payloads (> 64 MiB), or truncated responses with fewer than 50 distinct jurisdictions.
2. **Office and clinician normalization**: Practice locations are deduplicated deterministically into `Location`, site `Organization`, and `OrganizationAffiliation` resources linked to `Organization/cec-vision-network`. Retail chain entries (`retailChain: true`) and optical-only facilities without a clinical degree emit facility/location affiliations without synthetic `Practitioner` rows. Clinicians listed across multiple practice groups share a canonical provider identity for cross-office matching.
3. **Deterministic Stage 2 NPI resolution**: Because the public providersearch response omits NPIs, Stage 2 runs batched read-only resolution against canonical office address keys, premise keys, and active Type 1 vision clinicians (`152W%`, `207W%`, `156F%`, `332H00000X`, and `OD` credentials) via `superior_vision_directory_npi_resolution`, propagating verified single-NPI anchors across same-state offices without guessing across ambiguous candidates.
4. **Durable zero-fetch retries**: Raw snapshots (`raw/providersearch.json.gz`) and sorted gzipped normalized family NDJSON files (`normalized/*.ndjson.gz`) are committed atomically with SHA-256 receipts under `<artifact_root>/cec-vision-directory/<capture_id>/`. Retrying the same `root_run_id` reuses verified `complete.json` or retained raw snapshots with zero origin HTTP requests.
