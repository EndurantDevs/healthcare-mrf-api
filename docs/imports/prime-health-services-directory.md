# Prime Health Services Provider Directory

The `prime-health-services-directory` source imports the public Prime Health Services multi-network national PPO provider directory (`https://phs-scus-prod-as-cws-api.azurewebsites.net/api/search/providers`) into the `M5` FHIR Plan-Net resource surface (`Location`, `Organization`, `OrganizationAffiliation`, `Practitioner`, `PractitionerRole`).

No account, registration, API key, or rotating egress proxy is required. Acquisition runs directly over verified HTTPS against the allow-listed host `phs-scus-prod-as-cws-api.azurewebsites.net`.

## Network coverage

Prime Health Services publishes six public PPO and health care network directories under `Organization/prime-health-services-payer`:

- `B` (`Organization/prime-health-group-health-ppo`, `X-Client-Slug: search`): **Prime Health Group Health Broad-Based PPO** (national)
- `L` (`Organization/prime-health-group-health-l-ppo`, `X-Client-Slug: search`): **Prime Health Group Health Secondary PPO** (national)
- `W` (`Organization/prime-health-workers-comp-ppo`, `X-Client-Slug: search`): **Prime Health Workers' Compensation PPO** (national)
- `C` (`Organization/prime-health-auto-ppo`, `X-Client-Slug: search`): **Prime Health Auto Liability PPO** (national)
- `T` (`Organization/prime-health-texas-hcn`, `X-Client-Slug: search`): **Prime Health Texas HCN** (Texas-only ZIP footprint)
- `PON` (`Organization/prime-health-pon`, `X-Client-Slug: primehealthpon`, `product: "B"`, `directoryId: 2293`): **Prime Health PON (Health2Business)** (national)

## Acquisition, SQLite checkpointing, and normalization flow

1. **Deterministic adaptive circle cover**: ZIP centroids from `support/zip/zipcodes.us.csv` supplemented with US territories (`PR`, `VI`, `GU`, `AS`, `MP`) from `support/zip/zip_codes_list.csv` are packed into a deterministic greedy covering set at a 90-mile cover radius queried at `radiusMiles=100` (10-mile overlap margin). Every POST sends all six mandatory `location` fields (`latitude`, `longitude`, `displayName`, `zipCode`, `city`, `state`). High-density metros are pre-split to `radiusMiles=25`, and any circle that times out, hits a transport error, or returns HTTP `5xx` adaptively subdivides its exact member ZIPs down the ladder (`100 -> 50 -> 25 -> 12 -> 6 -> 3 -> 1` miles) until every covered ZIP completes or fails closed at the 1-mile floor after exhausting retries (assuming the upstream API does not silently cap HTTP `200` result lists).
2. **Bounded concurrency with AIMD backoff**: Direct HTTPS requests run with bounded concurrency (`1..6`, default `5`), a 60-second per-request timeout, fail-closed `401`/`403` hold handling, and AIMD backoff on `429`/`5xx`/timeouts. No PostgreSQL transaction is held during HTTP acquisition.
3. **Resumable WAL SQLite store**: Circle state (`pending`, `completed`, `subdivided`), deduplicated `locationId` provider records, and `(locationId, network_slug)` network memberships persist in `<artifact_root>/prime-health-services-directory/<capture_id>/capture.sqlite` with periodic WAL checkpoints. Interrupted runs resume only remaining pending circles.
4. **Bounded-RAM Plan-Net M5 streaming & zero-fetch retries**: After all circles complete, temporary SQLite staging tables aggregate `Location` (with atomic valid `position` coordinates), `Organization` (payer + 6 networks + practice/facility organizations with TINs and Luhn-validated NPIs on non-physician facility rows only), per-location `OrganizationAffiliation`, `Practitioner` (from `Physician` rows, with 10-digit Luhn-validated NPIs — check-digit validated without NPPES entity-type lookup), and `PractitionerRole` (with NUCC + `urn:prime-health-services:specialty` and `plannet-network-reference` extensions for every participating network) directly into sorted gzipped `normalized/*.ndjson.gz` files with SHA-256 checksums and `complete.json`. Retrying the same `root_run_id` reuses verified `complete.json` or completed SQLite state with zero upstream HTTP requests.
