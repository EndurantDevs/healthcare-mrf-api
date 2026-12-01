# Superior Vision provider directory

The `superior-vision-directory` source imports public Superior Vision employer vision network directories as FHIR organizations, locations, practitioners, practitioner roles, and organization affiliations (`M5` profile).

## Networks covered

- `S` (`superior-vision-network-national`): Superior National (also used by MetLife Vision – Superior)
- `SVBV` (`superior-vision-network-select`): Superior Select
- `SVWI` (`superior-vision-network-select-midwest`): Superior Select Midwest
- `SVTX` (`superior-vision-network-select-southwest`): Superior Select Southwest

## Acquisition and resolution flow

1. **Per-network state windows**: Each configured network sweeps all configured US jurisdictions against `/member/locate_provider_medimart` (`CoverageType=EMPLOYER`). Any state window that hits the 500-office server cap, times out, or fails state validation splits via `/member/provider_city_county_options` into county windows, then city windows, and finally ZIP+radius fallback (`10`, `5`, `2`, `1` miles, then exact ZIP).
2. **Per-network membership isolation**: Offices and clinicians are deduplicated in SQLite while preserving explicit `(office_id, network_code)` and `(office_id, provider_id, network_code)` memberships. Retail-only offices with no listed clinicians emit `Location`, site `Organization`, and `OrganizationAffiliation` resources.
3. **Off-plan completeness check**: Before Stage 2 normalization, a stratified ZIP sample checks that every in-scope office returned by radius search is present in the captured network roster.
4. **Deterministic NPI resolution**: Because the public Medimart response does not include NPIs, Stage 2 runs read-only batched resolution against canonical office address keys, premise keys, and active Type 1 vision clinicians (`152W%`, `207W%`, `156F%`, `332H00000X`, and `OD` credentials) using shared clinician name matching without guessing across ambiguous candidates.
5. **Publisher holds and retries**: Retries within the same root run reuse retained SQLite responses and staged resource blocks. A publisher `401`/`403` denial or `429`/`503` throttle immediately persists the publisher hold across requests and restarted runs.
