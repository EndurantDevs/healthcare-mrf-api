# Davis Vision provider directory

The `davis-vision-directory` source imports public Davis Vision directory records as FHIR organizations, locations, practitioners, practitioner roles, and organization affiliations (`M5` profile).

## Acquisition flow

1. **Session handoff**: Each concurrent worker holds an in-memory session slot initialized via the guest handoff endpoint, renewing automatically on session-timeout redirects without persisting cookies.
2. **State search windows**: All 56 US jurisdictions are queried serially (`length=25000`) with compressed HTTP responses. Any jurisdiction that times out, hits the window row cap, or fails count/state checks is split via `PopulateFilters` into county windows (and city windows or ZIP+radius fallback if needed).
3. **Deduplication and completeness**: Rows are deduplicated by `(ProviderNumber, ProviderAssociateNumber)` in SQLite. Before detail acquisition, an off-plan check queries a 60-ZIP stratified sample (weighted toward split states) and fails the capture if any returned pair is absent from the captured roster.
4. **Detail queue**: A durable `pending -> sent -> received -> projected` queue fetches per-pair details (including clinician and office NPIs, hours, accessibility flags, and languages) with adaptive pacing up to the plan ceiling.
5. **Retry and reuse**: Retries within the same root run reuse retained SQLite responses without issuing new origin requests for completed work; a new run creates a fresh capture root. A publisher access denial pauses all routes, including future runs. A 429 or 503 pauses the source until the publisher’s retry time. If the header is absent, the wait is one minute. An invalid retry time requires operator review.
