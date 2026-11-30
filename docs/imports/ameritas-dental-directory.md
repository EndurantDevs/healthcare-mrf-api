# Ameritas dental directory

The `ameritas-dental-directory` source imports public dental network directory records as FHIR organizations, locations, practitioners, practitioner roles, and organization affiliations (`M5` profile). Network membership is derived from explicit per-network flags on each clinician-at-location record, and missing clinician NPIs are resolved deterministically from canonical office address keys and active individual dental NPI records.

Only a complete, verified candidate can replace the current edition.

The resolver uses the shared [clinician name matching rules](clinician-name-matching.md) for office and ZIP candidates.
