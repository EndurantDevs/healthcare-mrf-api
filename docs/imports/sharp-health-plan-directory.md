# Sharp Health Plan commercial directories

Use the four commercial provider and pharmacy directories on the
[Sharp Health Plan member page](https://www.sharphealthplan.com/members/get-care)
from a single publication. The local preparation command uses the stable
network IDs on the covers.

| Product | Network ID | Extract filename |
| --- | --- | --- |
| Choice | 0310.0001 | `choice_provider_directory.txt` |
| Performance | 0310.0002 | `performance_provider_directory.txt` |
| Premier | 0310.0003 | `premier_provider_directory.txt` |
| Value | 0310.0004 | `value_provider_directory.txt` |

Keep the original PDFs and review material private. Use Poppler's
`pdftotext -raw -enc UTF-8 input.pdf output.txt` on each PDF. Preserve page
breaks. Raw reading order keeps a listing together across printed columns.
Use the publication date on the second page for the snapshot date. Retain the
publisher's separate data update and verification dates in the release notes.

Prepare a private JSON review object with two keys.

- `directories` maps each of the four network IDs to a reviewed object.
  Include `sha256` for the exact UTF-8 extract and four integer counts.
  `listings` counts printed NPI entries including repeats. `home_visits` counts
  the NPI entries that name a service area for home visits. `virtual` counts
  virtual and in-home listings without an NPI. `memberships` counts distinct
  pairs of NPI and street address within that network.
- `identities` maps each printed NPI to its active identity from
  `process.tic_roster_refresh.resolve_active_nppes_identities`. Resolve entity
  type and display names only. Every printed NPI must have a resolved identity
  and at least one separately published physical site in its network.

Run the shared [roster preparation](provider-roster-directory.md) command
with the directory of extracts and a new output path.

```sh
python -m process.provider_roster_artifacts \
  --snapshot-date 2026-10-01 --output prepared \
  sharp-health-plan extracts --review review.json
```

The importer uses the street, suite, city, state and ZIP code printed in the
same listing as each NPI. Repeated listings collapse within a network.
A home visit or virtual service area never creates an office. A scope mismatch,
unrecognized listing structure, unresolved identity or changed release count
stops preparation. Only the resulting roster and manifest are needed for the
`sharp-health-plan-roster-directory` import.
