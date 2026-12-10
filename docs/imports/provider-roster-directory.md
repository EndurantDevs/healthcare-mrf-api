# Provider roster directory imports

Each source accepts a complete, authorized release with one row per provider,
service location, and network. The source must identify the exact plan or
network, and the exact site when it publishes service locations. Retain the
publisher's evidence for the release, scope, effective dates, exclusions, and
totals in the operator's private records.

The roster preparation command supports plan-scoped Medicare Plan Finder JSON,
Alliance demographics with an approved same-release site and provider crosswalk,
and already mapped CSV from a roster publisher. Run
`python -m process.provider_roster_artifacts --help` for the working commands.
The command writes `manifest.json` and `roster.csv` to a new directory only after
checking the complete roster. Every declared network must have a positive row
count. Missing site or network evidence requires correction at the source.

For a Medicare release with reviewed data exceptions, the private `--review`
file pairs each exact plan ID with its raw file SHA-256 and expected exclusion
counts. The reviewed NPI identities can supply canonical display names or
confirm the entity type. The parser compares actual exclusions with the review
before it emits memberships and preserves the plan's original site scope.

The Alliance demographics file names no network. Its crosswalk needs one entry
for every active, publishable listing: either the exact network code supported
by publisher evidence for that listing, or an empty code that excludes it. Do
not infer a Premier tier from an in-network file whose provider list is the same
for every network. `NOPUBLISH` applies to one listing, so a practitioner can be
hidden at some sites only. Exclude a listing whose rows disagree on that flag.

The CSV requires `network_id`, `provider_type`, `npi`, `site_id`,
`address_line1`, `city`, `state`, and `postal_code`. Practitioners need
`first_name` and `last_name`, and facilities need `organization_name`.
`address_line2` is optional. If the publisher gives no service locations for the
whole release, leave every site and address field blank. The import then writes
provider-level memberships with no `Location` resources. A release that names
sites for only some rows fails. When the publisher defines a validity interval,
provide both `effective_start` and `effective_end` as ISO calendar dates.

The `tic-in-network` command builds networks from published Transparency in
Coverage in-network rate files. An NPI is a member only when a negotiated rate
references its provider group. Work in two steps:

1. `python -m process.tic_network_roster RATE_FILE > members.txt` streams one
   gzip or zip rate file and prints its members. Groups without a rate and NPIs
   with an invalid check digit are excluded. `--exclude-network-name` also skips
   the groups that the publisher labels only with that name. A rated group
   without a definition stops the command, unless `--undefined-groups` gives the
   reviewed number of such groups. Standard error reports every exclusion count.
2. `python -m process.provider_roster_artifacts ... tic-in-network IDENTITIES
   --members ID members.txt` writes the artifact. Repeat `--members` with the
   same network ID to combine several rate files into one network.

`IDENTITIES` is a private JSON object that maps every member to a reviewed
registry identity, or to `null` when the registry does not know the NPI or has
deactivated it. Rate files give no service locations, so do not add registry
addresses to them. [Rate-file provider networks](rate-file-provider-networks.md)
lists the publishers that use this route.

Mount the completed artifact under `HLTHPRT_PROVIDER_ROSTER_INPUT_ROOT` in the
directory named for the source ID. Restrict write access to the authorized
operator and scope read access to the data's approved use. In trusted worker
configuration, set `HLTHPRT_PROVIDER_ROSTER_RELEASES_JSON` to an object mapping
source IDs to lists of authorized manifest SHA-256 values. The first digest
is the current release. Any later digests allow retries of retained captures.
Select the single source's
ordinary deferred M5 acquisition route. Its worker verifies the manifest and
complete CSV, uses bounded COPY into the isolated candidate, and retains the
verified input for retries of that acquisition. A new release uses a new
acquisition root.

After candidate validation, use the named directory edition publisher. Enroll
the published edition through the approved FHIR network catalog and generation
flow. Bind exact publisher network identifiers and compare accepted site and
membership counts before promotion. Before authorizing a replacement digest,
compare its network scope with the current edition and account for any omitted
network. Before promoting a generation that uses
future-dated memberships, verify the generation's effective date and provider
search behavior. Keep the current generation serving if any gate fails.
