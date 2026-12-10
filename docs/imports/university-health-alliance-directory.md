# University Health Alliance provider directory

The `university-health-alliance-directory` source imports University Health
Alliance's (UHA) public provider directory for Hawaii.

## Sources

- The directory search API supplies one row per provider and service location
  for each of six islands. It has no National Provider Identifier (NPI).
- The publisher's Transparency in Coverage files supply the contracted NPIs and
  the one network name, **UHA Participating Providers**. The group plans in the
  index share the same files, so the import does not split the network by plan.

All requests go to one origin through the source's proxy route.

## Completeness

The import accepts an island only when its distinct provider locations equal the
publisher's declared total. The publisher can show one of several rows with the
same name on two pages and never show another one. The import then searches for
the repeated names to find the hidden rows. All pages must come from one daily
snapshot. If the
publisher replaces the snapshot during the capture, the import starts again. The
import fails when the contracted list is short or names another network.

## NPI matching

The shared medical resolver matches a clinician to one active individual NPI or
to none. The import accepts a match by name and address, premises or phone. It
accepts a match by name and ZIP code, or by a name that is unique in the state,
only when the NPI is on the publisher's contracted list. It rejects all other
matches. The run proof records the count for each tier.

A row without an accepted match keeps only the publisher's identifier.
Facilities, pharmacies and suppliers also keep only that identifier.

## Retries

Pages, contracted NPIs and projected resources remain in the private capture for
the acquisition. A retry continues from the completed steps.
