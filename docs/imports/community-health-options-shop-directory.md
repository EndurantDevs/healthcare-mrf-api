# Community Health Options 2026 SHOP provider directory

The `community-health-options-shop-2026` source reconciles the insurer's provider
directory against the Maine 2026 State-based Exchange SHOP plan roster. Each
provider association must supply the exact eligible plan ID, the 2026 year and
the publisher's tier.

The importer streams the full declared directory to an isolated local capture.
It checks the source files against their observed versions and requires 2026
membership evidence for every eligible plan, every declared primary tier, and
every declared tier unless a non-primary tier on a multi-year plan is observed
exclusively in another declared plan year across valid provider records and
absent from 2026 across all eligible plans. Only 2026 network tiers and
memberships are emitted to the standard directory candidate writer.

The source is explicitly selected and date-scoped to the 2026 SHOP contract.
Individual, off-exchange and 2027 plan membership requires separate evidence.
