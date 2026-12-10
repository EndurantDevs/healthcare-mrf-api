# Community Health Options 2026 SHOP provider directory

The `community-health-options-shop-2026` source reconciles the insurer's provider
directory against the Maine 2026 State-based Exchange SHOP plan roster. Each
provider association must supply the exact eligible plan ID, the 2026 year and
the publisher's tier.

The importer streams the full declared directory to an isolated local capture.
It checks the source files against their observed versions and requires
membership evidence for every eligible plan and every tier declared by the
issuer. The standard directory candidate writer consumes the completed capture.

The source is explicitly selected and date-scoped to the 2026 SHOP contract.
Individual, off-exchange and 2027 plan membership requires separate evidence.
