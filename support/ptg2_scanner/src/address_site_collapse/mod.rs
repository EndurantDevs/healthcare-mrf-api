//! Closed-world unit-signature parsing and deterministic same-site office collapse planning.

mod planner;
mod range_scan;
mod scan;
mod signature;
#[cfg(test)]
mod tests;

pub const ADDRESS_SITE_COLLAPSE_VERSION: &str = "address_site_collapse.v1";

pub use planner::{plan_same_site_collapse, SiteCollapseGroupInput, SiteCollapseRowInput};
pub use signature::{parse_unit_signature, UnitSignature};
