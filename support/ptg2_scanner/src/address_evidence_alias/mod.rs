//! Native derivation for reviewed evidence-gated address aliases.

use crate::address_canon::{
    address_evidence_features, address_evidence_is_pmb, address_evidence_route_marker,
    address_evidence_token_is_directional, address_evidence_token_is_suffix,
    address_evidence_unit_parts, address_evidence_unit_prefix, canonicalize_address,
    decode_copy_field, is_guarded_route_matcher_prefix, AddressEvidenceFeatures, CanonicalAddress,
};
use crate::copy_format::{pg_text_copy_field, write_copy_fields};
use crate::npi_identifier::{npi_validity, NpiValidity};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::time::Instant;

pub const ADDRESS_EVIDENCE_ALIAS_NATIVE_CONTRACT: &str = "address_evidence_alias_native_v2";

include!("types.rs");
include!("matching.rs");
include!("pipeline.rs");
include!("runner.rs");

/// Pre-parsed archive target for runtime revalidation of `evidence_gated_address_match_v1` aliases.
#[derive(Debug, Clone)]
pub struct EvidenceAliasTarget {
    inner: ArchiveRow,
}

impl EvidenceAliasTarget {
    pub fn from_raw(
        address_key: String,
        first: Option<String>,
        second: Option<String>,
        city: Option<String>,
        state: Option<String>,
        postal: Option<String>,
        country: Option<String>,
    ) -> Self {
        let canonical = canonicalize_address(
            first.as_deref(),
            second.as_deref(),
            city.as_deref(),
            state.as_deref(),
            postal.as_deref(),
            country.as_deref(),
        );
        let raw = RawAddress {
            first,
            second,
            city,
            state,
            postal,
            country,
        };
        let inner = build_archive_row(ArchiveInput {
            key: Some(address_key),
            identity: canonical.identity_key,
            precision: Some("street".to_owned()),
            raw,
            strict_bits: 0,
            merged: false,
            stored_state: canonical.state_code,
            stored_zip: canonical.zip5,
        });
        Self { inner }
    }

    pub fn matches_source(
        &self,
        first: Option<&str>,
        second: Option<&str>,
        city: Option<&str>,
        state: Option<&str>,
        postal: Option<&str>,
        country: Option<&str>,
    ) -> bool {
        let raw = RawAddress {
            first: first.map(str::to_owned),
            second: second.map(str::to_owned),
            city: city.map(str::to_owned),
            state: state.map(str::to_owned),
            postal: postal.map(str::to_owned),
            country: country.map(str::to_owned),
        };
        let source_row = build_archive_row(ArchiveInput {
            key: None,
            identity: None,
            precision: Some("street".to_owned()),
            raw,
            strict_bits: 0,
            merged: false,
            stored_state: None,
            stored_zip: None,
        });
        match_pair(&source_row, &self.inner).is_some()
    }
}

#[cfg(test)]
mod tests;
