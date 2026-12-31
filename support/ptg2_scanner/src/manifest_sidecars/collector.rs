use super::npi_member_id;
use super::provider_component_global_id_from_hash;
use super::ManifestPairSpool;
use crate::compact_model::price_set_global_id;
use crate::compact_model::PriceSetLite;
use crate::copy_paths::CopyPathConfig;
use ptg2_scanner::dedupe::provider_group_global_id_from_hash;
use ptg2_scanner::manifest::normalized_sidecar_entries;
use ptg2_scanner::manifest::GlobalId128;
use ptg2_scanner::manifest::SidecarEntry;
use std::collections::BTreeMap;
use std::io;

pub(crate) struct ManifestSidecarSpools {
    pub(crate) provider_forward: Option<ManifestPairSpool>,
    pub(crate) provider_inverted: Option<ManifestPairSpool>,
    pub(crate) provider_set_component: Option<ManifestPairSpool>,
    pub(crate) provider_component_group: Option<ManifestPairSpool>,
    pub(crate) provider_npi: Option<ManifestPairSpool>,
    pub(crate) price_forward: Option<ManifestPairSpool>,
}

impl ManifestSidecarSpools {
    pub(crate) fn for_paths(paths: &CopyPathConfig) -> io::Result<Self> {
        Ok(Self {
            provider_forward: manifest_pair_spool_if(
                paths.manifest_provider_forward_sidecar.is_some(),
                "provider_forward",
            )?,
            provider_inverted: manifest_pair_spool_if(
                paths.manifest_provider_inverted_sidecar.is_some(),
                "provider_inverted",
            )?,
            provider_set_component: manifest_pair_spool_if(
                paths.manifest_provider_set_component_sidecar.is_some(),
                "provider_set_component",
            )?,
            provider_component_group: manifest_pair_spool_if(
                paths.manifest_provider_component_group_sidecar.is_some(),
                "provider_component_group",
            )?,
            provider_npi: manifest_pair_spool_if(
                paths.manifest_provider_npi_sidecar.is_some(),
                "provider_npi",
            )?,
            price_forward: manifest_pair_spool_if(
                paths.manifest_price_forward_sidecar.is_some(),
                "price_forward",
            )?,
        })
    }

    #[cfg(test)]
    pub(crate) fn all() -> io::Result<Self> {
        Ok(Self {
            provider_forward: Some(ManifestPairSpool::new("provider_forward")?),
            provider_inverted: Some(ManifestPairSpool::new("provider_inverted")?),
            provider_set_component: Some(ManifestPairSpool::new("provider_set_component")?),
            provider_component_group: Some(ManifestPairSpool::new("provider_component_group")?),
            provider_npi: Some(ManifestPairSpool::new("provider_npi")?),
            price_forward: Some(ManifestPairSpool::new("price_forward")?),
        })
    }
}

fn manifest_pair_spool_if(enabled: bool, kind: &str) -> io::Result<Option<ManifestPairSpool>> {
    enabled.then(|| ManifestPairSpool::new(kind)).transpose()
}

#[derive(Default)]
pub(crate) struct ManifestSidecarCollector {
    pub(crate) provider_forward: BTreeMap<GlobalId128, Vec<GlobalId128>>,
    pub(crate) provider_inverted: BTreeMap<GlobalId128, Vec<GlobalId128>>,
    pub(crate) provider_set_component: BTreeMap<GlobalId128, Vec<GlobalId128>>,
    pub(crate) provider_component_group: BTreeMap<GlobalId128, Vec<GlobalId128>>,
    pub(crate) provider_npi: BTreeMap<GlobalId128, Vec<GlobalId128>>,
    pub(crate) price_forward: BTreeMap<GlobalId128, Vec<GlobalId128>>,
    pub(crate) spools: Option<ManifestSidecarSpools>,
}

impl ManifestSidecarCollector {
    pub(crate) fn for_import(paths: &CopyPathConfig) -> io::Result<Self> {
        Ok(Self {
            spools: Some(ManifestSidecarSpools::for_paths(paths)?),
            ..Self::default()
        })
    }

    pub(crate) fn record_provider_set(
        &mut self,
        provider_set_global_id: GlobalId128,
        provider_group_hashes: &[i64],
        provider_component_hashes: &[i64],
        provider_npis: &[i64],
    ) -> io::Result<()> {
        let mut provider_group_ids: Vec<GlobalId128> = provider_group_hashes
            .iter()
            .map(|hash| provider_group_global_id_from_hash(*hash))
            .collect();
        provider_group_ids.sort_unstable();
        provider_group_ids.dedup();
        if let Some(spools) = self.spools.as_mut() {
            for provider_group_id in provider_group_ids.iter().copied() {
                if let Some(spool) = spools.provider_forward.as_mut() {
                    spool.push(provider_set_global_id, provider_group_id)?;
                }
                if let Some(spool) = spools.provider_inverted.as_mut() {
                    spool.push(provider_group_id, provider_set_global_id)?;
                }
            }
        } else {
            self.provider_forward
                .entry(provider_set_global_id)
                .or_default()
                .extend(provider_group_ids.iter().copied());
            for provider_group_id in provider_group_ids {
                self.provider_inverted
                    .entry(provider_group_id)
                    .or_default()
                    .push(provider_set_global_id);
            }
        }
        let mut provider_component_ids: Vec<GlobalId128> = provider_component_hashes
            .iter()
            .map(|hash| provider_component_global_id_from_hash(*hash))
            .collect();
        provider_component_ids.sort_unstable();
        provider_component_ids.dedup();
        if let Some(spools) = self.spools.as_mut() {
            if let Some(spool) = spools.provider_set_component.as_mut() {
                for provider_component_id in provider_component_ids {
                    spool.push(provider_set_global_id, provider_component_id)?;
                }
            }
        } else {
            self.provider_set_component
                .entry(provider_set_global_id)
                .or_default()
                .extend(provider_component_ids);
        }
        let provider_npi_ids = provider_npis
            .iter()
            .copied()
            .filter(|npi| *npi > 0)
            .map(npi_member_id)
            .collect::<Vec<_>>();
        if let Some(spools) = self.spools.as_mut() {
            if let Some(spool) = spools.provider_npi.as_mut() {
                for provider_npi_id in provider_npi_ids {
                    spool.push(provider_set_global_id, provider_npi_id)?;
                }
            }
        } else {
            self.provider_npi
                .entry(provider_set_global_id)
                .or_default()
                .extend(provider_npi_ids);
        }
        Ok(())
    }

    pub(crate) fn record_provider_component(
        &mut self,
        provider_component_hash: i64,
        provider_group_hashes: &[i64],
    ) -> io::Result<()> {
        let provider_component_id = provider_component_global_id_from_hash(provider_component_hash);
        let mut provider_group_ids: Vec<GlobalId128> = provider_group_hashes
            .iter()
            .map(|hash| provider_group_global_id_from_hash(*hash))
            .collect();
        provider_group_ids.sort_unstable();
        provider_group_ids.dedup();
        if let Some(spools) = self.spools.as_mut() {
            if let Some(spool) = spools.provider_component_group.as_mut() {
                for provider_group_id in provider_group_ids {
                    spool.push(provider_component_id, provider_group_id)?;
                }
            }
        } else {
            self.provider_component_group
                .entry(provider_component_id)
                .or_default()
                .extend(provider_group_ids);
        }
        Ok(())
    }

    pub(crate) fn record_price_set(&mut self, price_set: &PriceSetLite) -> io::Result<()> {
        let price_set_global_id = price_set_global_id(price_set);
        if let Some(spools) = self.spools.as_mut() {
            if let Some(spool) = spools.price_forward.as_mut() {
                for &price_atom_id in &price_set.atom_ids {
                    spool.push(price_set_global_id, price_atom_id)?;
                }
            }
        } else {
            self.price_forward
                .entry(price_set_global_id)
                .or_default()
                .extend(price_set.atom_ids.iter().copied());
        }
        Ok(())
    }

    pub(crate) fn provider_forward_entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        if let Some(spool) = self
            .spools
            .as_mut()
            .and_then(|spools| spools.provider_forward.as_mut())
        {
            return spool.entries();
        }
        Ok(normalized_sidecar_entries(self.provider_forward.clone()))
    }

    pub(crate) fn provider_inverted_entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        if let Some(spool) = self
            .spools
            .as_mut()
            .and_then(|spools| spools.provider_inverted.as_mut())
        {
            return spool.entries();
        }
        Ok(normalized_sidecar_entries(self.provider_inverted.clone()))
    }

    pub(crate) fn provider_set_component_entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        if let Some(spool) = self
            .spools
            .as_mut()
            .and_then(|spools| spools.provider_set_component.as_mut())
        {
            return spool.entries();
        }
        Ok(normalized_sidecar_entries(
            self.provider_set_component.clone(),
        ))
    }

    pub(crate) fn provider_component_group_entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        if let Some(spool) = self
            .spools
            .as_mut()
            .and_then(|spools| spools.provider_component_group.as_mut())
        {
            return spool.entries();
        }
        Ok(normalized_sidecar_entries(
            self.provider_component_group.clone(),
        ))
    }

    pub(crate) fn provider_npi_entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        if let Some(spool) = self
            .spools
            .as_mut()
            .and_then(|spools| spools.provider_npi.as_mut())
        {
            return spool.entries();
        }
        Ok(normalized_sidecar_entries(self.provider_npi.clone()))
    }

    pub(crate) fn price_forward_entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        if let Some(spool) = self
            .spools
            .as_mut()
            .and_then(|spools| spools.price_forward.as_mut())
        {
            return spool.entries();
        }
        Ok(normalized_sidecar_entries(self.price_forward.clone()))
    }

    pub(crate) fn write_spooled_standard_sidecar(
        &mut self,
        sidecar_name: &str,
        path: &str,
        dense_members: bool,
    ) -> io::Result<Option<(u64, u64)>> {
        let Some(spools) = self.spools.as_mut() else {
            return Ok(None);
        };
        let spool = match sidecar_name {
            "provider_forward" => spools.provider_forward.as_mut(),
            "provider_inverted" => spools.provider_inverted.as_mut(),
            "provider_set_component" => spools.provider_set_component.as_mut(),
            "provider_component_group" => spools.provider_component_group.as_mut(),
            "provider_npi" => spools.provider_npi.as_mut(),
            "price_forward" => spools.price_forward.as_mut(),
            _ => return Ok(None),
        };
        let Some(spool) = spool else {
            return Ok(None);
        };
        let metrics = if dense_members {
            spool.write_dense_sidecar(path)?
        } else {
            spool.write_standard_sidecar(path)?
        };
        Ok(Some(metrics))
    }
}
