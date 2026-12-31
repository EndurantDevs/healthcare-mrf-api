use crate::compact_model::GROUP_NEGOTIATED_RATE_CHUNKS_ENV;
use crate::compact_model::PROVIDER_GRAPH_V4_ENV;
use crate::compact_model::PROVIDER_GROUP_TAX_IDENTITY_V2_SIDECAR_PATH_ENV;
use crate::compact_model::REQUIRED_SNAPSHOT_ARCH;
use crate::compact_model::V3_COVERAGE_SCOPE_ID_ENV;
use crate::env_bool;
use crate::runtime_env as env;
use ptg2_scanner::dedupe::SharedDedupe;
use ptg2_scanner::tax_identity::load_tin_token_policy_with;
use ptg2_scanner::v3_runs::parse_coverage_scope_id;
use ptg2_scanner::v3_runs::COVERAGE_SCOPE_ID_BYTES;
use std::io;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;

#[derive(Clone, Default)]
pub(crate) struct CopyPathConfig {
    pub(crate) compact: Option<String>,
    pub(crate) manifest_serving: Option<String>,
    pub(crate) manifest_lean_serving: Option<String>,
    pub(crate) v3_serving_run_directory: Option<String>,
    pub(crate) v3_coverage_scope_id: Option<[u8; COVERAGE_SCOPE_ID_BYTES]>,
    pub(crate) manifest_provider_forward_sidecar: Option<String>,
    pub(crate) manifest_provider_inverted_sidecar: Option<String>,
    pub(crate) manifest_provider_set_component_sidecar: Option<String>,
    pub(crate) manifest_provider_component_group_sidecar: Option<String>,
    pub(crate) manifest_provider_group_tax_identity_sidecar: Option<String>,
    pub(crate) manifest_provider_group_tax_identity_v2_sidecar: Option<String>,
    pub(crate) manifest_provider_npi_sidecar: Option<String>,
    pub(crate) manifest_price_forward_sidecar: Option<String>,
    pub(crate) manifest_price_atom: Option<String>,
    pub(crate) manifest_price_set_atom: Option<String>,
    pub(crate) manifest_price_set_summary: Option<String>,
    pub(crate) manifest_provider_group_member: Option<String>,
    pub(crate) manifest_code_count: Option<String>,
    pub(crate) manifest_provider_set_dictionary: Option<String>,
    pub(crate) procedure: Option<String>,
    pub(crate) price_code_set: Option<String>,
    pub(crate) price_atom: Option<String>,
    pub(crate) price_set_entry: Option<String>,
    pub(crate) provider_set: Option<String>,
    pub(crate) provider_set_component: Option<String>,
    pub(crate) provider_set_entry: Option<String>,
    pub(crate) provider_entry_component: Option<String>,
    pub(crate) provider_group_member: Option<String>,
    pub(crate) manifest_only: bool,
}

// This first admission layer is intentionally lexical. The active scanner adds
// canonical-parent and existing-relation identity checks once inputs, secrets,
// concrete worker paths, and run-scoped directories are known.
pub(crate) fn normalized_absolute_lexical_path(path: &str) -> io::Result<PathBuf> {
    normalized_absolute_lexical_path_value(Path::new(path))
}

pub(crate) fn normalized_absolute_lexical_path_value(path: &Path) -> io::Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        env::current_dir()?.join(path)
    };
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if normalized
                    .components()
                    .next_back()
                    .is_some_and(|tail| matches!(tail, Component::Normal(_)))
                {
                    normalized.pop();
                }
            }
            Component::Prefix(_) | Component::RootDir | Component::Normal(_) => {
                normalized.push(component.as_os_str());
            }
        }
    }
    Ok(normalized)
}

pub(crate) fn configured_output_paths(
    paths: &CopyPathConfig,
) -> io::Result<Vec<(&'static str, PathBuf)>> {
    let configured = [
        ("compact", paths.compact.as_deref()),
        ("manifest_serving", paths.manifest_serving.as_deref()),
        (
            "manifest_lean_serving",
            paths.manifest_lean_serving.as_deref(),
        ),
        (
            "manifest_provider_forward_sidecar",
            paths.manifest_provider_forward_sidecar.as_deref(),
        ),
        (
            "manifest_provider_inverted_sidecar",
            paths.manifest_provider_inverted_sidecar.as_deref(),
        ),
        (
            "manifest_provider_set_component_sidecar",
            paths.manifest_provider_set_component_sidecar.as_deref(),
        ),
        (
            "manifest_provider_component_group_sidecar",
            paths.manifest_provider_component_group_sidecar.as_deref(),
        ),
        (
            "manifest_provider_group_tax_identity_sidecar",
            paths
                .manifest_provider_group_tax_identity_sidecar
                .as_deref(),
        ),
        (
            "manifest_provider_group_tax_identity_v2_sidecar",
            paths
                .manifest_provider_group_tax_identity_v2_sidecar
                .as_deref(),
        ),
        (
            "manifest_provider_npi_sidecar",
            paths.manifest_provider_npi_sidecar.as_deref(),
        ),
        (
            "manifest_price_forward_sidecar",
            paths.manifest_price_forward_sidecar.as_deref(),
        ),
        ("manifest_price_atom", paths.manifest_price_atom.as_deref()),
        (
            "manifest_price_set_atom",
            paths.manifest_price_set_atom.as_deref(),
        ),
        (
            "manifest_price_set_summary",
            paths.manifest_price_set_summary.as_deref(),
        ),
        (
            "manifest_provider_group_member",
            paths.manifest_provider_group_member.as_deref(),
        ),
        ("manifest_code_count", paths.manifest_code_count.as_deref()),
        (
            "manifest_provider_set_dictionary",
            paths.manifest_provider_set_dictionary.as_deref(),
        ),
        ("procedure", paths.procedure.as_deref()),
        ("price_code_set", paths.price_code_set.as_deref()),
        ("price_atom", paths.price_atom.as_deref()),
        ("price_set_entry", paths.price_set_entry.as_deref()),
        ("provider_set", paths.provider_set.as_deref()),
        (
            "provider_set_component",
            paths.provider_set_component.as_deref(),
        ),
        ("provider_set_entry", paths.provider_set_entry.as_deref()),
        (
            "provider_entry_component",
            paths.provider_entry_component.as_deref(),
        ),
        (
            "provider_group_member",
            paths.provider_group_member.as_deref(),
        ),
    ];
    configured
        .into_iter()
        .filter_map(|(name, path)| path.map(|path| (name, path)))
        .map(|(name, path)| Ok((name, normalized_absolute_lexical_path(path)?)))
        .collect()
}

fn validate_configured_output_paths_for_tax_identity(paths: &CopyPathConfig) -> io::Result<()> {
    let mut outputs = configured_output_paths(paths)?;
    for (name, path) in [
        (
            "manifest_provider_group_tax_identity_sidecar.building",
            paths
                .manifest_provider_group_tax_identity_sidecar
                .as_deref(),
        ),
        (
            "manifest_provider_group_tax_identity_v2_sidecar.building",
            paths
                .manifest_provider_group_tax_identity_v2_sidecar
                .as_deref(),
        ),
    ] {
        if let Some(path) = path {
            outputs.push((
                name,
                normalized_absolute_lexical_path(&format!("{path}.building"))?,
            ));
        }
    }
    for (index, (left_name, left_path)) in outputs.iter().enumerate() {
        for (right_name, right_path) in &outputs[index + 1..] {
            if left_path == right_path {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("configured output paths for {left_name} and {right_name} must differ"),
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn configured_v4_factor_mode(paths: &CopyPathConfig) -> io::Result<bool> {
    let enabled = env_bool(PROVIDER_GRAPH_V4_ENV, false);
    let has_set_component_path = paths.manifest_provider_set_component_sidecar.is_some();
    let has_component_group_path = paths.manifest_provider_component_group_sidecar.is_some();
    let has_tax_identity_path = paths.manifest_provider_group_tax_identity_sidecar.is_some();
    let has_tax_identity_v2_path = paths
        .manifest_provider_group_tax_identity_v2_sidecar
        .is_some();
    if has_set_component_path != has_component_group_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "V4 provider factor outputs require both set-to-component and component-to-group sidecar paths",
        ));
    }
    if enabled && !has_set_component_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{PROVIDER_GRAPH_V4_ENV} requires both V4 provider factor sidecar paths"),
        ));
    }
    if enabled && !has_tax_identity_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "{PROVIDER_GRAPH_V4_ENV} requires the provider-group tax identity sidecar path"
            ),
        ));
    }
    if !enabled && has_tax_identity_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider-group tax identity output requires V4 provider factor mode",
        ));
    }
    if has_tax_identity_v2_path && !enabled {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider-group tax identity v2 output requires V4 provider factor mode",
        ));
    }
    if has_tax_identity_v2_path && !has_tax_identity_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider-group tax identity v2 output requires the v1 sidecar path",
        ));
    }
    #[cfg(not(unix))]
    if has_tax_identity_path || has_tax_identity_v2_path {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "provider-group tax identity sidecars require Unix file-identity and durability guarantees",
        ));
    }
    if has_tax_identity_path || has_tax_identity_v2_path {
        validate_configured_output_paths_for_tax_identity(paths)?;
    }
    Ok(enabled)
}

pub(crate) fn configured_shared_dedupe(
    worker_count: usize,
    serving_rate_dedupe_enabled: bool,
    factor_mode: bool,
    paired_tax_identity: bool,
) -> io::Result<SharedDedupe> {
    if paired_tax_identity && !factor_mode {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "paired provider tax identity collection requires V4 provider factor mode",
        ));
    }
    if factor_mode {
        let policy = load_tin_token_policy_with(env::READ_VAR)?;
        return Ok(if paired_tax_identity {
            SharedDedupe::new_with_v4_paired_tax_identity(
                worker_count,
                serving_rate_dedupe_enabled,
                policy,
            )
        } else {
            SharedDedupe::new_with_v4_tax_identity(
                worker_count,
                serving_rate_dedupe_enabled,
                policy,
            )
        });
    }
    Ok(SharedDedupe::new_with_serving_rate_dedupe(
        worker_count,
        serving_rate_dedupe_enabled,
    ))
}

impl CopyPathConfig {
    pub(crate) fn from_env() -> io::Result<Self> {
        let snapshot_arch = env::var("HLTHPRT_PTG2_SNAPSHOT_ARCH").map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("HLTHPRT_PTG2_SNAPSHOT_ARCH must be exactly {REQUIRED_SNAPSHOT_ARCH}"),
            )
        })?;
        if snapshot_arch != REQUIRED_SNAPSHOT_ARCH {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("HLTHPRT_PTG2_SNAPSHOT_ARCH must be exactly {REQUIRED_SNAPSHOT_ARCH}"),
            ));
        }
        if env_bool(GROUP_NEGOTIATED_RATE_CHUNKS_ENV, false) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{GROUP_NEGOTIATED_RATE_CHUNKS_ENV} must be false for strict V3 exact source multiplicity"
                ),
            ));
        }
        let v3_serving_run_directory =
            env_path("HLTHPRT_PTG2_V3_SERVING_RUN_DIR").ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "HLTHPRT_PTG2_V3_SERVING_RUN_DIR must be set explicitly",
                )
            })?;
        let v3_coverage_scope_id =
            parse_coverage_scope_id(&env::var(V3_COVERAGE_SCOPE_ID_ENV).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{V3_COVERAGE_SCOPE_ID_ENV} must be set explicitly"),
                )
            })?)?;

        let config = Self {
            v3_serving_run_directory: Some(v3_serving_run_directory),
            v3_coverage_scope_id: Some(v3_coverage_scope_id),
            manifest_provider_forward_sidecar: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_FORWARD_SIDECAR_PATH",
            ),
            manifest_provider_inverted_sidecar: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_INVERTED_SIDECAR_PATH",
            ),
            manifest_provider_set_component_sidecar: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_SET_COMPONENT_SIDECAR_PATH",
            ),
            manifest_provider_component_group_sidecar: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_COMPONENT_GROUP_SIDECAR_PATH",
            ),
            manifest_provider_group_tax_identity_sidecar: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_GROUP_TAX_IDENTITY_SIDECAR_PATH",
            ),
            manifest_provider_group_tax_identity_v2_sidecar: env_path(
                PROVIDER_GROUP_TAX_IDENTITY_V2_SIDECAR_PATH_ENV,
            ),
            manifest_price_atom: env_path("HLTHPRT_PTG2_MANIFEST_PRICE_ATOM_COPY_PATH"),
            manifest_price_set_atom: env_path("HLTHPRT_PTG2_MANIFEST_PRICE_SET_ATOM_COPY_PATH"),
            manifest_price_set_summary: env_path(
                "HLTHPRT_PTG2_MANIFEST_PRICE_SET_SUMMARY_COPY_PATH",
            ),
            manifest_provider_group_member: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_GROUP_MEMBER_COPY_PATH",
            ),
            manifest_provider_set_dictionary: env_path(
                "HLTHPRT_PTG2_MANIFEST_PROVIDER_SET_DICTIONARY_COPY_PATH",
            ),
            manifest_only: true,
            ..Self::default()
        };
        configured_v4_factor_mode(&config)?;
        Ok(config)
    }

    pub(crate) fn has_file_paths(&self) -> bool {
        self.compact.is_some()
            || self.manifest_serving.is_some()
            || self.manifest_lean_serving.is_some()
            || self.v3_serving_run_directory.is_some()
            || self.has_manifest_sidecar_paths()
            || self.manifest_price_atom.is_some()
            || self.manifest_price_set_atom.is_some()
            || self.manifest_price_set_summary.is_some()
            || self.manifest_provider_group_member.is_some()
            || self.manifest_code_count.is_some()
            || self.manifest_provider_set_dictionary.is_some()
            || self.procedure.is_some()
            || self.price_code_set.is_some()
            || self.price_atom.is_some()
            || self.price_set_entry.is_some()
            || self.provider_set.is_some()
            || self.provider_set_component.is_some()
            || self.provider_set_entry.is_some()
            || self.provider_entry_component.is_some()
            || self.provider_group_member.is_some()
    }

    pub(crate) fn has_manifest_sidecar_paths(&self) -> bool {
        self.manifest_provider_forward_sidecar.is_some()
            || self.manifest_provider_inverted_sidecar.is_some()
            || self.manifest_provider_set_component_sidecar.is_some()
            || self.manifest_provider_component_group_sidecar.is_some()
            || self.manifest_provider_group_tax_identity_sidecar.is_some()
            || self
                .manifest_provider_group_tax_identity_v2_sidecar
                .is_some()
            || self.manifest_provider_npi_sidecar.is_some()
            || self.manifest_price_forward_sidecar.is_some()
    }

    pub(crate) fn for_worker(&self, worker_id: usize) -> Self {
        let suffix = format!(".worker{:04}", worker_id);
        Self {
            compact: self.compact.as_ref().map(|path| format!("{path}{suffix}")),
            manifest_serving: self
                .manifest_serving
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_lean_serving: self
                .manifest_lean_serving
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            v3_serving_run_directory: self.v3_serving_run_directory.clone(),
            v3_coverage_scope_id: self.v3_coverage_scope_id,
            manifest_provider_forward_sidecar: self.manifest_provider_forward_sidecar.clone(),
            manifest_provider_inverted_sidecar: self.manifest_provider_inverted_sidecar.clone(),
            manifest_provider_set_component_sidecar: self
                .manifest_provider_set_component_sidecar
                .clone(),
            manifest_provider_component_group_sidecar: self
                .manifest_provider_component_group_sidecar
                .clone(),
            manifest_provider_group_tax_identity_sidecar: self
                .manifest_provider_group_tax_identity_sidecar
                .clone(),
            manifest_provider_group_tax_identity_v2_sidecar: self
                .manifest_provider_group_tax_identity_v2_sidecar
                .clone(),
            manifest_provider_npi_sidecar: self.manifest_provider_npi_sidecar.clone(),
            manifest_price_forward_sidecar: self.manifest_price_forward_sidecar.clone(),
            manifest_price_atom: self
                .manifest_price_atom
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_price_set_atom: self
                .manifest_price_set_atom
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_price_set_summary: self
                .manifest_price_set_summary
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_provider_group_member: self
                .manifest_provider_group_member
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_code_count: self
                .manifest_code_count
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_provider_set_dictionary: self
                .manifest_provider_set_dictionary
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            procedure: self
                .procedure
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            price_code_set: self
                .price_code_set
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            price_atom: self
                .price_atom
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            price_set_entry: self
                .price_set_entry
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            provider_set: self
                .provider_set
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            provider_set_component: self
                .provider_set_component
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            provider_set_entry: self
                .provider_set_entry
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            provider_entry_component: self
                .provider_entry_component
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            provider_group_member: self
                .provider_group_member
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_only: self.manifest_only,
        }
    }

    pub(crate) fn for_provider_refs(&self) -> Self {
        let suffix = ".provider_refs";
        Self {
            compact: None,
            manifest_serving: None,
            manifest_lean_serving: None,
            v3_serving_run_directory: None,
            v3_coverage_scope_id: None,
            manifest_provider_forward_sidecar: None,
            manifest_provider_inverted_sidecar: None,
            manifest_provider_set_component_sidecar: self
                .manifest_provider_set_component_sidecar
                .clone(),
            manifest_provider_component_group_sidecar: self
                .manifest_provider_component_group_sidecar
                .clone(),
            manifest_provider_group_tax_identity_sidecar: self
                .manifest_provider_group_tax_identity_sidecar
                .clone(),
            manifest_provider_group_tax_identity_v2_sidecar: self
                .manifest_provider_group_tax_identity_v2_sidecar
                .clone(),
            manifest_provider_npi_sidecar: None,
            manifest_price_forward_sidecar: None,
            manifest_price_atom: None,
            manifest_price_set_atom: None,
            manifest_price_set_summary: None,
            manifest_provider_group_member: self
                .manifest_provider_group_member
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_code_count: None,
            manifest_provider_set_dictionary: None,
            procedure: None,
            price_code_set: None,
            price_atom: None,
            price_set_entry: None,
            provider_set: None,
            provider_set_component: None,
            provider_set_entry: None,
            provider_entry_component: None,
            provider_group_member: self
                .provider_group_member
                .as_ref()
                .map(|path| format!("{path}{suffix}")),
            manifest_only: self.manifest_only,
        }
    }
}

pub(crate) fn worker_owned_output_paths(
    paths: &CopyPathConfig,
) -> io::Result<Vec<(&'static str, PathBuf)>> {
    let configured = [
        ("compact", paths.compact.as_deref()),
        ("manifest_serving", paths.manifest_serving.as_deref()),
        (
            "manifest_lean_serving",
            paths.manifest_lean_serving.as_deref(),
        ),
        ("manifest_price_atom", paths.manifest_price_atom.as_deref()),
        (
            "manifest_price_set_atom",
            paths.manifest_price_set_atom.as_deref(),
        ),
        (
            "manifest_price_set_summary",
            paths.manifest_price_set_summary.as_deref(),
        ),
        (
            "manifest_provider_group_member",
            paths.manifest_provider_group_member.as_deref(),
        ),
        ("manifest_code_count", paths.manifest_code_count.as_deref()),
        (
            "manifest_provider_set_dictionary",
            paths.manifest_provider_set_dictionary.as_deref(),
        ),
        ("procedure", paths.procedure.as_deref()),
        ("price_code_set", paths.price_code_set.as_deref()),
        ("price_atom", paths.price_atom.as_deref()),
        ("price_set_entry", paths.price_set_entry.as_deref()),
        ("provider_set", paths.provider_set.as_deref()),
        (
            "provider_set_component",
            paths.provider_set_component.as_deref(),
        ),
        ("provider_set_entry", paths.provider_set_entry.as_deref()),
        (
            "provider_entry_component",
            paths.provider_entry_component.as_deref(),
        ),
        (
            "provider_group_member",
            paths.provider_group_member.as_deref(),
        ),
    ];
    configured
        .into_iter()
        .filter_map(|(name, path)| path.map(|path| (name, path)))
        .map(|(name, path)| Ok((name, normalized_absolute_lexical_path(path)?)))
        .collect()
}

pub(crate) fn is_rotated_worker_output(candidate: &Path, worker_output: &Path) -> bool {
    if candidate.parent() != worker_output.parent() {
        return false;
    }
    let (Some(candidate_name), Some(worker_name)) = (
        candidate.file_name().and_then(|name| name.to_str()),
        worker_output.file_name().and_then(|name| name.to_str()),
    ) else {
        return false;
    };
    let Some(rotation) = candidate_name
        .strip_prefix(worker_name)
        .and_then(|suffix| suffix.strip_prefix(".part"))
        .and_then(|suffix| suffix.strip_suffix(".ready"))
    else {
        return false;
    };
    rotation.len() >= 6 && rotation.bytes().all(|byte| byte.is_ascii_digit())
}

fn env_path(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}
