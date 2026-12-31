use crate::copy_paths::configured_output_paths;
use crate::copy_paths::is_rotated_worker_output;
use crate::copy_paths::normalized_absolute_lexical_path;
use crate::copy_paths::normalized_absolute_lexical_path_value;
use crate::copy_paths::worker_owned_output_paths;
use crate::copy_paths::CopyPathConfig;
use std::io;
use std::path::Path;
use std::path::PathBuf;

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ExistingPathIdentity {
    pub(crate) device: u64,
    pub(crate) inode: u64,
}

#[cfg(not(unix))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ExistingPathIdentity;

pub(crate) fn existing_path_identity(path: &Path) -> io::Result<Option<ExistingPathIdentity>> {
    let metadata = match std::fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    #[cfg(unix)]
    {
        Ok(existing_metadata_identity(&metadata))
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        Ok(None)
    }
}

#[cfg(unix)]
pub(crate) fn existing_metadata_identity(
    metadata: &std::fs::Metadata,
) -> Option<ExistingPathIdentity> {
    use std::os::unix::fs::MetadataExt;

    Some(ExistingPathIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

pub(crate) fn publication_coordinate(path: &Path) -> io::Result<PathBuf> {
    let lexical = normalized_absolute_lexical_path_value(path)?;
    let parent = lexical
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let file_name = lexical.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "configured tax identity path is missing its file name",
        )
    })?;
    Ok(std::fs::canonicalize(parent)?.join(file_name))
}

fn resolved_existing_path(path: &Path, publication: &Path) -> io::Result<PathBuf> {
    match std::fs::canonicalize(path) {
        Ok(canonical) => Ok(canonical),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(publication.to_path_buf()),
        Err(error) => Err(error),
    }
}

pub(crate) struct RuntimeCollisionPath {
    pub(crate) lexical: PathBuf,
    publication: PathBuf,
    pub(crate) resolved_existing: PathBuf,
    pub(crate) existing_identity: Option<ExistingPathIdentity>,
}

impl RuntimeCollisionPath {
    pub(crate) fn new(path: &Path) -> io::Result<Self> {
        let unavailable = || {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "tax identity collision coordinate could not be resolved",
            )
        };
        let publication = publication_coordinate(path).map_err(|_| unavailable())?;
        Ok(Self {
            lexical: normalized_absolute_lexical_path_value(path).map_err(|_| unavailable())?,
            resolved_existing: resolved_existing_path(path, &publication)
                .map_err(|_| unavailable())?,
            publication,
            existing_identity: existing_path_identity(path).map_err(|_| unavailable())?,
        })
    }

    pub(crate) fn conflicts_with(&self, other: &Self) -> bool {
        self.lexical == other.lexical
            || self.publication == other.publication
            || self.resolved_existing == other.resolved_existing
            || self.publication == other.resolved_existing
            || self.resolved_existing == other.publication
            || self
                .existing_identity
                .zip(other.existing_identity)
                .is_some_and(|(left, right)| left == right)
            || is_rotated_worker_output(&self.lexical, &other.lexical)
            || is_rotated_worker_output(&self.publication, &other.publication)
    }
}

pub(crate) fn validate_runtime_tax_identity_output_paths(
    paths: &CopyPathConfig,
    input_path: &Path,
    token_secret_path: &Path,
    source_witness_scratch_path: Option<&Path>,
    worker_count: usize,
    provider_ref_worker_count: usize,
) -> io::Result<()> {
    if paths.manifest_provider_group_tax_identity_sidecar.is_none()
        && paths
            .manifest_provider_group_tax_identity_v2_sidecar
            .is_none()
    {
        return Ok(());
    }
    let mut protected = Vec::with_capacity(4);
    for (name, path) in [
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
    ] {
        if let Some(path) = path {
            protected.push((name, RuntimeCollisionPath::new(Path::new(path))?));
            protected.push((
                if name == "manifest_provider_group_tax_identity_sidecar" {
                    "manifest_provider_group_tax_identity_sidecar.building"
                } else {
                    "manifest_provider_group_tax_identity_v2_sidecar.building"
                },
                RuntimeCollisionPath::new(Path::new(&format!("{path}.building")))?,
            ));
        }
    }
    for (index, (left_name, left_path)) in protected.iter().enumerate() {
        for (right_name, right_path) in &protected[index + 1..] {
            if left_path.conflicts_with(right_path) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "configured tax identity outputs {left_name} and {right_name} conflict"
                    ),
                ));
            }
        }
    }

    let mut derived = vec![
        (
            "raw_input".to_string(),
            RuntimeCollisionPath::new(input_path)?,
        ),
        (
            "token_secret".to_string(),
            RuntimeCollisionPath::new(token_secret_path)?,
        ),
    ];
    for (name, path) in configured_output_paths(paths)? {
        if matches!(
            name,
            "manifest_provider_group_tax_identity_sidecar"
                | "manifest_provider_group_tax_identity_v2_sidecar"
        ) {
            continue;
        }
        derived.push((format!("{name}.final"), RuntimeCollisionPath::new(&path)?));
    }
    for worker_id in 0..worker_count.max(1) {
        for (name, path) in worker_owned_output_paths(&paths.for_worker(worker_id))? {
            derived.push((
                format!("{name}.worker{worker_id:04}"),
                RuntimeCollisionPath::new(&path)?,
            ));
        }
    }
    let provider_ref_paths = paths.for_provider_refs();
    for worker_id in 0..provider_ref_worker_count.max(1) {
        for (name, path) in worker_owned_output_paths(&provider_ref_paths.for_worker(worker_id))? {
            derived.push((
                format!("{name}.provider_refs.worker{worker_id:04}"),
                RuntimeCollisionPath::new(&path)?,
            ));
        }
    }

    for (protected_name, protected_path) in &protected {
        for (derived_name, derived_path) in &derived {
            if protected_path.conflicts_with(derived_path) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "configured tax identity output {protected_name} conflicts with {derived_name}"
                    ),
                ));
            }
        }
    }

    let mut reserved_directories = Vec::with_capacity(2);
    if let Some(path) = paths.v3_serving_run_directory.as_deref() {
        reserved_directories.push((
            "serving_run_directory",
            normalized_absolute_lexical_path(path)?,
            std::fs::canonicalize(path)?,
        ));
    }
    if let Some(path) = source_witness_scratch_path {
        reserved_directories.push((
            "source_witness_scratch",
            normalized_absolute_lexical_path_value(path)?,
            std::fs::canonicalize(path)?,
        ));
    }
    for (protected_name, protected_path) in &protected {
        for (reserved_name, reserved_lexical_path, reserved_resolved_path) in &reserved_directories
        {
            if protected_path.lexical.starts_with(reserved_lexical_path)
                || protected_path
                    .publication
                    .starts_with(reserved_resolved_path)
                || protected_path
                    .resolved_existing
                    .starts_with(reserved_resolved_path)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "configured tax identity output {protected_name} conflicts with {reserved_name}"
                    ),
                ));
            }
        }
    }
    Ok(())
}
