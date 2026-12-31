use crate::copy_paths::CopyPathConfig;
use crate::v3_finalizer::sha256_hex;
use ptg2_scanner::dedupe::provider_group_global_id_from_hash;
use ptg2_scanner::dedupe::SharedDedupe;
use ptg2_scanner::output::emit_json_record;
use ptg2_scanner::tax_identity::TaxIdentityObservation;
use ptg2_scanner::tax_identity::TaxIdentityObservationV2;
use ptg2_scanner::tax_identity::TaxIdentityState;
use ptg2_scanner::tax_identity::TaxIdentityStateV2;
use ptg2_scanner::tax_identity_sidecar_v2::TaxIdentitySidecarV2Header;
use ptg2_scanner::tax_identity_sidecar_v2::TaxIdentitySidecarV2Record;
use ptg2_scanner::tax_identity_sidecar_v2::TAX_IDENTITY_SIDECAR_V2_FORMAT;
use ptg2_scanner::tax_identity_sidecar_v2::TAX_IDENTITY_SIDECAR_V2_FORMAT_VERSION;
use ptg2_scanner::tax_identity_sidecar_v2::TAX_IDENTITY_SIDECAR_V2_RECORD_BYTES;
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::io::BufWriter;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

mod collision_paths;

pub(crate) use collision_paths::*;

pub(crate) const PROVIDER_GROUP_TAX_IDENTITY_MAGIC: &[u8; 8] = b"PTG2TAX1";
pub(crate) const PROVIDER_GROUP_TAX_IDENTITY_VERSION: u16 = 1;
pub(crate) const PROVIDER_GROUP_TAX_IDENTITY_RECORD_BYTES: u16 = 65;

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TaxIdentityOpenedFileIdentity {
    pub(crate) device: u64,
    pub(crate) inode: u64,
}

#[cfg(not(unix))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TaxIdentityOpenedFileIdentity;

fn tax_identity_opened_file_identity(
    metadata: &std::fs::Metadata,
) -> io::Result<TaxIdentityOpenedFileIdentity> {
    if !metadata.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider tax identity scratch relation is not a regular file",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;

        if metadata.nlink() != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity scratch relation has an unexpected link count",
            ));
        }
        Ok(TaxIdentityOpenedFileIdentity {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
    #[cfg(not(unix))]
    {
        Ok(TaxIdentityOpenedFileIdentity)
    }
}

#[cfg(not(unix))]
fn sync_tax_identity_directory(path: &Path) -> io::Result<()> {
    let _ = path;
    Ok(())
}

pub(crate) struct TaxIdentitySidecarScratch {
    pub(crate) directory: tempfile::TempDir,
    pub(crate) artifact_path: PathBuf,
    publication_parent: PathBuf,
    publication_path: PathBuf,
    pub(crate) opened_identity: TaxIdentityOpenedFileIdentity,
    #[cfg(unix)]
    pub(crate) scratch_directory_handle: File,
    #[cfg(unix)]
    publication_parent_handle: File,
    #[cfg(unix)]
    publication_parent_identity: ExistingPathIdentity,
}

impl TaxIdentitySidecarScratch {
    pub(crate) fn create(output_path: &Path) -> io::Result<(Self, File)> {
        let legacy_temporary_path = PathBuf::from(format!("{}.building", output_path.display()));
        match std::fs::symlink_metadata(&legacy_temporary_path) {
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "provider tax identity legacy scratch relation already exists",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }

        let parent = output_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let publication_parent = std::fs::canonicalize(parent)?;
        let publication_name = output_path.file_name().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "provider tax identity output is missing its file name",
            )
        })?;
        let publication_path = publication_parent.join(publication_name);
        let mut directory_builder = tempfile::Builder::new();
        directory_builder.prefix(".ptg2-tax-identity-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            directory_builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let directory = directory_builder.tempdir_in(&publication_parent)?;
        #[cfg(unix)]
        let scratch_directory_handle = File::open(directory.path())?;
        #[cfg(unix)]
        let publication_parent_handle = File::open(&publication_parent)?;
        #[cfg(unix)]
        let publication_parent_identity =
            existing_metadata_identity(&publication_parent_handle.metadata()?)
                .expect("Unix metadata always has a device/inode identity");
        let artifact_path = directory.path().join("artifact.building");
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;

            options.mode(0o600);
        }
        let file = options.open(&artifact_path)?;
        let opened_identity = tax_identity_opened_file_identity(&file.metadata()?)?;
        Ok((
            Self {
                directory,
                artifact_path,
                publication_parent,
                publication_path,
                opened_identity,
                #[cfg(unix)]
                scratch_directory_handle,
                #[cfg(unix)]
                publication_parent_handle,
                #[cfg(unix)]
                publication_parent_identity,
            },
            file,
        ))
    }

    pub(crate) fn validate_opened_relation(&self, file: &File) -> io::Result<u64> {
        let opened_metadata = file.metadata()?;
        let opened_identity = tax_identity_opened_file_identity(&opened_metadata)?;
        if opened_identity != self.opened_identity {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity scratch relation identity changed",
            ));
        }
        let path_metadata = std::fs::symlink_metadata(&self.artifact_path)?;
        if path_metadata.file_type().is_symlink()
            || tax_identity_opened_file_identity(&path_metadata)? != self.opened_identity
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity scratch pathname was replaced",
            ));
        }
        Ok(opened_metadata.len())
    }

    pub(crate) fn publish(self) -> io::Result<()> {
        #[cfg(unix)]
        {
            if existing_path_identity(&self.publication_parent)?
                != Some(self.publication_parent_identity)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider tax identity publication parent identity changed",
                ));
            }
            self.scratch_directory_handle.sync_all()?;
        }
        std::fs::rename(&self.artifact_path, &self.publication_path)?;
        let published_metadata = std::fs::symlink_metadata(&self.publication_path)?;
        if published_metadata.file_type().is_symlink()
            || tax_identity_opened_file_identity(&published_metadata)? != self.opened_identity
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity publication pathname was replaced",
            ));
        }
        #[cfg(unix)]
        {
            self.scratch_directory_handle.sync_all()?;
            self.publication_parent_handle.sync_all()?;
        }
        #[cfg(not(unix))]
        sync_tax_identity_directory(&self.publication_parent)?;
        self.directory.close()?;
        #[cfg(unix)]
        self.publication_parent_handle.sync_all()?;
        Ok(())
    }
}

pub(crate) struct TaxIdentityArtifactWriter {
    pub(crate) inner: BufWriter<File>,
    pub(crate) byte_count: u64,
    pub(crate) sha256: Sha256,
}

impl TaxIdentityArtifactWriter {
    pub(crate) fn new(file: File) -> Self {
        Self {
            inner: BufWriter::new(file),
            byte_count: 0,
            sha256: Sha256::new(),
        }
    }

    pub(crate) fn finish(
        mut self,
        scratch: &TaxIdentitySidecarScratch,
    ) -> io::Result<(u64, String)> {
        self.inner.flush()?;
        self.inner.get_ref().sync_all()?;
        let metadata_bytes = scratch.validate_opened_relation(self.inner.get_ref())?;
        if metadata_bytes != self.byte_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity scratch byte count is inconsistent",
            ));
        }
        let artifact_sha256 = sha256_hex(&self.sha256.finalize());
        drop(self.inner);
        Ok((metadata_bytes, artifact_sha256))
    }
}

impl Write for TaxIdentityArtifactWriter {
    fn write(&mut self, payload: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(payload)?;
        self.byte_count = self.byte_count.checked_add(written as u64).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity scratch byte count overflow",
            )
        })?;
        self.sha256.update(&payload[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

pub(crate) fn emit_provider_group_tax_identity_sidecar<W: Write>(
    writer: &mut W,
    paths: &CopyPathConfig,
    dedupe: &SharedDedupe,
) -> io::Result<()> {
    let Some(output_path) = paths
        .manifest_provider_group_tax_identity_sidecar
        .as_deref()
    else {
        return Ok(());
    };
    let policy_id = dedupe
        .provider_group_tax_identity_policy_id()
        .ok_or_else(|| io::Error::other("provider tax identity policy is not configured"))?;
    let policy_id_bytes = policy_id.as_bytes();
    let policy_id_length = u8::try_from(policy_id_bytes.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider tax identity policy id is too long",
        )
    })?;
    let output_path_value = Path::new(output_path);
    let (scratch, file) = TaxIdentitySidecarScratch::create(output_path_value)?;
    let result = (|| -> io::Result<Value> {
        let mut artifact = TaxIdentityArtifactWriter::new(file);
        artifact.write_all(PROVIDER_GROUP_TAX_IDENTITY_MAGIC)?;
        artifact.write_all(&PROVIDER_GROUP_TAX_IDENTITY_VERSION.to_le_bytes())?;
        artifact.write_all(&PROVIDER_GROUP_TAX_IDENTITY_RECORD_BYTES.to_le_bytes())?;
        artifact.write_all(&[policy_id_length])?;
        artifact.write_all(policy_id_bytes)?;
        let mut row_count = 0u64;
        let mut matched_ein_count = 0u64;
        let mut missing_count = 0u64;
        let mut malformed_count = 0u64;
        let mut unsupported_type_count = 0u64;
        dedupe.visit_provider_group_tax_identities(|group_hash, observation| {
            let hmac = match (observation.state, observation.tin_hmac_sha256) {
                (TaxIdentityState::MatchedEin, Some(hmac)) => hmac,
                (TaxIdentityState::MatchedEin, None) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "matched provider tax identity is missing its token",
                    ));
                }
                (_, None) => [0u8; 32],
                (_, Some(_)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unavailable provider tax identity carries a token",
                    ));
                }
            };
            let group_id = provider_group_global_id_from_hash(group_hash);
            artifact.write_all(&group_id.0)?;
            artifact.write_all(&[observation.state as u8])?;
            artifact.write_all(&hmac[..16])?;
            artifact.write_all(&hmac)?;
            row_count = row_count.saturating_add(1);
            match observation.state {
                TaxIdentityState::MatchedEin => {
                    matched_ein_count = matched_ein_count.saturating_add(1)
                }
                TaxIdentityState::Missing => missing_count = missing_count.saturating_add(1),
                TaxIdentityState::Malformed => malformed_count = malformed_count.saturating_add(1),
                TaxIdentityState::UnsupportedType => {
                    unsupported_type_count = unsupported_type_count.saturating_add(1)
                }
            }
            Ok(())
        })?;
        let expected_count = dedupe.unique_provider_group_count();
        if row_count != expected_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "provider tax identity row count {row_count} does not match provider group count {expected_count}"
                ),
            ));
        }
        let (artifact_bytes, artifact_sha256) = artifact.finish(&scratch)?;
        scratch.publish()?;
        Ok(json!({
            "path": output_path,
            "bytes": artifact_bytes,
            "row_count": row_count,
            "provider_group_count": expected_count,
            "matched_ein_count": matched_ein_count,
            "missing_count": missing_count,
            "malformed_count": malformed_count,
            "unsupported_type_count": unsupported_type_count,
            "format": "ptg2_provider_group_tax_identity_v1",
            "version": PROVIDER_GROUP_TAX_IDENTITY_VERSION,
            "record_bytes": PROVIDER_GROUP_TAX_IDENTITY_RECORD_BYTES,
            "token_policy_id": policy_id,
            "normalization_contract": "ein_ascii_digits_or_2_7_hyphen_v1",
            "hmac_contract": "hmac_sha256_ptg_tin_v1",
            "sha256": artifact_sha256,
            "final": true,
        }))
    })();
    emit_json_record(
        writer,
        "manifest_provider_group_tax_identity_sidecar_file",
        &result?,
    )?;
    writer.flush()
}

const PROVIDER_GROUP_TAX_IDENTITY_V2_NORMALIZATION_CONTRACT: &str =
    "ein_ascii_digits_or_2_7_hyphen_and_npi_10_ascii_digits_cms_80840_luhn_v2";
const PROVIDER_GROUP_TAX_IDENTITY_V2_TOKEN_MESSAGE_CONTRACT: &str =
    "healthporta_ptg_tin_v1_nul_u16be_type_length_type_u16be_value_length_value";
const PROVIDER_GROUP_TAX_IDENTITY_V2_HMAC_CONTRACT: &str = "hmac_sha256_ptg_tin_v1";
const PROVIDER_GROUP_TAX_IDENTITY_V2_TIN_ID_128_CONTRACT: &str = "first_16_bytes(tin_hmac_sha256)";
const PROVIDER_GROUP_TAX_IDENTITY_V2_FULL_HMAC_AUTHORITY_CONTRACT: &str =
    "tin_hmac_sha256_full_32_bytes_authoritative";

pub(crate) fn checked_tax_identity_v2_increment(count: &mut u64) -> io::Result<()> {
    *count = count.checked_add(1).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "provider tax identity v2 count overflow",
        )
    })?;
    Ok(())
}

pub(crate) fn checked_tax_identity_v2_total(counts: [u64; 5]) -> io::Result<u64> {
    counts.into_iter().try_fold(0u64, |total, count| {
        total.checked_add(count).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity v2 state total overflow",
            )
        })
    })
}

pub(crate) fn validate_tax_identity_v1_v2_transition(
    v1: TaxIdentityObservation,
    v2: TaxIdentityObservationV2,
) -> io::Result<()> {
    let valid = match (v1.state, v2.state) {
        (TaxIdentityState::MatchedEin, TaxIdentityStateV2::MatchedEin) => {
            v1.tin_hmac_sha256.is_some() && v1.tin_hmac_sha256 == v2.tin_hmac_sha256
        }
        (TaxIdentityState::Missing, TaxIdentityStateV2::Missing)
        | (TaxIdentityState::Malformed, TaxIdentityStateV2::Malformed) => {
            v1.tin_hmac_sha256.is_none() && v2.tin_hmac_sha256.is_none()
        }
        (TaxIdentityState::UnsupportedType, TaxIdentityStateV2::MatchedNpi) => {
            v1.tin_hmac_sha256.is_none() && v2.tin_hmac_sha256.is_some()
        }
        (
            TaxIdentityState::UnsupportedType,
            TaxIdentityStateV2::Malformed | TaxIdentityStateV2::UnsupportedType,
        ) => v1.tin_hmac_sha256.is_none() && v2.tin_hmac_sha256.is_none(),
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider tax identity v1/v2 transition is invalid",
        ))
    }
}

pub(crate) fn validate_tax_identity_v2_group_order(
    previous_group_id: &mut Option<[u8; 16]>,
    group_id: [u8; 16],
) -> io::Result<()> {
    if previous_group_id.is_some_and(|previous| previous >= group_id) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider tax identity v2 group ids must be strictly increasing",
        ));
    }
    *previous_group_id = Some(group_id);
    Ok(())
}

// The private scratch rename below is atomic for this one sidecar file. It is
// not publication of an atomic multi-artifact or database bundle.
pub(crate) fn emit_provider_group_tax_identity_v2_sidecar<W: Write>(
    writer: &mut W,
    paths: &CopyPathConfig,
    dedupe: &SharedDedupe,
) -> io::Result<()> {
    let Some(output_path) = paths
        .manifest_provider_group_tax_identity_v2_sidecar
        .as_deref()
    else {
        return Ok(());
    };
    let policy_id = dedupe
        .provider_group_tax_identity_policy_id()
        .ok_or_else(|| io::Error::other("provider tax identity policy is not configured"))?;
    let header = TaxIdentitySidecarV2Header::new(policy_id.to_owned())?;
    let output_path_value = Path::new(output_path);
    let (scratch, file) = TaxIdentitySidecarScratch::create(output_path_value)?;
    let result = (|| -> io::Result<Value> {
        let mut artifact = TaxIdentityArtifactWriter::new(file);
        artifact.write_all(&header.encode())?;
        let mut row_count = 0u64;
        let mut matched_ein_count = 0u64;
        let mut matched_npi_count = 0u64;
        let mut missing_count = 0u64;
        let mut malformed_count = 0u64;
        let mut unsupported_type_count = 0u64;
        let mut previous_group_id = None;
        dedupe.visit_provider_group_tax_identity_pairs(|group_hash, v1, observation| {
            validate_tax_identity_v1_v2_transition(v1, observation)?;
            let hmac = match (observation.state, observation.tin_hmac_sha256) {
                (TaxIdentityStateV2::MatchedEin | TaxIdentityStateV2::MatchedNpi, Some(hmac)) => {
                    hmac
                }
                (TaxIdentityStateV2::MatchedEin | TaxIdentityStateV2::MatchedNpi, None) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "matched provider tax identity v2 is missing its token",
                    ));
                }
                (_, None) => [0u8; 32],
                (_, Some(_)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unavailable provider tax identity v2 carries a token",
                    ));
                }
            };
            let mut locator = [0u8; 16];
            locator.copy_from_slice(&hmac[..16]);
            let group_id = provider_group_global_id_from_hash(group_hash);
            validate_tax_identity_v2_group_order(&mut previous_group_id, group_id.0)?;
            let record =
                TaxIdentitySidecarV2Record::new(group_id.0, observation.state, locator, hmac)?;
            artifact.write_all(&record.encode())?;
            checked_tax_identity_v2_increment(&mut row_count)?;
            let state_count = match observation.state {
                TaxIdentityStateV2::MatchedEin => &mut matched_ein_count,
                TaxIdentityStateV2::MatchedNpi => &mut matched_npi_count,
                TaxIdentityStateV2::Missing => &mut missing_count,
                TaxIdentityStateV2::Malformed => &mut malformed_count,
                TaxIdentityStateV2::UnsupportedType => &mut unsupported_type_count,
            };
            checked_tax_identity_v2_increment(state_count)
        })?;
        let expected_count = dedupe.unique_provider_group_count();
        if row_count != expected_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "provider tax identity v2 row count {row_count} does not match provider group count {expected_count}",
                ),
            ));
        }
        let state_total = checked_tax_identity_v2_total([
            matched_ein_count,
            matched_npi_count,
            missing_count,
            malformed_count,
            unsupported_type_count,
        ])?;
        if state_total != row_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider tax identity v2 state counts do not match its row count",
            ));
        }
        let (artifact_bytes, artifact_sha256) = artifact.finish(&scratch)?;
        scratch.publish()?;
        Ok(json!({
            "path": output_path,
            "bytes": artifact_bytes,
            "row_count": row_count,
            "provider_group_count": expected_count,
            "matched_ein_count": matched_ein_count,
            "matched_npi_count": matched_npi_count,
            "missing_count": missing_count,
            "malformed_count": malformed_count,
            "unsupported_type_count": unsupported_type_count,
            "format": TAX_IDENTITY_SIDECAR_V2_FORMAT,
            "version": TAX_IDENTITY_SIDECAR_V2_FORMAT_VERSION,
            "record_bytes": TAX_IDENTITY_SIDECAR_V2_RECORD_BYTES,
            "token_policy_id": policy_id,
            "normalization_contract": PROVIDER_GROUP_TAX_IDENTITY_V2_NORMALIZATION_CONTRACT,
            "token_message_contract": PROVIDER_GROUP_TAX_IDENTITY_V2_TOKEN_MESSAGE_CONTRACT,
            "hmac_contract": PROVIDER_GROUP_TAX_IDENTITY_V2_HMAC_CONTRACT,
            "tin_id_128_contract": PROVIDER_GROUP_TAX_IDENTITY_V2_TIN_ID_128_CONTRACT,
            "full_hmac_authority_contract":
                PROVIDER_GROUP_TAX_IDENTITY_V2_FULL_HMAC_AUTHORITY_CONTRACT,
            "sha256": artifact_sha256,
            "final": true,
        }))
    })();
    emit_json_record(
        writer,
        "manifest_provider_group_tax_identity_v2_sidecar_file",
        &result?,
    )?;
    writer.flush()
}

pub(crate) fn emit_provider_group_tax_identity_sidecars<W: Write>(
    writer: &mut W,
    paths: &CopyPathConfig,
    dedupe: &SharedDedupe,
) -> io::Result<()> {
    let has_v1 = paths.manifest_provider_group_tax_identity_sidecar.is_some();
    let has_v2 = paths
        .manifest_provider_group_tax_identity_v2_sidecar
        .is_some();
    if has_v2 && !has_v1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider-group tax identity v2 output requires the v1 sidecar path",
        ));
    }
    if !has_v2 {
        return emit_provider_group_tax_identity_sidecar(writer, paths, dedupe);
    }

    // Buffer success frames so none is attempted before both per-file scratch
    // renames succeed. The two final renames are not bundle-atomic: a later
    // failure can leave a complete orphan final as a scratch asset for bundle
    // admission/recovery. Finals are never deleted here. A later frame-write
    // failure fails the scan but can still leave a partially written frame.
    let mut buffered_events = Vec::new();
    emit_provider_group_tax_identity_sidecar(&mut buffered_events, paths, dedupe)?;
    emit_provider_group_tax_identity_v2_sidecar(&mut buffered_events, paths, dedupe)?;
    writer.write_all(&buffered_events)?;
    writer.flush()
}
