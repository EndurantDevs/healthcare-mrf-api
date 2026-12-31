use super::*;

#[derive(Clone, Debug, Serialize)]
pub(super) struct BlockReference {
    pub(super) object_kind: String,
    pub(super) block_key: i64,
    pub(super) fragment_no: i32,
    pub(super) entry_count: u64,
    pub(super) raw_byte_count: u64,
    pub(super) stored_byte_count: u64,
    pub(super) codec: &'static str,
    pub(super) hash: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) owner_base: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) owner_count: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) member_offset: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) owner_key: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) member_base: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) member_span: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct BlockCoordinateMetadata {
    pub(super) owner_base: Option<u32>,
    pub(super) owner_count: Option<u32>,
    pub(super) member_offset: Option<u64>,
    pub(super) owner_key: Option<u32>,
    pub(super) member_base: Option<u32>,
    pub(super) member_span: Option<u64>,
}

pub(super) struct ReferenceSpool {
    pub(super) writer: BufWriter<tempfile::NamedTempFile>,
    pub(super) last_coordinate: Option<(i64, i32)>,
}

#[derive(Clone, Copy)]
pub(super) struct OutputFileIdentity {
    #[cfg(unix)]
    pub(super) device: u64,
    #[cfg(unix)]
    pub(super) inode: u64,
}

impl OutputFileIdentity {
    fn from_file(file: &File) -> io::Result<Self> {
        Self::from_metadata(&file.metadata()?)
    }

    pub(super) fn from_metadata(metadata: &fs::Metadata) -> io::Result<Self> {
        if !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "output identity requires a regular file",
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;

            Ok(Self {
                device: metadata.dev(),
                inode: metadata.ino(),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = metadata;
            Ok(Self {})
        }
    }

    pub(super) fn matches_metadata(self, metadata: &fs::Metadata) -> bool {
        if !metadata.is_file() {
            return false;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;

            metadata.dev() == self.device && metadata.ino() == self.inode
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    fn matches_path(self, path: &Path) -> bool {
        let Ok(metadata) = fs::symlink_metadata(path) else {
            return false;
        };
        !metadata.file_type().is_symlink() && self.matches_metadata(&metadata)
    }
}

fn remove_owned_output(path: &Path, identity: OutputFileIdentity) {
    if identity.matches_path(path) {
        let _ = fs::remove_file(path);
    }
}

pub(super) struct OwnedOutput {
    pub(super) path: PathBuf,
    pub(super) identity: OutputFileIdentity,
    #[cfg(unix)]
    pub(super) _guard: File,
}

pub(super) struct OutputOwnership {
    pub(super) root: PathBuf,
    pub(super) outputs: Vec<OwnedOutput>,
    pub(super) committed: bool,
}

impl OutputOwnership {
    pub(super) fn new(root: &Path) -> Self {
        Self {
            root: root.to_path_buf(),
            outputs: Vec::new(),
            committed: false,
        }
    }

    pub(super) fn create(&mut self, path: &Path) -> ProviderGraphV4Result<File> {
        let name = path
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or(invalid("V4 provider graph output name is invalid"))?;
        if path.parent() != Some(self.root.as_path()) || !OUTPUT_NAMES.contains(&name) {
            return Err(invalid(
                "V4 provider graph output escaped its canonical output root",
            ));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        let identity = OutputFileIdentity::from_file(&file)?;
        #[cfg(unix)]
        let guard = match file.try_clone() {
            Ok(guard) => guard,
            Err(error) => {
                remove_owned_output(path, identity);
                return Err(error.into());
            }
        };
        self.outputs.push(OwnedOutput {
            path: path.to_path_buf(),
            identity,
            #[cfg(unix)]
            _guard: guard,
        });
        Ok(file)
    }

    pub(super) fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for OutputOwnership {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        for output in self.outputs.iter().rev() {
            remove_owned_output(&output.path, output.identity);
        }
    }
}

pub(super) struct CasBlockWriter {
    pub(super) copy: BufWriter<File>,
    pub(super) references: BufWriter<File>,
    pub(super) reference_spools: BTreeMap<String, ReferenceSpool>,
    pub(super) reference_spool_directory: PathBuf,
    pub(super) reference_encode_buffer: Vec<u8>,
    pub(super) block_count: u64,
    pub(super) copy_path: PathBuf,
    pub(super) reference_path: PathBuf,
    pub(super) copy_identity: OutputFileIdentity,
    pub(super) reference_identity: OutputFileIdentity,
    pub(super) finished: bool,
}

impl CasBlockWriter {
    #[cfg(test)]
    pub(super) fn create(copy_path: &Path, reference_path: &Path) -> ProviderGraphV4Result<Self> {
        let copy_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(copy_path)?;
        let copy_identity = OutputFileIdentity::from_file(&copy_file)?;
        let reference_file = match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(reference_path)
        {
            Ok(file) => file,
            Err(error) => {
                drop(copy_file);
                remove_owned_output(copy_path, copy_identity);
                return Err(error.into());
            }
        };
        let reference_identity = OutputFileIdentity::from_file(&reference_file)?;
        match Self::from_files(
            copy_path,
            reference_path,
            copy_file,
            reference_file,
            copy_identity,
            reference_identity,
        ) {
            Ok(writer) => Ok(writer),
            Err(error) => {
                remove_owned_output(copy_path, copy_identity);
                remove_owned_output(reference_path, reference_identity);
                Err(error)
            }
        }
    }

    pub(super) fn create_tracked(
        copy_path: &Path,
        reference_path: &Path,
        ownership: &mut OutputOwnership,
    ) -> ProviderGraphV4Result<Self> {
        let copy_file = ownership.create(copy_path)?;
        let reference_file = ownership.create(reference_path)?;
        let copy_identity = OutputFileIdentity::from_file(&copy_file)?;
        let reference_identity = OutputFileIdentity::from_file(&reference_file)?;
        Self::from_files(
            copy_path,
            reference_path,
            copy_file,
            reference_file,
            copy_identity,
            reference_identity,
        )
    }

    fn from_files(
        copy_path: &Path,
        reference_path: &Path,
        copy_file: File,
        reference_file: File,
        copy_identity: OutputFileIdentity,
        reference_identity: OutputFileIdentity,
    ) -> ProviderGraphV4Result<Self> {
        let mut copy = BufWriter::new(copy_file);
        copy.write_all(PG_COPY_HEADER)?;
        let reference_spool_directory = reference_path
            .parent()
            .ok_or(invalid("V4 reference manifest has no parent directory"))?
            .to_path_buf();
        Ok(Self {
            copy,
            references: BufWriter::new(reference_file),
            reference_spools: BTreeMap::new(),
            reference_spool_directory,
            reference_encode_buffer: Vec::with_capacity(REFERENCE_ENCODE_BUFFER_BYTES as usize),
            block_count: 0,
            copy_path: copy_path.to_path_buf(),
            reference_path: reference_path.to_path_buf(),
            copy_identity,
            reference_identity,
            finished: false,
        })
    }

    pub(super) fn write_block(
        &mut self,
        object_kind: &str,
        block_key: i64,
        fragment_no: i32,
        entry_count: u64,
        payload: &[u8],
        metadata: BlockCoordinateMetadata,
    ) -> ProviderGraphV4Result<()> {
        self.ensure_reference_coordinate(object_kind, block_key, fragment_no)?;
        let block_hash = shared_block_hash(object_kind, "none", payload)?;
        let raw_bytes = payload.len() as u64;
        let block_key_bytes = block_key.to_be_bytes();
        let fragment_bytes = fragment_no.to_be_bytes();
        let entry_bytes = invalid_conversion(
            i64::try_from(entry_count),
            "V4 block entry count exceeds PostgreSQL bigint",
        )?
        .to_be_bytes();
        let raw_byte_field = invalid_conversion(
            i64::try_from(raw_bytes),
            "V4 block byte count exceeds PostgreSQL bigint",
        )?
        .to_be_bytes();
        self.write_copy_row(&[
            &block_hash,
            &SHARED_FORMAT_VERSION.to_be_bytes(),
            object_kind.as_bytes(),
            &block_key_bytes,
            &fragment_bytes,
            &entry_bytes,
            b"none",
            &raw_byte_field,
            &raw_byte_field,
            payload,
        ])?;
        let reference = BlockReference {
            object_kind: object_kind.to_owned(),
            block_key,
            fragment_no,
            entry_count,
            raw_byte_count: raw_bytes,
            stored_byte_count: raw_bytes,
            codec: "none",
            hash: hex(&block_hash),
            owner_base: metadata.owner_base,
            owner_count: metadata.owner_count,
            member_offset: metadata.member_offset,
            owner_key: metadata.owner_key,
            member_base: metadata.member_base,
            member_span: metadata.member_span,
        };
        self.spool_reference(reference)?;
        self.block_count = self.block_count.saturating_add(1);
        Ok(())
    }

    fn ensure_reference_coordinate(
        &self,
        object_kind: &str,
        block_key: i64,
        fragment_no: i32,
    ) -> ProviderGraphV4Result<()> {
        if self
            .reference_spools
            .get(object_kind)
            .and_then(|spool| spool.last_coordinate)
            .is_some_and(|previous| (block_key, fragment_no) <= previous)
        {
            return Err(invalid(
                "V4 CAS output repeats or reorders a block coordinate",
            ));
        }
        Ok(())
    }

    fn spool_reference(&mut self, reference: BlockReference) -> ProviderGraphV4Result<()> {
        let coordinate = (reference.block_key, reference.fragment_no);
        if !self.reference_spools.contains_key(&reference.object_kind) {
            if self.reference_spools.len() >= MAX_REFERENCE_OBJECT_KINDS {
                return Err(invalid(
                    "V4 CAS output exceeds the bounded reference object-kind count",
                ));
            }
            let temporary = tempfile::Builder::new()
                .prefix(".v4-reference-spool-")
                .tempfile_in(&self.reference_spool_directory)?;
            self.reference_spools.insert(
                reference.object_kind.clone(),
                ReferenceSpool {
                    writer: BufWriter::with_capacity(
                        REFERENCE_SPOOL_WRITER_BYTES as usize,
                        temporary,
                    ),
                    last_coordinate: None,
                },
            );
        }
        let spool = self
            .reference_spools
            .get_mut(&reference.object_kind)
            .expect("reference spool was inserted");
        debug_assert!(spool
            .last_coordinate
            .is_none_or(|previous| coordinate > previous));
        self.reference_encode_buffer.clear();
        serde_json::to_writer(&mut self.reference_encode_buffer, &reference)?;
        self.reference_encode_buffer.push(b'\n');
        if self.reference_encode_buffer.len() > REFERENCE_ENCODE_BUFFER_BYTES as usize {
            return Err(invalid(
                "V4 CAS reference row exceeds its bounded encode buffer",
            ));
        }
        spool.writer.write_all(&self.reference_encode_buffer)?;
        spool.last_coordinate = Some(coordinate);
        Ok(())
    }

    pub(super) fn write_copy_row(&mut self, fields: &[&[u8]]) -> ProviderGraphV4Result<()> {
        let field_count = invalid_conversion(
            i16::try_from(fields.len()),
            "V4 PostgreSQL COPY row has too many fields",
        )?;
        self.copy.write_all(&field_count.to_be_bytes())?;
        for field in fields {
            let field_size = invalid_conversion(
                i32::try_from(field.len()),
                "V4 PostgreSQL COPY field exceeds int32",
            )?;
            self.copy.write_all(&field_size.to_be_bytes())?;
            self.copy.write_all(field)?;
        }
        Ok(())
    }

    pub(super) fn finish(mut self) -> ProviderGraphV4Result<(u64, u64)> {
        self.copy.write_all(&(-1i16).to_be_bytes())?;
        self.copy.flush()?;
        for spool in self.reference_spools.values_mut() {
            spool.writer.flush()?;
            spool.writer.get_mut().seek(SeekFrom::Start(0))?;
            io::copy(spool.writer.get_mut(), &mut self.references)?;
        }
        self.references.flush()?;
        let byte_count = fs::metadata(&self.copy_path)?.len();
        self.finished = true;
        Ok((self.block_count, byte_count))
    }
}

impl Drop for CasBlockWriter {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.copy.flush();
            let _ = self.references.flush();
            remove_owned_output(&self.copy_path, self.copy_identity);
            remove_owned_output(&self.reference_path, self.reference_identity);
        }
    }
}

pub(super) struct PgCopyFileWriter {
    pub(super) writer: BufWriter<File>,
    pub(super) path: PathBuf,
    pub(super) identity: OutputFileIdentity,
    pub(super) finished: bool,
}

impl PgCopyFileWriter {
    pub(super) fn create(path: &Path) -> ProviderGraphV4Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        let identity = OutputFileIdentity::from_file(&file)?;
        Self::from_file(path, file, identity)
    }

    pub(super) fn create_tracked(
        path: &Path,
        ownership: &mut OutputOwnership,
    ) -> ProviderGraphV4Result<Self> {
        let file = ownership.create(path)?;
        let identity = OutputFileIdentity::from_file(&file)?;
        Self::from_file(path, file, identity)
    }

    fn from_file(
        path: &Path,
        file: File,
        identity: OutputFileIdentity,
    ) -> ProviderGraphV4Result<Self> {
        let mut writer = BufWriter::new(file);
        if let Err(error) = writer.write_all(PG_COPY_HEADER) {
            drop(writer);
            remove_owned_output(path, identity);
            return Err(error.into());
        }
        Ok(Self {
            writer,
            path: path.to_path_buf(),
            identity,
            finished: false,
        })
    }

    pub(super) fn row(&mut self, fields: &[&[u8]]) -> ProviderGraphV4Result<()> {
        let nullable = fields.iter().copied().map(Some).collect::<Vec<_>>();
        self.row_nullable(&nullable)
    }

    pub(super) fn row_nullable(&mut self, fields: &[Option<&[u8]>]) -> ProviderGraphV4Result<()> {
        self.writer.write_all(
            &invalid_conversion(
                i16::try_from(fields.len()),
                "V4 dictionary row has too many fields",
            )?
            .to_be_bytes(),
        )?;
        for field in fields {
            let Some(field) = field else {
                self.writer.write_all(&(-1i32).to_be_bytes())?;
                continue;
            };
            self.writer.write_all(
                &invalid_conversion(
                    i32::try_from(field.len()),
                    "V4 dictionary field exceeds int32",
                )?
                .to_be_bytes(),
            )?;
            self.writer.write_all(field)?;
        }
        Ok(())
    }

    pub(super) fn npi_scope_row(&mut self, key: i32, npi: i64) -> ProviderGraphV4Result<()> {
        let mut row = [0u8; 22];
        row[..2].copy_from_slice(&2i16.to_be_bytes());
        row[2..6].copy_from_slice(&4i32.to_be_bytes());
        row[6..10].copy_from_slice(&key.to_be_bytes());
        row[10..14].copy_from_slice(&8i32.to_be_bytes());
        row[14..].copy_from_slice(&npi.to_be_bytes());
        self.writer.write_all(&row)?;
        Ok(())
    }

    pub(super) fn finish(mut self) -> ProviderGraphV4Result<()> {
        self.writer.write_all(&(-1i16).to_be_bytes())?;
        self.writer.flush()?;
        self.finished = true;
        Ok(())
    }

    pub(super) fn finish_and_digest_with_hook(
        mut self,
        after_flush: impl FnOnce(&Path),
    ) -> ProviderGraphV4Result<(u64, [u8; 32])> {
        self.writer.write_all(&(-1i16).to_be_bytes())?;
        self.writer.flush()?;
        after_flush(&self.path);
        let file = self.writer.get_mut();
        let before = file.metadata()?;
        if !self.identity.matches_metadata(&before) {
            return Err(invalid("V4 output descriptor identity changed"));
        }
        file.seek(SeekFrom::Start(0))?;
        let mut digest = Sha256::new();
        let mut buffer = [0u8; 64 * 1024];
        loop {
            let count = file.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            digest.update(&buffer[..count]);
        }
        let after = file.metadata()?;
        if before.len() != after.len()
            || !self.identity.matches_metadata(&after)
            || !self.identity.matches_path(&self.path)
        {
            return Err(invalid("V4 output path changed while sealing"));
        }
        self.finished = true;
        Ok((after.len(), digest.finalize().into()))
    }
}

impl Drop for PgCopyFileWriter {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.writer.flush();
            remove_owned_output(&self.path, self.identity);
        }
    }
}
