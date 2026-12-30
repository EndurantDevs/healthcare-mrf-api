use crate::*;

pub(crate) const V4_FINALIZER_PACK_FORMAT: &str = "ptg2_v4_finalizer_pack_v1";
pub(crate) const V4_FINALIZER_PACK_INPUT_CONTRACT: &str = "ptg2_v4_finalizer_pack_input_v1";
pub(crate) const V4_FINALIZER_PACK_TARGET_HASH_DOMAIN: &[u8] = b"PTG2V4FINALIZERTARGETS\x01";
pub(crate) const V4_FINALIZER_PACK_KIND_HASH_DOMAIN: &[u8] = b"PTG2V4FINALIZERPACKS\x01";
pub(crate) const V4_FINALIZER_PACK_ROOT_HASH_DOMAIN: &[u8] = b"PTG2V4FINALIZERMAPROOT\x01";
pub(crate) const V4_FINALIZER_PACK_MAPPING_HASH_DOMAIN: &[u8] = b"PTG2V3MAP\x02";
pub(crate) const V4_FINALIZER_MAP_BLOCK_KIND: &str = "snapshot_coordinate_map_v1";
pub(crate) const V4_FINALIZER_MAP_MAGIC: &[u8; 8] = b"PTG4MAP1";
pub(crate) const V4_FINALIZER_MAP_FORMAT_VERSION: u16 = 1;
pub(crate) const V4_FINALIZER_PACK_MAX_COORDINATES: usize = 256;
// Includes the hash, metadata, HashMap control bytes, and the temporary sort pointer.
pub(crate) const V4_FINALIZER_TARGET_IDENTITY_BYTES_PER_ENTRY: usize = 160;
pub(crate) const V4_FINALIZER_PACKED_OBJECT_KINDS: [&str; 6] = [
    "by_code_price_dictionary",
    "by_code_price_page_v4",
    "by_code_provider_shard_v1",
    "provider_set_codes_v3",
    "provider_set_count_dictionary",
    "provider_set_page_v3_s2",
];
pub(crate) const V4_FINALIZER_PRICE_DICTIONARY_KINDS: [&str; 1] = ["by_code_price_dictionary"];
pub(crate) const V4_FINALIZER_SERVING_KINDS: [&str; 5] = [
    "by_code_price_page_v4",
    "by_code_provider_shard_v1",
    "provider_set_codes_v3",
    "provider_set_count_dictionary",
    "provider_set_page_v3_s2",
];

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct V4FinalizerPackInputManifest {
    pub(crate) contract: String,
    pub(crate) coordinates_per_pack: usize,
    pub(crate) lanes: Vec<V4FinalizerPackInputLane>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct V4FinalizerPackInputLane {
    pub(crate) name: String,
    pub(crate) path: PathBuf,
    pub(crate) byte_count: u64,
    pub(crate) sha256: String,
    pub(crate) row_count: u64,
    pub(crate) stored_payload_bytes: u64,
    pub(crate) object_kinds: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct ValidatedV4FinalizerPackLane {
    pub(crate) name: &'static str,
    pub(crate) path: PathBuf,
    pub(crate) byte_count: u64,
    pub(crate) sha256: [u8; 32],
    pub(crate) row_count: u64,
    pub(crate) stored_payload_bytes: u64,
    pub(crate) object_kinds: &'static [&'static str],
}

#[derive(Clone, Debug)]
pub(crate) struct V4FinalizerPackOptions {
    pub(crate) output_directory: PathBuf,
    pub(crate) manifest_path: PathBuf,
    pub(crate) identity_map_max_bytes: usize,
}

pub(crate) fn v4_finalizer_pack_usage() -> &'static str {
    "usage: ptg2_scanner --pack-v4-finalizer-copies <output_directory> --identity-map-max-bytes N <input_manifest.json>"
}

pub(crate) fn parse_v4_finalizer_pack_options(
    arguments: &[String],
) -> io::Result<V4FinalizerPackOptions> {
    let Some(output_directory) = arguments.first() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            v4_finalizer_pack_usage(),
        ));
    };
    if output_directory.starts_with("--") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            v4_finalizer_pack_usage(),
        ));
    }
    let mut manifest_path = None;
    let mut identity_map_max_bytes = None;
    let mut index = 1usize;
    while index < arguments.len() {
        match arguments[index].as_str() {
            "--identity-map-max-bytes" => {
                index += 1;
                let value = arguments.get(index).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, v4_finalizer_pack_usage())
                })?;
                let parsed = value.parse::<usize>().map_err(|error| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invalid --identity-map-max-bytes value: {error}"),
                    )
                })?;
                if parsed < V4_FINALIZER_TARGET_IDENTITY_BYTES_PER_ENTRY {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "--identity-map-max-bytes must be at least {V4_FINALIZER_TARGET_IDENTITY_BYTES_PER_ENTRY}"
                        ),
                    ));
                }
                if identity_map_max_bytes.replace(parsed).is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--identity-map-max-bytes may be specified only once",
                    ));
                }
            }
            value if value.starts_with("--") => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("unknown V4 finalizer pack option {value:?}"),
                ));
            }
            value => {
                if manifest_path.replace(PathBuf::from(value)).is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "V4 finalizer pack accepts exactly one input manifest",
                    ));
                }
            }
        }
        index += 1;
    }
    Ok(V4FinalizerPackOptions {
        output_directory: PathBuf::from(output_directory),
        manifest_path: manifest_path.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "V4 finalizer pack requires one input manifest",
            )
        })?,
        identity_map_max_bytes: identity_map_max_bytes.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "V4 finalizer pack requires --identity-map-max-bytes N",
            )
        })?,
    })
}

pub(crate) fn decode_v4_finalizer_pack_sha256(value: &str, label: &str) -> io::Result<[u8; 32]> {
    if value.len() != 64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{label} must be lowercase sha256 hex"),
        ));
    }
    let mut digest = [0u8; 32];
    for (index, destination) in digest.iter_mut().enumerate() {
        let decode = |byte: u8| match byte {
            b'0'..=b'9' => Ok(byte - b'0'),
            b'a'..=b'f' => Ok(byte - b'a' + 10),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{label} must be lowercase sha256 hex"),
            )),
        };
        *destination =
            (decode(value.as_bytes()[index * 2])? << 4) | decode(value.as_bytes()[index * 2 + 1])?;
    }
    Ok(digest)
}

pub(crate) fn load_v4_finalizer_pack_manifest(
    path: &Path,
) -> io::Result<(usize, Vec<ValidatedV4FinalizerPackLane>)> {
    let manifest: V4FinalizerPackInputManifest =
        serde_json::from_reader(BufReader::new(File::open(path)?)).map_err(to_io_error)?;
    if manifest.contract != V4_FINALIZER_PACK_INPUT_CONTRACT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer pack input contract is incompatible",
        ));
    }
    if !(1..=V4_FINALIZER_PACK_MAX_COORDINATES).contains(&manifest.coordinates_per_pack) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "V4 finalizer coordinates_per_pack must be between 1 and {V4_FINALIZER_PACK_MAX_COORDINATES}"
            ),
        ));
    }
    if manifest.lanes.len() != 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer pack requires exactly two uniquely named lanes",
        ));
    }
    let mut lanes = manifest
        .lanes
        .into_iter()
        .map(|lane| {
            if lane.name.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "V4 finalizer pack lane name is required",
                ));
            }
            Ok((lane.name.clone(), lane))
        })
        .collect::<io::Result<BTreeMap<_, _>>>()?;
    if lanes.len() != 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer pack requires exactly two uniquely named lanes",
        ));
    }
    let mut validated = Vec::with_capacity(2);
    let mut source_paths = HashSet::new();
    for (lane_name, required_kinds) in [
        (
            "price_dictionary",
            V4_FINALIZER_PRICE_DICTIONARY_KINDS.as_slice(),
        ),
        ("serving", V4_FINALIZER_SERVING_KINDS.as_slice()),
    ] {
        let lane = lanes.remove(lane_name).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("V4 finalizer pack is missing lane {lane_name:?}"),
            )
        })?;
        if lane
            .object_kinds
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            != required_kinds
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("V4 finalizer pack lane {lane_name:?} object kinds are incompatible"),
            ));
        }
        if lane.byte_count == 0 || lane.path.metadata()?.len() != lane.byte_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("V4 finalizer pack lane {lane_name:?} byte count changed"),
            ));
        }
        let canonical_path = std::fs::canonicalize(&lane.path)?;
        if !source_paths.insert(canonical_path) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "V4 finalizer pack lanes must use distinct source files",
            ));
        }
        validated.push(ValidatedV4FinalizerPackLane {
            name: lane_name,
            path: lane.path,
            byte_count: lane.byte_count,
            sha256: decode_v4_finalizer_pack_sha256(
                &lane.sha256,
                &format!("V4 finalizer pack lane {lane_name:?} sha256"),
            )?,
            row_count: lane.row_count,
            stored_payload_bytes: lane.stored_payload_bytes,
            object_kinds: required_kinds,
        });
    }
    Ok((manifest.coordinates_per_pack, validated))
}

pub(crate) struct V4FinalizerPackAuthenticatingReader {
    pub(crate) inner: File,
    pub(crate) byte_count: u64,
    pub(crate) sha256: Sha256,
}

impl V4FinalizerPackAuthenticatingReader {
    pub(crate) fn new(inner: File) -> Self {
        Self {
            inner,
            byte_count: 0,
            sha256: Sha256::new(),
        }
    }

    pub(crate) fn finish(self) -> (u64, [u8; 32]) {
        (self.byte_count, self.sha256.finalize().into())
    }
}

impl Read for V4FinalizerPackAuthenticatingReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let byte_count = self.inner.read(buffer)?;
        self.byte_count = self
            .byte_count
            .checked_add(byte_count as u64)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "V4 finalizer authenticated source byte count overflow",
                )
            })?;
        self.sha256.update(&buffer[..byte_count]);
        Ok(byte_count)
    }
}

pub(crate) fn add_v4_finalizer_count(total: &mut u64, value: u64, label: &str) -> io::Result<()> {
    let Some(next_total) = total.checked_add(value) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("V4 finalizer {label} overflow"),
        ));
    };
    *total = next_total;
    Ok(())
}

pub(crate) struct V4FinalizerPackArtifactWriter {
    pub(crate) final_path: PathBuf,
    pub(crate) writer: CountingWriter<BufWriter<File>>,
    pub(crate) row_count: u64,
}

impl V4FinalizerPackArtifactWriter {
    pub(crate) fn new(staged_path: &Path, final_path: PathBuf) -> io::Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(staged_path)?;
        let mut writer = CountingWriter::new(BufWriter::new(file));
        write_pg_binary_copy_header(&mut writer)?;
        Ok(Self {
            final_path,
            writer,
            row_count: 0,
        })
    }

    pub(crate) fn write_row(&mut self, fields: [&[u8]; 10], count_label: &str) -> io::Result<()> {
        self.writer.write_all(&10i16.to_be_bytes())?;
        for field in fields {
            write_pg_binary_copy_field(&mut self.writer, field)?;
        }
        add_v4_finalizer_count(&mut self.row_count, 1, count_label)
    }

    pub(crate) fn finish(mut self) -> io::Result<Value> {
        write_pg_binary_copy_trailer(&mut self.writer)?;
        self.writer.flush()?;
        self.writer.inner.get_ref().sync_all()?;
        Ok(json!({
            "path": self.final_path.display().to_string(),
            "row_count": self.row_count,
            "byte_count": self.writer.byte_count,
            "sha256": sha256_hex(&self.writer.sha256.finalize()),
        }))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct V4FinalizerTargetMetadata {
    pub(crate) format_version: i16,
    pub(crate) object_kind_index: u8,
    pub(crate) codec_index: u8,
    pub(crate) entry_count: i64,
    pub(crate) raw_byte_count: i64,
    pub(crate) stored_byte_count: i64,
}

#[derive(Clone, Debug)]
pub(crate) struct V4FinalizerSourceRow {
    pub(crate) block_hash: [u8; 32],
    pub(crate) format_version: i16,
    pub(crate) object_kind: &'static str,
    pub(crate) object_kind_index: usize,
    pub(crate) block_key: i64,
    pub(crate) fragment_no: i32,
    pub(crate) entry_count: i64,
    pub(crate) codec: &'static str,
    pub(crate) codec_index: u8,
    pub(crate) raw_byte_count: i64,
    pub(crate) stored_byte_count: i64,
    pub(crate) payload: Vec<u8>,
}

impl V4FinalizerSourceRow {
    pub(crate) fn target_metadata(&self) -> V4FinalizerTargetMetadata {
        V4FinalizerTargetMetadata {
            format_version: self.format_version,
            object_kind_index: self.object_kind_index as u8,
            codec_index: self.codec_index,
            entry_count: self.entry_count,
            raw_byte_count: self.raw_byte_count,
            stored_byte_count: self.stored_byte_count,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct V4FinalizerMapReference {
    pub(crate) block_key: i64,
    pub(crate) fragment_no: i32,
    pub(crate) entry_count: i64,
    pub(crate) block_hash: [u8; 32],
    pub(crate) raw_byte_count: i64,
}

pub(crate) struct V4FinalizerKindPackState {
    pub(crate) references: Vec<V4FinalizerMapReference>,
    pub(crate) previous_coordinate: Option<(i64, i32)>,
    pub(crate) next_pack_no: u32,
    pub(crate) digest: Sha256,
    pub(crate) coordinate_count: u64,
}

impl V4FinalizerKindPackState {
    pub(crate) fn new(object_kind: &str, coordinates_per_pack: usize) -> Self {
        let mut digest = Sha256::new();
        digest.update(V4_FINALIZER_PACK_KIND_HASH_DOMAIN);
        digest.update((object_kind.len() as u32).to_be_bytes());
        digest.update(object_kind.as_bytes());
        Self {
            references: Vec::with_capacity(coordinates_per_pack),
            previous_coordinate: None,
            next_pack_no: 0,
            digest,
            coordinate_count: 0,
        }
    }
}

pub(crate) struct V4FinalizerPackLaneWriter {
    pub(crate) source: ValidatedV4FinalizerPackLane,
    pub(crate) target_blocks: V4FinalizerPackArtifactWriter,
    pub(crate) map_blocks: V4FinalizerPackArtifactWriter,
    pub(crate) map_packs: V4FinalizerPackArtifactWriter,
    pub(crate) kind_states: BTreeMap<usize, V4FinalizerKindPackState>,
    pub(crate) coordinates_per_pack: usize,
    pub(crate) map_block_count: u64,
    pub(crate) coordinate_count: u64,
    pub(crate) target_block_count: u64,
    pub(crate) target_stored_byte_count: u64,
    pub(crate) entry_count: u64,
    pub(crate) logical_byte_count: u64,
    pub(crate) stored_byte_count: u64,
    pub(crate) stored_map_byte_count: u64,
    pub(crate) source_row_count: u64,
    pub(crate) source_stored_payload_bytes: u64,
}

pub(crate) type V4FinalizerLaneSummary = (Value, Vec<(usize, [u8; 32])>);

impl V4FinalizerPackLaneWriter {
    pub(crate) fn new(
        source: ValidatedV4FinalizerPackLane,
        coordinates_per_pack: usize,
        staged_root: &Path,
        final_root: &Path,
    ) -> io::Result<Self> {
        let staged_lane = staged_root.join(source.name);
        std::fs::create_dir(&staged_lane)?;
        let final_lane = final_root.join(source.name);
        let mut kind_states = BTreeMap::new();
        for object_kind in source.object_kinds {
            let Some(index) = v4_finalizer_object_kind_index(object_kind) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "V4 finalizer pack lane contains an unsupported object kind",
                ));
            };
            kind_states.insert(
                index,
                V4FinalizerKindPackState::new(object_kind, coordinates_per_pack),
            );
        }
        Ok(Self {
            source,
            target_blocks: V4FinalizerPackArtifactWriter::new(
                &staged_lane.join("target_blocks.copy"),
                final_lane.join("target_blocks.copy"),
            )?,
            map_blocks: V4FinalizerPackArtifactWriter::new(
                &staged_lane.join("map_blocks.copy"),
                final_lane.join("map_blocks.copy"),
            )?,
            map_packs: V4FinalizerPackArtifactWriter::new(
                &staged_lane.join("map_packs.copy"),
                final_lane.join("map_packs.copy"),
            )?,
            kind_states,
            coordinates_per_pack,
            map_block_count: 0,
            coordinate_count: 0,
            target_block_count: 0,
            target_stored_byte_count: 0,
            entry_count: 0,
            logical_byte_count: 0,
            stored_byte_count: 0,
            stored_map_byte_count: 0,
            source_row_count: 0,
            source_stored_payload_bytes: 0,
        })
    }

    pub(crate) fn write_target(&mut self, row: &V4FinalizerSourceRow) -> io::Result<()> {
        let format_version = row.format_version.to_be_bytes();
        let block_key = row.block_key.to_be_bytes();
        let fragment_no = row.fragment_no.to_be_bytes();
        let entry_count = row.entry_count.to_be_bytes();
        let raw_byte_count = row.raw_byte_count.to_be_bytes();
        let stored_byte_count = row.stored_byte_count.to_be_bytes();
        self.target_blocks.write_row(
            [
                &row.block_hash,
                &format_version,
                row.object_kind.as_bytes(),
                &block_key,
                &fragment_no,
                &entry_count,
                row.codec.as_bytes(),
                &raw_byte_count,
                &stored_byte_count,
                &row.payload,
            ],
            "target row count",
        )?;
        add_v4_finalizer_count(&mut self.target_block_count, 1, "target block count")?;
        add_v4_finalizer_count(
            &mut self.target_stored_byte_count,
            row.stored_byte_count as u64,
            "target stored byte count",
        )
    }

    pub(crate) fn add_mapping(&mut self, row: &V4FinalizerSourceRow) -> io::Result<()> {
        let Some(state) = self.kind_states.get_mut(&row.object_kind_index) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "V4 finalizer pack lane {:?} contains unsupported object kind {:?}",
                    self.source.name, row.object_kind
                ),
            ));
        };
        let coordinate = (row.block_key, row.fragment_no);
        if let Some(previous) = state.previous_coordinate
            && coordinate <= previous
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "V4 finalizer pack coordinates are not strictly ordered for object kind {:?}",
                    row.object_kind
                ),
            ));
        }
        state.previous_coordinate = Some(coordinate);
        state.references.push(V4FinalizerMapReference {
            block_key: row.block_key,
            fragment_no: row.fragment_no,
            entry_count: row.entry_count,
            block_hash: row.block_hash,
            raw_byte_count: row.raw_byte_count,
        });
        add_v4_finalizer_count(&mut state.coordinate_count, 1, "kind coordinate count")?;
        add_v4_finalizer_count(&mut self.coordinate_count, 1, "coordinate count")?;
        add_v4_finalizer_count(&mut self.entry_count, row.entry_count as u64, "entry count")?;
        add_v4_finalizer_count(
            &mut self.logical_byte_count,
            row.raw_byte_count as u64,
            "logical byte count",
        )?;
        add_v4_finalizer_count(
            &mut self.stored_byte_count,
            row.stored_byte_count as u64,
            "stored byte count",
        )?;
        add_v4_finalizer_count(&mut self.source_row_count, 1, "source row count")?;
        add_v4_finalizer_count(
            &mut self.source_stored_payload_bytes,
            row.stored_byte_count as u64,
            "source stored payload byte count",
        )?;
        if state.references.len() == self.coordinates_per_pack {
            self.flush_kind(row.object_kind_index)?;
        }
        Ok(())
    }

    pub(crate) fn flush_kind(&mut self, object_kind_index: usize) -> io::Result<()> {
        let object_kind = V4_FINALIZER_PACKED_OBJECT_KINDS[object_kind_index];
        let Some(state) = self.kind_states.get_mut(&object_kind_index) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "V4 finalizer pack kind state is unavailable",
            ));
        };
        if state.references.is_empty() {
            return Ok(());
        }
        let references = std::mem::take(&mut state.references);
        let pack_no = state.next_pack_no;
        let Some(next_pack_no) = state.next_pack_no.checked_add(1) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "V4 finalizer pack number overflow",
            ));
        };
        state.next_pack_no = next_pack_no;
        let first = references[0];
        let last = references[references.len() - 1];
        let coordinate_count = references.len() as u32;
        let mut entry_count = 0u64;
        let mut logical_byte_count = 0u64;
        for reference in &references {
            let Some(next_entry_count) = entry_count.checked_add(reference.entry_count as u64)
            else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "entry count overflow",
                ));
            };
            entry_count = next_entry_count;
            let Some(next_logical_byte_count) =
                logical_byte_count.checked_add(reference.raw_byte_count as u64)
            else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "logical byte count overflow",
                ));
            };
            logical_byte_count = next_logical_byte_count;
        }
        let map_payload = encode_v4_finalizer_map_pack(object_kind, &references)?;
        let map_block_hash = shared_v3_block_hash(
            PTG2_V3_SHARED_BLOCK_FORMAT_VERSION,
            V4_FINALIZER_MAP_BLOCK_KIND,
            "none",
            &map_payload,
        )?;
        let map_block_key = i64::try_from(self.map_block_count).map_err(to_io_error)?;
        let map_payload_bytes = map_payload.len() as i64;

        let map_format_version = PTG2_V3_SHARED_BLOCK_FORMAT_VERSION.to_be_bytes();
        let map_block_key_bytes = map_block_key.to_be_bytes();
        let zero_fragment = 0i32.to_be_bytes();
        let coordinate_count_i64 = i64::from(coordinate_count).to_be_bytes();
        let map_payload_bytes = map_payload_bytes.to_be_bytes();
        self.map_blocks.write_row(
            [
                &map_block_hash,
                &map_format_version,
                V4_FINALIZER_MAP_BLOCK_KIND.as_bytes(),
                &map_block_key_bytes,
                &zero_fragment,
                &coordinate_count_i64,
                b"none",
                &map_payload_bytes,
                &map_payload_bytes,
                &map_payload,
            ],
            "map block row count",
        )?;

        let pack_no_bytes = i32::try_from(pack_no).map_err(to_io_error)?.to_be_bytes();
        let first_block_key = first.block_key.to_be_bytes();
        let first_fragment_no = first.fragment_no.to_be_bytes();
        let last_block_key = last.block_key.to_be_bytes();
        let last_fragment_no = last.fragment_no.to_be_bytes();
        let coordinate_count_bytes = i32::try_from(coordinate_count)
            .map_err(to_io_error)?
            .to_be_bytes();
        let entry_count_bytes = i64::try_from(entry_count)
            .map_err(to_io_error)?
            .to_be_bytes();
        let logical_byte_count_bytes = i64::try_from(logical_byte_count)
            .map_err(to_io_error)?
            .to_be_bytes();
        self.map_packs.write_row(
            [
                object_kind.as_bytes(),
                &pack_no_bytes,
                &first_block_key,
                &first_fragment_no,
                &last_block_key,
                &last_fragment_no,
                &coordinate_count_bytes,
                &entry_count_bytes,
                &logical_byte_count_bytes,
                &map_block_hash,
            ],
            "map pack row count",
        )?;

        state.digest.update(pack_no.to_be_bytes());
        state.digest.update(first.block_key.to_be_bytes());
        state
            .digest
            .update((first.fragment_no as u32).to_be_bytes());
        state.digest.update(last.block_key.to_be_bytes());
        state.digest.update((last.fragment_no as u32).to_be_bytes());
        state.digest.update(coordinate_count.to_be_bytes());
        state.digest.update(entry_count.to_be_bytes());
        state.digest.update(logical_byte_count.to_be_bytes());
        state.digest.update(map_block_hash);
        add_v4_finalizer_count(&mut self.map_block_count, 1, "map block count")?;
        add_v4_finalizer_count(
            &mut self.stored_map_byte_count,
            map_payload.len() as u64,
            "stored map byte count",
        )
    }

    pub(crate) fn finish(mut self, staged_root: &Path) -> io::Result<V4FinalizerLaneSummary> {
        let kind_indices = self.kind_states.keys().copied().collect::<Vec<_>>();
        for object_kind_index in kind_indices {
            self.flush_kind(object_kind_index)?;
        }
        if self.coordinate_count == 0
            || self
                .kind_states
                .values()
                .any(|state| state.coordinate_count == 0)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "V4 finalizer pack lane {:?} does not contain every required object kind",
                    self.source.name
                ),
            ));
        }
        let mut kind_digests = Vec::with_capacity(self.kind_states.len());
        let mut kind_digest_json = Map::new();
        for (object_kind_index, state) in &self.kind_states {
            let digest: [u8; 32] = state.digest.clone().finalize().into();
            kind_digest_json.insert(
                V4_FINALIZER_PACKED_OBJECT_KINDS[*object_kind_index].to_owned(),
                json!(sha256_hex(&digest)),
            );
            kind_digests.push((*object_kind_index, digest));
        }
        let lane_directory = staged_root.join(self.source.name);
        let target_blocks = self.target_blocks.finish()?;
        let map_blocks = self.map_blocks.finish()?;
        let map_packs = self.map_packs.finish()?;
        File::open(&lane_directory)?.sync_all()?;
        Ok((
            json!({
                "name": self.source.name,
                "source": {
                    "path": self.source.path.display().to_string(),
                    "byte_count": self.source.byte_count,
                    "sha256": sha256_hex(&self.source.sha256),
                    "row_count": self.source_row_count,
                    "stored_payload_bytes": self.source_stored_payload_bytes,
                },
                "target_blocks": target_blocks,
                "map_blocks": map_blocks,
                "map_packs": map_packs,
                "object_kinds": self.source.object_kinds,
                "map_pack_count": self.map_block_count,
                "coordinate_count": self.coordinate_count,
                "target_block_count": self.target_block_count,
                "target_stored_byte_count": self.target_stored_byte_count,
                "entry_count": self.entry_count,
                "logical_byte_count": self.logical_byte_count,
                "stored_byte_count": self.stored_byte_count,
                "stored_map_byte_count": self.stored_map_byte_count,
                "kind_digests": kind_digest_json,
            }),
            kind_digests,
        ))
    }
}

pub(crate) struct V4FinalizerCanonicalSegment {
    pub(crate) path: PathBuf,
    pub(crate) writer: CountingWriter<BufWriter<File>>,
    pub(crate) row_count: u64,
}

impl V4FinalizerCanonicalSegment {
    pub(crate) fn new(path: PathBuf) -> io::Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(Self {
            path,
            writer: CountingWriter::new(BufWriter::new(file)),
            row_count: 0,
        })
    }

    pub(crate) fn write_mapping(&mut self, row: &V4FinalizerSourceRow) -> io::Result<()> {
        let object_kind_bytes = row.object_kind.as_bytes();
        let mut encoded = [0u8; 120];
        let mut end = 4;
        encoded[..end].copy_from_slice(&(object_kind_bytes.len() as u32).to_be_bytes());
        encoded[end..end + object_kind_bytes.len()].copy_from_slice(object_kind_bytes);
        end += object_kind_bytes.len();
        encoded[end..end + 8].copy_from_slice(&row.block_key.to_be_bytes());
        end += 8;
        encoded[end..end + 4].copy_from_slice(&(row.fragment_no as u32).to_be_bytes());
        end += 4;
        encoded[end..end + 8].copy_from_slice(&(row.entry_count as u64).to_be_bytes());
        end += 8;
        encoded[end..end + 32].copy_from_slice(&row.block_hash);
        end += 32;
        self.writer.write_all(&encoded[..end])?;
        add_v4_finalizer_count(&mut self.row_count, 1, "canonical row count")
    }

    pub(crate) fn finish(mut self) -> io::Result<(PathBuf, u64, u64)> {
        self.writer.flush()?;
        self.writer.inner.get_ref().sync_all()?;
        Ok((self.path, self.row_count, self.writer.byte_count))
    }
}

pub(crate) fn v4_finalizer_object_kind_index(object_kind: &str) -> Option<usize> {
    V4_FINALIZER_PACKED_OBJECT_KINDS
        .iter()
        .position(|candidate| *candidate == object_kind)
}

pub(crate) fn parse_v4_finalizer_source_row(
    fields: &[Option<Vec<u8>>],
) -> io::Result<V4FinalizerSourceRow> {
    let block_hash_field = required_pg_binary_field(fields, 0, "block_hash")?;
    let block_hash: [u8; 32] = block_hash_field.try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer source block_hash must contain 32 bytes",
        )
    })?;
    let format_field = required_pg_binary_field(fields, 1, "format_version")?;
    if format_field.len() != 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer source format_version width changed",
        ));
    }
    let format_version = i16::from_be_bytes([format_field[0], format_field[1]]);
    if format_version != PTG2_V3_SHARED_BLOCK_FORMAT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer source format_version is incompatible",
        ));
    }
    let object_kind_field = required_pg_binary_field(fields, 2, "object_kind")?;
    let object_kind_text = std::str::from_utf8(object_kind_field).map_err(to_io_error)?;
    if object_kind_field.is_empty() || object_kind_field.len() > 64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer source object_kind is invalid",
        ));
    }
    let object_kind_index = v4_finalizer_object_kind_index(object_kind_text).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("V4 finalizer source object kind {object_kind_text:?} is unsupported"),
        )
    })?;
    let object_kind = V4_FINALIZER_PACKED_OBJECT_KINDS[object_kind_index];
    let read_nonnegative_i64 = |index, name| -> io::Result<i64> {
        let field = required_pg_binary_field(fields, index, name)?;
        Ok(pg_binary_nonnegative_int8(field, name)? as i64)
    };
    let block_key = read_nonnegative_i64(3, "block_key")?;
    let fragment_field = required_pg_binary_field(fields, 4, "fragment_no")?;
    if fragment_field.len() != 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer source fragment_no width changed",
        ));
    }
    let fragment_no = i32::from_be_bytes([
        fragment_field[0],
        fragment_field[1],
        fragment_field[2],
        fragment_field[3],
    ]);
    if fragment_no < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer source fragment_no cannot be negative",
        ));
    }
    let entry_count = read_nonnegative_i64(5, "entry_count")?;
    let codec_field = required_pg_binary_field(fields, 6, "codec")?;
    let (codec, codec_index) = match codec_field {
        b"none" => ("none", 0),
        b"zlib" => ("zlib", 1),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "V4 finalizer source codec is invalid",
            ));
        }
    };
    let raw_byte_count = read_nonnegative_i64(7, "raw_byte_count")?;
    let stored_byte_count = read_nonnegative_i64(8, "stored_byte_count")?;
    let payload = required_pg_binary_field(fields, 9, "payload")?.to_vec();
    if codec == "none" && raw_byte_count != stored_byte_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer uncompressed source byte counts do not match",
        ));
    }
    if payload.len() != stored_byte_count as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer source payload length does not match stored_byte_count",
        ));
    }
    Ok(V4FinalizerSourceRow {
        block_hash,
        format_version,
        object_kind,
        object_kind_index,
        block_key,
        fragment_no,
        entry_count,
        codec,
        codec_index,
        raw_byte_count,
        stored_byte_count,
        payload,
    })
}

pub(crate) fn encode_v4_finalizer_map_pack(
    object_kind: &str,
    references: &[V4FinalizerMapReference],
) -> io::Result<Vec<u8>> {
    if object_kind.is_empty()
        || object_kind.len() > 64
        || references.is_empty()
        || references.len() > V4_FINALIZER_PACK_MAX_COORDINATES
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer map pack geometry is invalid",
        ));
    }
    let mut payload = Vec::with_capacity(80 + references.len() * 52);
    payload.extend_from_slice(V4_FINALIZER_MAP_MAGIC);
    payload.extend_from_slice(&V4_FINALIZER_MAP_FORMAT_VERSION.to_be_bytes());
    payload.extend_from_slice(&(object_kind.len() as u16).to_be_bytes());
    payload.extend_from_slice(&(references.len() as u32).to_be_bytes());
    payload.extend_from_slice(object_kind.as_bytes());
    payload.resize(80, 0);
    for reference in references {
        payload.extend_from_slice(&(reference.block_key as u64).to_be_bytes());
        payload.extend_from_slice(&(reference.fragment_no as u32).to_be_bytes());
        payload.extend_from_slice(&(reference.entry_count as u64).to_be_bytes());
        payload.extend_from_slice(&reference.block_hash);
    }
    Ok(payload)
}

pub(crate) fn process_v4_finalizer_pack_lane(
    lane: &mut V4FinalizerPackLaneWriter,
    canonical_segments: &mut [V4FinalizerCanonicalSegment],
    target_metadata_by_hash: &mut HashMap<[u8; 32], V4FinalizerTargetMetadata>,
    target_identity_max_entries: usize,
) -> io::Result<()> {
    let source = V4FinalizerPackAuthenticatingReader::new(File::open(&lane.source.path)?);
    let mut reader = BufReader::with_capacity(1024 * 1024, source);
    let mut header = [0u8; 19];
    reader.read_exact(&mut header)?;
    if header != *b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer source PostgreSQL binary COPY header is incompatible",
        ));
    }
    while let Some(fields) = read_pg_binary_copy_row(&mut reader, 10, "V4 finalizer source")? {
        let row = parse_v4_finalizer_source_row(&fields)?;
        let metadata = row.target_metadata();
        match target_metadata_by_hash.get(&row.block_hash) {
            Some(previous) if *previous != metadata => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "V4 finalizer duplicate hash has conflicting metadata",
                ));
            }
            Some(_) => {}
            None => {
                if target_metadata_by_hash.len() >= target_identity_max_entries {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "V4 finalizer target identity map exceeds --identity-map-max-bytes",
                    ));
                }
                target_metadata_by_hash.insert(row.block_hash, metadata);
                lane.write_target(&row)?;
            }
        }
        canonical_segments[row.object_kind_index].write_mapping(&row)?;
        lane.add_mapping(&row)?;
    }
    let mut trailing = [0u8; 1];
    if reader.read(&mut trailing)? != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer source PostgreSQL binary COPY contains trailing bytes",
        ));
    }
    let (observed_bytes, observed_sha256) = reader.into_inner().finish();
    if observed_bytes != lane.source.byte_count || observed_sha256 != lane.source.sha256 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "V4 finalizer pack lane {:?} source content changed",
                lane.source.name
            ),
        ));
    }
    if lane.source_row_count != lane.source.row_count
        || lane.source_stored_payload_bytes != lane.source.stored_payload_bytes
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "V4 finalizer pack lane {:?} source aggregates changed",
                lane.source.name
            ),
        ));
    }
    Ok(())
}

pub(crate) fn finish_v4_finalizer_canonical_segments(
    segments: Vec<V4FinalizerCanonicalSegment>,
    directory: &Path,
) -> io::Result<([u8; 32], u64, u64)> {
    let mut digest = Sha256::new();
    digest.update(V4_FINALIZER_PACK_MAPPING_HASH_DOMAIN);
    let mut mapping_count = 0u64;
    let mut canonical_byte_count = 0u64;
    for segment in segments {
        let (path, row_count, byte_count) = segment.finish()?;
        let Some(next_mapping_count) = mapping_count.checked_add(row_count) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "canonical mapping count overflow",
            ));
        };
        mapping_count = next_mapping_count;
        let Some(next_canonical_byte_count) = canonical_byte_count.checked_add(byte_count) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "canonical byte count overflow",
            ));
        };
        canonical_byte_count = next_canonical_byte_count;
        let mut reader = BufReader::new(File::open(&path)?);
        let mut buffer = [0u8; 1024 * 1024];
        loop {
            let byte_count = reader.read(&mut buffer)?;
            if byte_count == 0 {
                break;
            }
            digest.update(&buffer[..byte_count]);
        }
        drop(reader);
        std::fs::remove_file(path)?;
    }
    std::fs::remove_dir(directory)?;
    Ok((
        digest.finalize().into(),
        mapping_count,
        canonical_byte_count,
    ))
}

pub(crate) fn v4_finalizer_pack_root_digest(kind_digests: &[[u8; 32]; 6]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(V4_FINALIZER_PACK_ROOT_HASH_DOMAIN);
    digest.update((V4_FINALIZER_PACKED_OBJECT_KINDS.len() as u32).to_be_bytes());
    for (object_kind, kind_digest) in V4_FINALIZER_PACKED_OBJECT_KINDS.iter().zip(kind_digests) {
        digest.update((object_kind.len() as u32).to_be_bytes());
        digest.update(object_kind.as_bytes());
        digest.update(kind_digest);
    }
    digest.finalize().into()
}

pub(crate) fn validate_v4_finalizer_pack_aggregates(
    lane_kind_digests: &[Vec<(usize, [u8; 32])>],
    lane_summaries: &[Value],
    canonical_mapping_count: u64,
    target_block_count: u64,
) -> io::Result<[[u8; 32]; 6]> {
    let mut kind_digests = [[0u8; 32]; 6];
    let mut seen_kind_digests = [false; 6];
    for (object_kind_index, digest) in lane_kind_digests.iter().flatten() {
        let Some(seen) = seen_kind_digests.get_mut(*object_kind_index) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "V4 finalizer pack kind digest index is invalid",
            ));
        };
        if *seen {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "V4 finalizer pack kind digest is duplicated across lanes",
            ));
        }
        *seen = true;
        kind_digests[*object_kind_index] = *digest;
    }
    if !seen_kind_digests.into_iter().all(|present| present) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer pack kind digest set is incomplete",
        ));
    }
    let mut coordinate_count = 0u64;
    let mut aggregate_target_block_count = 0u64;
    for lane in lane_summaries {
        let Some(next_coordinate_count) =
            coordinate_count.checked_add(lane["coordinate_count"].as_u64().unwrap_or(0))
        else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "V4 finalizer coordinate_count aggregate overflow",
            ));
        };
        coordinate_count = next_coordinate_count;
        let Some(next_target_block_count) = aggregate_target_block_count
            .checked_add(lane["target_block_count"].as_u64().unwrap_or(0))
        else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "V4 finalizer target_block_count aggregate overflow",
            ));
        };
        aggregate_target_block_count = next_target_block_count;
    }
    if canonical_mapping_count != coordinate_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer canonical mapping count changed",
        ));
    }
    if target_block_count != aggregate_target_block_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "V4 finalizer target block count changed",
        ));
    }
    Ok(kind_digests)
}

pub(crate) fn pack_v4_finalizer_copies(options: &V4FinalizerPackOptions) -> io::Result<Value> {
    let started_at = Instant::now();
    let (coordinates_per_pack, source_lanes) =
        load_v4_finalizer_pack_manifest(&options.manifest_path)?;
    let target_identity_max_entries =
        options.identity_map_max_bytes / V4_FINALIZER_TARGET_IDENTITY_BYTES_PER_ENTRY;
    let output = AtomicFinalizerDirectory::new(&options.output_directory)?;
    let canonical_directory = output.path(".canonical");
    std::fs::create_dir(&canonical_directory)?;
    let mut canonical_segments = V4_FINALIZER_PACKED_OBJECT_KINDS
        .iter()
        .enumerate()
        .map(|(index, _)| {
            V4FinalizerCanonicalSegment::new(
                canonical_directory.join(format!("kind-{index:02}.bin")),
            )
        })
        .collect::<io::Result<Vec<_>>>()?;
    let mut lanes = source_lanes
        .into_iter()
        .map(|source| {
            V4FinalizerPackLaneWriter::new(
                source,
                coordinates_per_pack,
                &output.staged_path,
                &options.output_directory,
            )
        })
        .collect::<io::Result<Vec<_>>>()?;
    let mut target_metadata_by_hash = HashMap::new();
    for lane in &mut lanes {
        process_v4_finalizer_pack_lane(
            lane,
            &mut canonical_segments,
            &mut target_metadata_by_hash,
            target_identity_max_entries,
        )?;
    }
    let (canonical_mapping_digest, canonical_mapping_count, canonical_byte_count) =
        finish_v4_finalizer_canonical_segments(canonical_segments, &canonical_directory)?;
    let mut target_hashes = target_metadata_by_hash.keys().collect::<Vec<_>>();
    target_hashes.sort_unstable();
    let mut target_identity_digest = Sha256::new();
    target_identity_digest.update(V4_FINALIZER_PACK_TARGET_HASH_DOMAIN);
    for block_hash in target_hashes {
        target_identity_digest.update(block_hash);
    }
    let target_identity_digest: [u8; 32] = target_identity_digest.finalize().into();
    let target_block_count = target_metadata_by_hash.len() as u64;

    let mut lane_summaries = Vec::with_capacity(2);
    let mut lane_kind_digests = Vec::with_capacity(2);
    for lane in lanes {
        let (summary, kind_digests) = lane.finish(&output.staged_path)?;
        lane_summaries.push(summary);
        lane_kind_digests.push(kind_digests);
    }
    let kind_digests = validate_v4_finalizer_pack_aggregates(
        &lane_kind_digests,
        &lane_summaries,
        canonical_mapping_count,
        target_block_count,
    )?;
    let map_digest = v4_finalizer_pack_root_digest(&kind_digests);
    let summary = json!({
        "format": V4_FINALIZER_PACK_FORMAT,
        "output_directory": options.output_directory.display().to_string(),
        "coordinates_per_pack": coordinates_per_pack,
        "map_digest": sha256_hex(&map_digest),
        "canonical_mapping_digest": sha256_hex(&canonical_mapping_digest),
        "canonical_mapping_count": canonical_mapping_count,
        "canonical_byte_count": canonical_byte_count,
        "target_identity_digest": sha256_hex(&target_identity_digest),
        "target_block_count": target_block_count,
        "object_kinds": V4_FINALIZER_PACKED_OBJECT_KINDS,
        "lanes": lane_summaries,
        "elapsed_seconds": started_at.elapsed().as_secs_f64(),
    });
    let summary_path = output.path("summary.json");
    let summary_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(summary_path)?;
    let mut summary_file = summary_file;
    serde_json::to_writer(&mut summary_file, &summary).map_err(to_io_error)?;
    summary_file.write_all(b"\n")?;
    summary_file.sync_all()?;
    output.commit()?;
    Ok(summary)
}

pub(crate) fn run_v4_finalizer_pack(arguments: &[String]) -> io::Result<()> {
    let options = parse_v4_finalizer_pack_options(arguments)?;
    let summary = pack_v4_finalizer_copies(&options)?;
    let mut writer = BufWriter::new(io::stdout().lock());
    emit_json_record(&mut writer, "v4_finalizer_pack_summary", &summary)?;
    writer.flush()
}
