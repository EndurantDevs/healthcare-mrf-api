// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! PostgreSQL COPY escaping/unescaping, parent key interning, and binary shard codecs.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::RwLock;

#[inline]
pub(super) fn pg_unescape(field: &str) -> Option<String> {
    if field == r"\N" || field.is_empty() {
        return None;
    }
    if !field.as_bytes().contains(&b'\\') {
        return Some(field.to_owned());
    }
    ptg2_scanner::address_canon::decode_copy_field(field).filter(|decoded| !decoded.is_empty())
}

#[inline]
pub(super) fn pg_unescape_cow(field: &str) -> Option<Cow<'_, str>> {
    if field == r"\N" || field.is_empty() {
        return None;
    }
    if !field.as_bytes().contains(&b'\\') {
        return Some(Cow::Borrowed(field));
    }
    pg_unescape(field).map(Cow::Owned)
}

#[inline]
pub(super) fn split_tsv_fixed<const N: usize>(line: &str) -> ([&str; N], usize) {
    let mut out = [""; N];
    let mut count = 0usize;
    for part in line.split('\t') {
        if count < N {
            out[count] = part;
        }
        count += 1;
    }
    (out, count)
}

#[inline]
pub(super) fn pg_field_fast(raw: &str) -> Option<&str> {
    if raw.is_empty() || raw == r"\N" {
        None
    } else {
        Some(raw)
    }
}

pub(super) fn write_pg_escaped<W: Write>(w: &mut W, s: &str) -> io::Result<()> {
    if !s
        .bytes()
        .any(|b| matches!(b, b'\\' | b'\t' | b'\n' | b'\r' | 0x08 | 0x0b | 0x0c))
    {
        return w.write_all(s.as_bytes());
    }
    for b in s.bytes() {
        match b {
            b'\\' => w.write_all(b"\\\\")?,
            0x08 => w.write_all(b"\\b")?,
            0x0c => w.write_all(b"\\f")?,
            b'\t' => w.write_all(b"\\t")?,
            b'\n' => w.write_all(b"\\n")?,
            b'\r' => w.write_all(b"\\r")?,
            0x0b => w.write_all(b"\\v")?,
            _ => w.write_all(&[b])?,
        }
    }
    Ok(())
}

pub(super) struct ParentInterner {
    to_id: HashMap<String, u16>,
    pub names: Vec<String>,
}

impl ParentInterner {
    pub(super) fn new() -> Self {
        Self {
            to_id: HashMap::new(),
            names: Vec::new(),
        }
    }

    pub(super) fn lookup(&self, name: &str) -> Option<u16> {
        self.to_id.get(name).copied()
    }

    pub(super) fn intern(&mut self, name: String) -> io::Result<u16> {
        if let Some(&id) = self.to_id.get(&name) {
            return Ok(id);
        }
        let id = u16::try_from(self.names.len()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("parent interner exceeded u16 capacity ({})", u16::MAX),
            )
        })?;
        self.names.push(name.clone());
        self.to_id.insert(name, id);
        Ok(id)
    }

    /// Reassign numeric IDs in deterministic alphabetical order and return `old_id -> new_id`.
    pub(super) fn canonicalize_alphabetical(&mut self) -> Vec<u16> {
        let mut order: Vec<usize> = (0..self.names.len()).collect();
        order.sort_by(|&a, &b| self.names[a].cmp(&self.names[b]));
        let mut old_to_new = vec![0u16; self.names.len()];
        let mut new_names = Vec::with_capacity(self.names.len());
        let mut new_to_id = HashMap::with_capacity(self.names.len());
        for (new_idx, &old_idx) in order.iter().enumerate() {
            let new_id = new_idx as u16;
            old_to_new[old_idx] = new_id;
            let name = self.names[old_idx].clone();
            new_to_id.insert(name.clone(), new_id);
            new_names.push(name);
        }
        self.names = new_names;
        self.to_id = new_to_id;
        old_to_new
    }

    pub(super) fn name(&self, id: u16) -> &str {
        self.names
            .get(id as usize)
            .map(String::as_str)
            .unwrap_or("ORG:UNKNOWN")
    }
}

pub(super) fn intern_parent_shared(lock: &RwLock<ParentInterner>, name: String) -> io::Result<u16> {
    if let Some(id) = lock.read().unwrap().lookup(&name) {
        return Ok(id);
    }
    lock.write().unwrap().intern(name)
}

// The private shard carries base_bldg_hash, interned compat_sig_id, full office UUID,
// and variable location_key, building_key, and unit_norm.
const STAGE_HEADER_LEN: usize = 54;

/// Binary packed stage row: fixed header + variable location_key + building_key + unit_norm.
#[derive(Clone)]
pub(super) struct StageRec {
    pub npi: u64,
    pub base_bldg_hash: u64,
    pub bldg_hash: u64,
    pub compat_sig_id: u32,
    pub office_key: Option<[u8; 16]>,
    pub flags: u16,
    pub state: [u8; 2],
    pub lat: f32,
    pub lon: f32,
    pub location_key: String,
    pub building_key: String,
    pub base_building_key: Option<String>,
    pub unit_norm: String,
    pub resolved_sig: String,
}

impl StageRec {
    #[inline]
    pub(super) fn base_building_key(&self) -> &str {
        self.base_building_key
            .as_deref()
            .unwrap_or(self.building_key.as_str())
    }
}

pub(super) struct StageRecRef<'a> {
    pub npi: u64,
    pub base_bldg_hash: u64,
    pub compat_sig_id: u32,
    pub office_key: Option<[u8; 16]>,
    pub flags: u16,
    pub state: [u8; 2],
    pub lat: f32,
    pub lon: f32,
    pub location_key: &'a str,
    pub building_key: &'a str,
    pub unit_norm: &'a str,
}

pub(super) fn write_stage_rec<W: Write>(w: &mut W, rec: &StageRecRef<'_>) -> io::Result<()> {
    let lk = rec.location_key.as_bytes();
    let bk = rec.building_key.as_bytes();
    let un = rec.unit_norm.as_bytes();
    let lk_len = lk.len().min(u16::MAX as usize);
    let bk_len = bk.len().min(u8::MAX as usize);
    let un_len = u16::try_from(un.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("normalized unit_norm exceeds u16::MAX ({} bytes)", un.len()),
        )
    })?;
    let mut hdr = [0u8; STAGE_HEADER_LEN];
    hdr[0..8].copy_from_slice(&rec.npi.to_le_bytes());
    hdr[8..16].copy_from_slice(&rec.base_bldg_hash.to_le_bytes());
    hdr[16..20].copy_from_slice(&rec.compat_sig_id.to_le_bytes());
    hdr[20..22].copy_from_slice(&rec.flags.to_le_bytes());
    hdr[22] = rec.state[0];
    hdr[23] = rec.state[1];
    hdr[24..28].copy_from_slice(&rec.lat.to_le_bytes());
    hdr[28..32].copy_from_slice(&rec.lon.to_le_bytes());
    hdr[32..34].copy_from_slice(&(lk_len as u16).to_le_bytes());
    hdr[34] = bk_len as u8;
    hdr[35..37].copy_from_slice(&un_len.to_le_bytes());
    if let Some(key) = rec.office_key {
        hdr[37] = 1;
        hdr[38..54].copy_from_slice(&key);
    }
    w.write_all(&hdr)?;
    w.write_all(&lk[..lk_len])?;
    w.write_all(&bk[..bk_len])?;
    w.write_all(un)
}

pub(super) fn read_stage_shard(path: &Path) -> io::Result<Vec<StageRec>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len() as usize;
    let mut r = BufReader::with_capacity(256 * 1024, file);
    let mut out = Vec::with_capacity(len / (STAGE_HEADER_LEN + 64));
    let mut hdr = [0u8; STAGE_HEADER_LEN];
    loop {
        match r.read_exact(&mut hdr) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        }
        let npi = u64::from_le_bytes(hdr[0..8].try_into().unwrap());
        let base_bldg_hash = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
        let compat_sig_id = u32::from_le_bytes(hdr[16..20].try_into().unwrap());
        let flags = u16::from_le_bytes(hdr[20..22].try_into().unwrap());
        let state = [hdr[22], hdr[23]];
        let lat = f32::from_le_bytes(hdr[24..28].try_into().unwrap());
        let lon = f32::from_le_bytes(hdr[28..32].try_into().unwrap());
        let lk_len = u16::from_le_bytes(hdr[32..34].try_into().unwrap()) as usize;
        let bk_len = hdr[34] as usize;
        let un_len = u16::from_le_bytes(hdr[35..37].try_into().unwrap()) as usize;
        let mut lk = vec![0u8; lk_len];
        let mut bk = vec![0u8; bk_len];
        let mut un = vec![0u8; un_len];
        r.read_exact(&mut lk)?;
        r.read_exact(&mut bk)?;
        if un_len > 0 {
            r.read_exact(&mut un)?;
        }
        out.push(StageRec {
            npi,
            base_bldg_hash,
            bldg_hash: base_bldg_hash,
            compat_sig_id,
            office_key: (hdr[37] != 0).then(|| hdr[38..54].try_into().unwrap()),
            flags,
            state,
            lat,
            lon,
            location_key: String::from_utf8_lossy(&lk).into_owned(),
            building_key: String::from_utf8_lossy(&bk).into_owned(),
            base_building_key: None,
            unit_norm: String::from_utf8_lossy(&un).into_owned(),
            resolved_sig: String::new(),
        });
    }
    Ok(out)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct PayerRec {
    pub npi: u64,
    pub channel: u8,
    pub parent_id: u16,
    pub base_bldg_hash: u64,
    pub bldg_hash: u64,
    pub compat_sig_id: u32,
    pub office_key: Option<[u8; 16]>,
    pub is_first_party_operator: bool,
}

const PAYER_REC_LEN: usize = 40;

pub(super) fn write_payer_rec<W: Write>(w: &mut W, rec: PayerRec) -> io::Result<()> {
    let mut buf = [0u8; PAYER_REC_LEN];
    buf[0..8].copy_from_slice(&rec.npi.to_le_bytes());
    buf[8..16].copy_from_slice(&rec.base_bldg_hash.to_le_bytes());
    buf[16..20].copy_from_slice(&rec.compat_sig_id.to_le_bytes());
    buf[20..22].copy_from_slice(&rec.parent_id.to_le_bytes());
    buf[22] = rec.channel;
    let mut flag_byte = 0u8;
    if let Some(key) = rec.office_key {
        flag_byte |= 1;
        buf[24..40].copy_from_slice(&key);
    }
    if rec.channel == b'f' && rec.is_first_party_operator {
        flag_byte |= 2;
    }
    buf[23] = flag_byte;
    w.write_all(&buf)
}

pub(super) fn read_payer_shard(path: &Path) -> io::Result<Vec<PayerRec>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len() as usize;
    if !len.is_multiple_of(PAYER_REC_LEN) {
        return Err(io::Error::other("truncated payer shard file"));
    }
    let mut r = BufReader::with_capacity(256 * 1024, file);
    let mut out = Vec::with_capacity(len / PAYER_REC_LEN);
    let mut buf = [0u8; PAYER_REC_LEN];
    loop {
        match r.read_exact(&mut buf) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        }
        let base_bldg_hash = u64::from_le_bytes(buf[8..16].try_into().unwrap());
        let flag_byte = buf[23];
        out.push(PayerRec {
            npi: u64::from_le_bytes(buf[0..8].try_into().unwrap()),
            base_bldg_hash,
            bldg_hash: base_bldg_hash,
            compat_sig_id: u32::from_le_bytes(buf[16..20].try_into().unwrap()),
            parent_id: u16::from_le_bytes(buf[20..22].try_into().unwrap()),
            channel: buf[22],
            office_key: ((flag_byte & 1) != 0).then(|| buf[24..40].try_into().unwrap()),
            is_first_party_operator: buf[22] == b'f' && (flag_byte & 2) != 0,
        });
    }
    Ok(out)
}

const TAX_HEADER_LEN: usize = 10;

/// Compact per-NPI taxonomy/primary-license shard record for V13 stale-`cms_doctors` revocation.
pub(super) struct TaxRec {
    pub npi: u64,
    pub is_telehealth: bool,
    pub pri_lic_states: Vec<[u8; 2]>,
}

pub(super) fn write_tax_rec<W: Write>(
    w: &mut W,
    npi: u64,
    is_telehealth: bool,
    pri_lic_states: &[[u8; 2]],
) -> io::Result<()> {
    let n_lic = pri_lic_states.len().min(u8::MAX as usize);
    let mut hdr = [0u8; TAX_HEADER_LEN];
    hdr[0..8].copy_from_slice(&npi.to_le_bytes());
    hdr[8] = u8::from(is_telehealth);
    hdr[9] = n_lic as u8;
    w.write_all(&hdr)?;
    for st in &pri_lic_states[..n_lic] {
        w.write_all(st)?;
    }
    Ok(())
}

pub(super) fn read_tax_shard(path: &Path) -> io::Result<Vec<TaxRec>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len() as usize;
    let mut r = BufReader::with_capacity(256 * 1024, file);
    let mut out = Vec::with_capacity(len / (TAX_HEADER_LEN + 2));
    let mut hdr = [0u8; TAX_HEADER_LEN];
    loop {
        match r.read_exact(&mut hdr) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        }
        let npi = u64::from_le_bytes(hdr[0..8].try_into().unwrap());
        let is_telehealth = hdr[8] != 0;
        let n_lic = hdr[9] as usize;
        let mut pri_lic_states = Vec::with_capacity(n_lic);
        for _ in 0..n_lic {
            let mut st = [0u8; 2];
            r.read_exact(&mut st)?;
            pri_lic_states.push(st);
        }
        out.push(TaxRec {
            npi,
            is_telehealth,
            pri_lic_states,
        });
    }
    Ok(out)
}

pub(super) fn parse_pri_lic_states_csv(raw: &str, out: &mut Vec<[u8; 2]>) {
    out.clear();
    for tok in raw.split(',') {
        let sb = tok.trim().as_bytes();
        if sb.len() == 2 && sb[0].is_ascii_alphabetic() && sb[1].is_ascii_alphabetic() {
            let st = [sb[0].to_ascii_uppercase(), sb[1].to_ascii_uppercase()];
            if !out.contains(&st) {
                out.push(st);
            }
        }
    }
}

pub(super) fn shard_path(work_dir: &Path, prefix: &str, shard: usize) -> PathBuf {
    work_dir.join(format!("{prefix}_{shard:03}.bin"))
}
