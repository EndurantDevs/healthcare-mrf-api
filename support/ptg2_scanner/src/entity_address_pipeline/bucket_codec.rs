//! Compact binary bucket serialization for `RawBucketEntry` shuffle files.

use std::io::{self, Read, Write};

use crate::entity_address_pipeline::raw_codec::RawBucketEntry;

fn write_str<W: Write>(w: &mut W, text: &str) -> io::Result<()> {
    let bytes = text.as_bytes();
    w.write_all(&(bytes.len() as u32).to_le_bytes())?;
    w.write_all(bytes)
}

fn write_opt_str<W: Write>(w: &mut W, opt: Option<&str>) -> io::Result<()> {
    match opt {
        None => w.write_all(&u32::MAX.to_le_bytes()),
        Some(text) => write_str(w, text),
    }
}

fn write_opt_i64<W: Write>(w: &mut W, opt: Option<i64>) -> io::Result<()> {
    match opt {
        None => w.write_all(&[0]),
        Some(num) => {
            w.write_all(&[1])?;
            w.write_all(&num.to_le_bytes())
        }
    }
}

fn write_vec_i32<W: Write>(w: &mut W, ints: &[i32]) -> io::Result<()> {
    w.write_all(&(ints.len() as u32).to_le_bytes())?;
    for &num in ints {
        w.write_all(&num.to_le_bytes())?;
    }
    Ok(())
}

fn write_vec_str<W: Write>(w: &mut W, texts: &[String]) -> io::Result<()> {
    w.write_all(&(texts.len() as u32).to_le_bytes())?;
    for text in texts {
        write_str(w, text)?;
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct NpiContextRecord {
    pub npi: i64,
    pub entity_name: Option<String>,
    pub entity_subtype: Option<String>,
    pub taxonomy_array: Vec<i32>,
    pub plans_network_array: Vec<i32>,
    pub procedures_array: Vec<i32>,
    pub medications_array: Vec<i32>,
}

pub fn write_npi_context_record<W: Write>(w: &mut W, rec: &NpiContextRecord) -> io::Result<()> {
    w.write_all(&rec.npi.to_le_bytes())?;
    write_opt_str(w, rec.entity_name.as_deref())?;
    write_opt_str(w, rec.entity_subtype.as_deref())?;
    write_vec_i32(w, &rec.taxonomy_array)?;
    write_vec_i32(w, &rec.plans_network_array)?;
    write_vec_i32(w, &rec.procedures_array)?;
    write_vec_i32(w, &rec.medications_array)
}

pub fn read_npi_context_record<R: Read>(r: &mut R) -> io::Result<Option<NpiContextRecord>> {
    let mut b8 = [0u8; 8];
    match r.read_exact(&mut b8) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }
    Ok(Some(NpiContextRecord {
        npi: i64::from_le_bytes(b8),
        entity_name: read_opt_str(r)?,
        entity_subtype: read_opt_str(r)?,
        taxonomy_array: read_vec_i32(r)?,
        plans_network_array: read_vec_i32(r)?,
        procedures_array: read_vec_i32(r)?,
        medications_array: read_vec_i32(r)?,
    }))
}

pub fn write_bucket_entry<W: Write>(w: &mut W, entry: &RawBucketEntry) -> io::Result<()> {
    write_str(w, &entry.entity_type)?;
    write_str(w, &entry.entity_id)?;
    write_opt_i64(w, entry.npi)?;
    write_opt_i64(w, entry.inferred_npi)?;
    write_opt_str(w, entry.inference_confidence.as_deref())?;
    write_opt_str(w, entry.inference_method.as_deref())?;
    write_opt_str(w, entry.entity_name.as_deref())?;
    write_opt_str(w, entry.entity_subtype.as_deref())?;
    write_str(w, &entry.row_type)?;
    write_vec_i32(w, &entry.taxonomy_array)?;
    write_vec_i32(w, &entry.plans_network_array)?;
    write_vec_i32(w, &entry.procedures_array)?;
    write_vec_i32(w, &entry.medications_array)?;
    write_vec_str(w, &entry.aca_plan_array)?;
    write_vec_str(w, &entry.aca_network_array)?;
    write_vec_str(w, &entry.ptg_plan_array)?;
    write_vec_str(w, &entry.ptg_source_array)?;
    write_vec_str(w, &entry.group_plan_array)?;
    write_opt_str(w, entry.first_line.as_deref())?;
    write_opt_str(w, entry.second_line.as_deref())?;
    write_opt_str(w, entry.city_name.as_deref())?;
    write_opt_str(w, entry.state_name.as_deref())?;
    write_opt_str(w, entry.postal_code.as_deref())?;
    write_str(w, &entry.country_code)?;
    write_opt_str(w, entry.telephone_number.as_deref())?;
    write_opt_str(w, entry.fax_number.as_deref())?;
    write_opt_str(w, entry.phone_number.as_deref())?;
    write_opt_str(w, entry.phone_extension.as_deref())?;
    write_opt_str(w, entry.fax_number_digits.as_deref())?;
    write_opt_str(w, entry.fax_extension.as_deref())?;
    write_opt_str(w, entry.lat_text.as_deref())?;
    write_opt_str(w, entry.lon_text.as_deref())?;
    write_opt_str(w, entry.date_added.as_deref())?;
    write_opt_str(w, entry.place_id.as_deref())?;
    write_opt_str(w, entry.updated_at.as_deref())?;
    write_opt_i64(w, entry.updated_at_micros)?;
    w.write_all(&entry.source_priority.to_le_bytes())?;
    write_str(w, &entry.address_source)?;
    write_str(w, &entry.source_record_id)?;
    write_opt_str(w, entry.address_key.as_deref())?;
    let flags = u8::from(entry.address_is_aliased)
        | match entry.is_telehealth_only {
            None => 0,
            Some(false) => 2,
            Some(true) => 4,
        }
        | if entry.needs_npi_context { 8 } else { 0 };
    w.write_all(&[flags])?;
    write_opt_str(w, entry.premise_key.as_deref())?;
    write_str(w, &entry.archive_identity_version)?;
    write_str(w, &entry.address_precision)?;
    write_opt_str(w, entry.zip5.as_deref())?;
    write_opt_str(w, entry.state_code.as_deref())?;
    write_opt_str(w, entry.city_norm.as_deref())?;
    w.write_all(&entry.source_id.to_le_bytes())?;
    w.write_all(&entry.source_mask.to_le_bytes())?;
    w.write_all(&entry.address_source_mask.to_le_bytes())?;
    w.write_all(&entry.address_role_id.to_le_bytes())?;
    w.write_all(&entry.location_confidence_id.to_le_bytes())?;
    write_str(w, &entry.row_origin)?;
    write_str(w, &entry.base_address_version)?;
    write_str(w, &entry.location_key)?;
    w.write_all(&entry.checksum.to_le_bytes())
}

fn read_u32<R: Read>(r: &mut R) -> io::Result<u32> {
    let mut buf = [0u8; 4];
    r.read_exact(&mut buf)?;
    Ok(u32::from_le_bytes(buf))
}

fn read_str<R: Read>(r: &mut R) -> io::Result<String> {
    let len = read_u32(r)? as usize;
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf)?;
    String::from_utf8(buf).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

fn read_opt_str<R: Read>(r: &mut R) -> io::Result<Option<String>> {
    let len = read_u32(r)?;
    if len == u32::MAX {
        return Ok(None);
    }
    let mut buf = vec![0u8; len as usize];
    r.read_exact(&mut buf)?;
    String::from_utf8(buf)
        .map(Some)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

fn read_opt_i64<R: Read>(r: &mut R) -> io::Result<Option<i64>> {
    let mut tag = [0u8; 1];
    r.read_exact(&mut tag)?;
    if tag[0] == 0 {
        return Ok(None);
    }
    let mut buf = [0u8; 8];
    r.read_exact(&mut buf)?;
    Ok(Some(i64::from_le_bytes(buf)))
}

fn read_vec_i32<R: Read>(r: &mut R) -> io::Result<Vec<i32>> {
    let count = read_u32(r)? as usize;
    let mut out = Vec::with_capacity(count);
    let mut buf = [0u8; 4];
    for _ in 0..count {
        r.read_exact(&mut buf)?;
        out.push(i32::from_le_bytes(buf));
    }
    Ok(out)
}

fn read_vec_str<R: Read>(r: &mut R) -> io::Result<Vec<String>> {
    let count = read_u32(r)? as usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        out.push(read_str(r)?);
    }
    Ok(out)
}

pub fn read_bucket_entry<R: Read>(r: &mut R) -> io::Result<Option<RawBucketEntry>> {
    let mut len_buf = [0u8; 4];
    match r.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }
    let first_len = u32::from_le_bytes(len_buf) as usize;
    let mut first_bytes = vec![0u8; first_len];
    r.read_exact(&mut first_bytes)?;
    let entity_type = String::from_utf8(first_bytes)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    let entity_id = read_str(r)?;
    let npi = read_opt_i64(r)?;
    let inferred_npi = read_opt_i64(r)?;
    let inference_confidence = read_opt_str(r)?;
    let inference_method = read_opt_str(r)?;
    let entity_name = read_opt_str(r)?;
    let entity_subtype = read_opt_str(r)?;
    let row_type = read_str(r)?;
    let taxonomy_array = read_vec_i32(r)?;
    let plans_network_array = read_vec_i32(r)?;
    let procedures_array = read_vec_i32(r)?;
    let medications_array = read_vec_i32(r)?;
    let aca_plan_array = read_vec_str(r)?;
    let aca_network_array = read_vec_str(r)?;
    let ptg_plan_array = read_vec_str(r)?;
    let ptg_source_array = read_vec_str(r)?;
    let group_plan_array = read_vec_str(r)?;
    let first_line = read_opt_str(r)?;
    let second_line = read_opt_str(r)?;
    let city_name = read_opt_str(r)?;
    let state_name = read_opt_str(r)?;
    let postal_code = read_opt_str(r)?;
    let country_code = read_str(r)?;
    let telephone_number = read_opt_str(r)?;
    let fax_number = read_opt_str(r)?;
    let phone_number = read_opt_str(r)?;
    let phone_extension = read_opt_str(r)?;
    let fax_number_digits = read_opt_str(r)?;
    let fax_extension = read_opt_str(r)?;
    let lat_text = read_opt_str(r)?;
    let lon_text = read_opt_str(r)?;
    let date_added = read_opt_str(r)?;
    let place_id = read_opt_str(r)?;
    let updated_at = read_opt_str(r)?;
    let updated_at_micros = read_opt_i64(r)?;
    let mut b4 = [0u8; 4];
    r.read_exact(&mut b4)?;
    let source_priority = i32::from_le_bytes(b4);
    let address_source = read_str(r)?;
    let source_record_id = read_str(r)?;
    let address_key = read_opt_str(r)?;
    let mut flag_buf = [0u8; 1];
    r.read_exact(&mut flag_buf)?;
    let address_is_aliased = (flag_buf[0] & 1) != 0;
    let is_telehealth_only = match flag_buf[0] & 6 {
        2 => Some(false),
        4 => Some(true),
        _ => None,
    };
    let needs_npi_context = (flag_buf[0] & 8) != 0;
    let premise_key = read_opt_str(r)?;
    let archive_identity_version = read_str(r)?;
    let address_precision = read_str(r)?;
    let zip5 = read_opt_str(r)?;
    let state_code = read_opt_str(r)?;
    let city_norm = read_opt_str(r)?;
    let mut b2 = [0u8; 2];
    let mut b8 = [0u8; 8];
    r.read_exact(&mut b2)?;
    let source_id = i16::from_le_bytes(b2);
    r.read_exact(&mut b8)?;
    let source_mask = i64::from_le_bytes(b8);
    r.read_exact(&mut b8)?;
    let address_source_mask = i64::from_le_bytes(b8);
    r.read_exact(&mut b2)?;
    let address_role_id = i16::from_le_bytes(b2);
    r.read_exact(&mut b2)?;
    let location_confidence_id = i16::from_le_bytes(b2);
    let row_origin = read_str(r)?;
    let base_address_version = read_str(r)?;
    let location_key = read_str(r)?;
    r.read_exact(&mut b8)?;
    let checksum = i64::from_le_bytes(b8);
    Ok(Some(RawBucketEntry {
        entity_type,
        entity_id,
        npi,
        inferred_npi,
        inference_confidence,
        inference_method,
        entity_name,
        entity_subtype,
        row_type,
        taxonomy_array,
        plans_network_array,
        procedures_array,
        medications_array,
        aca_plan_array,
        aca_network_array,
        ptg_plan_array,
        ptg_source_array,
        group_plan_array,
        first_line,
        second_line,
        city_name,
        state_name,
        postal_code,
        country_code,
        telephone_number,
        fax_number,
        phone_number,
        phone_extension,
        fax_number_digits,
        fax_extension,
        lat_text,
        lon_text,
        date_added,
        place_id,
        updated_at,
        updated_at_micros,
        source_priority,
        address_source,
        source_record_id,
        address_key,
        address_is_aliased,
        needs_npi_context,
        is_telehealth_only,
        premise_key,
        archive_identity_version,
        address_precision,
        zip5,
        state_code,
        city_norm,
        source_id,
        source_mask,
        address_source_mask,
        address_role_id,
        location_confidence_id,
        row_origin,
        base_address_version,
        location_key,
        checksum,
    }))
}
