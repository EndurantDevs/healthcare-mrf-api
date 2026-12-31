use super::CompactCopySink;
use super::DictionaryCopySinks;
use crate::compact_model::price_set_global_id;
use crate::compact_model::PriceAtomLite;
use crate::compact_model::PriceSetLite;
use crate::compact_scan::strict_optional_source_metadata_text;
use crate::compact_scan::CopyFileEvent;
use crate::compact_scan::WorkerDedupeCache;
use crate::copy_paths::CopyPathConfig;
use ptg2_scanner::copy_format::pg_text_array_copy_field;
use ptg2_scanner::copy_format::pg_text_copy_field;
use ptg2_scanner::copy_format::write_copy_fields;
use ptg2_scanner::dedupe::SharedDedupe;
use ptg2_scanner::hashing::hash_string_list;
use ptg2_scanner::manifest::GlobalId128;
use ptg2_scanner::normalize::normalize_string;
use serde_json::Value;
#[cfg(test)]
use std::collections::HashSet;
use std::io;
#[cfg(test)]
use std::io::Write;

impl DictionaryCopySinks {
    pub(crate) fn from_paths(paths: &CopyPathConfig, rotate_bytes: u64) -> io::Result<Self> {
        Ok(Self {
            manifest_price_atom: match &paths.manifest_price_atom {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "manifest_price_atom_copy_file",
                )?),
                None => None,
            },
            manifest_price_set_atom: match &paths.manifest_price_set_atom {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "manifest_price_set_atom_copy_file",
                )?),
                None => None,
            },
            manifest_price_set_summary: match &paths.manifest_price_set_summary {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "manifest_price_set_summary_copy_file",
                )?),
                None => None,
            },
            manifest_provider_group_member: match &paths.manifest_provider_group_member {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "manifest_provider_group_member_copy_file",
                )?),
                None => None,
            },
            manifest_code_count: match &paths.manifest_code_count {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "manifest_code_count_copy_file",
                )?),
                None => None,
            },
            manifest_provider_set_dictionary: match &paths.manifest_provider_set_dictionary {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "manifest_provider_set_dictionary_copy_file",
                )?),
                None => None,
            },
            procedure: match &paths.procedure {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "procedure_copy_file",
                )?),
                None => None,
            },
            price_code_set: match &paths.price_code_set {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "price_code_set_copy_file",
                )?),
                None => None,
            },
            price_atom: match &paths.price_atom {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "price_atom_copy_file",
                )?),
                None => None,
            },
            price_set_entry: match (&paths.price_set_entry, paths.manifest_only) {
                (_, true) => None,
                (Some(path), false) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "price_set_entry_copy_file",
                )?),
                (None, false) => None,
            },
            provider_set: match &paths.provider_set {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "provider_set_copy_file",
                )?),
                None => None,
            },
            provider_set_component: match (&paths.provider_set_component, paths.manifest_only) {
                (_, true) => None,
                (Some(path), false) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "provider_set_component_copy_file",
                )?),
                (None, false) => None,
            },
            provider_set_entry: match &paths.provider_set_entry {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "provider_set_entry_copy_file",
                )?),
                None => None,
            },
            provider_entry_component: match &paths.provider_entry_component {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "provider_entry_component_copy_file",
                )?),
                None => None,
            },
            provider_group_member: match &paths.provider_group_member {
                Some(path) => Some(CompactCopySink::new_named_file(
                    path.clone(),
                    rotate_bytes,
                    "provider_group_member_copy_file",
                )?),
                None => None,
            },
        })
    }

    pub(crate) fn write_micros(&self) -> u128 {
        [
            self.manifest_price_atom.as_ref(),
            self.manifest_price_set_atom.as_ref(),
            self.manifest_price_set_summary.as_ref(),
            self.manifest_provider_group_member.as_ref(),
            self.manifest_code_count.as_ref(),
            self.manifest_provider_set_dictionary.as_ref(),
            self.procedure.as_ref(),
            self.price_code_set.as_ref(),
            self.price_atom.as_ref(),
            self.price_set_entry.as_ref(),
            self.provider_set.as_ref(),
            self.provider_set_component.as_ref(),
            self.provider_set_entry.as_ref(),
            self.provider_entry_component.as_ref(),
            self.provider_group_member.as_ref(),
        ]
        .into_iter()
        .flatten()
        .map(CompactCopySink::write_micros)
        .sum()
    }

    pub(crate) fn maybe_rotate_silent(&mut self) -> io::Result<Vec<CopyFileEvent>> {
        let mut events = Vec::new();
        if let Some(sink) = self.manifest_price_atom.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_price_set_atom.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_price_set_summary.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_provider_group_member.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_code_count.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_provider_set_dictionary.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.procedure.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.price_code_set.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.price_atom.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.price_set_entry.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_set.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_set_component.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_set_entry.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_entry_component.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_group_member.as_mut()
            && let Some(event) = sink.maybe_rotate_silent()?
        {
            events.push(event);
        }
        Ok(events)
    }

    #[cfg(test)]
    pub(crate) fn finish<W: Write>(mut self, writer: &mut W) -> io::Result<()> {
        if let Some(sink) = self.manifest_price_atom.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.manifest_price_set_atom.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.manifest_price_set_summary.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.manifest_provider_group_member.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.manifest_code_count.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.manifest_provider_set_dictionary.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.procedure.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.price_code_set.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.price_atom.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.price_set_entry.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.provider_set.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.provider_set_component.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.provider_set_entry.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.provider_entry_component.take() {
            sink.finish(writer)?;
        }
        if let Some(sink) = self.provider_group_member.take() {
            sink.finish(writer)?;
        }
        Ok(())
    }

    pub(crate) fn finish_silent(mut self) -> io::Result<Vec<CopyFileEvent>> {
        let mut events = Vec::new();
        if let Some(sink) = self.manifest_price_atom.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_price_set_atom.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_price_set_summary.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_provider_group_member.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_code_count.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.manifest_provider_set_dictionary.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.procedure.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.price_code_set.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.price_atom.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.price_set_entry.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_set.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_set_component.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_set_entry.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_entry_component.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        if let Some(sink) = self.provider_group_member.take()
            && let Some(event) = sink.finish_silent()?
        {
            events.push(event);
        }
        Ok(events)
    }

    pub(crate) fn write_procedure(
        &mut self,
        procedure_hash: &str,
        procedure_value: &Value,
        _procedure_payload: &Value,
    ) -> io::Result<bool> {
        let Some(sink) = self.procedure.as_mut() else {
            return Ok(false);
        };
        let billing_code_type_version =
            strict_optional_source_metadata_text(procedure_value, "billing_code_type_version")?;
        let procedure_name = strict_optional_source_metadata_text(procedure_value, "name")?;
        let procedure_description =
            strict_optional_source_metadata_text(procedure_value, "description")?;
        let fields = [
            pg_text_copy_field(Some(procedure_hash)),
            pg_text_copy_field(
                normalize_string(procedure_value.get("billing_code_type")).as_deref(),
            ),
            pg_text_copy_field(billing_code_type_version.as_deref()),
            pg_text_copy_field(normalize_string(procedure_value.get("billing_code")).as_deref()),
            pg_text_copy_field(procedure_name.as_deref()),
            pg_text_copy_field(procedure_description.as_deref()),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(io::ErrorKind::BrokenPipe, "procedure copy writer is closed")
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(true)
    }

    pub(crate) fn write_price_atom(&mut self, atom: &PriceAtomLite) -> io::Result<bool> {
        let Some(sink) = self.price_atom.as_mut() else {
            return Ok(false);
        };
        let price_atom_id = atom.global_id.to_hex();
        let service_code_set_hash = hash_string_list("price_code_set", &atom.service_code);
        let billing_code_modifier_set_hash =
            hash_string_list("price_code_set", &atom.billing_code_modifier);
        let fields = [
            pg_text_copy_field(Some(&price_atom_id)),
            pg_text_copy_field(atom.negotiated_type.as_deref()),
            pg_text_copy_field(Some(&atom.negotiated_rate)),
            pg_text_copy_field(atom.expiration_date.as_deref()),
            pg_text_copy_field(Some(&service_code_set_hash)),
            pg_text_copy_field(atom.billing_class.as_deref()),
            pg_text_copy_field(atom.setting.as_deref()),
            pg_text_copy_field(Some(&billing_code_modifier_set_hash)),
            pg_text_copy_field(atom.additional_information.as_deref()),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "price atom copy writer is closed",
            )
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(true)
    }

    pub(crate) fn write_manifest_price_atom(&mut self, atom: &PriceAtomLite) -> io::Result<bool> {
        let Some(sink) = self.manifest_price_atom.as_mut() else {
            return Ok(false);
        };
        let price_atom_global_id = atom.global_id.to_hex();
        let fields = [
            pg_text_copy_field(Some(&price_atom_global_id)),
            pg_text_copy_field(atom.negotiated_type.as_deref()),
            pg_text_copy_field(Some(&atom.negotiated_rate)),
            pg_text_copy_field(atom.expiration_date.as_deref()),
            pg_text_array_copy_field(&atom.service_code),
            pg_text_copy_field(atom.billing_class.as_deref()),
            pg_text_copy_field(atom.setting.as_deref()),
            pg_text_array_copy_field(&atom.billing_code_modifier),
            pg_text_copy_field(atom.additional_information.as_deref()),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "manifest price atom copy writer is closed",
            )
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(true)
    }

    pub(crate) fn write_manifest_price_set_atoms(
        &mut self,
        price_set: &PriceSetLite,
    ) -> io::Result<()> {
        let Some(sink) = self.manifest_price_set_atom.as_mut() else {
            return Ok(());
        };
        let price_set_global_id = price_set_global_id(price_set).to_hex();
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "manifest price-set atom copy writer is closed",
            )
        })?;
        let mut rows_written = 0u64;
        for atom in &price_set.atoms {
            let price_atom_global_id = atom.global_id.to_hex();
            let fields = [
                pg_text_copy_field(Some(&price_set_global_id)),
                pg_text_copy_field(Some(&price_atom_global_id)),
            ];
            write_copy_fields(writer, &fields)?;
            rows_written += 1;
        }
        sink.row_count += rows_written;
        Ok(())
    }

    pub(crate) fn write_manifest_price_set_summary(
        &mut self,
        price_set: &PriceSetLite,
    ) -> io::Result<()> {
        let Some(sink) = self.manifest_price_set_summary.as_mut() else {
            return Ok(());
        };
        let price_set_global_id = price_set_global_id(price_set).to_hex();
        let fields = [
            pg_text_copy_field(Some(&price_set_global_id)),
            pg_text_copy_field(Some(price_set.minimum_negotiated_rate())),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "manifest price-set summary copy writer is closed",
            )
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(())
    }

    pub(crate) fn write_price_code_set(
        &mut self,
        code_set_hash: &str,
        codes: &[String],
    ) -> io::Result<()> {
        let Some(sink) = self.price_code_set.as_mut() else {
            return Ok(());
        };
        let fields = [
            pg_text_copy_field(Some(code_set_hash)),
            pg_text_array_copy_field(codes),
        ];
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "price code set copy writer is closed",
            )
        })?;
        write_copy_fields(writer, &fields)?;
        sink.row_count += 1;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn write_price_code_sets_for_atom(
        &mut self,
        atom: &PriceAtomLite,
        emitted_price_code_sets: &mut HashSet<String>,
    ) -> io::Result<()> {
        if self.price_code_set.is_none() {
            return Ok(());
        }
        let service_code_set_hash = hash_string_list("price_code_set", &atom.service_code);
        if emitted_price_code_sets.insert(service_code_set_hash.clone()) {
            self.write_price_code_set(&service_code_set_hash, &atom.service_code)?;
        }
        let modifier_set_hash = hash_string_list("price_code_set", &atom.billing_code_modifier);
        if emitted_price_code_sets.insert(modifier_set_hash.clone()) {
            self.write_price_code_set(&modifier_set_hash, &atom.billing_code_modifier)?;
        }
        Ok(())
    }

    pub(crate) fn write_price_code_sets_for_atom_shared(
        &mut self,
        atom: &PriceAtomLite,
        dedupe: &SharedDedupe,
    ) -> io::Result<()> {
        if self.price_code_set.is_none() {
            return Ok(());
        }
        let service_code_set_hash = hash_string_list("price_code_set", &atom.service_code);
        if dedupe.insert_price_code_set(&service_code_set_hash) {
            self.write_price_code_set(&service_code_set_hash, &atom.service_code)?;
        }
        let modifier_set_hash = hash_string_list("price_code_set", &atom.billing_code_modifier);
        if dedupe.insert_price_code_set(&modifier_set_hash) {
            self.write_price_code_set(&modifier_set_hash, &atom.billing_code_modifier)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn write_price_atoms(
        &mut self,
        atoms: &[PriceAtomLite],
        emitted_price_code_sets: &mut HashSet<String>,
        emitted_price_atoms: &mut HashSet<GlobalId128>,
    ) -> io::Result<()> {
        for atom in atoms {
            if emitted_price_atoms.insert(atom.global_id) {
                self.write_price_code_sets_for_atom(atom, emitted_price_code_sets)?;
                self.write_price_atom(atom)?;
                self.write_manifest_price_atom(atom)?;
            }
        }
        Ok(())
    }

    pub(crate) fn write_price_atoms_shared(
        &mut self,
        atoms: &[PriceAtomLite],
        dedupe: &SharedDedupe,
        worker_dedupe_cache: &mut WorkerDedupeCache,
    ) -> io::Result<()> {
        for atom in atoms {
            if worker_dedupe_cache.insert_price_atom(dedupe, atom.global_id) {
                self.write_price_code_sets_for_atom_shared(atom, dedupe)?;
                self.write_price_atom(atom)?;
                self.write_manifest_price_atom(atom)?;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn write_price_set_entries(
        &mut self,
        price_set_id: GlobalId128,
        price_atom_ids: &[GlobalId128],
        emitted_price_set_entries: &mut HashSet<(GlobalId128, GlobalId128)>,
    ) -> io::Result<()> {
        let Some(sink) = self.price_set_entry.as_mut() else {
            return Ok(());
        };
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "price set entry copy writer is closed",
            )
        })?;
        let price_set_id_hex = price_set_id.to_hex();
        let mut rows_written = 0u64;
        for price_atom_id in price_atom_ids {
            if !emitted_price_set_entries.insert((price_set_id, *price_atom_id)) {
                continue;
            }
            let price_atom_id_hex = price_atom_id.to_hex();
            let fields = [
                pg_text_copy_field(Some(&price_set_id_hex)),
                pg_text_copy_field(Some(&price_atom_id_hex)),
            ];
            write_copy_fields(writer, &fields)?;
            rows_written += 1;
        }
        sink.row_count += rows_written;
        Ok(())
    }

    pub(crate) fn write_price_set_entries_shared(
        &mut self,
        price_set_id: GlobalId128,
        price_atom_ids: &[GlobalId128],
        dedupe: &SharedDedupe,
    ) -> io::Result<()> {
        let Some(sink) = self.price_set_entry.as_mut() else {
            return Ok(());
        };
        let writer = sink.writer.as_mut().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "price set entry copy writer is closed",
            )
        })?;
        let price_set_id_hex = price_set_id.to_hex();
        let mut rows_written = 0u64;
        for price_atom_id in price_atom_ids {
            if !dedupe.insert_price_set_entry(price_set_id, *price_atom_id) {
                continue;
            }
            let price_atom_id_hex = price_atom_id.to_hex();
            let fields = [
                pg_text_copy_field(Some(&price_set_id_hex)),
                pg_text_copy_field(Some(&price_atom_id_hex)),
            ];
            write_copy_fields(writer, &fields)?;
            rows_written += 1;
        }
        sink.row_count += rows_written;
        Ok(())
    }
}
