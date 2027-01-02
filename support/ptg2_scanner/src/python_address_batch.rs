use crate::python_canonicalization::{canonical_to_dict, location_canon_pool, AddressRow};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyList;
use rayon::prelude::*;

#[derive(serde::Serialize)]
struct PreparedAddressJson<'a> {
    address_key: Option<&'a str>,
    identity_key: Option<&'a str>,
    premise_key: Option<&'a str>,
    premise_identity_key: Option<&'a str>,
    line1_norm: Option<&'a str>,
    unit_norm: &'a str,
    city_norm: Option<&'a str>,
    state_code: Option<&'a str>,
    zip5: Option<&'a str>,
    zip4: Option<&'a str>,
    country_code: &'a str,
    formatted_address: Option<&'a str>,
    entity_street_key: &'a str,
    entity_line1_norm: Option<&'a str>,
    entity_line2_norm: Option<&'a str>,
    entity_city_norm: Option<&'a str>,
    entity_state_code: Option<&'a str>,
    entity_zip5: Option<&'a str>,
    entity_country_norm: Option<&'a str>,
    entity_keyable: &'static str,
}

#[pyfunction]
pub(crate) fn format_address_batch(
    py: Python<'_>,
    rows: Vec<AddressRow>,
) -> PyResult<Vec<(bool, Option<String>)>> {
    let pool = location_canon_pool()?;
    Ok(py.detach(|| {
        pool.install(|| {
            rows.par_iter()
                .map(|row| {
                    match crate::address_canon::display::format_address([
                        row.0.as_deref(),
                        row.1.as_deref(),
                        row.2.as_deref(),
                        row.3.as_deref(),
                        row.4.as_deref(),
                        row.5.as_deref(),
                    ]) {
                        Some(formatted) => (true, formatted),
                        None => (false, None),
                    }
                })
                .collect()
        })
    }))
}

#[pyfunction]
pub(crate) fn prepare_address_batch_json(
    py: Python<'_>,
    rows: Vec<AddressRow>,
) -> PyResult<Vec<Option<String>>> {
    let pool = location_canon_pool()?;
    py.detach(|| {
        pool.install(|| {
            rows.par_iter()
                .map(|row| {
                    let prepared = crate::address_canon::display::prepare_address([
                        row.0.as_deref(),
                        row.1.as_deref(),
                        row.2.as_deref(),
                        row.3.as_deref(),
                        row.4.as_deref(),
                        row.5.as_deref(),
                    ]);
                    match prepared {
                        Some(item) => serde_json::to_string(&PreparedAddressJson {
                            address_key: item.canonical.address_key.as_deref(),
                            identity_key: item.canonical.identity_key.as_deref(),
                            premise_key: item.canonical.premise_key.as_deref(),
                            premise_identity_key: item.canonical.premise_identity_key.as_deref(),
                            line1_norm: item.canonical.line1_norm.as_deref(),
                            unit_norm: &item.canonical.unit_norm,
                            city_norm: item.canonical.city_norm.as_deref(),
                            state_code: item.canonical.state_code.as_deref(),
                            zip5: item.canonical.zip5.as_deref(),
                            zip4: item.canonical.zip4.as_deref(),
                            country_code: &item.canonical.country_code,
                            formatted_address: item.formatted_address.as_deref(),
                            entity_street_key: &item.entity.street_key,
                            entity_line1_norm: item.entity.line1_norm.as_deref(),
                            entity_line2_norm: item.entity.line2_norm.as_deref(),
                            entity_city_norm: item.entity.city_norm.as_deref(),
                            entity_state_code: item.entity.state_code.as_deref(),
                            entity_zip5: item.entity.zip5.as_deref(),
                            entity_country_norm: item.entity.country_norm.as_deref(),
                            entity_keyable: if item.entity.keyable { "true" } else { "false" },
                        })
                        .map(Some)
                        .map_err(|err| err.to_string()),
                        None => Ok(None),
                    }
                })
                .collect::<Result<Vec<_>, String>>()
        })
    })
    .map_err(PyValueError::new_err)
}

#[pyfunction]
pub(crate) fn prepare_address_batch(py: Python<'_>, rows: Vec<AddressRow>) -> PyResult<Py<PyList>> {
    let pool = location_canon_pool()?;
    let prepared = py.detach(|| {
        pool.install(|| {
            rows.par_iter()
                .map(|row| {
                    crate::address_canon::display::prepare_address([
                        row.0.as_deref(),
                        row.1.as_deref(),
                        row.2.as_deref(),
                        row.3.as_deref(),
                        row.4.as_deref(),
                        row.5.as_deref(),
                    ])
                })
                .collect::<Vec<_>>()
        })
    });
    let result = PyList::empty(py);
    for item in prepared {
        if let Some(item) = item {
            let fields = canonical_to_dict(py, &item.canonical)?;
            fields.set_item("formatted_address", item.formatted_address.as_deref())?;
            fields.set_item("entity_street_key", &item.entity.street_key)?;
            fields.set_item("entity_line1_norm", item.entity.line1_norm.as_deref())?;
            fields.set_item("entity_line2_norm", item.entity.line2_norm.as_deref())?;
            fields.set_item("entity_city_norm", item.entity.city_norm.as_deref())?;
            fields.set_item("entity_state_code", item.entity.state_code.as_deref())?;
            fields.set_item("entity_zip5", item.entity.zip5.as_deref())?;
            fields.set_item("entity_country_norm", item.entity.country_norm.as_deref())?;
            fields.set_item(
                "entity_keyable",
                if item.entity.keyable { "true" } else { "false" },
            )?;
            result.append(fields)?;
        } else {
            result.append(py.None())?;
        }
    }
    Ok(result.into())
}

#[cfg(test)]
mod address_batch_tests {
    use super::*;
    use crate::python_api::ptg2_address_canon;
    use crate::python_canonicalization::canonicalize_batch;

    #[test]
    fn address_batch_preserves_null_fallback_and_canonical_fields() {
        Python::initialize();
        Python::attach(|py| {
            let row = (
                Some("100 Main St".to_owned()),
                None,
                Some("CITY".to_owned()),
                Some("MO".to_owned()),
                Some("64055".to_owned()),
                Some("US".to_owned()),
            );
            let unicode = (Some("Caf\u{e9}".to_owned()), None, None, None, None, None);
            let prepared = prepare_address_batch(
                py,
                vec![row.clone(), unicode, (None, None, None, None, None, None)],
            )
            .unwrap();
            let prepared = prepared.bind(py);
            assert_eq!(prepared.len(), 3);
            let address = prepared.get_item(0).unwrap();
            assert_eq!(
                address
                    .get_item("formatted_address")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "100 Main Street, City, MO 64055"
            );
            let original = canonicalize_batch(py, vec![row]).unwrap();
            let original = original.bind(py).get_item(0).unwrap();
            for key in [
                "address_key",
                "identity_key",
                "premise_key",
                "premise_identity_key",
                "line1_norm",
                "unit_norm",
                "city_norm",
                "state_code",
                "zip5",
                "zip4",
                "country_code",
            ] {
                assert!(address
                    .get_item(key)
                    .unwrap()
                    .eq(original.get_item(key).unwrap())
                    .unwrap());
            }
            for (key, expected) in [
                ("entity_street_key", Some("100mainst")),
                ("entity_line1_norm", Some("100mainst")),
                ("entity_line2_norm", None),
                ("entity_city_norm", Some("city")),
                ("entity_state_code", Some("MO")),
                ("entity_zip5", Some("64055")),
                ("entity_country_norm", Some("US")),
                ("entity_keyable", Some("true")),
            ] {
                assert_eq!(
                    address
                        .get_item(key)
                        .unwrap()
                        .extract::<Option<String>>()
                        .unwrap()
                        .as_deref(),
                    expected,
                    "{key}"
                );
            }
            assert!(prepared.get_item(1).unwrap().is_none());
            assert!(prepared
                .get_item(2)
                .unwrap()
                .get_item("formatted_address")
                .unwrap()
                .is_none());
            let empty = prepared.get_item(2).unwrap();
            assert_eq!(
                empty
                    .get_item("entity_street_key")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                ""
            );
            assert!(empty.get_item("entity_country_norm").unwrap().is_none());
            assert_eq!(
                empty
                    .get_item("entity_keyable")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "false"
            );
            assert_eq!(prepare_address_batch(py, vec![]).unwrap().bind(py).len(), 0);
            let json_rows = prepare_address_batch_json(
                py,
                vec![
                    (
                        Some("100 Main St".to_owned()),
                        None,
                        Some("CITY".to_owned()),
                        Some("MO".to_owned()),
                        Some("64055".to_owned()),
                        Some("US".to_owned()),
                    ),
                    (Some("Caf\u{e9}".to_owned()), None, None, None, None, None),
                ],
            )
            .unwrap();
            assert_eq!(json_rows.len(), 2);
            assert!(json_rows[1].is_none());
            let parsed: serde_json::Value =
                serde_json::from_str(json_rows[0].as_deref().unwrap()).unwrap();
            assert_eq!(
                parsed["formatted_address"].as_str(),
                Some("100 Main Street, City, MO 64055")
            );
            assert_eq!(parsed["entity_keyable"].as_str(), Some("true"));
            let formatted_rows = format_address_batch(
                py,
                vec![
                    (
                        Some("100 Main St".to_owned()),
                        None,
                        Some("CITY".to_owned()),
                        Some("MO".to_owned()),
                        Some("64055".to_owned()),
                        Some("US".to_owned()),
                    ),
                    (None, None, None, None, None, None),
                    (Some("Caf\u{e9}".to_owned()), None, None, None, None, None),
                ],
            )
            .unwrap();
            assert_eq!(
                formatted_rows,
                vec![
                    (true, Some("100 Main Street, City, MO 64055".to_owned())),
                    (true, None),
                    (false, None),
                ]
            );
            let module = PyModule::new(py, "ptg2_address_canon").unwrap();
            ptg2_address_canon(&module).unwrap();
            assert!(module.hasattr("prepare_address_batch").unwrap());
            assert!(module.hasattr("prepare_address_batch_json").unwrap());
            assert!(module.hasattr("format_address_batch").unwrap());
        });
    }
}
