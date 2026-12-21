# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import copy
import json

import pytest

from scripts.smoke import provider_directory_maintained_source_gates as gates


def _maintained_sources():
    return gates.load_maintained_sources()


def _observation_payload_by_kind():
    acquisition_list = []
    artifact_list = []
    unified_list = []
    api_list = []
    latency_list = []
    for maintained_source in _maintained_sources():
        identity_by_field = {
            "entry_id": maintained_source["entry_id"],
            "source_id": maintained_source["source_id"],
        }
        dataset_id = f"pdds-{maintained_source['entry_id']}"
        acquisition_list.append(
            {**identity_by_field, "dataset_id": dataset_id, "is_current": True, "terminal_state": "succeeded"}
        )
        artifact_list.append({**identity_by_field, "dataset_id": dataset_id, "mapped_artifact_count": 1})
        unified_list.append(
            {
                **identity_by_field,
                "dataset_id": dataset_id,
                "source_evidence_count": 1,
                "phone_evidence_count": 1,
                "geo_evidence_count": 1,
            }
        )
        api_list.append(
            {**identity_by_field, "dataset_id": dataset_id, "profile_status": "ready", "evidence_status": "ready"}
        )
        latency_list.append(
            {**identity_by_field, "dataset_id": dataset_id, "search_latency_ms": 40.0, "detail_latency_ms": 40.0}
        )
    return {
        "acquisition": acquisition_list,
        "artifacts": artifact_list,
        "unified": unified_list,
        "api": api_list,
        "latency": latency_list,
    }


def _observation_by_entry_by_kind(observation_payload_by_kind):
    return {
        label: {observation["entry_id"]: observation for observation in observation_list}
        for label, observation_list in observation_payload_by_kind.items()
    }


def _report(observation_payload_by_kind):
    observation_maps = _observation_by_entry_by_kind(observation_payload_by_kind)
    return gates.build_report(
        maintained_sources=_maintained_sources(),
        acquisition_by_entry=observation_maps["acquisition"],
        artifacts_by_entry=observation_maps["artifacts"],
        unified_by_entry=observation_maps["unified"],
        api_by_entry=observation_maps["api"],
        latency_by_entry=observation_maps["latency"],
        latency_slo_ms=40.0,
    )


def _write_observations(tmp_path, observation_payload_by_kind):
    path_by_label = {}
    for label, observation_list in observation_payload_by_kind.items():
        path = tmp_path / f"{label}.json"
        path.write_text(json.dumps({"observations": observation_list}), encoding="utf-8")
        path_by_label[label] = path
    return path_by_label


PLAN_NET_BATCH_SOURCE_ID_BY_ENTRY = {
    "the-health-plan": "pdfhir_08822e1bf5263f3dd5a3d4ce",
    "fallon-health": "pdfhir_5c938c87b055be49108e5227",
    "johns-hopkins-advantage-md": "pdfhir_418b4763cacf36f99b9958f4",
    "johns-hopkins-priority-partners": "pdfhir_291c52c50d492bd2942752ab",
    "ahf": "pdfhir_ce28772fb23a99c4ea6b4814",
    "viva-health": "pdfhir_f69ca89ba9bac422fdccbd52",
    "south-country": "pdfhir_c8297209210c66b95b33e10e",
    "advanced-health": "pdfhir_1eed5b7129942590a5c9b5cb",
    "hamaspik": "pdfhir_3adba7f987062cfaa732e8e5",
    "vns-health": "pdfhir_4226be2a279fe30fa2e9c677",
    "mmm-medicare-advantage": "pdfhir_fe28faee8697d32d26fb5851",
    "mmm-multihealth-medicaid": "pdfhir_268b82b02ce9e6079f1b66df",
    "health-first-fl": "pdfhir_eca38d83f9d54f8bf03a73b9",
    "zing-health": "pdfhir_a028e800fc0fab7709cddd4f",
    "mcs": "pdfhir_00acc07f058fe59d9130639a",
    "healthteam-advantage": "pdfhir_dbb43447f924f1262efe89d8",
    "trillium": "pdfhir_c326d8e40e641b5e522ccfef",
    "cascade-health-alliance": "pdfhir_0da8ecd62cdf43135c140934",
    "mclaren": "pdfhir_57801012efb079508d4ba35f",
    "alliant": "pdfhir_a66fd051044506d398b9b155",
    "allcare": "pdfhir_436dec0c91cc6607ce2d7e5d",
}


_MAINTAINED_SOURCE_ID_BY_ENTRY = {
    "cms-npd": "cms-npd",
    "excellus-provider-directory": "pdfhir_16514e416a13c8b817e820bf",
    "pacificsource": "pdfhir_19526dc970938f7a212516fa",
    "bcbs-alabama": "pdfhir_e0153166e75593bd07cb0525",
    "bcbs-idaho": "pdfhir_be2bddce7dec62cb494cd8e6",
    "bcbs-louisiana": "pdfhir_298c025806d67f633c4b3ff8",
    "bcbs-massachusetts": "pdfhir_ee449e5f2b35611be2110004",
    "bcbs-michigan": "pdfhir_2061c7c73aa5cc8c95a2fa1b",
    "bcbs-minnesota": "pdfhir_69fc4cc6c4ce23447dc03058",
    "bcbs-nebraska": "pdfhir_b6691fa31c9cb54c0bdebbab",
    "bcbs-north-carolina": "pdfhir_c8ddf7fb760b7e5b87e592c3",
    "blue-kc": "pdfhir_485830d0125840fbdc7af3ee",
    "blue-shield-ca": "pdfhir_d6444ea96f09f221567e10b6",
    "centene": "pdfhir_6a3912edf33e274c5fbbff7a",
    "bcbs-rhode-island": "pdfhir_1a6b96b4c476720d638f775d",
    "carefirst-mapd": "pdfhir_a1c7f84e185636a4848e8571",
    "carefirst-egwp": "pdfhir_fcd982558c3af5a5d741de09",
    "carefirst-dsnp": "pdfhir_742c39df275b6f9b7c28c315",
    "carefirst-chpmd": "pdfhir_960b6f3905fee195393274dc",
    "hmsa": "pdfhir_bea49ab415424ccca726b830",
    "medica": "pdfhir_51093e0848c72ff8828935ec",
    "countycare": "pdfhir_a7f6e026c1561c77c2481d0a",
    "univera": "pdfhir_be3434632b17deec2c439f44",
    "globalhealth": "pdfhir_dcb52e671b18d291de4e7c8e",
    "uphp-dsnp": "pdfhir_9325d6c3f98788e9cf8a99bc",
    "nhpri": "pdfhir_c553227b00356a6dd15d3558",
    "american-health-advantage": "pdfhir_a9544f5527af6bcb46e75f9c",
    "patrius-health": "pdfhir_e11f72c5884d9bfcb8c16a03",
    "providence-health-plan": "pdfhir_a34623fe8b4e8c49c0bb2029",
    "essence-healthcare": "pdfhir_287210a4716c9d90be9b1e3d",
    "healthpartners": "pdfhir_fb919d6a095fc5c3fd278328",
    "medmutual": "pdfhir_b31c3e0a0afeeffb55745e0a",
    "premera": "pdfhir_dca7fc1b96109fe7c5709301",
    "network-health-wi": "pdfhir_ca2f629a7b0750bc86eda963",
    "priority-health": "pdfhir_b754385efb92555b6aa885ca",
    "ucare": "pdfhir_0e5ac772cfc00146b0f97923",
    "paramount": "pdfhir_2c2a37b41cc5cdfac666f556",
    "selecthealth": "pdfhir_1570dd67cd52df0a5be7c341",
    "upmc": "pdfhir_3d8542d6efd2a20aeaaa5bd1",
    "summacare": "pdfhir_2a5a2cc06f95cb81d17f1c83",
    "sentara-avmed": "pdfhir_9f506b78e8a6b7b9c6e1a733",
    "regence": "pdfhir_1400aece4f1a8a3665e7d9b6",
    "bridgespan": "pdfhir_bcdca50c8ab042d67deead35",
    "health-advantage": "pdfhir_18dcf5060e94580be80ac9bc",
    "quartz": "pdfhir_deeec35f635e279401008155",
    "amerihealth-caritas-oh": "pdfhir_e9f01ca724c9d5e0c0d8f2ec",
    "performcare-nj": "pdfhir_51e3000c1c00463e5fed4fc3",
}
_MAINTAINED_TABLE_ENTRIES = (
    "bcbs-alabama",
    "bcbs-idaho",
    "bcbs-louisiana",
    "bcbs-massachusetts",
    "bcbs-michigan",
    "bcbs-nebraska",
    "bcbs-north-carolina",
    "blue-kc",
    "blue-shield-ca",
    "centene",
    "bcbs-rhode-island",
    "carefirst-mapd",
    "carefirst-egwp",
    "carefirst-dsnp",
    "carefirst-chpmd",
    "hmsa",
    "medica",
    "network-health-wi",
    "countycare",
    "univera",
    "globalhealth",
    "uphp-dsnp",
    "nhpri",
    "american-health-advantage",
    "patrius-health",
    "providence-health-plan",
    "essence-healthcare",
    "healthpartners",
    "medmutual",
    "premera",
    "summacare",
    "ucare",
    "sentara-avmed",
    "paramount",
    "regence",
    "asuris",
    "bridgespan",
    "health-advantage",
    "arkansas-bcbs-medicare",
    "independent-health",
    "cdphp",
    "quartz",
    "hpn-shl",
    "mercycare",
    "amerihealth-caritas-oh",
    "keystone-first-pa",
    "performcare-nj",
    "aetna-commercial-medicare",
    "florida-blue",
    "selecthealth",
    "upmc",
    "anthem-provider-directory",
    "capital-blue-cross-medicare",
    "capital-blue-cross-chip",
)


def test_all_maintained_sources_can_produce_ready_rows_and_table():
    """Every maintained source keeps its stable source ID, a ready status and a table row."""
    report = _report(_observation_payload_by_kind())

    assert report["maintained_source_count"] == 134
    assert report["ready"] is True
    assert len(report["sources"]) == 134
    source_id_by_entry = {entry["entry_id"]: entry["source_id"] for entry in report["sources"]}
    for entry_id, source_id in _MAINTAINED_SOURCE_ID_BY_ENTRY.items():
        assert source_id_by_entry[entry_id] == source_id, entry_id
    assert {entry["status"] for entry in report["sources"]} == {"ready"}
    table = gates.format_table(report)
    assert table.count("\n") == 135
    for expected_entry in _MAINTAINED_TABLE_ENTRIES:
        assert expected_entry in table
    assert "current_terminal_acquisition" not in table


def test_plan_net_batch_sources_produce_ready_rows():
    """Every registration-only Plan-Net entry keeps its stable source ID and a ready table row."""
    report = _report(_observation_payload_by_kind())

    row_by_entry = {entry["entry_id"]: entry for entry in report["sources"]}
    table = gates.format_table(report)
    for entry_id, source_id in PLAN_NET_BATCH_SOURCE_ID_BY_ENTRY.items():
        assert row_by_entry[entry_id]["source_id"] == source_id
        assert row_by_entry[entry_id]["status"] == "ready"
        assert entry_id in table


def test_aetna_active_and_humana_failed_are_not_ready():
    observation_payload_by_kind = _observation_payload_by_kind()
    by_entry = _observation_by_entry_by_kind(observation_payload_by_kind)
    by_entry["acquisition"]["aetna-commercial-medicare"]["terminal_state"] = "active"
    by_entry["acquisition"]["humana"]["terminal_state"] = "failed"

    row_by_entry = {row["entry_id"]: row for row in _report(observation_payload_by_kind)["sources"]}

    assert row_by_entry["aetna-commercial-medicare"]["statuses"]["current_terminal_acquisition"] == "not_ready"
    assert row_by_entry["humana"]["statuses"]["current_terminal_acquisition"] == "failed"


def test_missing_profile_remains_unknown_without_static_inference():
    observation_payload_by_kind = _observation_payload_by_kind()
    _observation_by_entry_by_kind(observation_payload_by_kind)["api"]["cigna"].pop("profile_status")

    row_by_entry = {row["entry_id"]: row for row in _report(observation_payload_by_kind)["sources"]}

    assert row_by_entry["cigna"]["statuses"]["npi_profile_evidence_api"] == "unknown"
    assert row_by_entry["cigna"]["status"] == "unknown"


def test_rejects_source_and_dataset_mismatches(tmp_path):
    observation_payload_by_kind = _observation_payload_by_kind()
    by_entry = _observation_by_entry_by_kind(observation_payload_by_kind)
    by_entry["artifacts"]["cigna"]["dataset_id"] = "pdds-stale-cigna"

    with pytest.raises(gates.ObservationValidationError, match="artifacts dataset_id mismatch for cigna"):
        _report(observation_payload_by_kind)

    by_entry["artifacts"]["cigna"]["dataset_id"] = "pdds-cigna"
    by_entry["artifacts"]["cigna"]["source_id"] = by_entry["artifacts"]["humana"]["source_id"]
    artifact_path = tmp_path / "artifacts.json"
    artifact_path.write_text(json.dumps(observation_payload_by_kind["artifacts"]), encoding="utf-8")
    with pytest.raises(gates.ObservationValidationError, match="source_id mismatch for cigna"):
        gates.load_source_observations(
            artifact_path,
            label="artifacts",
            maintained_sources=_maintained_sources(),
        )


def test_observation_loader_rejects_duplicate_missing_and_wrong_source_ids(tmp_path):
    observation_payload_by_kind = _observation_payload_by_kind()
    artifact_list = observation_payload_by_kind["artifacts"]
    artifact_list.append(copy.deepcopy(artifact_list[0]))
    artifact_path = tmp_path / "artifacts.json"
    artifact_path.write_text(json.dumps(artifact_list), encoding="utf-8")

    with pytest.raises(gates.ObservationValidationError, match="duplicate observation"):
        gates.load_source_observations(artifact_path, label="artifacts", maintained_sources=_maintained_sources())

    artifact_list.pop()
    artifact_list.pop()
    artifact_path.write_text(json.dumps(artifact_list), encoding="utf-8")
    with pytest.raises(gates.ObservationValidationError, match="misses maintained sources"):
        gates.load_source_observations(artifact_path, label="artifacts", maintained_sources=_maintained_sources())

    artifact_list.append(copy.deepcopy(_observation_payload_by_kind()["artifacts"][-1]))
    artifact_list[0]["source_id"] = artifact_list[1]["source_id"]
    artifact_path.write_text(json.dumps(artifact_list), encoding="utf-8")
    with pytest.raises(gates.ObservationValidationError, match="source_id mismatch"):
        gates.load_source_observations(artifact_path, label="artifacts", maintained_sources=_maintained_sources())


def test_exact_40ms_latency_boundary_is_ready():
    report = _report(_observation_payload_by_kind())

    assert report["sources"][0]["statuses"]["search_detail_latency"] == "ready"
    assert report["sources"][0]["latency_metrics"] == {"detail_latency_ms": 40.0, "search_latency_ms": 40.0}


def test_cli_strict_mode_fails_for_active_aetna_and_emits_deterministic_json(tmp_path, capsys):
    observation_payload_by_kind = _observation_payload_by_kind()
    _observation_by_entry_by_kind(observation_payload_by_kind)["acquisition"]["aetna-commercial-medicare"][
        "terminal_state"
    ] = "active"
    path_by_label = _write_observations(tmp_path, observation_payload_by_kind)

    exit_code = gates.run_gate(
        [
            "--acquisition-observations",
            str(path_by_label["acquisition"]),
            "--artifact-observations",
            str(path_by_label["artifacts"]),
            "--unified-observations",
            str(path_by_label["unified"]),
            "--api-observations",
            str(path_by_label["api"]),
            "--latency-observations",
            str(path_by_label["latency"]),
            "--format",
            "json",
            "--strict",
        ]
    )

    assert exit_code == 1
    rendered = capsys.readouterr().out
    assert json.loads(rendered)["ready"] is False
    assert rendered == json.dumps(json.loads(rendered), indent=2, sort_keys=True) + "\n"
