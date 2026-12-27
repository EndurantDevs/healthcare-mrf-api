use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;

fn parse_frames(stdout: &[u8]) -> Vec<(String, Value)> {
    let mut frames = Vec::new();
    let mut cursor = 0usize;
    while cursor < stdout.len() {
        let header_end = stdout[cursor..]
            .iter()
            .position(|byte| *byte == b'\n')
            .expect("frame header newline")
            + cursor;
        let header = std::str::from_utf8(&stdout[cursor..header_end]).expect("UTF-8 header");
        let (kind, length_text) = header.split_once('\t').expect("tab-delimited frame header");
        let length: usize = length_text.parse().expect("numeric frame length");
        let body_start = header_end + 1;
        let body_end = body_start + length;
        let body: Value =
            serde_json::from_slice(&stdout[body_start..body_end]).expect("valid JSON frame body");
        frames.push((kind.to_string(), body));
        cursor = body_end;
        if cursor < stdout.len() && stdout[cursor] == b'\n' {
            cursor += 1;
        }
    }
    frames
}

fn fixture_source(path: &Path) -> String {
    let payload = json!({
        "provider_references": [
            {
                "provider_group_id": 1,
                "provider_groups": [
                    {
                        "npi": [1234567890, 1234567891],
                        "tin": {"type": "ein", "value": "12-3456789"}
                    }
                ]
            }
        ],
        "in_network": [
            {
                "billing_code_type": "CPT",
                "billing_code_type_version": "2026",
                "billing_code": "99213",
                "negotiation_arrangement": "ffs",
                "negotiated_rates": [
                    {
                        "provider_references": [1],
                        "negotiated_prices": [
                            {
                                "negotiated_type": "negotiated",
                                "negotiated_rate": 125.5,
                                "service_code": ["11"],
                                "billing_class": "professional"
                            }
                        ]
                    }
                ]
            }
        ]
    });
    let bytes = serde_json::to_vec(&payload).expect("serialize fixture");
    fs::write(path, &bytes).expect("write fixture");
    let mut hasher = Sha256::new();
    hasher.update(&bytes);
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn single_frame<'a>(frames: &'a [(String, Value)], kind: &str) -> &'a Value {
    let matches: Vec<&Value> = frames
        .iter()
        .filter(|(frame_kind, _)| frame_kind == kind)
        .map(|(_, value)| value)
        .collect();
    assert_eq!(matches.len(), 1, "expected exactly one {kind} frame");
    matches[0]
}

#[test]
fn compact_serving_request_file_matches_env_cli_and_ignores_ambient_ptg_env() {
    let temp = tempfile::tempdir().expect("tempdir");
    let source = temp.path().join("rates.json");
    let raw_sha256 = fixture_source(&source);
    let coverage_scope_id = "cc".repeat(32);

    let env_dir = temp.path().join("env-run");
    let env_scratch = temp.path().join("env-scratch");
    let req_dir = temp.path().join("req-run");
    let req_scratch = temp.path().join("req-scratch");
    for directory in [&env_dir, &env_scratch, &req_dir, &req_scratch] {
        fs::create_dir_all(directory).expect("create test directory");
    }

    let env_price_atom = temp.path().join("env-price-atom.copy");
    let req_price_atom = temp.path().join("req-price-atom.copy");

    let env_output = Command::new(env!("CARGO_BIN_EXE_ptg2_scanner"))
        .args(["--compact-serving", source.to_str().expect("UTF-8 source")])
        .env("HLTHPRT_PTG2_SNAPSHOT_ARCH", "postgres_binary_v3")
        .env("HLTHPRT_PTG2_RAW_SOURCE_SHA256", &raw_sha256)
        .env("HLTHPRT_PTG2_COMPACT_SNAPSHOT_ID", "snap-parity")
        .env("HLTHPRT_PTG2_COMPACT_PLAN_ID", "plan-parity")
        .env("HLTHPRT_PTG2_V3_COVERAGE_SCOPE_ID", &coverage_scope_id)
        .env("HLTHPRT_PTG2_COMPACT_PLAN_MONTH_ID", "month-parity")
        .env("HLTHPRT_PTG2_COMPACT_SOURCE_TRACE_SET_HASH", "trace-parity")
        .env("HLTHPRT_PTG2_COMPACT_CONFIDENCE_CODE", "tic_rate_npi_tin")
        .env("HLTHPRT_PTG2_V3_SERVING_RUN_DIR", &env_dir)
        .env("HLTHPRT_PTG2_MANIFEST_SPILL_DIR", &env_dir)
        .env("HLTHPRT_PTG2_SOURCE_WITNESS_SCRATCH_DIR", &env_scratch)
        .env(
            "HLTHPRT_PTG2_MANIFEST_PRICE_ATOM_COPY_PATH",
            &env_price_atom,
        )
        .env("HLTHPRT_PTG2_RUST_WORKERS", "2")
        .env("HLTHPRT_PTG2_RUST_WORK_QUEUE", "6")
        .env("HLTHPRT_PTG2_RUST_EVENT_QUEUE", "24")
        .env("HLTHPRT_PTG2_RUST_SPLIT_NEGOTIATED_RATES", "1024")
        .output()
        .expect("run env CLI");
    assert!(
        env_output.status.success(),
        "env CLI failed: {}",
        String::from_utf8_lossy(&env_output.stderr)
    );

    let request_path = temp.path().join("compact-request.json");
    let request_doc = json!({
        "contract_version": 1,
        "input_path": source.to_str().expect("UTF-8 source"),
        "snapshot_arch": "postgres_binary_v3",
        "raw_source_sha256": raw_sha256,
        "snapshot_id": "snap-parity",
        "plan_id": "plan-parity",
        "coverage_scope_id": coverage_scope_id,
        "plan_month_id": "month-parity",
        "source_trace_set_hash": "trace-parity",
        "confidence_code": "tic_rate_npi_tin",
        "v3_serving_run_dir": req_dir.to_str().expect("UTF-8 dir"),
        "manifest_spill_dir": req_dir.to_str().expect("UTF-8 dir"),
        "source_witness_scratch_dir": req_scratch.to_str().expect("UTF-8 scratch"),
        "manifest_only": true,
        "outputs": {
            "manifest_price_atom_copy_path": req_price_atom.to_str().expect("UTF-8 copy")
        },
        "settings": {
            "rust_workers": 2,
            "rust_work_queue": 6,
            "rust_event_queue": 24,
            "rust_split_negotiated_rates": 1024
        }
    });
    fs::write(
        &request_path,
        serde_json::to_vec(&request_doc).expect("encode"),
    )
    .expect("write");

    let mut req_command = Command::new(env!("CARGO_BIN_EXE_ptg2_scanner"));
    req_command.env_clear();
    for (key, value) in std::env::vars() {
        if key == "PATH" || key.starts_with("LLVM_") {
            req_command.env(key, value);
        }
    }
    req_command
        .env("HLTHPRT_PTG2_RUST_WORKERS", "99")
        .env("HLTHPRT_PTG2_SNAPSHOT_ARCH", "invalid_ambient_arch")
        .env("HLTHPRT_PTG2_INVALID_PRICE_EXCLUSION_JSON", "untrusted")
        .args([
            "--compact-serving",
            "--request-file",
            request_path.to_str().expect("UTF-8 request path"),
            source.to_str().expect("UTF-8 source"),
        ]);
    let req_output = req_command.output().expect("run request-file CLI");
    assert!(
        req_output.status.success(),
        "request-file CLI failed: {}",
        String::from_utf8_lossy(&req_output.stderr)
    );

    let env_frames = parse_frames(&env_output.stdout);
    let req_frames = parse_frames(&req_output.stdout);
    let env_config = single_frame(&env_frames, "scanner_config");
    let req_config = single_frame(&req_frames, "scanner_config");
    assert_eq!(req_config["worker_count"], json!(2));
    assert_eq!(req_config["work_queue"], json!(6));
    assert_eq!(req_config["event_queue"], json!(24));
    assert_eq!(req_config["split_negotiated_rates"], json!(1024));
    assert_eq!(req_config["snapshot_arch"], env_config["snapshot_arch"]);
    assert_eq!(
        single_frame(&req_frames, "dedupe_summary"),
        single_frame(&env_frames, "dedupe_summary")
    );
    let copy_bytes = |frames: &[(String, Value)]| -> Vec<Vec<u8>> {
        let mut blobs: Vec<Vec<u8>> = frames
            .iter()
            .filter(|(kind, _)| kind == "manifest_price_atom_copy_file")
            .map(|(_, body)| {
                let path = body["path"].as_str().expect("copy path");
                fs::read(path).expect("read emitted price atom copy")
            })
            .collect();
        blobs.sort();
        blobs
    };
    let req_copy_blobs = copy_bytes(&req_frames);
    assert!(!req_copy_blobs.is_empty());
    assert_eq!(req_copy_blobs, copy_bytes(&env_frames));

    let req_summary = single_frame(&req_frames, "scanner_summary");
    let env_summary = single_frame(&env_frames, "scanner_summary");
    let comparable_fields: BTreeMap<&str, (&Value, &Value)> =
        ["serving_run_rows", "serving_run_files", "serving_run_bytes"]
            .into_iter()
            .map(|key| (key, (&req_summary[key], &env_summary[key])))
            .collect();
    for (key, (req_value, env_value)) in comparable_fields {
        assert_eq!(req_value, env_value, "summary field {key} diverged");
    }
}
