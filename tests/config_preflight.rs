use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};

use anyhow::{Context, Result};
use serde_json::{json, Value};
use tempfile::TempDir;

use smarthome_ingest::{
    config::sinks::preflight,
    infrastructure::{output::OutputJournals, wal::types::WalEvent},
};

fn preflight_command(directory: &TempDir, routes_file: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_smarthome-ingest"));
    command
        .env_clear()
        .env("RUST_LOG", "warn")
        .env("INPUT_SOURCE", "mqtt")
        .env("MQTT_HOST", "localhost")
        .env("MQTT_PORT", "1883")
        .env("MQTT_CLIENT_ID", "preflight-test")
        .env("MQTT_TOPIC_DLQ", "test/dlq")
        .env("INGEST_ROUTES_FILE", routes_file)
        .env(
            "INGEST_SINKS_FILE",
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("config")
                .join("sinks.json"),
        )
        .env("INGEST_HISTORY_TOKEN", "synthetic-preflight-token")
        .env("BATCH_SIZE", "1")
        .env("FLUSH_INTERVAL_MS", "1")
        .env("WAL_DIR", directory.path().join("wal"))
        .env("QUARANTINE_DIR", directory.path().join("quarantine"))
        .env("QUARANTINE_MAX_BYTES", "268435456")
        .env("METRICS_BIND", "127.0.0.1:19090")
        .env("CACHE_TTL_MS", "1000")
        .env("CACHE_BIND", "127.0.0.1:18080")
        .env("CACHE_BUFFER", "1");
    if let Some(system_root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", system_root);
    }
    command
}

fn climate_family() -> Result<Value> {
    Ok(serde_json::from_str(include_str!(
        "../config/examples/climate/routes/climate.json"
    ))?)
}

fn production_routes() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("config")
        .join("routes.json")
}

fn climate_routes() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("config")
        .join("examples")
        .join("climate")
        .join("routes.json")
}

fn write_route_bundle(
    directory: &TempDir,
    family: &Value,
    raw_schema: &str,
) -> Result<(PathBuf, PathBuf)> {
    let config_dir = directory.path().join("config");
    let routes_dir = config_dir.join("routes");
    let schemas_dir = config_dir.join("schemas");
    fs::create_dir_all(&routes_dir)?;
    fs::create_dir_all(&schemas_dir)?;
    let manifest = config_dir.join("routes.json");
    let family_path = routes_dir.join("climate.json");
    fs::write(
        &manifest,
        serde_json::to_vec(&json!({
            "version": 3,
            "route_files": ["routes/climate.json"]
        }))?,
    )?;
    fs::write(&family_path, serde_json::to_vec(family)?)?;
    fs::write(schemas_dir.join("climate.schema.json"), raw_schema)?;
    fs::write(
        schemas_dir.join("climate.output.schema.json"),
        include_str!("../config/examples/climate/schemas/climate.output.schema.json"),
    )?;
    Ok((manifest, family_path))
}

fn combined_output(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn copy_fixture_tree(source: &Path, destination: &Path) -> Result<()> {
    fs::create_dir_all(destination)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let target = destination.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_fixture_tree(&entry.path(), &target)?;
        } else {
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

#[test]
fn test_check_config_v3_validates_complete_nested_bundle_from_another_cwd() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let config = directory.path().join("config");
    copy_fixture_tree(
        &PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("config/examples/families"),
        &config,
    )?;
    let path = config.join("routes.json");
    let output = preflight_command(&directory, &path)
        .current_dir(directory.path())
        .arg("--check-config")
        .output()?;
    assert!(output.status.success(), "{}", combined_output(&output));
    assert!(combined_output(&output).contains("3 routes"));

    let family_path = config.join("routes/health.json");
    let family: Value = serde_json::from_slice(&fs::read(&family_path)?)?;
    for (pointer, value, expected) in [
        (
            "/routes/0/id",
            json!("example-climate-a"),
            "duplicate route id",
        ),
        (
            "/routes/0/topic",
            json!("example/climate-a/+"),
            "overlapping",
        ),
        ("/routes/0/topic", json!("test/dlq"), "DLQ"),
        ("/routes/0/outputs", json!([]), "outputs"),
        (
            "/mapping/schema",
            json!("schemas/missing.json"),
            "missing.json",
        ),
        (
            "/mapping/calculations",
            json!(["missing_calculation"]),
            "missing_calculation",
        ),
    ] {
        let mut invalid = family.clone();
        let (parent, key) = pointer.rsplit_once('/').unwrap();
        invalid.pointer_mut(parent).unwrap()[key] = value;
        if expected == "DLQ" {
            invalid["mapping"]["device_id"] = json!("dlq-fixture");
        }
        fs::write(&family_path, serde_json::to_vec(&invalid)?)?;
        let output = preflight_command(&directory, &path)
            .current_dir(directory.path())
            .arg("--check-config")
            .output()?;
        let message = combined_output(&output);
        assert!(!output.status.success(), "{pointer} accepted");
        assert!(message.contains(expected), "{pointer}: {message}");
        assert!(message.len() < 4096);
        assert!(!message.contains("sentinel-secret"));
        assert!(!message.contains("synthetic-preflight-token"));
    }
    let mut collision = family.clone();
    collision["routes"][0]["outputs"][0]["target"] = json!("example-sensors");
    collision["mapping"]["measurement"] = json!("climate");
    collision["mapping"]["fields"] = json!({"temp_c": {"pointer": "/code", "type": "boolean"}});
    fs::write(&family_path, serde_json::to_vec(&collision)?)?;
    let output = preflight_command(&directory, &path)
        .arg("--check-config")
        .output()?;
    assert!(!output.status.success());
    assert!(combined_output(&output).contains("type"));
    fs::write(&family_path, "{ invalid JSON")?;
    let output = preflight_command(&directory, &path)
        .arg("--check-config")
        .output()?;
    assert!(!output.status.success());
    assert!(combined_output(&output).contains("health.json"));
    assert!(!directory.path().join("wal").exists());
    assert!(!directory.path().join("quarantine").exists());
    Ok(())
}

#[test]
fn test_check_config_accepts_production_bundle_without_journal_side_effects() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let output = preflight_command(&directory, &production_routes())
        .arg("--check-config")
        .output()?;

    assert!(
        output.status.success(),
        "preflight failed: {}",
        combined_output(&output)
    );
    assert!(combined_output(&output).contains("valid"));
    assert!(!directory.path().join("wal").exists());
    assert!(!directory.path().join("quarantine").exists());
    Ok(())
}

#[test]
fn test_check_wal_settled_reports_no_pending_candidate_wal_without_side_effects() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let output = preflight_command(&directory, &production_routes())
        .arg("--check-wal-settled")
        .output()?;

    assert!(output.status.success(), "{}", combined_output(&output));
    assert!(combined_output(&output).contains("No pending candidate WAL"));
    assert!(!directory.path().join("wal").exists());
    assert!(!directory.path().join("quarantine").exists());
    Ok(())
}

#[test]
fn test_cd_rollback_requires_candidate_wal_settlement_success() -> Result<()> {
    let workflow = include_str!("../.github/workflows/cd.yaml");
    let dockerfile = include_str!("../Dockerfile");
    let stop = workflow
        .find("Stop candidate and prove its output WAL is settled")
        .context("candidate stop step")?;
    let capability = workflow
        .find("io.github.hengsti.ingestion-service.check-wal-settled")
        .context("candidate checker capability gate")?;
    let check = workflow
        .find("--check-wal-settled")
        .context("candidate settlement command")?;
    let timeout = workflow
        .find("timeout --foreground --signal=TERM --kill-after=10s 120s docker wait")
        .context("bounded candidate settlement check")?;
    let cleanup = workflow
        .find("docker rm -f \"${check_container_name}\"")
        .context("candidate settlement container cleanup")?;
    let restore = workflow
        .find("Restore previous image, configuration, and environment")
        .context("previous deployment restore step")?;
    assert!(stop < capability && capability < check && check < timeout);
    assert!(cleanup < check && cleanup < restore);
    assert!(workflow[capability..check].contains("!= \"true\""));
    assert!(dockerfile.contains("io.github.hengsti.ingestion-service.check-wal-settled=\"true\""));
    assert!(workflow.contains("trap cleanup_settlement_check EXIT"));
    let restore_condition = workflow[restore..]
        .lines()
        .find(|line| line.trim_start().starts_with("if:"))
        .context("restore condition")?;
    assert!(restore_condition.contains("steps.candidate_wal_settlement.outcome == 'success'"));
    Ok(())
}

#[test]
fn test_manual_downgrade_uses_candidate_snapshot_not_active_marker() -> Result<()> {
    let docs = include_str!("../docs/releasing.md");
    let manual = docs
        .split_once("For a manual downgrade")
        .context("manual downgrade instructions")?
        .1;
    let procedure = manual
        .split_once("Configuration restoration")
        .context("manual downgrade procedure end")?
        .0;

    assert!(procedure.contains("candidate_release_key"));
    assert!(procedure.contains("candidate_image"));
    assert!(!procedure.contains("$(cat .deploy-state/active)"));
    Ok(())
}

#[tokio::test]
async fn test_check_wal_settled_rejects_pending_and_unknown_candidate_state() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let sinks_file = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("config")
        .join("sinks.json");
    let (sinks, _) = preflight(
        &sinks_file,
        production_routes(),
        67_108_864,
        "test/dlq",
        |_| Some("synthetic-preflight-token".into()),
    )?;
    let wal_dir = directory.path().join("wal");
    let journals = OutputJournals::open(
        wal_dir.clone(),
        directory.path().join("quarantine"),
        &sinks,
        67_108_864,
        2,
    )
    .await?;
    journals.outputs[0]
        .0
        .append_durable(WalEvent {
            sink_target: Some("fixture".into()),
            topic: "fixture/topic".into(),
            ts_ms: 123,
            payload: "value=1i 123".into(),
        })
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    drop(journals);

    let output = preflight_command(&directory, &production_routes())
        .arg("--check-wal-settled")
        .output()?;
    let message = combined_output(&output);
    assert!(!output.status.success());
    assert!(message.contains("pending"), "{message}");

    let ambiguous = tempfile::tempdir()?;
    let root = ambiguous.path().join("wal");
    let clean_journals = OutputJournals::open(
        root.clone(),
        ambiguous.path().join("quarantine"),
        &sinks,
        67_108_864,
        2,
    )
    .await?;
    drop(clean_journals);
    fs::write(root.join("sinks.inventory.json.tmp"), b"incomplete")?;
    let output = preflight_command(&ambiguous, &production_routes())
        .arg("--check-wal-settled")
        .output()?;
    let message = combined_output(&output);
    assert!(!output.status.success());
    assert!(message.contains("unknown"), "{message}");
    assert_eq!(
        fs::read(root.join("sinks.inventory.json.tmp"))?,
        b"incomplete"
    );
    Ok(())
}

#[test]
fn test_check_config_rejects_previous_strict_shelly_tags() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let config = directory.path().join("config");
    copy_fixture_tree(Path::new("config"), &config)?;
    let path = config.join("schemas/shelly/shelly-plug.output.schema.json");
    let mut schema: Value = serde_json::from_slice(&fs::read(&path)?)?;
    schema["properties"]["tags"] = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {"device_id": {"type": "string", "minLength": 1}},
        "required": ["device_id"]
    });
    fs::write(path, serde_json::to_vec(&schema)?)?;

    let output = preflight_command(&directory, &config.join("routes.json"))
        .arg("--check-config")
        .output()?;
    let message = combined_output(&output);
    assert!(!output.status.success(), "{message}");
    for expected in ["shelly-plug", "output schema", "allow", "house", "room"] {
        assert!(message.contains(expected), "{message}");
    }
    assert!(!directory.path().join("wal").exists());
    assert!(!directory.path().join("quarantine").exists());
    Ok(())
}

#[test]
fn test_check_config_rejects_removed_global_output_settings() -> Result<()> {
    let directory = tempfile::tempdir()?;
    for (name, value) in [
        ("OUTPUT_SINK", "influx"),
        ("INFLUX_URL", "http://localhost:8086"),
        ("INFLUX_ORG", "test"),
        ("INFLUX_BUCKET", "test"),
        ("INFLUX_TOKEN", "synthetic-preflight-token"),
        ("WAL_MAX_BYTES", "268435456"),
    ] {
        let output = preflight_command(&directory, &production_routes())
            .env(name, value)
            .arg("--check-config")
            .output()?;
        assert!(!output.status.success(), "{name} was accepted");
        let message = combined_output(&output);
        assert!(message.contains(name), "{name}: {message}");
        assert!(message.contains("INGEST_SINKS_FILE"), "{name}: {message}");
        assert!(message.len() < 4096);
        assert!(!message.contains("synthetic-preflight-token"));
    }
    assert!(!directory.path().join("wal").exists());
    assert!(!directory.path().join("quarantine").exists());
    Ok(())
}

#[test]
fn test_check_config_accepts_explicit_outputs_and_rejects_invalid_targets() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let mut bundle = climate_family()?;
    bundle["routes"][0]["outputs"][0]["target"] = json!("synthetic-metrics");
    let (path, family_path) = write_route_bundle(
        &directory,
        &bundle,
        include_str!("../config/examples/climate/schemas/climate.schema.json"),
    )?;
    let output = preflight_command(&directory, &path)
        .arg("--check-config")
        .output()?;
    assert!(output.status.success(), "{}", combined_output(&output));

    for target in [
        json!(null),
        json!(""),
        json!("bad\nbucket"),
        json!("x".repeat(256)),
        json!({"token": "secret"}),
    ] {
        bundle["routes"][0]["outputs"][0]["target"] = target;
        fs::write(&family_path, serde_json::to_vec(&bundle)?)?;
        let output = preflight_command(&directory, &path)
            .arg("--check-config")
            .output()?;
        assert!(!output.status.success());
        assert!(!combined_output(&output).contains("secret"));
        assert!(combined_output(&output).len() < 4096);
    }
    assert!(!directory.path().join("wal").exists());
    assert!(!directory.path().join("quarantine").exists());
    Ok(())
}

#[test]
fn test_check_config_accepts_synthetic_climate_bundle() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let output = preflight_command(&directory, &climate_routes())
        .arg("--check-config")
        .output()?;

    assert!(
        output.status.success(),
        "preflight failed: {}",
        combined_output(&output)
    );
    assert!(combined_output(&output).contains("valid"));
    assert!(!directory.path().join("wal").exists());
    assert!(!directory.path().join("quarantine").exists());
    Ok(())
}

#[test]
fn test_check_config_requires_a_sinks_file() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let output = preflight_command(&directory, &production_routes())
        .env_remove("INGEST_SINKS_FILE")
        .arg("--check-config")
        .output()?;
    assert!(!output.status.success());
    assert!(combined_output(&output).contains("INGEST_SINKS_FILE"));
    assert!(!directory.path().join("wal").exists());
    Ok(())
}

#[test]
fn test_check_config_rejects_missing_setting_without_leaking_token() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let mut command = preflight_command(&directory, &production_routes());
    command.env_remove("MQTT_HOST").arg("--check-config");
    let output = command.output()?;

    assert!(!output.status.success());
    assert!(combined_output(&output).contains("MQTT_HOST"));
    assert!(!combined_output(&output).contains("synthetic-preflight-token"));
    assert!(!directory.path().join("wal").exists());
    assert!(!directory.path().join("quarantine").exists());
    Ok(())
}

#[test]
fn test_check_config_rejects_invalid_startup_settings_without_side_effects() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let mut accepted = Vec::new();
    for (name, value) in [
        ("METRICS_BIND", "not-a-socket-address"),
        ("CACHE_BIND", "not-a-socket-address"),
        ("CACHE_BUFFER", "0"),
        ("FLUSH_INTERVAL_MS", "0"),
    ] {
        let output = preflight_command(&directory, &production_routes())
            .env(name, value)
            .arg("--check-config")
            .output()?;

        if output.status.success() {
            accepted.push(name);
        } else {
            assert!(combined_output(&output).contains(name));
        }
        assert!(!directory.path().join("wal").exists());
        assert!(!directory.path().join("quarantine").exists());
    }
    assert!(
        accepted.is_empty(),
        "preflight accepted invalid {accepted:?}"
    );
    Ok(())
}

#[test]
fn test_check_config_rejects_extra_and_unknown_arguments() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let output = preflight_command(&directory, &production_routes())
        .args(["--check-config", "unexpected"])
        .output()?;
    assert!(!output.status.success());

    let output = preflight_command(&directory, &production_routes())
        .arg("--unknown-option")
        .output()?;
    assert!(!output.status.success());
    assert!(!directory.path().join("wal").exists());
    assert!(!directory.path().join("quarantine").exists());
    Ok(())
}

#[test]
fn test_check_config_rejects_invalid_bundles() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let invalid_json_path = directory.path().join("invalid-routes.json");
    fs::write(&invalid_json_path, "{")?;
    let output = preflight_command(&directory, &invalid_json_path)
        .arg("--check-config")
        .output()?;
    assert!(!output.status.success());
    assert!(combined_output(&output).contains("parsing route bundle"));

    let mut bundle = climate_family()?;
    let remote_schema = json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "$ref": "https://schemas.invalid/climate.schema.json"
    });
    let (route_path, _) = write_route_bundle(&directory, &bundle, &remote_schema.to_string())?;
    let output = preflight_command(&directory, &route_path)
        .arg("--check-config")
        .output()?;
    assert!(!output.status.success());
    assert!(combined_output(&output).contains("schema"));

    bundle["mapping"]["calculations"] = json!(["unknown_calculation"]);
    let (route_path, _) = write_route_bundle(
        &directory,
        &bundle,
        include_str!("../config/examples/climate/schemas/climate.schema.json"),
    )?;
    let output = preflight_command(&directory, &route_path)
        .arg("--check-config")
        .output()?;
    assert!(!output.status.success());
    assert!(combined_output(&output).contains("unknown_calculation"));

    bundle["mapping"]["calculations"] = json!(["dew_point"]);
    bundle["mapping"]["fields"]["dew_point_c"] = json!({"pointer": "/temp_c", "type": "string"});
    let (route_path, _) = write_route_bundle(
        &directory,
        &bundle,
        include_str!("../config/examples/climate/schemas/climate.schema.json"),
    )?;
    let output = preflight_command(&directory, &route_path)
        .arg("--check-config")
        .output()?;
    assert!(!output.status.success());
    assert!(combined_output(&output).contains("dew_point_c"));

    assert!(!directory.path().join("wal").exists());
    assert!(!directory.path().join("quarantine").exists());
    Ok(())
}

#[test]
fn test_check_config_bounds_invalid_setting_diagnostic() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let output = preflight_command(&directory, &production_routes())
        .env("INPUT_SOURCE", "x".repeat(4096))
        .arg("--check-config")
        .output()?;

    assert!(!output.status.success());
    assert!(combined_output(&output).contains("unsupported INPUT_SOURCE"));
    assert!(output.stderr.len() <= 2048);
    assert!(!directory.path().join("wal").exists());
    assert!(!directory.path().join("quarantine").exists());
    Ok(())
}
