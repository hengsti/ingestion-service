use std::{env, fs, path::Path, process::Command};

use anyhow::{Context, Result};
use serde_json::{json, Value};
use smarthome_ingest::config::{
    sinks::{preflight, preflight_with_source},
    MqttConnectionConfig, MqttSourceConfig,
};

const DLQ: &str = "example/dlq";
const SEGMENT_BYTES: u64 = 8 * 1024 * 1024;
const FIXTURE: &str = "tests/fixtures/named-outputs";

fn compile(root: &Path) -> Result<smarthome_ingest::infrastructure::router::RouteSet> {
    let (_, routes) = preflight(
        root.join("sinks.json"),
        root.join("routes.json"),
        SEGMENT_BYTES,
        DLQ,
        |name| {
            ["HISTORY_TOKEN", "EVENTS_TOKEN"]
                .contains(&name)
                .then(|| "fixture-token".into())
        },
    )?;
    Ok(routes)
}

fn fixture() -> Result<tempfile::TempDir> {
    let root = tempfile::tempdir()?;
    for file in ["sinks.json", "routes.json", "family.json", "schema.json"] {
        fs::copy(Path::new(FIXTURE).join(file), root.path().join(file))?;
    }
    Ok(root)
}

fn edit(root: &Path, file: &str, change: impl FnOnce(&mut Value)) -> Result<()> {
    let path = root.join(file);
    let mut value = serde_json::from_slice(&fs::read(&path)?)?;
    change(&mut value);
    fs::write(path, serde_json::to_vec(&value)?)?;
    Ok(())
}

#[test]
fn preflight_compiles_explicit_outputs_and_resolves_only_referenced_secrets() -> Result<()> {
    let root = Path::new(FIXTURE);
    let mut references = Vec::new();
    let (sinks, routes) = preflight(
        root.join("sinks.json"),
        root.join("routes.json"),
        SEGMENT_BYTES,
        DLQ,
        |name| {
            references.push(name.to_owned());
            Some("fixture-token".into())
        },
    )?;
    assert_eq!(references, ["HISTORY_TOKEN", "EVENTS_TOKEN"]);
    assert!(!format!("{sinks:?}").contains("fixture-token"));
    let route = routes.select("example/sample").context("fixture route")?;
    let outputs = route.outputs();
    assert_eq!(outputs.len(), 2);
    assert_eq!(outputs[0].sink_index(), 0);
    assert_eq!(outputs[0].target(), "sample");
    assert_eq!(outputs[1].sink_index(), 1);
    assert_eq!(outputs[1].target(), "sample");
    assert!(preflight(
        root.join("sinks.json"),
        root.join("routes.json"),
        SEGMENT_BYTES,
        DLQ,
        |_| None,
    )
    .is_err());
    Ok(())
}

#[test]
fn candidate_preflight_reads_secrets_from_process_environment() -> Result<()> {
    const CHILD: &str = "INGEST_TEST_NAMED_PREFLIGHT";
    if let Ok(expected) = env::var(CHILD) {
        let result = preflight("sinks.json", "routes.json", SEGMENT_BYTES, DLQ, |name| {
            env::var(name).ok()
        });
        if expected == "injected" {
            result?;
        } else {
            assert!(result
                .err()
                .context("missing secret")?
                .to_string()
                .contains("token environment variable is missing"));
        }
        return Ok(());
    }

    let root = fixture()?;
    fs::write(
        root.path().join(".env"),
        "HISTORY_TOKEN=fixture-token\nEVENTS_TOKEN=fixture-token\n",
    )?;
    let mut child = Command::new(env::current_exe()?);
    child.current_dir(root.path()).args([
        "--exact",
        "candidate_preflight_reads_secrets_from_process_environment",
    ]);
    assert!(child
        .env(CHILD, "missing")
        .env_remove("HISTORY_TOKEN")
        .env_remove("EVENTS_TOKEN")
        .status()?
        .success());
    assert!(child
        .env(CHILD, "injected")
        .env("HISTORY_TOKEN", "fixture-token")
        .env("EVENTS_TOKEN", "fixture-token")
        .status()?
        .success());
    Ok(())
}

#[test]
fn preflight_rejects_mixed_manifests_and_invalid_output_bindings() -> Result<()> {
    for outputs in [
        json!([]),
        json!([{"sink":"unknown","target":"sample"}]),
        json!([{"sink":"history","target":"a"},{"sink":"history","target":"b"}]),
        json!([{"sink":"history","target":" " }]),
        json!([{"sink":"history","target":"sample","extra":true}]),
    ] {
        let root = fixture()?;
        edit(root.path(), "family.json", |doc| {
            doc["routes"][0]["outputs"] = outputs
        })?;
        assert!(compile(root.path()).is_err());
    }

    for (file, key, value) in [
        ("routes.json", "version", json!(2)),
        ("routes.json", "routes", json!([])),
        ("family.json", "extra", json!(true)),
        ("routes.json", "route_files", json!(["../family.json"])),
        (
            "routes.json",
            "route_files",
            json!(["family.json", "./family.json"]),
        ),
    ] {
        let root = fixture()?;
        edit(root.path(), file, |doc| doc[key] = value)?;
        assert!(compile(root.path()).is_err());
    }
    let root = fixture()?;
    edit(root.path(), "family.json", |doc| {
        doc["routes"][0]["sink_target"] = json!("legacy")
    })?;
    assert!(compile(root.path()).is_err());
    Ok(())
}

fn configure_mqtt_output(root: &Path, target: &str, client_id: &str, host: &str) -> Result<()> {
    edit(root, "sinks.json", |doc| {
        let output = &mut doc["sinks"][0];
        *output = json!({
            "id": "history",
            "type": "mqtt",
            "host": host,
            "port": 1883,
            "client_id": client_id,
            "wal_max_bytes": 67108864
        });
    })?;
    edit(root, "family.json", |doc| {
        doc["routes"][0]["outputs"][0]["target"] = json!(target);
    })
}

fn source_config(host: &str, client_id: &str) -> MqttSourceConfig {
    MqttSourceConfig {
        connection: MqttConnectionConfig {
            host: host.to_owned(),
            port: 1883,
            username: None,
            password: None,
            tls_ca_path: None,
        },
        client_id: client_id.to_owned(),
        clean_session: false,
    }
}

#[test]
fn preflight_rejects_same_broker_mqtt_input_and_dlq_loops() -> Result<()> {
    for target in ["example/sample", DLQ] {
        let root = fixture()?;
        configure_mqtt_output(root.path(), target, "output-client", "broker.example")?;
        let result = preflight_with_source(
            root.path().join("sinks.json"),
            root.path().join("routes.json"),
            SEGMENT_BYTES,
            DLQ,
            Some(&source_config("BROKER.EXAMPLE", "input-client")),
            |_| Some("fixture-token".into()),
        );
        assert!(result.is_err(), "accepted same-broker loop target {target}");
    }
    Ok(())
}

#[test]
fn preflight_allows_same_mqtt_topic_on_different_brokers() -> Result<()> {
    let root = fixture()?;
    configure_mqtt_output(
        root.path(),
        "example/sample",
        "same-client",
        "output.example",
    )?;

    let (_, routes) = preflight_with_source(
        root.path().join("sinks.json"),
        root.path().join("routes.json"),
        SEGMENT_BYTES,
        DLQ,
        Some(&source_config("input.example", "same-client")),
        |_| Some("fixture-token".into()),
    )?;

    assert_eq!(
        routes
            .select("example/sample")
            .context("fixture route")?
            .outputs()[0]
            .target(),
        "example/sample"
    );
    Ok(())
}

#[test]
fn preflight_rejects_same_client_id_on_the_same_mqtt_broker() -> Result<()> {
    let root = fixture()?;
    configure_mqtt_output(
        root.path(),
        "output/events",
        "shared-client",
        "broker.example",
    )?;

    let result = preflight_with_source(
        root.path().join("sinks.json"),
        root.path().join("routes.json"),
        SEGMENT_BYTES,
        DLQ,
        Some(&source_config("broker.example", "shared-client")),
        |_| Some("fixture-token".into()),
    );

    assert!(result.is_err());
    Ok(())
}

#[test]
fn preflight_rejects_duplicate_client_ids_between_mqtt_sinks_on_same_broker() -> Result<()> {
    let root = fixture()?;
    configure_mqtt_output(
        root.path(),
        "output/events",
        "shared-client",
        "broker.example",
    )?;
    edit(root.path(), "sinks.json", |doc| {
        doc["sinks"][1] = json!({
            "id": "events",
            "type": "mqtt",
            "host": "BROKER.EXAMPLE",
            "port": 1883,
            "client_id": "shared-client",
            "wal_max_bytes": 67108864
        });
    })?;
    edit(root.path(), "family.json", |doc| {
        doc["routes"][0]["outputs"][1]["target"] = json!("output/secondary");
    })?;

    let result = preflight_with_source(
        root.path().join("sinks.json"),
        root.path().join("routes.json"),
        SEGMENT_BYTES,
        DLQ,
        None,
        |_| Some("fixture-token".into()),
    );

    assert!(result.is_err());
    Ok(())
}

#[test]
fn preflight_rejects_mqtt_publish_wildcards() -> Result<()> {
    let root = fixture()?;
    configure_mqtt_output(root.path(), "output/+", "output-client", "broker.example")?;

    assert!(compile(root.path()).is_err());
    Ok(())
}

#[test]
fn preflight_accepts_one_sink_and_four_including_unused_sinks() -> Result<()> {
    let root = fixture()?;
    edit(root.path(), "family.json", |doc| {
        doc["routes"][0]["outputs"] = json!([{"sink":"history","target":"sample"}]);
    })?;
    edit(root.path(), "sinks.json", |doc| {
        doc["sinks"].as_array_mut().unwrap().truncate(1);
    })?;
    compile(root.path())?;
    edit(root.path(), "sinks.json", |doc| {
        let sinks = doc["sinks"].as_array_mut().unwrap();
        for id in ["events", "draining", "reserve"] {
            let mut other = sinks[0].clone();
            other["id"] = json!(id);
            sinks.push(other);
        }
    })?;
    compile(root.path())?;
    Ok(())
}

#[test]
fn preflight_rejects_invalid_sinks() -> Result<()> {
    for (key, value) in [
        ("id", json!("Bad/Path")),
        ("id", json!("events")),
        ("type", json!("redis")),
        ("url", json!("http://user:password@localhost:8086")),
        ("url", json!("http://localhost:8086/?token=password")),
        ("token_env", json!("not a variable")),
        ("token", json!("inline-secret")),
        ("wal_max_bytes", json!(1)),
    ] {
        let root = fixture()?;
        edit(root.path(), "sinks.json", |doc| {
            doc["sinks"][0][key] = value
        })?;
        assert!(compile(root.path()).is_err(), "accepted invalid {key}");
    }
    for count in [0, 5] {
        let root = fixture()?;
        edit(root.path(), "sinks.json", |doc| {
            let mut first = doc["sinks"][0].clone();
            doc["sinks"] = Value::Array(
                (0..count)
                    .map(|i| {
                        first["id"] = json!(format!("sink-{i}"));
                        first.clone()
                    })
                    .collect(),
            );
        })?;
        assert!(compile(root.path()).is_err());
    }
    Ok(())
}

#[test]
fn field_conflicts_are_scoped_to_sink_bucket_and_measurement() -> Result<()> {
    let root = fixture()?;
    let mut family: Value = serde_json::from_slice(&fs::read(root.path().join("family.json"))?)?;
    let mut other = family.clone();
    family["routes"][0]["outputs"] = json!([{"sink":"history","target":"sample"}]);
    other["routes"][0] = json!({
        "id":"other", "topic":"example/other", "outputs":[{"sink":"events","target":"sample"}]
    });
    other["mapping"]["fields"]["reading"]["type"] = json!("boolean");
    fs::write(
        root.path().join("family.json"),
        serde_json::to_vec(&family)?,
    )?;
    fs::write(root.path().join("other.json"), serde_json::to_vec(&other)?)?;
    edit(root.path(), "routes.json", |doc| {
        doc["route_files"] = json!(["family.json", "other.json"])
    })?;
    compile(root.path())?;
    edit(root.path(), "other.json", |doc| {
        doc["routes"][0]["outputs"][0]["sink"] = json!("history")
    })?;
    let error = compile(root.path())
        .err()
        .context("expected field conflict")?;
    assert!(format!("{error:#}").contains("incompatible types"));
    edit(root.path(), "other.json", |doc| {
        doc["routes"][0]["outputs"][0]["target"] = json!("different")
    })?;
    compile(root.path())?;
    Ok(())
}
