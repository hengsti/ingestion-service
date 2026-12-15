use std::{env, fs, path::Path, process::Command, time::Duration};

use anyhow::{Context, Result};
use reqwest::Url;
use smarthome_ingest::{
    config::{
        sinks::{NamedSink, SinkBackend},
        MqttConnectionConfig,
    },
    infrastructure::{
        output::OutputJournals,
        wal::{cursor::read_cursor, segment::segment_path, types::WalEvent},
    },
};

fn sink(id: &str, port: u16) -> NamedSink {
    NamedSink {
        id: id.into(),
        wal_max_bytes: 8 * 1024 * 1024,
        backend: SinkBackend::Influx {
            url: Url::parse(&format!("http://localhost:{port}/")).unwrap(),
            org: "fixture".into(),
            token: String::from("fixture-token").into(),
        },
    }
}

fn mqtt_sink(id: &str, host: &str, client_id: &str) -> NamedSink {
    NamedSink {
        id: id.into(),
        wal_max_bytes: 8 * 1024 * 1024,
        backend: SinkBackend::Mqtt {
            connection: MqttConnectionConfig {
                host: host.into(),
                port: 1883,
                username: None,
                password: None,
                tls_ca_path: None,
            },
            client_id: client_id.into(),
        },
    }
}

async fn open(dir: &Path, sinks: &[NamedSink]) -> Result<OutputJournals> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let result = OutputJournals::open(
            dir.join("outputs"),
            dir.join("quarantine"),
            sinks,
            1024 * 1024,
            2,
        )
        .await;
        if !result
            .as_ref()
            .is_err_and(|error| format!("{error:#}").contains("exclusive journal lock"))
            || tokio::time::Instant::now() >= deadline
        {
            return result;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_until_offline(root: &Path) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut consecutive_offline_checks = 0;
    loop {
        let result = OutputJournals::check_drained(root);
        if result
            .as_ref()
            .is_err_and(|error| format!("{error:#}").contains("may still be active"))
        {
            consecutive_offline_checks = 0;
        } else {
            consecutive_offline_checks += 1;
            if consecutive_offline_checks == 2 {
                return Ok(());
            }
        }
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!("output journal did not stop before the deadline");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn sample() -> WalEvent {
    WalEvent {
        topic: "fixture/sample".into(),
        sink_target: Some("saved".into()),
        ts_ms: 123,
        payload: "sample reading=1i 123".into(),
    }
}

#[tokio::test]
async fn journals_have_independent_budgets_cursors_and_replay() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let a = sink("a", 8086);
    let mut b = sink("b", 9086);
    b.wal_max_bytes *= 2;
    let configs = [a, b];
    let mut journals = open(dir.path(), &configs).await?;
    for (index, (wal, _)) in journals.outputs.iter().enumerate() {
        assert_eq!(
            wal.capacity_handle().snapshot().1,
            configs[index].wal_max_bytes
        );
        wal.append_durable(sample()).await.unwrap();
    }

    let (_, reader) = &mut journals.outputs[0];
    let entry = tokio::time::timeout(Duration::from_secs(2), reader.next())
        .await??
        .context("first record")?;
    reader.commit(entry.offset_after).await?;
    let root = dir.path().join("outputs");
    assert_eq!(read_cursor(&root.join("a"))?, Some(entry.offset_after));
    assert_eq!(read_cursor(&root.join("b"))?, None);
    drop(journals);

    let mut journals = open(dir.path(), &configs).await?;
    let (_, reader) = &mut journals.outputs[1];
    let replay = tokio::time::timeout(Duration::from_secs(2), reader.next())
        .await??
        .context("pending replay")?;
    assert_eq!(replay.event.payload, sample().payload);
    assert_eq!(replay.event.sink_target, sample().sink_target);
    Ok(())
}

#[tokio::test]
async fn mqtt_replay_identity_tracks_broker_and_client_id() -> Result<()> {
    let dir = tempfile::tempdir()?;
    drop(
        open(
            dir.path(),
            &[mqtt_sink("events", "broker.example", "output-events")],
        )
        .await?,
    );

    drop(
        open(
            dir.path(),
            &[mqtt_sink("events", "BROKER.EXAMPLE", "output-events")],
        )
        .await?,
    );
    let changed = open(
        dir.path(),
        &[mqtt_sink("events", "broker.example", "different-client")],
    )
    .await
    .err()
    .context("changed MQTT client ID should reject replay")?;
    assert!(format!("{changed:#}").contains("replay identity changed"));
    Ok(())
}

#[tokio::test]
async fn root_lock_blocks_a_second_process_with_disjoint_configuration() -> Result<()> {
    const CHILD: &str = "INGEST_TEST_NAMED_JOURNALS_ROOT";
    if let Some(dir) = env::var_os(CHILD) {
        let error = open(Path::new(&dir), &[sink("b", 9086)])
            .await
            .err()
            .context("root lock")?;
        assert!(format!("{error:#}").contains("exclusive journal lock"));
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let _journals = open(dir.path(), &[sink("a", 8086)]).await?;
    let child = Command::new(env::current_exe()?)
        .args([
            "--exact",
            "root_lock_blocks_a_second_process_with_disjoint_configuration",
        ])
        .env(CHILD, dir.path())
        .output()?;
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stdout)
    );
    assert!(!dir.path().join("outputs/b").exists());
    Ok(())
}

#[tokio::test]
async fn refusal_preserves_torn_bytes_and_cursor_then_drained_removal_is_safe() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let a = sink("a", 8086);
    let b = sink("b", 9086);
    let mut journals = open(dir.path(), &[a.clone(), b.clone()]).await?;
    journals.outputs[0]
        .0
        .append_durable(sample())
        .await
        .unwrap();
    journals.outputs[1]
        .0
        .append_durable(sample())
        .await
        .unwrap();
    let (_, reader) = &mut journals.outputs[0];
    let entry = reader.next().await?.context("record before commit")?;
    reader.commit(entry.offset_after).await?;
    drop(journals);

    let root = dir.path().join("outputs");
    wait_until_offline(&root).await?;
    let log = segment_path(&root.join("a"), 1);
    let mut bytes = fs::read(&log)?;
    bytes.push(0);
    fs::write(&log, &bytes)?;
    let changed = open(dir.path(), &[a.clone(), sink("b", 1234)])
        .await
        .err()
        .context("changed identity should fail")?;
    assert!(format!("{changed:#}").contains("replay identity changed"));
    let pending = open(dir.path(), std::slice::from_ref(&a))
        .await
        .err()
        .context("pending removal should fail")?;
    assert!(format!("{pending:#}").contains("pending output"));
    assert_eq!(fs::read(&log)?, bytes);
    assert_eq!(read_cursor(&root.join("a"))?, Some(entry.offset_after));

    let cursor = root.join("b/commit.cursor");
    fs::write(&cursor, [9; 16])?;
    let corrupt = open(dir.path(), &[a, b.clone()])
        .await
        .err()
        .context("corrupt cursor should fail")?;
    assert!(
        format!("{corrupt:#}").contains("cursor points to a missing segment"),
        "{corrupt:#}"
    );
    assert_eq!(fs::read(&log)?, bytes);
    assert_eq!(fs::read(&cursor)?, [9; 16]);
    fs::remove_file(cursor)?;

    let mut rotated = b;
    let SinkBackend::Influx { token, .. } = &mut rotated.backend else {
        anyhow::bail!("expected Influx fixture sink");
    };
    *token = String::from("rotated-fixture-token").into();
    drop(open(dir.path(), &[rotated]).await?);
    assert!(!root.join("a").exists());
    let inventory = fs::read_to_string(root.join("sinks.inventory.json"))?;
    assert!(!inventory.contains("fixture-token"));
    Ok(())
}

#[tokio::test]
async fn settlement_check_rejects_pending_and_accepts_committed_output() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("outputs");
    let sinks = [sink("a", 8086)];
    let journals = open(dir.path(), &sinks).await?;
    journals.outputs[0]
        .0
        .append_durable(sample())
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    drop(journals);
    wait_until_offline(&root).await?;

    let pending =
        OutputJournals::check_drained(&root).expect_err("uncommitted output must block rollback");
    assert!(format!("{pending:#}").contains("pending"));

    let mut journals = open(dir.path(), &sinks).await?;
    let entry = journals.outputs[0]
        .1
        .next()
        .await?
        .context("pending output")?;
    journals.outputs[0].1.commit(entry.offset_after).await?;
    drop(journals);

    wait_until_offline(&root).await?;
    OutputJournals::check_drained(&root)?;
    Ok(())
}

#[tokio::test]
async fn settlement_check_rejects_torn_active_segment_as_unknown() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("outputs");
    drop(open(dir.path(), &[sink("a", 8086)]).await?);
    wait_until_offline(&root).await?;
    let segment = segment_path(&root.join("a"), 1);
    let mut bytes = fs::read(&segment)?;
    bytes.push(0);
    fs::write(&segment, &bytes)?;

    let error = OutputJournals::check_drained(&root)
        .expect_err("torn candidate WAL tail must not prove settlement");
    assert!(format!("{error:#}").contains("unknown"));
    assert_eq!(fs::read(segment)?, bytes);
    Ok(())
}

#[tokio::test]
async fn settlement_check_rejects_journal_without_segments() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("outputs");
    drop(open(dir.path(), &[sink("a", 8086)]).await?);
    wait_until_offline(&root).await?;
    fs::remove_file(segment_path(&root.join("a"), 1))?;

    let error = OutputJournals::check_drained(&root)
        .expect_err("journal without segments must not prove settlement");
    assert!(
        format!("{error:#}").contains("no WAL segments"),
        "{error:#}"
    );
    Ok(())
}

#[tokio::test]
async fn settlement_check_rejects_gaps_between_segments() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("outputs");
    drop(open(dir.path(), &[sink("a", 8086)]).await?);
    wait_until_offline(&root).await?;
    fs::write(segment_path(&root.join("a"), 3), [])?;

    let error = OutputJournals::check_drained(&root)
        .expect_err("gapped segments must not prove settlement");
    assert!(format!("{error:#}").contains("gap between WAL segments"));
    Ok(())
}

#[tokio::test]
async fn settlement_check_rejects_active_or_ambiguous_output_state() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let sinks = [sink("a", 8086)];
    let journals = open(dir.path(), &sinks).await?;
    let active = OutputJournals::check_drained(&dir.path().join("outputs"))
        .expect_err("active output must not be declared settled");
    assert!(format!("{active:#}").contains("active"));
    drop(journals);

    let root = dir.path().join("ambiguous");
    fs::create_dir(&root)?;
    let temporary_inventory = root.join("sinks.inventory.json.tmp");
    fs::write(&temporary_inventory, b"incomplete")?;
    let ambiguous = OutputJournals::check_drained(&root)
        .expect_err("incomplete inventory must not be declared settled");
    assert!(format!("{ambiguous:#}").contains("unknown"));
    assert_eq!(fs::read(temporary_inventory)?, b"incomplete");
    Ok(())
}

#[tokio::test]
async fn flat_roots_and_incomplete_inventory_are_rejected_without_recovery() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("outputs");
    fs::create_dir(&root)?;
    let flat = segment_path(&root, 1);
    fs::write(&flat, [0, 0, 0])?;
    let err = open(dir.path(), &[sink("a", 8086)])
        .await
        .err()
        .context("old output layout")?;
    assert!(format!("{err:#}").contains("previous binary"));
    assert_eq!(fs::read(&flat)?, [0, 0, 0]);
    fs::remove_file(flat)?;

    fs::create_dir(root.join("a"))?;
    fs::write(root.join("sinks.inventory.json.tmp"), b"partial")?;
    drop(open(dir.path(), &[sink("a", 8086)]).await?);
    assert!(!root.join("sinks.inventory.json.tmp").exists());
    let a = root.join("a");
    let saved = dir.path().join("saved");
    fs::rename(&a, &saved)?;
    assert!(open(dir.path(), &[sink("a", 8086)]).await.is_err());
    assert!(!a.exists());
    Ok(())
}

#[tokio::test]
async fn retirement_marker_recovers_a_partially_removed_or_missing_directory() -> Result<()> {
    for remove_directory in [false, true] {
        let dir = tempfile::tempdir()?;
        drop(open(dir.path(), &[sink("a", 8086)]).await?);
        let root = dir.path().join("outputs");
        wait_until_offline(&root).await?;
        let inventory = root.join("sinks.inventory.json");
        let mut saved: serde_json::Value = serde_json::from_slice(&fs::read(&inventory)?)?;
        saved["retiring"] = serde_json::json!(["a"]);
        fs::write(&inventory, serde_json::to_vec(&saved)?)?;
        fs::remove_file(root.join("a/.journal.lock"))?;
        if remove_directory {
            for entry in fs::read_dir(root.join("a"))? {
                fs::remove_file(entry?.path())?;
            }
            fs::remove_dir(root.join("a"))?;
        }
        open(dir.path(), &[sink("b", 9086)]).await?;
        assert!(!root.join("a").exists());
        let final_inventory: serde_json::Value = serde_json::from_slice(&fs::read(inventory)?)?;
        assert_eq!(final_inventory["retiring"], serde_json::json!([]));
        assert!(final_inventory["owners"]["a"].is_null());
        assert!(final_inventory["owners"]["b"].is_object());
    }
    Ok(())
}

#[tokio::test]
async fn open_fresh_root_accepts_seeded_subscription_manifest() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("outputs");
    fs::create_dir_all(&root)?;
    let manifest = root.join(".mqtt-subscriptions.1.json");
    fs::write(&manifest, b"{}")?;

    let journals = open(dir.path(), &[sink("a", 8086)]).await?;

    assert_eq!(journals.outputs.len(), 1);
    assert!(root.join("sinks.inventory.json").exists());
    assert_eq!(fs::read(manifest)?, b"{}");
    Ok(())
}

#[tokio::test]
async fn rejects_nested_quarantine_and_nonempty_orphan_journal() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let output = dir.path().join("outputs");
    let sinks = [sink("a", 8086)];
    assert!(OutputJournals::open(
        output.clone(),
        output.join("quarantine"),
        &sinks,
        1024 * 1024,
        2
    )
    .await
    .is_err());
    assert!(!output.exists());
    fs::create_dir_all(output.join("a"))?;
    let orphan = segment_path(&output.join("a"), 1);
    fs::write(&orphan, [0, 0, 0])?;
    assert!(open(dir.path(), &sinks).await.is_err());
    assert_eq!(fs::read(orphan)?, [0, 0, 0]);
    Ok(())
}

#[tokio::test]
async fn retirement_preserves_unrecognized_files_in_owned_journals() -> Result<()> {
    let dir = tempfile::tempdir()?;
    drop(open(dir.path(), &[sink("a", 8086)]).await?);
    let root = dir.path().join("outputs");
    wait_until_offline(&root).await?;
    let unrecognized = root.join("a/+0000000000000000001.log");
    fs::write(&unrecognized, b"preserve")?;
    assert!(open(dir.path(), &[sink("b", 9086)]).await.is_err());
    assert_eq!(fs::read(unrecognized)?, b"preserve");
    Ok(())
}
