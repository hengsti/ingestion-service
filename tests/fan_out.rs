use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use anyhow::{Context, Result};
use smarthome_ingest::{
    config::sinks::preflight,
    infrastructure::{
        cache::state::CacheState,
        output::OutputJournals,
        sink::{influx::InfluxEncoder, json::JsonEventEncoder, Encoder},
    },
    model::messages::telemetry::TelemetryRecord,
    pipeline::{
        context::PipelineContext,
        outcome::{DeferredReason, PipelineOutcome},
        runner::PipelineRunner,
        stages::{
            cache_update::CacheUpdateStage, decode::DecodeStage, persist::PersistStage,
            telemetry_mapping::TelemetryMappingStage, validate_output::ValidateOutputStage,
            validate_raw::ValidateRawStage,
        },
    },
};

const ROOT: &str = "tests/fixtures/named-outputs";

async fn run(encoder: Arc<dyn Encoder>, expected: PipelineOutcome, json: bool) -> Result<()> {
    let temp = tempfile::tempdir()?;
    let (configs, routes) = preflight(
        format!("{ROOT}/sinks.json"),
        format!("{ROOT}/routes.json"),
        1024 * 1024,
        "example/dlq",
        |_| Some("fixture-token".into()),
    )?;
    let mut journals = OutputJournals::open(
        temp.path().join("wal"),
        temp.path().join("quarantine"),
        &configs,
        1024 * 1024,
        2,
    )
    .await?;
    let (wals, mut readers): (Vec<_>, Vec<_>) = std::mem::take(&mut journals.outputs)
        .into_iter()
        .map(|(wal, reader)| (Arc::new(wal), reader))
        .unzip();
    let cache = CacheState::new(60_000, 32);
    let pipeline = PipelineRunner::new()
        .add_stage(DecodeStage::new())
        .add_stage(ValidateRawStage::new(Arc::new(routes)))
        .add_stage(TelemetryMappingStage::new())
        .add_stage(ValidateOutputStage::new(vec![
            Arc::new(InfluxEncoder),
            encoder,
        ]))
        .add_stage(CacheUpdateStage::new(cache.clone()))
        .add_stage(PersistStage::new(wals));
    let mut input = PipelineContext::new_with_metadata(
        "example/sample",
        br#"{"reading":42}"#.to_vec(),
        1_700_000_000_000,
        None,
    );
    assert_eq!(pipeline.run(&mut input).await, expected);
    for (index, reader) in readers.iter_mut().enumerate() {
        let next = tokio::time::timeout(Duration::from_millis(100), reader.next()).await;
        if expected == PipelineOutcome::OutputStored {
            let event = next??
                .context("selected journal has one durable output")?
                .event;
            assert_eq!(event.sink_target.as_deref(), Some("sample"));
            if json && index == 1 {
                assert_eq!(
                    event.payload,
                    r#"{"version":1,"route_id":"sample","device_id":"sample","measurement":"sample","timestamp_ms":1700000000000,"tags":{"device_id":"sample","house":"undefined","room":"undefined"},"fields":{"reading":{"type":"integer","value":42}},"source_topic":"example/sample"}"#
                );
            } else {
                assert_eq!(
                    event.payload,
                    "sample,device_id=sample,house=undefined,room=undefined reading=42i 1700000000000"
                );
            }
            let record = input.telemetry_record()?;
            assert_eq!(record.retained, None);
            assert!(!record.fields.contains_key("mqtt_retained"));
        } else {
            assert!(next.is_err());
            assert!(cache.snapshot_device("sample").is_none());
            assert!(!input.should_quarantine());
        }
    }
    Ok(())
}

#[tokio::test]
async fn one_source_outcome_covers_both_outputs_without_mqtt_metadata() -> Result<()> {
    run(
        Arc::new(InfluxEncoder),
        PipelineOutcome::OutputStored,
        false,
    )
    .await
}

#[tokio::test]
async fn json_output_is_prepared_once_and_persisted() -> Result<()> {
    struct CountingEncoder(Arc<AtomicUsize>);
    impl Encoder for CountingEncoder {
        fn encoded_size_upper_bound(&self, record: &TelemetryRecord) -> usize {
            JsonEventEncoder.encoded_size_upper_bound(record)
        }

        fn encode(&self, record: &TelemetryRecord, out: &mut String) -> Result<()> {
            self.0.fetch_add(1, Ordering::Relaxed);
            JsonEventEncoder.encode(record, out)
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    run(
        Arc::new(CountingEncoder(calls.clone())),
        PipelineOutcome::OutputStored,
        true,
    )
    .await?;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn bad_encoder_cannot_leave_cache_or_partially_append() -> Result<()> {
    struct BadEncoder;
    impl Encoder for BadEncoder {
        fn encoded_size_upper_bound(&self, _: &TelemetryRecord) -> usize {
            1
        }

        fn encode(&self, _: &TelemetryRecord, out: &mut String) -> Result<()> {
            out.push_str("exceeds promised size");
            Ok(())
        }
    }
    run(
        Arc::new(BadEncoder),
        PipelineOutcome::Deferred(DeferredReason::StageFailure),
        false,
    )
    .await
}

#[tokio::test]
async fn encoder_failure_cannot_leave_cache_or_partially_append() -> Result<()> {
    struct FailingEncoder;
    impl Encoder for FailingEncoder {
        fn encoded_size_upper_bound(&self, _: &TelemetryRecord) -> usize {
            32
        }

        fn encode(&self, _: &TelemetryRecord, _: &mut String) -> Result<()> {
            anyhow::bail!("serialization failed")
        }
    }
    run(
        Arc::new(FailingEncoder),
        PipelineOutcome::Deferred(DeferredReason::StageFailure),
        false,
    )
    .await
}
