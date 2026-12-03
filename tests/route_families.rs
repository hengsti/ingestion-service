mod common;

use std::sync::Arc;

use anyhow::{Context, Result};
use serde_json::json;
use smarthome_ingest::{
    config::routes,
    pipeline::{context::PipelineContext, outcome::PipelineOutcome},
};

#[tokio::test]
async fn shared_family_bindings_keep_explicit_targets_and_mapping_policies() -> Result<()> {
    let routes = Arc::new(common::compile_routes(
        routes::load("config/examples/families/routes.json")?,
        "example/dlq",
    )?);
    assert_eq!(
        routes.subscriptions(),
        [
            "example/climate-a/+",
            "example/climate-b/+",
            "example/health/+"
        ]
    );
    let (pipeline, mut sub, cache, _wal) = common::build_pipeline_with_routes(routes).await;
    for (index, (topic, target, payload, expected_time)) in [
        (
            "example/climate-a/unit-a",
            "example-sensors",
            json!({"temp_c":22.5,"rel_hum_perc":45,"time_ms":1700000000000i64,"time_valid":true}),
            1700000000000i64,
        ),
        (
            "example/climate-b/unit-b",
            "example-metrics",
            json!({"temp_c":22.5,"rel_hum_perc":45,"time_ms":0,"time_valid":false}),
            1700000000456i64,
        ),
        (
            "example/health/unit-c",
            "example-metrics",
            json!({"code":-2}),
            1700000000456i64,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut context = PipelineContext::new_with_metadata(
            topic,
            serde_json::to_vec(&payload)?,
            1700000000456,
            false,
        );
        context.set_receive_sequence(index as u64 + 1);
        assert_eq!(
            pipeline.run(&mut context).await,
            PipelineOutcome::OutputStored,
            "{:?}",
            context.rejection_reason()
        );
        let event = common::recv_event(&mut sub, 1000).await.context("output")?;
        assert_eq!(event.sink_target.as_deref(), Some(target));
        let record = context.telemetry_record()?;
        assert_eq!(record.timestamp_ms, expected_time);
        if index < 2 {
            let fields = serde_json::to_value(&record.fields)?;
            assert_eq!(fields["site_label"], "unassigned");
            assert!(fields.get("sensor_label").is_none());
            assert!(fields["dew_point_c"].is_number());
            assert!(cache.snapshot_device(&record.device_id).is_some());
        } else {
            assert!(cache.snapshot_device(&record.device_id).is_none());
        }
    }
    Ok(())
}
