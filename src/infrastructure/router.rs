use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use serde_json::Value;

use crate::calculations::CalculationRegistry;
use crate::config::routes::{DeviceIdSource, FieldType, RouteBundle, RouteConfig, TagValue};
use crate::config::sinks::{NamedSink, SinkBackend, MAX_SINKS};
use crate::infrastructure::schema::{load_schema_resources, CompiledSchema};
use crate::model::topic::MqttTopicFilter;

/// An immutable route with schemas and topic filters compiled at startup.
pub struct CompiledRoute {
    config: RouteConfig,
    outputs: Vec<CompiledOutput>,
    metric_label: Arc<str>,
    topic_filter: MqttTopicFilter,
    raw_schema: CompiledSchema,
    output_schema: Option<CompiledSchema>,
    calculations: CalculationRegistry,
}

/// A selected output resolved to a startup sink index and a literal destination.
pub struct CompiledOutput {
    sink_index: usize,
    target: Arc<str>,
}

impl CompiledOutput {
    /// Index into the configured sink list.
    pub fn sink_index(&self) -> usize {
        self.sink_index
    }

    /// Literal destination validated for the selected backend.
    pub fn target(&self) -> &str {
        &self.target
    }
}

impl CompiledRoute {
    /// Returns the output bindings compiled in route declaration order.
    pub fn outputs(&self) -> &[CompiledOutput] {
        &self.outputs
    }

    /// Returns this route's configured identifier.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.config.id
    }

    pub(crate) fn metric_label(&self) -> Arc<str> {
        Arc::clone(&self.metric_label)
    }

    /// Returns the complete validated route configuration.
    #[must_use]
    pub fn config(&self) -> &RouteConfig {
        &self.config
    }

    /// Returns the exact configured topic filter used for subscription.
    #[must_use]
    pub fn topic_filter(&self) -> &str {
        self.topic_filter.as_str()
    }

    /// Returns the optional compiled output schema.
    #[must_use]
    pub fn output_schema(&self) -> Option<&CompiledSchema> {
        self.output_schema.as_ref()
    }

    /// Returns this route's calculations resolved against its field mappings.
    #[must_use]
    pub fn calculations(&self) -> &CalculationRegistry {
        &self.calculations
    }

    /// Validates a raw payload against this route's compiled schema.
    ///
    /// # Errors
    ///
    /// Returns bounded, value-free schema diagnostics when validation fails.
    pub fn validate_raw(&self, payload: &Value) -> Result<()> {
        self.raw_schema.validate(payload)
    }
}

/// A compiled set of nonoverlapping routes and their exact broker subscriptions.
pub struct RouteSet {
    routes: Vec<Arc<CompiledRoute>>,
}

impl RouteSet {
    /// Compiles a route bundle against the configured sinks and rejects DLQ feedback.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid DLQ topic, unsupported bundle version, empty route
    /// set, invalid or overlapping filters, invalid output targets, DLQ feedback, or
    /// schema compilation failure.
    pub fn compile(mut bundle: RouteBundle, dlq_topic: &str, sinks: &[NamedSink]) -> Result<Self> {
        if bundle.version != 3 {
            bail!("named outputs require route manifest version 3 and explicit outputs");
        }
        if !(1..=MAX_SINKS).contains(&sinks.len()) {
            bail!("expected one to {MAX_SINKS} configured sinks");
        }
        for route in &mut bundle.routes {
            for key in ["house", "room"] {
                route
                    .tags
                    .entry(key.to_owned())
                    .or_insert_with(|| TagValue::Static("undefined".to_owned()));
            }
        }
        let outputs = bundle
            .routes
            .iter()
            .map(|route| {
                let bindings = &route.outputs;
                if bindings.is_empty() || bindings.len() > sinks.len() {
                    bail!(
                        "route '{}' must select one or more distinct configured outputs",
                        route.id
                    );
                }
                let mut seen = [false; MAX_SINKS];
                bindings
                    .iter()
                    .map(|binding| {
                        let index = sinks
                            .iter()
                            .position(|sink| sink.id == binding.sink)
                            .with_context(|| {
                                format!("route '{}' references an unknown output sink", route.id)
                            })?;
                        if std::mem::replace(&mut seen[index], true) {
                            bail!(
                                "route '{}' selects sink '{}' more than once",
                                route.id,
                                sinks[index].id
                            );
                        }
                        sinks[index]
                            .backend
                            .validate_binding(route, &binding.target)
                            .with_context(|| {
                                format!(
                                    "route '{}' target for sink '{}'",
                                    route.id, sinks[index].id
                                )
                            })?;
                        Ok(CompiledOutput {
                            sink_index: index,
                            target: Arc::clone(&binding.target),
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        Self::compile_routes(bundle, outputs, dlq_topic, sinks)
    }

    fn compile_routes(
        bundle: RouteBundle,
        outputs: Vec<Vec<CompiledOutput>>,
        dlq_topic: &str,
        sinks: &[NamedSink],
    ) -> Result<Self> {
        if bundle.routes.is_empty() {
            bail!("route bundle must contain at least one route");
        }

        let dlq_filter = MqttTopicFilter::new(dlq_topic).context("invalid DLQ topic")?;
        if !dlq_filter.matches(dlq_topic) {
            bail!("DLQ destination must be a concrete MQTT topic name");
        }

        let mut compiled_filters = Vec::with_capacity(bundle.routes.len());
        for route in &bundle.routes {
            route
                .validate_static()
                .with_context(|| format!("route '{}' is invalid", route.id))?;
            if compiled_filters
                .iter()
                .any(|(id, _): &(String, MqttTopicFilter)| id == &route.id)
            {
                bail!("duplicate route id '{}'", route.id);
            }
            let filter = MqttTopicFilter::new(&route.topic)
                .with_context(|| format!("route '{}' has an invalid topic filter", route.id))?;
            let device_id_segment = match &route.device_id {
                DeviceIdSource::TopicSegment(config) => Some(config.topic_segment),
                DeviceIdSource::PointerAndTopicSegment(config) => Some(config.topic_segment),
                DeviceIdSource::Fixed(_) | DeviceIdSource::Pointer(_) => None,
            };
            if device_id_segment.is_some_and(|index| !filter.has_fixed_segment(index)) {
                bail!(
                    "route '{}' device identity topic_segment must reference a fixed topic level",
                    route.id
                );
            }
            for (key, value) in &route.tags {
                if let TagValue::TopicSegment(segment) = value {
                    if !filter.has_fixed_segment(segment.topic_segment) {
                        bail!(
                            "route '{}' tag '{key}' must reference a fixed topic level",
                            route.id
                        );
                    }
                }
            }
            if filter.matches(dlq_topic) {
                bail!("route '{}' subscribes to the DLQ destination", route.id);
            }
            if let Some((other_route, _)) =
                compiled_filters
                    .iter()
                    .find(|(_, other_filter): &&(String, MqttTopicFilter)| {
                        filter.overlaps(other_filter)
                    })
            {
                bail!(
                    "routes '{}' and '{}' have overlapping topic filters",
                    other_route,
                    route.id
                );
            }
            compiled_filters.push((route.id.clone(), filter));
        }

        let schema_resources = load_schema_resources("route bundle", &bundle.schema_resources)?;
        let mut field_types = HashMap::new();
        let mut iotdb_column_types = HashMap::new();
        let routes = bundle
            .routes
            .into_iter()
            .zip(compiled_filters)
            .zip(outputs)
            .map(|((route, (_, topic_filter)), outputs)| {
                let calculations = CalculationRegistry::resolve(&route.calculations, &route.fields)
                    .with_context(|| format!("route '{}' calculations are invalid", route.id))?;
                let iotdb_output = outputs.iter().any(|output| {
                    matches!(&sinks[output.sink_index].backend, SinkBackend::Iotdb { .. })
                });
                let mut iotdb_names = std::collections::BTreeSet::new();
                if iotdb_output {
                    iotdb_names.insert("device_id".to_owned());
                    iotdb_names.extend(
                        route
                            .tags
                            .keys()
                            .chain(route.fields.keys())
                            .map(|name| name.to_ascii_lowercase()),
                    );
                }
                for (field, mapping) in &route.fields {
                    for output in &outputs {
                        match &sinks[output.sink_index].backend {
                            SinkBackend::Influx { .. } => register_field_type(
                                &mut field_types,
                                &route,
                                std::slice::from_ref(output),
                                field,
                                mapping.field_type,
                            )?,
                            SinkBackend::Iotdb { .. } => register_iotdb_column_type(
                                &mut iotdb_column_types,
                                &route,
                                std::slice::from_ref(output),
                                field,
                                IotdbColumnType::Field(mapping.field_type.into()),
                            )?,
                            SinkBackend::Mqtt { .. }
                            | SinkBackend::Redis { .. }
                            | SinkBackend::Kafka { .. } => {}
                        }
                    }
                }
                for (field, field_type) in calculations.output_field_types() {
                    if route.tags.contains_key(field) {
                        bail!("calculation output '{field}' collides with a telemetry tag");
                    }
                    if iotdb_output {
                        crate::config::routes::validate_iotdb_column(field)?;
                        if !iotdb_names.insert(field.to_ascii_lowercase()) {
                            bail!("calculation output '{field}' collides with an IoTDB column");
                        }
                    }
                    for output in &outputs {
                        match &sinks[output.sink_index].backend {
                            SinkBackend::Influx { .. } => register_field_type(
                                &mut field_types,
                                &route,
                                std::slice::from_ref(output),
                                field,
                                field_type,
                            )?,
                            SinkBackend::Iotdb { .. } => register_iotdb_column_type(
                                &mut iotdb_column_types,
                                &route,
                                std::slice::from_ref(output),
                                field,
                                IotdbColumnType::Field(field_type.into()),
                            )?,
                            SinkBackend::Mqtt { .. }
                            | SinkBackend::Redis { .. }
                            | SinkBackend::Kafka { .. } => {}
                        }
                    }
                }
                for output in &outputs {
                    if matches!(&sinks[output.sink_index].backend, SinkBackend::Iotdb { .. }) {
                        register_iotdb_column_type(
                            &mut iotdb_column_types,
                            &route,
                            std::slice::from_ref(output),
                            "device_id",
                            IotdbColumnType::Tag,
                        )?;
                        for tag in route.tags.keys() {
                            register_iotdb_column_type(
                                &mut iotdb_column_types,
                                &route,
                                std::slice::from_ref(output),
                                tag,
                                IotdbColumnType::Tag,
                            )?;
                        }
                    }
                }

                let raw_schema = CompiledSchema::compile_with_resources(
                    &route.id,
                    &route.schema,
                    &schema_resources,
                )?;
                let output_schema = route
                    .output_schema
                    .as_deref()
                    .map(|path| {
                        CompiledSchema::compile_with_resources(&route.id, path, &schema_resources)
                    })
                    .transpose()?;
                if let Some(schema) = &output_schema {
                    schema.check_location_tag_keys()?;
                }
                // metrics-exporter-prometheus 0.18.1 treats backslash pairs as already escaped.
                let metric_label = if route.id.contains('\\') {
                    Arc::from(route.id.replace('\\', "\\\\"))
                } else {
                    Arc::from(route.id.as_str())
                };
                Ok(Arc::new(CompiledRoute {
                    outputs,
                    config: route,
                    metric_label,
                    topic_filter,
                    raw_schema,
                    output_schema,
                    calculations,
                }))
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(Self { routes })
    }

    /// Selects the compiled route matching a topic, if any.
    #[must_use]
    pub fn select(&self, topic: &str) -> Option<Arc<CompiledRoute>> {
        self.routes
            .iter()
            .find(|route| route.topic_filter.matches(topic))
            .cloned()
    }

    /// Returns broker subscriptions in route order and exact configured spelling.
    #[must_use]
    pub fn subscriptions(&self) -> Vec<&str> {
        self.routes
            .iter()
            .map(|route| route.topic_filter())
            .collect()
    }

    pub(crate) fn output_targets(&self, sink_index: usize) -> impl Iterator<Item = &str> {
        self.routes.iter().flat_map(move |route| {
            route
                .outputs()
                .iter()
                .filter(move |output| output.sink_index() == sink_index)
                .map(CompiledOutput::target)
        })
    }

    /// Returns whether any active route requires this sink.
    pub fn uses_sink(&self, index: usize) -> bool {
        self.routes.iter().any(|route| {
            route
                .outputs()
                .iter()
                .any(|output| output.sink_index() == index)
        })
    }

    pub(crate) fn metric_labels(&self) -> impl Iterator<Item = Arc<str>> + '_ {
        self.routes.iter().map(|route| route.metric_label())
    }
}

type DestinationField = (usize, Arc<str>, String, String);
type IotdbDestinationColumn = (usize, String, String);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IotdbColumnType {
    Tag,
    Field(IotdbFieldType),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IotdbFieldType {
    Double,
    Int64,
    Boolean,
    String,
}

impl From<FieldType> for IotdbFieldType {
    fn from(field_type: FieldType) -> Self {
        match field_type {
            FieldType::Float => Self::Double,
            FieldType::Integer | FieldType::Unsigned => Self::Int64,
            FieldType::Boolean => Self::Boolean,
            FieldType::String => Self::String,
        }
    }
}

fn register_field_type(
    field_types: &mut HashMap<DestinationField, (FieldType, String)>,
    route: &RouteConfig,
    outputs: &[CompiledOutput],
    field: &str,
    field_type: FieldType,
) -> Result<()> {
    for output in outputs {
        let key = (
            output.sink_index,
            Arc::clone(&output.target),
            route.measurement.clone(),
            field.to_owned(),
        );
        if let Some((existing_type, existing_route)) = field_types.get(&key) {
            if *existing_type != field_type {
                bail!(
                    "routes '{}' and '{}' declare incompatible types for field '{}' in measurement '{}'",
                    existing_route,
                    route.id,
                    field,
                    route.measurement
                );
            }
        } else {
            field_types.insert(key, (field_type, route.id.clone()));
        }
    }

    Ok(())
}

fn register_iotdb_column_type(
    column_types: &mut HashMap<IotdbDestinationColumn, (IotdbColumnType, String)>,
    route: &RouteConfig,
    outputs: &[CompiledOutput],
    column: &str,
    column_type: IotdbColumnType,
) -> Result<()> {
    for output in outputs {
        let key = (
            output.sink_index,
            output.target.to_ascii_lowercase(),
            column.to_ascii_lowercase(),
        );
        if let Some((existing_type, existing_route)) = column_types.get(&key) {
            if existing_route == &route.id {
                bail!(
                    "route '{}' declares duplicate column '{}' in IoTDB table '{}'",
                    route.id,
                    column,
                    output.target
                );
            } else if *existing_type != column_type {
                bail!(
                    "routes '{}' and '{}' declare incompatible categories or types for column '{}' in IoTDB table '{}'",
                    existing_route,
                    route.id,
                    column,
                    output.target
                );
            }
        } else {
            column_types.insert(key, (column_type, route.id.clone()));
        }
    }

    Ok(())
}

#[cfg(test)]
mod configured_route_tests {
    use std::collections::BTreeMap;
    use std::fs;

    use serde_json::json;
    use tempfile::tempdir;

    use super::*;
    use crate::config::{
        routes::RouteBundle,
        sinks::{test_sink, IotdbConnectionConfig, SinkBackend},
    };
    use crate::model::messages::telemetry::{TelemetryRecord, TelemetryValue};

    const DRAFT_7: &str = "http://json-schema.org/draft-07/schema#";

    fn write_schema(path: &std::path::Path, schema: serde_json::Value) -> Result<()> {
        fs::write(path, serde_json::to_vec(&schema)?)?;
        Ok(())
    }

    fn route(id: &str, topic: &str, schema: &std::path::Path) -> serde_json::Value {
        json!({
            "id": id,
            "topic": topic,
            "schema": schema,
            "device_id": {"pointer": "/device_id", "topic_segment": 1},
            "measurement": id,
            "fields": {
                "reading": {"pointer": "/reading", "type": "string"}
            },
            "timestamp": {"source": "received_at"}
        })
    }

    fn route_with_output_schema(
        id: &str,
        topic: &str,
        schema: &std::path::Path,
        output_schema: &std::path::Path,
    ) -> serde_json::Value {
        let mut route = route(id, topic, schema);
        route["output_schema"] = json!(output_schema);
        route
    }

    fn bundle(mut routes: Vec<serde_json::Value>) -> Result<RouteBundle> {
        for route in &mut routes {
            if route.get("outputs").is_none() {
                route["outputs"] = json!([{"sink": "history", "target": "test_bucket"}]);
            }
        }
        Ok(serde_json::from_value(json!({
            "version": 3,
            "routes": routes,
            "schema_resources": {}
        }))?)
    }

    fn iotdb_test_sink() -> Result<NamedSink> {
        Ok(NamedSink {
            id: "history".to_owned(),
            wal_max_bytes: 8 * 1024 * 1024,
            backend: SinkBackend::Iotdb {
                connection: IotdbConnectionConfig {
                    url: reqwest::Url::parse("http://iotdb.example:18080")?,
                    database: "telemetry".to_owned(),
                    tls_ca_path: None,
                    username: None,
                    password: None,
                },
            },
        })
    }

    #[test]
    fn test_configured_route_set_selects_compiled_routes_and_exact_subscriptions() -> Result<()> {
        let directory = tempdir()?;
        let sensor_schema_path = directory.path().join("sensor.json");
        let status_schema_path = directory.path().join("status.json");
        let identity_schema_path = directory.path().join("identity.json");
        let output_schema_path = directory.path().join("output.json");
        write_schema(
            &sensor_schema_path,
            json!({
                "$schema": DRAFT_7,
                "$ref": "https://schemas.test/identity"
            }),
        )?;
        write_schema(
            &status_schema_path,
            json!({
                "$schema": DRAFT_7,
                "type": "object",
                "required": ["device_id"],
                "properties": {
                    "time_iso": {"type": "string", "format": "date-time"}
                }
            }),
        )?;
        write_schema(
            &identity_schema_path,
            json!({
                "$schema": DRAFT_7,
                "$id": "https://schemas.test/identity",
                "type": "object",
                "required": ["device_id"],
                "properties": {
                    "time_iso": {"type": "string", "format": "date-time"}
                }
            }),
        )?;
        write_schema(
            &output_schema_path,
            json!({"$schema": DRAFT_7, "type": "object", "required": ["temp_c"]}),
        )?;

        let sensor_filter = "smarthome/+/sensor";
        let status_filter = "smarthome/+/status";
        let mut route_bundle = bundle(vec![
            route_with_output_schema(
                "sensor",
                sensor_filter,
                &sensor_schema_path,
                &output_schema_path,
            ),
            route("status", status_filter, &status_schema_path),
        ])?;
        route_bundle.schema_resources.insert(
            "https://schemas.test/identity".to_owned(),
            identity_schema_path.clone(),
        );
        let routes = RouteSet::compile(route_bundle, "smarthome/dlq", &[test_sink()])?;

        fs::remove_file(sensor_schema_path)?;
        fs::remove_file(status_schema_path)?;
        fs::remove_file(identity_schema_path)?;
        fs::remove_file(output_schema_path)?;

        let sensor = routes
            .select("smarthome/lab/sensor")
            .context("sensor route should match")?;
        let status = routes
            .select("smarthome/lab/status")
            .context("status route should match")?;
        assert_eq!(sensor.id(), "sensor");
        assert_eq!(status.id(), "status");
        assert!(routes.select("smarthome/lab/other").is_none());
        assert_eq!(routes.subscriptions(), [sensor_filter, status_filter]);
        sensor.validate_raw(&json!({
            "device_id": "lab",
            "time_iso": "2026-11-01T00:00:00Z"
        }))?;
        assert!(sensor
            .validate_raw(&json!({
                "device_id": "lab",
                "time_iso": "not-a-date"
            }))
            .is_err());
        assert!(status.output_schema().is_none());
        let output_schema = sensor
            .output_schema()
            .context("sensor output schema should be compiled")?;
        output_schema.validate(&json!({"temp_c": 20.0}))?;
        assert!(output_schema.validate(&json!({})).is_err());
        Ok(())
    }

    #[test]
    fn test_configured_route_retains_mapping_and_resolved_calculations() -> Result<()> {
        let directory = tempdir()?;
        let schema_path = directory.path().join("route.json");
        write_schema(&schema_path, json!({"$schema": DRAFT_7, "type": "object"}))?;

        let mut configured = route("sensor", "home/+/sensor", &schema_path);
        configured["fields"] = json!({
            "temp_c": {"pointer": "/temp_c", "type": "float"},
            "rel_hum_perc": {"pointer": "/rel_hum_perc", "type": "float"}
        });
        configured["calculations"] = json!(["dew_point"]);
        let routes = RouteSet::compile(bundle(vec![configured])?, "home/dlq", &[test_sink()])?;
        let compiled = routes
            .select("home/lab/sensor")
            .context("configured route should match")?;

        assert_eq!(compiled.config().measurement, "sensor");
        assert_eq!(compiled.config().fields.len(), 2);

        let record = TelemetryRecord {
            route_id: "sensor".to_owned(),
            device_id: "lab".to_owned(),
            measurement: "sensor".to_owned(),
            timestamp_ms: 1_700_000_000_000,
            tags: BTreeMap::from([("device_id".to_owned(), "lab".to_owned())]),
            fields: BTreeMap::from([
                ("temp_c".to_owned(), TelemetryValue::Float(21.0)),
                ("rel_hum_perc".to_owned(), TelemetryValue::Float(45.0)),
            ]),
            source_topic: "home/lab/sensor".to_owned(),
            retained: Some(false),
        };
        let calculated = compiled.calculations().apply(record)?;

        assert!(calculated.fields.contains_key("dew_point_c"));
        Ok(())
    }

    #[test]
    fn test_configured_route_set_rejects_cross_route_field_type_conflicts() -> Result<()> {
        let directory = tempdir()?;
        let schema_path = directory.path().join("route.json");
        write_schema(&schema_path, json!({"$schema": DRAFT_7, "type": "object"}))?;

        let mut calculated = route("calculated", "home/+/sensor", &schema_path);
        calculated["measurement"] = json!("shared_measurement");
        calculated["fields"] = json!({
            "temp_c": {"pointer": "/temp_c", "type": "float"},
            "rel_hum_perc": {"pointer": "/rel_hum_perc", "type": "float"}
        });
        calculated["calculations"] = json!(["dew_point"]);

        let mut mapped = route("mapped", "home/+/status", &schema_path);
        mapped["measurement"] = json!("shared_measurement");
        mapped["fields"] = json!({
            "dew_point_c": {"pointer": "/dew_point_c", "type": "integer"}
        });

        let mut independent = mapped.clone();
        independent["outputs"] = json!([{"sink": "history", "target": "independent-bucket"}]);
        assert!(
            RouteSet::compile(
                bundle(vec![calculated.clone(), independent])?,
                "home/dlq",
                &[test_sink()],
            )
            .is_ok(),
            "field types may differ in independent buckets"
        );

        let error = match RouteSet::compile(
            bundle(vec![calculated, mapped])?,
            "home/dlq",
            &[test_sink()],
        ) {
            Ok(_) => anyhow::bail!("conflicting field types must fail compilation"),
            Err(error) => error,
        };
        let message = format!("{error:#}");

        assert!(message.contains("dew_point_c"));
        assert!(message.contains("calculated"));
        assert!(message.contains("mapped"));
        Ok(())
    }

    #[test]
    fn iotdb_schema_treats_signed_and_unsigned_integer_fields_as_int64() -> Result<()> {
        let directory = tempdir()?;
        let schema_path = directory.path().join("route.json");
        write_schema(&schema_path, json!({"$schema": DRAFT_7, "type": "object"}))?;

        let mut signed = route("signed", "home/+/signed", &schema_path);
        signed["fields"] = json!({"value": {"pointer": "/value", "type": "integer"}});
        let mut unsigned = route("unsigned", "home/+/unsigned", &schema_path);
        unsigned["fields"] = json!({"value": {"pointer": "/value", "type": "unsigned"}});

        let result = RouteSet::compile(
            bundle(vec![signed, unsigned])?,
            "home/dlq",
            &[iotdb_test_sink()?],
        );

        assert!(
            result.is_ok(),
            "both source integer types map to IoTDB INT64: {:?}",
            result.as_ref().err()
        );
        Ok(())
    }

    #[test]
    fn iotdb_rejects_case_insensitive_cross_route_schema_conflicts() -> Result<()> {
        let schema = std::path::Path::new("config")
            .join("schemas")
            .join("aqara")
            .join("aqara-p100.schema.json");
        for (table_a, table_b, column_a, column_b, second_type) in [
            ("Devices", "devices", "reading", "reading", "integer"),
            ("devices", "devices", "reading", "Reading", "integer"),
            ("Devices", "devices", "reading", "Reading", "integer"),
        ] {
            let mut first = route("first", "home/+/first", &schema);
            first["outputs"] = json!([{"sink":"history", "target":table_a}]);
            first["fields"] = json!({column_a: {"pointer":"/value", "type":"string"}});
            let mut second = route("second", "home/+/second", &schema);
            second["outputs"] = json!([{"sink":"history", "target":table_b}]);
            second["fields"] = json!({column_b: {"pointer":"/value", "type":second_type}});
            let error = RouteSet::compile(
                bundle(vec![first, second])?,
                "home/dlq",
                &[iotdb_test_sink()?],
            );
            assert!(
                error.is_err(),
                "must reject conflict {table_a}.{column_a} and {table_b}.{column_b}"
            );
        }
        let mut first = route("first", "home/+/first", &schema);
        first["outputs"] = json!([{"sink":"history", "target":"Devices"}]);
        first["tags"] = json!({"Reading":"fixed"});
        first["fields"] = json!({"other":{"pointer":"/other", "type":"string"}});
        let mut second = route("second", "home/+/second", &schema);
        second["outputs"] = json!([{"sink":"history", "target":"devices"}]);
        second["fields"] = json!({"reading":{"pointer":"/value", "type":"string"}});
        assert!(RouteSet::compile(
            bundle(vec![first, second])?,
            "home/dlq",
            &[iotdb_test_sink()?]
        )
        .is_err());
        let mut first = route("first", "home/+/first", &schema);
        first["outputs"] = json!([{"sink":"history", "target":"Devices"}]);
        let mut compatible = route("compatible", "home/+/compatible", &schema);
        compatible["outputs"] = json!([{"sink":"history", "target":"devices"}]);
        compatible["fields"] = json!({"READING":{"pointer":"/value", "type":"string"}});
        let mut independent = route("independent", "home/+/independent", &schema);
        independent["outputs"] = json!([{"sink":"history", "target":"other"}]);
        independent["fields"] = json!({"READING":{"pointer":"/value", "type":"integer"}});
        assert!(RouteSet::compile(
            bundle(vec![first, compatible, independent])?,
            "home/dlq",
            &[iotdb_test_sink()?]
        )
        .is_ok());
        Ok(())
    }

    #[test]
    fn iotdb_rejects_case_insensitive_duplicate_and_reserved_columns_at_startup() -> Result<()> {
        let schema = std::path::Path::new("config")
            .join("schemas")
            .join("aqara")
            .join("aqara-p100.schema.json");
        for (tags, fields) in [
            (
                json!({"Time":"x"}),
                json!({"value":{"pointer":"/value","type":"string"}}),
            ),
            (
                json!({}),
                json!({"TIME":{"pointer":"/value","type":"string"}}),
            ),
            (
                json!({"Device_ID":"x"}),
                json!({"value":{"pointer":"/value","type":"string"}}),
            ),
            (
                json!({}),
                json!({"DEVICE_ID":{"pointer":"/value","type":"string"}}),
            ),
            (
                json!({"Reading":"x"}),
                json!({"reading":{"pointer":"/value","type":"string"}}),
            ),
            (
                json!({}),
                json!({"reading":{"pointer":"/value","type":"string"}, "Reading":{"pointer":"/value","type":"string"}}),
            ),
            (
                json!({"House":"x"}),
                json!({"value":{"pointer":"/value","type":"string"}}),
            ),
        ] {
            let mut configured = route("sensor", "home/+/sensor", &schema);
            configured["tags"] = tags.clone();
            configured["fields"] = fields.clone();
            let result =
                RouteSet::compile(bundle(vec![configured])?, "home/dlq", &[iotdb_test_sink()?]);
            assert!(result.is_err(), "accepted tags {tags} and fields {fields}");
        }
        Ok(())
    }

    #[test]
    fn iotdb_rejects_case_insensitive_calculated_column_collision() -> Result<()> {
        let schema = std::path::Path::new("config")
            .join("schemas")
            .join("aqara")
            .join("aqara-p100.schema.json");
        let mut configured = route("sensor", "home/+/sensor", &schema);
        configured["fields"] = json!({
            "temp_c": {"pointer":"/temp_c","type":"float"},
            "rel_hum_perc": {"pointer":"/rel_hum_perc","type":"float"},
            "DEW_POINT_C": {"pointer":"/other","type":"float"}
        });
        configured["calculations"] = json!(["dew_point"]);
        assert!(RouteSet::compile(
            bundle(vec![configured.clone()])?,
            "home/dlq",
            &[iotdb_test_sink()?]
        )
        .is_err());
        let mut previous = route("previous", "home/+/previous", &schema);
        previous["fields"] = json!({"dew_point_c":{"pointer":"/value","type":"float"}});
        assert!(RouteSet::compile(
            bundle(vec![previous, configured])?,
            "home/dlq",
            &[iotdb_test_sink()?]
        )
        .is_err());
        Ok(())
    }

    #[test]
    fn test_configured_route_set_rejects_tag_and_calculated_field_collision() -> Result<()> {
        let directory = tempdir()?;
        let schema_path = directory.path().join("route.json");
        write_schema(&schema_path, json!({"$schema": DRAFT_7, "type": "object"}))?;

        let mut configured = route("sensor", "home/+/sensor", &schema_path);
        configured["tags"] = json!({"dew_point_c": "fixed"});
        configured["fields"] = json!({
            "temp_c": {"pointer": "/temp_c", "type": "float"},
            "rel_hum_perc": {"pointer": "/rel_hum_perc", "type": "float"}
        });
        configured["calculations"] = json!(["dew_point"]);

        assert!(RouteSet::compile(bundle(vec![configured])?, "home/dlq", &[test_sink()]).is_err());
        Ok(())
    }

    #[test]
    fn test_configured_route_set_rejects_duplicate_route_ids() -> Result<()> {
        let directory = tempdir()?;
        let schema_path = directory.path().join("route.json");
        write_schema(&schema_path, json!({"$schema": DRAFT_7, "type": "object"}))?;
        let routes = bundle(vec![
            route("duplicate", "home/+/sensor", &schema_path),
            route("duplicate", "home/+/status", &schema_path),
        ])?;

        assert!(RouteSet::compile(routes, "home/dlq", &[test_sink()]).is_err());
        Ok(())
    }

    #[test]
    fn test_configured_route_rejects_device_identity_from_multi_level_wildcard() -> Result<()> {
        let directory = tempdir()?;
        let schema_path = directory.path().join("route.json");
        write_schema(&schema_path, json!({"$schema": DRAFT_7, "type": "object"}))?;

        let variable_suffix = bundle(vec![route("suffix", "example/#", &schema_path)])?;
        assert!(RouteSet::compile(variable_suffix, "dlq/topic", &[test_sink()]).is_err());

        for topic in ["example/+/#", "example/+"] {
            let mut configured = route("bad-tag", topic, &schema_path);
            configured["tags"] = json!({"house": {"topic_segment": 2}});
            assert!(
                RouteSet::compile(bundle(vec![configured])?, "other/dlq", &[test_sink()]).is_err()
            );
        }

        let fixed_segment = bundle(vec![route("fixed", "example/+/status/#", &schema_path)])?;
        assert!(RouteSet::compile(fixed_segment, "other/dlq", &[test_sink()]).is_ok());
        Ok(())
    }

    #[test]
    fn test_configured_route_set_rejects_overlaps_and_dlq_feedback() -> Result<()> {
        let directory = tempdir()?;
        let schema_path = directory.path().join("route.json");
        write_schema(&schema_path, json!({"$schema": DRAFT_7, "type": "object"}))?;

        let overlap = bundle(vec![
            route("wildcard", "home/+", &schema_path),
            route("literal", "home/lab", &schema_path),
        ])?;
        assert!(RouteSet::compile(overlap, "home/dlq", &[test_sink()]).is_err());

        let feedback = bundle(vec![route("all-home", "home/#", &schema_path)])?;
        assert!(RouteSet::compile(feedback, "home/dlq", &[test_sink()]).is_err());

        let wildcard_dlq = bundle(vec![route("sensor", "home/sensor", &schema_path)])?;
        assert!(RouteSet::compile(wildcard_dlq, "home/+", &[test_sink()]).is_err());
        Ok(())
    }
}
