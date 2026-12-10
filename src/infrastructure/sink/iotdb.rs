use std::collections::BTreeSet;
use std::future::Future;
use std::io::{self, Write};
use std::pin::Pin;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use reqwest::{Client, StatusCode};
use secrecy::{ExposeSecret, SecretString};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;

use crate::config::sinks::{validate_iotdb_target, validate_iotdb_url, IotdbConnectionConfig};
use crate::infrastructure::sink::{Encoder, Sink, SinkError};
use crate::infrastructure::wal::types::WalEvent;
use crate::model::messages::telemetry::{TelemetryRecord, TelemetryValue};

/// Encodes typed telemetry for later conversion into IoTDB tablet requests.
pub struct IotdbEncoder;

impl Encoder for IotdbEncoder {
    fn validate(&self, record: &TelemetryRecord) -> Result<()> {
        validate_columns(record)?;
        validate_values(record)
    }

    fn validate_compiled_route(&self, record: &TelemetryRecord) -> Result<()> {
        validate_values(record)
    }

    fn validate_output(&self, target: &str, bound: usize) -> Result<()> {
        validate_iotdb_target(target)?;
        if bound > MAX_TABLET_INPUT_BYTES {
            bail!("IoTDB encoded event exceeds the tablet input limit");
        }
        Ok(())
    }

    fn encoded_size_upper_bound(&self, record: &TelemetryRecord) -> usize {
        let mut size = 128usize;
        for (key, value) in &record.tags {
            size = size
                .saturating_add(80)
                .saturating_add(escaped_size(key))
                .saturating_add(escaped_size(value));
        }
        for (key, value) in &record.fields {
            size = size.saturating_add(110).saturating_add(escaped_size(key));
            if let TelemetryValue::String(value) = value {
                size = size.saturating_add(escaped_size(value));
            }
        }
        size
    }

    fn encode(&self, record: &TelemetryRecord, out: &mut String) -> Result<()> {
        self.validate(record)?;
        serde_json::to_writer(
            StringWriter(out),
            &PreparedRow {
                version: 1,
                timestamp_ms: record.timestamp_ms,
                columns: PreparedColumns(record),
                values: PreparedValues(record),
            },
        )?;
        Ok(())
    }

    fn encode_output(
        &self,
        record: &TelemetryRecord,
        target: &str,
        out: &mut String,
    ) -> Result<()> {
        self.validate_output(target, self.encoded_size_upper_bound(record))?;
        self.encode(record, out)
    }
}

fn validate_columns(record: &TelemetryRecord) -> Result<()> {
    let mut names = BTreeSet::new();
    for key in record.tags.keys().chain(record.fields.keys()) {
        validate_column(key)?;
        if !names.insert(key.to_ascii_lowercase()) {
            bail!("duplicate IoTDB column");
        }
    }
    Ok(())
}

fn validate_values(record: &TelemetryRecord) -> Result<()> {
    if record.fields.is_empty() {
        bail!("IoTDB row must contain a field");
    }
    if record
        .fields
        .values()
        .any(|value| matches!(value, TelemetryValue::Unsigned(number) if *number > i64::MAX as u64))
    {
        bail!("unsigned field exceeds IoTDB INT64");
    }
    if record
        .fields
        .values()
        .any(|value| matches!(value, TelemetryValue::Float(number) if !number.is_finite()))
    {
        bail!("IoTDB float must be finite");
    }
    Ok(())
}

const MAX_TABLET_ROWS: usize = 128;
const MAX_TABLET_INPUT_BYTES: usize = 1024 * 1024;
const MAX_TABLET_BODY_BYTES: usize = 4 * 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 16 * 1024;

fn validate_column(name: &str) -> Result<()> {
    crate::config::routes::validate_iotdb_column(name)
}

fn escaped_size(value: &str) -> usize {
    value.bytes().fold(0usize, |size, byte| {
        size.saturating_add(match byte {
            b'"' | b'\\' | b'\x08' | b'\t' | b'\n' | b'\x0c' | b'\r' => 2,
            0..=31 => 6,
            _ => 1,
        })
    })
}

struct StringWriter<'a>(&'a mut String);

impl Write for StringWriter<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let text = std::str::from_utf8(data)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        self.0.push_str(text);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Category {
    Tag,
    Field,
}

impl Category {
    fn as_str(self) -> &'static str {
        match self {
            Self::Tag => "TAG",
            Self::Field => "FIELD",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum DataType {
    String,
    Boolean,
    Int64,
    Double,
}

impl DataType {
    fn as_str(self) -> &'static str {
        match self {
            Self::String => "STRING",
            Self::Boolean => "BOOLEAN",
            Self::Int64 => "INT64",
            Self::Double => "DOUBLE",
        }
    }
}

#[derive(Serialize)]
struct PreparedRow<'a> {
    version: u8,
    timestamp_ms: i64,
    columns: PreparedColumns<'a>,
    values: PreparedValues<'a>,
}

#[derive(Serialize)]
struct PreparedColumn<'a> {
    name: &'a str,
    category: Category,
    data_type: DataType,
}

struct PreparedColumns<'a>(&'a TelemetryRecord);

impl Serialize for PreparedColumns<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let record = self.0;
        let mut seq = serializer.serialize_seq(Some(record.tags.len() + record.fields.len()))?;
        for name in record.tags.keys() {
            seq.serialize_element(&PreparedColumn {
                name,
                category: Category::Tag,
                data_type: DataType::String,
            })?;
        }
        for (name, value) in &record.fields {
            let data_type = match value {
                TelemetryValue::Float(_) => DataType::Double,
                TelemetryValue::Integer(_) | TelemetryValue::Unsigned(_) => DataType::Int64,
                TelemetryValue::Boolean(_) => DataType::Boolean,
                TelemetryValue::String(_) => DataType::String,
            };
            seq.serialize_element(&PreparedColumn {
                name,
                category: Category::Field,
                data_type,
            })?;
        }
        seq.end()
    }
}

struct PreparedValues<'a>(&'a TelemetryRecord);

impl Serialize for PreparedValues<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let record = self.0;
        let mut seq = serializer.serialize_seq(Some(record.tags.len() + record.fields.len()))?;
        for value in record.tags.values() {
            seq.serialize_element(value)?;
        }
        for value in record.fields.values() {
            seq.serialize_element(value)?;
        }
        seq.end()
    }
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Column {
    name: String,
    category: Category,
    data_type: DataType,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TabletRow {
    version: u8,
    timestamp_ms: i64,
    columns: Vec<Column>,
    values: Vec<Value>,
}

fn decode_row(payload: &str) -> Result<TabletRow> {
    if payload.len() > MAX_TABLET_INPUT_BYTES {
        bail!("IoTDB WAL payload exceeds the tablet input limit");
    }
    let row: TabletRow = serde_json::from_str(payload).context("invalid IoTDB WAL payload")?;
    if row.version != 1 || row.columns.len() != row.values.len() || row.columns.is_empty() {
        bail!("unsupported or empty IoTDB WAL payload");
    }
    let mut names = BTreeSet::new();
    let mut has_field = false;
    for (column, value) in row.columns.iter().zip(&row.values) {
        validate_column(&column.name)?;
        if !names.insert(column.name.to_ascii_lowercase()) {
            bail!("duplicate IoTDB column");
        }
        if column.category == Category::Field {
            has_field = true;
        } else if column.data_type != DataType::String {
            bail!("IoTDB TAG must be STRING");
        }
        let valid = match column.data_type {
            DataType::String => value.is_string(),
            DataType::Boolean => value.is_boolean(),
            DataType::Int64 => value.as_i64().is_some(),
            DataType::Double => value.as_number().is_some_and(|number| {
                number.is_f64() && number.as_f64().is_some_and(f64::is_finite)
            }),
        };
        if !valid {
            bail!("invalid typed IoTDB WAL value");
        }
    }
    if !has_field {
        bail!("IoTDB WAL row must contain a field");
    }
    Ok(row)
}

struct BoundedBody(Vec<u8>);

impl Write for BoundedBody {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() > MAX_TABLET_BODY_BYTES.saturating_sub(self.0.len()) {
            return Err(io::Error::other("IoTDB tablet body exceeds limit"));
        }
        self.0.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Serialize)]
struct Tablet<'a> {
    database: &'a str,
    table: &'a str,
    column_names: Vec<&'a str>,
    column_categories: Vec<&'static str>,
    data_types: Vec<&'static str>,
    timestamps: Vec<i64>,
    values: Vec<&'a [Value]>,
}

fn build_tablet(database: &str, table: &str, rows: &[TabletRow]) -> Result<Vec<u8>> {
    let first = rows.first().context("empty IoTDB tablet")?;
    if rows.len() > MAX_TABLET_ROWS || rows.iter().any(|row| row.columns != first.columns) {
        bail!("incompatible IoTDB tablet rows");
    }
    let tablet = Tablet {
        database,
        table,
        column_names: first
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect(),
        column_categories: first
            .columns
            .iter()
            .map(|column| column.category.as_str())
            .collect(),
        data_types: first
            .columns
            .iter()
            .map(|column| column.data_type.as_str())
            .collect(),
        timestamps: rows.iter().map(|row| row.timestamp_ms).collect(),
        values: rows.iter().map(|row| row.values.as_slice()).collect(),
    };
    let mut body = BoundedBody(Vec::new());
    serde_json::to_writer(&mut body, &tablet).context("cannot serialize bounded IoTDB tablet")?;
    Ok(body.0)
}

#[derive(Deserialize)]
struct ResponseStatus {
    code: i64,
}

fn classify_response(status: StatusCode, body: &[u8]) -> Result<(), SinkError> {
    if !status.is_success() {
        let error = anyhow!("IoTDB HTTP status {status}");
        return Err(
            if status == StatusCode::REQUEST_TIMEOUT
                || status == StatusCode::TOO_MANY_REQUESTS
                || status.is_server_error()
            {
                SinkError::Retryable(error)
            } else {
                SinkError::Permanent(error)
            },
        );
    }
    let response: ResponseStatus = serde_json::from_slice(body)
        .map_err(|_| SinkError::Permanent(anyhow!("invalid IoTDB response")))?;
    if response.code == 200 {
        return Ok(());
    }
    let error = anyhow!("IoTDB response code {}", response.code);
    Err(match response.code {
        305 | 306 | 400 | 602 | 606 | 709 | 712 | 713 | 904 | 905 | 906 | 1008 => {
            SinkError::Retryable(error)
        }
        _ => SinkError::Permanent(error),
    })
}

/// Sends typed WAL events to the IoTDB table-model REST interface.
pub struct IotdbSink {
    client: Client,
    url: reqwest::Url,
    database: String,
    credentials: Option<(SecretString, SecretString)>,
}

impl IotdbSink {
    /// Builds a reusable HTTP client for the configured IoTDB database.
    ///
    /// # Errors
    /// Returns an error for invalid configuration or failure to construct the client.
    pub fn new(connection: &IotdbConnectionConfig) -> Result<Self> {
        let credentials = match (&connection.username, &connection.password) {
            (None, None) => None,
            (Some(username), Some(password)) => Some((username.clone(), password.clone())),
            _ => bail!("IoTDB username and password must be configured together"),
        };
        validate_iotdb_url(
            &connection.url,
            credentials.is_some(),
            connection.tls_ca_path.is_some(),
        )?;
        crate::config::routes::validate_iotdb_identifier(&connection.database, "IoTDB database")?;
        let mut client = Client::builder()
            .timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none());
        if let Some(path) = &connection.tls_ca_path {
            let pem = std::fs::read(path).context("cannot read IoTDB TLS CA certificate")?;
            let certificate =
                reqwest::Certificate::from_pem(&pem).context("invalid IoTDB TLS CA certificate")?;
            client = client.add_root_certificate(certificate);
        }
        let client = client.build().context("cannot build IoTDB HTTP client")?;
        Ok(Self {
            client,
            url: connection.url.join("/rest/table/v1/insertTablet")?,
            database: connection.database.clone(),
            credentials,
        })
    }

    async fn send_tablet(&self, target: &str, rows: &[TabletRow]) -> Result<(), SinkError> {
        let body = build_tablet(&self.database, target, rows).map_err(SinkError::Permanent)?;
        let mut request = self
            .client
            .post(self.url.clone())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
        if let Some((username, password)) = &self.credentials {
            request = request.basic_auth(username.expose_secret(), Some(password.expose_secret()));
        }
        let mut response = request.send().await.map_err(|error| {
            SinkError::Retryable(anyhow!("IoTDB request failed: {:?}", error.without_url()))
        })?;
        let status = response.status();
        if !status.is_success() {
            return classify_response(status, &[]);
        }
        if response
            .content_length()
            .is_some_and(|len| len > MAX_RESPONSE_BYTES as u64)
        {
            return Err(SinkError::Permanent(anyhow!(
                "IoTDB response exceeds limit"
            )));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|error| {
            SinkError::Retryable(anyhow!(
                "IoTDB response read failed: {}",
                error.without_url()
            ))
        })? {
            if chunk.len() > MAX_RESPONSE_BYTES.saturating_sub(bytes.len()) {
                return Err(SinkError::Permanent(anyhow!(
                    "IoTDB response exceeds limit"
                )));
            }
            bytes.extend_from_slice(&chunk);
        }
        classify_response(status, &bytes)
    }
}

impl Sink for IotdbSink {
    fn write<'a>(
        &'a self,
        batch: &'a [WalEvent],
    ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
        Box::pin(async move {
            let Some(first) = batch.first() else {
                return Ok(());
            };
            let target = first.sink_target.as_deref().ok_or_else(|| {
                SinkError::Permanent(anyhow!("IoTDB WAL event is missing its table"))
            })?;
            validate_iotdb_target(target).map_err(SinkError::Permanent)?;
            if batch
                .iter()
                .any(|event| event.sink_target.as_deref() != Some(target))
            {
                return Err(SinkError::Permanent(anyhow!("mixed IoTDB table targets")));
            }

            let mut rows: Vec<TabletRow> = Vec::new();
            let mut input_bytes = 0usize;
            for event in batch {
                let row = decode_row(&event.payload).map_err(SinkError::Permanent)?;
                if !rows.is_empty()
                    && (rows.len() == MAX_TABLET_ROWS
                        || event.payload.len() > MAX_TABLET_INPUT_BYTES - input_bytes
                        || row.columns != rows[0].columns)
                {
                    self.send_tablet(target, &rows).await?;
                    rows.clear();
                    input_bytes = 0;
                }
                input_bytes += event.payload.len();
                rows.push(row);
            }
            if !rows.is_empty() {
                self.send_tablet(target, &rows).await?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use super::{build_tablet, classify_response, decode_row, IotdbEncoder, IotdbSink};
    use crate::config::sinks::IotdbConnectionConfig;
    use crate::infrastructure::sink::{Encoder, Sink, SinkError};
    use crate::infrastructure::wal::types::WalEvent;
    use crate::model::messages::telemetry::{TelemetryRecord, TelemetryValue};
    use axum::{body::Bytes, extract::State, http::HeaderMap, routing::post, Router};

    #[test]
    fn successful_http_response_with_iotdb_error_is_not_success() {
        assert!(matches!(
            classify_response(reqwest::StatusCode::OK, br#"{"code":303}"#),
            Err(SinkError::Permanent(_))
        ));
    }

    #[test]
    fn response_classification_distinguishes_http_and_iotdb_errors() {
        assert!(classify_response(reqwest::StatusCode::OK, br#"{"code":200}"#).is_ok());
        assert!(matches!(
            classify_response(reqwest::StatusCode::OK, br#"{"code":602}"#),
            Err(SinkError::Retryable(_))
        ));
        assert!(matches!(
            classify_response(reqwest::StatusCode::OK, br#"{"code":500}"#),
            Err(SinkError::Permanent(_))
        ));
        assert!(matches!(
            classify_response(reqwest::StatusCode::TOO_MANY_REQUESTS, b""),
            Err(SinkError::Retryable(_))
        ));
        assert!(matches!(
            classify_response(reqwest::StatusCode::SERVICE_UNAVAILABLE, b""),
            Err(SinkError::Retryable(_))
        ));
        assert!(matches!(
            classify_response(reqwest::StatusCode::UNAUTHORIZED, b""),
            Err(SinkError::Permanent(_))
        ));
        assert!(matches!(
            classify_response(reqwest::StatusCode::OK, b"not-json"),
            Err(SinkError::Permanent(_))
        ));
        assert!(matches!(
            classify_response(reqwest::StatusCode::OK, br#"{}"#),
            Err(SinkError::Permanent(_))
        ));
    }

    type Captured = Arc<Mutex<Vec<(HeaderMap, Vec<u8>)>>>;
    type ServerState = (Captured, reqwest::StatusCode, String);

    async fn receive_tablet(
        State((captured, status, response)): State<ServerState>,
        headers: HeaderMap,
        body: Bytes,
    ) -> (reqwest::StatusCode, String) {
        captured.lock().unwrap().push((headers, body.to_vec()));
        (status, response)
    }

    async fn server() -> (String, Captured, tokio::task::JoinHandle<()>) {
        server_with_response(reqwest::StatusCode::OK, r#"{"code":200}"#.into()).await
    }

    async fn server_with_response(
        status: reqwest::StatusCode,
        response: String,
    ) -> (String, Captured, tokio::task::JoinHandle<()>) {
        let captured = Captured::default();
        let app = Router::new()
            .route("/rest/table/v1/insertTablet", post(receive_tablet))
            .with_state((captured.clone(), status, response));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{address}"), captured, task)
    }

    fn connection(url: &str, with_auth: bool) -> IotdbConnectionConfig {
        IotdbConnectionConfig {
            url: url.parse().unwrap(),
            database: "home".into(),
            tls_ca_path: None,
            username: with_auth.then(|| "user".to_owned().into()),
            password: with_auth.then(|| "password".to_owned().into()),
        }
    }

    #[test]
    fn test_iotdb_rejects_http_with_authentication_or_custom_ca() {
        assert!(IotdbSink::new(&connection("http://iotdb.example:18080", true)).is_err());

        let mut connection = connection("http://iotdb.example:18080", false);
        connection.tls_ca_path = Some("ca.pem".into());
        assert!(IotdbSink::new(&connection).is_err());
    }

    #[tokio::test]
    async fn sends_bounded_tablets_with_basic_auth_and_saved_target() {
        let (url, captured, server) = server().await;
        let sink = IotdbSink::new(&connection(&url, false)).unwrap();
        let record = sample_record();
        let batch = vec![event(&record); super::MAX_TABLET_ROWS + 1];

        sink.write(&batch).await.unwrap();

        let requests = captured.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for (headers, body) in requests.iter() {
            assert_eq!(headers["content-type"], "application/json");
            assert!(!headers.contains_key("authorization"));
            let body: serde_json::Value = serde_json::from_slice(body).unwrap();
            assert_eq!(body["database"], "home");
            assert_eq!(body["table"], "devices");
        }
        let first: serde_json::Value = serde_json::from_slice(&requests[0].1).unwrap();
        let second: serde_json::Value = serde_json::from_slice(&requests[1].1).unwrap();
        assert_eq!(
            first["timestamps"].as_array().unwrap().len(),
            super::MAX_TABLET_ROWS
        );
        assert_eq!(second["timestamps"].as_array().unwrap().len(), 1);
        drop(requests);
        server.abort();
    }

    #[tokio::test]
    async fn failed_and_oversized_responses_do_not_report_success() {
        for (status, body, retryable) in [
            (reqwest::StatusCode::OK, r#"{"code":303}"#.to_owned(), false),
            (reqwest::StatusCode::OK, r#"{"code":602}"#.to_owned(), true),
            (
                reqwest::StatusCode::SERVICE_UNAVAILABLE,
                String::new(),
                true,
            ),
            (
                reqwest::StatusCode::OK,
                "x".repeat(super::MAX_RESPONSE_BYTES + 1),
                false,
            ),
        ] {
            let (url, _, server) = server_with_response(status, body).await;
            let sink = IotdbSink::new(&connection(&url, false)).unwrap();
            let result = sink.write(&[event(&sample_record())]).await;
            assert!(if retryable {
                matches!(result, Err(SinkError::Retryable(_)))
            } else {
                matches!(result, Err(SinkError::Permanent(_)))
            });
            server.abort();
        }
    }

    #[tokio::test]
    async fn splits_tablets_on_input_byte_limit() {
        let (url, captured, server) = server().await;
        let sink = IotdbSink::new(&connection(&url, false)).unwrap();
        let mut record = sample_record();
        record
            .fields
            .insert("text".into(), TelemetryValue::String("x".repeat(400_000)));
        sink.write(&[event(&record), event(&record), event(&record)])
            .await
            .unwrap();
        assert_eq!(captured.lock().unwrap().len(), 2);
        server.abort();
    }

    #[tokio::test]
    async fn splits_different_schemas_without_authorization() {
        let (url, captured, server) = server().await;
        let sink = IotdbSink::new(&connection(&url, false)).unwrap();
        let first = sample_record();
        let mut second = first.clone();
        second.fields.remove("active");

        sink.write(&[event(&first), event(&second)]).await.unwrap();

        let requests = captured.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests
            .iter()
            .all(|(headers, _)| !headers.contains_key("authorization")));
        drop(requests);
        server.abort();
    }

    #[tokio::test]
    async fn retry_uses_frozen_wal_layout_and_values() {
        async fn receive(
            State(requests): State<Arc<Mutex<Vec<Vec<u8>>>>>,
            body: Bytes,
        ) -> (reqwest::StatusCode, &'static str) {
            let mut requests = requests.lock().unwrap();
            requests.push(body.to_vec());
            if requests.len() == 1 {
                (reqwest::StatusCode::SERVICE_UNAVAILABLE, "")
            } else {
                (reqwest::StatusCode::OK, r#"{"code":200}"#)
            }
        }

        let requests = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .route("/rest/table/v1/insertTablet", post(receive))
            .with_state(requests.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let sink = IotdbSink::new(&connection(&url, false)).unwrap();
        let mut original = sample_record();
        let saved = event(&original);

        assert!(matches!(
            sink.write(std::slice::from_ref(&saved)).await,
            Err(SinkError::Retryable(_))
        ));
        original.fields.clear();
        original.timestamp_ms = 9999;
        sink.write(std::slice::from_ref(&saved)).await.unwrap();

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0], requests[1]);
        let body: serde_json::Value = serde_json::from_slice(&requests[1]).unwrap();
        assert_eq!(body["timestamps"], serde_json::json!([123]));
        assert_eq!(body["column_names"][2], "count");
        assert_eq!(body["values"][0][2], 42);
        drop(requests);
        server.abort();
    }

    #[tokio::test]
    async fn mixed_or_missing_targets_fail_without_sending() {
        let (url, captured, server) = server().await;
        let sink = IotdbSink::new(&connection(&url, false)).unwrap();
        let first = event(&sample_record());
        let mut second = first.clone();
        second.sink_target = Some("other".into());
        assert!(matches!(
            sink.write(&[first.clone(), second]).await,
            Err(SinkError::Permanent(_))
        ));
        let mut missing = first;
        missing.sink_target = None;
        assert!(matches!(
            sink.write(&[missing]).await,
            Err(SinkError::Permanent(_))
        ));
        assert!(captured.lock().unwrap().is_empty());
        server.abort();
    }

    #[test]
    fn encoder_checks_target_bound_and_uint_boundary() {
        let mut record = sample_record();
        record
            .fields
            .insert("count".into(), TelemetryValue::Unsigned(i64::MAX as u64));
        record
            .fields
            .insert("text".into(), TelemetryValue::String("\u{0}\"\\é".into()));
        let bound = IotdbEncoder.encoded_size_upper_bound_for_output(&record, "devices");
        let mut encoded = String::new();
        IotdbEncoder
            .encode_output(&record, "devices", &mut encoded)
            .unwrap();
        assert!(encoded.len() <= bound);
        assert!(decode_row(&encoded).is_ok());
        assert!(IotdbEncoder
            .encode_output(&record, "invalid-table", &mut String::new())
            .is_err());
        assert!(IotdbEncoder
            .validate_output("devices", super::MAX_TABLET_INPUT_BYTES + 1)
            .is_err());
    }

    #[test]
    fn replay_rejects_invalid_versions_types_and_unsigned_overflow() {
        let encoded = event(&sample_record()).payload;
        let mut value: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        value["version"] = 2.into();
        assert!(decode_row(&value.to_string()).is_err());
        value["version"] = 1.into();
        value["values"][2] = u64::MAX.into();
        assert!(decode_row(&value.to_string()).is_err());
        value["values"][2] = 42.into();
        value["columns"][2]["data_type"] = "unknown".into();
        assert!(decode_row(&value.to_string()).is_err());
    }

    fn sample_record() -> TelemetryRecord {
        TelemetryRecord {
            route_id: "route".into(),
            device_id: "device".into(),
            measurement: "measurement".into(),
            timestamp_ms: 123,
            tags: BTreeMap::from([("device_id".into(), "device".into())]),
            fields: BTreeMap::from([
                ("active".into(), TelemetryValue::Boolean(true)),
                ("count".into(), TelemetryValue::Unsigned(42)),
                ("signed".into(), TelemetryValue::Integer(-7)),
                ("temperature".into(), TelemetryValue::Float(21.5)),
                ("text".into(), TelemetryValue::String("ok".into())),
            ]),
            source_topic: "sensor".into(),
            retained: None,
        }
    }

    fn event(record: &TelemetryRecord) -> WalEvent {
        let mut payload = String::new();
        IotdbEncoder
            .encode_output(record, "devices", &mut payload)
            .unwrap();
        WalEvent {
            sink_target: Some("devices".into()),
            topic: "sensor".into(),
            ts_ms: 999,
            payload,
        }
    }

    #[test]
    fn encoder_freezes_typed_iotdb_layout_and_values_before_wal_append() {
        let payload = event(&sample_record()).payload;
        let row: serde_json::Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(
            row,
            serde_json::json!({
                "version": 1,
                "timestamp_ms": 123,
                "columns": [
                    {"name":"device_id","category":"TAG","data_type":"STRING"},
                    {"name":"active","category":"FIELD","data_type":"BOOLEAN"},
                    {"name":"count","category":"FIELD","data_type":"INT64"},
                    {"name":"signed","category":"FIELD","data_type":"INT64"},
                    {"name":"temperature","category":"FIELD","data_type":"DOUBLE"},
                    {"name":"text","category":"FIELD","data_type":"STRING"}
                ],
                "values": ["device", true, 42, -7, 21.5, "ok"]
            })
        );
    }

    #[test]
    fn invalid_iotdb_columns_are_rejected_during_pre_wal_validation() {
        let mut record = sample_record();
        record
            .fields
            .insert("not-valid".into(), TelemetryValue::Boolean(true));
        assert!(IotdbEncoder.validate(&record).is_err());
    }

    #[test]
    fn compiled_route_validation_skips_columns_but_public_encoding_checks_them() {
        let mut record = sample_record();
        record
            .fields
            .insert("Device_ID".into(), TelemetryValue::Boolean(true));

        assert!(IotdbEncoder.validate_compiled_route(&record).is_ok());
        assert!(IotdbEncoder.validate(&record).is_err());
        let mut encoded = "prefix".to_owned();
        assert!(IotdbEncoder
            .encode_output(&record, "devices", &mut encoded)
            .is_err());
        assert_eq!(encoded, "prefix");
    }

    #[test]
    fn encoder_and_replay_reject_case_insensitive_duplicate_columns() {
        let mut record = sample_record();
        record
            .fields
            .insert("Device_ID".into(), TelemetryValue::Boolean(true));
        assert!(IotdbEncoder.validate(&record).is_err());
        let payload = r#"{"version":1,"timestamp_ms":123,"columns":[{"name":"device_id","category":"TAG","data_type":"STRING"},{"name":"Device_ID","category":"FIELD","data_type":"BOOLEAN"}],"values":["device",true]}"#;
        assert!(decode_row(payload).is_err());
    }

    #[test]
    fn tablet_uses_table_database_typed_values_and_record_timestamps() {
        let mut second = sample_record();
        second.timestamp_ms = 456;
        let rows = [event(&sample_record()), event(&second)]
            .iter()
            .map(|event| decode_row(&event.payload).unwrap())
            .collect::<Vec<_>>();
        let body = build_tablet("home", "devices", &rows).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "database": "home",
                "table": "devices",
                "column_names": ["device_id", "active", "count", "signed", "temperature", "text"],
                "column_categories": ["TAG", "FIELD", "FIELD", "FIELD", "FIELD", "FIELD"],
                "data_types": ["STRING", "BOOLEAN", "INT64", "INT64", "DOUBLE", "STRING"],
                "timestamps": [123, 456],
                "values": [["device", true, 42, -7, 21.5, "ok"], ["device", true, 42, -7, 21.5, "ok"]]
            })
        );
    }

    #[test]
    fn replay_preserves_frozen_double_value() -> anyhow::Result<()> {
        let payload = r#"{"version":1,"timestamp_ms":123,"columns":[{"name":"value","category":"FIELD","data_type":"DOUBLE"}],"values":[1.0000000000000007]}"#;
        let row = decode_row(payload)?;
        let body = build_tablet("home", "devices", &[row])?;
        let body = std::str::from_utf8(&body)?;
        assert!(body.contains("1.0000000000000007"), "{body}");
        Ok(())
    }

    #[test]
    fn unsigned_values_above_i64_max_are_rejected_before_encoding() {
        let record = TelemetryRecord {
            route_id: "route".into(),
            device_id: "device".into(),
            measurement: "measurement".into(),
            timestamp_ms: 123,
            tags: BTreeMap::new(),
            fields: BTreeMap::from([(
                "count".into(),
                TelemetryValue::Unsigned(i64::MAX as u64 + 1),
            )]),
            source_topic: "sensor".into(),
            retained: None,
        };
        assert!(IotdbEncoder.validate(&record).is_err());
        let mut output = "prefix".to_owned();
        assert!(IotdbEncoder
            .encode_output(&record, "devices", &mut output)
            .is_err());
        assert_eq!(output, "prefix");
    }
}
