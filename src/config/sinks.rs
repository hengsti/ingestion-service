use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use reqwest::Url;
use secrecy::SecretString;
use serde::Deserialize;

use crate::config::routes;
use crate::config::{
    KafkaConnectionConfig, KafkaSaslMechanism, KafkaSecurityProtocol, MqttConnectionConfig,
    MqttSourceConfig,
};
use crate::infrastructure::{router::RouteSet, wal::capacity};
use crate::model::topic::MqttTopicFilter;

/// Maximum number of configured output journals, including drain-only journals.
pub const MAX_SINKS: usize = 4;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SinksFile {
    version: u32,
    sinks: Vec<SinkEntry>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum SinkEntry {
    Influx {
        id: String,
        url: String,
        org: String,
        token_env: String,
        wal_max_bytes: u64,
    },
    Mqtt {
        id: String,
        host: String,
        port: u16,
        client_id: String,
        #[serde(default)]
        username_env: Option<String>,
        #[serde(default)]
        password_env: Option<String>,
        #[serde(default)]
        tls_ca_path: Option<String>,
        wal_max_bytes: u64,
    },
    Redis {
        id: String,
        url: String,
        #[serde(default)]
        username_env: Option<String>,
        #[serde(default)]
        password_env: Option<String>,
        wal_max_bytes: u64,
    },
    Kafka {
        id: String,
        bootstrap_servers: String,
        client_id: String,
        security_protocol: String,
        #[serde(default)]
        sasl_mechanism: Option<String>,
        #[serde(default)]
        username_env: Option<String>,
        #[serde(default)]
        password_env: Option<String>,
        #[serde(default)]
        tls_ca_path: Option<String>,
        wal_max_bytes: u64,
    },
    Iotdb {
        id: String,
        url: String,
        database: String,
        #[serde(default)]
        username_env: Option<String>,
        #[serde(default)]
        password_env: Option<String>,
        #[serde(default)]
        tls_ca_path: Option<String>,
        wal_max_bytes: u64,
    },
}

/// A validated output instance and its independent WAL budget.
#[derive(Clone, Debug)]
pub struct NamedSink {
    pub id: String,
    pub wal_max_bytes: u64,
    pub backend: SinkBackend,
}

/// Connection and credential settings for an implemented output role.
#[derive(Clone, Debug)]
pub enum SinkBackend {
    Influx {
        url: Url,
        org: String,
        token: SecretString,
    },
    Mqtt {
        connection: MqttConnectionConfig,
        client_id: String,
    },
    Redis {
        connection: RedisConnectionConfig,
    },
    #[cfg_attr(not(feature = "kafka"), allow(dead_code))]
    Kafka {
        connection: KafkaConnectionConfig,
        client_id: String,
    },
    Iotdb {
        connection: IotdbConnectionConfig,
    },
}

/// Redis endpoint and ACL credentials for a Redis Streams role.
#[derive(Clone)]
pub struct RedisConnectionConfig {
    /// Redis or Redis TLS endpoint, including the selected logical database.
    pub url: Url,
    /// Optional ACL username.
    pub username: Option<SecretString>,
    /// Optional password.
    pub password: Option<SecretString>,
}

impl std::fmt::Debug for RedisConnectionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisConnectionConfig")
            .field("url", &self.url)
            .finish()
    }
}

/// IoTDB table REST endpoint, database, and optional credentials.
#[derive(Clone)]
pub struct IotdbConnectionConfig {
    /// HTTP(S) REST service base URL without a path, query, or fragment.
    pub url: Url,
    /// Existing IoTDB table-model database.
    pub database: String,
    /// Optional PEM CA certificate for private HTTPS endpoints.
    pub tls_ca_path: Option<PathBuf>,
    /// Optional username.
    pub username: Option<SecretString>,
    /// Optional password.
    pub password: Option<SecretString>,
}

impl std::fmt::Debug for IotdbConnectionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IotdbConnectionConfig")
            .field("url", &self.url)
            .field("database", &self.database)
            .finish()
    }
}

pub(crate) fn valid_sink_id(id: &str) -> bool {
    id.len() <= 64
        && id.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

pub(crate) fn validate_influx_url(url: &Url) -> Result<()> {
    if !matches!(url.scheme(), "http" | "https")
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        bail!("Influx URL must be an HTTP(S) endpoint without credentials, query, or fragment");
    }
    Ok(())
}

impl SinkBackend {
    /// Returns the backend's bounded configuration and metrics label.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Influx { .. } => "influx",
            Self::Mqtt { .. } => "mqtt",
            Self::Redis { .. } => "redis",
            Self::Kafka { .. } => "kafka",
            Self::Iotdb { .. } => "iotdb",
        }
    }

    pub(crate) fn validate_binding(&self, route: &routes::RouteConfig, target: &str) -> Result<()> {
        match self {
            Self::Influx { .. } => {
                routes::validate_sink_target(target)?;
                route.validate_influx_mapping()
            }
            Self::Mqtt { .. } => validate_mqtt_target(target),
            Self::Redis { .. } => validate_redis_target(target),
            Self::Kafka { .. } => validate_kafka_target(target),
            Self::Iotdb { .. } => {
                validate_iotdb_target(target)?;
                route.validate_iotdb_mapping()
            }
        }
    }
}

pub(crate) fn validate_mqtt_target(target: &str) -> Result<()> {
    routes::validate_sink_target(target)?;
    if target.len() > u16::MAX as usize || target.bytes().any(|byte| matches!(byte, b'+' | b'#')) {
        bail!("MQTT output target must be a publish topic no longer than 65535 bytes");
    }
    Ok(())
}

pub(crate) fn validate_redis_target(target: &str) -> Result<()> {
    routes::validate_sink_target(target)
}

pub(crate) fn validate_kafka_target(target: &str) -> Result<()> {
    if target.is_empty()
        || target.len() > 249
        || target.trim() != target
        || target == "."
        || target == ".."
        || !target
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        bail!("Kafka output target must be a valid topic name of at most 249 ASCII bytes");
    }
    Ok(())
}

pub(crate) fn validate_iotdb_target(target: &str) -> Result<()> {
    routes::validate_iotdb_identifier(target, "IoTDB table")?;
    Ok(())
}

pub(crate) fn validate_redis_url(url: &Url) -> Result<()> {
    if !matches!(url.scheme(), "redis" | "rediss")
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        bail!("Redis URL must be redis:// or rediss:// without credentials, query, or fragment");
    }
    let path = url.path().strip_prefix('/').unwrap_or(url.path());
    if !path.is_empty() && path.parse::<u32>().is_err() {
        bail!("Redis URL path must be a nonnegative database number");
    }
    Ok(())
}

pub(crate) fn validate_iotdb_url(url: &Url, has_credentials: bool, has_tls_ca: bool) -> Result<()> {
    if !matches!(url.scheme(), "http" | "https")
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !matches!(url.path(), "" | "/")
    {
        bail!("IoTDB URL must be an HTTP(S) base endpoint without credentials, path, query, or fragment");
    }
    if has_credentials && url.scheme() != "https" {
        bail!("IoTDB credentials require an HTTPS URL");
    }
    if has_tls_ca && url.scheme() != "https" {
        bail!("IoTDB tls_ca_path requires an HTTPS URL");
    }
    Ok(())
}

pub(crate) fn validate_kafka_bootstrap_servers(value: &str) -> Result<()> {
    if value.is_empty() || value.trim() != value || value.chars().any(char::is_control) {
        bail!("Kafka bootstrap_servers must be nonempty and contain no control characters");
    }
    for server in value.split(',') {
        let url = Url::parse(&format!("tcp://{server}"))
            .context("Kafka bootstrap_servers must contain host:port entries")?;
        if !url.has_host()
            || url.port().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || !matches!(url.path(), "" | "/")
            || url.query().is_some()
            || url.fragment().is_some()
        {
            bail!("Kafka bootstrap_servers must contain host:port entries without credentials");
        }
    }
    Ok(())
}

fn parse_kafka_security_protocol(value: &str) -> Result<KafkaSecurityProtocol> {
    match value {
        "plaintext" => Ok(KafkaSecurityProtocol::Plaintext),
        "ssl" => Ok(KafkaSecurityProtocol::Ssl),
        "sasl_plaintext" => Ok(KafkaSecurityProtocol::SaslPlaintext),
        "sasl_ssl" => Ok(KafkaSecurityProtocol::SaslSsl),
        _ => bail!("Kafka security_protocol must be plaintext, ssl, sasl_plaintext, or sasl_ssl"),
    }
}

fn parse_kafka_sasl_mechanism(value: &str) -> Result<KafkaSaslMechanism> {
    match value {
        "plain" => Ok(KafkaSaslMechanism::Plain),
        "scram-sha-256" => Ok(KafkaSaslMechanism::ScramSha256),
        "scram-sha-512" => Ok(KafkaSaslMechanism::ScramSha512),
        _ => bail!("unsupported Kafka SASL mechanism"),
    }
}

fn load_secret_pair(
    username_env: Option<String>,
    password_env: Option<String>,
    backend: &str,
    sink_id: &str,
    secret: &mut impl FnMut(&str) -> Option<String>,
) -> Result<(Option<SecretString>, Option<SecretString>)> {
    match (username_env, password_env) {
        (None, None) => Ok((None, None)),
        (Some(username_env), Some(password_env)) => {
            validate_env_name(&username_env, "username_env")?;
            validate_env_name(&password_env, "password_env")?;
            let username = secret(&username_env)
                .filter(|value| !value.is_empty())
                .with_context(|| {
                    format!(
                        "referenced {backend} username environment variable is missing for sink '{sink_id}'"
                    )
                })?;
            let password = secret(&password_env)
                .filter(|value| !value.is_empty())
                .with_context(|| {
                    format!(
                        "referenced {backend} password environment variable is missing for sink '{sink_id}'"
                    )
                })?;
            Ok((Some(username.into()), Some(password.into())))
        }
        _ => bail!("{backend} username_env and password_env must be configured together"),
    }
}

/// Reads named sink configuration and compiles v3 routes against it without opening
/// sockets or journals. The caller supplies the environment of the candidate process.
///
/// # Errors
/// Returns an error for unreadable files, invalid settings, missing referenced
/// credentials, or incompatible routes and destinations.
pub fn preflight(
    sinks_file: impl AsRef<Path>,
    routes_file: impl AsRef<Path>,
    segment_bytes: u64,
    dlq_topic: &str,
    secret: impl FnMut(&str) -> Option<String>,
) -> Result<(Vec<NamedSink>, RouteSet)> {
    let sinks = load(sinks_file.as_ref(), segment_bytes, secret)?;
    let bundle = routes::load(routes_file)?;
    let routes = RouteSet::compile(bundle, dlq_topic, &sinks)?;
    Ok((sinks, routes))
}

/// Reads named sink configuration and checks MQTT output relationships to the active source.
///
/// # Errors
/// Returns an error for invalid settings, missing credentials, incompatible routes, direct
/// MQTT input loops, or client-ID collisions on the same configured broker.
pub fn preflight_with_source(
    sinks_file: impl AsRef<Path>,
    routes_file: impl AsRef<Path>,
    segment_bytes: u64,
    dlq_topic: &str,
    source: Option<&MqttSourceConfig>,
    secret: impl FnMut(&str) -> Option<String>,
) -> Result<(Vec<NamedSink>, RouteSet)> {
    let (sinks, routes) = preflight(sinks_file, routes_file, segment_bytes, dlq_topic, secret)?;
    validate_mqtt_relationships(&sinks, &routes, dlq_topic, source)?;
    Ok((sinks, routes))
}

fn same_broker(left: &MqttConnectionConfig, right: &MqttConnectionConfig) -> bool {
    left.host.eq_ignore_ascii_case(&right.host) && left.port == right.port
}

fn validate_mqtt_relationships(
    sinks: &[NamedSink],
    routes: &RouteSet,
    dlq_topic: &str,
    source: Option<&MqttSourceConfig>,
) -> Result<()> {
    let mqtt_sinks: Vec<_> = sinks
        .iter()
        .enumerate()
        .filter_map(|(index, sink)| match &sink.backend {
            SinkBackend::Mqtt {
                connection,
                client_id,
            } => Some((index, sink.id.as_str(), connection, client_id.as_str())),
            SinkBackend::Influx { .. }
            | SinkBackend::Redis { .. }
            | SinkBackend::Kafka { .. }
            | SinkBackend::Iotdb { .. } => None,
        })
        .collect();

    for (position, (sink_index, left_id, left, left_client_id)) in mqtt_sinks.iter().enumerate() {
        for (_, right_id, right, right_client_id) in mqtt_sinks.iter().skip(position + 1) {
            if same_broker(left, right) && left_client_id == right_client_id {
                bail!(
                    "MQTT sinks '{left_id}' and '{right_id}' share a client ID on the same broker"
                );
            }
        }
        if let Some(source) = source {
            if same_broker(left, &source.connection) {
                if *left_client_id == source.client_id {
                    bail!("MQTT sink '{left_id}' shares the input client ID on the same broker");
                }
                let loops = routes.output_targets(*sink_index).any(|target| {
                    target == dlq_topic
                        || routes.subscriptions().into_iter().any(|filter| {
                            MqttTopicFilter::new(filter).is_ok_and(|parsed| parsed.matches(target))
                        })
                });
                if loops {
                    bail!("MQTT sink '{left_id}' publishes to an active input or DLQ topic on the same broker");
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn test_sink() -> NamedSink {
    NamedSink {
        id: "history".to_owned(),
        wal_max_bytes: 512 * 1024 * 1024,
        backend: SinkBackend::Influx {
            url: Url::parse("http://localhost:8086").expect("fixture URL"),
            org: "fixture".to_owned(),
            token: "fixture-token".to_owned().into(),
        },
    }
}

fn load(
    file: &Path,
    segment_bytes: u64,
    mut secret: impl FnMut(&str) -> Option<String>,
) -> Result<Vec<NamedSink>> {
    let contents = fs::read(file).context("reading INGEST_SINKS_FILE")?;
    // Deserialization diagnostics can echo supplied string values.
    let file: SinksFile = serde_json::from_slice(&contents).map_err(|error| {
        anyhow::anyhow!(
            "invalid sinks file at line {} column {}",
            error.line(),
            error.column()
        )
    })?;
    if file.version != 1 {
        bail!("unsupported sinks file version; expected version 1");
    }
    if !(1..=MAX_SINKS).contains(&file.sinks.len()) {
        bail!("sinks file requires one to {MAX_SINKS} configured sinks");
    }

    let mut ids = BTreeSet::new();
    file.sinks
        .into_iter()
        .enumerate()
        .map(|(index, sink)| {
            let id = match &sink {
                SinkEntry::Influx { id, .. }
                | SinkEntry::Mqtt { id, .. }
                | SinkEntry::Redis { id, .. }
                | SinkEntry::Kafka { id, .. }
                | SinkEntry::Iotdb { id, .. } => id,
            };
            if !valid_sink_id(id) {
                bail!("invalid sink ID at sinks[{index}]; expected [a-z][a-z0-9_-]{{0,63}}");
            }
            if !ids.insert(id.clone()) {
                bail!("duplicate sink ID '{id}'");
            }
            let named = match sink {
                SinkEntry::Influx {
                    id,
                    url: url_text,
                    org,
                    token_env,
                    wal_max_bytes,
                } => {
                    capacity::validate_limit("wal_max_bytes", wal_max_bytes, segment_bytes)
                        .with_context(|| format!("sink '{id}'"))?;
                    if url_text.split_once("://").is_some_and(|(_, rest)| {
                        rest.split(['/', '?', '#'])
                            .next()
                            .is_some_and(|authority| authority.contains('@'))
                    }) {
                        bail!("Influx URL must be an HTTP(S) endpoint without credentials, query, or fragment");
                    }
                    let mut url = Url::parse(&url_text).context("invalid Influx URL")?;
                    validate_influx_url(&url)?;
                    let path = url.path().trim_end_matches('/').to_owned();
                    url.set_path(&path);
                    if org.trim().is_empty() || org.chars().any(char::is_control) {
                        bail!("Influx org must be nonempty and contain no control characters");
                    }
                    validate_env_name(&token_env, "token_env")?;
                    let token = secret(&token_env)
                        .filter(|value| !value.trim().is_empty())
                        .with_context(|| {
                            format!(
                                "referenced token environment variable is missing for sink '{id}'"
                            )
                        })?;
                    if !token.bytes().all(|b| (b'!'..=b'~').contains(&b)) {
                        bail!("invalid token value for sink '{id}'");
                    }
                    NamedSink {
                        id,
                        wal_max_bytes,
                        backend: SinkBackend::Influx {
                            url,
                            org,
                            token: token.into(),
                        },
                    }
                }
                SinkEntry::Mqtt {
                    id,
                    host,
                    port,
                    client_id,
                    username_env,
                    password_env,
                    tls_ca_path,
                    wal_max_bytes,
                } => {
                    capacity::validate_limit("wal_max_bytes", wal_max_bytes, segment_bytes)
                        .with_context(|| format!("sink '{id}'"))?;
                    if host.trim().is_empty()
                        || host.trim() != host
                        || host.chars().any(char::is_control)
                    {
                        bail!("MQTT host must be nonempty and contain no control characters");
                    }
                    if port == 0 {
                        bail!("MQTT port must be nonzero");
                    }
                    if client_id.trim().is_empty()
                        || client_id.len() > u16::MAX as usize
                        || client_id.chars().any(char::is_control)
                    {
                        bail!("MQTT output client_id must be nonempty and contain no control characters");
                    }
                    let (username, password) = match (username_env, password_env) {
                        (None, None) => (None, None),
                        (Some(username_env), Some(password_env)) => {
                            validate_env_name(&username_env, "username_env")?;
                            validate_env_name(&password_env, "password_env")?;
                            let username = secret(&username_env)
                                .filter(|value| !value.is_empty())
                                .with_context(|| {
                                    format!("referenced username environment variable is missing for sink '{id}'")
                                })?;
                            let password = secret(&password_env)
                                .filter(|value| !value.is_empty())
                                .with_context(|| {
                                    format!("referenced password environment variable is missing for sink '{id}'")
                                })?;
                            (Some(username), Some(password))
                        }
                        _ => bail!("MQTT username_env and password_env must be configured together"),
                    };
                    let tls_ca_path = tls_ca_path
                        .map(|path| {
                            if path.trim().is_empty() || path.chars().any(char::is_control) {
                                bail!("MQTT tls_ca_path must be nonempty and contain no control characters");
                            }
                            Ok(PathBuf::from(path))
                        })
                        .transpose()?;
                    NamedSink {
                        id,
                        wal_max_bytes,
                        backend: SinkBackend::Mqtt {
                            connection: MqttConnectionConfig {
                                host,
                                port,
                                username: username.map(Into::into),
                                password: password.map(Into::into),
                                tls_ca_path,
                            },
                            client_id,
                        },
                    }
                }
                SinkEntry::Redis {
                    id,
                    url: url_text,
                    username_env,
                    password_env,
                    wal_max_bytes,
                } => {
                    capacity::validate_limit("wal_max_bytes", wal_max_bytes, segment_bytes)
                        .with_context(|| format!("sink '{id}'"))?;
                    let url = Url::parse(&url_text).context("invalid Redis URL")?;
                    validate_redis_url(&url)?;
                    let (username, password) =
                        load_secret_pair(username_env, password_env, "Redis", &id, &mut secret)?;
                    NamedSink {
                        id,
                        wal_max_bytes,
                        backend: SinkBackend::Redis {
                            connection: RedisConnectionConfig {
                                url,
                                username,
                                password,
                            },
                        },
                    }
                }
                SinkEntry::Kafka {
                    id,
                    bootstrap_servers,
                    client_id,
                    security_protocol,
                    sasl_mechanism,
                    username_env,
                    password_env,
                    tls_ca_path,
                    wal_max_bytes,
                } => {
                    capacity::validate_limit("wal_max_bytes", wal_max_bytes, segment_bytes)
                        .with_context(|| format!("sink '{id}'"))?;
                    validate_kafka_bootstrap_servers(&bootstrap_servers)?;
                    if client_id.trim().is_empty()
                        || client_id.len() > 255
                        || client_id.chars().any(char::is_control)
                    {
                        bail!("Kafka client_id must be nonempty and contain no control characters");
                    }
                    let security_protocol = parse_kafka_security_protocol(&security_protocol)?;
                    let sasl_mechanism = sasl_mechanism
                        .as_deref()
                        .map(parse_kafka_sasl_mechanism)
                        .transpose()?;
                    let (username, password) = load_secret_pair(
                        username_env,
                        password_env,
                        "Kafka SASL",
                        &id,
                        &mut secret,
                    )?;
                    if security_protocol.uses_sasl() {
                        if sasl_mechanism.is_none() || username.is_none() || password.is_none() {
                            bail!("Kafka SASL requires sasl_mechanism and both credential environment variables");
                        }
                    } else if sasl_mechanism.is_some() || username.is_some() || password.is_some() {
                        bail!("Kafka SASL settings require a sasl_* security_protocol");
                    }
                    let tls_ca_path = tls_ca_path
                        .map(|path| {
                            if path.trim().is_empty() || path.chars().any(char::is_control) {
                                bail!("Kafka tls_ca_path must be nonempty and contain no control characters");
                            }
                            Ok(PathBuf::from(path))
                        })
                        .transpose()?;
                    if tls_ca_path.is_some() && !security_protocol.uses_tls() {
                        bail!("Kafka tls_ca_path requires security_protocol 'ssl' or 'sasl_ssl'");
                    }
                    #[cfg(not(feature = "kafka"))]
                    bail!("Kafka sink '{id}' requires building with the 'kafka' feature");
                    #[cfg(feature = "kafka")]
                    NamedSink {
                        id,
                        wal_max_bytes,
                        backend: SinkBackend::Kafka {
                            connection: KafkaConnectionConfig {
                                bootstrap_servers,
                                security_protocol,
                                sasl_mechanism,
                                username,
                                password,
                                tls_ca_path,
                            },
                            client_id,
                        },
                    }
                }
                SinkEntry::Iotdb {
                    id,
                    url: url_text,
                    database,
                    username_env,
                    password_env,
                    tls_ca_path: tls_ca_path_text,
                    wal_max_bytes,
                } => {
                    capacity::validate_limit("wal_max_bytes", wal_max_bytes, segment_bytes)
                        .with_context(|| format!("sink '{id}'"))?;
                    let mut url = Url::parse(&url_text).context("invalid IoTDB URL")?;
                    routes::validate_iotdb_identifier(&database, "IoTDB database")?;
                    let (username, password) =
                        load_secret_pair(username_env, password_env, "IoTDB", &id, &mut secret)?;
                    let tls_ca_path = tls_ca_path_text
                        .map(|path| {
                            if path.trim().is_empty() || path.chars().any(char::is_control) {
                                bail!("IoTDB tls_ca_path must be nonempty and contain no control characters");
                            }
                            Ok(PathBuf::from(path))
                        })
                        .transpose()?;
                    validate_iotdb_url(
                        &url,
                        username.is_some() || password.is_some(),
                        tls_ca_path.is_some(),
                    )?;
                    url.set_path("");
                    NamedSink {
                        id,
                        wal_max_bytes,
                        backend: SinkBackend::Iotdb {
                            connection: IotdbConnectionConfig {
                                url,
                                database,
                                tls_ca_path,
                                username,
                                password,
                            },
                        },
                    }
                }
            };
            Ok(named)
        })
        .collect()
}

fn validate_env_name(name: &str, field: &str) -> Result<()> {
    let mut bytes = name.bytes();
    if !bytes
        .next()
        .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        || !bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        bail!("{field} must be an environment variable name");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn load_fixture(sink: serde_json::Value) -> Result<Vec<NamedSink>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("sinks.json");
        fs::write(
            &path,
            serde_json::to_vec(&json!({"version":1,"sinks":[sink]}))?,
        )?;
        load(&path, 65536, |name| match name {
            "REDIS_USER" | "IOTDB_USER" => Some("fixture-user".to_owned()),
            "REDIS_PASSWORD" | "IOTDB_PASSWORD" => Some("fixture-password".to_owned()),
            _ => None,
        })
    }

    #[test]
    fn sink_file_accepts_redis_kafka_and_iotdb_configs() -> Result<()> {
        for (fixture, expected) in [
            (
                json!({
                "id": "events",
                "type": "redis",
                "url": "redis://redis.example:6379/2",
                "username_env": "REDIS_USER",
                "password_env": "REDIS_PASSWORD",
                "wal_max_bytes": 4194304
                }),
                "redis",
            ),
            (
                json!({
                "id": "events",
                "type": "iotdb",
                "url": "https://iotdb.example:18080",
                "database": "telemetry",
                "username_env": "IOTDB_USER",
                "password_env": "IOTDB_PASSWORD",
                "wal_max_bytes": 4194304
                }),
                "iotdb",
            ),
        ] {
            let sinks = load_fixture(fixture)?;
            assert_eq!(sinks[0].backend.name(), expected);
            let debug = format!("{sinks:?}");
            assert!(!debug.contains("fixture-user"));
            assert!(!debug.contains("fixture-password"));
        }

        let kafka = json!({
            "id": "events",
            "type": "kafka",
            "bootstrap_servers": "kafka.example:9092",
            "client_id": "ingest-events",
            "security_protocol": "plaintext",
            "wal_max_bytes": 4194304
        });
        #[cfg(feature = "kafka")]
        {
            assert_eq!(load_fixture(kafka)?[0].backend.name(), "kafka");
        }
        #[cfg(not(feature = "kafka"))]
        {
            let error = load_fixture(kafka).expect_err("disabled Kafka must be rejected");
            assert!(format!("{error:#}").contains("requires building with the 'kafka' feature"));
        }
        Ok(())
    }

    #[test]
    fn mqtt_output_config_loads_as_a_typed_named_sink() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("sinks.json");
        fs::write(
            &path,
            r#"{
                "version": 1,
                "sinks": [{
                    "id": "events",
                    "type": "mqtt",
                    "host": "broker.example",
                    "port": 1883,
                    "client_id": "ingest-output-events",
                    "username_env": "MQTT_OUTPUT_USER",
                    "password_env": "MQTT_OUTPUT_PASSWORD",
                    "wal_max_bytes": 4194304
                }]
            }"#,
        )?;

        let sinks = load(&path, 65536, |name| match name {
            "MQTT_OUTPUT_USER" => Some("fixture-user".to_owned()),
            "MQTT_OUTPUT_PASSWORD" => Some("fixture-password".to_owned()),
            _ => None,
        })?;

        assert_eq!(sinks.len(), 1);
        assert_eq!(sinks[0].backend.name(), "mqtt");
        let SinkBackend::Mqtt {
            connection,
            client_id,
        } = &sinks[0].backend
        else {
            bail!("expected MQTT backend");
        };
        assert_eq!(connection.host, "broker.example");
        assert_eq!(connection.port, 1883);
        assert_eq!(client_id, "ingest-output-events");
        let debug = format!("{sinks:?}");
        assert!(!debug.contains("fixture-user"));
        assert!(!debug.contains("fixture-password"));
        Ok(())
    }

    #[test]
    fn mqtt_output_config_rejects_invalid_port_client_id_and_partial_credentials() -> Result<()> {
        for mut sink in [
            json!({
                "id":"events","type":"mqtt","host":"broker.example","port":0,
                "client_id":"events-output","wal_max_bytes":4194304
            }),
            json!({
                "id":"events","type":"mqtt","host":"broker.example","port":1883,
                "client_id":"","wal_max_bytes":4194304
            }),
            json!({
                "id":"events","type":"mqtt","host":"broker.example","port":1883,
                "client_id":"   ","wal_max_bytes":4194304
            }),
            json!({
                "id":"events","type":"mqtt","host":"broker.example","port":1883,
                "client_id":"events-output","username_env":"MQTT_USER",
                "wal_max_bytes":4194304
            }),
        ] {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("sinks.json");
            fs::write(
                &path,
                serde_json::to_vec(&json!({"version":1,"sinks":[sink.take()]}))?,
            )?;
            assert!(load(&path, 65536, |_| Some("fixture".to_owned())).is_err());
        }
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("sinks.json");
        fs::write(
            &path,
            serde_json::to_vec(&json!({
                "version":1,
                "sinks":[{
                    "id":"events","type":"mqtt","host":"broker.example","port":1883,
                    "client_id":"x".repeat(u16::MAX as usize + 1),
                    "wal_max_bytes":4194304
                }]
            }))?,
        )?;
        assert!(load(&path, 65536, |_| None).is_err());
        Ok(())
    }
}
