use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use reqwest::Url;
use secrecy::SecretString;
use serde::Deserialize;

use crate::config::routes;
use crate::infrastructure::{router::RouteSet, wal::capacity};

/// Maximum number of configured output journals, including drain-only journals.
pub const MAX_SINKS: usize = 4;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SinksFile {
    version: u32,
    sinks: Vec<SinkEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SinkEntry {
    id: String,
    #[serde(rename = "type")]
    backend: String,
    url: String,
    org: String,
    token_env: String,
    wal_max_bytes: u64,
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
        }
    }

    pub(crate) fn validate_binding(&self, route: &routes::RouteConfig, target: &str) -> Result<()> {
        match self {
            Self::Influx { .. } => {
                routes::validate_sink_target(target)?;
                route.validate_influx_mapping()
            }
        }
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
            if !valid_sink_id(&sink.id) {
                bail!("invalid sink ID at sinks[{index}]; expected [a-z][a-z0-9_-]{{0,63}}");
            }
            if !ids.insert(sink.id.clone()) {
                bail!("duplicate sink ID '{}'", sink.id);
            }
            if sink.backend != "influx" {
                bail!("unsupported or unavailable backend at sinks[{index}]; only influx output is implemented");
            }
            capacity::validate_limit("wal_max_bytes", sink.wal_max_bytes, segment_bytes)
                .with_context(|| format!("sink '{}'", sink.id))?;
            let mut url = Url::parse(&sink.url).context("invalid Influx URL")?;
            validate_influx_url(&url)?;
            if sink.url.split_once("://").is_some_and(|(_, rest)| {
                    rest.split(['/', '?', '#']).next().is_some_and(|authority| authority.contains('@'))
                })
            {
                bail!("Influx URL must be an HTTP(S) endpoint without credentials, query, or fragment");
            }
            let path = url.path().trim_end_matches('/').to_owned();
            url.set_path(&path);
            if sink.org.trim().is_empty() || sink.org.chars().any(char::is_control) {
                bail!("Influx org must be nonempty and contain no control characters");
            }
            let mut name = sink.token_env.bytes();
            if !name.next().is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
                || !name.all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                bail!("token_env must be an environment variable name");
            }
            let token = secret(&sink.token_env)
                .filter(|value| !value.trim().is_empty())
                .with_context(|| format!("referenced token environment variable is missing for sink '{}'", sink.id))?;
            let header_token = token.bytes().all(|b| (b'!'..=b'~').contains(&b));
            if !header_token {
                bail!("invalid token value for sink '{}'", sink.id);
            }
            Ok(NamedSink {
                id: sink.id,
                wal_max_bytes: sink.wal_max_bytes,
                backend: SinkBackend::Influx { url, org: sink.org, token: token.into() },
            })
        })
        .collect()
}
