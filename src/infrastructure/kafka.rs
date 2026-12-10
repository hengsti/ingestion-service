use anyhow::{Context, Result};
use rdkafka::config::ClientConfig;
use secrecy::ExposeSecret;

use crate::config::KafkaConnectionConfig;

/// Builds the connection settings shared by independently owned Kafka roles.
pub(crate) fn connection_config(
    connection: &KafkaConnectionConfig,
    client_id: &str,
) -> Result<ClientConfig> {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", &connection.bootstrap_servers)
        .set("client.id", client_id)
        .set("security.protocol", connection.security_protocol.as_str());
    if let Some(mechanism) = connection.sasl_mechanism {
        config.set("sasl.mechanism", mechanism.as_str());
    }
    if let Some(username) = &connection.username {
        config.set("sasl.username", username.expose_secret());
    }
    if let Some(password) = &connection.password {
        config.set("sasl.password", password.expose_secret());
    }
    if let Some(path) = &connection.tls_ca_path {
        config.set(
            "ssl.ca.location",
            path.to_str().context("Kafka CA path is not valid UTF-8")?,
        );
    }
    Ok(config)
}
