use std::time::Duration;

use anyhow::{Context, Result};
use rumqttc::{MqttOptions, Transport};
use secrecy::ExposeSecret;

use crate::config::MqttConnectionConfig;

/// Builds the transport options shared by independently owned MQTT roles.
pub(crate) fn connection_options(
    connection: &MqttConnectionConfig,
    client_id: &str,
    max_packet_bytes: usize,
) -> Result<MqttOptions> {
    let mut options = MqttOptions::new(client_id, &connection.host, connection.port);
    options.set_max_packet_size(max_packet_bytes, max_packet_bytes);
    options.set_keep_alive(Duration::from_secs(30));
    if connection.username.is_some()
        || connection.password.is_some()
        || connection.tls_ca_path.is_some()
    {
        let transport = match &connection.tls_ca_path {
            Some(path) => Transport::tls(
                std::fs::read(path).context("cannot read MQTT TLS CA certificate")?,
                None,
                None,
            ),
            None => Transport::tls_with_default_config(),
        };
        options.set_transport(transport);
    }
    if let (Some(username), Some(password)) = (&connection.username, &connection.password) {
        options.set_credentials(username.expose_secret(), password.expose_secret());
    }
    Ok(options)
}

#[cfg(test)]
mod tests {
    use rumqttc::Transport;

    use super::*;

    #[test]
    fn test_connection_options_enable_tls_for_credentials() {
        let connection = MqttConnectionConfig {
            host: "mqtt.example.net".to_owned(),
            port: 8883,
            username: Some("user".to_owned().into()),
            password: Some("password".to_owned().into()),
            tls_ca_path: None,
        };

        let options = connection_options(&connection, "test-client", 1024).unwrap();

        assert!(matches!(options.transport(), Transport::Tls(_)));
    }

    #[test]
    fn test_connection_options_keep_plain_tcp_without_credentials() {
        let connection = MqttConnectionConfig {
            host: "mqtt.example.net".to_owned(),
            port: 1883,
            username: None,
            password: None,
            tls_ca_path: None,
        };

        let options = connection_options(&connection, "test-client", 1024).unwrap();

        assert!(matches!(options.transport(), Transport::Tcp));
    }

    #[test]
    fn test_connection_options_use_custom_ca_for_tls_without_credentials() {
        let connection = MqttConnectionConfig {
            host: "mqtt.example.net".to_owned(),
            port: 8883,
            username: None,
            password: None,
            tls_ca_path: Some(
                std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                    .join("tests/fixtures/broker/tls-ca.pem"),
            ),
        };

        let options = connection_options(&connection, "test-client", 1024).unwrap();

        assert!(matches!(options.transport(), Transport::Tls(_)));
    }

    #[test]
    fn test_connection_options_reject_unreadable_custom_ca() {
        let connection = MqttConnectionConfig {
            host: "mqtt.example.net".to_owned(),
            port: 8883,
            username: None,
            password: None,
            tls_ca_path: Some("missing-ca.pem".into()),
        };

        assert!(connection_options(&connection, "test-client", 1024).is_err());
    }
}
