use std::collections::BTreeMap;
use std::io::{self, Write};

use anyhow::{bail, Result};
use serde::ser::{SerializeMap, SerializeStruct};
use serde::{Serialize, Serializer};

use super::Encoder;
use crate::model::messages::telemetry::{TelemetryRecord, TelemetryValue};

/// Encodes the version 1 canonical JSON event shared by streaming outputs.
pub struct JsonEventEncoder;

#[derive(Serialize)]
struct Event<'a> {
    version: u8,
    route_id: &'a str,
    device_id: &'a str,
    measurement: &'a str,
    timestamp_ms: i64,
    tags: &'a BTreeMap<String, String>,
    fields: Fields<'a>,
    source_topic: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_metadata: Option<SourceMetadata>,
}

#[derive(Serialize)]
struct SourceMetadata {
    retained: bool,
}

struct Fields<'a>(&'a BTreeMap<String, TelemetryValue>);

impl Serialize for Fields<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in self.0 {
            map.serialize_entry(key, &Field(value))?;
        }
        map.end()
    }
}

struct Field<'a>(&'a TelemetryValue);

impl Serialize for Field<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut field = serializer.serialize_struct("Field", 2)?;
        match self.0 {
            TelemetryValue::Float(value) => {
                if !value.is_finite() {
                    return Err(serde::ser::Error::custom("float fields must be finite"));
                }
                field.serialize_field("type", "float")?;
                field.serialize_field("value", value)?;
            }
            TelemetryValue::Integer(value) => {
                field.serialize_field("type", "integer")?;
                field.serialize_field("value", value)?;
            }
            TelemetryValue::Unsigned(value) => {
                field.serialize_field("type", "unsigned")?;
                field.serialize_field("value", value)?;
            }
            TelemetryValue::Boolean(value) => {
                field.serialize_field("type", "boolean")?;
                field.serialize_field("value", value)?;
            }
            TelemetryValue::String(value) => {
                field.serialize_field("type", "string")?;
                field.serialize_field("value", value)?;
            }
        }
        field.end()
    }
}

struct StringWriter<'a>(&'a mut String);

impl Write for StringWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let text = std::str::from_utf8(bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        self.0.push_str(text);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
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

impl Encoder for JsonEventEncoder {
    fn validate(&self, record: &TelemetryRecord) -> Result<()> {
        if record
            .fields
            .values()
            .any(|value| matches!(value, TelemetryValue::Float(number) if !number.is_finite()))
        {
            bail!("float fields must be finite");
        }
        Ok(())
    }

    fn encoded_size_upper_bound(&self, record: &TelemetryRecord) -> usize {
        // The fixed envelope fits in 256 bytes; scalar syntax and the longest
        // numeric representation fit in 64 bytes, excluding escaped text.
        let mut size = 256usize;
        for value in [
            &record.route_id,
            &record.device_id,
            &record.measurement,
            &record.source_topic,
        ] {
            size = size.saturating_add(escaped_size(value));
        }
        for (key, value) in &record.tags {
            size = size
                .saturating_add(8)
                .saturating_add(escaped_size(key))
                .saturating_add(escaped_size(value));
        }
        for (key, value) in &record.fields {
            size = size.saturating_add(64).saturating_add(escaped_size(key));
            if let TelemetryValue::String(value) = value {
                size = size.saturating_add(escaped_size(value));
            }
        }
        size
    }

    fn encode(&self, record: &TelemetryRecord, out: &mut String) -> Result<()> {
        let event = Event {
            version: 1,
            route_id: &record.route_id,
            device_id: &record.device_id,
            measurement: &record.measurement,
            timestamp_ms: record.timestamp_ms,
            tags: &record.tags,
            fields: Fields(&record.fields),
            source_topic: &record.source_topic,
            source_metadata: record.retained.map(|retained| SourceMetadata { retained }),
        };
        serde_json::to_writer(StringWriter(out), &event)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(fields: BTreeMap<String, TelemetryValue>, retained: Option<bool>) -> TelemetryRecord {
        TelemetryRecord {
            route_id: "weather".to_owned(),
            device_id: "sensor-1".to_owned(),
            measurement: "weather station".to_owned(),
            timestamp_ms: 1_700_000_000_000,
            tags: BTreeMap::from([("device_id".to_owned(), "sensor-1".to_owned())]),
            fields,
            source_topic: "home/sensor-1/weather".to_owned(),
            retained,
        }
    }

    #[test]
    fn json_event_preserves_scalar_types_and_explicit_source_metadata() {
        let record = record(
            BTreeMap::from([
                ("bool".to_owned(), TelemetryValue::Boolean(false)),
                ("float".to_owned(), TelemetryValue::Float(1.0)),
                ("int".to_owned(), TelemetryValue::Integer(-2)),
                (
                    "string".to_owned(),
                    TelemetryValue::String("quote \" slash \\".to_owned()),
                ),
                ("uint".to_owned(), TelemetryValue::Unsigned(u64::MAX)),
            ]),
            Some(false),
        );
        let mut encoded = String::new();

        JsonEventEncoder.encode(&record, &mut encoded).unwrap();

        assert_eq!(
            encoded,
            r#"{"version":1,"route_id":"weather","device_id":"sensor-1","measurement":"weather station","timestamp_ms":1700000000000,"tags":{"device_id":"sensor-1"},"fields":{"bool":{"type":"boolean","value":false},"float":{"type":"float","value":1.0},"int":{"type":"integer","value":-2},"string":{"type":"string","value":"quote \" slash \\"},"uint":{"type":"unsigned","value":18446744073709551615}},"source_topic":"home/sensor-1/weather","source_metadata":{"retained":false}}"#
        );
    }

    #[test]
    fn json_event_omits_source_metadata_when_not_supplied() {
        let record = record(
            BTreeMap::from([("valid".to_owned(), TelemetryValue::Boolean(true))]),
            None,
        );
        let mut encoded = String::new();

        JsonEventEncoder.encode(&record, &mut encoded).unwrap();

        assert!(!encoded.contains("source_metadata"));
    }

    #[test]
    fn json_event_size_bound_covers_escaped_text_and_numeric_extremes() {
        let record = record(
            BTreeMap::from([
                (
                    "control\nkey".to_owned(),
                    TelemetryValue::String("quotes \" and slash \\".to_owned()),
                ),
                ("max_uint".to_owned(), TelemetryValue::Unsigned(u64::MAX)),
                ("min_int".to_owned(), TelemetryValue::Integer(i64::MIN)),
            ]),
            Some(true),
        );
        let mut encoded = String::new();

        JsonEventEncoder.encode(&record, &mut encoded).unwrap();

        assert!(encoded.len() <= JsonEventEncoder.encoded_size_upper_bound(&record));
    }

    #[test]
    fn json_event_rejects_non_finite_float_instead_of_serializing_null() {
        let record = record(
            BTreeMap::from([("bad".to_owned(), TelemetryValue::Float(f64::NAN))]),
            None,
        );
        assert!(JsonEventEncoder
            .encode(&record, &mut String::new())
            .is_err());
    }

    #[test]
    fn json_event_appends_unicode_and_escapes_control_characters() {
        let record = record(
            BTreeMap::from([(
                "\u{0}名".to_owned(),
                TelemetryValue::String("\u{1}é\n".to_owned()),
            )]),
            Some(true),
        );
        let mut encoded = "prefix".to_owned();

        JsonEventEncoder.encode(&record, &mut encoded).unwrap();
        assert!(encoded.starts_with("prefix{"));
        assert!(encoded.contains(r#""\u0000名":{"type":"string","value":"\u0001é\n"}"#));
        assert!(encoded.contains(r#""source_metadata":{"retained":true}"#));
        assert!(
            encoded.len() - "prefix".len() <= JsonEventEncoder.encoded_size_upper_bound(&record)
        );
    }
}
