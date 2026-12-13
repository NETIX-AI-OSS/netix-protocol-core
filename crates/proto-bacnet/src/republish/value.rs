use bacnet_types::enums::{ObjectType, PropertyIdentifier};
use republish_core::TelemetryValue;
use std::fmt::Write;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    Empty,
    UnsupportedTag(u8),
    Truncated,
    InvalidUtf8,
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => formatter.write_str("empty BACnet value"),
            Self::UnsupportedTag(tag) => {
                write!(formatter, "unsupported BACnet application tag {tag}")
            }
            Self::Truncated => formatter.write_str("truncated BACnet value"),
            Self::InvalidUtf8 => formatter.write_str("invalid BACnet character string"),
        }
    }
}

impl std::error::Error for DecodeError {}

pub fn decode_scalar_value(bytes: &[u8]) -> Result<TelemetryValue, DecodeError> {
    let Some(first) = bytes.first().copied() else {
        return Err(DecodeError::Empty);
    };

    let tag = first >> 4;
    let length_code = first & 0x07;

    match tag {
        0 => Ok(TelemetryValue::Text("null".to_string())),
        1 => Ok(TelemetryValue::Text((length_code != 0).to_string())),
        2 => decode_unsigned(bytes).map(|value| TelemetryValue::Number(value as f64)),
        3 => decode_signed(bytes).map(|value| TelemetryValue::Number(value as f64)),
        4 => decode_real(bytes),
        5 => decode_double(bytes),
        7 => decode_character_string(bytes),
        9 => decode_unsigned(bytes).map(|value| TelemetryValue::Text(value.to_string())),
        12 => decode_object_id(bytes).map(|(object_type, instance)| {
            TelemetryValue::Text(format!("{},{}", object_type_name(object_type), instance))
        }),
        other => Err(DecodeError::UnsupportedTag(other)),
    }
}

pub fn property_identifier_from_text(value: &str) -> Option<PropertyIdentifier> {
    let normalized = normalize_identifier(value);
    if let Ok(raw) = normalized.parse::<u32>() {
        return Some(PropertyIdentifier::from_raw(raw));
    }
    PropertyIdentifier::ALL_NAMED
        .iter()
        .find(|(name, _)| normalize_identifier(name) == normalized)
        .map(|(_, value)| *value)
}

pub fn object_type_from_text(value: &str) -> Option<ObjectType> {
    let normalized = normalize_identifier(value);
    if let Ok(raw) = normalized.parse::<u32>() {
        return Some(ObjectType::from_raw(raw));
    }
    ObjectType::ALL_NAMED
        .iter()
        .find(|(name, _)| normalize_identifier(name) == normalized)
        .map(|(_, value)| *value)
}

#[cfg(test)]
pub fn property_name(property: PropertyIdentifier) -> String {
    PropertyIdentifier::ALL_NAMED
        .iter()
        .find(|(_, value)| *value == property)
        .map(|(name, _)| name.to_ascii_lowercase())
        .unwrap_or_else(|| property.to_raw().to_string())
}

pub fn object_type_name(object_type: ObjectType) -> String {
    ObjectType::ALL_NAMED
        .iter()
        .find(|(_, value)| *value == object_type)
        .map(|(name, _)| name.to_ascii_lowercase())
        .unwrap_or_else(|| object_type.to_raw().to_string())
}

fn hex(bytes: &[u8]) -> String {
    let mut value = String::new();
    for byte in bytes {
        let _ = write!(&mut value, "{byte:02X}");
    }
    value
}

pub(crate) fn decode_unsigned(bytes: &[u8]) -> Result<u64, DecodeError> {
    let payload = application_payload(bytes)?;
    let mut value = 0u64;
    for byte in payload {
        value = (value << 8) | u64::from(*byte);
    }
    Ok(value)
}

fn decode_signed(bytes: &[u8]) -> Result<i64, DecodeError> {
    let payload = application_payload(bytes)?;
    if payload.is_empty() {
        return Ok(0);
    }
    let negative = payload[0] & 0x80 != 0;
    let mut value = if negative { -1i64 } else { 0i64 };
    for byte in payload {
        value = (value << 8) | i64::from(*byte);
    }
    Ok(value)
}

fn decode_real(bytes: &[u8]) -> Result<TelemetryValue, DecodeError> {
    let payload = application_payload(bytes)?;
    if payload.len() != 4 {
        return Err(DecodeError::Truncated);
    }
    let raw = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    Ok(TelemetryValue::Number(f32::from_bits(raw) as f64))
}

fn decode_double(bytes: &[u8]) -> Result<TelemetryValue, DecodeError> {
    let payload = application_payload(bytes)?;
    if payload.len() != 8 {
        return Err(DecodeError::Truncated);
    }
    let raw = u64::from_be_bytes([
        payload[0], payload[1], payload[2], payload[3], payload[4], payload[5], payload[6],
        payload[7],
    ]);
    Ok(TelemetryValue::Number(f64::from_bits(raw)))
}

fn decode_character_string(bytes: &[u8]) -> Result<TelemetryValue, DecodeError> {
    let payload = application_payload(bytes)?;
    if payload.is_empty() {
        return Ok(TelemetryValue::Text(String::new()));
    }
    let encoding = payload[0];
    let data = &payload[1..];
    match encoding {
        0 | 3 | 4 | 5 => std::str::from_utf8(data)
            .map(|value| TelemetryValue::Text(value.to_string()))
            .map_err(|_| DecodeError::InvalidUtf8),
        _ => Ok(TelemetryValue::Text(hex(data))),
    }
}

pub(crate) fn decode_object_id(bytes: &[u8]) -> Result<(ObjectType, u32), DecodeError> {
    let payload = application_payload(bytes)?;
    if payload.len() != 4 {
        return Err(DecodeError::Truncated);
    }
    let raw = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let object_type = ObjectType::from_raw((raw >> 22) & 0x3ff);
    let instance = raw & 0x3f_ffff;
    Ok((object_type, instance))
}

fn application_payload(bytes: &[u8]) -> Result<&[u8], DecodeError> {
    let Some(first) = bytes.first().copied() else {
        return Err(DecodeError::Empty);
    };
    let length_code = first & 0x07;
    let (offset, length) = match length_code {
        0..=4 => (1, length_code as usize),
        5 => {
            let Some(length) = bytes.get(1).copied() else {
                return Err(DecodeError::Truncated);
            };
            (2, length as usize)
        }
        _ => return Err(DecodeError::UnsupportedTag(first >> 4)),
    };
    let end = offset + length;
    if end > bytes.len() {
        return Err(DecodeError::Truncated);
    }
    Ok(&bytes[offset..end])
}

fn normalize_identifier(value: &str) -> String {
    value
        .trim()
        .chars()
        .filter(|character| !matches!(character, '_' | '-' | ' '))
        .flat_map(char::to_lowercase)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_scalar_application_values() {
        let double_raw: f64 = 1234.5678;
        let mut double_pkt = vec![(5u8 << 4) | 5u8, 8u8];
        double_pkt.extend_from_slice(&double_raw.to_bits().to_be_bytes());

        // ObjectIdentifier: AnalogInput (0), instance 7
        let oid_pkt = vec![0xC4, 0x00, 0x00, 0x00, 0x07];

        let cases: &[(&str, &[u8], TelemetryValue)] = &[
            ("null", &[0x00], TelemetryValue::Text("null".into())),
            ("bool true", &[0x11], TelemetryValue::Text("true".into())),
            ("bool false", &[0x10], TelemetryValue::Text("false".into())),
            ("unsigned", &[0x21, 42], TelemetryValue::Number(42.0)),
            ("signed -1", &[0x31, 0xFF], TelemetryValue::Number(-1.0)),
            (
                "signed -256",
                &[0x32, 0xFF, 0x00],
                TelemetryValue::Number(-256.0),
            ),
            ("signed zero-len", &[0x30], TelemetryValue::Number(0.0)),
            (
                "real 72.0",
                &[0x44, 0x42, 0x90, 0x00, 0x00],
                TelemetryValue::Number(72.0),
            ),
            ("double", &double_pkt, TelemetryValue::Number(double_raw)),
            (
                "utf8 string",
                &[0x73, 0x00, b'h', b'i'],
                TelemetryValue::Text("hi".into()),
            ),
            (
                "non-utf8 hex fallback",
                &[0x73, 0x01, 0xAB, 0xCD],
                TelemetryValue::Text("ABCD".into()),
            ),
            ("empty string", &[0x70], TelemetryValue::Text(String::new())),
            ("enumerated", &[0x91, 62], TelemetryValue::Text("62".into())),
            (
                "object id",
                &oid_pkt,
                TelemetryValue::Text("analog_input,7".into()),
            ),
        ];

        for (label, bytes, expected) in cases {
            assert_eq!(decode_scalar_value(bytes).unwrap(), *expected, "{label}");
        }
    }

    #[test]
    fn decode_scalar_rejects_malformed_inputs_and_formats_errors() {
        let cases: &[(&str, &[u8], DecodeError, &str)] = &[
            ("empty", &[], DecodeError::Empty, "empty BACnet value"),
            (
                "unsupported tag",
                &[0x60],
                DecodeError::UnsupportedTag(6),
                "unsupported BACnet application tag 6",
            ),
            (
                "unsupported length code",
                &[0x26],
                DecodeError::UnsupportedTag(2),
                "unsupported BACnet application tag 2",
            ),
            (
                "truncated extended len",
                &[0x55],
                DecodeError::Truncated,
                "truncated BACnet value",
            ),
            (
                "truncated double",
                &[0x55, 0x08, 0, 0, 0, 0],
                DecodeError::Truncated,
                "truncated BACnet value",
            ),
            (
                "truncated real",
                &[0x42, 0, 0],
                DecodeError::Truncated,
                "truncated BACnet value",
            ),
            (
                "truncated object id",
                &[0xC2, 0, 0],
                DecodeError::Truncated,
                "truncated BACnet value",
            ),
            (
                "invalid utf8",
                &[0x73, 0x00, 0xFF, 0xFE],
                DecodeError::InvalidUtf8,
                "invalid BACnet character string",
            ),
        ];

        for (label, bytes, expected, display) in cases {
            let err = decode_scalar_value(bytes).unwrap_err();
            assert_eq!(err, *expected, "{label}");
            assert_eq!(err.to_string(), *display, "{label}");
        }
    }

    #[test]
    fn maps_named_and_numeric_object_types_and_properties() {
        assert_eq!(
            property_identifier_from_text("present value"),
            Some(PropertyIdentifier::PRESENT_VALUE)
        );
        assert_eq!(
            property_identifier_from_text("85"),
            Some(PropertyIdentifier::PRESENT_VALUE)
        );
        assert_eq!(property_identifier_from_text("not_a_prop"), None);
        assert_eq!(
            property_name(PropertyIdentifier::PRESENT_VALUE),
            "present_value"
        );

        assert_eq!(
            object_type_from_text("analog_input"),
            Some(ObjectType::ANALOG_INPUT)
        );
        assert_eq!(object_type_from_text("0"), Some(ObjectType::ANALOG_INPUT));
        assert_eq!(object_type_from_text("1"), Some(ObjectType::ANALOG_OUTPUT));
        assert_eq!(object_type_from_text("not_an_object"), None);

        for raw in 0..=0x3ff {
            assert!(!object_type_name(ObjectType::from_raw(raw)).is_empty());
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    fn no_name(_: ObjectType) -> String {
        String::new()
    }

    // Any outcome decode_character_string can produce; it is proved on its own below.
    fn any_character_string(_: &[u8]) -> Result<TelemetryValue, DecodeError> {
        if kani::any() {
            Ok(TelemetryValue::Text(String::new()))
        } else {
            Err(DecodeError::InvalidUtf8)
        }
    }

    // 10 bytes holds the longest fixed-size value (Double: tag, extended length, 8 payload bytes).
    // Text rendering is stubbed (crate::kani_stubs); object_type_name has a unit test over every 10-bit type.
    #[kani::proof]
    #[kani::stub(decode_character_string, any_character_string)]
    #[kani::stub(object_type_name, no_name)]
    #[kani::stub(core::fmt::write, crate::kani_stubs::fmt_write)]
    #[kani::stub(std::fmt::format, crate::kani_stubs::format)]
    #[kani::stub(core::fmt::Formatter::pad, crate::kani_stubs::pad)]
    #[kani::stub(core::fmt::Formatter::pad_integral, crate::kani_stubs::pad_integral)]
    #[kani::unwind(11)]
    fn decode_scalar_value_never_panics() {
        let buf: [u8; 10] = kani::any();
        let len = kani::any_where(|len: &usize| *len <= buf.len());
        let result = decode_scalar_value(&buf[..len]);
        kani::cover!(matches!(result, Ok(TelemetryValue::Number(_))));
        kani::cover!(matches!(result, Ok(TelemetryValue::Text(_))));
        kani::cover!(result == Err(DecodeError::Truncated));
        std::mem::forget(result);
    }

    // 6 bytes covers the short form, the extended form, both charset branches and invalid UTF-8.
    #[kani::proof]
    #[kani::stub(core::fmt::write, crate::kani_stubs::fmt_write)]
    #[kani::unwind(7)]
    fn decode_character_string_never_panics() {
        let buf: [u8; 6] = kani::any();
        let len = kani::any_where(|len: &usize| *len <= buf.len());
        let result = decode_character_string(&buf[..len]);
        kani::cover!(matches!(&result, Ok(TelemetryValue::Text(text)) if !text.is_empty()));
        kani::cover!(result == Err(DecodeError::InvalidUtf8));
        std::mem::forget(result);
    }

    // 260 bytes admits every one-byte extended length (0..=255) with its full payload.
    #[kani::proof]
    fn application_payload_is_the_declared_window() {
        let buf: [u8; 260] = kani::any();
        let len = kani::any_where(|len: &usize| *len <= buf.len());
        let bytes = &buf[..len];
        if let Ok(payload) = application_payload(bytes) {
            let length_code = bytes[0] & 0x07;
            let (offset, declared) = if length_code <= 4 {
                (1, length_code as usize)
            } else {
                (2, bytes[1] as usize)
            };
            assert!(payload.len() == declared);
            assert!(std::ptr::eq(payload.as_ptr(), bytes[offset..].as_ptr()));
            kani::cover!(declared == 255);
        }
    }
}
