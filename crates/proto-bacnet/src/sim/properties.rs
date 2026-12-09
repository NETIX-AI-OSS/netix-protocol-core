use std::collections::HashMap;

use bacnet_rs::object::{ObjectIdentifier, ObjectType, PropertyIdentifier};
use bacnet_rs::property::{self, PropertyValue};
use bacnet_rs::service::{ReadPropertyRequest, ReadPropertyResponse};
use proto_api::PointValue as NeutralValue;
use sim_core::Simulation;

use crate::sim::registry::{DeviceEntry, PointEntry};

use super::{MAX_APDU_LENGTH, MODEL_NAME, VENDOR_ID, VENDOR_NAME};

/// A lightweight description of a single property read operation.
pub(crate) struct PropertyRead {
    pub object_identifier: ObjectIdentifier,
    pub property_identifier: PropertyIdentifier,
    pub property_array_index: Option<u32>,
}

impl PropertyRead {
    pub fn from_request(request: &ReadPropertyRequest) -> Self {
        Self {
            object_identifier: request.object_identifier,
            property_identifier: request.property_identifier,
            property_array_index: request.property_array_index,
        }
    }
}

/// Converts a neutral simulation value to its BACnet property representation; the engine only produces Float/Bool/UInt, Int/Text are mapped best-effort.
fn neutral_to_property(value: NeutralValue) -> PropertyValue {
    match value {
        NeutralValue::Float(v) => PropertyValue::Real(v as f32),
        NeutralValue::Bool(b) => PropertyValue::Boolean(b),
        NeutralValue::UInt(u) => PropertyValue::Unsigned(u),
        NeutralValue::Int(i) => PropertyValue::Real(i as f32),
        NeutralValue::Text(s) => PropertyValue::CharacterString(s),
    }
}

/// Encodes a point's `present_value`: BACnet models a Binary object's as an Enumerated (0/1), not an Application Boolean, so polling clients read numeric not `"true"`/`"false"`.
fn present_value_property(object_type: ObjectType, value: NeutralValue) -> PropertyValue {
    if let NeutralValue::Bool(state) = value {
        if matches!(
            object_type,
            ObjectType::BinaryInput | ObjectType::BinaryOutput | ObjectType::BinaryValue
        ) {
            return PropertyValue::Enumerated(u32::from(state));
        }
    }
    neutral_to_property(value)
}

pub fn handle_read_property(
    service_data: &[u8],
    devices: &[DeviceEntry],
    simulation: &Simulation,
) -> Option<Vec<u8>> {
    let request = ReadPropertyRequest::decode(service_data).ok()?;
    let value = resolve_property_read(&PropertyRead::from_request(&request), devices, simulation)?;
    let response = ReadPropertyResponse {
        object_identifier: request.object_identifier,
        property_identifier: request.property_identifier,
        property_array_index: request.property_array_index,
        property_values: vec![value],
    };
    let mut ack = Vec::new();
    response.encode(&mut ack).ok()?;
    Some(ack)
}

fn index_devices_by_id(devices: &[DeviceEntry]) -> HashMap<u32, &DeviceEntry> {
    devices.iter().map(|d| (d.device_id, d)).collect()
}

pub(crate) fn resolve_property_read(
    read: &PropertyRead,
    devices: &[DeviceEntry],
    simulation: &Simulation,
) -> Option<PropertyValue> {
    let object_type = read.object_identifier.object_type;
    let instance = read.object_identifier.instance;

    if object_type == ObjectType::Device {
        let index = index_devices_by_id(devices);
        let device = index.get(&instance)?;
        return read_device_property(device, read.property_identifier, read.property_array_index);
    }

    for device in devices {
        let Some(point) = device.find_point(object_type, instance) else {
            continue;
        };
        return read_point_property(
            simulation,
            device.device_id,
            &device.name,
            point,
            read.property_identifier,
        );
    }

    None
}

pub(crate) fn encode_property_value_bytes(value: &PropertyValue) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    property::encode_property_value(value, &mut bytes).ok()?;
    Some(bytes)
}

fn read_device_property(
    device: &DeviceEntry,
    property: PropertyIdentifier,
    array_index: Option<u32>,
) -> Option<PropertyValue> {
    match property {
        PropertyIdentifier::ObjectList => match array_index {
            Some(0) => Some(PropertyValue::Unsigned(device.object_list_len() as u64)),
            Some(index) => {
                let (object_type, instance) = device.object_list_entry(index)?;
                Some(PropertyValue::ObjectIdentifier(ObjectIdentifier::new(
                    object_type,
                    instance,
                )))
            }
            None => None,
        },
        PropertyIdentifier::ObjectName => Some(PropertyValue::CharacterString(device.name.clone())),
        PropertyIdentifier::ObjectIdentifier => Some(PropertyValue::ObjectIdentifier(
            ObjectIdentifier::new(ObjectType::Device, device.device_id),
        )),
        PropertyIdentifier::VendorIdentifier => Some(PropertyValue::Unsigned(VENDOR_ID as u64)),
        PropertyIdentifier::VendorName => Some(PropertyValue::CharacterString(VENDOR_NAME.into())),
        PropertyIdentifier::ModelName => Some(PropertyValue::CharacterString(MODEL_NAME.into())),
        PropertyIdentifier::MaxApduLengthAccepted => {
            Some(PropertyValue::Unsigned(MAX_APDU_LENGTH as u64))
        }
        // 4 = NoSegmentation. Clients should chunk RPMs; the server does not segment.
        PropertyIdentifier::SegmentationSupported => Some(PropertyValue::Enumerated(4)),
        _ => None,
    }
}

fn read_point_property(
    simulation: &Simulation,
    device_id: u32,
    device_name: &str,
    point: &PointEntry,
    property: PropertyIdentifier,
) -> Option<PropertyValue> {
    match property {
        PropertyIdentifier::ObjectName => Some(PropertyValue::CharacterString(format!(
            "{} {}",
            device_name,
            point.label.replace('_', " ")
        ))),
        PropertyIdentifier::Description => {
            Some(PropertyValue::CharacterString(point.label.clone()))
        }
        PropertyIdentifier::PresentValue => simulation
            .neutral_value(device_id, &point.object_type_str, point.instance)
            .map(|value| present_value_property(point.object_type, value)),
        PropertyIdentifier::Units => Some(PropertyValue::Enumerated(point.units)),
        PropertyIdentifier::ObjectIdentifier => Some(PropertyValue::ObjectIdentifier(
            ObjectIdentifier::new(point.object_type, point.instance),
        )),
        PropertyIdentifier::ObjectType => {
            let raw: u32 = point.object_type.into();
            Some(PropertyValue::Enumerated(raw))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::registry::build_device_registry;
    use bacnet_rs::object::ObjectType;
    use sim_core::config::{
        AssetInstanceSpec, AssetTemplate, BuildingConfig, IdPolicy, SeasonalityConfig,
        SimulatorConfig, TemplatePointSpec, WeeklySchedule,
    };
    use sim_core::simulation::profiles::ProfileSpec;
    use sim_core::Simulation;
    use std::collections::HashMap;

    fn single_device_config(points: Vec<TemplatePointSpec>) -> SimulatorConfig {
        let mut templates = HashMap::new();
        templates.insert(
            "tpl".to_string(),
            AssetTemplate {
                description: String::new(),
                points,
            },
        );
        SimulatorConfig {
            building: BuildingConfig {
                name: "Test Building".into(),
                location: None,
                timezone: None,
            },
            seasonality: SeasonalityConfig {
                weekly_schedule: WeeklySchedule {
                    weekday_occupancy: vec![],
                    weekend_occupancy: vec![],
                },
            },
            id_policy: IdPolicy {
                device_id_base: 1000,
                per_template_block: 100,
            },
            templates,
            instances: vec![AssetInstanceSpec {
                template: "tpl".into(),
                name_prefix: "DEV".into(),
                zone: None,
                count: 1,
            }],
            protocols: vec![],
        }
    }

    fn make_simulation_and_registry(
        points: Vec<TemplatePointSpec>,
    ) -> (Simulation, Vec<DeviceEntry>) {
        let cfg = single_device_config(points);
        let sim = Simulation::new(&cfg).expect("simulation");
        let registry = build_device_registry(&sim.devices);
        (sim, registry)
    }

    fn pt(
        label: &str,
        object_type: &str,
        units: Option<&str>,
        profile: ProfileSpec,
    ) -> TemplatePointSpec {
        TemplatePointSpec {
            label: label.into(),
            object_type: object_type.into(),
            units: units.map(|u| u.to_string()),
            profile,
        }
    }

    #[test]
    fn device_object_name_returns_device_name() {
        let (sim, registry) = make_simulation_and_registry(vec![pt(
            "sat",
            "analog_input",
            None,
            ProfileSpec::Constant { value: 20.0 },
        )]);
        let device = &registry[0];
        let read = PropertyRead {
            object_identifier: ObjectIdentifier::new(ObjectType::Device, device.device_id),
            property_identifier: PropertyIdentifier::ObjectName,
            property_array_index: None,
        };
        let result = resolve_property_read(&read, &registry, &sim);
        assert!(
            matches!(result, Some(PropertyValue::CharacterString(ref s)) if s.starts_with("DEV"))
        );
    }

    #[test]
    fn device_vendor_and_max_apdu_and_segmentation() {
        let (sim, registry) = make_simulation_and_registry(vec![pt(
            "sat",
            "analog_input",
            None,
            ProfileSpec::Constant { value: 20.0 },
        )]);
        let device = &registry[0];
        let mk = |prop| PropertyRead {
            object_identifier: ObjectIdentifier::new(ObjectType::Device, device.device_id),
            property_identifier: prop,
            property_array_index: None,
        };
        assert_eq!(
            resolve_property_read(&mk(PropertyIdentifier::VendorIdentifier), &registry, &sim),
            Some(PropertyValue::Unsigned(VENDOR_ID as u64))
        );
        assert_eq!(
            resolve_property_read(&mk(PropertyIdentifier::VendorName), &registry, &sim),
            Some(PropertyValue::CharacterString(VENDOR_NAME.into()))
        );
        assert_eq!(
            resolve_property_read(&mk(PropertyIdentifier::ModelName), &registry, &sim),
            Some(PropertyValue::CharacterString(MODEL_NAME.into()))
        );
        assert_eq!(
            resolve_property_read(
                &mk(PropertyIdentifier::MaxApduLengthAccepted),
                &registry,
                &sim
            ),
            Some(PropertyValue::Unsigned(MAX_APDU_LENGTH as u64))
        );
        assert_eq!(
            resolve_property_read(
                &mk(PropertyIdentifier::SegmentationSupported),
                &registry,
                &sim
            ),
            Some(PropertyValue::Enumerated(4))
        );
    }

    #[test]
    fn device_object_list_index_0_returns_count() {
        let (sim, registry) = make_simulation_and_registry(vec![
            pt(
                "sat",
                "analog_input",
                None,
                ProfileSpec::Constant { value: 20.0 },
            ),
            pt(
                "rat",
                "analog_input",
                None,
                ProfileSpec::Constant { value: 22.0 },
            ),
        ]);
        let device = &registry[0];
        let read = PropertyRead {
            object_identifier: ObjectIdentifier::new(ObjectType::Device, device.device_id),
            property_identifier: PropertyIdentifier::ObjectList,
            property_array_index: Some(0),
        };
        assert_eq!(
            resolve_property_read(&read, &registry, &sim),
            Some(PropertyValue::Unsigned(2))
        );
    }

    #[test]
    fn point_present_value_real_and_units_and_object_type() {
        let (sim, registry) = make_simulation_and_registry(vec![pt(
            "temp",
            "analog_input",
            Some("degrees_celsius"),
            ProfileSpec::Constant { value: 42.0 },
        )]);
        let device = &registry[0];
        let point = device.find_point(ObjectType::AnalogInput, 1).unwrap();
        assert!(matches!(
            read_point_property(
                &sim,
                device.device_id,
                &device.name,
                point,
                PropertyIdentifier::PresentValue
            ),
            Some(PropertyValue::Real(_))
        ));
        assert_eq!(
            read_point_property(
                &sim,
                device.device_id,
                &device.name,
                point,
                PropertyIdentifier::Units
            ),
            Some(PropertyValue::Enumerated(62))
        );
        // AnalogInput raw value = 0
        assert_eq!(
            read_point_property(
                &sim,
                device.device_id,
                &device.name,
                point,
                PropertyIdentifier::ObjectType
            ),
            Some(PropertyValue::Enumerated(0))
        );
    }

    #[test]
    fn point_present_value_unsigned_for_multi_state() {
        let (sim, registry) = make_simulation_and_registry(vec![pt(
            "mode",
            "multi_state_value",
            None,
            ProfileSpec::ConstantState { value: 3 },
        )]);
        let device = &registry[0];
        let point = device.find_point(ObjectType::MultiStateValue, 1).unwrap();
        assert!(matches!(
            read_point_property(
                &sim,
                device.device_id,
                &device.name,
                point,
                PropertyIdentifier::PresentValue
            ),
            Some(PropertyValue::Unsigned(_))
        ));
    }

    #[test]
    fn point_present_value_enumerated_for_binary() {
        // BinaryPV serves as Enumerated 0/1, not Boolean, so it's numeric.
        let (sim, registry) = make_simulation_and_registry(vec![pt(
            "run",
            "binary_input",
            None,
            ProfileSpec::ConstantBool { value: true },
        )]);
        let device = &registry[0];
        let point = device.find_point(ObjectType::BinaryInput, 1).unwrap();
        assert_eq!(
            read_point_property(
                &sim,
                device.device_id,
                &device.name,
                point,
                PropertyIdentifier::PresentValue
            ),
            Some(PropertyValue::Enumerated(1))
        );
    }

    #[test]
    fn resolve_returns_none_for_unknown_device_id() {
        let (sim, registry) = make_simulation_and_registry(vec![pt(
            "sat",
            "analog_input",
            None,
            ProfileSpec::Constant { value: 20.0 },
        )]);
        let read = PropertyRead {
            object_identifier: ObjectIdentifier::new(ObjectType::Device, 99999),
            property_identifier: PropertyIdentifier::ObjectName,
            property_array_index: None,
        };
        assert!(resolve_property_read(&read, &registry, &sim).is_none());
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    fn device_with_points(count: usize) -> DeviceEntry {
        DeviceEntry {
            device_id: kani::any(),
            name: String::new(),
            points: (0..count)
                .map(|instance| PointEntry {
                    object_type: ObjectType::AnalogInput,
                    object_type_str: String::new(),
                    instance: instance as u32,
                    label: String::new(),
                    units: 0,
                })
                .collect(),
        }
    }

    // The array index comes straight from a client's ReadProperty(Multiple) request; devices of 0..=3 points.
    #[kani::proof]
    #[kani::unwind(5)]
    fn object_list_read_handles_any_array_index() {
        for count in 0..=3u32 {
            let device = device_with_points(count as usize);
            let index: Option<u32> = kani::any();
            let value = read_device_property(&device, PropertyIdentifier::ObjectList, index);
            match index {
                None => assert!(value.is_none()),
                Some(0) => assert!(
                    matches!(value, Some(PropertyValue::Unsigned(n)) if n == u64::from(count))
                ),
                Some(i) if i <= count => assert!(
                    matches!(value, Some(PropertyValue::ObjectIdentifier(id)) if id.instance == i - 1)
                ),
                Some(_) => assert!(value.is_none()),
            }
            kani::cover!(count == 3 && index == Some(3));
            std::mem::forget(value);
        }
    }

    // 12 bytes covers an object identifier, a 4-byte property id and a 4-byte array index with tags.
    #[kani::proof]
    #[kani::stub(core::fmt::write, crate::kani_stubs::fmt_write)]
    #[kani::unwind(13)]
    fn read_property_request_decode_never_panics() {
        let buf: [u8; 12] = kani::any();
        let len = kani::any_where(|len: &usize| *len <= buf.len());
        let request = ReadPropertyRequest::decode(&buf[..len]);
        kani::cover!(request.is_ok());
    }

    // The simulator encodes with encode_property_value_bytes; the republisher decodes with value.rs.
    #[cfg(feature = "republish")]
    mod round_trip {
        use super::*;
        use crate::republish::value::{decode_object_id, decode_scalar_value, decode_unsigned};
        use republish_core::TelemetryValue;

        fn encode(value: PropertyValue) -> Vec<u8> {
            let Some(bytes) = encode_property_value_bytes(&value) else {
                panic!("encoding failed");
            };
            bytes
        }

        fn decoded_text(value: PropertyValue) -> String {
            let Ok(TelemetryValue::Text(text)) = decode_scalar_value(&encode(value)) else {
                panic!("value did not decode to text");
            };
            text
        }

        #[kani::proof]
        #[kani::unwind(10)]
        fn real_round_trips() {
            let real: f32 = kani::any();
            let Ok(TelemetryValue::Number(number)) =
                decode_scalar_value(&encode(PropertyValue::Real(real)))
            else {
                panic!("Real did not decode to a number");
            };
            assert!(
                number.to_bits() == (real as f64).to_bits() || (real.is_nan() && number.is_nan())
            );
        }

        #[kani::proof]
        #[kani::unwind(10)]
        fn unsigned_round_trips() {
            let unsigned: u64 = kani::any();
            let bytes = encode(PropertyValue::Unsigned(unsigned));
            assert!(bytes[0] >> 4 == 2);
            assert!(decode_unsigned(&bytes) == Ok(unsigned));
        }

        #[kani::proof]
        #[kani::unwind(10)]
        fn enumerated_round_trips() {
            let enumerated: u32 = kani::any();
            let bytes = encode(PropertyValue::Enumerated(enumerated));
            assert!(bytes[0] >> 4 == 9);
            assert!(decode_unsigned(&bytes) == Ok(u64::from(enumerated)));
        }

        // Rendering the bool as text goes through std's Formatter, which Kani 0.68 cannot model; see FORMAL.md.
        #[kani::proof]
        #[kani::unwind(4)]
        fn boolean_encodes_as_the_tag_the_decoder_reads() {
            let boolean: bool = kani::any();
            let bytes = encode(PropertyValue::Boolean(boolean));
            assert!(bytes[..] == [0x10 | u8::from(boolean)]);
        }

        #[kani::proof]
        #[kani::unwind(10)]
        fn object_identifier_round_trips() {
            let raw_type = kani::any_where(|raw: &u32| *raw <= 0x3ff);
            let instance = kani::any_where(|instance: &u32| *instance <= 0x3f_ffff);
            let id = ObjectIdentifier::new(ObjectType::from(raw_type), instance);
            let Ok((object_type, decoded_instance)) =
                decode_object_id(&encode(PropertyValue::ObjectIdentifier(id)))
            else {
                panic!("object identifier did not decode");
            };
            assert!(object_type.to_raw() == raw_type);
            assert!(decoded_instance == instance);
        }

        // The string round trip is proved in two halves that meet at the wire layout
        // [tag | length, (extended length,) charset 0, text]: one Vec-backed encode plus decode is beyond the budget.
        fn wire_layout<const N: usize>(text: &[u8; N]) -> ([u8; 7], usize) {
            let mut frame = [0u8; 7];
            let header = if N + 1 <= 4 {
                frame[0] = 0x70 | (N as u8 + 1);
                1
            } else {
                frame[0] = 0x75;
                frame[1] = N as u8 + 1;
                2
            };
            frame[header + 1..header + 1 + N].copy_from_slice(text);
            (frame, header + 1 + N)
        }

        // The encoder copies text bytes verbatim, so ASCII content pins the layout; unwind 8 covers the 7-byte compare.
        fn character_string_encodes_to_wire_layout<const N: usize>() {
            let buf: [u8; N] = kani::any();
            kani::assume(buf.iter().all(u8::is_ascii));
            let Ok(text) = std::str::from_utf8(&buf) else {
                panic!("ASCII is UTF-8");
            };
            let bytes = encode(PropertyValue::CharacterString(text.to_string()));
            let (frame, len) = wire_layout(&buf);
            assert!(bytes[..] == frame[..len]);
        }

        // The decoder returns exactly the text for any valid UTF-8 and InvalidUtf8 otherwise.
        fn character_string_decodes_from_wire_layout<const N: usize>() {
            let buf: [u8; N] = kani::any();
            let (frame, len) = wire_layout(&buf);
            let decoded = decode_scalar_value(&frame[..len]);
            match std::str::from_utf8(&buf) {
                Ok(_) => {
                    assert!(
                        matches!(&decoded, Ok(TelemetryValue::Text(text)) if text.as_bytes() == buf)
                    )
                }
                Err(_) => {
                    assert!(decoded == Err(crate::republish::value::DecodeError::InvalidUtf8))
                }
            }
            kani::cover!(buf[0] >= 0x80 && decoded.is_ok());
        }

        // 3 bytes is the longest text in the short form (charset byte + 3 = length code 4).
        #[kani::proof]
        #[kani::unwind(8)]
        fn character_string_3_bytes_encode() {
            character_string_encodes_to_wire_layout::<3>();
        }

        #[kani::proof]
        #[kani::stub(core::fmt::write, crate::kani_stubs::fmt_write)]
        #[kani::unwind(5)]
        fn character_string_3_bytes_decode() {
            character_string_decodes_from_wire_layout::<3>();
        }

        // 4 bytes is the shortest text that takes the extended length.
        #[kani::proof]
        #[kani::unwind(8)]
        fn character_string_4_bytes_encode() {
            character_string_encodes_to_wire_layout::<4>();
        }

        #[kani::proof]
        #[kani::stub(core::fmt::write, crate::kani_stubs::fmt_write)]
        #[kani::unwind(6)]
        fn character_string_4_bytes_decode() {
            character_string_decodes_from_wire_layout::<4>();
        }
    }
}
