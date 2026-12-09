//! BACnet/IP protocol adapter, the reference implementation of the generic simulator/republisher protocol traits.

use proto_api::{BrowseKind, Capabilities, DiscoveryKind, FieldSpec};

/// Registry id used in simulator config (`protocol = "bacnet"`) and the republisher protocol picker.
pub const ID: &str = "bacnet";

/// BACnet object types accepted as point addressing.
pub const OBJECT_TYPES: &[&str] = &[
    "analog_input",
    "analog_output",
    "analog_value",
    "binary_input",
    "binary_output",
    "binary_value",
    "multi_state_input",
    "multi_state_output",
    "multi_state_value",
];

/// The protocol's declarative capabilities, shared by the simulator and republisher sides so the UI can render BACnet controls without hard-coding.
pub fn capabilities() -> Capabilities {
    Capabilities {
        id: "bacnet",
        display_name: "BACnet/IP",
        discovery: DiscoveryKind::Broadcast,
        browse: BrowseKind::ObjectList,
        connection_fields: vec![
            FieldSpec::text("interface", "Network interface (IPv4)")
                .with_help("blank = first NIC; use with discover_all_interfaces"),
            FieldSpec::bool(
                "discover_all_interfaces",
                "Discover on all interfaces",
                false,
            ),
            FieldSpec::enumeration(
                "bind_failure_policy",
                "Bind failure policy",
                &["skip", "strict"],
                "skip",
            ),
            FieldSpec::u32("port", "Local UDP port", 0).with_help("0 = ephemeral"),
            FieldSpec::text("broadcast_address", "Broadcast address").with_help("255.255.255.255"),
            FieldSpec::text("bbmd_address", "BBMD address")
                .with_help("optional foreign-device BBMD"),
            FieldSpec::u32("bbmd_port", "BBMD port", 47808),
            FieldSpec::u32("bbmd_ttl_secs", "BBMD TTL (s)", 300),
            FieldSpec::u32("discovery_window_ms", "Discovery window (ms)", 3000),
            FieldSpec::u32("apdu_timeout_ms", "APDU timeout (ms)", 2000),
            FieldSpec::u32("poll_concurrency", "Poll concurrency", 8),
            FieldSpec::u32("device_backoff_max_secs", "Device backoff max (s)", 300),
        ],
        addressing_fields: vec![
            FieldSpec::u32("device_instance", "Device instance", 0),
            FieldSpec::enumeration("object_type", "Object type", OBJECT_TYPES, "analog_input"),
            FieldSpec::u32("object_instance", "Object instance", 0),
            FieldSpec::text("property", "Property").with_help("present_value"),
        ],
        default_port: 47808,
    }
}

#[cfg(feature = "sim")]
mod sim;

/// Register the BACnet simulator adapter with a [`sim_core::SimRegistry`].
#[cfg(feature = "sim")]
pub fn register_sim(registry: &mut sim_core::SimRegistry) {
    registry.register(ID, sim::sim_factory);
}

#[cfg(feature = "republish")]
mod republish;

#[cfg(feature = "republish")]
pub mod fuzz_support;

#[cfg(feature = "republish")]
pub use republish::test_support;

#[cfg(feature = "republish")]
pub use republish::value::{decode_scalar_value, DecodeError};

/// Register the BACnet republisher adapter with a [`republish_core::RepublishRegistry`].
#[cfg(feature = "republish")]
pub fn register_republish(registry: &mut republish_core::RepublishRegistry) {
    registry.register(ID, republish::republish_factory);
}

// Formatting dispatches through function pointers CBMC cannot bound; harnesses that build text swap these in,
// so they prove the logic around formatting, not std's formatter (see FORMAL.md).
#[cfg(kani)]
mod kani_stubs {
    pub fn fmt_write(_: &mut dyn std::fmt::Write, _: std::fmt::Arguments<'_>) -> std::fmt::Result {
        Ok(())
    }

    pub fn format(_: std::fmt::Arguments<'_>) -> String {
        String::new()
    }

    // The where clause makes 'a early-bound, matching Formatter<'a>'s generic count for kani::stub.
    pub fn pad<'a>(_: &mut std::fmt::Formatter<'a>, _: &str) -> std::fmt::Result
    where
        'a: 'a,
    {
        Ok(())
    }

    pub fn pad_integral<'a>(
        _: &mut std::fmt::Formatter<'a>,
        _: bool,
        _: &str,
        _: &str,
    ) -> std::fmt::Result
    where
        'a: 'a,
    {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto_api::{CapabilitiesDto, FieldKind};

    #[test]
    fn capabilities_round_trip_through_wire_dto() {
        let caps = capabilities();
        let json = serde_json::to_value(&caps).unwrap();
        assert_eq!(json["id"], ID);
        assert_eq!(json["discovery"], "broadcast");
        assert_eq!(json["browse"], "object_list");
        assert_eq!(json["default_port"], 47808);
        let back: CapabilitiesDto = serde_json::from_value(json).unwrap();
        assert_eq!(back, caps.to_dto());
        // The object-type pick-list must survive the wire with its options and default intact.
        let object_type = back
            .addressing_fields
            .iter()
            .find(|f| f.key == "object_type")
            .unwrap();
        let options: Vec<String> = OBJECT_TYPES.iter().map(|s| s.to_string()).collect();
        assert_eq!(object_type.kind, FieldKind::Enum(options));
        assert_eq!(object_type.default, Some(serde_json::json!("analog_input")));
    }
}
