//! oBIX 1.1 protocol driver and adapter for the generic simulator and republisher.

pub mod client;
pub mod error;
pub mod model;
pub mod types;
pub mod xml;

pub use client::{
    alarm_filter, batch_read_el, history_filter, href_key, path_of, rel, watch_in,
    watch_out_values, with_slash, ObixClient, ObixConfig,
};
pub use error::{err_to_error, ObixError, Result};
pub use types::{
    About, DataType, DiscoveredNode, ExportFormat, HistorySample, Lobby, NodeKind, ObixValue,
    Point, PointKind, PointStatus, RemoteAlarm, RemoteHistory, WatchOps,
};
pub use xml::{
    format_abstime, format_reltime, parse, parse_abstime, parse_reltime, parse_with_limits, El,
    XmlLimits, OBIX_NS,
};

use proto_api::{BrowseKind, Capabilities, DiscoveryKind, FieldSpec};

/// Registry id used in simulator config (`protocol = "obix"`) and the republisher protocol picker.
pub const ID: &str = "obix";

/// Declarative protocol capabilities for oBIX 1.1 endpoints.
pub fn capabilities() -> Capabilities {
    Capabilities {
        id: ID,
        display_name: "oBIX",
        discovery: DiscoveryKind::EndpointQuery,
        browse: BrowseKind::AddressSpace,
        connection_fields: vec![
            FieldSpec::text("url", "URL").with_help("https://station/obix/"),
            FieldSpec::text("username", "Username"),
            FieldSpec::secret("password", "Password"),
            FieldSpec::bool("insecure_tls", "Insecure TLS", false),
            FieldSpec::u32("timeout_ms", "Timeout (ms)", 10_000),
            FieldSpec::bool("batch", "Use Batch Read", true),
            FieldSpec::u32("discover_depth", "Discover depth", 3),
            FieldSpec::u32("browse_depth", "Browse depth", 3),
            FieldSpec::u32("browse_limit", "Browse limit", 500),
        ],
        addressing_fields: vec![
            FieldSpec::text("path", "Point path").with_help("/obix/config/Device/Point/"),
            FieldSpec::enumeration(
                "data_type",
                "Data type",
                &["real", "bool", "int", "str", "enum"],
                "real",
            ),
        ],
        default_port: 8080,
    }
}

#[cfg(feature = "sim")]
mod sim;

/// Register the oBIX simulator adapter with a [`sim_core::SimRegistry`].
#[cfg(feature = "sim")]
pub fn register_sim(registry: &mut sim_core::SimRegistry) {
    registry.register(ID, sim::sim_factory);
}

#[cfg(feature = "republish")]
mod republish;

/// Register the oBIX republisher adapter with a [`republish_core::RepublishRegistry`].
#[cfg(feature = "republish")]
pub fn register_republish(registry: &mut republish_core::RepublishRegistry) {
    registry.register(ID, republish::republish_factory);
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
        assert_eq!(json["display_name"], "oBIX");
        assert_eq!(json["discovery"], "endpoint_query");
        assert_eq!(json["browse"], "address_space");
        assert_eq!(json["default_port"], 8080);

        let back: CapabilitiesDto = serde_json::from_value(json).unwrap();
        assert_eq!(back, caps.to_dto());
        assert!(!back.connection_fields.iter().any(|f| f.key == "watch"));

        let password = back
            .connection_fields
            .iter()
            .find(|f| f.key == "password")
            .unwrap();
        assert_eq!(password.kind, FieldKind::Secret);

        let timeout = back
            .connection_fields
            .iter()
            .find(|f| f.key == "timeout_ms")
            .unwrap();
        assert_eq!(timeout.kind, FieldKind::U32);
        assert_eq!(timeout.default, Some(serde_json::json!(10_000)));

        let dt = back
            .addressing_fields
            .iter()
            .find(|f| f.key == "data_type")
            .unwrap();
        assert_eq!(
            dt.kind,
            FieldKind::Enum(vec![
                "real".into(),
                "bool".into(),
                "int".into(),
                "str".into(),
                "enum".into(),
            ])
        );
        assert_eq!(dt.default, Some(serde_json::json!("real")));
    }
}
