//! BACnet/IP republisher adapter: Who-Is discovery, object-list browse, and ReadProperty(Multiple) polling, mapped onto the generic republisher trait.

mod refresh;
pub mod value;

#[cfg(feature = "republish")]
pub mod test_support;

use std::collections::{HashMap, HashSet};
use std::net::Ipv4Addr;
use std::time::Duration;

use anyhow::{anyhow, Context as _, Result};
use bacnet_client::client::BACnetClient;
use bacnet_services::who_is::DeviceInstanceRange;
use bacnet_transport::bip::{BipTransport, ForeignDeviceConfig, DEFAULT_BACNET_PORT};
use bacnet_transport::bvll::encode_bip_mac;
use bacnet_types::constructed::{PropertyReference, ReadAccessSpecification};
use bacnet_types::enums::{ObjectType, PropertyIdentifier};
use bacnet_types::primitives::ObjectIdentifier;
use futures_util::stream::{self, StreamExt};
use proto_api::{Addressing, Capabilities};
use republish_core::model::{
    json_scalar, now_millis, BrowseOutcome, DiscoverOutcome, DiscoveredDevice, DiscoveredPoint,
    PointConfig, PointFailure, PointSample, PollOutcome, RefreshOutcome,
};
use republish_core::network::{ipv4_interfaces, NetworkInterface};
use republish_core::RepublishProtocol;

use refresh::refresh_device_table;
use value::{
    decode_object_id, decode_scalar_value, decode_unsigned, object_type_from_text,
    object_type_name, property_identifier_from_text,
};

type BacnetIpClient = BACnetClient<BipTransport>;

const DISCOVERY_BROADCAST_PASSES: usize = 3;
pub(crate) const MAX_BROWSE_OBJECTS: usize = 512;

pub struct BacnetRepublishProtocol {
    caps: Capabilities,
    session: tokio::sync::Mutex<Option<PollSession>>,
}

struct PollSession {
    fingerprint: ConnFingerprint,
    bind_interface: Ipv4Addr,
    client: BacnetIpClient,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ConnFingerprint {
    interface: Ipv4Addr,
    port: u16,
    broadcast: Ipv4Addr,
    discovery_window_ms: u64,
    apdu_timeout_ms: u64,
    bbmd: Option<(Ipv4Addr, u16, u16)>,
}

impl ConnFingerprint {
    fn from_cfg(cfg: &ConnCfg) -> Self {
        Self {
            interface: cfg.interface,
            port: cfg.port,
            broadcast: cfg.broadcast,
            discovery_window_ms: cfg.discovery_window_ms,
            apdu_timeout_ms: cfg.apdu_timeout_ms,
            bbmd: cfg.bbmd.as_ref().map(|b| (b.address, b.port, b.ttl_secs)),
        }
    }
}

impl BacnetRepublishProtocol {
    pub fn new(caps: Capabilities) -> Self {
        Self {
            caps,
            session: tokio::sync::Mutex::new(None),
        }
    }

    async fn ensure_poll_client(
        &self,
        cfg: &ConnCfg,
        interfaces: &[NetworkInterface],
    ) -> Result<tokio::sync::MutexGuard<'_, Option<PollSession>>> {
        let mut guard = self.session.lock().await;
        let bind = resolve_bind_interface(cfg, interfaces);
        let fingerprint = ConnFingerprint::from_cfg(cfg);
        let needs_rebuild = match guard.as_ref() {
            None => true,
            Some(session) => session.fingerprint != fingerprint || session.bind_interface != bind,
        };
        if needs_rebuild {
            if let Some(mut old) = guard.take() {
                old.client.stop().await.ok();
            }
            let client = build_client(cfg, bind).await?;
            *guard = Some(PollSession {
                fingerprint,
                bind_interface: bind,
                client,
            });
        }
        Ok(guard)
    }
}

pub fn republish_factory() -> Box<dyn RepublishProtocol> {
    Box::new(BacnetRepublishProtocol::new(crate::capabilities()))
}

struct ConnCfg {
    interface: Ipv4Addr,
    discover_all_interfaces: bool,
    bind_failure_policy: BindFailurePolicy,
    port: u16,
    broadcast: Ipv4Addr,
    bbmd: Option<BbmdCfg>,
    discovery_window_ms: u64,
    apdu_timeout_ms: u64,
    poll_concurrency: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BindFailurePolicy {
    Skip,
    Strict,
}

struct BbmdCfg {
    address: Ipv4Addr,
    port: u16,
    ttl_secs: u16,
}

fn conn_bool(conn: &Addressing, key: &str) -> bool {
    match conn.get(key) {
        Some(serde_json::Value::Bool(v)) => *v,
        Some(serde_json::Value::String(s)) => s.eq_ignore_ascii_case("true") || s == "1",
        Some(serde_json::Value::Number(n)) => n.as_u64().is_some_and(|v| v != 0),
        _ => false,
    }
}

fn conn_str(conn: &Addressing, key: &str) -> Option<String> {
    conn.get(key)
        .map(json_scalar)
        .filter(|s| !s.trim().is_empty())
}

fn conn_u64(conn: &Addressing, key: &str) -> Option<u64> {
    match conn.get(key)? {
        serde_json::Value::Number(n) => n.as_u64(),
        serde_json::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn parse_conn(conn: &Addressing, interfaces: &[NetworkInterface]) -> ConnCfg {
    let interface = conn_str(conn, "interface")
        .and_then(|s| s.parse::<Ipv4Addr>().ok())
        .or_else(|| interfaces.first().map(|i| i.addr))
        .unwrap_or(Ipv4Addr::UNSPECIFIED);
    let port = conn_u64(conn, "port").unwrap_or(0) as u16;
    let broadcast = conn_str(conn, "broadcast_address")
        .and_then(|s| s.parse::<Ipv4Addr>().ok())
        .unwrap_or(Ipv4Addr::BROADCAST);
    let bbmd = conn_str(conn, "bbmd_address")
        .and_then(|s| s.parse::<Ipv4Addr>().ok())
        .map(|address| BbmdCfg {
            address,
            port: conn_u64(conn, "bbmd_port").unwrap_or(47808) as u16,
            ttl_secs: conn_u64(conn, "bbmd_ttl_secs").unwrap_or(300) as u16,
        });
    let bind_failure_policy = match conn_str(conn, "bind_failure_policy")
        .unwrap_or_else(|| "skip".into())
        .to_ascii_lowercase()
        .as_str()
    {
        "strict" => BindFailurePolicy::Strict,
        _ => BindFailurePolicy::Skip,
    };
    ConnCfg {
        interface,
        discover_all_interfaces: conn_bool(conn, "discover_all_interfaces"),
        bind_failure_policy,
        port,
        broadcast,
        bbmd,
        discovery_window_ms: conn_u64(conn, "discovery_window_ms").unwrap_or(3000),
        apdu_timeout_ms: conn_u64(conn, "apdu_timeout_ms").unwrap_or(2000),
        poll_concurrency: conn_u64(conn, "poll_concurrency").unwrap_or(8) as usize,
    }
}

impl ConnCfg {
    fn loopback_discovery(&self) -> bool {
        self.broadcast.is_loopback() && self.bbmd.is_none()
    }
}

// A loopback discovery address targets a local device directly. Keep it out
// of the transport's group-address classification so later reads can unicast.
async fn discover_who_is(
    client: &BacnetIpClient,
    cfg: &ConnCfg,
    range: Option<DeviceInstanceRange>,
) -> Result<()> {
    if cfg.loopback_discovery() {
        let port = if cfg.port == 0 {
            DEFAULT_BACNET_PORT
        } else {
            cfg.port
        };
        let mac = encode_bip_mac(cfg.broadcast.octets(), port);
        client.who_is_directed(&mac, range).await?;
    } else {
        client.who_is(range).await?;
    }
    Ok(())
}

async fn build_client(cfg: &ConnCfg, interface: Ipv4Addr) -> Result<BacnetIpClient> {
    let broadcast = if cfg.loopback_discovery() {
        Ipv4Addr::BROADCAST
    } else {
        cfg.broadcast
    };
    let mut transport = BipTransport::new_bound(interface, cfg.port, broadcast);
    if let Some(bbmd) = &cfg.bbmd {
        transport.register_as_foreign_device(ForeignDeviceConfig {
            bbmd_ip: bbmd.address,
            bbmd_port: bbmd.port,
            ttl: bbmd.ttl_secs,
            renewal_interval: None,
        });
    }
    BACnetClient::<BipTransport>::generic_builder()
        .transport(transport)
        .apdu_timeout_ms(cfg.apdu_timeout_ms)
        .build()
        .await
        .map_err(|error| anyhow!(error.to_string()))
}

fn target_interfaces(cfg: &ConnCfg, interfaces: &[NetworkInterface]) -> Vec<Ipv4Addr> {
    if cfg.discover_all_interfaces {
        if interfaces.is_empty() {
            return vec![Ipv4Addr::UNSPECIFIED];
        }
        let mut addrs: Vec<Ipv4Addr> = interfaces.iter().map(|i| i.addr).collect();
        addrs.sort();
        addrs.dedup();
        addrs
    } else {
        vec![cfg.interface]
    }
}

fn resolve_bind_interface(cfg: &ConnCfg, interfaces: &[NetworkInterface]) -> Ipv4Addr {
    if cfg.interface.is_unspecified() {
        interfaces
            .first()
            .map(|i| i.addr)
            .unwrap_or(Ipv4Addr::UNSPECIFIED)
    } else {
        cfg.interface
    }
}

fn format_bip_mac(mac: &[u8]) -> String {
    if mac.len() >= 6 {
        let ip = Ipv4Addr::new(mac[0], mac[1], mac[2], mac[3]);
        let port = u16::from_be_bytes([mac[4], mac[5]]);
        format!("{ip}:{port}")
    } else {
        mac.iter()
            .map(|b| format!("{b:02X}"))
            .collect::<Vec<_>>()
            .join(":")
    }
}

fn device_key(instance: u32) -> String {
    format!("device_{instance}")
}

fn instance_from_key(key: &str) -> Option<u32> {
    key.strip_prefix("device_").and_then(|n| n.parse().ok())
}

/// Resolves the device instance a browse/refresh request targets: prefers the numeric instance on the discovered device, falling back to a legacy `device_{instance}` key.
fn resolve_device_instance(device: &DiscoveredDevice) -> Option<u32> {
    device.instance.or_else(|| instance_from_key(&device.key))
}

/// Reads the Device object's `OBJECT_NAME` and derives the identity-faithful key via [`proto_api::base_key`]; falls back to `device_{instance}` when unavailable.
async fn resolve_device_key(client: &BacnetIpClient, instance: u32) -> String {
    let Ok(device_oid) = ObjectIdentifier::new(ObjectType::DEVICE, instance) else {
        return device_key(instance);
    };
    let object_name = read_scalar(
        client,
        instance,
        device_oid,
        PropertyIdentifier::OBJECT_NAME,
    )
    .await
    .map(|value| value.to_string());
    match object_name {
        Some(name) if !name.trim().is_empty() => proto_api::base_key(name.trim()).to_string(),
        _ => device_key(instance),
    }
}

/// Reads one of the Device object's text properties, best-effort: `None` when it is unreadable or blank.
async fn read_device_text(
    client: &BacnetIpClient,
    instance: u32,
    property: PropertyIdentifier,
) -> Option<String> {
    let device_oid = ObjectIdentifier::new(ObjectType::DEVICE, instance).ok()?;
    let text = read_scalar(client, instance, device_oid, property)
        .await?
        .to_string();
    let text = text.trim();
    (!text.is_empty()).then(|| text.to_string())
}

async fn collect_devices(client: &BacnetIpClient) -> Vec<DiscoveredDevice> {
    let discovered = client.discovered_devices().await;
    let mut devices = Vec::with_capacity(discovered.len());
    for device in discovered {
        let instance = device.object_identifier.instance_number();
        // vendor-name and model-name are required Device properties; read alongside the key so a scan is not slower.
        let (key, vendor_name, model_name) = tokio::join!(
            resolve_device_key(client, instance),
            read_device_text(client, instance, PropertyIdentifier::VENDOR_NAME),
            read_device_text(client, instance, PropertyIdentifier::MODEL_NAME),
        );
        devices.push(DiscoveredDevice {
            key,
            instance: Some(instance),
            address: format_bip_mac(device.mac_address.as_slice()),
            detail: format!("instance {instance}, vendor {}", device.vendor_id),
            vendor_id: Some(u32::from(device.vendor_id)),
            vendor_name,
            model_name,
        });
    }
    devices.sort_by(|a, b| a.key.cmp(&b.key));
    devices
}

#[async_trait::async_trait]
impl RepublishProtocol for BacnetRepublishProtocol {
    fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    async fn discover(&self, conn: &Addressing) -> Result<DiscoverOutcome> {
        let interfaces = ipv4_interfaces();
        let cfg = parse_conn(conn, &interfaces);
        // Dedupe by instance; OBJECT_NAME keys can collide across devices.
        let mut by_instance: HashMap<u32, DiscoveredDevice> = HashMap::new();
        let mut warnings = Vec::new();

        for interface in target_interfaces(&cfg, &interfaces) {
            let mut client = match build_client(&cfg, interface).await {
                Ok(client) => client,
                Err(error) => {
                    let message = format!("bind failed on {interface}: {error:#}");
                    if cfg.bind_failure_policy == BindFailurePolicy::Strict {
                        return Err(anyhow!(message));
                    }
                    warnings.push(message);
                    continue;
                }
            };
            for _ in 0..DISCOVERY_BROADCAST_PASSES {
                if discover_who_is(&client, &cfg, None).await.is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(cfg.discovery_window_ms)).await;
                for device in collect_devices(&client).await {
                    let instance = device.instance.unwrap_or_default();
                    by_instance.insert(instance, device);
                }
            }
            client.stop().await.ok();
        }

        let mut devices: Vec<DiscoveredDevice> = by_instance.into_values().collect();
        devices.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(DiscoverOutcome { devices, warnings })
    }

    async fn browse(&self, conn: &Addressing, device: &DiscoveredDevice) -> Result<BrowseOutcome> {
        let device_instance = resolve_device_instance(device)
            .ok_or_else(|| anyhow!("cannot determine device instance from '{}'", device.key))?;
        let interfaces = ipv4_interfaces();
        let cfg = parse_conn(conn, &interfaces);
        let mut client = build_client(&cfg, cfg.interface).await?;
        refresh_device_table(&client, &cfg, &[device_instance]).await?;

        let result = scan_objects(&client, device_instance, &device.key).await;
        client.stop().await.ok();
        result
    }

    async fn poll(&self, conn: &Addressing, points: &[PointConfig]) -> Result<PollOutcome> {
        let enabled: Vec<PointConfig> = points.iter().filter(|p| p.enabled).cloned().collect();
        if enabled.is_empty() {
            return Ok(PollOutcome::default());
        }
        let interfaces = ipv4_interfaces();
        let cfg = parse_conn(conn, &interfaces);
        let mut guard = self.ensure_poll_client(&cfg, &interfaces).await?;
        let client = &mut guard.as_mut().expect("session initialized").client;
        poll_with_client(client, &enabled, cfg.poll_concurrency).await
    }

    async fn refresh_devices(
        &self,
        conn: &Addressing,
        device_instances: &[u32],
    ) -> Result<RefreshOutcome> {
        let interfaces = ipv4_interfaces();
        let cfg = parse_conn(conn, &interfaces);
        let mut guard = self.ensure_poll_client(&cfg, &interfaces).await?;
        let client = &guard.as_mut().expect("session initialized").client;
        refresh_device_table(client, &cfg, device_instances).await
    }
}

async fn scan_objects(
    client: &BacnetIpClient,
    device_instance: u32,
    dev_key: &str,
) -> Result<BrowseOutcome> {
    let device_oid = ObjectIdentifier::new(ObjectType::DEVICE, device_instance)?;
    let count_ack = client
        .read_property_from_device(
            device_instance,
            device_oid,
            PropertyIdentifier::OBJECT_LIST,
            Some(0),
        )
        .await
        .context("failed to read objectList length")?;
    let count =
        decode_unsigned(&count_ack.property_value).context("decode objectList length")? as usize;

    let mut warnings = Vec::new();
    if let Some(warning) = object_list_truncation_warning(count) {
        warnings.push(warning);
    }

    struct ObjectEntry {
        object_identifier: ObjectIdentifier,
        object_type: ObjectType,
        object_instance: u32,
    }

    let mut entries = Vec::new();
    for index in 1..=count.min(MAX_BROWSE_OBJECTS) {
        let Ok(ack) = client
            .read_property_from_device(
                device_instance,
                device_oid,
                PropertyIdentifier::OBJECT_LIST,
                Some(index as u32),
            )
            .await
        else {
            continue;
        };
        let Ok((object_type, object_instance)) = decode_object_id(&ack.property_value) else {
            continue;
        };
        if object_type == ObjectType::DEVICE {
            continue;
        }
        let object_identifier = ObjectIdentifier::new(object_type, object_instance)?;
        entries.push(ObjectEntry {
            object_identifier,
            object_type,
            object_instance,
        });
    }

    let metadata_props = [
        PropertyIdentifier::OBJECT_NAME,
        PropertyIdentifier::DESCRIPTION,
        PropertyIdentifier::UNITS,
        PropertyIdentifier::PRESENT_VALUE,
    ];

    const RPM_OBJECT_CHUNK: usize = 32;
    let mut points = Vec::with_capacity(entries.len());

    for chunk in entries.chunks(RPM_OBJECT_CHUNK) {
        let specs = chunk
            .iter()
            .map(|entry| ReadAccessSpecification {
                object_identifier: entry.object_identifier,
                list_of_property_references: metadata_props
                    .iter()
                    .map(|property_identifier| PropertyReference {
                        property_identifier: *property_identifier,
                        property_array_index: None,
                    })
                    .collect(),
            })
            .collect::<Vec<_>>();

        match client
            .read_property_multiple_from_device(device_instance, specs)
            .await
        {
            Ok(ack) => {
                let mut by_object =
                    HashMap::<ObjectIdentifier, HashMap<PropertyIdentifier, Vec<u8>>>::new();
                for result in ack.list_of_read_access_results {
                    let slot = by_object.entry(result.object_identifier).or_default();
                    for element in result.list_of_results {
                        if let Some(value_bytes) = element.property_value {
                            slot.insert(element.property_identifier, value_bytes);
                        }
                    }
                }
                for entry in chunk {
                    let props = by_object.get(&entry.object_identifier);
                    let name = props
                        .and_then(|p| p.get(&PropertyIdentifier::OBJECT_NAME))
                        .and_then(|v| decode_scalar_value(v).ok())
                        .map(|v| v.to_string())
                        .filter(|v| !v.trim().is_empty());
                    let description = props
                        .and_then(|p| p.get(&PropertyIdentifier::DESCRIPTION))
                        .and_then(|v| decode_scalar_value(v).ok())
                        .map(|v| v.to_string())
                        .filter(|v| !v.trim().is_empty());
                    let units = props
                        .and_then(|p| p.get(&PropertyIdentifier::UNITS))
                        .and_then(|v| decode_scalar_value(v).ok())
                        .map(|v| v.to_string())
                        .filter(|v| !v.trim().is_empty());
                    let present = props
                        .and_then(|p| p.get(&PropertyIdentifier::PRESENT_VALUE))
                        .and_then(|v| decode_scalar_value(v).ok());
                    points.push(discovered_point_from_object(
                        dev_key,
                        device_instance,
                        entry.object_type,
                        entry.object_instance,
                        ScannedMetadata {
                            name,
                            description,
                            units,
                            present,
                        },
                    ));
                }
            }
            Err(error) => {
                warnings.push(format!(
                    "RPM failed for device {device_instance} browse chunk; used fallback: {error:#}"
                ));
                for entry in chunk {
                    let object_identifier = entry.object_identifier;
                    let name = read_scalar(
                        client,
                        device_instance,
                        object_identifier,
                        PropertyIdentifier::OBJECT_NAME,
                    )
                    .await
                    .map(|v| v.to_string())
                    .filter(|v| !v.trim().is_empty());
                    let description = read_scalar(
                        client,
                        device_instance,
                        object_identifier,
                        PropertyIdentifier::DESCRIPTION,
                    )
                    .await
                    .map(|v| v.to_string())
                    .filter(|v| !v.trim().is_empty());
                    let units = read_scalar(
                        client,
                        device_instance,
                        object_identifier,
                        PropertyIdentifier::UNITS,
                    )
                    .await
                    .map(|v| v.to_string())
                    .filter(|v| !v.trim().is_empty());
                    let present = read_scalar(
                        client,
                        device_instance,
                        object_identifier,
                        PropertyIdentifier::PRESENT_VALUE,
                    )
                    .await;
                    points.push(discovered_point_from_object(
                        dev_key,
                        device_instance,
                        entry.object_type,
                        entry.object_instance,
                        ScannedMetadata {
                            name,
                            description,
                            units,
                            present,
                        },
                    ));
                }
            }
        }
    }

    Ok(BrowseOutcome { points, warnings })
}

fn object_list_truncation_warning(count: usize) -> Option<String> {
    (count > MAX_BROWSE_OBJECTS)
        .then(|| format!("Object list has {count} objects; browse capped at {MAX_BROWSE_OBJECTS}."))
}

/// Scalar metadata read back for a single BACnet object during browse.
struct ScannedMetadata {
    name: Option<String>,
    description: Option<String>,
    units: Option<String>,
    present: Option<republish_core::TelemetryValue>,
}

fn discovered_point_from_object(
    dev_key: &str,
    device_instance: u32,
    object_type: ObjectType,
    object_instance: u32,
    meta: ScannedMetadata,
) -> DiscoveredPoint {
    let ScannedMetadata {
        name,
        description,
        units,
        present,
    } = meta;
    let type_name = object_type_name(object_type);
    let mut addressing = Addressing::new();
    addressing.insert("device_instance".into(), serde_json::json!(device_instance));
    addressing.insert("object_type".into(), serde_json::json!(type_name.clone()));
    addressing.insert("object_instance".into(), serde_json::json!(object_instance));
    addressing.insert("property".into(), serde_json::json!("present_value"));
    // Tag path: DESCRIPTION, else OBJECT_NAME, else type+instance; no prefix.
    let suggested_tag_path = description
        .clone()
        .or_else(|| name.clone())
        .unwrap_or_else(|| format!("{type_name}_{object_instance}"));
    DiscoveredPoint {
        device_key: dev_key.to_string(),
        name,
        description,
        units,
        value: present,
        addressing,
        suggested_tag_path,
    }
}

pub(crate) async fn read_scalar(
    client: &BacnetIpClient,
    device_instance: u32,
    object_identifier: ObjectIdentifier,
    property_identifier: PropertyIdentifier,
) -> Option<republish_core::TelemetryValue> {
    client
        .read_property_from_device(
            device_instance,
            object_identifier,
            property_identifier,
            None,
        )
        .await
        .ok()
        .and_then(|ack| decode_scalar_value(&ack.property_value).ok())
}

struct PollRequest {
    point: PointConfig,
    device_instance: u32,
    object_identifier: ObjectIdentifier,
    property_identifier: PropertyIdentifier,
}

fn addr_str(point: &PointConfig, key: &str) -> Option<String> {
    point
        .addressing
        .get(key)
        .map(json_scalar)
        .filter(|s| !s.trim().is_empty())
}

fn addr_u32(point: &PointConfig, key: &str) -> Option<u32> {
    match point.addressing.get(key)? {
        serde_json::Value::Number(n) => n.as_u64().map(|v| v as u32),
        serde_json::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

impl PollRequest {
    fn from_point(point: PointConfig) -> Result<Self> {
        let device_instance = addr_u32(&point, "device_instance")
            .ok_or_else(|| anyhow!("missing device_instance"))?;
        let type_text = addr_str(&point, "object_type").unwrap_or_default();
        let object_type = object_type_from_text(&type_text)
            .ok_or_else(|| anyhow!("unknown object type '{type_text}'"))?;
        let object_instance = addr_u32(&point, "object_instance").unwrap_or(0);
        let prop_text = addr_str(&point, "property").unwrap_or_else(|| "present_value".into());
        let property_identifier = property_identifier_from_text(&prop_text)
            .ok_or_else(|| anyhow!("unknown property '{prop_text}'"))?;
        let object_identifier = ObjectIdentifier::new(object_type, object_instance)
            .context("invalid object identifier")?;
        Ok(Self {
            point,
            device_instance,
            object_identifier,
            property_identifier,
        })
    }
}

pub(crate) async fn poll_with_client(
    client: &BacnetIpClient,
    points: &[PointConfig],
    concurrency: usize,
) -> Result<PollOutcome> {
    let mut by_device: HashMap<u32, Vec<PollRequest>> = HashMap::new();
    let mut failures = Vec::new();
    for point in points.iter().cloned() {
        match PollRequest::from_point(point.clone()) {
            Ok(request) => by_device
                .entry(request.device_instance)
                .or_default()
                .push(request),
            Err(error) => failures.push(PointFailure {
                point,
                error: error.to_string(),
            }),
        }
    }

    let group_results = stream::iter(by_device)
        .map(|(device_instance, requests)| async move {
            match read_group_rpm(client, device_instance, &requests).await {
                Ok(samples) => (None, samples, Vec::new()),
                Err(error) => {
                    let warning = format!(
                        "RPM failed for device {device_instance}; used fallback: {error:#}"
                    );
                    let (samples, fails) = read_group_individual(client, &requests).await;
                    (Some(warning), samples, fails)
                }
            }
        })
        .buffer_unordered(concurrency.max(1))
        .collect::<Vec<_>>()
        .await;

    let mut samples = Vec::new();
    let mut warnings = Vec::new();
    for (warning, mut group_samples, mut group_failures) in group_results {
        if let Some(warning) = warning {
            warnings.push(warning);
        }
        samples.append(&mut group_samples);
        failures.append(&mut group_failures);
    }

    Ok(PollOutcome {
        samples,
        failures,
        warnings,
    })
}

fn sample(point: &PointConfig, value: republish_core::TelemetryValue) -> PointSample {
    PointSample {
        point: point.clone(),
        value,
        topic: String::new(), // filled in by the worker
        timestamp_ms: now_millis(),
    }
}

async fn read_group_rpm(
    client: &BacnetIpClient,
    device_instance: u32,
    requests: &[PollRequest],
) -> Result<Vec<PointSample>> {
    let specs = requests
        .iter()
        .map(|request| ReadAccessSpecification {
            object_identifier: request.object_identifier,
            list_of_property_references: vec![PropertyReference {
                property_identifier: request.property_identifier,
                property_array_index: None,
            }],
        })
        .collect::<Vec<_>>();

    let ack = client
        .read_property_multiple_from_device(device_instance, specs)
        .await?;
    let mut samples = Vec::new();
    let mut seen = HashSet::<usize>::new();
    for result in ack.list_of_read_access_results {
        for element in result.list_of_results {
            let Some((index, request)) = requests.iter().enumerate().find(|(_, request)| {
                request.object_identifier == result.object_identifier
                    && request.property_identifier == element.property_identifier
            }) else {
                continue;
            };
            let Some(value_bytes) = element.property_value else {
                continue;
            };
            let value = decode_scalar_value(&value_bytes)
                .with_context(|| format!("failed to decode {}", request.point.display_name()))?;
            seen.insert(index);
            samples.push(sample(&request.point, value));
        }
    }
    if seen.len() != requests.len() {
        return Err(anyhow!(
            "RPM returned {} of {} properties",
            seen.len(),
            requests.len()
        ));
    }
    Ok(samples)
}

async fn read_group_individual(
    client: &BacnetIpClient,
    requests: &[PollRequest],
) -> (Vec<PointSample>, Vec<PointFailure>) {
    let mut samples = Vec::new();
    let mut failures = Vec::new();
    for request in requests {
        let result = client
            .read_property_from_device(
                request.device_instance,
                request.object_identifier,
                request.property_identifier,
                None,
            )
            .await
            .map_err(|error| error.to_string())
            .and_then(|ack| decode_scalar_value(&ack.property_value).map_err(|e| e.to_string()));
        match result {
            Ok(value) => samples.push(sample(&request.point, value)),
            Err(error) => failures.push(PointFailure {
                point: request.point.clone(),
                error,
            }),
        }
    }
    (samples, failures)
}

#[cfg(test)]
mod browse_tests {
    use super::*;

    #[test]
    fn object_list_truncation_warning_when_over_cap() {
        let warning = object_list_truncation_warning(MAX_BROWSE_OBJECTS + 1).unwrap();
        assert!(warning.contains("513"));
        assert!(warning.contains("512"));
    }

    #[test]
    fn object_list_truncation_warning_absent_under_cap() {
        assert!(object_list_truncation_warning(MAX_BROWSE_OBJECTS).is_none());
    }
}

#[cfg(kani)]
mod proofs {
    use super::format_bip_mac;
    use bacnet_transport::bvll::{decode_bvll, BvlcFunction, Bvll, BvllFrame};

    // Every MAC length 0..=8 (both branches); the unrolled loop keeps each length concrete.
    #[kani::proof]
    #[kani::stub(std::fmt::format, crate::kani_stubs::format)]
    #[kani::unwind(10)]
    fn format_bip_mac_never_panics() {
        let buf: [u8; 8] = kani::any();
        for len in 0..=buf.len() {
            std::mem::forget(format_bip_mac(&buf[..len]));
        }
    }

    // Every received B/IP datagram goes through the vendored decode_bvll first; 16 bytes covers a
    // Forwarded-NPDU header plus payload. Results are forgotten: Bytes frees through a vtable CBMC cannot bound.
    #[kani::proof]
    #[kani::stub(core::fmt::write, crate::kani_stubs::fmt_write)]
    #[kani::unwind(17)]
    fn decode_bvll_never_panics() {
        let buf: [u8; 16] = kani::any();
        let len = kani::any_where(|len: &usize| *len <= buf.len());
        let data = &buf[..len];
        let result = decode_bvll(data);
        if let Ok(message) = &result {
            let declared = u16::from_be_bytes([data[2], data[3]]) as usize;
            assert!(declared == data.len());
            assert!(message.payload[..] == data[4..declared]);
            kani::cover!(message.function == BvlcFunction::FORWARDED_NPDU && declared >= 11);
        }
        std::mem::forget(result);
    }

    // The round trip is proved in two halves that meet at the BVLL wire layout, with a fixed 4-byte NPDU:
    // a BytesMut encode feeding a decode in one harness is beyond the memory budget.
    fn wire_layout(
        function: u8,
        forwarded: Option<([u8; 4], u16)>,
        npdu: [u8; 4],
    ) -> ([u8; 14], usize) {
        let mut frame = [0u8; 14];
        let header = if forwarded.is_some() { 10 } else { 4 };
        frame[0] = 0x81;
        frame[1] = function;
        frame[3] = (header + npdu.len()) as u8;
        if let Some((ip, port)) = forwarded {
            frame[4..8].copy_from_slice(&ip);
            frame[8..10].copy_from_slice(&port.to_be_bytes());
        }
        frame[header..header + npdu.len()].copy_from_slice(&npdu);
        (frame, header + npdu.len())
    }

    #[kani::proof]
    #[kani::stub(core::fmt::write, crate::kani_stubs::fmt_write)]
    #[kani::unwind(15)]
    fn bvll_decodes_wire_layout() {
        let function = kani::any_where(|raw: &u8| *raw != BvlcFunction::FORWARDED_NPDU.to_raw());
        let npdu: [u8; 4] = kani::any();
        let (frame, len) = wire_layout(function, None, npdu);
        let Ok(message) = decode_bvll(&frame[..len]) else {
            panic!("wire layout did not decode");
        };
        assert!(message.function.to_raw() == function);
        assert!(message.payload[..] == npdu);
        std::mem::forget(message);
    }

    #[kani::proof]
    #[kani::stub(core::fmt::write, crate::kani_stubs::fmt_write)]
    #[kani::unwind(15)]
    fn bvll_forwarded_decodes_wire_layout() {
        let npdu: [u8; 4] = kani::any();
        let (ip, port): ([u8; 4], u16) = kani::any();
        let function = BvlcFunction::FORWARDED_NPDU;
        let (frame, len) = wire_layout(function.to_raw(), Some((ip, port)), npdu);
        let Ok(decoded) = BvllFrame::decode(&frame[..len]) else {
            panic!("forwarded frame header did not decode");
        };
        assert!(decoded.function == function);
        let Ok(Bvll::ForwardedNpdu {
            origin,
            npdu: payload,
        }) = decoded.message()
        else {
            panic!("forwarded frame payload did not decode");
        };
        assert!(origin.ip().octets() == ip);
        assert!(origin.port() == port);
        assert!(payload == &npdu[..]);
    }

    #[cfg(feature = "sim")]
    mod encode {
        use super::wire_layout;
        use bacnet_transport::bvll::{BvlcFunction, Bvll};
        use std::net::{Ipv4Addr, SocketAddrV4};

        #[kani::proof]
        #[kani::stub(std::fmt::format, crate::kani_stubs::format)]
        #[kani::unwind(15)]
        fn bvll_encodes_to_wire_layout() {
            let npdu: [u8; 4] = kani::any();
            let kind = kani::any_where(|kind: &u8| *kind < 3);
            let (message, function) = match kind {
                0 => (
                    Bvll::OriginalUnicastNpdu(&npdu),
                    BvlcFunction::ORIGINAL_UNICAST_NPDU,
                ),
                1 => (
                    Bvll::OriginalBroadcastNpdu(&npdu),
                    BvlcFunction::ORIGINAL_BROADCAST_NPDU,
                ),
                _ => (
                    Bvll::DistributeBroadcastToNetwork(&npdu),
                    BvlcFunction::DISTRIBUTE_BROADCAST_TO_NETWORK,
                ),
            };
            let mut frame = [0; 14];
            let (expected, len) = wire_layout(function.to_raw(), None, npdu);
            assert!(matches!(message.encode_into(&mut frame), Ok(written) if written == len));
            assert!(frame[..len] == expected[..len]);
        }

        #[kani::proof]
        #[kani::stub(std::fmt::format, crate::kani_stubs::format)]
        #[kani::unwind(15)]
        fn bvll_forwarded_encodes_to_wire_layout() {
            let npdu: [u8; 4] = kani::any();
            let (ip, port): ([u8; 4], u16) = kani::any();
            let mut frame = [0; 14];
            let origin = SocketAddrV4::new(Ipv4Addr::from(ip), port);
            let message = Bvll::ForwardedNpdu {
                origin,
                npdu: &npdu,
            };
            let function = BvlcFunction::FORWARDED_NPDU.to_raw();
            let (expected, len) = wire_layout(function, Some((ip, port)), npdu);
            assert!(matches!(message.encode_into(&mut frame), Ok(written) if written == len));
            assert!(frame[..len] == expected[..len]);
        }
    }
}
