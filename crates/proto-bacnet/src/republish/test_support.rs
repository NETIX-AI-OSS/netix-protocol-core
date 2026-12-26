//! Test-facing helpers for BACnet loopback integration tests, letting them exercise discovery/browse/poll paths without the full GUI/worker stack.

use std::sync::atomic::AtomicBool;

use anyhow::Result;
use bacnet_client::client::BACnetClient;
use bacnet_transport::bip::BipTransport;

use republish_core::model::{DiscoveredDevice, DiscoveredPoint, PointConfig, PollOutcome};

use super::{collect_devices, poll_with_client, resolve_device_key, scan_objects};

type BacnetIpClient = BACnetClient<BipTransport>;

/// A device discovered via I-Am, exposed for test assertions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TestDiscoveredDevice {
    pub instance: u32,
    pub vendor_id: u16,
}

/// Collect devices currently in the client's I-Am cache.
pub async fn collect_discovered_devices(client: &BacnetIpClient) -> Vec<TestDiscoveredDevice> {
    let mut devices = client
        .discovered_devices()
        .await
        .into_iter()
        .map(|device| TestDiscoveredDevice {
            instance: device.object_identifier.instance_number(),
            vendor_id: device.vendor_id,
        })
        .collect::<Vec<_>>();
    devices.sort_by_key(|device| device.instance);
    devices
}

/// The devices in the client's I-Am cache as the real discover path reports them: key, vendor-identifier, vendor-name and model-name.
pub async fn discover_devices_with_client(client: &BacnetIpClient) -> Vec<DiscoveredDevice> {
    collect_devices(client).await
}

/// Resolves the identity-faithful device key for `device_instance` by reading `OBJECT_NAME` via the real discovery path, e.g. `"ahu-12"` for `"ahu-12-001"`.
pub async fn resolve_device_key_with_client(
    client: &BacnetIpClient,
    device_instance: u32,
) -> String {
    resolve_device_key(client, device_instance).await
}

/// Browses a device via the real discovery path, returning `DiscoveredPoint`s with `suggested_tag_path` derived from DESCRIPTION/OBJECT_NAME.
pub async fn browse_device_points_with_client(
    client: &BacnetIpClient,
    device_instance: u32,
    device_key: &str,
) -> Result<Vec<DiscoveredPoint>> {
    scan_objects(client, device_instance, device_key)
        .await
        .map(|outcome| outcome.points)
}

/// Poll configured points once using the given client (no MQTT topic assignment).
pub async fn poll_points_once_with_client(
    client: &BacnetIpClient,
    points: &[PointConfig],
    concurrency: usize,
    _cancel: Option<&AtomicBool>,
) -> Result<PollOutcome> {
    poll_with_client(client, points, concurrency).await
}
