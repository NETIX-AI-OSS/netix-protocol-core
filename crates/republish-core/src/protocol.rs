//! The republisher-side protocol extension point: adapters implement [`RepublishProtocol`] (discover/browse/poll), driven by the worker and resolved via [`RepublishRegistry`].

use std::collections::HashMap;

use proto_api::{Addressing, Capabilities};

use crate::model::{
    BrowseOutcome, DiscoverOutcome, DiscoveredDevice, PointConfig, PollOutcome, RefreshOutcome,
};

#[async_trait::async_trait]
pub trait RepublishProtocol: Send + Sync {
    /// Declarative capabilities (discovery/browse style + connection/addressing fields) the UI renders without protocol knowledge.
    fn capabilities(&self) -> &Capabilities;

    /// Find devices/servers reachable with the given connection settings.
    async fn discover(&self, conn: &Addressing) -> anyhow::Result<DiscoverOutcome>;

    /// Enumerate a device's points (object list / address space / register scan).
    async fn browse(
        &self,
        conn: &Addressing,
        device: &DiscoveredDevice,
    ) -> anyhow::Result<BrowseOutcome>;

    /// Read current values for the configured points.
    async fn poll(&self, conn: &Addressing, points: &[PointConfig]) -> anyhow::Result<PollOutcome>;

    /// Re-resolve device addresses (Who-Is / I-Am). Default: no-op, all resolved.
    async fn refresh_devices(
        &self,
        conn: &Addressing,
        device_instances: &[u32],
    ) -> anyhow::Result<RefreshOutcome> {
        let _ = (conn, device_instances);
        Ok(RefreshOutcome::default())
    }
}

/// Constructs a protocol adapter instance.
pub type RepublishFactory = fn() -> Box<dyn RepublishProtocol>;

/// Maps protocol id → adapter factory.
#[derive(Default)]
pub struct RepublishRegistry {
    factories: HashMap<String, RepublishFactory>,
}

impl RepublishRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, id: &str, factory: RepublishFactory) {
        self.factories.insert(id.to_string(), factory);
    }

    pub fn get(&self, id: &str) -> Option<RepublishFactory> {
        self.factories.get(id).copied()
    }

    pub fn build(&self, id: &str) -> Option<Box<dyn RepublishProtocol>> {
        self.get(id).map(|factory| factory())
    }

    /// Sorted list of registered protocol ids.
    pub fn ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self.factories.keys().cloned().collect();
        ids.sort();
        ids
    }

    /// Capabilities for every registered protocol, sorted by id.
    pub fn capabilities(&self) -> Vec<Capabilities> {
        self.ids()
            .into_iter()
            .filter_map(|id| self.build(&id).map(|p| p.capabilities().clone()))
            .collect()
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use proto_api::{BrowseKind, DiscoveryKind};

    /// Minimal in-test adapter; its `capabilities().id` doubles as an identity marker for tests.
    struct FakeProtocol {
        caps: Capabilities,
    }

    impl FakeProtocol {
        fn caps(id: &'static str) -> Capabilities {
            Capabilities {
                id,
                display_name: id,
                discovery: DiscoveryKind::ManualOnly,
                browse: BrowseKind::None,
                connection_fields: vec![],
                addressing_fields: vec![],
                default_port: 0,
            }
        }
    }

    #[async_trait::async_trait]
    impl RepublishProtocol for FakeProtocol {
        fn capabilities(&self) -> &Capabilities {
            &self.caps
        }

        async fn discover(&self, _conn: &Addressing) -> anyhow::Result<DiscoverOutcome> {
            Ok(DiscoverOutcome::default())
        }

        async fn browse(
            &self,
            _conn: &Addressing,
            _device: &DiscoveredDevice,
        ) -> anyhow::Result<BrowseOutcome> {
            Ok(BrowseOutcome::default())
        }

        async fn poll(
            &self,
            _conn: &Addressing,
            _points: &[PointConfig],
        ) -> anyhow::Result<PollOutcome> {
            Ok(PollOutcome::default())
        }
    }

    fn make_alpha() -> Box<dyn RepublishProtocol> {
        Box::new(FakeProtocol {
            caps: FakeProtocol::caps("alpha"),
        })
    }

    fn make_zeta() -> Box<dyn RepublishProtocol> {
        Box::new(FakeProtocol {
            caps: FakeProtocol::caps("zeta"),
        })
    }

    #[test]
    fn registry_lookup_build_overwrite_and_sorting() {
        let mut reg = RepublishRegistry::new();
        assert!(reg.ids().is_empty());
        assert!(reg.capabilities().is_empty());
        assert!(reg.get("alpha").is_none());
        assert!(reg.build("alpha").is_none());

        reg.register("zeta", make_zeta);
        reg.register("alpha", make_alpha);

        assert_eq!(reg.ids(), vec!["alpha".to_string(), "zeta".to_string()]);
        let cap_ids: Vec<&str> = reg.capabilities().iter().map(|c| c.id).collect();
        assert_eq!(cap_ids, vec!["alpha", "zeta"]);
        assert_eq!(reg.get("alpha").unwrap()().capabilities().id, "alpha");
        assert_eq!(reg.build("zeta").unwrap().capabilities().id, "zeta");
        assert!(reg.get("missing").is_none());
        assert!(reg.build("missing").is_none());

        // Re-registering an existing id overwrites the factory without duplicating the key.
        reg.register("alpha", make_zeta);
        assert_eq!(reg.ids(), vec!["alpha".to_string(), "zeta".to_string()]);
        assert_eq!(reg.build("alpha").unwrap().capabilities().id, "zeta");
    }

    #[tokio::test]
    async fn refresh_devices_default_is_noop() {
        let proto = FakeProtocol {
            caps: FakeProtocol::caps("alpha"),
        };
        let outcome = proto
            .refresh_devices(&Addressing::new(), &[1, 2, 3])
            .await
            .expect("default refresh should succeed");
        assert_eq!(outcome, RefreshOutcome::default());
    }
}
