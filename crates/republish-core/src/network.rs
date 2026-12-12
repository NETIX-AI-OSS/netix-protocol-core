//! IPv4 interface enumeration, used by adapters that bind to a local NIC and by the UI's interface picker.

use get_if_addrs::{get_if_addrs, IfAddr};
use std::fmt;
use std::net::Ipv4Addr;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetworkInterface {
    pub name: String,
    pub addr: Ipv4Addr,
}

impl fmt::Display for NetworkInterface {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} ({})", self.name, self.addr)
    }
}

/// Whether an interface is a plausible target for protocol discovery binding (excludes loopback, link-local, and common tunnel/virtual NICs).
pub fn is_discovery_interface(name: &str, addr: Ipv4Addr) -> bool {
    if addr.is_loopback() || addr.is_unspecified() || addr.is_link_local() {
        return false;
    }
    let lower = name.to_ascii_lowercase();
    const EXCLUDED_PREFIXES: &[&str] = &[
        "utun", "ppp", "ipsec", "gif", "stf", "awdl", "llw", "lo", "ap",
    ];
    !EXCLUDED_PREFIXES
        .iter()
        .any(|prefix| lower == *prefix || lower.starts_with(prefix))
}

pub fn ipv4_interfaces() -> Vec<NetworkInterface> {
    let mut interfaces = get_if_addrs()
        .map(|interfaces| {
            interfaces
                .into_iter()
                .filter_map(|interface| match interface.addr {
                    IfAddr::V4(v4) if is_discovery_interface(&interface.name, v4.ip) => {
                        Some(NetworkInterface {
                            name: interface.name,
                            addr: v4.ip,
                        })
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    interfaces.sort_by(|left, right| left.name.cmp(&right.name).then(left.addr.cmp(&right.addr)));
    interfaces.dedup_by(|left, right| left.name == right.name && left.addr == right.addr);
    interfaces
}

pub fn interface_choices(interfaces: &[NetworkInterface]) -> Vec<Ipv4Addr> {
    let mut choices = interfaces
        .iter()
        .map(|interface| interface.addr)
        .collect::<Vec<_>>();
    choices.sort();
    choices.dedup();
    choices
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    #[test]
    fn discovery_interface_filtering_excludes_virtual_and_special_addrs() {
        for (name, addr, expected) in [
            ("utun10", Ipv4Addr::new(10, 7, 0, 2), false),
            ("LO0", Ipv4Addr::new(10, 0, 0, 1), false),
            ("ppp0", Ipv4Addr::new(10, 0, 0, 1), false),
            ("awdl0", Ipv4Addr::new(10, 0, 0, 1), false),
            ("en0", Ipv4Addr::new(169, 254, 1, 1), false),
            ("en0", Ipv4Addr::LOCALHOST, false),
            ("en0", Ipv4Addr::UNSPECIFIED, false),
            ("en0", Ipv4Addr::new(172, 20, 10, 3), true),
        ] {
            assert_eq!(
                is_discovery_interface(name, addr),
                expected,
                "{name} ({addr})"
            );
        }
    }

    #[test]
    fn interface_display_and_sorted_deduped_choices() {
        let interfaces = vec![
            NetworkInterface {
                name: "en1".into(),
                addr: Ipv4Addr::new(10, 0, 0, 2),
            },
            NetworkInterface {
                name: "en0".into(),
                addr: Ipv4Addr::new(10, 0, 0, 1),
            },
            NetworkInterface {
                name: "en2".into(),
                addr: Ipv4Addr::new(10, 0, 0, 1),
            },
        ];
        assert_eq!(interfaces[1].to_string(), "en0 (10.0.0.1)");
        assert_eq!(
            interface_choices(&interfaces),
            vec![Ipv4Addr::new(10, 0, 0, 1), Ipv4Addr::new(10, 0, 0, 2)]
        );
        assert!(interface_choices(&[]).is_empty());
    }

    #[test]
    fn ipv4_interfaces_enumerates_host_sorted_and_filtered() {
        // NIC enumeration + filter/sort/dedup; host-dependent, deterministic.
        let interfaces = ipv4_interfaces();

        // Sorted by (name, addr): no adjacent pair is out of order.
        assert!(interfaces.windows(2).all(|pair| {
            pair[0]
                .name
                .cmp(&pair[1].name)
                .then(pair[0].addr.cmp(&pair[1].addr))
                != std::cmp::Ordering::Greater
        }));
        // Deduped: no exact (name, addr) duplicate survives.
        assert!(interfaces
            .windows(2)
            .all(|pair| !(pair[0].name == pair[1].name && pair[0].addr == pair[1].addr)));
        // Every retained interface is a valid discovery target (the Some-arm invariant).
        assert!(interfaces
            .iter()
            .all(|interface| is_discovery_interface(&interface.name, interface.addr)));

        // Choices derived from the live enumeration are strictly ascending (sorted+deduped).
        let choices = interface_choices(&interfaces);
        assert!(choices.windows(2).all(|pair| pair[0] < pair[1]));
    }
}
