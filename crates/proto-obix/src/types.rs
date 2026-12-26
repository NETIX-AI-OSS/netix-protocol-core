use std::collections::BTreeMap;
use std::time::Duration;

use bitflags::bitflags;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::client::{rel, with_slash};
use crate::error::{ObixError, Result};
use crate::xml::El;

/// Stable oBIX data type identifiers.
///
/// The integer discriminants match the legacy wire/storage contract and must never be renumbered.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum DataType {
    Bool = 1,
    Int = 2,
    Real = 3,
    Str = 4,
    Enum = 5,
    AbsTime = 6,
    RelTime = 7,
    Date = 8,
    Time = 9,
    List = 10,
    Href = 11,
}

impl DataType {
    /// Return the canonical oBIX XML element tag for this data type.
    pub const fn as_xml_tag(self) -> &'static str {
        match self {
            Self::Bool => "bool",
            Self::Int => "int",
            Self::Real => "real",
            Self::Str => "str",
            Self::Enum => "enum",
            Self::AbsTime => "abstime",
            Self::RelTime => "reltime",
            Self::Date => "date",
            Self::Time => "time",
            Self::List => "list",
            Self::Href => "uri",
        }
    }

    /// Parse an oBIX XML element tag (prefix-stripped, case-insensitive) into a [`DataType`].
    pub fn from_xml_tag(tag: &str) -> Option<Self> {
        let local = tag.rsplit(':').next().unwrap_or(tag).trim();
        match local.to_ascii_lowercase().as_str() {
            "bool" => Some(Self::Bool),
            "int" => Some(Self::Int),
            "real" => Some(Self::Real),
            "str" => Some(Self::Str),
            "enum" => Some(Self::Enum),
            "abstime" => Some(Self::AbsTime),
            "reltime" => Some(Self::RelTime),
            "date" => Some(Self::Date),
            "time" => Some(Self::Time),
            "list" => Some(Self::List),
            "uri" | "href" => Some(Self::Href),
            _ => None,
        }
    }

    /// Return the stable integer code (`1..=11`) for this data type.
    pub const fn code(self) -> u8 {
        self as u8
    }

    /// Convert a stored integer code (`1..=11`) back into a [`DataType`].
    pub const fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::Bool),
            2 => Some(Self::Int),
            3 => Some(Self::Real),
            4 => Some(Self::Str),
            5 => Some(Self::Enum),
            6 => Some(Self::AbsTime),
            7 => Some(Self::RelTime),
            8 => Some(Self::Date),
            9 => Some(Self::Time),
            10 => Some(Self::List),
            11 => Some(Self::Href),
            _ => None,
        }
    }
}

/// High-level point classification derived from oBIX contracts and element tags.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PointKind {
    Numeric,
    Boolean,
    Enum,
    Str,
}

/// A typed oBIX scalar value.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ObixValue {
    Null,
    Bool(bool),
    Int(i64),
    Real(f64),
    Str(String),
    Enum { ordinal: Option<i64>, tag: String },
    AbsTime(Timestamp),
    RelTime(Duration),
}

impl ObixValue {
    /// Return `true` if this value is [`ObixValue::Null`].
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Extract a boolean if this value is [`ObixValue::Bool`].
    pub const fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// Extract an integer if this value is [`ObixValue::Int`].
    pub const fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(i) => Some(*i),
            _ => None,
        }
    }

    /// Extract a floating-point number from [`ObixValue::Real`] or [`ObixValue::Int`].
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Real(r) => Some(*r),
            Self::Int(i) => Some(*i as f64),
            _ => None,
        }
    }

    /// Extract a string slice if this value is [`ObixValue::Str`] or [`ObixValue::Enum`].
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            Self::Enum { tag, .. } => Some(tag.as_str()),
            _ => None,
        }
    }

    /// Convert this value to a plain [`serde_json::Value`].
    pub fn to_plain_json(&self) -> serde_json::Value {
        match self {
            Self::Null => serde_json::Value::Null,
            Self::Bool(b) => serde_json::Value::Bool(*b),
            Self::Int(i) => serde_json::Value::Number((*i).into()),
            Self::Real(r) => serde_json::Number::from_f64(*r)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            Self::Str(s) => serde_json::Value::String(s.clone()),
            Self::Enum { ordinal, tag } => {
                if !tag.is_empty() {
                    serde_json::Value::String(tag.clone())
                } else if let Some(ord) = ordinal {
                    serde_json::Value::Number((*ord).into())
                } else {
                    serde_json::Value::Null
                }
            }
            Self::AbsTime(ts) => serde_json::Value::String(ts.to_string()),
            Self::RelTime(d) => serde_json::Value::String(crate::xml::format_reltime(*d)),
        }
    }
}

bitflags! {
    /// Status flags parsed from oBIX `status` attributes and Niagara `{flag}` display suffixes.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
    pub struct PointStatus: u32 {
        const OK            = 0;
        const ALARM         = 1 << 0;
        const FAULT         = 1 << 1;
        const DOWN          = 1 << 2;
        const DISABLED      = 1 << 3;
        const STALE         = 1 << 4;
        const OVERRIDDEN    = 1 << 5;
        const NULL          = 1 << 6;
        const UNACKED_ALARM = 1 << 7;
    }
}

/// A parsed oBIX point object with its value, status, metadata, and priority slots.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Point {
    pub name: String,
    pub href: String,
    pub display: Option<String>,
    pub val: ObixValue,
    pub status: PointStatus,
    pub data_type: DataType,
    pub writable: bool,
    pub unit: Option<String>,
    pub slots: BTreeMap<String, Option<String>>,
}

impl Point {
    /// Return the raw string value of slot `name`, or `None` if absent or null.
    pub fn slot(&self, name: &str) -> Option<&str> {
        self.slots.get(name).and_then(|v| v.as_deref())
    }

    /// Return the `out` slot value, if present and non-null.
    pub fn out(&self) -> Option<&str> {
        self.slot("out")
    }

    /// Return the `fallback` slot value, if present and non-null.
    pub fn fallback(&self) -> Option<&str> {
        self.slot("fallback")
    }

    /// Return priority input slot `in{level}` for `level` in `1..=16`, if present and non-null.
    pub fn in_slot(&self, level: u8) -> Option<&str> {
        if (1..=16).contains(&level) {
            self.slot(&format!("in{level}"))
        } else {
            None
        }
    }

    /// Serialize the point as pretty-printed JSON.
    pub fn to_json(&self) -> Result<String> {
        serde_json::to_string_pretty(self).map_err(|e| ObixError::Serialization(e.to_string()))
    }
}

/// Service URLs discovered from an `obix:Lobby` document.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lobby {
    pub about: Option<Url>,
    pub batch: Option<Url>,
    pub watch_service: Option<Url>,
    pub config: Option<Url>,
    pub histories: Option<Url>,
    pub alarms: Option<Url>,
}

impl Lobby {
    /// Resolve service hrefs from an `obix:Lobby` element against `lobby_url`.
    pub fn from_el(lobby_url: &Url, el: &El) -> Self {
        let base = with_slash(lobby_url.clone());
        let find = |name: &str, contract: &str| {
            el.named(name)
                .or_else(|| el.children.iter().find(|c| c.is(contract)))
                .and_then(|c| c.get("href"))
                .and_then(|h| rel(&base, h).ok())
        };
        let batch = el
            .named("batch")
            .or_else(|| {
                el.children
                    .iter()
                    .find(|c| c.tag == "op" && c.get("in").is_some_and(|i| i.contains("BatchIn")))
            })
            .and_then(|c| c.get("href"))
            .and_then(|h| rel(&base, h).ok());

        Self {
            about: find("about", "obix:About"),
            batch,
            watch_service: find("watchService", "obix:WatchService"),
            config: find("config", "baja:Station"),
            histories: find("histories", "obix:HistoryService"),
            alarms: find("alarms", "obix:AlarmSubject"),
        }
    }
}

/// Station identity fields parsed from `obix:About`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct About {
    pub server_name: String,
    pub vendor_name: String,
    pub product_name: String,
    pub product_version: String,
    pub tz: Option<String>,
}

impl About {
    /// Parse an `obix:About` element.
    pub fn from_el(el: &El) -> Self {
        let field = |name: &str| {
            el.named(name)
                .and_then(|c| c.get("val"))
                .unwrap_or_default()
                .to_string()
        };
        Self {
            server_name: field("serverName"),
            vendor_name: field("vendorName"),
            product_name: field("productName"),
            product_version: field("productVersion"),
            tz: el
                .named("tz")
                .and_then(|c| c.get("val"))
                .map(str::to_string),
        }
    }

    /// Format a concise human-readable description (e.g. `Niagara 4.13 (Tridium)`).
    pub fn describe(&self) -> String {
        let product = [self.product_name.as_str(), self.product_version.as_str()]
            .iter()
            .filter(|s| !s.is_empty())
            .copied()
            .collect::<Vec<_>>()
            .join(" ");
        match (product.is_empty(), self.vendor_name.is_empty()) {
            (false, false) => format!("{product} ({})", self.vendor_name),
            (false, true) => product,
            (true, false) => self.vendor_name.clone(),
            (true, true) => "oBIX server".into(),
        }
    }
}

/// Resolved operation URLs for an active `obix:Watch`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchOps {
    pub href: Url,
    pub add: Url,
    pub remove: Url,
    pub poll_changes: Url,
    pub poll_refresh: Url,
    pub delete: Url,
    pub lease: Url,
}

impl WatchOps {
    /// Resolve watch operations from the `WatchService.make` response element.
    pub fn from_el(base: &Url, el: &El) -> Result<Self> {
        let raw_href = el.get("href").ok_or_else(|| {
            ObixError::Protocol("watchService.make returned no watch href".into())
        })?;
        let href = with_slash(rel(base, raw_href)?);
        let op = |name: &str| {
            let target = el.named(name).and_then(|c| c.get("href")).unwrap_or(name);
            rel(&href, target)
        };
        let lease_rel = el
            .named("lease")
            .and_then(|c| c.get("href"))
            .unwrap_or("lease/");

        Ok(Self {
            add: op("add")?,
            remove: op("remove")?,
            poll_changes: op("pollChanges")?,
            poll_refresh: op("pollRefresh")?,
            delete: op("delete")?,
            lease: rel(&href, lease_rel)?,
            href,
        })
    }
}

/// One sample returned by a history query.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HistorySample {
    pub ts: Timestamp,
    pub value: ObixValue,
    pub status: PointStatus,
}

/// A history descriptor listed under the station's history service.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteHistory {
    pub name: String,
    pub href: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
}

/// One alarm record returned by an alarm subject or query operation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RemoteAlarm {
    pub href: String,
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ack_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alarm_class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub normal_time: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ack_time: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra: BTreeMap<String, serde_json::Value>,
}

/// Classification of a node discovered while browsing `/obix/config/`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum NodeKind {
    Folder,
    Station,
    Device,
    Point,
}

/// A node discovered during folder browsing or tree discovery.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredNode {
    pub name: String,
    pub href: String,
    pub kind: NodeKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_type: Option<DataType>,
    pub writable: bool,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sub_nodes: Vec<DiscoveredNode>,
}

/// Output format for [`crate::client::ObixClient::export_points`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ExportFormat {
    NestedJson,
    FlatJson,
    UrlList,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datatype_codes_and_tags_are_stable() {
        let expected = [
            (DataType::Bool, 1, "bool"),
            (DataType::Int, 2, "int"),
            (DataType::Real, 3, "real"),
            (DataType::Str, 4, "str"),
            (DataType::Enum, 5, "enum"),
            (DataType::AbsTime, 6, "abstime"),
            (DataType::RelTime, 7, "reltime"),
            (DataType::Date, 8, "date"),
            (DataType::Time, 9, "time"),
            (DataType::List, 10, "list"),
            (DataType::Href, 11, "uri"),
        ];
        for (dt, code, tag) in expected {
            assert_eq!(dt.code(), code);
            assert_eq!(DataType::from_code(code), Some(dt));
            assert_eq!(dt.as_xml_tag(), tag);
            assert_eq!(DataType::from_xml_tag(tag), Some(dt));
        }
        assert_eq!(DataType::from_code(0), None);
        assert_eq!(DataType::from_code(12), None);
        assert_eq!(DataType::from_xml_tag("obix:REAL"), Some(DataType::Real));
        assert_eq!(DataType::from_xml_tag("href"), Some(DataType::Href));
        assert_eq!(DataType::from_xml_tag("unknown"), None);
    }

    #[test]
    fn point_slots_and_json() {
        let mut slots = BTreeMap::new();
        slots.insert("out".into(), Some("21.5".into()));
        slots.insert("fallback".into(), Some("20.0".into()));
        slots.insert("in1".into(), None);
        slots.insert("in8".into(), Some("22.0".into()));

        let pt = Point {
            name: "Temp".into(),
            href: "/obix/config/AHU/Temp/".into(),
            display: Some("21.5 °C".into()),
            val: ObixValue::Real(21.5),
            status: PointStatus::OK,
            data_type: DataType::Real,
            writable: true,
            unit: Some("°C".into()),
            slots,
        };

        assert_eq!(pt.out(), Some("21.5"));
        assert_eq!(pt.fallback(), Some("20.0"));
        assert_eq!(pt.in_slot(1), None);
        assert_eq!(pt.in_slot(8), Some("22.0"));
        assert_eq!(pt.in_slot(0), None);
        assert_eq!(pt.in_slot(17), None);

        let json = pt.to_json().unwrap();
        assert!(json.contains("\"name\": \"Temp\""));
    }
}
