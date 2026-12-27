use std::collections::BTreeMap;

use crate::error::{ObixError, Result};
use crate::types::{
    DataType, HistorySample, ObixValue, Point, PointKind, PointStatus, RemoteAlarm,
};
use crate::xml::{format_abstime, format_reltime, parse_abstime, parse_reltime, El};

/// XML element tags that carry an oBIX scalar value in a `val` attribute.
pub const VALUE_TAGS: [&str; 10] = [
    "real", "int", "bool", "enum", "str", "abstime", "reltime", "uri", "date", "time",
];

/// Contract fragments identifying a device object rather than a plain folder.
pub const DEVICE_CONTRACTS: [&str; 4] =
    ["driver:Device", "Device", "NiagaraStation", "BacnetDevice"];

/// Determine the [`PointKind`] of a point element from its `is` contracts or tag.
pub fn point_kind(el: &El) -> Option<PointKind> {
    if el.is("NumericPoint") || el.is("NumericWritable") {
        return Some(PointKind::Numeric);
    }
    if el.is("BooleanPoint") || el.is("BooleanWritable") {
        return Some(PointKind::Boolean);
    }
    if el.is("EnumPoint") || el.is("EnumWritable") {
        return Some(PointKind::Enum);
    }
    if el.is("StringPoint") || el.is("StringWritable") {
        return Some(PointKind::Str);
    }
    if !el.is("Point") && !el.is("WritablePoint") {
        return None;
    }
    tag_kind(&el.tag)
}

/// Map an oBIX value element tag to its [`PointKind`].
pub fn tag_kind(tag: &str) -> Option<PointKind> {
    match tag {
        "real" | "int" => Some(PointKind::Numeric),
        "bool" => Some(PointKind::Boolean),
        "enum" => Some(PointKind::Enum),
        "str" | "uri" | "abstime" | "reltime" | "date" | "time" => Some(PointKind::Str),
        _ => None,
    }
}

/// Return the canonical oBIX XML element tag for a [`PointKind`].
pub const fn kind_tag(kind: PointKind) -> &'static str {
    match kind {
        PointKind::Numeric => "real",
        PointKind::Boolean => "bool",
        PointKind::Enum => "enum",
        PointKind::Str => "str",
    }
}

/// Return `true` when `el` represents an oBIX point.
pub fn is_point(el: &El) -> bool {
    point_kind(el).is_some()
}

/// Return `true` when `el` accepts writes (`writable="true"` or a writable point contract).
pub fn is_writable(el: &El) -> bool {
    const WRITABLE_CONTRACTS: [&str; 5] = [
        "WritablePoint",
        "NumericWritable",
        "BooleanWritable",
        "EnumWritable",
        "StringWritable",
    ];
    el.get("writable") == Some("true") || WRITABLE_CONTRACTS.iter().any(|c| el.is(c))
}

/// Return `true` when `el` represents a device container rather than a point.
pub fn is_device(el: &El) -> bool {
    !is_point(el) && DEVICE_CONTRACTS.iter().any(|d| el.is(d))
}

/// Parse Niagara `{flag1,flag2}` status suffixes from a `display` attribute.
pub fn display_flags(display: &str) -> Option<PointStatus> {
    let open = display.rfind('{')?;
    let tail = display.get(open..)?;
    let close_rel = tail.find('}')?;
    let inner = tail.get(1..close_rel)?;

    let mut status = PointStatus::OK;
    let mut known = false;
    for flag in inner.split(',').map(str::trim).filter(|f| !f.is_empty()) {
        let parsed = match flag {
            "ok" => PointStatus::OK,
            "alarm" => PointStatus::ALARM,
            "fault" => PointStatus::FAULT,
            "down" => PointStatus::DOWN,
            "disabled" => PointStatus::DISABLED,
            "stale" => PointStatus::STALE,
            "overridden" => PointStatus::OVERRIDDEN,
            "null" => PointStatus::NULL,
            "unackedAlarm" => PointStatus::ALARM | PointStatus::UNACKED_ALARM,
            _ => continue,
        };
        known = true;
        status |= parsed;
    }
    known.then_some(status)
}

/// Map an oBIX `status` attribute string to [`PointStatus`].
pub fn status_attr(s: &str) -> PointStatus {
    match s.trim() {
        "disabled" => PointStatus::DISABLED,
        "fault" => PointStatus::FAULT,
        "down" => PointStatus::DOWN,
        "unackedAlarm" => PointStatus::ALARM | PointStatus::UNACKED_ALARM,
        "alarm" => PointStatus::ALARM,
        "unacked" => PointStatus::UNACKED_ALARM,
        "overridden" => PointStatus::OVERRIDDEN,
        "stale" => PointStatus::STALE,
        _ => PointStatus::OK,
    }
}

/// Compute the effective [`PointStatus`] for an oBIX element.
///
/// Niagara `{...}` display flags take precedence over the `status` attribute when present,
/// and `null="true"` always sets [`PointStatus::NULL`].
pub fn status_of(el: &El) -> PointStatus {
    let mut status = match el.get("display").and_then(display_flags) {
        Some(flags) => flags,
        None => el.get("status").map(status_attr).unwrap_or(PointStatus::OK),
    };
    if el.get("null") == Some("true") {
        status |= PointStatus::NULL;
    }
    status
}

fn parse_number(text: &str) -> Option<f64> {
    match text.trim() {
        "NaN" | "nan" => Some(f64::NAN),
        "INF" | "inf" | "+INF" => Some(f64::INFINITY),
        "-INF" | "-inf" => Some(f64::NEG_INFINITY),
        t => t.parse::<f64>().ok(),
    }
}

/// Parse the typed [`ObixValue`] from an oBIX value element.
pub fn value_of(el: &El, range: Option<&BTreeMap<String, i64>>) -> ObixValue {
    if el.get("null") == Some("true") {
        return ObixValue::Null;
    }
    let Some(val) = el.get("val") else {
        return ObixValue::Null;
    };

    match el.tag.as_str() {
        "real" => parse_number(val)
            .filter(|n| n.is_finite())
            .map(ObixValue::Real)
            .unwrap_or(ObixValue::Null),
        "int" => val
            .trim()
            .parse::<i64>()
            .map(ObixValue::Int)
            .unwrap_or(ObixValue::Null),
        "bool" => match val.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "active" | "on" => ObixValue::Bool(true),
            "false" | "0" | "inactive" | "off" => ObixValue::Bool(false),
            _ => ObixValue::Null,
        },
        "enum" => {
            let tag = val.trim().to_string();
            if let Some(ordinal) = range.and_then(|r| r.get(&tag)) {
                return ObixValue::Enum {
                    ordinal: Some(*ordinal),
                    tag,
                };
            }
            match tag.parse::<i64>() {
                Ok(ordinal) => ObixValue::Enum {
                    ordinal: Some(ordinal),
                    tag: String::new(),
                },
                Err(_) => ObixValue::Enum { ordinal: None, tag },
            }
        }
        "abstime" => parse_abstime(val)
            .map(ObixValue::AbsTime)
            .unwrap_or_else(|| ObixValue::Str(val.to_string())),
        "reltime" => parse_reltime(val)
            .map(ObixValue::RelTime)
            .unwrap_or_else(|| ObixValue::Str(val.to_string())),
        _ => ObixValue::Str(val.to_string()),
    }
}

/// Extract both [`ObixValue`] and [`PointStatus`], ensuring [`PointStatus::NULL`] is set for null values.
pub fn status_value_of(el: &El, range: Option<&BTreeMap<String, i64>>) -> (ObixValue, PointStatus) {
    let value = value_of(el, range);
    let mut status = status_of(el);
    if value.is_null() {
        status |= PointStatus::NULL;
    }
    (value, status)
}

/// Parse an `obix:Range` element into a `tag -> ordinal` map.
pub fn range_of(el: &El) -> BTreeMap<String, i64> {
    let mut out = BTreeMap::new();
    for (i, child) in el.children.iter().enumerate() {
        let Some(name) = child.get("name") else {
            continue;
        };
        let ordinal = child
            .named("ordinal")
            .and_then(|o| o.get("val"))
            .or_else(|| child.get("val"))
            .and_then(|v| v.trim().parse::<i64>().ok())
            .unwrap_or(i as i64);
        out.insert(name.to_string(), ordinal);
    }
    out
}

/// Map an oBIX unit URI (`obix:units/celsius`) to a concise unit symbol (`°C`).
pub fn unit_text(unit: &str) -> String {
    let name = unit.rsplit('/').next().unwrap_or(unit).trim();
    let mapped = match name {
        "celsius" => "°C",
        "fahrenheit" => "°F",
        "kelvin" => "K",
        "percent" | "percent_relative_humidity" => "%",
        "kilowatt" => "kW",
        "watt" => "W",
        "kilowatt_hour" => "kWh",
        "megawatt_hour" => "MWh",
        "pascal" => "Pa",
        "kilopascal" => "kPa",
        "bar" => "bar",
        "parts_per_million" => "ppm",
        "volt" => "V",
        "ampere" => "A",
        "hertz" => "Hz",
        "liters_per_second" => "L/s",
        "cubic_meters_per_hour" => "m³/h",
        "cubic_feet_per_minute" => "cfm",
        "second" => "s",
        "minute" => "min",
        "hour" => "h",
        "lux" => "lx",
        other => other,
    };
    mapped.to_string()
}

/// Strip Niagara `{status}` and `@ priority` suffixes from a `display` string.
pub fn display_text(display: &str) -> String {
    let cut = display.find('{').unwrap_or(display.len());
    display.get(..cut).unwrap_or(display).trim().to_string()
}

/// Parse an oBIX point element into a [`Point`], returning `None` if it is not a point.
pub fn parse_point(el: &El) -> Option<Point> {
    let pk = point_kind(el);
    if pk.is_none() && !el.is("Point") {
        return None;
    }

    let href = el.get("href").unwrap_or_default().to_string();
    let name = href
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .filter(|s| !s.is_empty())
        .or_else(|| el.get("name"))
        .unwrap_or_default()
        .to_string();

    let data_type = DataType::from_xml_tag(&el.tag).unwrap_or(match pk {
        Some(PointKind::Numeric) => DataType::Real,
        Some(PointKind::Boolean) => DataType::Bool,
        Some(PointKind::Enum) => DataType::Enum,
        Some(PointKind::Str) | None => DataType::Str,
    });

    let inline_range = el
        .named("range")
        .or_else(|| el.children.iter().find(|c| c.is("obix:Range")))
        .map(range_of);

    let (val, status) = status_value_of(el, inline_range.as_ref());
    let display = el.get("display").map(str::to_string);
    let writable = is_writable(el);
    let unit = el.get("unit").map(unit_text);

    let mut slots = BTreeMap::new();
    for child in &el.children {
        if !VALUE_TAGS.contains(&child.tag.as_str()) {
            continue;
        }
        let Some(slot_name) = child.get("name") else {
            continue;
        };
        let is_null = child.get("null") == Some("true")
            || child.get("display").is_some_and(|d| d.contains("{null}"))
            || value_of(child, None).is_null();
        let slot_val = if is_null {
            None
        } else {
            child.get("val").map(str::to_string)
        };
        slots.insert(slot_name.to_string(), slot_val);
    }

    Some(Point {
        name,
        href,
        display,
        val,
        status,
        data_type,
        writable,
        unit,
        slots,
    })
}

/// Parse all point elements contained directly or inside a `<list>` child of `el`.
pub fn parse_points(el: &El) -> Vec<Point> {
    if let Some(pt) = parse_point(el) {
        return vec![pt];
    }

    let mut points = Vec::new();
    for child in &el.children {
        if let Some(pt) = parse_point(child) {
            points.push(pt);
        } else if child.tag == "list" {
            for item in &child.children {
                if let Some(pt) = parse_point(item) {
                    points.push(pt);
                }
            }
        }
    }
    points
}

/// Parse an `obix:HistoryQueryOut` element into sorted-order [`HistorySample`] records.
pub fn history_samples(out: &El) -> Vec<HistorySample> {
    let data = out
        .named("data")
        .or_else(|| out.children.iter().find(|c| c.tag == "list"));
    let Some(data) = data else {
        return Vec::new();
    };

    let mut samples = Vec::new();
    for rec in data.children.iter().filter(|c| c.tag == "obj") {
        let ts_el = rec
            .named("timestamp")
            .or_else(|| rec.children.iter().find(|c| c.tag == "abstime"));
        let Some(ts) = ts_el.and_then(|t| t.get("val")).and_then(parse_abstime) else {
            continue;
        };

        let value_el = rec.named("value").or_else(|| {
            rec.children.iter().find(|c| {
                c.get("name") != Some("timestamp")
                    && c.tag != "abstime"
                    && VALUE_TAGS.contains(&c.tag.as_str())
            })
        });

        let (value, mut status) = match value_el {
            Some(v) => status_value_of(v, None),
            None => (ObixValue::Null, PointStatus::NULL),
        };

        if let Some(s) = rec.named("status").and_then(|s| s.get("val")) {
            let trimmed = s.trim_matches(|c| c == '{' || c == '}');
            status |= display_flags(&format!("{{{trimmed}}}")).unwrap_or_else(|| status_attr(s));
        }
        if value.is_null() {
            status |= PointStatus::NULL;
        }
        samples.push(HistorySample { ts, value, status });
    }
    samples
}

fn child_val<'a>(el: &'a El, names: &[&str]) -> Option<&'a str> {
    names
        .iter()
        .find_map(|n| el.named(n).and_then(|c| c.get("val")))
}

fn child_time(el: &El, names: &[&str]) -> Option<jiff::Timestamp> {
    names.iter().find_map(|n| {
        let child = el.named(n)?;
        if child.get("null") == Some("true") {
            return None;
        }
        child.get("val").and_then(parse_abstime)
    })
}

/// Collect all `obix:Alarm` elements from an alarm subject or query result (one list level deep).
pub fn alarm_elements(el: &El) -> Vec<&El> {
    let mut out = Vec::new();
    for child in &el.children {
        if child.is("Alarm") {
            out.push(child);
        } else if child.tag == "list" {
            out.extend(child.children.iter().filter(|a| a.is("Alarm")));
        }
    }
    out
}

/// Parse an `obix:Alarm` element into a [`RemoteAlarm`].
pub fn alarm_of(el: &El, href: &str) -> RemoteAlarm {
    let source = el
        .named("source")
        .and_then(|s| s.get("href").or_else(|| s.get("val")))
        .unwrap_or_default()
        .to_string();

    let timestamp = child_time(el, &["timestamp"]);
    let normal_time = child_time(el, &["normalTimestamp", "normalTime"]);
    let ack_time = child_time(el, &["ackTimestamp", "ackTime"]);
    let alarm_class = child_val(el, &["alarmClass", "class"]).map(str::to_string);
    let message = child_val(el, &["message", "msgText", "alarmText", "msg"])
        .map(str::to_string)
        .or_else(|| el.get("display").map(str::to_string));

    let ack_state = child_val(el, &["ackState", "acked", "isAcked"])
        .map(str::to_string)
        .or_else(|| ack_time.map(|_| "acked".to_string()));

    const DEDICATED_FIELDS: &[&str] = &[
        "source",
        "timestamp",
        "normalTimestamp",
        "normalTime",
        "ackTimestamp",
        "ackTime",
        "ackState",
        "acked",
        "isAcked",
        "alarmClass",
        "class",
        "message",
        "msgText",
        "alarmText",
        "msg",
    ];

    let mut extra = BTreeMap::new();
    for child in &el.children {
        let Some(name) = child.get("name") else {
            continue;
        };
        if DEDICATED_FIELDS.contains(&name) {
            continue;
        }
        let json_val = if child.tag == "ref" {
            child
                .get("href")
                .map(|h| serde_json::Value::String(h.to_string()))
        } else if VALUE_TAGS.contains(&child.tag.as_str()) {
            Some(value_of(child, None).to_plain_json())
        } else {
            None
        };
        if let Some(v) = json_val {
            extra.insert(name.to_string(), v);
        }
    }

    RemoteAlarm {
        href: href.to_string(),
        source,
        timestamp,
        ack_state,
        alarm_class,
        message,
        normal_time,
        ack_time,
        extra,
    }
}

/// Construct a validated oBIX XML [`El`] for a scalar [`ObixValue`] and [`DataType`].
pub fn serialize_value(
    value: &ObixValue,
    data_type: DataType,
    parameter: Option<&str>,
) -> Result<El> {
    match data_type {
        DataType::Bool => match value {
            ObixValue::Bool(b) => {
                Ok(El::new("bool").attr("val", if *b { "true" } else { "false" }))
            }
            _ => Err(ObixError::Serialization(
                "DataType::Bool requires ObixValue::Bool".into(),
            )),
        },
        DataType::Int => match value {
            ObixValue::Int(i) => Ok(El::new("int").attr("val", i.to_string())),
            _ => Err(ObixError::Serialization(
                "DataType::Int requires ObixValue::Int".into(),
            )),
        },
        DataType::Real => match value {
            ObixValue::Real(r) => {
                if !r.is_finite() {
                    return Err(ObixError::Serialization(
                        "DataType::Real cannot serialize non-finite float".into(),
                    ));
                }
                Ok(El::new("real").attr("val", r.to_string()))
            }
            ObixValue::Int(i) => Ok(El::new("real").attr("val", (*i as f64).to_string())),
            _ => Err(ObixError::Serialization(
                "DataType::Real requires ObixValue::Real or ObixValue::Int".into(),
            )),
        },
        DataType::Str => match value {
            ObixValue::Str(s) => Ok(El::new("str").attr("val", s.as_str())),
            _ => Err(ObixError::Serialization(
                "DataType::Str requires ObixValue::Str".into(),
            )),
        },
        DataType::Enum => {
            let val_str = match value {
                ObixValue::Enum { tag, ordinal } => {
                    if !tag.is_empty() {
                        tag.clone()
                    } else if let Some(ord) = ordinal {
                        ord.to_string()
                    } else {
                        return Err(ObixError::Serialization(
                            "DataType::Enum requires non-empty tag or ordinal".into(),
                        ));
                    }
                }
                ObixValue::Str(s) => s.clone(),
                ObixValue::Int(i) => i.to_string(),
                _ => {
                    return Err(ObixError::Serialization(
                        "DataType::Enum requires ObixValue::Enum, Str, or Int".into(),
                    ))
                }
            };
            Ok(El::new("enum").opt("range", parameter).attr("val", val_str))
        }
        DataType::AbsTime => match value {
            ObixValue::AbsTime(ts) => Ok(El::new("abstime").attr("val", format_abstime(*ts))),
            ObixValue::Str(s) => {
                let ts = parse_abstime(s).ok_or_else(|| {
                    ObixError::Serialization(format!("invalid abstime string '{s}'"))
                })?;
                Ok(El::new("abstime").attr("val", format_abstime(ts)))
            }
            _ => Err(ObixError::Serialization(
                "DataType::AbsTime requires ObixValue::AbsTime or valid Str".into(),
            )),
        },
        DataType::RelTime => match value {
            ObixValue::RelTime(d) => Ok(El::new("reltime").attr("val", format_reltime(*d))),
            ObixValue::Str(s) => {
                let d = parse_reltime(s).ok_or_else(|| {
                    ObixError::Serialization(format!("invalid reltime string '{s}'"))
                })?;
                Ok(El::new("reltime").attr("val", format_reltime(d)))
            }
            _ => Err(ObixError::Serialization(
                "DataType::RelTime requires ObixValue::RelTime or valid Str".into(),
            )),
        },
        DataType::Date => match value {
            ObixValue::Str(s) => Ok(El::new("date").attr("val", s.as_str())),
            _ => Err(ObixError::Serialization(
                "DataType::Date requires ObixValue::Str".into(),
            )),
        },
        DataType::Time => match value {
            ObixValue::Str(s) => Ok(El::new("time").attr("val", s.as_str())),
            _ => Err(ObixError::Serialization(
                "DataType::Time requires ObixValue::Str".into(),
            )),
        },
        DataType::Href => match (parameter, value) {
            (Some(href), ObixValue::Null) => Ok(El::new("uri").attr("val", href)),
            (Some(href), ObixValue::Int(i)) => Ok(El::new("obj")
                .attr("href", href)
                .child(El::new("int").attr("val", i.to_string()))),
            (Some(href), ObixValue::Real(r)) => {
                if !r.is_finite() {
                    return Err(ObixError::Serialization(
                        "non-finite real in Href payload".into(),
                    ));
                }
                Ok(El::new("obj")
                    .attr("href", href)
                    .child(El::new("real").attr("val", r.to_string())))
            }
            (Some(href), ObixValue::Bool(b)) => Ok(El::new("obj")
                .attr("href", href)
                .child(El::new("bool").attr("val", if *b { "true" } else { "false" }))),
            (Some(href), ObixValue::Str(s)) => Ok(El::new("obj")
                .attr("href", href)
                .child(El::new("str").attr("val", s.as_str()))),
            (None, ObixValue::Str(s)) => Ok(El::new("uri").attr("val", s.as_str())),
            _ => Err(ObixError::Serialization(
                "DataType::Href requires an href parameter or Str value".into(),
            )),
        },
        DataType::List => Err(ObixError::Serialization(
            "use serialize_list for DataType::List".into(),
        )),
    }
}

/// Construct an `<list of="obix:...">` element from a slice of [`ObixValue`]s.
pub fn serialize_list(
    values: &[ObixValue],
    elem_type: DataType,
    parameter: Option<&str>,
) -> Result<El> {
    if elem_type == DataType::List {
        return Err(ObixError::Serialization(
            "nested lists are not supported".into(),
        ));
    }
    let mut list = El::new("list").attr("of", format!("obix:{}", elem_type.as_xml_tag()));
    for v in values {
        list.push(serialize_value(v, elem_type, parameter)?);
    }
    Ok(list)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::xml::parse;

    fn el(xml: &str) -> El {
        parse(xml).unwrap().unwrap()
    }

    #[test]
    fn kinds_and_writability() {
        let n = el(
            r#"<real is="/obix/def/control:NumericWritable obix:Point /obix/def/control:NumericPoint" writable="true" val="1"/>"#,
        );
        assert_eq!(point_kind(&n), Some(PointKind::Numeric));
        assert!(is_writable(&n));

        let b = el(r#"<ref is="obix:Point control:BooleanPoint" href="x/"/>"#);
        assert_eq!(point_kind(&b), Some(PointKind::Boolean));
        assert!(!is_writable(&b));

        let generic = el(r#"<enum is="obix:Point" val="on"/>"#);
        assert_eq!(point_kind(&generic), Some(PointKind::Enum));
        assert_eq!(point_kind(&el(r#"<obj is="baja:Folder"/>"#)), None);
        assert!(is_device(&el(
            r#"<ref is="/obix/def/bacnet:BacnetDevice /obix/def/driver:Device"/>"#
        )));
        assert!(!is_device(&el(r#"<ref is="baja:Folder"/>"#)));
        assert!(is_device(&el(r#"<ref is="driver:Device"/>"#)));
        assert!(is_device(&el(r#"<ref is="bacnet:BacnetDevice"/>"#)));

        let writable_pt = el(r#"<real is="obix:WritablePoint" val="1"/>"#);
        assert_eq!(point_kind(&writable_pt), Some(PointKind::Numeric));
        assert!(is_writable(&writable_pt));

        assert_eq!(
            point_kind(&el(r#"<real is="NotNumericPoint" val="1"/>"#)),
            None
        );
        assert!(!is_writable(&el(r#"<real is="NotWritable" val="1"/>"#)));
        assert!(!is_device(&el(r#"<ref is="NotDevice"/>"#)));
    }

    #[test]
    fn statuses_from_attribute_and_display() {
        assert_eq!(
            status_of(&el(r#"<real status="overridden" val="1"/>"#)),
            PointStatus::OVERRIDDEN
        );
        assert_eq!(
            status_of(&el(
                r#"<real status="fault" display="1.0 {stale}" val="1"/>"#
            )),
            PointStatus::STALE
        );
        assert_eq!(
            status_of(&el(
                r#"<real display="55.0 °F {alarm,unackedAlarm} @ 8" val="55"/>"#
            )),
            PointStatus::ALARM | PointStatus::UNACKED_ALARM
        );
        assert_eq!(
            status_of(&el(r#"<real display="- {null}" null="true"/>"#)),
            PointStatus::NULL
        );
        assert_eq!(display_flags("plain"), None);
        assert_eq!(display_flags("1.0 {custom}"), None);
        assert_eq!(
            status_of(&el(r#"<real status="fault" display="1.0 {custom}"/>"#)),
            PointStatus::FAULT
        );
        assert_eq!(display_flags("1.0 {ok}"), Some(PointStatus::OK));
        assert_eq!(
            display_flags("1.0 {fault,custom}"),
            Some(PointStatus::FAULT)
        );
        assert_eq!(display_text("21.5 °C {ok} @ def"), "21.5 °C");
    }

    #[test]
    fn alarm_msg_is_promoted_without_duplicating_extra() {
        let alarm = alarm_of(
            &el(r#"<obj is="obix:Alarm">
                    <ref name="source" href="/obix/config/p/"/>
                    <str name="msg" val="High temp"/>
                    <real name="threshold" val="80.5"/>
                </obj>"#),
            "/obix/alarms/a2/",
        );
        assert_eq!(alarm.message.as_deref(), Some("High temp"));
        assert!(!alarm.extra.contains_key("msg"));
        assert_eq!(
            alarm.extra.get("threshold").and_then(|v| v.as_f64()),
            Some(80.5)
        );
    }

    #[test]
    fn values_and_points() {
        assert_eq!(
            value_of(&el(r#"<real val="21.5"/>"#), None),
            ObixValue::Real(21.5)
        );
        assert_eq!(value_of(&el(r#"<real val="NaN"/>"#), None), ObixValue::Null);
        assert_eq!(
            value_of(&el(r#"<bool val="active"/>"#), None),
            ObixValue::Bool(true)
        );
        let range = range_of(&el(
            r#"<obj is="obix:Range"><obj name="unoccupied"/><obj name="occupied"/><obj name="standby" val="7"/></obj>"#,
        ));
        assert_eq!(range.get("standby"), Some(&7));
        assert_eq!(
            value_of(&el(r#"<enum val="occupied"/>"#), Some(&range)),
            ObixValue::Enum {
                ordinal: Some(1),
                tag: "occupied".into()
            }
        );
        assert_eq!(unit_text("obix:units/celsius"), "°C");

        let pt = parse_point(&el(
            r#"<real name="NumericWritable" href="/obix/config/station/p/" is="obix:NumericWritable obix:Point" val="42.0" display="42.0 C" unit="obix:units/celsius"><real name="out" val="42.0" display="42.0" status="ok"/><real name="in1" val="null" display="{null}"/></real>"#,
        ))
        .unwrap();
        assert_eq!(pt.name, "p");
        assert_eq!(pt.data_type, DataType::Real);
        assert!(pt.writable);
        assert_eq!(pt.unit.as_deref(), Some("°C"));
        assert_eq!(pt.out(), Some("42.0"));
        assert_eq!(pt.in_slot(1), None);

        let pt_null_without_display = parse_point(&el(
            r#"<real href="/obix/config/station/p/" is="obix:NumericWritable obix:Point" val="42.0"><real name="in1" val="null"/><str name="in2" val="null"/></real>"#,
        ))
        .unwrap();
        assert_eq!(pt_null_without_display.in_slot(1), None);
        assert_eq!(pt_null_without_display.in_slot(2), Some("null"));
    }

    #[test]
    fn serializes_types_and_lists() {
        assert_eq!(
            serialize_value(&ObixValue::Bool(true), DataType::Bool, None)
                .unwrap()
                .to_xml_fragment(),
            "<bool val=\"true\"/>"
        );
        assert_eq!(
            serialize_value(&ObixValue::Str("a&b".into()), DataType::Str, None)
                .unwrap()
                .to_xml_fragment(),
            "<str val=\"a&amp;b\"/>"
        );
        assert_eq!(
            serialize_value(
                &ObixValue::Enum {
                    ordinal: Some(1),
                    tag: "on".into()
                },
                DataType::Enum,
                Some("/range")
            )
            .unwrap()
            .to_xml_fragment(),
            "<enum range=\"/range\" val=\"on\"/>"
        );
        assert!(serialize_value(&ObixValue::Real(f64::NAN), DataType::Real, None).is_err());
        assert!(serialize_value(&ObixValue::Str("x".into()), DataType::Int, None).is_err());

        let list = serialize_list(
            &[ObixValue::Real(1.5), ObixValue::Real(2.5)],
            DataType::Real,
            None,
        )
        .unwrap();
        assert_eq!(list.get("of"), Some("obix:real"));
        assert_eq!(list.children.len(), 2);
    }

    #[test]
    fn date_and_time_scalar_tags_are_supported() {
        assert!(VALUE_TAGS.contains(&"date"));
        assert!(VALUE_TAGS.contains(&"time"));
        assert_eq!(tag_kind("date"), Some(PointKind::Str));
        assert_eq!(tag_kind("time"), Some(PointKind::Str));

        let date_el = el(
            r#"<date name="ScheduleDate" href="/obix/config/d/" is="obix:Point" val="2026-10-29"/>"#,
        );
        assert_eq!(point_kind(&date_el), Some(PointKind::Str));
        assert_eq!(
            value_of(&date_el, None),
            ObixValue::Str("2026-10-29".into())
        );

        let time_el = el(
            r#"<time name="ScheduleTime" href="/obix/config/t/" is="obix:Point" val="14:30:00"/>"#,
        );
        assert_eq!(point_kind(&time_el), Some(PointKind::Str));
        assert_eq!(value_of(&time_el, None), ObixValue::Str("14:30:00".into()));

        let pt_with_slots = parse_point(&el(
            r#"<date href="/obix/config/sched/" is="obix:Point" val="2026-10-29">
                <date name="effectiveDate" val="2026-11-01"/>
                <time name="startTime" val="08:00:00"/>
            </date>"#,
        ))
        .unwrap();
        assert_eq!(pt_with_slots.data_type, DataType::Date);
        assert_eq!(pt_with_slots.val, ObixValue::Str("2026-10-29".into()));
        assert_eq!(
            pt_with_slots
                .slots
                .get("effectiveDate")
                .and_then(|v| v.as_deref()),
            Some("2026-11-01")
        );
        assert_eq!(
            pt_with_slots
                .slots
                .get("startTime")
                .and_then(|v| v.as_deref()),
            Some("08:00:00")
        );

        let hist = history_samples(&el(r#"<obj is="obix:HistoryQueryOut">
                <list name="data">
                    <obj><abstime name="timestamp" val="2026-10-29T00:00:00Z"/><date val="2026-10-29"/></obj>
                    <obj><abstime name="timestamp" val="2026-10-29T01:00:00Z"/><time val="09:15:00"/></obj>
                </list>
            </obj>"#));
        assert_eq!(hist.len(), 2);
        assert_eq!(hist[0].value, ObixValue::Str("2026-10-29".into()));
        assert_eq!(hist[1].value, ObixValue::Str("09:15:00".into()));

        let alarm = alarm_of(
            &el(r#"<obj is="obix:Alarm">
                    <ref name="source" href="/obix/config/p/"/>
                    <date name="eventDate" val="2026-10-29"/>
                    <time name="eventTime" val="10:11:12"/>
                </obj>"#),
            "/obix/alarms/a1/",
        );
        assert_eq!(
            alarm.extra.get("eventDate").and_then(|v| v.as_str()),
            Some("2026-10-29")
        );
        assert_eq!(
            alarm.extra.get("eventTime").and_then(|v| v.as_str()),
            Some("10:11:12")
        );
    }
}
