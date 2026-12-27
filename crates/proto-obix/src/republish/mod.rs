//! oBIX 1.1 republisher adapter: lobby/about discovery, address-space browse, and batch/per-point polling.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::time::Duration;

use anyhow::{anyhow, Context as _, Result};
use proto_api::{base_key, Addressing, Capabilities};
use republish_core::model::{
    json_scalar, now_millis, BrowseOutcome, DiscoverOutcome, DiscoveredDevice, DiscoveredPoint,
    PointConfig, PointFailure, PointSample, PollOutcome, TelemetryValue,
};
use republish_core::RepublishProtocol;
use url::Url;

use crate::client::{
    href_key, path_of, redact_raw_url, redact_url, rel, with_slash, ObixClient, ObixConfig,
};
use crate::error::err_to_error;
use crate::model::{range_of, status_value_of, unit_text, value_of};
use crate::types::{About, DataType, DiscoveredNode, NodeKind, ObixValue};
use crate::xml::El;

/// Maximum points requested in a single `obix:BatchIn` RPC.
const BATCH_CHUNK_SIZE: usize = 64;

pub struct ObixRepublishProtocol {
    caps: Capabilities,
}

pub fn republish_factory() -> Box<dyn RepublishProtocol> {
    Box::new(ObixRepublishProtocol {
        caps: crate::capabilities(),
    })
}

#[derive(Clone)]
struct ConnParams {
    url: Url,
    username: Option<String>,
    password: Option<String>,
    insecure_tls: bool,
    timeout: Duration,
    batch: bool,
    discover_depth: usize,
    browse_depth: usize,
    browse_limit: usize,
}

impl fmt::Debug for ConnParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnParams")
            .field("url", &redact_url(&self.url))
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("insecure_tls", &self.insecure_tls)
            .field("timeout", &self.timeout)
            .field("batch", &self.batch)
            .field("discover_depth", &self.discover_depth)
            .field("browse_depth", &self.browse_depth)
            .field("browse_limit", &self.browse_limit)
            .finish()
    }
}

fn conn_str(conn: &Addressing, key: &str) -> Option<String> {
    conn.get(key)
        .map(json_scalar)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn conn_secret(conn: &Addressing, key: &str) -> Option<String> {
    let val = conn.get(key)?;
    let raw = match val {
        serde_json::Value::String(s) => s.clone(),
        _ => json_scalar(val),
    };
    if raw.is_empty() {
        None
    } else {
        Some(raw)
    }
}

fn conn_u64(conn: &Addressing, key: &str) -> Option<u64> {
    match conn.get(key)? {
        serde_json::Value::Number(n) => n.as_u64(),
        serde_json::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn conn_bool(conn: &Addressing, key: &str) -> Option<bool> {
    match conn.get(key)? {
        serde_json::Value::Bool(b) => Some(*b),
        serde_json::Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn parse_conn(conn: &Addressing) -> Result<ConnParams> {
    let raw_url = conn_str(conn, "url").ok_or_else(|| anyhow!("oBIX url is required"))?;
    let url = Url::parse(&raw_url)
        .with_context(|| format!("invalid oBIX url '{}'", redact_raw_url(&raw_url)))?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(anyhow!(
            "invalid oBIX url '{}': must use http or https with a host",
            redact_raw_url(&raw_url)
        ));
    }
    let timeout_ms = conn_u64(conn, "timeout_ms")
        .unwrap_or(10_000)
        .clamp(100, u32::MAX as u64) as u32;
    let discover_depth = conn_u64(conn, "discover_depth").unwrap_or(3).min(64) as usize;
    let browse_depth = conn_u64(conn, "browse_depth").unwrap_or(3).min(64) as usize;
    let browse_limit = conn_u64(conn, "browse_limit")
        .unwrap_or(500)
        .clamp(1, 100_000) as usize;

    Ok(ConnParams {
        url,
        username: conn_str(conn, "username"),
        password: conn_secret(conn, "password"),
        insecure_tls: conn_bool(conn, "insecure_tls").unwrap_or(false),
        timeout: Duration::from_millis(timeout_ms as u64),
        batch: conn_bool(conn, "batch").unwrap_or(true),
        discover_depth,
        browse_depth,
        browse_limit,
    })
}

fn build_client(params: &ConnParams) -> Result<ObixClient> {
    let mut cfg = ObixConfig::new(params.url.clone());
    cfg.username = params.username.clone();
    cfg.password = params.password.clone();
    cfg.insecure_tls = params.insecure_tls;
    cfg.timeout = params.timeout;
    ObixClient::new(cfg).map_err(|e| anyhow!("invalid oBIX client config: {e}"))
}

fn data_type_label(dt: DataType) -> &'static str {
    match dt {
        DataType::Bool => "bool",
        DataType::Int => "int",
        DataType::Real => "real",
        DataType::Enum => "enum",
        _ => "str",
    }
}

fn validate_data_type(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "real" => Some("real"),
        "bool" => Some("bool"),
        "int" => Some("int"),
        "str" => Some("str"),
        "enum" => Some("enum"),
        _ => None,
    }
}

fn obix_value_to_telemetry(val: &ObixValue) -> Option<TelemetryValue> {
    match val {
        ObixValue::Null => None,
        ObixValue::Real(r) => r.is_finite().then_some(TelemetryValue::Number(*r)),
        ObixValue::Int(i) => Some(TelemetryValue::Number(*i as f64)),
        ObixValue::Bool(b) => Some(TelemetryValue::Number(if *b { 1.0 } else { 0.0 })),
        ObixValue::Enum { ordinal, tag } => {
            if !tag.is_empty() {
                Some(TelemetryValue::Text(tag.clone()))
            } else {
                ordinal.map(|o| TelemetryValue::Number(o as f64))
            }
        }
        ObixValue::Str(s) => Some(TelemetryValue::Text(s.clone())),
        ObixValue::AbsTime(ts) => Some(TelemetryValue::Text(ts.to_string())),
        ObixValue::RelTime(d) => Some(TelemetryValue::Text(crate::xml::format_reltime(*d))),
    }
}

fn extract_obix_value(el: &El) -> ObixValue {
    let inline_range = el
        .named("range")
        .or_else(|| el.children.iter().find(|c| c.is("obix:Range")))
        .map(range_of);

    if let Some(out_el) = el.named("out") {
        if out_el.get("null") == Some("true")
            || out_el.get("display").is_some_and(|d| d.contains("{null}"))
        {
            return ObixValue::Null;
        }
        let val = value_of(out_el, inline_range.as_ref());
        if !val.is_null() {
            return val;
        }
    }

    let (val, _) = status_value_of(el, inline_range.as_ref());
    val
}

fn coerce_str_for_data_type(
    s: &str,
    expected_dt: &str,
) -> std::result::Result<TelemetryValue, String> {
    match expected_dt {
        "real" => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|n| n.is_finite())
            .map(TelemetryValue::Number)
            .ok_or_else(|| format!("cannot parse '{s}' as real")),
        "int" => s
            .trim()
            .parse::<i64>()
            .map(|i| TelemetryValue::Number(i as f64))
            .map_err(|_| format!("cannot parse '{s}' as int")),
        "bool" => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "active" | "on" => Ok(TelemetryValue::Number(1.0)),
            "false" | "0" | "inactive" | "off" => Ok(TelemetryValue::Number(0.0)),
            _ => Err(format!("cannot parse '{s}' as bool")),
        },
        _ => Ok(TelemetryValue::Text(s.to_string())),
    }
}

fn decode_point_element(el: &El, expected_dt: &str) -> std::result::Result<TelemetryValue, String> {
    if el.tag == "err" {
        return Err(err_to_error(el, "").to_string());
    }
    let val = extract_obix_value(el);
    if val.is_null() {
        return Err("null point value".to_string());
    }
    if let ObixValue::Str(ref s) = val {
        if matches!(expected_dt, "real" | "int" | "bool") {
            return coerce_str_for_data_type(s, expected_dt);
        }
    }
    obix_value_to_telemetry(&val).ok_or_else(|| "non-finite or empty oBIX value".to_string())
}

fn push_unique_node<'a>(
    base_url: &Url,
    node: &'a DiscoveredNode,
    seen: &mut HashSet<String>,
    out: &mut Vec<&'a DiscoveredNode>,
) {
    let key = rel(base_url, &node.href)
        .map(|u| href_key(&u))
        .unwrap_or_else(|_| node.href.trim_end_matches('/').to_string());
    if seen.insert(key) {
        out.push(node);
    }
}

fn collect_device_nodes<'a>(
    base_url: &Url,
    nodes: &'a [DiscoveredNode],
    seen: &mut HashSet<String>,
    out: &mut Vec<&'a DiscoveredNode>,
) {
    for node in nodes {
        if node.kind == NodeKind::Device {
            push_unique_node(base_url, node, seen, out);
        }
        collect_device_nodes(base_url, &node.sub_nodes, seen, out);
    }
}

fn collect_container_fallback<'a>(
    base_url: &Url,
    nodes: &'a [DiscoveredNode],
    seen: &mut HashSet<String>,
    out: &mut Vec<&'a DiscoveredNode>,
) {
    for node in nodes {
        if matches!(node.kind, NodeKind::Station | NodeKind::Folder) {
            let has_direct_points = node.sub_nodes.iter().any(|c| c.kind == NodeKind::Point);
            if has_direct_points {
                push_unique_node(base_url, node, seen, out);
            } else {
                collect_container_fallback(base_url, &node.sub_nodes, seen, out);
            }
        }
    }
}

fn build_device_record(
    client: &ObixClient,
    name: &str,
    key: String,
    href: &str,
    about: Option<&About>,
) -> DiscoveredDevice {
    let address = client
        .resolve_op(href, "")
        .map(|u| u.to_string())
        .unwrap_or_else(|_| href.to_string());
    let detail = match about {
        Some(a) => format!("{} ({href})", a.describe()),
        None => format!("oBIX ({href})"),
    };
    let vendor_name = about
        .map(|a| a.vendor_name.trim().to_string())
        .filter(|s| !s.is_empty());
    let model_name = about
        .map(|a| a.product_name.trim().to_string())
        .filter(|s| !s.is_empty());
    let _ = name;
    DiscoveredDevice {
        key,
        instance: None,
        address,
        detail,
        vendor_id: None,
        vendor_name,
        model_name,
    }
}

#[async_trait::async_trait]
impl RepublishProtocol for ObixRepublishProtocol {
    fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    async fn discover(&self, conn: &Addressing) -> Result<DiscoverOutcome> {
        let params = parse_conn(conn)?;
        let client = build_client(&params)?;
        let lobby = client
            .lobby()
            .await
            .map_err(|e| anyhow!("oBIX lobby failed: {e}"))?;
        let mut warnings = Vec::new();
        let about = match client.about(&lobby).await {
            Ok(a) => Some(a),
            Err(e) => {
                warnings.push(format!("failed to read oBIX about: {e}"));
                None
            }
        };

        let config_url = match &lobby.config {
            Some(u) => with_slash(u.clone()),
            None => client
                .resolve_op("config", "")
                .unwrap_or_else(|_| with_slash(client.lobby_url().clone())),
        };

        let max_requests = params.browse_limit.max(256);
        let tree = match client
            .discover_tree(&config_url, params.discover_depth, max_requests)
            .await
        {
            Ok(t) => t,
            Err(e) => {
                warnings.push(format!("failed to browse {}: {e}", config_url.path()));
                Vec::new()
            }
        };

        let mut device_nodes = Vec::new();
        let mut seen_hrefs = HashSet::new();
        collect_device_nodes(&config_url, &tree, &mut seen_hrefs, &mut device_nodes);
        if device_nodes.is_empty() {
            collect_container_fallback(&config_url, &tree, &mut seen_hrefs, &mut device_nodes);
        }
        if device_nodes.is_empty() {
            for node in &tree {
                if matches!(node.kind, NodeKind::Station | NodeKind::Folder) {
                    push_unique_node(&config_url, node, &mut seen_hrefs, &mut device_nodes);
                }
            }
        }

        let mut devices = Vec::new();
        if device_nodes.is_empty() {
            let fallback_name = about
                .as_ref()
                .map(|a| a.server_name.trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "obix-station".to_string());
            let key = base_key(&fallback_name).to_string();
            let href = path_of(&config_url);
            devices.push(build_device_record(
                &client,
                &fallback_name,
                key,
                &href,
                about.as_ref(),
            ));
        } else {
            let mut key_counts: HashMap<&str, usize> = HashMap::new();
            for node in &device_nodes {
                *key_counts.entry(base_key(&node.name)).or_insert(0) += 1;
            }
            let mut used_keys: HashSet<String> = HashSet::new();
            for (idx, node) in device_nodes.iter().enumerate() {
                let candidate_base = base_key(&node.name);
                let mut key = if key_counts.get(candidate_base).copied().unwrap_or(0) > 1 {
                    node.name.clone()
                } else {
                    candidate_base.to_string()
                };
                if key.trim().is_empty() {
                    key = format!("obix-device-{}", idx + 1);
                }
                if !used_keys.insert(key.clone()) {
                    key = format!("{key}-{}", idx + 1);
                    used_keys.insert(key.clone());
                }
                devices.push(build_device_record(
                    &client,
                    &node.name,
                    key,
                    &node.href,
                    about.as_ref(),
                ));
            }
        }

        Ok(DiscoverOutcome { devices, warnings })
    }

    async fn browse(&self, conn: &Addressing, device: &DiscoveredDevice) -> Result<BrowseOutcome> {
        let params = parse_conn(conn)?;
        let client = build_client(&params)?;
        let lobby = client.lobby().await.ok();

        let root_url = if !device.address.trim().is_empty() {
            match client.resolve_op(&device.address, "") {
                Ok(u) => u,
                Err(_) => lobby
                    .as_ref()
                    .and_then(|l| l.config.clone())
                    .map(with_slash)
                    .unwrap_or_else(|| with_slash(client.lobby_url().clone())),
            }
        } else {
            lobby
                .as_ref()
                .and_then(|l| l.config.clone())
                .map(with_slash)
                .unwrap_or_else(|| with_slash(client.lobby_url().clone()))
        };

        let mut points = Vec::new();
        let mut warnings = Vec::new();
        let mut visited = HashSet::new();
        let mut frontier: VecDeque<(Url, Vec<String>, usize)> = VecDeque::new();
        visited.insert(href_key(&root_url));
        frontier.push_back((root_url.clone(), Vec::new(), 0));

        let max_requests = params.browse_limit.max(64);
        let mut requests = 0usize;
        let mut truncated = false;

        while let Some((folder_url, tag_prefix, depth)) = frontier.pop_front() {
            if points.len() >= params.browse_limit || requests >= max_requests {
                truncated = true;
                break;
            }
            requests += 1;
            let nodes = match client.browse_folder(&folder_url).await {
                Ok(n) => n,
                Err(e) => {
                    if folder_url == root_url {
                        return Err(anyhow!("browse {} failed: {e}", folder_url.path()));
                    }
                    warnings.push(format!("browse {} skipped: {e}", folder_url.path()));
                    continue;
                }
            };

            for node in nodes {
                match node.kind {
                    NodeKind::Point => {
                        if points.len() >= params.browse_limit {
                            truncated = true;
                            break;
                        }
                        let dt = node.data_type.unwrap_or(DataType::Real);
                        let mut addressing = Addressing::new();
                        addressing.insert("path".into(), serde_json::json!(node.href));
                        addressing
                            .insert("data_type".into(), serde_json::json!(data_type_label(dt)));
                        let mut tag = tag_prefix.clone();
                        tag.push(node.name.clone());
                        points.push(DiscoveredPoint {
                            device_key: device.key.clone(),
                            name: Some(node.name),
                            description: None,
                            units: None,
                            value: None,
                            addressing,
                            suggested_tag_path: format!("{}/{}", device.key, tag.join("/")),
                        });
                    }
                    NodeKind::Folder | NodeKind::Station | NodeKind::Device => {
                        if depth >= params.browse_depth {
                            continue;
                        }
                        let Ok(child_url) = rel(&folder_url, &node.href).map(with_slash) else {
                            continue;
                        };
                        if visited.insert(href_key(&child_url)) {
                            let mut next_prefix = tag_prefix.clone();
                            next_prefix.push(node.name);
                            frontier.push_back((child_url, next_prefix, depth + 1));
                        }
                    }
                }
            }
        }

        if truncated {
            warnings.push(format!(
                "Browse capped at browse_limit={}.",
                params.browse_limit
            ));
        }

        // Batch-read preview values and engineering units when available.
        if params.batch {
            if let Some(ref lobby_doc) = lobby {
                if lobby_doc.batch.is_some() && !points.is_empty() {
                    let hrefs: Vec<String> = points
                        .iter()
                        .filter_map(|p| conn_str(&p.addressing, "path"))
                        .collect();
                    if hrefs.len() == points.len() {
                        for (pts_chunk, href_chunk) in points
                            .chunks_mut(BATCH_CHUNK_SIZE)
                            .zip(hrefs.chunks(BATCH_CHUNK_SIZE))
                        {
                            if let Ok(elements) = client.batch_read(lobby_doc, href_chunk).await {
                                for (pt, el) in pts_chunk.iter_mut().zip(elements.iter()) {
                                    if el.tag == "err" {
                                        continue;
                                    }
                                    if let Some(u) = el.get("unit") {
                                        pt.units = Some(unit_text(u));
                                    }
                                    if let Some(dt) = DataType::from_xml_tag(&el.tag) {
                                        pt.addressing.insert(
                                            "data_type".into(),
                                            serde_json::json!(data_type_label(dt)),
                                        );
                                    }
                                    pt.value = obix_value_to_telemetry(&extract_obix_value(el));
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok(BrowseOutcome { points, warnings })
    }

    async fn poll(&self, conn: &Addressing, points: &[PointConfig]) -> Result<PollOutcome> {
        let enabled: Vec<&PointConfig> = points.iter().filter(|p| p.enabled).collect();
        if enabled.is_empty() {
            return Ok(PollOutcome::default());
        }

        let params = parse_conn(conn)?;
        let client = build_client(&params)?;
        let mut outcome = PollOutcome::default();

        let lobby = client
            .lobby()
            .await
            .map_err(|e| anyhow!("oBIX connection failed: {e}"))?;

        let mut valid: Vec<(&PointConfig, String, &'static str)> =
            Vec::with_capacity(enabled.len());
        for point in &enabled {
            let Some(path) = conn_str(&point.addressing, "path") else {
                outcome.failures.push(PointFailure {
                    point: (*point).clone(),
                    error: "missing oBIX path".into(),
                });
                continue;
            };
            if let Err(err) = client.resolve_op(&path, "") {
                outcome.failures.push(PointFailure {
                    point: (*point).clone(),
                    error: format!("invalid oBIX path: {err}"),
                });
                continue;
            }
            let raw_dt = conn_str(&point.addressing, "data_type").unwrap_or_else(|| "real".into());
            let Some(dt) = validate_data_type(&raw_dt) else {
                outcome.failures.push(PointFailure {
                    point: (*point).clone(),
                    error: format!("unsupported data_type '{raw_dt}'"),
                });
                continue;
            };
            valid.push((*point, path, dt));
        }

        if valid.is_empty() {
            return Ok(outcome);
        }

        let use_batch = params.batch && lobby.batch.is_some();
        if use_batch {
            for chunk in valid.chunks(BATCH_CHUNK_SIZE) {
                let hrefs: Vec<String> = chunk.iter().map(|(_, p, _)| p.clone()).collect();
                match client.batch_read(&lobby, &hrefs).await {
                    Ok(elements) => {
                        for ((point, _, expected_dt), el) in chunk.iter().zip(elements.iter()) {
                            match decode_point_element(el, expected_dt) {
                                Ok(value) => outcome.samples.push(PointSample {
                                    point: (*point).clone(),
                                    value,
                                    topic: String::new(),
                                    timestamp_ms: now_millis(),
                                }),
                                Err(error) => outcome.failures.push(PointFailure {
                                    point: (*point).clone(),
                                    error,
                                }),
                            }
                        }
                    }
                    Err(batch_err) => {
                        outcome.warnings.push(format!(
                            "oBIX batch_read failed ({batch_err}); falling back to per-point reads"
                        ));
                        poll_individually(&client, chunk, &mut outcome).await;
                    }
                }
            }
        } else {
            poll_individually(&client, &valid, &mut outcome).await;
        }

        Ok(outcome)
    }
}

async fn poll_individually(
    client: &ObixClient,
    targets: &[(&PointConfig, String, &'static str)],
    outcome: &mut PollOutcome,
) {
    for (point, path, expected_dt) in targets {
        match client.read_point_el(path).await {
            Ok(el) => match decode_point_element(&el, expected_dt) {
                Ok(value) => outcome.samples.push(PointSample {
                    point: (*point).clone(),
                    value,
                    topic: String::new(),
                    timestamp_ms: now_millis(),
                }),
                Err(error) => outcome.failures.push(PointFailure {
                    point: (*point).clone(),
                    error,
                }),
            },
            Err(err) => outcome.failures.push(PointFailure {
                point: (*point).clone(),
                error: err.to_string(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::xml::parse;

    #[test]
    fn parses_all_connection_fields_with_defaults_and_clamping() {
        let mut conn = Addressing::new();
        conn.insert("url".into(), serde_json::json!("https://station/obix/"));
        let params = parse_conn(&conn).unwrap();
        assert_eq!(params.url.as_str(), "https://station/obix/");
        assert_eq!(params.username, None);
        assert_eq!(params.password, None);
        assert!(!params.insecure_tls);
        assert_eq!(params.timeout, Duration::from_millis(10_000));
        assert!(params.batch);
        assert_eq!(params.discover_depth, 3);
        assert_eq!(params.browse_depth, 3);
        assert_eq!(params.browse_limit, 500);

        // Out-of-range numeric values clamp cleanly without wraparound.
        conn.insert("timeout_ms".into(), serde_json::json!(u64::MAX));
        conn.insert("discover_depth".into(), serde_json::json!(999));
        conn.insert("browse_depth".into(), serde_json::json!(999));
        conn.insert("browse_limit".into(), serde_json::json!(0));
        conn.insert("batch".into(), serde_json::json!("false"));
        conn.insert("insecure_tls".into(), serde_json::json!(true));
        conn.insert("username".into(), serde_json::json!("op"));
        conn.insert("password".into(), serde_json::json!("pw"));
        let clamped = parse_conn(&conn).unwrap();
        assert_eq!(clamped.timeout, Duration::from_millis(u32::MAX as u64));
        assert_eq!(clamped.discover_depth, 64);
        assert_eq!(clamped.browse_depth, 64);
        assert_eq!(clamped.browse_limit, 1);
        assert!(!clamped.batch);
        assert!(clamped.insecure_tls);
        assert_eq!(clamped.username.as_deref(), Some("op"));
        assert_eq!(clamped.password.as_deref(), Some("pw"));
        let debug_str = format!("{clamped:?}");
        assert!(!debug_str.contains("pw"));
        assert!(debug_str.contains("[REDACTED]"));
    }

    #[test]
    fn decodes_point_elements_and_errors() {
        let real_el = parse(r#"<real val="21.5" status="ok"><real name="out" val="22.5"/></real>"#)
            .unwrap()
            .unwrap();
        assert_eq!(
            decode_point_element(&real_el, "real").unwrap(),
            TelemetryValue::Number(22.5)
        );

        let bool_el = parse(r#"<bool val="true"/>"#).unwrap().unwrap();
        assert_eq!(
            decode_point_element(&bool_el, "bool").unwrap(),
            TelemetryValue::Number(1.0)
        );

        let enum_el = parse(r#"<enum val="occupied"/>"#).unwrap().unwrap();
        assert_eq!(
            decode_point_element(&enum_el, "enum").unwrap(),
            TelemetryValue::Text("occupied".into())
        );

        let err_el = parse(r#"<err is="obix:BadUriErr" display="Missing"/>"#)
            .unwrap()
            .unwrap();
        assert!(decode_point_element(&err_el, "real").is_err());

        let null_el = parse(r#"<real null="true"/>"#).unwrap().unwrap();
        assert!(decode_point_element(&null_el, "real").is_err());
    }

    #[test]
    fn parse_conn_redacts_credentials_in_malformed_urls() {
        for raw in [
            "https://user:s3cr3t@host:bad/obix/",
            "user:s3cr3t@host:bad/obix",
        ] {
            let mut conn = Addressing::new();
            conn.insert("url".into(), serde_json::json!(raw));
            let err = parse_conn(&conn).unwrap_err();
            let msg = format!("{err:#}");
            assert!(!msg.contains("s3cr3t"), "leaked password in: {msg}");
            assert!(!msg.contains("user"), "leaked username in: {msg}");
            assert!(
                msg.contains("[REDACTED]"),
                "missing redaction marker: {msg}"
            );
        }
    }

    #[test]
    fn decode_point_element_coerces_str_tags_when_numeric_or_bool_expected() {
        let int_str = parse(r#"<str val="42"/>"#).unwrap().unwrap();
        assert_eq!(
            decode_point_element(&int_str, "int").unwrap(),
            TelemetryValue::Number(42.0)
        );

        let real_str = parse(r#"<str val="42.5"/>"#).unwrap().unwrap();
        assert_eq!(
            decode_point_element(&real_str, "real").unwrap(),
            TelemetryValue::Number(42.5)
        );

        let bool_str = parse(r#"<str val="true"/>"#).unwrap().unwrap();
        assert_eq!(
            decode_point_element(&bool_str, "bool").unwrap(),
            TelemetryValue::Number(1.0)
        );

        let plain_str = parse(r#"<str val="occupied"/>"#).unwrap().unwrap();
        assert_eq!(
            decode_point_element(&plain_str, "str").unwrap(),
            TelemetryValue::Text("occupied".into())
        );

        let invalid_str = parse(r#"<str val="abc"/>"#).unwrap().unwrap();
        assert!(decode_point_element(&invalid_str, "int").is_err());
        assert!(decode_point_element(&invalid_str, "real").is_err());
        assert!(decode_point_element(&invalid_str, "bool").is_err());
    }

    #[test]
    fn collect_device_nodes_deduplicates_by_canonical_href() {
        let dev_with_slash = DiscoveredNode {
            name: "AHU1".into(),
            href: "/obix/config/AHU1/".into(),
            kind: NodeKind::Device,
            data_type: None,
            writable: false,
            enabled: true,
            sub_nodes: Vec::new(),
        };
        let dev_without_slash = DiscoveredNode {
            name: "AHU1".into(),
            href: "/obix/config/AHU1".into(),
            kind: NodeKind::Device,
            data_type: None,
            writable: false,
            enabled: true,
            sub_nodes: Vec::new(),
        };
        let tree = vec![
            DiscoveredNode {
                name: "FolderA".into(),
                href: "/obix/config/FolderA/".into(),
                kind: NodeKind::Folder,
                data_type: None,
                writable: false,
                enabled: true,
                sub_nodes: vec![dev_with_slash],
            },
            DiscoveredNode {
                name: "FolderB".into(),
                href: "/obix/config/FolderB/".into(),
                kind: NodeKind::Folder,
                data_type: None,
                writable: false,
                enabled: true,
                sub_nodes: vec![dev_without_slash],
            },
        ];

        let base_url = Url::parse("https://station/obix/config/").unwrap();
        let mut seen = HashSet::new();
        let mut collected = Vec::new();
        collect_device_nodes(&base_url, &tree, &mut seen, &mut collected);
        assert_eq!(collected.len(), 1);
    }
}
