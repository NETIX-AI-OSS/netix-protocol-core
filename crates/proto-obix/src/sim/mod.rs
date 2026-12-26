//! oBIX 1.1 simulator adapter: serves the shared simulation as an HTTP/XML oBIX station via axum.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path as AxumPath, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use proto_api::{Addressing, Capabilities, PointKind as NeutralPointKind, PointValue};
use sim_core::{AppMetrics, SimProtocol, SimServeContext, Simulation};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use crate::xml::{parse, El};

const BASE64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Encode bytes as standard Base64 without padding dependency.
fn base64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk.first().copied().unwrap_or(0);
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        let n = ((b0 as u32) << 16) | ((b1 as u32) << 8) | (b2 as u32);
        let push = |out: &mut String, idx: usize| {
            if let Some(&ch) = BASE64_TABLE.get(idx) {
                out.push(ch as char);
            }
        };
        push(&mut out, ((n >> 18) & 0x3F) as usize);
        push(&mut out, ((n >> 12) & 0x3F) as usize);
        if chunk.len() > 1 {
            push(&mut out, ((n >> 6) & 0x3F) as usize);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            push(&mut out, (n & 0x3F) as usize);
        } else {
            out.push('=');
        }
    }
    out
}

#[derive(Clone)]
struct SimPointEntry {
    device_id: u32,
    object_type: String,
    instance: u32,
    label: String,
    slug: String,
    contract: &'static str,
    units: Option<String>,
}

#[derive(Clone)]
struct SimDeviceEntry {
    name: String,
    slug: String,
    points: Vec<SimPointEntry>,
}

#[derive(Clone)]
struct AboutMeta {
    server_name: String,
    vendor_name: String,
    product_name: String,
}

#[derive(Clone)]
struct ServerState {
    sim: Arc<Mutex<Simulation>>,
    metrics: Arc<AppMetrics>,
    devices: Vec<SimDeviceEntry>,
    device_by_slug: HashMap<String, usize>,
    point_by_path: HashMap<String, (usize, usize)>,
    expected_auth: Option<String>,
    about: AboutMeta,
}

fn sanitize_slug(raw: &str, fallback_id: u32, used: &mut HashSet<String>) -> String {
    let clean: String = raw
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let base = if clean.is_empty() || clean == "." || clean == ".." {
        format!("id_{fallback_id}")
    } else {
        clean
    };
    if used.insert(base.clone()) {
        return base;
    }
    let mut candidate = format!("{base}_{fallback_id}");
    let mut suffix = 1u32;
    while !used.insert(candidate.clone()) {
        candidate = format!("{base}_{fallback_id}_{suffix}");
        suffix = suffix.saturating_add(1);
    }
    candidate
}

fn point_contract(kind: NeutralPointKind) -> &'static str {
    match kind {
        NeutralPointKind::Analog => "obix:Point control:NumericPoint",
        NeutralPointKind::Binary => "obix:Point control:BooleanPoint",
        NeutralPointKind::MultiState => "obix:Point control:EnumPoint",
        NeutralPointKind::Text => "obix:Point control:StringPoint",
    }
}

struct SimIndex {
    devices: Vec<SimDeviceEntry>,
    device_by_slug: HashMap<String, usize>,
    point_by_path: HashMap<String, (usize, usize)>,
}

fn build_index(sim: &Simulation) -> SimIndex {
    let mut devices = Vec::with_capacity(sim.devices.len());
    let mut device_by_slug = HashMap::new();
    let mut point_by_path = HashMap::new();
    let mut used_dev_slugs = HashSet::new();

    for (dev_idx, device) in sim.devices.iter().enumerate() {
        let dev_slug = sanitize_slug(&device.name, device.device_id, &mut used_dev_slugs);
        let mut used_pt_slugs = HashSet::new();
        let mut points = Vec::with_capacity(device.points.len());

        for (pt_idx, pt) in device.points.iter().enumerate() {
            let pt_slug = sanitize_slug(&pt.label, pt.instance, &mut used_pt_slugs);
            let canonical_path = format!("/obix/config/{dev_slug}/{pt_slug}");
            point_by_path.insert(canonical_path, (dev_idx, pt_idx));
            points.push(SimPointEntry {
                device_id: device.device_id,
                object_type: pt.object_type.clone(),
                instance: pt.instance,
                label: pt.label.clone(),
                slug: pt_slug,
                contract: point_contract(pt.kind),
                units: pt.units.clone(),
            });
        }

        device_by_slug.insert(dev_slug.clone(), dev_idx);
        devices.push(SimDeviceEntry {
            name: device.name.clone(),
            slug: dev_slug,
            points,
        });
    }

    SimIndex {
        devices,
        device_by_slug,
        point_by_path,
    }
}

fn xml_response(status: StatusCode, el: &El) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/xml; charset=utf-8"),
    );
    (status, headers, el.to_xml()).into_response()
}

fn unauthorized_response() -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/xml; charset=utf-8"),
    );
    headers.insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Basic realm=\"oBIX\""),
    );
    let err = El::new("err")
        .attr("is", "obix:PermissionErr")
        .attr("display", "Unauthorized");
    (StatusCode::UNAUTHORIZED, headers, err.to_xml()).into_response()
}

fn check_auth(state: &ServerState, headers: &HeaderMap) -> bool {
    let Some(expected) = &state.expected_auth else {
        return true;
    };
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        == Some(expected.as_str())
}

fn point_xml_element(entry: &SimPointEntry, dev_slug: &str, value: PointValue) -> El {
    let (tag, val_str) = match value {
        PointValue::Float(v) => (
            "real",
            if v.is_finite() {
                Some(v.to_string())
            } else {
                None
            },
        ),
        PointValue::Bool(b) => ("bool", Some(if b { "true" } else { "false" }.to_string())),
        PointValue::UInt(u) => ("enum", Some(u.to_string())),
        PointValue::Int(i) => ("int", Some(i.to_string())),
        PointValue::Text(s) => ("str", Some(s)),
    };

    let mut out = El::new(tag).attr("name", "out").attr("status", "ok");
    match &val_str {
        Some(v) => out.set("val", v.as_str()),
        None => out.set("null", "true"),
    }

    let href = format!("/obix/config/{dev_slug}/{}/", entry.slug);
    let mut el = El::new(tag)
        .attr("name", &entry.label)
        .attr("href", href)
        .attr("is", entry.contract)
        .attr("status", "ok")
        .opt("unit", entry.units.as_deref());
    match &val_str {
        Some(v) => el.set("val", v.as_str()),
        None => el.set("null", "true"),
    }
    el.push(out);
    el
}

fn normalize_point_path(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let path = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        url::Url::parse(trimmed).ok()?.path().to_string()
    } else {
        trimmed.split('?').next().unwrap_or(trimmed).to_string()
    };
    let clean = path.trim_end_matches('/');
    if clean.starts_with('/') {
        Some(clean.to_string())
    } else {
        Some(format!("/{clean}"))
    }
}

fn lobby_el() -> El {
    El::new("obj")
        .attr("href", "/obix/")
        .attr("is", "obix:Lobby")
        .child(
            El::new("ref")
                .attr("name", "about")
                .attr("href", "about/")
                .attr("is", "obix:About"),
        )
        .child(
            El::new("op")
                .attr("name", "batch")
                .attr("href", "batch/")
                .attr("in", "obix:BatchIn")
                .attr("out", "obix:BatchOut"),
        )
        .child(
            El::new("ref")
                .attr("name", "config")
                .attr("href", "config/")
                .attr("is", "baja:Station"),
        )
}

async fn handle_lobby(State(state): State<Arc<ServerState>>, headers: HeaderMap) -> Response {
    if !check_auth(&state, &headers) {
        return unauthorized_response();
    }
    state.metrics.record_request("obix_lobby", None);
    xml_response(StatusCode::OK, &lobby_el())
}

async fn handle_about(State(state): State<Arc<ServerState>>, headers: HeaderMap) -> Response {
    if !check_auth(&state, &headers) {
        return unauthorized_response();
    }
    state.metrics.record_request("obix_about", None);
    let about = El::new("obj")
        .attr("href", "/obix/about/")
        .attr("is", "obix:About")
        .child(
            El::new("str")
                .attr("name", "serverName")
                .attr("val", &state.about.server_name),
        )
        .child(
            El::new("str")
                .attr("name", "vendorName")
                .attr("val", &state.about.vendor_name),
        )
        .child(
            El::new("str")
                .attr("name", "productName")
                .attr("val", &state.about.product_name),
        )
        .child(
            El::new("str")
                .attr("name", "productVersion")
                .attr("val", env!("CARGO_PKG_VERSION")),
        )
        .child(El::new("str").attr("name", "tz").attr("val", "UTC"));
    xml_response(StatusCode::OK, &about)
}

async fn handle_config(State(state): State<Arc<ServerState>>, headers: HeaderMap) -> Response {
    if !check_auth(&state, &headers) {
        return unauthorized_response();
    }
    state.metrics.record_request("obix_config", None);
    let mut obj = El::new("obj")
        .attr("href", "/obix/config/")
        .attr("is", "baja:Station");
    for dev in &state.devices {
        obj.push(
            El::new("ref")
                .attr("name", &dev.name)
                .attr("href", format!("{}/", dev.slug))
                .attr("is", "driver:Device"),
        );
    }
    xml_response(StatusCode::OK, &obj)
}

async fn handle_device(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    AxumPath(device_slug): AxumPath<String>,
) -> Response {
    if !check_auth(&state, &headers) {
        return unauthorized_response();
    }
    state.metrics.record_request("obix_device", None);
    let Some(dev) = state
        .device_by_slug
        .get(&device_slug)
        .and_then(|&idx| state.devices.get(idx))
    else {
        return xml_response(
            StatusCode::NOT_FOUND,
            &El::new("err")
                .attr("is", "obix:BadUriErr")
                .attr("display", format!("Unknown device: {device_slug}")),
        );
    };
    let mut obj = El::new("obj")
        .attr("name", &dev.name)
        .attr("href", format!("/obix/config/{}/", dev.slug))
        .attr("is", "driver:Device");
    for pt in &dev.points {
        obj.push(
            El::new("ref")
                .attr("name", &pt.label)
                .attr("href", format!("{}/", pt.slug))
                .attr("is", pt.contract),
        );
    }
    xml_response(StatusCode::OK, &obj)
}

async fn handle_point(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    AxumPath((device_slug, point_slug)): AxumPath<(String, String)>,
) -> Response {
    if !check_auth(&state, &headers) {
        return unauthorized_response();
    }
    state.metrics.record_request("obix_read_point", None);
    let key = format!("/obix/config/{device_slug}/{point_slug}");
    let Some(&(dev_idx, pt_idx)) = state.point_by_path.get(&key) else {
        return xml_response(
            StatusCode::NOT_FOUND,
            &El::new("err")
                .attr("is", "obix:BadUriErr")
                .attr("display", format!("Unknown point: {key}")),
        );
    };
    let (Some(dev), Some(entry)) = (
        state.devices.get(dev_idx),
        state
            .devices
            .get(dev_idx)
            .and_then(|d| d.points.get(pt_idx)),
    ) else {
        return xml_response(
            StatusCode::NOT_FOUND,
            &El::new("err")
                .attr("is", "obix:BadUriErr")
                .attr("display", "Point index mismatch"),
        );
    };
    let sim = state.sim.lock().await;
    let Some(val) = sim.neutral_value(entry.device_id, &entry.object_type, entry.instance) else {
        return xml_response(
            StatusCode::NOT_FOUND,
            &El::new("err")
                .attr("is", "obix:BadUriErr")
                .attr("display", format!("Missing simulated point: {key}")),
        );
    };
    let el = point_xml_element(entry, &dev.slug, val);
    xml_response(StatusCode::OK, &el)
}

async fn handle_batch(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !check_auth(&state, &headers) {
        return unauthorized_response();
    }
    state.metrics.record_request("obix_batch", None);
    let Ok(text) = std::str::from_utf8(&body) else {
        return xml_response(
            StatusCode::BAD_REQUEST,
            &El::new("err")
                .attr("is", "obix:UnsupportedErr")
                .attr("display", "Request body is not valid UTF-8"),
        );
    };
    let root = match parse(text) {
        Ok(Some(el)) => el,
        _ => {
            return xml_response(
                StatusCode::BAD_REQUEST,
                &El::new("err")
                    .attr("is", "obix:UnsupportedErr")
                    .attr("display", "Malformed XML batch request"),
            );
        }
    };

    let items = if root.tag == "list" {
        root.children
    } else {
        root.children
            .into_iter()
            .find(|c| c.tag == "list")
            .map(|l| l.children)
            .unwrap_or_default()
    };

    let sim = state.sim.lock().await;
    let mut out = El::new("list").attr("is", "obix:BatchOut");
    for item in &items {
        let Some(raw_val) = item.get("val") else {
            out.push(
                El::new("err")
                    .attr("is", "obix:BadUriErr")
                    .attr("display", "Batch item missing val attribute"),
            );
            continue;
        };
        let Some(norm) = normalize_point_path(raw_val) else {
            out.push(
                El::new("err")
                    .attr("is", "obix:BadUriErr")
                    .attr("display", format!("Invalid URI: {raw_val}")),
            );
            continue;
        };
        let Some(&(dev_idx, pt_idx)) = state.point_by_path.get(&norm) else {
            out.push(
                El::new("err")
                    .attr("is", "obix:BadUriErr")
                    .attr("display", format!("Unknown point: {raw_val}")),
            );
            continue;
        };
        let (Some(dev), Some(entry)) = (
            state.devices.get(dev_idx),
            state
                .devices
                .get(dev_idx)
                .and_then(|d| d.points.get(pt_idx)),
        ) else {
            out.push(
                El::new("err")
                    .attr("is", "obix:BadUriErr")
                    .attr("display", format!("Unknown point: {raw_val}")),
            );
            continue;
        };
        match sim.neutral_value(entry.device_id, &entry.object_type, entry.instance) {
            Some(val) => out.push(point_xml_element(entry, &dev.slug, val)),
            None => out.push(
                El::new("err")
                    .attr("is", "obix:BadUriErr")
                    .attr("display", format!("Missing simulated point: {raw_val}")),
            ),
        }
    }
    xml_response(StatusCode::OK, &out)
}

fn resolve_bind_addr(options: &Addressing, port: u16) -> anyhow::Result<SocketAddr> {
    let raw = options
        .get("bind")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    match raw {
        Some(spec) => {
            if let Ok(addr) = spec.parse::<SocketAddr>() {
                Ok(addr)
            } else if let Ok(ip) = spec.parse::<IpAddr>() {
                Ok(SocketAddr::new(ip, port))
            } else {
                Ok(format!("{spec}:{port}").parse()?)
            }
        }
        None => Ok(SocketAddr::from(([0, 0, 0, 0], port))),
    }
}

fn option_str(options: &Addressing, key: &str) -> Option<String> {
    options
        .get(key)
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Simulator-side oBIX adapter.
pub struct ObixSimProtocol {
    caps: Capabilities,
}

/// Factory used by the registry to construct the adapter from config options.
pub fn sim_factory(_options: &Addressing) -> anyhow::Result<Box<dyn SimProtocol>> {
    Ok(Box::new(ObixSimProtocol {
        caps: crate::capabilities(),
    }))
}

#[async_trait::async_trait]
impl SimProtocol for ObixSimProtocol {
    fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    async fn serve(self: Box<Self>, ctx: SimServeContext) -> anyhow::Result<()> {
        let index = {
            let sim = ctx.sim.lock().await;
            build_index(&sim)
        };
        let point_count: usize = index.devices.iter().map(|d| d.points.len()).sum();

        let expected_auth = option_str(&ctx.options, "username").map(|user| {
            let pass = ctx
                .options
                .get("password")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            format!(
                "Basic {}",
                base64_encode(format!("{user}:{pass}").as_bytes())
            )
        });

        let about = AboutMeta {
            server_name: option_str(&ctx.options, "server_name")
                .unwrap_or_else(|| "NETIX Simulator".to_string()),
            vendor_name: option_str(&ctx.options, "vendor_name")
                .unwrap_or_else(|| "NETIX".to_string()),
            product_name: option_str(&ctx.options, "product_name")
                .unwrap_or_else(|| "oBIX Simulator".to_string()),
        };

        let state = Arc::new(ServerState {
            sim: Arc::clone(&ctx.sim),
            metrics: Arc::clone(&ctx.metrics),
            devices: index.devices,
            device_by_slug: index.device_by_slug,
            point_by_path: index.point_by_path,
            expected_auth,
            about,
        });

        let app = Router::new()
            .route("/obix/", get(handle_lobby))
            .route("/obix/about/", get(handle_about))
            .route("/obix/config/", get(handle_config))
            .route("/obix/config/{device}/", get(handle_device))
            .route("/obix/config/{device}/{point}/", get(handle_point))
            .route("/obix/batch/", post(handle_batch))
            .with_state(state);

        let bind_addr = resolve_bind_addr(&ctx.options, ctx.port)?;
        let listener = TcpListener::bind(bind_addr).await?;
        let local_addr = listener.local_addr()?;

        ctx.log_line(format!(
            "oBIX HTTP listening on http://{local_addr}/obix/ ({point_count} points)"
        ));

        let cancel = ctx.cancel.clone();
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                cancel.cancelled().await;
            })
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_encodes_basic_auth_credentials() {
        assert_eq!(base64_encode(b"admin:password"), "YWRtaW46cGFzc3dvcmQ=");
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"a"), "YQ==");
        assert_eq!(base64_encode(b"ab"), "YWI=");
    }

    #[test]
    fn normalize_point_path_handles_urls_and_relative_paths() {
        assert_eq!(
            normalize_point_path("http://127.0.0.1:8080/obix/config/DEV-001/temp/"),
            Some("/obix/config/DEV-001/temp".into())
        );
        assert_eq!(
            normalize_point_path("/obix/config/DEV-001/temp/?q=1"),
            Some("/obix/config/DEV-001/temp".into())
        );
        assert_eq!(normalize_point_path("   "), None);
    }

    #[test]
    fn simulator_lobby_does_not_advertise_watch_service() {
        let el = lobby_el();
        assert!(el.named("about").is_some());
        assert!(el.named("batch").is_some());
        assert!(el.named("config").is_some());
        assert!(el.named("watchService").is_none());
        assert!(el.children.iter().all(|c| !c.is("obix:WatchService")));
    }
}
