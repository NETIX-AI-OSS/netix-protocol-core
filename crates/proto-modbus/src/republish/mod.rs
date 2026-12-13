//! Modbus TCP republisher adapter: manual endpoint connection, register-range browse, and value polling with per-point datatype/word-order/scale decoding.

mod scan;

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr, ToSocketAddrs};
use std::time::Duration;

use anyhow::{anyhow, Context as _, Result};
use futures_util::stream::{self, StreamExt};
use proto_api::{Addressing, Capabilities};
use republish_core::model::{
    now_millis, BrowseOutcome, DiscoverOutcome, DiscoveredDevice, DiscoveredPoint, PointConfig,
    PointFailure, PointSample, PollOutcome, TelemetryValue,
};
use republish_core::RepublishProtocol;
use tokio::time::timeout;
use tokio_modbus::client::Context;
use tokio_modbus::prelude::{ReadCode, Reader};
use tokio_modbus::Slave;

/// Default register range when connection fields are unset.
const DEFAULT_BROWSE_START: u16 = 0;
const DEFAULT_BROWSE_COUNT: u16 = 32;
/// Stop scanning a table after this many consecutive unreadable addresses.
const MAX_CONSECUTIVE_GAPS: u16 = 8;
/// Read Device Identification (function 43 / MEI 14) object ids.
const ID_VENDOR_NAME: u8 = 0x00;
const ID_PRODUCT_CODE: u8 = 0x01;
const ID_PRODUCT_NAME: u8 = 0x04;
const ID_MODEL_NAME: u8 = 0x05;
/// A stream read split over more responses than this is a misbehaving device, not a long object list.
const MAX_IDENTIFICATION_READS: usize = 4;

pub struct ModbusRepublishProtocol {
    caps: Capabilities,
}

pub fn republish_factory() -> Box<dyn RepublishProtocol> {
    Box::new(ModbusRepublishProtocol {
        caps: crate::capabilities(),
    })
}

struct ConnParams {
    host: String,
    port: u16,
    unit: u8,
    timeout: Duration,
    scan_concurrency: usize,
    max_hosts: u32,
    browse_start: u16,
    browse_count: u16,
}

impl Clone for ConnParams {
    fn clone(&self) -> Self {
        Self {
            host: self.host.clone(),
            port: self.port,
            unit: self.unit,
            timeout: self.timeout,
            scan_concurrency: self.scan_concurrency,
            max_hosts: self.max_hosts,
            browse_start: self.browse_start,
            browse_count: self.browse_count,
        }
    }
}

fn conn_str(conn: &Addressing, key: &str) -> Option<String> {
    conn.get(key).map(republish_core::model::json_scalar)
}

fn conn_u64(conn: &Addressing, key: &str) -> Option<u64> {
    match conn.get(key)? {
        serde_json::Value::Number(n) => n.as_u64(),
        serde_json::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn parse_conn(conn: &Addressing) -> Result<ConnParams> {
    let host = conn_str(conn, "host")
        .filter(|h| !h.trim().is_empty())
        .ok_or_else(|| anyhow!("Modbus host is required"))?;
    let port = conn_u64(conn, "port").unwrap_or(502) as u16;
    let unit = conn_u64(conn, "unit_id").unwrap_or(1) as u8;
    let timeout_ms = conn_u64(conn, "timeout_ms").unwrap_or(1000);
    Ok(ConnParams {
        host: host.trim().to_string(),
        port,
        unit,
        timeout: Duration::from_millis(timeout_ms.max(100)),
        scan_concurrency: conn_u64(conn, "scan_concurrency").unwrap_or(32).max(1) as usize,
        max_hosts: conn_u64(conn, "max_hosts")
            .unwrap_or(scan::DEFAULT_MAX_HOSTS as u64)
            .max(1) as u32,
        browse_start: conn_u64(conn, "browse_start")
            .unwrap_or(DEFAULT_BROWSE_START as u64)
            .min(u16::MAX as u64) as u16,
        browse_count: conn_u64(conn, "browse_count")
            .unwrap_or(DEFAULT_BROWSE_COUNT as u64)
            .clamp(1, u16::MAX as u64) as u16,
    })
}

fn socket_addr(host: &str, port: u16) -> Result<SocketAddr> {
    format!("{host}:{port}")
        .to_socket_addrs()
        .with_context(|| format!("failed to resolve {host}:{port}"))?
        .next()
        .ok_or_else(|| anyhow!("no address for {host}:{port}"))
}

fn endpoint_label(host: &str, port: u16) -> String {
    format!("{host}:{port}")
}

async fn connect_addr(
    addr: SocketAddr,
    unit: u8,
    connect_timeout: Duration,
    label: &str,
) -> Result<Context> {
    let ctx = timeout(
        connect_timeout,
        tokio_modbus::client::tcp::connect_slave(addr, Slave(unit)),
    )
    .await
    .map_err(|_| anyhow!("connect to {label} timed out"))?
    .with_context(|| format!("failed to connect to {label}"))?;
    Ok(ctx)
}

async fn connect(params: &ConnParams) -> Result<Context> {
    let addr = socket_addr(&params.host, params.port)?;
    connect_addr(
        addr,
        params.unit,
        params.timeout,
        &endpoint_label(&params.host, params.port),
    )
    .await
}

async fn probe_modbus(ctx: &mut Context) -> Option<&'static str> {
    if ctx.read_holding_registers(0, 1).await.ok()?.is_ok() {
        return Some("holding");
    }
    if ctx.read_input_registers(0, 1).await.ok()?.is_ok() {
        return Some("input");
    }
    if ctx.read_coils(0, 1).await.ok()?.is_ok() {
        return Some("coil");
    }
    if ctx.read_discrete_inputs(0, 1).await.ok()?.is_ok() {
        return Some("discrete");
    }
    None
}

/// How a device answered one Read Device Identification category.
enum Identification {
    /// The objects it returned, by object id.
    Objects(HashMap<u8, String>),
    /// A Modbus exception: it does not serve this category, but may serve a lower one.
    Refused,
    /// No answer at all, or a broken one: asking again on this connection is pointless.
    Silent,
}

/// One stream read of a category from object 0, following `more_follows`.
async fn read_identification(
    ctx: &mut Context,
    read_code: ReadCode,
    read_timeout: Duration,
) -> Identification {
    let mut objects = HashMap::new();
    let mut object_id = 0u8;
    for _ in 0..MAX_IDENTIFICATION_READS {
        let response = match timeout(
            read_timeout,
            ctx.read_device_identification(read_code, object_id),
        )
        .await
        {
            Ok(Ok(Ok(response))) => response,
            Ok(Ok(Err(_exception))) if objects.is_empty() => return Identification::Refused,
            _ if objects.is_empty() => return Identification::Silent,
            _ => break,
        };
        for object in &response.device_id_objects {
            if let Some(text) = object
                .value_as_str()
                .map(str::trim)
                .filter(|text| !text.is_empty())
            {
                objects.entry(object.id).or_insert_with(|| text.to_string());
            }
        }
        if !response.more_follows {
            break;
        }
        object_id = response.next_object_id;
    }
    Identification::Objects(objects)
}

/// Vendor and model from Read Device Identification, best-effort: meters answer the basic category (VendorName,
/// ProductCode), many the regular one too (ProductName, ModelName), and plenty neither.
async fn read_identity(
    ctx: &mut Context,
    read_timeout: Duration,
) -> (Option<String>, Option<String>) {
    let mut objects = HashMap::new();
    for read_code in [ReadCode::Regular, ReadCode::Basic] {
        match read_identification(ctx, read_code, read_timeout).await {
            Identification::Objects(found) => {
                objects = found;
                break;
            }
            Identification::Refused => continue,
            Identification::Silent => break,
        }
    }
    let text = |id: u8| objects.get(&id).cloned();
    let model = text(ID_MODEL_NAME)
        .or_else(|| text(ID_PRODUCT_NAME))
        .or_else(|| text(ID_PRODUCT_CODE));
    (text(ID_VENDOR_NAME), model)
}

async fn probe_host(ip: Ipv4Addr, params: &ConnParams) -> Option<DiscoveredDevice> {
    let addr = SocketAddr::from((ip, params.port));
    let host_label = endpoint_label(&ip.to_string(), params.port);
    let mut ctx = connect_addr(addr, params.unit, params.timeout, &host_label)
        .await
        .ok()?;
    let table = probe_modbus(&mut ctx).await?;
    let (vendor_name, model_name) = read_identity(&mut ctx, params.timeout).await;
    Some(DiscoveredDevice {
        key: format!("modbus-{}", host_label.replace([':', '.'], "-")),
        instance: None,
        address: host_label,
        detail: format!("unit {} ({table})", params.unit),
        vendor_id: None,
        vendor_name,
        model_name,
    })
}

#[async_trait::async_trait]
impl RepublishProtocol for ModbusRepublishProtocol {
    fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    async fn discover(&self, conn: &Addressing) -> Result<DiscoverOutcome> {
        let params = parse_conn(conn)?;
        let targets = scan::parse_host_targets(&params.host, params.max_hosts)?;
        if targets.len() == 1 && !params.host.contains('/') {
            let device = probe_host(targets[0], &params).await.ok_or_else(|| {
                anyhow!(
                    "no Modbus response at {}",
                    endpoint_label(&params.host, params.port)
                )
            })?;
            return Ok(DiscoverOutcome {
                devices: vec![device],
                warnings: vec![],
            });
        }

        let found = stream::iter(targets)
            .map(|ip| {
                let params = params.clone();
                async move { probe_host(ip, &params).await }
            })
            .buffer_unordered(params.scan_concurrency)
            .filter_map(async |device| device)
            .collect::<Vec<_>>()
            .await;

        let mut devices = found;
        devices.sort_by(|a, b| a.address.cmp(&b.address));
        devices.dedup_by(|a, b| a.address == b.address);
        Ok(DiscoverOutcome {
            devices,
            warnings: vec![],
        })
    }

    async fn browse(&self, conn: &Addressing, device: &DiscoveredDevice) -> Result<BrowseOutcome> {
        let params = parse_conn(conn)?;
        let mut ctx = connect(&params).await?;
        let mut points = Vec::new();

        let end = params.browse_start.saturating_add(params.browse_count);
        for table in ["holding", "input"] {
            let mut consecutive_gaps = 0u16;
            for addr in params.browse_start..end {
                let read = match table {
                    "holding" => ctx.read_holding_registers(addr, 1).await,
                    _ => ctx.read_input_registers(addr, 1).await,
                };
                let Ok(Ok(regs)) = read else {
                    consecutive_gaps += 1;
                    if consecutive_gaps >= MAX_CONSECUTIVE_GAPS {
                        break;
                    }
                    continue;
                };
                consecutive_gaps = 0;
                let value = TelemetryValue::Number(regs.first().copied().unwrap_or(0) as f64);
                push_register_point(&mut points, device, table, addr, "u16", value);
            }
        }
        for table in ["coil", "discrete"] {
            let mut consecutive_gaps = 0u16;
            for addr in params.browse_start..end {
                let read = match table {
                    "coil" => ctx.read_coils(addr, 1).await,
                    _ => ctx.read_discrete_inputs(addr, 1).await,
                };
                let Ok(Ok(bits)) = read else {
                    consecutive_gaps += 1;
                    if consecutive_gaps >= MAX_CONSECUTIVE_GAPS {
                        break;
                    }
                    continue;
                };
                consecutive_gaps = 0;
                let value = TelemetryValue::Number(if bits.first().copied().unwrap_or(false) {
                    1.0
                } else {
                    0.0
                });
                push_register_point(&mut points, device, table, addr, "bool", value);
            }
        }
        Ok(BrowseOutcome {
            points,
            warnings: vec![],
        })
    }

    async fn poll(&self, conn: &Addressing, points: &[PointConfig]) -> Result<PollOutcome> {
        let params = parse_conn(conn)?;
        let mut ctx = connect(&params).await?;
        let mut outcome = PollOutcome::default();
        for point in points {
            match read_point(&mut ctx, &params, point).await {
                Ok(value) => outcome.samples.push(PointSample {
                    point: point.clone(),
                    value,
                    topic: String::new(), // filled in by the worker
                    timestamp_ms: now_millis(),
                }),
                Err(error) => outcome.failures.push(PointFailure {
                    point: point.clone(),
                    error: format!("{error:#}"),
                }),
            }
        }
        Ok(outcome)
    }
}

fn push_register_point(
    points: &mut Vec<DiscoveredPoint>,
    device: &DiscoveredDevice,
    table: &str,
    addr: u16,
    datatype: &str,
    value: TelemetryValue,
) {
    let mut addressing = Addressing::new();
    addressing.insert("table".into(), serde_json::json!(table));
    addressing.insert("address".into(), serde_json::json!(addr as u64));
    addressing.insert("datatype".into(), serde_json::json!(datatype));
    addressing.insert("word_order".into(), serde_json::json!("big"));
    points.push(DiscoveredPoint {
        device_key: device.key.clone(),
        name: Some(format!("{table}[{addr}]")),
        description: None,
        units: None,
        value: Some(value),
        addressing,
        suggested_tag_path: format!("{}/{table}_{addr}", device.key),
    });
}

fn addr_str(point: &PointConfig, key: &str) -> Option<String> {
    point
        .addressing
        .get(key)
        .map(republish_core::model::json_scalar)
}

fn addr_u64(point: &PointConfig, key: &str) -> Option<u64> {
    match point.addressing.get(key)? {
        serde_json::Value::Number(n) => n.as_u64(),
        serde_json::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

async fn read_point(
    ctx: &mut Context,
    params: &ConnParams,
    point: &PointConfig,
) -> Result<TelemetryValue> {
    let table = addr_str(point, "table").unwrap_or_else(|| "holding".into());
    let address = addr_u64(point, "address").unwrap_or(0) as u16;
    let datatype = addr_str(point, "datatype").unwrap_or_else(|| "u16".into());
    let word_order = addr_str(point, "word_order").unwrap_or_else(|| "big".into());
    let scale = addr_str(point, "scale")
        .and_then(|s| s.trim().parse::<f64>().ok())
        .filter(|s| *s != 0.0)
        .unwrap_or(1.0);

    // Bit tables → boolean-ish numbers.
    if table == "coil" || table == "discrete" {
        let read = if table == "coil" {
            timeout(params.timeout, ctx.read_coils(address, 1)).await
        } else {
            timeout(params.timeout, ctx.read_discrete_inputs(address, 1)).await
        }
        .map_err(|_| anyhow!("read timed out"))?
        .map_err(|e| anyhow!("io error: {e}"))?
        .map_err(|e| anyhow!("modbus exception: {e:?}"))?;
        let bit = read.first().copied().unwrap_or(false);
        return Ok(TelemetryValue::Number(if bit { 1.0 } else { 0.0 }));
    }

    let words = match datatype.as_str() {
        "u32" | "i32" | "f32" => 2,
        _ => 1,
    };
    let regs = if table == "input" {
        timeout(params.timeout, ctx.read_input_registers(address, words)).await
    } else {
        timeout(params.timeout, ctx.read_holding_registers(address, words)).await
    }
    .map_err(|_| anyhow!("read timed out"))?
    .map_err(|e| anyhow!("io error: {e}"))?
    .map_err(|e| anyhow!("modbus exception: {e:?}"))?;

    let number = decode(&regs, &datatype, &word_order)?;
    Ok(TelemetryValue::Number(number * scale))
}

fn decode(regs: &[u16], datatype: &str, word_order: &str) -> Result<f64> {
    let little = word_order == "little";
    let combined = |hi: u16, lo: u16| -> u32 {
        if little {
            ((lo as u32) << 16) | hi as u32
        } else {
            ((hi as u32) << 16) | lo as u32
        }
    };
    Ok(match datatype {
        "u16" => *regs.first().ok_or_else(|| anyhow!("no register"))? as f64,
        "i16" => (*regs.first().ok_or_else(|| anyhow!("no register"))? as i16) as f64,
        "u32" => {
            let bits = combined(
                *regs.first().ok_or_else(|| anyhow!("no register"))?,
                *regs.get(1).unwrap_or(&0),
            );
            bits as f64
        }
        "i32" => {
            let bits = combined(
                *regs.first().ok_or_else(|| anyhow!("no register"))?,
                *regs.get(1).unwrap_or(&0),
            );
            (bits as i32) as f64
        }
        "f32" => {
            let bits = combined(
                *regs.first().ok_or_else(|| anyhow!("no register"))?,
                *regs.get(1).unwrap_or(&0),
            );
            f32::from_bits(bits) as f64
        }
        other => return Err(anyhow!("unknown datatype {other}")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_handles_all_datatypes_word_orders_and_errors() {
        let f_bits = 42.5f32.to_bits();
        let (f_hi, f_lo) = ((f_bits >> 16) as u16, (f_bits & 0xFFFF) as u16);
        let u_bits: u32 = 1_000_003;
        let (u_hi, u_lo) = ((u_bits >> 16) as u16, (u_bits & 0xFFFF) as u16);

        let cases: &[(&[u16], &str, &str, f64)] = &[
            (&[0x0005], "u16", "big", 5.0),
            (&[0xFFFF], "i16", "big", -1.0),
            (&[u_hi, u_lo], "u32", "big", 1_000_003.0),
            (&[u_lo, u_hi], "u32", "little", 1_000_003.0),
            (&[0xFFFF, 0xFFFF], "i32", "big", -1.0),
            (&[0xFFFE, 0xFFFF], "i32", "little", -2.0),
            (&[f_hi, f_lo], "f32", "big", 42.5),
            (&[f_lo, f_hi], "f32", "little", 42.5),
        ];
        for (regs, datatype, order, expected) in cases {
            assert_eq!(
                decode(regs, datatype, order).unwrap(),
                *expected,
                "{datatype}/{order}"
            );
        }

        for datatype in ["u16", "i16", "u32", "i32", "f32"] {
            assert!(decode(&[], datatype, "big").is_err(), "empty {datatype}");
        }
        assert!(decode(&[1, 2], "bcd", "big").is_err());
    }
}

#[cfg(kani)]
pub(crate) fn decode_for_proofs(regs: &[u16], datatype: &str, word_order: &str) -> Result<f64> {
    decode(regs, datatype, word_order)
}

#[cfg(kani)]
mod proofs {
    use super::decode;

    // Before the fix, a device answering a 2-register read with 0 registers made `regs[0]` panic here.
    // 3 registers is one more than any datatype reads; "bcd" takes the unknown-datatype arm; unwind 7 covers the loop.
    #[kani::proof]
    #[kani::stub(anyhow::__private::format_err, crate::kani_stubs::format_err)]
    #[kani::stub(
        std::backtrace::Backtrace::capture,
        crate::kani_stubs::backtrace_capture
    )]
    #[kani::stub(<std::backtrace::Backtrace as std::fmt::Display>::fmt, crate::kani_stubs::backtrace_fmt)]
    #[kani::unwind(7)]
    fn decode_never_panics() {
        let words: [u16; 3] = kani::any();
        let len = kani::any_where(|len: &usize| *len <= words.len());
        let regs = &words[..len];
        for datatype in ["u16", "i16", "u32", "i32", "f32", "bcd"] {
            for word_order in ["big", "little"] {
                let result = decode(regs, datatype, word_order);
                kani::cover!(result.is_ok());
                // Dropping an anyhow::Error walks its backtrace frames through a vtable CBMC cannot bound.
                std::mem::forget(result);
            }
        }
    }
}
