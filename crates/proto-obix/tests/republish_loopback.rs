//! Loopback: the oBIX republish adapter discovers, browses, and polls the oBIX simulator adapter over HTTP/XML.
#![cfg(all(feature = "sim", feature = "republish"))]
#![allow(clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use proto_api::Addressing;
use republish_core::model::PointConfig;
use republish_core::{RepublishRegistry, TelemetryValue};
use sim_core::config::{
    AssetInstanceSpec, AssetTemplate, BuildingConfig, IdPolicy, SeasonalityConfig, SimulatorConfig,
    TemplatePointSpec, WeeklySchedule,
};
use sim_core::simulation::profiles::ProfileSpec;
use sim_core::{AppMetrics, SimRegistry, SimServeContext, Simulation};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

fn sim_config() -> SimulatorConfig {
    let mut templates = HashMap::new();
    templates.insert(
        "tpl".to_string(),
        AssetTemplate {
            description: String::new(),
            points: vec![
                TemplatePointSpec {
                    label: "temp".into(),
                    object_type: "analog_input".into(),
                    units: Some("obix:units/celsius".into()),
                    profile: ProfileSpec::Constant { value: 42.5 },
                },
                TemplatePointSpec {
                    label: "fan".into(),
                    object_type: "binary_value".into(),
                    units: None,
                    profile: ProfileSpec::ConstantBool { value: true },
                },
                TemplatePointSpec {
                    label: "mode".into(),
                    object_type: "multi_state_value".into(),
                    units: None,
                    profile: ProfileSpec::ConstantState { value: 3 },
                },
            ],
        },
    );
    SimulatorConfig {
        building: BuildingConfig {
            name: "T".into(),
            location: None,
            timezone: None,
        },
        seasonality: SeasonalityConfig {
            weekly_schedule: WeeklySchedule {
                weekday_occupancy: vec![],
                weekend_occupancy: vec![],
            },
        },
        id_policy: IdPolicy {
            device_id_base: 1000,
            per_template_block: 100,
        },
        templates,
        instances: vec![AssetInstanceSpec {
            template: "tpl".into(),
            name_prefix: "DEV".into(),
            zone: None,
            count: 1,
        }],
        protocols: vec![],
    }
}

async fn reserve_port() -> u16 {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    listener.local_addr().unwrap().port()
}

async fn start_obix_sim(
    options: Addressing,
) -> (u16, CancellationToken, tokio::task::JoinHandle<()>) {
    let port = reserve_port().await;
    let sim = Arc::new(Mutex::new(Simulation::new(&sim_config()).unwrap()));
    let cancel = CancellationToken::new();

    let mut sim_registry = SimRegistry::new();
    proto_obix::register_sim(&mut sim_registry);
    let sim_factory = sim_registry.get("obix").unwrap();
    let adapter = sim_factory(&Addressing::new()).unwrap();

    let ctx = SimServeContext {
        sim,
        metrics: Arc::new(AppMetrics::new()),
        log: None,
        port,
        options,
        cancel: cancel.clone(),
    };
    let serve = tokio::spawn(async move {
        let _ = adapter.serve(ctx).await;
    });

    tokio::time::timeout(Duration::from_secs(5), async {
        while tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("oBIX simulator did not start listening");

    (port, cancel, serve)
}

#[tokio::test]
async fn republisher_discovers_browses_and_polls_obix_simulator() {
    let mut sim_opts = Addressing::new();
    sim_opts.insert("bind".into(), serde_json::json!("127.0.0.1"));
    sim_opts.insert("username".into(), serde_json::json!("operator"));
    sim_opts.insert("password".into(), serde_json::json!("secret"));
    let (port, cancel, serve) = start_obix_sim(sim_opts).await;

    let mut conn = Addressing::new();
    conn.insert(
        "url".into(),
        serde_json::json!(format!("http://127.0.0.1:{port}/obix/")),
    );
    conn.insert("username".into(), serde_json::json!("operator"));
    conn.insert("password".into(), serde_json::json!("secret"));

    let mut rep_registry = RepublishRegistry::new();
    proto_obix::register_republish(&mut rep_registry);
    let proto = rep_registry.build("obix").unwrap();

    // 1. Discover
    let discovered = proto.discover(&conn).await.unwrap();
    assert_eq!(discovered.devices.len(), 1);
    let device = &discovered.devices[0];
    assert_eq!(device.key, "DEV");
    assert_eq!(device.vendor_name.as_deref(), Some("NETIX"));
    assert!(
        device.address.ends_with("/obix/config/DEV-001/"),
        "unexpected device address: {}",
        device.address
    );

    // 2. Browse
    let browsed = proto.browse(&conn, device).await.unwrap();
    assert_eq!(browsed.points.len(), 3, "got {browsed:?}");

    let temp_pt = browsed
        .points
        .iter()
        .find(|p| p.name.as_deref() == Some("temp"))
        .unwrap();
    assert_eq!(temp_pt.units.as_deref(), Some("°C"));
    assert_eq!(temp_pt.suggested_tag_path, "DEV/temp");
    assert_eq!(
        temp_pt.addressing.get("data_type").and_then(|v| v.as_str()),
        Some("real")
    );
    assert_eq!(temp_pt.value, Some(TelemetryValue::Number(42.5)));

    let fan_pt = browsed
        .points
        .iter()
        .find(|p| p.name.as_deref() == Some("fan"))
        .unwrap();
    assert_eq!(
        fan_pt.addressing.get("data_type").and_then(|v| v.as_str()),
        Some("bool")
    );
    assert_eq!(fan_pt.value, Some(TelemetryValue::Number(1.0)));

    let mode_pt = browsed
        .points
        .iter()
        .find(|p| p.name.as_deref() == Some("mode"))
        .unwrap();
    assert_eq!(
        mode_pt.addressing.get("data_type").and_then(|v| v.as_str()),
        Some("enum")
    );
    assert_eq!(mode_pt.value, Some(TelemetryValue::Number(3.0)));

    // 3. Poll via batch + verify per-point failure isolation
    let mut cfgs: Vec<PointConfig> = browsed
        .points
        .iter()
        .map(|p| PointConfig {
            enabled: true,
            device_key: device.key.clone(),
            addressing: p.addressing.clone(),
            tag_path: p.suggested_tag_path.clone(),
            ..PointConfig::default()
        })
        .collect();

    let mut missing = PointConfig {
        enabled: true,
        device_key: device.key.clone(),
        tag_path: "DEV/missing".into(),
        ..PointConfig::default()
    };
    missing.addressing.insert(
        "path".into(),
        serde_json::json!("/obix/config/DEV-001/nope/"),
    );
    missing
        .addressing
        .insert("data_type".into(), serde_json::json!("real"));
    cfgs.push(missing);

    let batch_outcome = proto.poll(&conn, &cfgs).await.unwrap();
    assert_eq!(batch_outcome.samples.len(), 3);
    assert_eq!(batch_outcome.failures.len(), 1);
    assert_eq!(batch_outcome.failures[0].point.tag_path, "DEV/missing");

    let temp_sample = batch_outcome
        .samples
        .iter()
        .find(|s| s.point.tag_path == "DEV/temp")
        .unwrap();
    assert_eq!(temp_sample.value, TelemetryValue::Number(42.5));

    // 4. Poll with batch=false (per-point GETs) + same per-point failure isolation
    let mut single_conn = conn.clone();
    single_conn.insert("batch".into(), serde_json::json!(false));
    let single_outcome = proto.poll(&single_conn, &cfgs).await.unwrap();
    assert_eq!(single_outcome.samples.len(), 3);
    assert_eq!(single_outcome.failures.len(), 1);

    // 5. Wrong credentials must fail connection cleanly (not panic)
    let mut bad_conn = conn.clone();
    bad_conn.insert("password".into(), serde_json::json!("wrong"));
    assert!(proto.discover(&bad_conn).await.is_err());

    cancel.cancel();
    let _ = serve.await;
}
