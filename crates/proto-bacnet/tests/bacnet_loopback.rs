//! In-process BACnet/IP loopback tests for the republish adapter: I-Am discovery, object scan, RPM poll, and RPM-timeout fallback.
#![allow(clippy::unwrap_used)]

use bacnet_client::client::BACnetClient;
use bacnet_encoding::apdu::{
    self, encode_apdu, Apdu, ComplexAck, RejectPdu, UnconfirmedRequest as UnconfirmedRequestPdu,
};
use bacnet_encoding::npdu::view::NetworkPriority;
use bacnet_network::layer::{ApduReceiver, NetworkLayer};
use bacnet_services::read_property::{ReadPropertyACK, ReadPropertyRequest};
use bacnet_services::rpm::{
    ReadAccessResult, ReadPropertyMultipleACK, ReadPropertyMultipleRequest, ReadResultElement,
};
use bacnet_services::who_is::IAmRequest;
use bacnet_transport::bip::{BipTransport, DEFAULT_BACNET_PORT};
use bacnet_transport::port::TransportPort;
use bacnet_types::enums::{
    ConfirmedServiceChoice, ObjectType, PropertyIdentifier, RejectReason, Segmentation,
    UnconfirmedServiceChoice,
};
use bacnet_types::primitives::ObjectIdentifier;
use bytes::{Bytes, BytesMut};
use proto_api::Addressing;
use proto_bacnet::test_support::{
    browse_device_points_with_client, collect_discovered_devices, discover_devices_with_client,
    poll_points_once_with_client, resolve_device_key_with_client,
};
use republish_core::model::{PointConfig, TelemetryValue};
use std::net::Ipv4Addr;
use tokio::time::{sleep, timeout, Duration};

const DEVICE_INSTANCE: u32 = 5678;

#[tokio::test]
async fn ephemeral_bip_keeps_the_default_broadcast_destination() {
    let mut transport = BipTransport::new(Ipv4Addr::LOCALHOST, 0, Ipv4Addr::BROADCAST);
    let _received = transport.start().await.unwrap();
    assert_eq!(
        transport.bip_broadcast_endpoint(),
        Some(std::net::SocketAddrV4::new(
            Ipv4Addr::BROADCAST,
            DEFAULT_BACNET_PORT
        ))
    );
    transport.stop().await.unwrap();
}

#[tokio::test]
async fn collects_discovered_device_from_iam() {
    let (mut client, mut server_net, _server_rx) = start_pair(500).await;
    announce_device(&client, &mut server_net, DEVICE_INSTANCE).await;

    let devices = collect_discovered_devices(&client).await;

    assert_eq!(devices.len(), 1);
    assert_eq!(devices[0].instance, DEVICE_INSTANCE);
    assert_eq!(devices[0].vendor_id, 42);

    server_net.stop().await.unwrap();
    client.stop().await.unwrap();
}

#[tokio::test]
async fn scans_object_metadata_best_effort() {
    let (mut client, mut server_net, mut server_rx) = start_pair(500).await;
    announce_device(&client, &mut server_net, DEVICE_INSTANCE).await;

    let server = tokio::spawn(async move {
        let mut refused_batches = 0;
        // Object-list length and entry, the refused batch, then one read per property.
        for _ in 0..7 {
            let received = timeout(Duration::from_secs(2), server_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let Apdu::ConfirmedRequest(request) = apdu::decode_apdu(received.apdu.clone()).unwrap()
            else {
                panic!("expected confirmed request");
            };
            if request.service_choice == ConfirmedServiceChoice::READ_PROPERTY_MULTIPLE {
                send_reject(&mut server_net, &received.source_mac, request.invoke_id).await;
                refused_batches += 1;
                continue;
            }
            assert_eq!(
                request.service_choice,
                ConfirmedServiceChoice::READ_PROPERTY
            );
            let rp = ReadPropertyRequest::decode(&request.service_request).unwrap();
            let value = read_property_value(&rp, false);
            send_read_property_ack(
                &mut server_net,
                &received.source_mac,
                request.invoke_id,
                rp,
                value,
            )
            .await;
        }
        server_net.stop().await.unwrap();
        refused_batches
    });

    let points = browse_device_points_with_client(&client, DEVICE_INSTANCE, "ahu-12")
        .await
        .unwrap();

    assert_eq!(points.len(), 1);
    assert_eq!(points[0].device_key, "ahu-12");
    assert_eq!(
        points[0].addressing,
        Addressing::from([
            ("device_instance".into(), serde_json::json!(DEVICE_INSTANCE)),
            ("object_type".into(), serde_json::json!("analog_input")),
            ("object_instance".into(), serde_json::json!(1)),
            ("property".into(), serde_json::json!("present_value")),
        ])
    );
    assert_eq!(points[0].name.as_deref(), Some("Supply Temp"));
    assert_eq!(
        points[0].description.as_deref(),
        Some("AHU supply temperature")
    );
    assert_eq!(points[0].units.as_deref(), Some("62"));
    assert_eq!(points[0].value, Some(TelemetryValue::Number(72.0)));

    assert_eq!(server.await.unwrap(), 1, "browse must try the batch first");
    client.stop().await.unwrap();
}

#[tokio::test]
async fn polls_present_value_with_rpm() {
    let (mut client, mut server_net, mut server_rx) = start_pair(500).await;
    announce_device(&client, &mut server_net, DEVICE_INSTANCE).await;

    let server = tokio::spawn(async move {
        let received = timeout(Duration::from_secs(2), server_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let Apdu::ConfirmedRequest(request) = apdu::decode_apdu(received.apdu.clone()).unwrap()
        else {
            panic!("expected confirmed request");
        };
        assert_eq!(
            request.service_choice,
            ConfirmedServiceChoice::READ_PROPERTY_MULTIPLE
        );
        let rpm = ReadPropertyMultipleRequest::decode(&request.service_request).unwrap();
        assert_eq!(rpm.list_of_read_access_specs.len(), 1);
        send_rpm_ack(
            &mut server_net,
            &received.source_mac,
            request.invoke_id,
            vec![rpm_result(PropertyIdentifier::PRESENT_VALUE, real(72.0))],
        )
        .await;
        server_net.stop().await.unwrap();
    });

    let outcome = poll_points_once_with_client(&client, &[sample_point()], 4, None)
        .await
        .unwrap();

    assert_eq!(outcome.failures.len(), 0);
    assert_eq!(outcome.warnings.len(), 0);
    assert_eq!(outcome.samples.len(), 1);
    assert_eq!(outcome.samples[0].value, TelemetryValue::Number(72.0));

    server.await.unwrap();
    client.stop().await.unwrap();
}

#[tokio::test]
async fn falls_back_to_single_read_after_rpm_timeout() {
    let (mut client, mut server_net, mut server_rx) = start_pair(100).await;
    announce_device(&client, &mut server_net, DEVICE_INSTANCE).await;

    let server = tokio::spawn(async move {
        let rpm = timeout(Duration::from_secs(2), server_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let Apdu::ConfirmedRequest(request) = apdu::decode_apdu(rpm.apdu.clone()).unwrap() else {
            panic!("expected confirmed request");
        };
        assert_eq!(
            request.service_choice,
            ConfirmedServiceChoice::READ_PROPERTY_MULTIPLE
        );

        loop {
            let read = timeout(Duration::from_secs(2), server_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let Apdu::ConfirmedRequest(request) = apdu::decode_apdu(read.apdu.clone()).unwrap()
            else {
                panic!("expected confirmed request");
            };
            if request.service_choice == ConfirmedServiceChoice::READ_PROPERTY_MULTIPLE {
                continue;
            }
            assert_eq!(
                request.service_choice,
                ConfirmedServiceChoice::READ_PROPERTY
            );
            let rp = ReadPropertyRequest::decode(&request.service_request).unwrap();
            send_read_property_ack(
                &mut server_net,
                &read.source_mac,
                request.invoke_id,
                rp,
                real(72.0),
            )
            .await;
            break;
        }
        server_net.stop().await.unwrap();
    });

    let outcome = poll_points_once_with_client(&client, &[sample_point()], 4, None)
        .await
        .unwrap();

    assert_eq!(outcome.failures.len(), 0);
    assert_eq!(outcome.warnings.len(), 1);
    assert_eq!(outcome.samples.len(), 1);
    assert_eq!(outcome.samples[0].value, TelemetryValue::Number(72.0));

    server.await.unwrap();
    client.stop().await.unwrap();
}

#[tokio::test]
async fn discovers_identity_faithful_key_and_tag_path() {
    // device_key from OBJECT_NAME, tag_path from DESCRIPTION, no prefix.
    let (mut client, mut server_net, mut server_rx) = start_pair(500).await;
    announce_device(&client, &mut server_net, DEVICE_INSTANCE).await;

    let server = tokio::spawn(async move {
        // resolve_device_key reads OBJECT_NAME; browse batches RPM per object.
        loop {
            let received = match timeout(Duration::from_secs(2), server_rx.recv()).await {
                Ok(Some(received)) => received,
                _ => break,
            };
            let Apdu::ConfirmedRequest(request) = apdu::decode_apdu(received.apdu.clone()).unwrap()
            else {
                panic!("expected confirmed request");
            };
            match request.service_choice {
                ConfirmedServiceChoice::READ_PROPERTY => {
                    let rp = ReadPropertyRequest::decode(&request.service_request).unwrap();
                    let value = read_property_value(&rp, true);
                    send_read_property_ack(
                        &mut server_net,
                        &received.source_mac,
                        request.invoke_id,
                        rp,
                        value,
                    )
                    .await;
                }
                ConfirmedServiceChoice::READ_PROPERTY_MULTIPLE => {
                    send_rpm_ack(
                        &mut server_net,
                        &received.source_mac,
                        request.invoke_id,
                        vec![
                            rpm_result(
                                PropertyIdentifier::OBJECT_NAME,
                                character_string("ahu-12-001 discharge air temp"),
                            ),
                            rpm_result(
                                PropertyIdentifier::DESCRIPTION,
                                character_string("discharge-air-temp"),
                            ),
                            rpm_result(PropertyIdentifier::UNITS, enumerated(62)),
                            rpm_result(PropertyIdentifier::PRESENT_VALUE, real(14.0)),
                        ],
                    )
                    .await;
                    break;
                }
                other => panic!("unexpected service choice: {other:?}"),
            }
        }
        server_net.stop().await.unwrap();
    });

    let device_key = resolve_device_key_with_client(&client, DEVICE_INSTANCE).await;
    assert_eq!(device_key, "ahu-12");

    let points = browse_device_points_with_client(&client, DEVICE_INSTANCE, &device_key)
        .await
        .unwrap();
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].device_key, "ahu-12");
    assert_eq!(points[0].description.as_deref(), Some("discharge-air-temp"));
    assert_eq!(points[0].suggested_tag_path, "discharge-air-temp");

    server.await.unwrap();
    client.stop().await.unwrap();
}

/// Answers the Device object's reads during discovery: OBJECT_NAME always, VENDOR_NAME and MODEL_NAME only when `identifies`.
fn spawn_device_identity_server(
    mut server_net: NetworkLayer<BipTransport>,
    mut server_rx: ApduReceiver,
    identifies: bool,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        loop {
            let received = tokio::select! {
                _ = &mut shutdown_rx => break,
                msg = timeout(Duration::from_secs(3), server_rx.recv()) => match msg {
                    Ok(Some(received)) => received,
                    _ => break,
                },
            };
            let Apdu::ConfirmedRequest(request) = apdu::decode_apdu(received.apdu.clone()).unwrap()
            else {
                panic!("expected confirmed request");
            };
            let rp = ReadPropertyRequest::decode(&request.service_request).unwrap();
            assert_eq!(rp.object_identifier.object_type(), ObjectType::DEVICE);
            let value = match rp.property_identifier {
                PropertyIdentifier::OBJECT_NAME => character_string("ahu-12-001"),
                PropertyIdentifier::VENDOR_NAME if identifies => character_string("Honeywell"),
                PropertyIdentifier::MODEL_NAME if identifies => {
                    character_string(" Spyder PUL6438S ")
                }
                PropertyIdentifier::VENDOR_NAME | PropertyIdentifier::MODEL_NAME => continue,
                other => panic!("unexpected read-property request: {other:?}"),
            };
            send_read_property_ack(
                &mut server_net,
                &received.source_mac,
                request.invoke_id,
                rp,
                value,
            )
            .await;
        }
        server_net.stop().await.unwrap();
    });
    (shutdown_tx, handle)
}

#[tokio::test]
async fn discovery_reports_the_device_objects_vendor_and_model() {
    let (mut client, mut server_net, server_rx) = start_pair(500).await;
    announce_device(&client, &mut server_net, DEVICE_INSTANCE).await;
    let (shutdown, server) = spawn_device_identity_server(server_net, server_rx, true);

    let devices = discover_devices_with_client(&client).await;

    assert_eq!(devices.len(), 1);
    assert_eq!(devices[0].key, "ahu-12");
    assert_eq!(devices[0].instance, Some(DEVICE_INSTANCE));
    assert_eq!(devices[0].vendor_id, Some(42));
    assert_eq!(
        devices[0].detail,
        format!("instance {DEVICE_INSTANCE}, vendor 42")
    );
    assert_eq!(devices[0].vendor_name.as_deref(), Some("Honeywell"));
    assert_eq!(devices[0].model_name.as_deref(), Some("Spyder PUL6438S"));

    let _ = shutdown.send(());
    client.stop().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn discovery_keeps_a_device_that_will_not_name_its_vendor() {
    let (mut client, mut server_net, server_rx) = start_pair(150).await;
    announce_device(&client, &mut server_net, DEVICE_INSTANCE).await;
    let (shutdown, server) = spawn_device_identity_server(server_net, server_rx, false);

    let devices = discover_devices_with_client(&client).await;

    assert_eq!(devices.len(), 1);
    assert_eq!(devices[0].key, "ahu-12");
    assert_eq!(devices[0].vendor_id, Some(42));
    assert_eq!(devices[0].vendor_name, None);
    assert_eq!(devices[0].model_name, None);

    let _ = shutdown.send(());
    client.stop().await.unwrap();
    server.await.unwrap();
}

async fn announce_device(
    client: &BACnetClient<BipTransport>,
    server_net: &mut NetworkLayer<BipTransport>,
    device_instance: u32,
) {
    send_i_am(server_net, client.local_mac(), device_instance).await;
    timeout(Duration::from_secs(2), async {
        loop {
            if !collect_discovered_devices(client).await.is_empty() {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("client did not cache I-Am in time");
}

async fn start_pair(
    apdu_timeout_ms: u64,
) -> (
    BACnetClient<BipTransport>,
    NetworkLayer<BipTransport>,
    ApduReceiver,
) {
    let client = BACnetClient::bip_builder()
        .interface(Ipv4Addr::LOCALHOST)
        .port(0)
        .apdu_timeout_ms(apdu_timeout_ms)
        .build()
        .await
        .unwrap();

    let transport = BipTransport::new(Ipv4Addr::LOCALHOST, 0, Ipv4Addr::BROADCAST);
    let mut server_net = NetworkLayer::new(transport);
    let server_rx = server_net.start().await.unwrap();

    (client, server_net, server_rx)
}

async fn send_i_am(
    server_net: &mut NetworkLayer<BipTransport>,
    destination_mac: &[u8],
    device_instance: u32,
) {
    let i_am = IAmRequest {
        object_identifier: ObjectIdentifier::new(ObjectType::DEVICE, device_instance).unwrap(),
        max_apdu_length: 1476,
        segmentation_supported: Segmentation::NONE,
        vendor_id: 42,
    };
    let mut service_buf = BytesMut::new();
    i_am.encode(&mut service_buf);

    let pdu = Apdu::UnconfirmedRequest(UnconfirmedRequestPdu {
        service_choice: UnconfirmedServiceChoice::I_AM,
        service_request: Bytes::from(service_buf.to_vec()),
    });
    let mut buf = BytesMut::new();
    encode_apdu(&mut buf, &pdu).unwrap();

    server_net
        .send_apdu(&buf, destination_mac, false, NetworkPriority::Normal)
        .await
        .unwrap();
}

async fn send_read_property_ack(
    server_net: &mut NetworkLayer<BipTransport>,
    destination_mac: &[u8],
    invoke_id: u8,
    request: ReadPropertyRequest,
    value: Vec<u8>,
) {
    let ack = ReadPropertyACK {
        object_identifier: request.object_identifier,
        property_identifier: request.property_identifier,
        property_array_index: request.property_array_index,
        property_value: value,
    };
    let mut ack_buf = BytesMut::new();
    ack.encode(&mut ack_buf);
    send_complex_ack(
        server_net,
        destination_mac,
        invoke_id,
        ConfirmedServiceChoice::READ_PROPERTY,
        ack_buf,
    )
    .await;
}

fn rpm_result(property_identifier: PropertyIdentifier, value: Vec<u8>) -> ReadResultElement {
    ReadResultElement {
        property_identifier,
        property_array_index: None,
        property_value: Some(value),
        error: None,
    }
}

async fn send_rpm_ack(
    server_net: &mut NetworkLayer<BipTransport>,
    destination_mac: &[u8],
    invoke_id: u8,
    list_of_results: Vec<ReadResultElement>,
) {
    let ack = ReadPropertyMultipleACK {
        list_of_read_access_results: vec![ReadAccessResult {
            object_identifier: ObjectIdentifier::new(ObjectType::ANALOG_INPUT, 1).unwrap(),
            list_of_results,
        }],
    };
    let mut ack_buf = BytesMut::new();
    ack.encode(&mut ack_buf);
    send_complex_ack(
        server_net,
        destination_mac,
        invoke_id,
        ConfirmedServiceChoice::READ_PROPERTY_MULTIPLE,
        ack_buf,
    )
    .await;
}

async fn send_reject(
    server_net: &mut NetworkLayer<BipTransport>,
    destination_mac: &[u8],
    invoke_id: u8,
) {
    let pdu = Apdu::Reject(RejectPdu {
        invoke_id,
        reject_reason: RejectReason::UNRECOGNIZED_SERVICE,
    });
    let mut buf = BytesMut::new();
    encode_apdu(&mut buf, &pdu).unwrap();
    server_net
        .send_apdu(&buf, destination_mac, false, NetworkPriority::Normal)
        .await
        .unwrap();
}

async fn send_complex_ack(
    server_net: &mut NetworkLayer<BipTransport>,
    destination_mac: &[u8],
    invoke_id: u8,
    service_choice: ConfirmedServiceChoice,
    service_ack: BytesMut,
) {
    let pdu = Apdu::ComplexAck(ComplexAck {
        segmented: false,
        more_follows: false,
        invoke_id,
        sequence_number: None,
        proposed_window_size: None,
        service_choice,
        service_ack: Bytes::from(service_ack.to_vec()),
    });
    let mut buf = BytesMut::new();
    encode_apdu(&mut buf, &pdu).unwrap();
    server_net
        .send_apdu(&buf, destination_mac, false, NetworkPriority::Normal)
        .await
        .unwrap();
}

fn read_property_value(request: &ReadPropertyRequest, identity_fixture: bool) -> Vec<u8> {
    match (
        request.object_identifier.object_type(),
        request.property_identifier,
        request.property_array_index,
    ) {
        (ObjectType::DEVICE, PropertyIdentifier::OBJECT_NAME, None) if identity_fixture => {
            character_string("ahu-12-001")
        }
        (ObjectType::DEVICE, PropertyIdentifier::OBJECT_LIST, Some(0)) => unsigned(1),
        (ObjectType::DEVICE, PropertyIdentifier::OBJECT_LIST, Some(1)) => {
            object_id(ObjectType::ANALOG_INPUT, 1)
        }
        (ObjectType::ANALOG_INPUT, PropertyIdentifier::OBJECT_NAME, None) => {
            character_string(if identity_fixture {
                "ahu-12-001 discharge air temp"
            } else {
                "Supply Temp"
            })
        }
        (ObjectType::ANALOG_INPUT, PropertyIdentifier::DESCRIPTION, None) => {
            character_string(if identity_fixture {
                "discharge-air-temp"
            } else {
                "AHU supply temperature"
            })
        }
        (ObjectType::ANALOG_INPUT, PropertyIdentifier::UNITS, None) => enumerated(62),
        (ObjectType::ANALOG_INPUT, PropertyIdentifier::PRESENT_VALUE, None) => {
            real(if identity_fixture { 14.0 } else { 72.0 })
        }
        other => panic!("unexpected read-property request: {other:?}"),
    }
}

fn sample_point() -> PointConfig {
    let mut addressing = Addressing::new();
    addressing.insert("device_instance".into(), serde_json::json!(DEVICE_INSTANCE));
    addressing.insert("object_type".into(), serde_json::json!("analog_input"));
    addressing.insert("object_instance".into(), serde_json::json!(1));
    addressing.insert("property".into(), serde_json::json!("present_value"));
    PointConfig {
        enabled: true,
        device_key: "device_5678".to_string(),
        addressing,
        ..PointConfig::default()
    }
}

fn unsigned(value: u8) -> Vec<u8> {
    vec![0x21, value]
}

fn enumerated(value: u8) -> Vec<u8> {
    vec![0x91, value]
}

fn real(value: f32) -> Vec<u8> {
    let mut bytes = vec![0x44];
    bytes.extend_from_slice(&value.to_bits().to_be_bytes());
    bytes
}

fn character_string(value: &str) -> Vec<u8> {
    let mut bytes = vec![0x75, (value.len() + 1) as u8, 0x00];
    bytes.extend_from_slice(value.as_bytes());
    bytes
}

fn object_id(object_type: ObjectType, instance: u32) -> Vec<u8> {
    let raw = ((object_type.to_raw() & 0x3ff) << 22) | (instance & 0x3f_ffff);
    let mut bytes = vec![0xC4];
    bytes.extend_from_slice(&raw.to_be_bytes());
    bytes
}
