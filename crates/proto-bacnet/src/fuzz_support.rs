//! UL 2900-1 / UL 2900-2-2 malformed-input & fuzz harnesses for BACnet transport, NPDU, APDU, and services.

use bacnet_encoding::apdu::decode_apdu;
use bacnet_encoding::constructed::decode_event_notification;
use bacnet_encoding::npdu::decode_npdu;
use bacnet_encoding::primitives::decode_application_value;
use bacnet_encoding::tags::decode_tag;
use bacnet_services::alarm_event::{
    AcknowledgeAlarmRequest, GetEventInformationAck, GetEventInformationRequest,
};
use bacnet_services::cov::{
    COVNotificationRequest, SubscribeCOVPropertyRequest, SubscribeCOVRequest,
};
use bacnet_services::device_mgmt::{
    DeviceCommunicationControlRequest, ReinitializeDeviceRequest, TimeSynchronizationRequest,
};
use bacnet_services::file::{
    AtomicReadFileAck, AtomicReadFileRequest, AtomicWriteFileAck, AtomicWriteFileRequest,
};
use bacnet_services::list_manipulation::ListElementRequest;
use bacnet_services::object_mgmt::{CreateObjectRequest, DeleteObjectRequest};
use bacnet_services::read_property::{ReadPropertyACK, ReadPropertyRequest};
use bacnet_services::read_range::{ReadRangeAck, ReadRangeRequest};
use bacnet_services::rpm::{ReadPropertyMultipleACK, ReadPropertyMultipleRequest};
use bacnet_services::who_has::{IHaveRequest, WhoHasRequest};
use bacnet_services::who_is::{IAmRequest, WhoIsRequest};
use bacnet_services::wpm::WritePropertyMultipleRequest;
use bacnet_services::write_property::WritePropertyRequest;
use bacnet_transport::bbmd::decode_fdt;
use bacnet_transport::bvll::decode_bvll;
use bacnet_transport::mstp::codec::decode_frame as decode_mstp_frame;
use bacnet_transport::sc_frame::decode_sc_message;
use bytes::Bytes;

/// Fuzz NPDU, APDU, and primitive decoders without panicking on arbitrary byte slices.
pub fn fuzz_decode_npdu_apdu(data: &[u8]) {
    let raw = Bytes::copy_from_slice(data);
    if let Ok(npdu) = decode_npdu(raw.clone()) {
        if !npdu.is_network_message() {
            let _ = decode_apdu(npdu.payload);
        }
    }
    let _ = decode_apdu(raw);
    let _ = decode_application_value(data, 0);
    let _ = decode_tag(data, 0);
}

/// Fuzz confirmed and unconfirmed BACnet service decoders against malformed/truncated wire bytes.
pub fn fuzz_decode_services(data: &[u8]) {
    let _ = ReadPropertyRequest::decode(data);
    let _ = ReadPropertyACK::decode(data);
    let _ = ReadPropertyMultipleRequest::decode(data);
    let _ = ReadPropertyMultipleACK::decode(data);
    let _ = WritePropertyRequest::decode(data);
    let _ = WritePropertyMultipleRequest::decode(data);
    let _ = ReadRangeRequest::decode(data);
    let _ = ReadRangeAck::decode(data);
    let _ = SubscribeCOVRequest::decode(data);
    let _ = SubscribeCOVPropertyRequest::decode(data);
    let _ = COVNotificationRequest::decode(data);
    let _ = GetEventInformationRequest::decode(data);
    let _ = GetEventInformationAck::decode(data);
    let _ = AcknowledgeAlarmRequest::decode(data);
    let _ = decode_event_notification(data);
    let _ = DeviceCommunicationControlRequest::decode(data);
    let _ = ReinitializeDeviceRequest::decode(data);
    let _ = TimeSynchronizationRequest::decode(data);
    let _ = AtomicReadFileRequest::decode(data);
    let _ = AtomicReadFileAck::decode(data);
    let _ = AtomicWriteFileRequest::decode(data);
    let _ = AtomicWriteFileAck::decode(data);
    let _ = ListElementRequest::decode(data);
    let _ = CreateObjectRequest::decode(data);
    let _ = DeleteObjectRequest::decode(data);
    let _ = WhoIsRequest::decode(data);
    let _ = IAmRequest::decode(data);
    let _ = WhoHasRequest::decode(data);
    let _ = IHaveRequest::decode(data);
}

/// Fuzz BVLC (BACnet/IP), BACnet/SC, MS/TP, and BBMD frame decoders.
pub fn fuzz_decode_bvlc(data: &[u8]) {
    let _ = decode_bvll(data);
    let _ = decode_sc_message(data);
    let _ = decode_mstp_frame(data);
    let _ = decode_fdt(data);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ul2900_malformed_and_boundary_inputs_never_panic() {
        let corpus: &[&[u8]] = &[
            &[],
            &[0x00],
            &[0xff; 64],
            &[0x81, 0x0a, 0x00, 0x04],
            &[0x81, 0x0b, 0xff, 0xff, 0x01, 0x04, 0x00],
            &[0x82, 0x04, 0x00, 0x07, 0x01],
            &[0x55, 0xff, 0x00, 0x01, 0x00, 0x00, 0x00],
            &[0x01, 0x04, 0x00, 0x05, 0x01, 0x0c],
            &[
                0x00, 0x05, 0x01, 0x0f, 0x0c, 0x02, 0x00, 0x00, 0x01, 0x19, 0x55, 0x3e, 0x44,
            ],
        ];
        for sample in corpus {
            fuzz_decode_npdu_apdu(sample);
            fuzz_decode_services(sample);
            fuzz_decode_bvlc(sample);
        }
        // Deterministic pseudo-random byte sequences across lengths 0..=256.
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        for len in 0..=256 {
            let mut buf = Vec::with_capacity(len);
            for _ in 0..len {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                buf.push((seed & 0xff) as u8);
            }
            fuzz_decode_npdu_apdu(&buf);
            fuzz_decode_services(&buf);
            fuzz_decode_bvlc(&buf);
        }
    }
}
