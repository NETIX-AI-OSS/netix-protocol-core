use bacnet_rs::service::WhoIsRequest;

/// Decode a Who-Is request; an empty or undecodable one is treated as unbounded.
pub fn decode_whois(service_data: &[u8]) -> WhoIsRequest {
    WhoIsRequest::decode(service_data).unwrap_or_else(|_| WhoIsRequest::new())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_ranged_whois() {
        let request = WhoIsRequest::for_device(1001);
        let mut encoded = Vec::new();
        request.encode(&mut encoded).unwrap();
        let decoded = decode_whois(&encoded);
        assert_eq!(decoded.device_instance_range_low_limit, Some(1001));
        assert_eq!(decoded.device_instance_range_high_limit, Some(1001));
        assert!(decoded.matches(1001));
        assert!(!decoded.matches(1002));
    }

    #[test]
    fn empty_and_malformed_whois_are_unbounded() {
        // The malformed payload has a low limit (tag 0) followed by a bad high limit.
        for payload in [&[][..], &[0x09, 0x01, 0xFF]] {
            assert_eq!(decode_whois(payload), WhoIsRequest::new());
        }
    }
}
