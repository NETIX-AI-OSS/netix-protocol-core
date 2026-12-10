#![no_main]

use libfuzzer_sys::fuzz_target;
use proto_bacnet::fuzz_support::fuzz_decode_npdu_apdu;

fuzz_target!(|data: &[u8]| {
    fuzz_decode_npdu_apdu(data);
});
