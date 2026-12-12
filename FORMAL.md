# Formal verification (Kani)

Bounded model-checking proofs, written with [Kani](https://github.com/model-checking/kani), for the code in
`proto-bacnet` and `proto-modbus` that parses bytes sent by devices and clients on the network. Each harness
sits next to the code it checks, under `#[cfg(kani)]`. A proof holds **only within the stated input bound**,
only on the Kani/CBMC model of Rust, and only under the stubs listed below.

## Running

```bash
cargo install --locked kani-verifier --version 0.68.0 && cargo kani setup   # once
.github/scripts/kani.sh                 # every harness
.github/scripts/kani.sh decode_bvll     # harnesses whose name contains the filter
```

The script runs **one harness at a time**. It watches the RSS of every process it started (child tree only)
about once a second, and it kills a harness that goes over `KANI_MAX_RSS_MB` (default 2500) or
`KANI_MAX_SECS` (default 300). Such a harness is reported as `OVER BUDGET` and the script exits non-zero.
Logs and a `results.tsv` file (result, seconds, peak RSS) go to `target/kani-logs/`. A filter that matches
more than one harness name is reported as an error, because Kani's `--harness` matches by substring.

Measured on an Apple-silicon Mac with Kani 0.68.0: all 25 harnesses take **354 s** of wall time. The highest
peak RSS is 1992 MB, reached by `decode_bvll_never_panics`.

## Harnesses

"Never panics" means: for every input within the bound, Kani finds no panic, arithmetic overflow,
out-of-bounds index or slice, or invalid pointer dereference. Every harness that could pass vacuously
carries a `kani::cover!`, and the run checks that it is satisfied.

### proto-bacnet: republisher (device responses)

| Harness | Property | Input bound |
|---|---|---|
| `decode_bvll_never_panics` | The owned BVLL frame decoder never panics. On `Ok`, the declared length equals the datagram length and the raw payload equals `data[4 .. declared]` | any 0..=16 bytes |
| `bvll_decodes_wire_layout` / `bvll_forwarded_decodes_wire_layout` | A well-formed BVLL frame decodes to exactly its function, payload, originating IP and port | any function / IP / port, 4-byte NPDU |
| `bvll_encodes_to_wire_layout` / `bvll_forwarded_encodes_to_wire_layout` | The `Bvll` encoder emits the expected layout for NPDU-carrying messages | original unicast, original broadcast, distribute broadcast, or forwarded with any originating IP and port, all with a 4-byte NPDU |
| `format_bip_mac_never_panics` | Formatting a device MAC never panics | every length 0..=8, any bytes |
| `decode_scalar_value_never_panics` | `decode_scalar_value` never panics for any tag | any 0..=10 bytes (Double, the longest fixed-size value, is 10) |
| `decode_character_string_never_panics` | The CharacterString arm never panics | any 0..=6 bytes |
| `application_payload_is_the_declared_window` | On `Ok`, the payload is exactly the declared length and starts right after the tag (or the extended-length byte) | any 0..=260 bytes (every one-byte extended length) |

### proto-bacnet: simulator (client requests)

| Harness | Property | Input bound |
|---|---|---|
| `extract_apdu_returns_a_proper_suffix` | Never panics. On `Some`, the APDU is a non-empty proper suffix of the datagram | any 0..=20 bytes |
| `apdu_decode_never_panics` | `bacnet_rs::app::Apdu::decode` never panics | any 0..=12 bytes |
| `decode_whois_never_panics` | `whois_compat::decode_whois` never panics | any 0..=12 bytes |
| `read_property_request_decode_never_panics` | `ReadPropertyRequest::decode` never panics | any 0..=12 bytes |
| `object_list_read_handles_any_array_index` | Reading `object-list[i]` for any `u32` index: 0 gives the count, 1..=n give the i-th object, anything larger gives `None` | devices with 0..=3 points, any index |

### proto-bacnet: simulator encode → republisher decode round trips

| Harness | Property | Input bound |
|---|---|---|
| `real_round_trips` | Any `f32` comes back bit-exact as an `f64` (NaN stays NaN) | all `f32` |
| `unsigned_round_trips` / `enumerated_round_trips` | Any value decodes to itself | all `u64` / all `u32` |
| `object_identifier_round_trips` | Object type and instance survive | type ≤ 0x3ff, instance ≤ 0x3fffff |
| `boolean_encodes_as_the_tag_the_decoder_reads` | The encoder emits exactly `0x10 \| b`, the tag-1 byte whose length code the decoder reads as the value | both values |
| `character_string_{3,4}_bytes_encode` | The encoder emits `[tag/length, (extended length), charset 0, text]` | ASCII, exactly 3 bytes (longest short form) and exactly 4 bytes (shortest extended form) |
| `character_string_{3,4}_bytes_decode` | That layout decodes to exactly the text for any valid UTF-8, and to `InvalidUtf8` otherwise | any bytes, exactly 3 and exactly 4 |

### proto-modbus

| Harness | Property | Input bound |
|---|---|---|
| `decode_never_panics` | Register decoding never panics, for every datatype (`u16 i16 u32 i32 f32` plus one unknown) and both word orders | 0..=3 registers, any values |
| `f32_registers_round_trip_through_republish_decode` | The simulator's f32 register pair decodes to the same value (`v as f32`, NaN stays NaN) | all `f64` |

## Stubs and modelling choices

All of these apply only under `cfg(kani)`. None of them changes which `Ok`/`Err` variant a function returns.
What they do mean is that **the text content of strings is not checked** in the harnesses that use them.

- **Formatting**. `fmt::write` dispatches through function pointers that CBMC cannot bound. On these
  inputs it ran out of time or memory, or produced spurious failures. Some harnesses therefore stub
  `core::fmt::write`, `std::fmt::format`, `Formatter::pad` and `Formatter::pad_integral` with no-ops
  (`proto-bacnet/src/lib.rs`). Formatted text then comes out empty, and std's formatter is assumed
  correct.
- **anyhow** (Modbus). Kani 0.68 hits an internal compiler error on macOS when it compiles std's
  lock/`catch_unwind` path behind `Backtrace::capture` ([kani#4813](https://github.com/model-checking/kani/issues/4813),
  fixed upstream but not yet released). The stubs make capture return `Backtrace::disabled()`, which is what
  an unset `RUST_LIB_BACKTRACE` gives, and make `anyhow::__private::format_err` drop the message.
- **`std::mem::forget` on results**. `Bytes`, `anyhow::Error` and some enums free their memory through
  vtables that CBMC cannot bound. So destructors of decoded values are **not** checked, apart from where a
  harness drops a value normally.
- **`apdu_decode_never_panics` forgets its result** because of a Kani false positive, not because of a bug in
  the code. Dropping a `Result<Apdu, ApplicationError>` holding `Err(InvalidApdu(String))` fails
  `__rust_dealloc` / `drop_in_place::<[u8]>` checks ("free argument must be dynamic object"). This happens
  even when the input is fully concrete (`[0x1B]`), even for a bare `drop(Err(InvalidApdu("x".into())))` with
  no decode at all, and even for a local copy of the enum's shape that uses no bacnet-rs code. bacnet-rs has
  no `unsafe` and no `Drop` impl on these types; the drop glue is generated by the compiler; the same input
  runs cleanly natively. The verdict is therefore a Kani 0.68 modelling limitation in drop glue for this enum
  layout.
- **Compositional step**. `decode_scalar_value_never_panics` replaces two callees with stubs:
  - `decode_character_string` with a stub that can return any of its outcomes. The real function is proved
    on its own in `decode_character_string_never_panics`.
  - `object_type_name` with a stub returning an empty string. The real function is covered by a unit test
    over all 1024 raw object types.

## Not proved

- **Anything beyond the stated bounds**: longer datagrams, APDUs, strings over 4 bytes, more than 3 Modbus
  registers, devices with more than 3 points.
- **`ReadPropertyMultipleRequest::decode`** (bacnet-services): over the memory budget even at 6 bytes with
  all formatting stubbed (2.5 GB in 99 s).
- **Modbus simulator `read_registers` / `read_bits`**: these need a whole `sim_core::Simulation`, which is out
  of reach. Their bounds check is covered by `out_of_range_reads_return_none`. **Modbus `identify`**: over
  budget, because of `Bytes` vtables.
- **Text produced by std formatting**: bool and number rendering, hex, `object,instance`. The boolean round
  trip is proved only up to the encoded byte.
- **Out of scope**:
  - Destructors of decoded values (see `forget` above).
  - Async handlers and the I/O loops.
  - `modbus/republish/scan.rs`, which takes operator configuration, not device input.
  - BBMD `decode_bdt` / `decode_fdt` and MS/TP: NETIX runs as a foreign device over B/IP only.
- **Semantics the proofs do not cover** (found while writing them; these are not panics):
  - `decode_unsigned` keeps only the low 8 bytes of a longer payload.
  - Extended lengths 254 and 255 are read as literal lengths, not as the 2- and 4-byte length markers. A
    CharacterString of 253 bytes or more, encoded by bacnet-rs, decodes to `InvalidUtf8` or to hex of the
    wrong bytes.
  - The context-tag bit `0x08` is ignored.
  - A Modbus reply with 1 register to a 2-register read decodes as `(hi, 0)` without an error.
