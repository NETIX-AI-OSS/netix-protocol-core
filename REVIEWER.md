# Review guide: netix-protocol-core

## What this is
A Cargo workspace of protocol-adapter library crates (no binaries). `netix-simulator` and
`netix-republisher` consume them as git dependencies pinned to a `vX.Y.Z-core` tag (the commit
is recorded in their own `Cargo.lock`), so a breaking change on `main` breaks them at their next
tag bump. Adapters parse bytes from untrusted networks, and the
serde types are a JSON wire contract read by agents and UIs.

## Map
- `crates/proto-api/src/lib.rs` neutral types: `PointKind`, `PointValue`, `Addressing`, `FieldSpec`, `FieldKind`, `Capabilities`, `CapabilitiesDto`, `base_key`
- `crates/sim-core/` simulator core: `SimProtocol` (`src/protocol.rs`), YAML `SimulatorConfig` (`src/config.rs`), republisher config emit (`src/republisher_export.rs`)
- `crates/republish-core/` republisher core: `RepublishProtocol` (`src/protocol.rs`), wire model (`src/model.rs`), TOML `AppConfig` (`src/config.rs`), `src/defaults.rs`, `src/topic.rs`, `src/mqtt.rs`, `src/worker/`; iced GUI only in `src/app.rs`, `src/ui.rs` (feature `gui`)
- `crates/proto-bacnet/`, `crates/proto-modbus/`, `crates/proto-obix/`, `crates/proto-opcua/` adapters: `src/sim/` behind feature `sim`, `src/republish/` behind feature `republish`
- Never review line by line: `crates/proto-bacnet/vendor/bacnet-transport/` (see contracts), `Cargo.lock`, `crates/proto-bacnet/fuzz/Cargo.lock`

## Invariants
- INV-1 Code handling bytes or values received from a device must not panic: no `.unwrap()`, `.expect(`, `panic!` or unchecked `x[i]` / `x[a..b]` on them. Check the length and return `Err`/`None`, as `application_payload` (`crates/proto-bacnet/src/republish/value.rs`) and `extract_apdu` (`crates/proto-bacnet/src/sim/mod.rs`) do. Why: one malformed frame kills the simulator serve loop or the republisher worker. Check: in added non-test lines, `rg -n "\.unwrap\(\)|\.expect\(|panic!|\[[0-9a-z_]+\]|\[.*\.\..*\]" crates/proto-*/src`; each hit needs a `len()` guard or `.get(` above it.
- INV-2 The JSON shape of wire types is frozen: every type deriving `Serialize` in `crates/proto-api/src/lib.rs`, plus `DiscoveredDevice`, `DiscoveredPoint`, `DiscoverOutcome`, `BrowseOutcome`, `PollOutcome`, `PointSample`, `PointFailure`, `TelemetryValue` in `crates/republish-core/src/model.rs`. Do not rename or remove a field or variant, or change a `#[serde(...)]` attribute. A new field needs `#[serde(default)]`. Why: consumers built from an older commit decode this JSON. Check: any `-` line inside those types; any added `pub` field without `#[serde(default` directly above it.
- INV-3 `Capabilities` and `CapabilitiesDto` stay field-for-field identical: a field added to one is added to the other and to `impl From<&Capabilities> for CapabilitiesDto`. Why: the DTO decodes what an adapter serialises. Check: `rg -n "pub struct Capabilities" -A 12 crates/proto-api/src/lib.rs`, compare both lists.
- INV-4 Public Rust API stays source compatible. A new method on `SimProtocol` or `RepublishProtocol` has a default body (like `refresh_devices`). Do not change existing trait method signatures, `SimFactory`, `RepublishFactory`, `register_sim`, `register_republish`, or remove a `pub use` from a crate `lib.rs`. A new variant on a public enum (`PointValue`, `FieldKind`, `DecodeError`, `ConfigError`, ...) is breaking too. Why: downstream adapters and binaries stop compiling. Check: `-` lines or signature edits in `crates/*/src/lib.rs`, `crates/sim-core/src/protocol.rs`, `crates/republish-core/src/protocol.rs`; if present, the PR description must say "breaking".
- INV-5 Config files written by older releases still load. In `AppConfig`, `MqttConfig`, `PointConfig`, `UiPreferences` (TOML) and `SimulatorConfig` with its nested structs (YAML), a new field needs `#[serde(default)]` or `#[serde(default = "...")]`, or a struct-level `#[serde(default)]` whose `Default` impl sets its value (as on `MqttConfig` and `UiPreferences`), and a renamed field keeps the old name as `alias` (see `alias = "device_label"`). Changing the meaning of a stored value bumps `CURRENT_CONFIG_VERSION`, adds a branch to `AppConfig::migrate`, and updates the literal `version = 2` in `crates/sim-core/src/republisher_export.rs`. Why: an existing `config.toml` or `config.yaml` would fail to parse. Check: added `pub` fields in `crates/republish-core/src/config.rs`, `crates/republish-core/src/model.rs`, `crates/sim-core/src/config.rs`.
- INV-6 Feature gates hold. In `crates/proto-*/Cargo.toml` a simulator-only or republisher-only dependency is `optional = true` under feature `sim` or `republish`, and code using it sits under `#[cfg(feature = "...")]`. In `republish-core`, `iced` and `jiff` are used only in `src/app.rs` and `src/ui.rs`. Why: CI builds every feature permutation and fails if `iced` reaches the headless graph. Check: `rg -ln "iced|jiff" crates/republish-core/src` lists only `app.rs`, `ui.rs`, `lib.rs`.
- INV-7 A new or bumped dependency satisfies `deny.toml`: licence in `[licenses].allow`, source crates.io (`unknown-registry = "deny"`), a git dependency pinned with `rev`. A new `[advisories].ignore` entry carries a same-line comment naming the crate and reason, and only for a transitive crate. A licence other than Apache-2.0 or MIT needs a `NOTICE` entry. Why: CI does not run `cargo deny check`, so review is the gate. Check: diff of any `Cargo.toml`, then `rg -n "<crate>" deny.toml NOTICE`.
- INV-8 `PointIdentity::from_point` uses `PointConfig::addressing` only, never `device_key` or `tag_path`. Why: it keys poll and status history; renaming a device would orphan it. Check: edits near `rg -n "impl PointIdentity" -A 12 crates/republish-core/src/model.rs`.
- INV-9 Device keys come from `proto_api::base_key` in both places that derive them: `resolve_device_key` (`crates/proto-bacnet/src/republish/mod.rs`) and `emit_republisher_config` (`crates/sim-core/src/republisher_export.rs`). Why: discovered tags stop matching emitted ones. Check: `rg -n "base_key" crates`.

## Quality checks
- Q-1 `republish-core` keeps 100% line coverage on the headless build. New non-test code in `crates/republish-core/src/` (except `app.rs`, `ui.rs`) needs a test in the same PR. A new `mod tests` carries `#[cfg_attr(coverage_nightly, coverage(off))]`. On non-test code it needs a `// coverage(off): <reason>` comment.
- Q-2 A narrowing `as u8`, `as u16` or `as u32` on a value from config (`conn_u64`, `addr_u64`, `addr_u32`) or from a device is clamped first, as `browse_start` and `browse_count` are in `parse_conn` (`crates/proto-modbus/src/republish/mod.rs`). Flag new unclamped casts.
- Q-3 In `crates/proto-modbus/src/republish/`, a new `ctx.read_*` call is wrapped in `timeout(params.timeout, ...)` as in `read_point`. In any `async fn`, flag new `std::thread::sleep` or `std::fs::` calls.
- Q-4 One bad point must not fail a batch. In `RepublishProtocol::poll` a per-point error goes into `PollOutcome::failures`; `Err` is only for a failed connection. Flag `?` on a single point read inside the loop over `points`.
- Q-5 Capability lists and decoders move together. A string added to `DATATYPES` or `TABLES` (`crates/proto-modbus/src/lib.rs`) needs an arm in `decode` / `read_point`; one added to `OBJECT_TYPES` (`crates/proto-bacnet/src/lib.rs`) must resolve through `object_type_from_text`. A new `FieldSpec` key in `capabilities()` is read by the adapter with the same key string and default.
- Q-6 A new decode arm (BACnet tag in `decode_scalar_value`, Modbus datatype in `decode`) has unit tests in the same file for one valid and one truncated input.

## Cross-repo contracts
- `NETIX-AI-OSS/netix-simulator` consumes `SimProtocol`, `SimRegistry`, `sim_core::run`, `emit_republisher_config`, `register_sim`. `NETIX-AI-OSS/netix-republisher` consumes `RepublishProtocol`, `RepublishRegistry`, `AppConfig`, the `worker` module, `register_republish`. A signature change needs a companion PR there; this PR merges first.
- MQTT output is a contract with subscribers: envelope keys `reason`, `time`, `id`, `points[].pointName`, `points[].data`, `points[].status` (`publish_envelope` in `crates/republish-core/src/worker/mod.rs`) and topic `<device_topic_prefix>/<id>/telemetry` (`device_envelope_topic` in `src/topic.rs`). A change must be called out in the PR description.
- `crates/proto-bacnet/vendor/bacnet-transport/` is applied through `[patch.crates-io]` in the root `Cargo.toml`. `netix-republisher` vendors its own copy, so a change here must be repeated there and noted in `NOTICE`.
- `sim_config_checksum` is the SHA-256 of `SimulatorConfig::canonical_bytes`. Changing a `SimulatorConfig` field or its serialisation changes the hash stored in newly emitted republisher configs. It is provenance only: nothing compares it.

## Verify
All run offline once dependencies are fetched. `rust-toolchain.toml` says `stable`; if rustup tries to download it, set `RUSTUP_TOOLCHAIN` to the installed toolchain, as CI does. Avoid default-feature `republish-core`, `--workspace` and `--all-features`: they need GUI system libraries.
- `cargo test --locked --offline -p proto-api` neutral-type wire shapes.
- `cargo test --locked --offline -p republish-core --no-default-features --lib model::` outcome and telemetry wire shapes; use `config::` for load, migrate and secrets.
- `cargo test --locked --offline -p sim-core --lib republisher_export` emitted config and checksum.
- `cargo test --locked --offline -p proto-bacnet --features republish --lib republish::value` BACnet scalar decode.
- `cargo test --locked --offline -p proto-bacnet --features sim --lib extract_apdu` BVLC frame bounds.
- `cargo test --locked --offline -p proto-modbus --features sim,republish --lib decode` register decode.
- `cargo test --locked --offline -p proto-modbus --features sim,republish --test republish_loopback` localhost loopback.
- `cargo clippy --locked --offline -p republish-core --no-default-features --all-targets -- -D warnings`.
- `cargo tree --offline -p republish-core --no-default-features -e normal | grep -w iced` must print nothing.

## Do not flag
- `Cargo.lock` churn that accompanies a dependency change, and formatting (`cargo fmt --all -- --check` runs in CI).
- `.unwrap()`, `.expect(`, indexing and `unsafe { std::env::set_var(..) }` inside `#[cfg(test)]` modules and `crates/*/tests/`.
- `.expect("serde_json::Value always serializes")` in `crates/republish-core/src/worker/mod.rs` and `.expect("session initialized")` after `ensure_poll_client` in `crates/proto-bacnet/src/republish/mod.rs`: infallible by construction.
- `decode_whois` returning an empty `WhoIsRequest` on a decode error, and `handle_datagram` dropping undecodable frames silently.
- `TelemetryValue` decoding JSON `null` as `NaN`: deliberate.
- `ConnectionReset` ignored in UDP receive loops: a Windows ICMP quirk.
- `handle_read_property_multiple` returning `None` above `RPM_ACK_MAX_BYTES`: the caller sends an Error PDU.
- `std::thread::spawn` with `run_async` in `crates/republish-core/src/worker/`: each worker owns a thread by design.
- Existing `to_socket_addrs` calls in `crates/proto-modbus/src/republish/` and MPL-2.0 confined to `proto-opcua`.
