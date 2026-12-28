# 0001. Frozen JSON wire types, headless `republish-core` split from GUI, and address-keyed `PointIdentity`

Status: accepted. Recorded on 2026-12-29 from the code.

## Context

`netix-protocol-core` provides shared Rust protocol adapters (BACnet, Modbus), simulation, and republishing crates consumed by multiple downstream runtimes and desktop/headless tools over pinned git tags.

## Decision

The workspace enforces three hard-to-reverse boundaries:
- **`proto-api` JSON wire types are frozen contracts:** fields are additive with defaults and never silently renamed or retyped.
- **Headless `republish-core` is separated from any GUI (`iced`):** all state machines, defaults (including `AUTOSTART = false`), and scheduling live in `republish-core` with 100% test coverage and zero UI crate dependencies.
- **`PointIdentity::from_point` keys strictly on protocol `addressing`**, not display names or labels.

## Consequences

- Downstream consumers pinning a release tag can decode serialized device/point snapshots across versions without breaking wire compatibility.
- Do not pull GUI dependencies into `republish-core` or relax its coverage bar.
- Renaming a point's human-readable label does not change its identity or split its history, while changing protocol addressing intentionally yields a new `PointIdentity`.

## Considered

Keying `PointIdentity` on point name plus address (rejected: vendor display names change during commissioning and would break stable point mapping) or bundling UI and core republish logic in one crate (rejected: prevents headless deployment and deterministic testing).

## Where it shows

- `crates/proto-api/src/lib.rs`
- `crates/republish-core/src/model.rs` (`PointIdentity::from_point`)
- `crates/republish-core/src/defaults.rs` (`AUTOSTART`)
