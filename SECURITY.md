# Security Policy & Vulnerability Disclosure

`netix-protocol-core` provides the shared industrial protocol codecs and adapters (`proto-bacnet`, `proto-modbus`, `proto-opcua`, `proto-api`, `republish-core`, `sim-core`) for the NETIX software stack.

## Governance & Certifications

NETIX maintains **ISO/IEC 27001** and **SOC 2 Type II** certifications covering organizational information security management, secure SDLC, access control, change management, and incident response. This repository implements the protocol-level **UL 2900-1 / UL 2900-2-2** software engineering controls:

- Continuous `cargo-deny` licence, ban and source checks (`deny.toml`, `.github/workflows/ci.yml`); RustSec advisories are checked outside CI with `cargo deny check advisories`.
- Automated compilation checks and nightly `cargo-fuzz` (`libFuzzer` with sanitizers) across BACnet NPDU/APDU, service, BVLC/SC/MS/TP, and scalar value decoders (`.github/workflows/fuzz-nightly.yml`).
- Deterministic unit tests exercising truncated, malformed, and boundary protocol frames (`proto-bacnet::fuzz_support`).

## Reporting a Vulnerability

Please report suspected security vulnerabilities privately to **security@netix.ai** with:

- Affected crate/module and version or commit SHA
- Minimal reproduction input (wire bytes, hex payload, or fuzz artifact) and observed impact

**Response Targets:**

- Acknowledgement within **2 business days**
- Triage and severity assessment within **5 business days**
- Coordinated remediation and advisory notice upon release of patched artifacts
