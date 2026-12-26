# AGENTS.md

Guidance for coding agents and people working in this repository.

## What this is
A Cargo workspace of seven protocol-adapter library crates and no binaries. The simulator and
republisher binaries live in other repositories and pin these crates by a `vX.Y.Z-core` git tag.
Adapters parse bytes from untrusted networks and the serde types are a JSON wire contract, so a
careless change crashes a poll loop or breaks consumers at their next tag bump.

## Before you change anything
Read `REVIEWER.md`: it holds the rules a reviewer applies here. Treat every `INV-n` as a
constraint.
Read `FORMAL.md` before touching a BACnet decoder (it lists the proofs CI runs), and `NOTICE` and
`deny.toml` before adding or bumping a dependency.

## Commands
- `cargo fmt --all -- --check`: formatting, as CI runs it.
- `cargo clippy --locked -p republish-core --no-default-features --all-targets -- -D warnings`:
  lint of the headless republisher core.
- `cargo test --locked -p proto-api`: wire shapes of the neutral types.
- `cargo test --locked -p republish-core --no-default-features`: the headless republisher core.
- `cargo test --locked -p proto-modbus --features sim,republish --test republish_loopback`: one
  simulator to republisher loopback on localhost.
- `cargo tree -p republish-core --no-default-features -e normal | grep -w iced`: must print
  nothing; the GUI stays out of the headless dependency graph.

## Delivery workflow

- Read `REVIEWER.md` before changing anything: it holds the rules a reviewer applies here.
- Every pull request body has three sections: Summary (what changed and why), Evidence (output
  from running something, not reasoning) and Merge danger (can it be undone by reverting, and
  who is affected if it is wrong).
- This repository is public. Put no customer name, host name, internal repository name or
  internal reasoning in code, commits, issues or pull requests.
- Automated agents never merge, enable auto-merge, push to the default branch or create
  release tags.

## Traps
- Default-feature `republish-core`, `--workspace` and `--all-features` builds need Linux GUI
  system libraries (CI installs them). Use `--no-default-features` for headless work.
- `crates/proto-bacnet/vendor/bacnet-transport/` is a patched third-party crate applied through
  `[patch.crates-io]`. Do not reformat it; a change there must be repeated in the republisher
  repository's own vendored copy and noted in `NOTICE`.
- CI fails unless headless `republish-core` keeps 100% line coverage, so new non-test code there
  needs a test in the same change.
- CI does not run `cargo deny check`; a dependency change is checked against `deny.toml` in review.
- Releases are `vX.Y.Z-core` tags cut by a person. There is no release workflow, and the workspace
  version in `Cargo.toml` stays `0.1.0`. CI does not run on pull requests from forks.
