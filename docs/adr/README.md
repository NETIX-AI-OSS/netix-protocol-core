# Architecture decision records: netix-protocol-core

Repo-scoped engineering decisions for `netix-protocol-core`.

## Index

| Number | Title | Decision in one line |
|---|---|---|
| [0001](0001-frozen-wire-types-and-headless-republish-core.md) | Frozen JSON wire types, headless `republish-core` split from GUI, and address-keyed `PointIdentity` | Keep `proto-api` JSON contracts stable, isolate 100%-tested headless logic from `iced`, and key points strictly on addressing. |
