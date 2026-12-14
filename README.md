# AELIA v0.4.0

Greenfield Rust implementation. The [architecture specification](docs/architecture/AELIA_Architecture_Specification_v0.4.0.md) is the source of truth. The [implementation plan](docs/superpowers/plans/2026-12-14-aelia-v0.4.0-reimplementation.md) includes a historical survey; none of the old project is required to build or run this workspace.

## Local build and demo

```sh
cargo build --workspace --locked
cargo run --locked -p aelia -- local-text eva kim hello   # observe; no reply
cargo run --locked -p aelia -- local-text eva aelia hello # respond locally
state_dir=$(mktemp -d)
cargo run --locked -p aelia -- init "$state_dir" aelia
cargo run --locked -p aelia -- status "$state_dir"
cargo test --workspace --locked
```

Local text is a demonstration, not a network service. Deterministic greetings run without an engine; requests requiring reasoning report that no production engine is configured. `init` and `status` demonstrate independent local canonical persistence. No credentials, platform delivery, or upstream model calls are enabled. [Provider gates](docs/architecture/aelia-capabilities.md) distinguish evaluation pins from future runtime activation.
