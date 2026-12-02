# SigmaOS-cluster

Distributed node registry and cluster membership for SigmaOS: node join/heartbeat/suspect/dead lifecycle, Lamport-clock heartbeat ordering, deterministic leader election (lowest alive node id), and append-only membership events for replay/replication.

## Build & Test

```sh
cargo build
cargo test
cargo clippy -- -D warnings
cargo fmt --check
```

## See Also

- [SigmaOS-update-system](https://github.com/AaryanSinghChauhan09/SigmaOS-update-system)
- [SigmaOS-syncthing](https://github.com/AaryanSinghChauhan09/SigmaOS-syncthing)
