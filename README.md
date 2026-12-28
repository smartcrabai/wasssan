# wasssan
Request-driven WebAssembly host

Rust bootstrap for an HTTP host for WebAssembly components. It checks that the Wasmtime engine can initialize and serves `GET /healthz` with `204 No Content`. Request-driven guest execution and idle shutdown are not implemented.

## Run

With Rust 1.101 or later:

```sh
cargo run --locked -j 1
curl -i http://127.0.0.1:8080/healthz
```

Set `WASSSAN_LISTEN` to override the default `127.0.0.1:8080` listener. The container listens on `0.0.0.0:8080`.

## Check

```sh
cargo fmt --all -- --check
cargo test --locked -j 1
cargo clippy --locked -j 1 --all-targets -- -D warnings
```
