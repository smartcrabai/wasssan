# wasssan
Request-driven WebAssembly host

One HTTP host stays ready while its Wasmtime worker scales to zero. The first accepted `GET` or `POST /run` starts one process for a configured WASIp2 `wasi:http/proxy` component. Requests share that start, wait in a bounded FIFO, and execute one at a time in fresh stores. After 30 seconds with no queued or running work, the host stops and reaps the worker. A request received during the stop waits for the next generation; the host does not replay requests.

`/healthz`, `/readyz`, and `/metrics` listen separately from `/run` and never start or refresh the worker. Metrics report live workers, whether a stop is in progress, queue occupancy, and cumulative starts and reaps. The synthetic component returns `wasssan` for an empty request and otherwise echoes the body.

## Run on a host

```sh
rustup target add wasm32-wasip2
cargo build --locked --release --manifest-path guest/Cargo.toml --target wasm32-wasip2 -j 1
WASSSAN_COMPONENT="$PWD/guest/target/wasm32-wasip2/release/wasssan_guest.wasm" cargo run --locked --release -j 1
curl -i http://127.0.0.1:8080/run
```

By default `/run` listens on `127.0.0.1:8080` and management on `127.0.0.1:8081`. `WASSSAN_LISTEN` and `WASSSAN_MANAGEMENT_LISTEN` override the addresses. Only loopback Host values are accepted for `/run` unless `WASSSAN_HOST` is set to an exact request authority. Expose only `/run` through an authenticated TLS ingress; do not forward management routes or retry requests.

The worker receives the method and up to 1 MiB of body, not inbound headers, authority, query, or credentials. The host serves guest bodies as `application/octet-stream` with `X-Content-Type-Options: nosniff`, up to 1 MiB. Request headers and body share a 2-second receive budget inside an 8-second connection budget. A header timeout closes the connection; a body receive timeout returns `408`. The queue holds up to 16 requests for up to 3 seconds; startup and execution each have a 2-second budget. A full queue, failed startup, or shutdown returns `503`; queue and execution deadlines return `504`; guest traps and invalid responses return `502`. The host closes unrecoverable worker sessions and never starts a replacement before reaping the old process.

The guest linker has no socket or filesystem interfaces, preopened directories, inherited environment, or network sender. The worker accepts a read-only component up to 4 MiB supplied by the operator. Each store limits memory, fuel, epochs, and resource table entries. The container memory limit still covers the host and compiler together: an OOM or a failure to reap a killed worker may restart the entire container. This is not a multi-tenant isolation boundary.

## Check

```sh
cargo fmt --all -- --check
cargo fmt --manifest-path guest/Cargo.toml --all -- --check
cargo clippy --locked -j 1 --all-targets -- -D warnings
cargo test --locked -j 1
cargo build --locked --release -j 1
cargo build --locked --release --manifest-path guest/Cargo.toml --features probes --target wasm32-wasip2 -j 1
ruby tests/lifecycle.rb target/release/wasssan guest/target/wasm32-wasip2/release/wasssan_guest.wasm
```

The Ruby suite uses the same release host profile as the image so the 2-second cold-start budget measures optimized Wasmtime compilation. It runs a real child, probes loopback egress with a synthetic component, and waits for the actual idle TTL. The image omits the probe-only guest features.

## Container and isolated cluster smoke test

```sh
docker build -t wasssan:local .
docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges \
  -p 127.0.0.1:8080:8080 -p 127.0.0.1:8081:8081 wasssan:local
```

`deploy/smoke` defines one non-root Deployment, a ClusterIP Service, and a policy denying all egress. It requires a CNI enforcing NetworkPolicy and `wasssan:local` already present on the test node. Use a dedicated test namespace and an explicitly selected context. Inspect `kubectl kustomize deploy/smoke` before applying. Port-forward both Pod ports and compare `/readyz` and `/metrics`; send `Host: wasssan:8080` with the port-forwarded `/run` request or use the Service name from the smoke client. After 30 seconds the Pod UID must be unchanged, the worker gauge zero, and a new request must start a worker.

Port forwarding and the WASI egress test do not exercise NetworkPolicy. Use a disposable in-namespace client labeled `app.kubernetes.io/name: wasssan-smoke-client` for ingress. To check egress, use a native test sidecar in the smoke Pod and a disposable in-namespace endpoint. First prove the endpoint is reachable from a Pod not selected by the deny policy. Do not run network commands in any shared service Pod.
