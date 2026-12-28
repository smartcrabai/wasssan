FROM rust:1.100.1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN cargo build --locked --release -j 1

FROM rust:1.100.1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS guest
WORKDIR /guest
COPY guest/Cargo.toml guest/Cargo.lock ./
COPY guest/src/ src/
RUN rustup target add wasm32-wasip2 \
    && cargo build --locked --release --target wasm32-wasip2 -j 1

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:d97bc0a941b8d4be647dc0ee75b264ddbb772f1ac5ba690a4309c00723b23775

COPY --from=builder /app/target/release/wasssan /usr/local/bin/wasssan
COPY --from=guest /guest/target/wasm32-wasip2/release/wasssan_guest.wasm /app/guest.wasm
ENV WASSSAN_LISTEN=0.0.0.0:8080
ENV WASSSAN_MANAGEMENT_LISTEN=0.0.0.0:8081
EXPOSE 8080 8081
CMD ["/usr/local/bin/wasssan"]
