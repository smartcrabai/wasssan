FROM lukemathwalker/cargo-chef:latest-rust-1.101 AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN cargo build --locked --release -j 1

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:d97bc0a941b8d4be647dc0ee75b264ddbb772f1ac5ba690a4309c00723b23775

COPY --from=builder /app/target/release/wasssan /usr/local/bin/wasssan
ENV WASSSAN_LISTEN=0.0.0.0:8080
EXPOSE 8080
CMD ["/usr/local/bin/wasssan"]
