use std::env::{self, VarError};

use axum::{Router, http::StatusCode, routing::get};
use tokio::net::TcpListener;
use wasmtime::{Config, Engine};

fn engine() -> wasmtime::Result<Engine> {
    Engine::new(Config::new().wasm_component_model(true))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> wasmtime::Result<()> {
    let listen = match env::var("WASSSAN_LISTEN") {
        Ok(value) => value,
        Err(VarError::NotPresent) => "127.0.0.1:8080".into(),
        Err(error) => return Err(error.into()),
    };
    let _engine = engine()?;
    let listener = TcpListener::bind(listen).await?;
    eprintln!("Listening on {}", listener.local_addr()?);
    let app = Router::new().route("/healthz", get(|| async { StatusCode::NO_CONTENT }));
    axum::serve(listener, app).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use wasmtime::{
        Store,
        component::{Component, Linker},
    };

    #[test]
    fn instantiates_a_wasm_component() -> wasmtime::Result<()> {
        let engine = super::engine()?;
        let component = Component::new(&engine, b"\0asm\x0d\0\x01\0")?;
        let mut store = Store::new(&engine, ());
        Linker::new(&engine).instantiate(&mut store, &component)?;
        Ok(())
    }
}
