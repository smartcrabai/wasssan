use std::{
    fs::File,
    future::Future,
    io::{self, Read},
    path::Path,
    thread,
    time::Duration,
};

use axum::{body::Bytes, http::Request};
use http_body_util::{BodyExt, Full, Limited};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufWriter},
    sync::oneshot,
};
use wasmtime::{
    Config, Engine, Result, Store, StoreLimits, StoreLimitsBuilder, Trap, bail,
    component::{Component, Linker, ResourceTable},
    format_err,
};
use wasmtime_wasi::{
    WasiCtx, WasiCtxView, WasiView,
    cli::{WasiCli, WasiCliView},
    p2::bindings::{cli, random},
    random::WasiRandom,
};
use wasmtime_wasi_http::{
    Error as HttpError, RequestOptions, WasiBody, WasiHttpCtx, WasiHttpCtxView, WasiHttpHooks,
    WasiHttpView,
    p2::{
        self,
        bindings::{ProxyPre, http::types::Scheme},
    },
};

use crate::wire::{self, BODY_LIMIT};

const ARTIFACT_LIMIT: u64 = 4 * 1024 * 1024;

struct NoNetwork;

type ResponseFinished = Box<dyn Future<Output = Result<(), HttpError>> + Send>;
type ResponseFuture = Box<
    dyn Future<Output = Result<(hyper::Response<WasiBody>, ResponseFinished), HttpError>> + Send,
>;

impl WasiHttpHooks for NoNetwork {
    fn send_request(
        &mut self,
        _request: Request<WasiBody>,
        _options: Option<RequestOptions>,
        _finished: ResponseFinished,
    ) -> ResponseFuture {
        Box::new(async { Err(HttpError::HttpRequestDenied) })
    }
}

struct Context {
    wasi: WasiCtx,
    table: ResourceTable,
    http: WasiHttpCtx,
    hooks: NoNetwork,
    limits: StoreLimits,
}

impl WasiView for Context {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl WasiHttpView for Context {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.http,
            table: &mut self.table,
            hooks: &mut self.hooks,
        }
    }
}

pub(crate) async fn run(path: &Path) -> Result<()> {
    let engine = Engine::new(
        Config::new()
            .consume_fuel(true)
            .epoch_interruption(true)
            .parallel_compilation(false)
            .cranelift_opt_level(wasmtime::OptLevel::None),
    )?;
    let mut bytes = Vec::new();
    File::open(path)?
        .take(ARTIFACT_LIMIT + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > ARTIFACT_LIMIT {
        bail!("component exceeds the worker's artifact limit");
    }
    let component = Component::from_binary(&engine, &bytes)?;
    drop(bytes);
    let mut linker = Linker::new(&engine);
    // The HTTP p2 linker uses proxy interfaces only, omitting sockets and
    // filesystem access. Rust's WASIp2 adapter additionally uses CLI interfaces
    // with the default empty context.
    p2::add_to_linker_async(&mut linker)?;
    cli::environment::add_to_linker::<_, WasiCli>(&mut linker, Context::cli)?;
    cli::exit::add_to_linker::<_, WasiCli>(&mut linker, Context::cli)?;
    cli::terminal_input::add_to_linker::<_, WasiCli>(&mut linker, Context::cli)?;
    cli::terminal_output::add_to_linker::<_, WasiCli>(&mut linker, Context::cli)?;
    cli::terminal_stdin::add_to_linker::<_, WasiCli>(&mut linker, Context::cli)?;
    cli::terminal_stdout::add_to_linker::<_, WasiCli>(&mut linker, Context::cli)?;
    cli::terminal_stderr::add_to_linker::<_, WasiCli>(&mut linker, Context::cli)?;
    random::insecure_seed::add_to_linker::<_, WasiRandom>(&mut linker, |ctx| ctx.wasi.random())?;
    let pre = ProxyPre::new(linker.instantiate_pre(&component)?)?;

    let epoch_engine = engine.clone();
    thread::Builder::new()
        .name("wasm-epoch".into())
        .spawn(move || {
            loop {
                thread::sleep(Duration::from_millis(25));
                epoch_engine.increment_epoch();
            }
        })?;

    pre.instantiate_async(&mut new_store(pre.engine())?).await?;

    let mut input = tokio::io::stdin();
    let mut output = BufWriter::new(tokio::io::stdout());
    output.write_u8(wire::READY).await?;
    output.flush().await?;
    loop {
        let method = match input.read_u8().await {
            Ok(wire::GET) => "GET",
            Ok(wire::POST) => "POST",
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(error) => return Err(error.into()),
            Ok(_) => bail!("invalid worker request"),
        };
        let body = wire::read_body(&mut input).await?;
        let (status, response) = match execute(&pre, method, body).await {
            Ok(response) => response,
            Err(error) if error.downcast_ref::<Trap>() == Some(&Trap::Interrupt) => {
                (504, Bytes::new())
            }
            Err(_) => (502, Bytes::new()),
        };
        output.write_u16(status).await?;
        wire::write_body(&mut output, &response).await?;
    }
}

fn new_store(engine: &Engine) -> Result<Store<Context>> {
    let mut http = WasiHttpCtx::new();
    http.set_field_size_limit(16 * 1024);
    let mut table = ResourceTable::new();
    table.set_max_capacity(64);
    let mut store = Store::new(
        engine,
        Context {
            wasi: WasiCtx::builder().build(),
            table,
            http,
            hooks: NoNetwork,
            limits: StoreLimitsBuilder::new()
                .memory_size(64 * 1024 * 1024)
                .memories(1)
                .tables(4)
                .table_elements(16_384)
                .instances(8)
                .build(),
        },
    );
    store.limiter(|ctx| &mut ctx.limits);
    store.set_fuel(100_000_000)?;
    store.set_epoch_deadline(80);
    Ok(store)
}

async fn execute(pre: &ProxyPre<Context>, method: &str, body: Bytes) -> Result<(u16, Bytes)> {
    let mut store = new_store(pre.engine())?;
    let request = Request::builder()
        .method(method)
        .uri("http://localhost/run")
        .body(Full::new(body))?;
    let (sender, receiver) = oneshot::channel();
    let req = store
        .data_mut()
        .http()
        .new_incoming_request(Scheme::Http, request)?;
    let res = store.data_mut().http().new_response_outparam(sender)?;
    let proxy = pre.instantiate_async(&mut store).await?;
    let run = async move {
        proxy
            .wasi_http_incoming_handler()
            .call_handle(&mut store, req, res)
            .await?;
        Ok(())
    };
    let drain = async move {
        let response = receiver
            .await?
            .map_err(|_| format_err!("guest rejected request"))?;
        let status = response.status();
        if status.is_informational() || status.as_u16() > 599 {
            bail!("invalid guest status");
        }
        let body = Limited::new(response.into_body(), BODY_LIMIT)
            .collect()
            .await
            .map_err(|_| format_err!("invalid guest response body"))?
            .to_bytes();
        if (status.as_u16() == 204 || status.as_u16() == 304) && !body.is_empty() {
            bail!("unexpected body for guest status");
        }
        Ok((status.as_u16(), body))
    };
    let ((), response) = tokio::try_join!(run, drain)?;
    Ok(response)
}
